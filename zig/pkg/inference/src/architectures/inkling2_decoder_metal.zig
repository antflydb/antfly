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

//! Resident Inkling text decoder using the shared checkpoint visit schedule.
const std = @import("std");
const checkpoint = @import("inkling2_checkpoint.zig");
const GgufModel = @import("inkling2_gguf.zig").Model;
const attention = @import("inkling2_attention_metal.zig");
const moe = @import("inkling2_moe_metal.zig");
const Controller = @import("inkling2_controller_metal.zig").Controller;
const Endpoints = @import("inkling2_endpoints_metal.zig").Endpoints;
const State = @import("inkling2_state_metal.zig").State;
const Stack = @import("inkling2_residual_metal.zig").Stack;
const kv = @import("../runtime/kv/hybrid_paged.zig");
const metal = @import("../backends/metal_runtime.zig");
const tensors = @import("../backends/metal_tensor.zig");
const Tensor = tensors.MetalTensor;
const Runtime = metal.RawMetalDecodeRuntime;

fn allocate(a: std.mem.Allocator, runtime: *Runtime, dtype: tensors.DType, elements: usize, mode: tensors.StorageMode) !Tensor {
    return Tensor.deviceAllocateTyped(a, runtime, dtype, mode, &.{std.math.cast(i32, elements) orelse return error.InvalidShape});
}

fn upload(a: std.mem.Allocator, runtime: *Runtime, dtype: tensors.DType, bytes: []const u8) !Tensor {
    if (bytes.len == 0 or bytes.len % dtype.byteSize() != 0) return error.InvalidShape;
    var tensor = try allocate(a, runtime, dtype, bytes.len / dtype.byteSize(), .shared);
    errdefer tensor.deinit();
    try tensor.uploadBytes(bytes);
    return tensor;
}

fn row(tensor: *const Tensor, index: usize, count: usize) !Tensor {
    const bytes = count * tensor.dtype.byteSize();
    return tensor.retainedView(index * bytes, bytes, &.{@intCast(count)});
}

const Source = union(enum) {
    safetensors: *const checkpoint.Checkpoint,
    gguf: *const GgufModel,

    fn textConfig(self: Source) checkpoint.TextConfig {
        return switch (self) {
            .safetensors => |source| source.config.value.text_config,
            .gguf => |source| source.text,
        };
    }

    fn queryBank(self: Source, a: std.mem.Allocator, kv_bank: bool) ![]const u8 {
        return switch (self) {
            .safetensors => |source| source.reader.rawTensorBytes(if (kv_bank)
                "model.llm.middle_cycle_cross_pass_kv_queries"
            else
                "model.llm.middle_cycle_cross_pass_queries"),
            .gguf => |source| source.queryBank(a, kv_bank),
        };
    }
};

fn loadGgufExperts(a: std.mem.Allocator, runtime: *Runtime, source: *const GgufModel, layer: usize) !moe.Layer {
    var scratch = std.heap.ArenaAllocator.init(a);
    defer scratch.deinit();
    const router = try source.router(scratch.allocator(), layer);
    const text = source.text;
    var gate = try source.reader.projection(layer, .w13, text);
    defer gate.deinit();
    var down = try source.reader.projection(layer, .w2, text);
    defer down.deinit();
    return moe.Layer.fromWeights(a, runtime, router, gate.weights(), down.weights());
}

pub const Layer = struct {
    attention: attention.Layer,
    experts: moe.Layer,
    weights: [8]?Tensor = @splat(null),
    controllers: [4]?Controller = @splat(null),
    attention_queries: [3]?Tensor = @splat(null),
    controller_query_rows: [4]?Tensor = @splat(null),

    const Weight = checkpoint.ResidualWeight;

    pub fn weight(self: *const Layer, key: Weight) *const Tensor {
        return if (self.weights[@backingInt(key)]) |*value| value else unreachable;
    }

    fn load(a: std.mem.Allocator, runtime: *Runtime, source: Source, layer: usize, map_experts: bool, q8_attention: bool) !Layer {
        var at = try switch (source) {
            .safetensors => |weights| attention.Layer.load(a, runtime, weights, layer, q8_attention),
            .gguf => |weights| attention.Layer.loadGguf(a, runtime, weights, layer),
        };
        const experts = switch (source) {
            .safetensors => |weights| if (map_experts) moe.Layer.loadFileBacked(a, runtime, weights, layer) else moe.Layer.load(a, runtime, weights, layer),
            .gguf => |weights| loadGgufExperts(a, runtime, weights, layer),
        } catch |err| {
            at.deinit();
            return err;
        };
        var result: Layer = .{ .attention = at, .experts = experts };
        errdefer result.deinit();
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const scratch = arena.allocator();
        for (std.enums.values(Weight), &result.weights) |weight_key, *destination| {
            const bytes = try switch (source) {
                .safetensors => |weights| weights.residualWeight(layer, at.local, weight_key),
                .gguf => |weights| weights.residualWeight(scratch, layer, at.local, weight_key),
            };
            if (bytes) |payload| destination.* = try upload(a, runtime, if (weight_key.isF32()) .f32 else .i16, payload);
        }
        const text = source.textConfig();
        const loop = text.loop_config;
        if (layer >= loop.core_start and layer < loop.core_end) {
            for (std.enums.values(checkpoint.ControllerStream), &result.controllers) |stream, *controller| {
                controller.* = try switch (source) {
                    .safetensors => |model| Controller.load(a, runtime, model, layer, stream),
                    .gguf => |model| Controller.fromWeights(a, runtime, text.hidden_size, loop.gate_rank, try model.controller(scratch, layer, stream)),
                };
            }
        }
        return result;
    }

    fn bindQueryRows(self: *Layer, text: checkpoint.TextConfig, banks: *const [2]Tensor, layer: usize) !void {
        if (layer != 0) {
            const count: usize = if (self.attention.local) 1 else self.attention_queries.len;
            for (self.attention_queries[0..count], 0..) |*query, index|
                query.* = try row(self.weight(.attn_query), index, text.hidden_size);
        }
        if (layer >= text.loop_config.core_start and layer < text.loop_config.core_end) {
            const first_row = 2 * (layer - text.loop_config.core_start);
            for (std.enums.values(checkpoint.ControllerStream), &self.controller_query_rows) |stream, *query| {
                const bank: usize = @intFromBool(stream == .k or stream == .v);
                const lane: usize = @intFromBool(stream == .v or stream == .mlp);
                query.* = try row(&banks[bank], first_row + lane, text.hidden_size);
            }
        }
    }

    fn deinit(self: *Layer) void {
        for (&self.controller_query_rows) |*entry| if (entry.*) |*query| query.deinit();
        for (&self.attention_queries) |*entry| if (entry.*) |*query| query.deinit();
        for (&self.controllers) |*entry| if (entry.*) |*controller| controller.deinit();
        for (&self.weights) |*entry| if (entry.*) |*weight_tensor| weight_tensor.deinit();
        self.experts.deinit();
        self.attention.deinit();
    }
};

pub const Decoder = struct {
    runtime: *Runtime,
    text: checkpoint.TextConfig,
    endpoints: Endpoints,
    layers: [checkpoint.layer_count]Layer,
    schedule: [checkpoint.visit_count]checkpoint.Visit,
    controller_queries: [2]Tensor,
    visits_per_frame: usize = checkpoint.visit_count,

    pub fn load(a: std.mem.Allocator, runtime: *Runtime, source: *const checkpoint.Checkpoint) !Decoder {
        return loadServing(a, runtime, source, !@import("inkling2_attention_weights.zig").servingKeepsBf16Attention());
    }

    /// `q8_attention` keeps the attention projections as Q8 blocks, their
    /// only resident copy. Adapters were trained against the BF16 bits and
    /// load without it.
    pub fn loadServing(a: std.mem.Allocator, runtime: *Runtime, source: *const checkpoint.Checkpoint, q8_attention: bool) !Decoder {
        var result = try loadFrom(a, runtime, .{ .safetensors = source }, false, q8_attention);
        result.useServingSchedules();
        return result;
    }

    pub fn loadForTraining(a: std.mem.Allocator, runtime: *Runtime, source: *const checkpoint.Checkpoint) !Decoder {
        var result = try loadFrom(a, runtime, .{ .safetensors = source }, true, false);
        result.useAdapterNumerics();
        return result;
    }

    pub fn loadGguf(a: std.mem.Allocator, runtime: *Runtime, source: *const GgufModel) !Decoder {
        var result = try loadFrom(a, runtime, .{ .gguf = source }, false, false);
        result.useServingSchedules();
        var device: metal.MetalDeviceInfo = .{};
        if (metal.antfly_metal_device_info_get(&device) == 0) {
            // A command buffer can pin all the expert buffers it references.
            // Leave room for KV, scratch and driver allocations on small GPUs.
            const budget = device.recommended_max_working_set_size;
            if (budget != 0 and result.residentBytes() > budget - budget / 8)
                result.visits_per_frame = checkpoint.visit_count / 2;
        }
        return result;
    }

    fn loadFrom(a: std.mem.Allocator, runtime: *Runtime, source: Source, map_experts: bool, q8_attention: bool) !Decoder {
        var text = source.textConfig();
        text.model_type = "inkling2_loop_text";
        var result: Decoder = .{
            .runtime = runtime,
            .text = text,
            .schedule = try checkpoint.compileVisits(text),
            .endpoints = try switch (source) {
                // The vocabulary head takes the same Q8 storage unless
                // ANTFLY_INKLING2_METAL_BF16_HEAD=1.
                .safetensors => |weights| Endpoints.load(a, runtime, weights, q8_attention and
                    !@import("antfly_platform").env.getenvBoolDefault("ANTFLY_INKLING2_METAL_BF16_HEAD", false)),
                .gguf => |weights| Endpoints.loadGguf(a, runtime, weights),
            },
            .layers = undefined,
            .controller_queries = undefined,
        };
        errdefer result.endpoints.deinit();
        var scratch = std.heap.ArenaAllocator.init(a);
        defer scratch.deinit();
        result.controller_queries[0] = try upload(a, runtime, .f32, try source.queryBank(scratch.allocator(), false));
        errdefer result.controller_queries[0].deinit();
        result.controller_queries[1] = try upload(a, runtime, .f32, try source.queryBank(scratch.allocator(), true));
        errdefer result.controller_queries[1].deinit();
        var count: usize = 0;
        errdefer for (result.layers[0..count]) |*layer| layer.deinit();
        for (&result.layers, 0..) |*layer, index| {
            layer.* = try Layer.load(a, runtime, source, index, map_experts, q8_attention);
            count += 1;
            try layer.bindQueryRows(text, &result.controller_queries, index);
        }
        return result;
    }

    /// Serving uses the packed-expert and matrix schedules on every Apple GPU,
    /// whether the weights come from the released checkpoint or a GGUF:
    /// without them a 256-row prompt chunk spends three quarters of its GPU
    /// time in the scalar grouped expert projection.
    /// ANTFLY_METAL_DENSE_BF16_MATRIX and ANTFLY_METAL_ROUTED_EXPERT_MMA roll
    /// them back.
    pub fn useServingSchedules(self: *Decoder) void {
        self.setTunedSchedules(metal.appleSimdgroupDeviceDefault());
    }

    fn setTunedSchedules(self: *Decoder, tuned: bool) void {
        self.endpoints.prefer_matrix = tuned;
        for (&self.layers) |*layer| {
            layer.experts.tuned_packed = tuned;
            layer.attention.prefer_matrix = tuned;
            for (&layer.controllers) |*slot| if (slot.*) |*controller| {
                controller.prefer_matrix = tuned;
            };
        }
    }

    /// Training and its exported adapters share the shape-aware eager schedule.
    pub fn useAdapterNumerics(self: *Decoder) void {
        self.setTunedSchedules(false);
        self.endpoints.adapter_numerics = true;
        const short_dot_rows = moe.expertShortDotRows();
        for (&self.layers) |*layer| {
            layer.attention.adapter_numerics = true;
            layer.experts.adapter_numerics = true;
            layer.experts.short_dot_rows = short_dot_rows;
        }
    }

    pub fn deinit(self: *Decoder) void {
        for (&self.layers) |*layer| layer.deinit();
        for (&self.controller_queries) |*weight| weight.deinit();
        self.endpoints.deinit();
    }

    pub fn residentBytes(self: *const Decoder) usize {
        var bytes: usize = if (self.endpoints.adapter) |*f| f.bytes() else 0;
        for (&self.endpoints.weights) |*value| bytes += value.allocatedDeviceBytes() orelse value.deviceByteLen();
        for (&self.controller_queries) |*value| bytes += value.allocatedDeviceBytes() orelse value.deviceByteLen();
        for (&self.layers) |*layer| {
            bytes += layer.attention.residentBytes() + layer.experts.residentBytes();
            for (&layer.weights) |*entry| if (entry.*) |*value| {
                bytes += value.allocatedDeviceBytes() orelse value.deviceByteLen();
            };
            for (&layer.controllers) |*entry| if (entry.*) |*controller| {
                for ([_]*const Tensor{ &controller.down, &controller.gates }) |value|
                    bytes += value.allocatedDeviceBytes() orelse value.deviceByteLen();
            };
        }
        return bytes;
    }
};

const Temp = enum {
    key,
    value,
    raw,
    convolved_attention,
    convolved_expert,
    normalized,
    mix,
    message,
    pair,
    rank,
    gates,
    router,
    selected,
    route_weights,
    gate_up,
    activated,
    projected,
    logits,
};

fn tempDtype(kind: Temp) tensors.DType {
    return switch (kind) {
        .mix, .message, .gates, .router, .route_weights, .logits => .f32,
        .selected => .i32,
        else => .i16,
    };
}

pub const prefill_chunk_rows = 16;
const grouped_prefill_chunk_rows = 256;

fn groupedPrefillEnabled() bool {
    return @import("antfly_platform").env.getenvBoolDefault("ANTFLY_METAL_GROUPED_ROUTED_PREFILL", true);
}

pub fn preferredPrefillRows() u32 {
    return if (groupedPrefillEnabled()) grouped_prefill_chunk_rows else prefill_chunk_rows;
}

pub fn preferredPromptBatchRows(prompt_tokens: usize) u32 {
    const rows = preferredPrefillRows();
    // Wider batches amortize routed projections at medium lengths.
    // Keep the smaller batch where global attention dominates.
    if (rows == grouped_prefill_chunk_rows and prompt_tokens >= attention.RequestWorkspace.max_rows and prompt_tokens <= 16_384 and
        @import("antfly_platform").env.getenvBool("ANTFLY_METAL_ROUTED_EXPERT_MMA"))
        return attention.RequestWorkspace.max_rows;
    return rows;
}

pub fn preferredReductionRows(batch_rows: u32) u32 {
    return if (batch_rows > grouped_prefill_chunk_rows) 128 else batch_rows;
}

const TempArena = struct {
    const alignment = 256;
    offsets: [@typeInfo(Temp).@"enum".field_names.len]usize = undefined,
    groups_offset: usize = 0,
    bytes: usize = 0,

    fn reserve(self: *TempArena, elements: usize, dtype: tensors.DType) !usize {
        const offset = (try std.math.add(usize, self.bytes, alignment - 1)) & ~@as(usize, alignment - 1);
        self.bytes = try std.math.add(usize, offset, try std.math.mul(usize, elements, dtype.byteSize()));
        return offset;
    }

    fn init(elements: [@typeInfo(Temp).@"enum".field_names.len]usize, groups: usize, reduction_elements: usize) !TempArena {
        var arena: TempArena = .{};
        for (std.enums.values(Temp), elements, &arena.offsets) |kind, count, *offset| {
            if (kind == .logits) break;
            // The gate kernel finishes reading gate/up before down projects
            // from activated. Both projections use the same tracked range.
            offset.* = switch (kind) {
                .gate_up => try arena.reserve(@max(count, elements[@backingInt(Temp.projected)]), tempDtype(kind)),
                .projected => arena.offsets[@backingInt(Temp.gate_up)],
                else => try arena.reserve(count, tempDtype(kind)),
            };
        }
        if (groups > 0) arena.groups_offset = try arena.reserve(groups, .i32);
        // Router through expert reduction runs after attention has retired
        // its partials. Both phases can use the same arena tail.
        const reduction_bytes = try std.math.mul(usize, reduction_elements, @sizeOf(f32));
        const reduction_end = try std.math.add(usize, arena.offsets[@backingInt(Temp.router)], reduction_bytes);
        arena.bytes = @max(arena.bytes, reduction_end);
        return arena;
    }
};

const WorkPlan = struct {
    rows: u32,
    reduction_rows: u32,
    elements: [@typeInfo(Temp).@"enum".field_names.len]usize,
    attention: attention.RequestWorkspace.Plan,
    group_elements: usize,
    temps: TempArena,
    adapter_elements: usize = 0,
    adapter_offset: usize = 0,

    fn init(text: checkpoint.TextConfig, format: checkpoint.ExpertFormat, rows: u32, max_tokens: u32, reduction_rows: u32, adapter_numerics: bool, tuned_packed: bool) !WorkPlan {
        const width: usize = text.hidden_size;
        const count = @as(usize, rows) * width;
        var experts = moe.geometryForShape(text, format, rows, adapter_numerics);
        experts.tuned_packed = tuned_packed;
        const shape = try experts.scratchShape();
        const elements = std.EnumArray(Temp, usize).init(.{
            .key = count,
            .value = count,
            .raw = count,
            .convolved_attention = count,
            .convolved_expert = count,
            .normalized = count,
            .mix = count,
            .message = if (rows == 1 and !adapter_numerics)
                count * 4 * (text.loop_config.core_end - text.loop_config.core_start)
            else
                count,
            .pair = count * 2,
            .rank = @as(usize, rows) * text.loop_config.gate_rank,
            .gates = count * 2,
            .router = @as(usize, rows) * text.n_routed_experts,
            .selected = @intCast(shape.selected),
            .route_weights = @intCast(shape.weights),
            .gate_up = @intCast(shape.gate_up),
            .activated = @intCast(shape.activated),
            .projected = @intCast(shape.projected),
            .logits = if (rows == 1) text.unpadded_vocab_size else 0,
        });
        const groups = if (experts.ordered_dot or (rows > 1 and groupedPrefillEnabled())) try experts.groupElements() else 0;
        const attention_plan = try attention.RequestWorkspace.Plan.init(text, rows, max_tokens, reduction_rows);
        return .{
            .rows = rows,
            .reduction_rows = reduction_rows,
            .elements = elements.values,
            .attention = attention_plan,
            .group_elements = groups,
            .temps = try .init(elements.values, groups, @intCast(attention_plan.reduction_elements)),
        };
    }

    fn reserveAdapterScratch(self: *WorkPlan, model: *const Decoder) !void {
        if (!model.endpoints.adapter_numerics) return;
        const layout = @import("inkling2_attention_weights.zig");
        var elements: usize = 0;
        for (&model.layers) |*layer| {
            for (&layer.attention.adapters, layout.lora_projection_weights) |*slot, key| {
                if (slot.*) |*f| {
                    const input = if (key == .out) layout.projectionWidth(model.text, .q) else model.text.hidden_size;
                    elements = @max(elements, try f.scratchElements(input, self.rows));
                }
            }
        }
        // Every vocabulary projection uses the single-row decode workspace.
        if (self.rows == 1) {
            if (model.endpoints.adapter) |*f| elements = @max(elements, try f.scratchElements(model.text.hidden_size, 1));
        }
        if (elements != 0) {
            self.adapter_offset = try self.temps.reserve(elements, .f32);
            self.adapter_elements = elements;
        }
    }

    const Storage = struct {
        attention_offset: usize,
        temp_offset: usize,
        bytes: usize,
    };

    fn storage(self: WorkPlan, width: u32) !Storage {
        const stack_bytes = try Stack.deviceBytes(width, self.rows);
        const attention_offset = std.mem.alignForward(usize, stack_bytes, 256);
        const attention_end = try std.math.add(usize, attention_offset, self.attention.bytes);
        const temp_offset = std.mem.alignForward(usize, attention_end, 256);
        return .{
            .attention_offset = attention_offset,
            .temp_offset = temp_offset,
            .bytes = try std.math.add(usize, temp_offset, self.temps.bytes),
        };
    }

    fn storageCapacity(self: WorkPlan, width: u32, tail: ?WorkPlan) !usize {
        const tail_bytes = if (tail) |short| (try short.storage(width)).bytes else 0;
        return @max((try self.storage(width)).bytes, tail_bytes);
    }

    fn deviceBytes(self: WorkPlan, width: u32) !usize {
        return std.math.add(usize, (try self.storage(width)).bytes, try std.math.mul(usize, self.elements[@backingInt(Temp.logits)], @sizeOf(f32)));
    }
};

/// Exact requested device payloads. Metal allocation alignment and opaque
/// command storage are accounted for separately by the allocator.
pub const RequestPlan = struct {
    width: u32,
    bank: kv.BankConfig,
    decode: WorkPlan,
    prefill: ?WorkPlan,
    prefill_tail: ?WorkPlan = null,
    host_logit_count: u32,

    pub fn init(model: *const Decoder, max_tokens: u32) !RequestPlan {
        return initPrefill(model, max_tokens, 1);
    }

    pub fn initPrefill(model: *const Decoder, max_tokens: u32, prefill_rows: u32) !RequestPlan {
        return initWithFormat(model, max_tokens, prefill_rows, .bf16);
    }

    pub fn initWithFormat(model: *const Decoder, max_tokens: u32, prefill_rows: u32, format: kv.PlaneFormat) !RequestPlan {
        return initWithReductionRows(model, max_tokens, prefill_rows, prefill_rows, format);
    }

    pub fn initWithReductionRows(model: *const Decoder, max_tokens: u32, prefill_rows: u32, reduction_rows: u32, format: kv.PlaneFormat) !RequestPlan {
        var plan = try initForGeometry(model.text, model.layers[0].experts.format, max_tokens, prefill_rows, reduction_rows, format, model.endpoints.adapter_numerics, model.layers[0].experts.tuned_packed);
        try plan.decode.reserveAdapterScratch(model);
        if (plan.prefill) |*prefill| try prefill.reserveAdapterScratch(model);
        return plan;
    }

    /// Admission depends only on checkpoint geometry and representation.
    fn initForGeometry(text: checkpoint.TextConfig, experts: checkpoint.ExpertFormat, max_tokens: u32, prefill_rows: u32, reduction_rows: u32, format: kv.PlaneFormat, adapter_numerics: bool, tuned_packed: bool) !RequestPlan {
        if (max_tokens == 0 or max_tokens > text.model_max_length or prefill_rows == 0 or
            reduction_rows == 0 or reduction_rows > prefill_rows or
            prefill_rows > @min(attention.RequestWorkspace.max_rows, max_tokens)) return error.InvalidInkling2Context;
        return .{
            .width = text.hidden_size,
            .host_logit_count = text.unpadded_vocab_size,
            .bank = .{
                .layout = .{ .page_tokens = 16, .window_tokens = text.sliding_window_size, .max_tokens = max_tokens, .max_append_tokens = prefill_rows },
                .full_slots = checkpoint.full_slot_count,
                .sliding_slots = checkpoint.sliding_slot_count,
                .kv_heads = text.num_key_value_heads,
                .head_dim = text.head_dim,
                .full_format = format,
            },
            .decode = try .init(text, experts, 1, max_tokens, 1, adapter_numerics, tuned_packed),
            .prefill = if (prefill_rows == 1) null else try .init(text, experts, prefill_rows, max_tokens, reduction_rows, adapter_numerics, tuned_packed),
        };
    }

    pub fn withPrefillTail(self: RequestPlan, model: *const Decoder, tail_rows: u32) !RequestPlan {
        if (tail_rows < 2) return self;
        const main = self.prefill orelse return error.InvalidShape;
        if (tail_rows >= main.rows) return error.InvalidShape;
        var result = self;
        result.prefill_tail = try .init(model.text, model.layers[0].experts.format, tail_rows, @intCast(self.bank.layout.max_tokens), @min(tail_rows, main.reduction_rows), model.endpoints.adapter_numerics, model.layers[0].experts.tuned_packed);
        try result.prefill_tail.?.reserveAdapterScratch(model);
        return result;
    }

    pub fn withDeviceSelection(self: RequestPlan) RequestPlan {
        var result = self;
        result.host_logit_count = 0;
        return result;
    }

    pub fn hostLogitBytes(self: RequestPlan) usize {
        return @as(usize, self.host_logit_count) * @sizeOf(f32);
    }

    pub fn prefillWorkspaceBytes(self: RequestPlan) !usize {
        const main = self.prefill orelse return 0;
        return main.storageCapacity(self.width, self.prefill_tail);
    }

    pub fn deviceBytes(self: RequestPlan) !usize {
        const bytes = try std.math.add(usize, try State.deviceBytes(self.bank, self.width), try self.decode.deviceBytes(self.width));
        return std.math.add(usize, bytes, try self.prefillWorkspaceBytes());
    }
};

const Work = struct {
    adapter_scratch: ?Tensor,
    storage: Tensor,
    stack: Stack,
    attention: attention.RequestWorkspace,
    groups: ?Tensor,
    temps: [@typeInfo(Temp).@"enum".field_names.len]Tensor,

    fn init(a: std.mem.Allocator, runtime: *Runtime, width: u32, plan: WorkPlan, tail: ?WorkPlan) !Work {
        var storage = try allocate(a, runtime, .u8, try plan.storageCapacity(width, tail), .private);
        defer storage.deinit();
        return bind(a, runtime, width, plan, &storage);
    }

    fn bind(a: std.mem.Allocator, runtime: *Runtime, width: u32, plan: WorkPlan, backing: *const Tensor) !Work {
        var result: Work = undefined;
        const layout = try plan.storage(width);
        result.storage = try backing.retainedTypedView(0, &.{std.math.cast(i32, backing.deviceByteLen()) orelse return error.InvalidShape}, .u8);
        errdefer result.storage.deinit();
        if (layout.bytes > result.storage.deviceByteLen()) return error.InvalidShape;
        result.stack = try Stack.bind(&result.storage, 0, width, plan.rows);
        errdefer result.stack.deinit();
        result.attention = try .init(a, runtime, plan.attention, .{ .arena = &result.storage, .offset = layout.attention_offset }, .{ .arena = &result.storage, .offset = layout.temp_offset + plan.temps.offsets[@backingInt(Temp.router)] });
        errdefer result.attention.deinit();
        var initialized: usize = 0;
        errdefer for (result.temps[0..initialized]) |*tensor| tensor.deinit();
        for (&result.temps, std.enums.values(Temp), plan.elements, 0..) |*tensor, kind, elements, index| {
            if (elements == 0) break;
            const dtype = tempDtype(kind);
            tensor.* = if (kind == .logits)
                try allocate(a, runtime, dtype, elements, .shared)
            else
                try result.storage.retainedTypedView(layout.temp_offset + plan.temps.offsets[index], &.{std.math.cast(i32, elements) orelse return error.InvalidShape}, dtype);
            initialized += 1;
        }
        result.adapter_scratch = if (plan.adapter_elements != 0)
            try result.storage.retainedTypedView(layout.temp_offset + plan.adapter_offset, &.{std.math.cast(i32, plan.adapter_elements) orelse return error.InvalidShape}, .f32)
        else
            null;
        errdefer if (result.adapter_scratch) |*scratch| scratch.deinit();
        result.groups = if (plan.group_elements > 0)
            try result.storage.retainedTypedView(layout.temp_offset + plan.temps.groups_offset, &.{std.math.cast(i32, plan.group_elements) orelse return error.InvalidShape}, .i32)
        else
            null;
        return result;
    }

    fn deinit(self: *Work) void {
        if (self.adapter_scratch) |*scratch| scratch.deinit();
        if (self.groups) |*groups| groups.deinit();
        const count = if (self.stack.rows == 1) self.temps.len else @backingInt(Temp.logits);
        for (self.temps[0..count]) |*tensor| tensor.deinit();
        self.attention.deinit();
        self.stack.deinit();
        self.storage.deinit();
    }

    fn get(self: *Work, key: Temp) *Tensor {
        return &self.temps[@backingInt(key)];
    }
};

pub const PrefixPart = union(enum) {
    tokens: []const i32,
    embeddings: struct { tensor: *const Tensor, start: usize, count: usize },

    pub fn rows(self: PrefixPart) usize {
        return switch (self) {
            .tokens => |tokens| tokens.len,
            .embeddings => |values| values.count,
        };
    }

    pub fn slice(self: PrefixPart, start: usize, count: usize) PrefixPart {
        std.debug.assert(start <= self.rows() and count <= self.rows() - start);
        return switch (self) {
            .tokens => |tokens| .{ .tokens = tokens[start..][0..count] },
            .embeddings => |values| .{ .embeddings = .{
                .tensor = values.tensor,
                .start = values.start + start,
                .count = count,
            } },
        };
    }
};

pub const ExpertState = @import("../finetune/sequence_metal_tape.zig").ExpertState;

pub const Request = struct {
    /// Preserve the training reduction schedule when its reference sequence is tiled.
    teacher_forced: bool = false,
    expert_trace: ?[]ExpertState = null,
    visit_trace: ?[]Tensor = null,
    first_layer_trace: ?*[21]Tensor = null,
    trace_start: u32 = 0,
    model: *const Decoder,
    state: State,
    decode: Work,
    prefill: ?Work,
    prefill_tail: ?WorkPlan,
    host_logits: ?[]f32,
    allocator: std.mem.Allocator,

    /// Initialize the request in its final storage so that KV's metadata pools
    /// retain stable addresses across submissions.
    pub fn init(self: *Request, a: std.mem.Allocator, model: *const Decoder, max_tokens: u32) !void {
        try self.initWithPlan(a, model, try RequestPlan.init(model, max_tokens));
    }

    pub fn initWithPlan(self: *Request, a: std.mem.Allocator, model: *const Decoder, plan: RequestPlan) !void {
        const runtime = model.runtime;
        self.* = .{ .model = model, .state = undefined, .decode = undefined, .prefill = null, .prefill_tail = plan.prefill_tail, .host_logits = null, .allocator = a };
        if (plan.host_logit_count != 0) self.host_logits = try a.alloc(f32, plan.host_logit_count);
        errdefer if (self.host_logits) |logits| a.free(logits);
        self.decode = try .init(a, runtime, plan.width, plan.decode, null);
        errdefer self.decode.deinit();
        if (plan.prefill) |batch| self.prefill = try .init(a, runtime, plan.width, batch, plan.prefill_tail);
        errdefer if (self.prefill) |*batch| batch.deinit();
        try self.state.init(a, runtime, plan.bank, plan.width);
    }

    pub fn deinit(self: *Request) void {
        self.state.deinit();
        self.releasePrefill();
        self.decode.deinit();
        if (self.host_logits) |logits| self.allocator.free(logits);
    }

    fn prepareBankMessages(self: *Request, work: *Work) !void {
        const text = self.model.text;
        const queries: u32 = 2 * @as(u32, text.loop_config.core_end - text.loop_config.core_start);
        for (&self.model.controller_queries, 0..) |*bank, index| {
            var messages = try row(work.get(.message), index, @as(usize, queries) * text.hidden_size);
            defer messages.deinit();
            try work.stack.mixBankQueries(self.model.runtime, text.rms_norm_eps, queries, bank, &messages);
        }
    }

    fn control(self: *Request, work: *Work, layer_index: usize, stream: checkpoint.ControllerStream, dest: *const Tensor, gamma: *const Tensor, output: *Tensor) !void {
        const runtime = self.model.runtime;
        const eps = self.model.text.rms_norm_eps;
        const layer = &self.model.layers[layer_index];
        var message_view: ?Tensor = null;
        defer if (message_view) |*view| view.deinit();
        const message = if (work.stack.rows == 1 and !work.stack.adapter_numerics) block: {
            const loop = self.model.text.loop_config;
            const bank: usize = @intFromBool(stream == .k or stream == .v);
            const lane: usize = @intFromBool(stream == .v or stream == .mlp);
            const index = bank * 2 * (loop.core_end - loop.core_start) + 2 * (layer_index - loop.core_start) + lane;
            message_view = try row(work.get(.message), index, self.model.text.hidden_size);
            break :block &message_view.?;
        } else block: {
            const query = if (layer.controller_query_rows[@backingInt(stream)]) |*value| value else return error.InvalidInkling2Schedule;
            try work.stack.mixBank(runtime, eps, query, work.get(.message));
            break :block work.get(.message);
        };
        const ctrl = if (layer.controllers[@backingInt(stream)]) |*value| value else return error.InvalidInkling2Schedule;
        try ctrl.encode(runtime, work.stack.rows, work.stack.adapter_numerics, eps, dest, message, gamma, .{
            .pair = work.get(.pair),
            .rank = work.get(.rank),
            .gates = work.get(.gates),
        }, output);
    }

    fn traceRows(self: *Request, src: *const Tensor, dst: *Tensor, rows: u32) !void {
        const width: u32 = @intCast(src.elemCount() / rows);
        const elements: u32 = rows * width;
        var view = try dst.retainedView(@as(usize, self.trace_start) * width * 4, @as(usize, elements) * 4, &.{@intCast(elements)});
        defer view.deinit();
        var t = @import("../finetune/sequence_metal_tape.zig").Tape.init(self.model.runtime, false);
        defer t.deinit();
        try t.copy(false, src, &view, rows, width, width, 0, false, false);
    }

    fn visit(self: *Request, work: *Work, pending: *kv.Append, op: checkpoint.Visit, boundary: bool, visit_index: usize) !void {
        const text = self.model.text;
        const runtime = self.model.runtime;
        const eps = text.rms_norm_eps;
        const layer = &self.model.layers[op.weight_layer];
        const local = layer.attention.local;
        const looped = op.pass != 0;
        // The expert and final normalization reuse the query input after
        // attention has consumed it. Both controllers also reuse the F32 mix.
        const destinations = [_]*Tensor{ work.get(.normalized), work.get(.key), work.get(.value) };
        for ([_]checkpoint.ControllerStream{ .attn, .k, .v }, [_]Layer.Weight{ .q_norm, .k_norm, .v_norm }, destinations, 0..) |stream, norm, dest, index| {
            if (local and !looped and index != 0) break;
            const gamma = layer.weight(if (local) .q_norm else norm);
            if (op.weight_layer == 0) {
                try metal.rowRmsBf16(runtime, work.stack.rows, text.hidden_size, eps, work.stack.current(), gamma, dest, work.stack.adapter_numerics);
                continue;
            }
            if (!looped or !local or index == 0) {
                const query = if (layer.attention_queries[index]) |*value| value else return error.InvalidInkling2Schedule;
                if (looped) {
                    try work.stack.mix(runtime, eps, query, null, work.get(.mix));
                } else try work.stack.mix(runtime, eps, query, gamma, dest);
            }
            if (looped) try self.control(work, op.weight_layer, stream, work.get(.mix), gamma, dest);
        }
        const first_trace = if (op.weight_layer == 0 and op.pass == 0) self.first_layer_trace else null;
        if (first_trace) |trace| {
            try self.traceRows(work.stack.current(), &trace[0], work.stack.rows);
            try self.traceRows(destinations[0], &trace[1], work.stack.rows);
        }
        const binding = try self.state.binding(pending, .{ .group = op.group, .slot = op.slot });
        var attention_work = work.attention.bind(local);
        attention_work.full_relative_logits = first_trace != null;
        const projection_rows = if (self.teacher_forced) @as(u32, @intCast(pending.sequence.committed_tokens)) + work.stack.rows else work.stack.rows;
        try layer.attention.encode(runtime, text, pending, .{
            .logical_rows = projection_rows,
            .adapter_scratch = if (work.adapter_scratch) |*scratch| scratch else null,
            .query = destinations[0],
            .key = if (local and !looped) destinations[0] else destinations[1],
            .value = if (local and !looped) destinations[0] else destinations[2],
        }, binding.page_ids, binding.planes, binding.history, attention_work, work.get(.raw));
        try self.state.convolveResidual(pending, text.hidden_size, work.get(.raw), layer.weight(.attn_taps), binding.attention_residual, work.stack.adapter_numerics, work.get(.convolved_attention));

        if (first_trace) |trace| {
            const attn = work.attention.bind(local);
            try self.traceRows(attn.heads, &trace[2], work.stack.rows);
            try self.traceRows(attn.normalized_query, &trace[7], work.stack.rows);
            try self.traceRows(attn.relative_logits, &trace[10], work.stack.rows);
            try self.traceRows(attn.projected.sink, &trace[11], work.stack.rows);
            try self.traceRows(attn.projected.gate, &trace[12], work.stack.rows);
            try self.traceRows(attn.projected.key, &trace[13], work.stack.rows);
            try self.traceRows(attn.projected.value, &trace[14], work.stack.rows);
            try self.traceRows(attn.projected.query, &trace[15], work.stack.rows);
            if (binding.planes.format != .bf16) return error.UnsupportedTrainingCacheFormat;
            const kv_width: usize = @as(usize, text.num_key_value_heads) * text.head_dim;
            const page_tokens = pending.sequence.layout.page_tokens;
            var t = @import("../finetune/sequence_metal_tape.zig").Tape.init(runtime, false);
            defer t.deinit();
            for (0..work.stack.rows) |r| {
                const position = pending.sequence.committed_tokens + r;
                const page = pending.pageId(op.group, position / page_tokens) orelse return error.InvalidKvRange;
                const source = (@as(usize, page) * page_tokens + position % page_tokens) * kv_width * 2;
                for ([_]*const Tensor{ binding.planes.key, binding.planes.value }, 8..) |plane, index| {
                    var stored_row = try plane.retainedView(source, kv_width * 2, &.{@intCast(kv_width)});
                    defer stored_row.deinit();
                    var dst = try trace[index].retainedView((self.trace_start + r) * kv_width * 4, kv_width * 4, &.{@intCast(kv_width)});
                    defer dst.deinit();
                    try t.copy(false, &stored_row, &dst, 1, @intCast(kv_width), @intCast(kv_width), 0, false, false);
                }
            }
            try self.traceRows(work.get(.raw), &trace[3], work.stack.rows);
            try self.traceRows(work.get(.convolved_attention), &trace[4], work.stack.rows);
        }
        const completed = work.stack.depth + @intFromBool(boundary);
        const previous = if (boundary) null else work.stack.current();
        const gamma = layer.weight(.mlp_norm);
        try work.stack.mixPartial(runtime, eps, completed, work.get(.convolved_attention), previous, layer.weight(.mlp_query), if (looped) null else gamma, work.get(if (looped) .mix else .normalized));
        if (looped) try self.control(work, op.weight_layer, .mlp, work.get(.mix), gamma, work.get(.normalized));
        if (first_trace) |trace| try self.traceRows(work.get(.normalized), &trace[5], work.stack.rows);
        // Normally the down projection reuses the gate/up scratch. Keep the
        // first expert's gate values alive until a diagnostic trace reads them.
        var saved_gate = if (first_trace != null) try Tensor.deviceAllocateTyped(self.allocator, runtime, .i16, .private, &.{@intCast(work.get(.gate_up).elemCount())}) else null;
        defer if (saved_gate) |*gate| gate.deinit();
        const gate_up = if (saved_gate) |*gate| gate else work.get(.gate_up);
        try layer.experts.encode(runtime, text, work.stack.rows, projection_rows, work.get(.normalized), work.get(.router), .{
            .selected = work.get(.selected),
            .weights = work.get(.route_weights),
            .gate_up = gate_up,
            .activated = work.get(.activated),
            .projected = work.get(.projected),
            .groups = if (work.groups) |*groups| groups else null,
        }, work.get(.raw));
        if (self.expert_trace) |states| {
            const s = &states[visit_index];
            for ([_]*const Tensor{ work.get(.normalized), work.get(.selected), work.get(.route_weights) }, [_]*Tensor{ &s.input, &s.ids, &s.weights }) |src, target| {
                const bytes = src.deviceByteLen();
                var dst = try target.retainedView((bytes / work.stack.rows) * self.trace_start, bytes, &.{@intCast(src.elemCount())});
                defer dst.deinit();
                try src.copyInto(&dst);
            }
        }
        if (first_trace) |trace| {
            try self.traceRows(work.get(.raw), &trace[6], work.stack.rows);
            for ([_]*Tensor{ work.get(.router), work.get(.route_weights), gate_up, work.get(.activated), work.get(.projected) }, trace[16..]) |src, *dest|
                try self.traceRows(src, dest, work.stack.rows);
        }
        try self.state.convolveResidual(pending, text.hidden_size, work.get(.raw), layer.weight(.mlp_taps), binding.expert_residual, work.stack.adapter_numerics, work.get(.convolved_expert));
        try work.stack.finish(runtime, boundary, work.get(.convolved_attention), work.get(.convolved_expert));
    }

    const Input = union(enum) {
        token: u32,
        prefix: []const PrefixPart,
    };

    const Output = union(enum) { none, logits, greedy, features: *Tensor };

    fn run(self: *Request, work: *Work, input: Input, output: Output) !void {
        const runtime = self.model.runtime;
        var pending = try self.state.prepare(work.stack.rows);
        defer pending.abort();
        try metal.beginFrame(runtime);
        errdefer metal.cancelFrame(runtime) catch {};
        work.stack.adapter_numerics = self.model.endpoints.adapter_numerics;
        const hidden = work.stack.reset();
        switch (input) {
            .token => |token| try self.model.endpoints.embed(runtime, token, hidden),
            .prefix => |parts| try self.encodePrefix(parts, hidden),
        }
        // The typed visit kernels register their physical read/write spans.
        // Keep the scope outside prefix blits and the final scalar readback.
        const text = self.model.text;
        const core_start = text.loop_config.core_start;
        var predecessor = false;
        errdefer if (predecessor) metal.waitFrame(runtime) catch {};
        const overlap = self.model.visits_per_frame < self.model.schedule.len and metal.pipelinedDecodeFrameEnabled();
        var start: usize = 0;
        while (start < self.model.schedule.len) {
            const end = @min(start + self.model.visits_per_frame, self.model.schedule.len);
            try metal.pushPlannedComputeBarrierSuppression(runtime);
            try metal.beginPlannedComputeScope(runtime, @backingInt(metal.ComputeSource.layer), .layer);
            for (self.model.schedule[start..end], start..) |op, i| {
                const boundary = op.weight_layer % text.n_layers_per_attn_res_block == 0;
                try work.stack.advance(op, core_start, boundary);
                // The two completed blocks stay immutable until the next pass.
                if (work.stack.rows == 1 and !work.stack.adapter_numerics and op.preludeAction(core_start) == .restore)
                    try self.prepareBankMessages(work);
                try self.visit(work, &pending, op, boundary, i);
                if (self.visit_trace) |capture| {
                    try self.traceRows(work.stack.current(), &capture[i], work.stack.rows);
                }
            }
            try metal.endPlannedComputeScope(runtime);
            try metal.popPlannedComputeBarrierSuppression(runtime);
            start = end;
            if (end < self.model.schedule.len) {
                if (predecessor) {
                    predecessor = false;
                    try metal.waitFrame(runtime);
                }
                try metal.submitFrame(runtime);
                if (overlap) predecessor = true else try metal.waitFrame(runtime);
                try metal.beginFrame(runtime);
            }
        }
        if (output != .none) {
            const logits = self.decode.get(.logits);
            const stack = &work.stack;
            const sources: u32 = @intCast(stack.depth + 1);
            if (output == .features) {
                try self.model.endpoints.features(runtime, stack.rows, &stack.backing, stack.current(), sources, stack.rows, stack.indices, output.features);
            } else if (stack.rows == 1) {
                try self.model.endpoints.logits(runtime, &stack.backing, stack.current(), sources, 1, stack.indices, self.decode.get(.normalized), logits, if (self.decode.adapter_scratch) |*scratch| scratch else null);
            } else {
                const bytes = @as(usize, stack.width) * @sizeOf(u16);
                const offset = @as(usize, stack.rows - 1) * bytes;
                const extent: i32 = @intCast(stack.width);
                var blocks = try stack.backing.retainedView(offset, stack.backing.deviceByteLen() - offset, &.{@intCast((stack.backing.deviceByteLen() - offset) / @sizeOf(u16))});
                defer blocks.deinit();
                var last = try stack.current().retainedView(offset, bytes, &.{extent});
                defer last.deinit();
                try self.model.endpoints.logits(runtime, &blocks, &last, sources, stack.rows, stack.indices, self.decode.get(.normalized), logits, if (self.decode.adapter_scratch) |*scratch| scratch else null);
            }
            if (output == .greedy and metal.antfly_metal_decode_runtime_encode_argmax_from_logits_device(
                runtime,
                logits.deviceHandle(),
                logits.deviceByteOffset(),
                self.model.text.unpadded_vocab_size,
            ) != 0) return error.MetalKernelDispatchFailed;
        }
        if (predecessor) {
            predecessor = false;
            try metal.waitFrame(runtime);
        }
        try metal.submitFrame(runtime);
        try self.state.publish(&pending);
    }

    pub fn append(self: *Request, token: u32) !void {
        try self.run(&self.decode, .{ .token = token }, .none);
    }

    fn encodePrefix(self: *Request, parts: []const PrefixPart, hidden: *Tensor) !void {
        const width = self.model.text.hidden_size;
        const row_bytes = @as(usize, width) * @sizeOf(u16);
        var offset: usize = 0;
        for (parts) |part| {
            switch (part) {
                .tokens => |tokens| {
                    if (tokens.len > 0) {
                        const bytes = tokens.len * row_bytes;
                        const elements: i32 = @intCast(bytes / @sizeOf(u16));
                        var destination = try hidden.retainedView(offset * row_bytes, bytes, &.{elements});
                        defer destination.deinit();
                        try self.model.endpoints.embedRows(self.model.runtime, tokens, &destination);
                    }
                },
                .embeddings => |values| {
                    const source = values.tensor;
                    if (!source.isDevice() or source.dtype != .i16 or
                        values.start > source.deviceByteLen() / row_bytes or
                        values.count > source.deviceByteLen() / row_bytes - values.start)
                        return error.InvalidShape;
                    if (values.count > 0) {
                        const bytes = values.count * row_bytes;
                        const elements: i32 = @intCast(bytes / @sizeOf(u16));
                        var image_rows = try source.retainedView(values.start * row_bytes, bytes, &.{elements});
                        defer image_rows.deinit();
                        var destination = try hidden.retainedView(offset * row_bytes, bytes, &.{elements});
                        defer destination.deinit();
                        try image_rows.copyInto(&destination);
                    }
                },
            }
            offset += part.rows();
        }
    }

    pub fn appendPrefix(self: *Request, parts: []const PrefixPart) !void {
        return self.runPrefix(parts, .none);
    }

    pub fn appendPrefixGreedy(self: *Request, parts: []const PrefixPart) !u32 {
        try self.runPrefix(parts, .greedy);
        return metal.readDecoderTokenId(self.model.runtime) orelse error.MetalKernelDispatchFailed;
    }

    fn runPrefix(self: *Request, parts: []const PrefixPart, output: Output) !void {
        var rows: usize = 0;
        for (parts) |part| rows = try std.math.add(usize, rows, part.rows());
        if (rows == 1) return self.run(&self.decode, .{ .prefix = parts }, output);
        if (self.prefill) |*current| {
            if (rows == current.stack.rows) return self.run(current, .{ .prefix = parts }, output);
        }
        const tail = self.prefill_tail orelse return error.InvalidShape;
        if (rows != tail.rows) return error.InvalidShape;
        // Completed frames have released their bindings. Rebind the same
        // arena to the shorter row layout before retiring the wide views.
        const current = if (self.prefill) |*work| work else return error.InvalidShape;
        const next = try Work.bind(self.allocator, self.model.runtime, self.model.text.hidden_size, tail, &current.storage);
        current.deinit();
        self.prefill = next;
        self.prefill_tail = null;
        try self.run(&self.prefill.?, .{ .prefix = parts }, output);
    }

    pub fn appendTokens(self: *Request, tokens: []const i32) !void {
        return self.appendPrefix(&.{.{ .tokens = tokens }});
    }

    pub fn appendEmbeddings(self: *Request, image_rows: *const Tensor, rows: u32) !void {
        if (image_rows.deviceByteLen() != @as(usize, rows) * self.model.text.hidden_size * @sizeOf(u16))
            return error.InvalidShape;
        return self.appendPrefix(&.{.{ .embeddings = .{ .tensor = image_rows, .start = 0, .count = rows } }});
    }

    pub fn prefillWorkspaceBytes(self: *const Request) usize {
        return if (self.prefill) |*work| work.storage.deviceByteLen() else 0;
    }

    pub fn releasePrefill(self: *Request) void {
        if (self.prefill) |*batch| batch.deinit();
        self.prefill = null;
        self.prefill_tail = null;
    }

    /// Capture the frozen readout before vocabulary projection and softcapping.
    pub fn appendTrainingFeatures(self: *Request, tokens: []const i32, destination: *Tensor) !void {
        if (destination.dtype != .i16 or destination.elemCount() != tokens.len * self.model.text.hidden_size) return error.InvalidShape;
        try self.runPrefix(&.{.{ .tokens = tokens }}, .{ .features = destination });
    }

    pub fn step(self: *Request, token: u32) ![]const f32 {
        const logits = self.host_logits orelse return error.HostLogitsNotAdmitted;
        try self.run(&self.decode, .{ .token = token }, .logits);
        try self.decode.get(.logits).downloadF32Into(logits);
        return logits;
    }

    pub fn stepGreedy(self: *Request, token: u32) !u32 {
        try self.run(&self.decode, .{ .token = token }, .greedy);
        return metal.readDecoderTokenId(self.model.runtime) orelse error.MetalKernelDispatchFailed;
    }
};

/// Largest logit difference the released-checkpoint test accepts between
/// prefill chunkings under the serving matrix schedules (measured on an M4
/// Max: 0.49 between row-at-a-time and one 16-row chunk, 1.27 between
/// 64-row and 256-row chunks of 273 tokens; same winners).
const serving_batch_logit_tolerance: f32 = 2.0;

test "Inkling Metal resident decoder runs the released text checkpoint" {
    try built_architectures.skipUnless(.inkling2);
    if (!@import("build_options").enable_metal or !metal.metalDeviceAvailable()) return error.SkipZigTest;
    const dir = @import("antfly_platform").env.getenv("ANTFLY_INKLING2_METAL_MODEL_DIR") orelse return error.SkipZigTest;
    const a = std.testing.allocator;
    const platform = @import("antfly_platform");
    const time = platform.time;
    const load_start = time.monotonicNs();
    const MetalSession = @import("inkling2_session_metal.zig").Runtime;
    const session = load: {
        var source = try checkpoint.Checkpoint.open(a, dir);
        defer source.deinit();
        break :load try MetalSession.loadCheckpoint(a, &source);
    };
    defer session.close();
    const resident = MetalSession.fromSession(session) orelse return error.Inkling2FixtureRequired;
    const decoder = &resident.model;
    try std.testing.expect(resident.resident_bytes > 0);
    std.debug.print("Inkling Metal resident text model loaded in {d:.3}s, {d} visits, {d} resident bytes\n", .{
        @as(f64, @floatFromInt(time.monotonicNs() - load_start)) / 1e9, decoder.schedule.len, resident.resident_bytes,
    });
    var request: Request = undefined;
    try request.init(a, decoder, 8);
    defer request.deinit();
    // Start from the same token as the released CUDA decoder test.
    var token: u32 = 42;
    for (1..5) |position| {
        const step_start = time.monotonicNs();
        const logits = try request.step(token);
        try std.testing.expectEqual(@as(usize, decoder.text.unpadded_vocab_size), logits.len);
        var next: usize = 0;
        for (logits, 0..) |score, index| {
            try std.testing.expect(std.math.isFinite(score));
            if (score > logits[next]) next = index;
        }
        try std.testing.expect(logits[next] > 0);
        try std.testing.expectEqual(position, request.state.sequence.committed_tokens);
        std.debug.print("Inkling Metal text position={d} token={d} next={d} peak={d:.5} latency_ms={d:.3} gpu_ms={d:.3}\n", .{
            position,                                                                token, next, logits[next], @as(f64, @floatFromInt(time.monotonicNs() - step_start)) / 1e6,
            @as(f64, @floatFromInt(metal.lastFrameGpuNanos(decoder.runtime))) / 1e6,
        });
        token = @intCast(next);
    }

    const prefix = [_]i32{ 42, 34851, 220, 110104, 42, 34851, 220, 110104, 42, 34851, 220, 110104, 42, 34851, 220, 110104 };
    const last: u32 = 1541;
    var serial: Request = undefined;
    try serial.init(a, decoder, prefix.len + 2);
    defer serial.deinit();
    const serial_start = time.monotonicNs();
    for (prefix) |id| try serial.append(@intCast(id));
    const serial_ns = time.monotonicNs() - serial_start;
    const reference = try serial.step(last);

    var batched: Request = undefined;
    try batched.initWithPlan(a, decoder, try RequestPlan.initPrefill(decoder, prefix.len + 1, prefix.len));
    defer batched.deinit();
    const batch_start = time.monotonicNs();
    try batched.appendTokens(&prefix);
    const batch_ns = time.monotonicNs() - batch_start;
    if (batched.prefill.?.groups) |*table| {
        const words = try a.alloc(u32, table.deviceByteLen() / @sizeOf(u32));
        defer a.free(words);
        try table.downloadBytesInto(std.mem.sliceAsBytes(words));
        const routes = prefix.len * decoder.text.num_experts_per_tok;
        const stride = words.len / routes;
        var grouped_rows: usize = 0;
        for (0..routes) |i| {
            const count = words[i * stride];
            if (count > 1 and count < stride) grouped_rows += count;
        }
        std.debug.print("Inkling Metal grouped expert rows {d}/{d} in the last prefill visit\n", .{ grouped_rows, routes });
    }
    const candidate = try batched.step(last);
    try std.testing.expectEqual(prefix.len + 1, batched.state.sequence.committed_tokens);
    const argmax = @import("../backends/activations.zig").argmax;
    try std.testing.expectEqual(argmax(reference), argmax(candidate));
    var max_delta: f32 = 0;
    for (reference, candidate) |expected, actual| {
        try std.testing.expect(std.math.isFinite(actual));
        max_delta = @max(max_delta, @abs(expected - actual));
    }
    // The untuned schedule is batch invariant. Serving's matrix schedules
    // order a batch's reductions by tile, so only the winner and a bounded
    // logit difference carry over from row-at-a-time decoding.
    const batch_invariant = !decoder.layers[0].experts.tuned_packed;
    try std.testing.expect(decoder.layers[0].experts.tuned_packed == metal.appleSimdgroupDeviceDefault());
    if (batch_invariant) try std.testing.expectEqualSlices(f32, reference, candidate) else try std.testing.expect(max_delta < serving_batch_logit_tolerance);
    std.debug.print("Inkling Metal prefill rows={d} serial_ms={d:.3} batched_ms={d:.3} peak_id={d} max_logit_delta={d:.5}\n", .{
        prefix.len, @as(f64, @floatFromInt(serial_ns)) / 1e6, @as(f64, @floatFromInt(batch_ns)) / 1e6, argmax(candidate), max_delta,
    });

    if (groupedPrefillEnabled()) {
        const reference_rows = 64;
        const tail_rows = 17;
        var tokens: [grouped_prefill_chunk_rows + tail_rows]i32 = undefined;
        for (&tokens, 0..) |*id, i| id.* = prefix[i % prefix.len];
        var baseline: Request = undefined;
        try baseline.initWithPlan(a, decoder, try RequestPlan.initPrefill(decoder, tokens.len + 1, reference_rows));
        defer baseline.deinit();
        const base_start = time.monotonicNs();
        var offset: usize = 0;
        while (offset + reference_rows <= tokens.len) : (offset += reference_rows)
            try baseline.appendTokens(tokens[offset..][0..reference_rows]);
        for (tokens[offset..]) |id| try baseline.append(@intCast(id));
        const baseline_ns = time.monotonicNs() - base_start;
        const baseline_logits = try baseline.step(last);

        var large: Request = undefined;
        const wide = try RequestPlan.initPrefill(decoder, tokens.len + 1, grouped_prefill_chunk_rows);
        const tiled = try RequestPlan.initWithReductionRows(decoder, tokens.len + 1, grouped_prefill_chunk_rows, 16, .bf16);
        const wide_bytes = try wide.deviceBytes();
        const tiled_bytes = try tiled.deviceBytes();
        // Short prompts may fit both attention variants in the same arena
        // tail already reserved for the router and expert reductions.
        std.debug.print("Inkling Metal grouped prefill workspace bytes wide={d} tiled={d}\n", .{ wide_bytes, tiled_bytes });
        try std.testing.expect(tiled_bytes <= wide_bytes);
        const long_wide = try RequestPlan.initPrefill(decoder, 32_768, grouped_prefill_chunk_rows);
        const long_tiled = try RequestPlan.initWithReductionRows(decoder, 32_768, grouped_prefill_chunk_rows, 16, .bf16);
        try std.testing.expect(try long_tiled.prefillWorkspaceBytes() < try long_wide.prefillWorkspaceBytes());
        const wide_tail = try tiled.withPrefillTail(decoder, tail_rows);
        try std.testing.expectEqual(try tiled.deviceBytes(), try wide_tail.deviceBytes());
        try large.initWithPlan(a, decoder, wide_tail);
        defer large.deinit();
        const started = time.monotonicNs();
        try large.appendTokens(tokens[0..grouped_prefill_chunk_rows]);
        try large.appendTokens(tokens[grouped_prefill_chunk_rows..]);
        const elapsed = time.monotonicNs() - started;
        const grouped = try large.step(last);
        try std.testing.expectEqual(argmax(baseline_logits), argmax(grouped));
        var grouped_delta: f32 = 0;
        for (baseline_logits, grouped) |expected, actual| grouped_delta = @max(grouped_delta, @abs(expected - actual));
        std.debug.print("Inkling Metal grouped prefill max_logit_delta={d:.5}\n", .{grouped_delta});
        if (batch_invariant) try std.testing.expectEqualSlices(f32, baseline_logits, grouped) else try std.testing.expect(grouped_delta < serving_batch_logit_tolerance);
        try std.testing.expectEqual(tokens.len + 1, large.state.sequence.committed_tokens);
        std.debug.print("Inkling Metal grouped prefill rows={d} default_ms={d:.3} grouped_ms={d:.3} next={d}\n", .{
            tokens.len, @as(f64, @floatFromInt(baseline_ns)) / 1e6, @as(f64, @floatFromInt(elapsed)) / 1e6, argmax(grouped),
        });
    }

    // Consume the final token as part of the same BF16 prefill batch and
    // then decode one more token to check the published cache and history.
    {
        var fused: Request = undefined;
        const plan = (try RequestPlan.initPrefill(decoder, prefix.len + 2, prefix.len + 1)).withDeviceSelection();
        try fused.initWithPlan(a, decoder, plan);
        defer fused.deinit();
        const parts: []const PrefixPart = &.{
            .{ .tokens = &prefix },
            .{ .tokens = &.{@intCast(last)} },
        };
        const before = metal.runtimeMemorySnapshot(decoder.runtime).frame_submit_count;
        const next = try fused.appendPrefixGreedy(parts);
        try std.testing.expectEqual(argmax(reference), next);
        try std.testing.expectEqual(before + 1, metal.runtimeMemorySnapshot(decoder.runtime).frame_submit_count);
        try std.testing.expectEqual(prefix.len + 1, fused.state.sequence.committed_tokens);
        fused.releasePrefill();
        try std.testing.expectEqual(try serial.stepGreedy(next), try fused.stepGreedy(next));
    }

    const full_context = decoder.text.model_max_length;
    const full_plan = try RequestPlan.initWithFormat(decoder, full_context, preferredPrefillRows(), .q4_head128);
    const full_exact = try RequestPlan.initPrefill(decoder, full_context, preferredPrefillRows());
    try std.testing.expectEqual(@as(usize, 8_858_370_048), try full_plan.bank.deviceBytes(.full));
    try std.testing.expectEqual(@as(usize, 34_359_738_368), try full_exact.bank.deviceBytes(.full));
    try std.testing.expect(resident.resident_bytes + try full_plan.deviceBytes() < 29_000_000_000);
    const retained_at_full = try State.deviceBytes(full_plan.bank, full_plan.width);
    const default_kv_budget = 3 * 1024 * 1024 * 1024;
    const widened = resident.widenCacheBudget(.{ .kv_limit_bytes = default_kv_budget, .combined_limit_bytes = 29_000_000_000 });
    try std.testing.expectEqual(retained_at_full, widened.kv_limit_bytes);
    const capped = resident.widenCacheBudget(.{ .kv_limit_bytes = default_kv_budget, .combined_limit_bytes = 25_000_000_000 });
    try std.testing.expectEqual(@as(usize, default_kv_budget), capped.kv_limit_bytes);
    const thin_rows = @max(1, preferredPrefillRows() / 4);
    const thin = try RequestPlan.initWithFormat(decoder, full_context, thin_rows, .q4_head128);
    const thin_bytes = resident.resident_bytes + try thin.deviceBytes() + @as(usize, decoder.text.unpadded_vocab_size) * @sizeOf(f32);
    const widened_under_tight_limit = resident.widenCacheBudget(.{ .kv_limit_bytes = default_kv_budget, .combined_limit_bytes = thin_bytes });
    try std.testing.expect(widened_under_tight_limit.kv_limit_bytes >= try State.deviceBytes(thin.bank, thin.width));
    try std.testing.expect(widened_under_tight_limit.kv_limit_bytes <= retained_at_full);
    if (platform.env.getenvBool("ANTFLY_INKLING2_METAL_FULL_LAYOUT")) {
        const allocation_start = time.monotonicNs();
        var maximum: Request = undefined;
        try maximum.initWithPlan(a, decoder, full_plan);
        defer maximum.deinit();
        const allocation_ns = time.monotonicNs() - allocation_start;
        try std.testing.expectEqual(@as(u32, 34851), try maximum.stepGreedy(42));
        std.debug.print("Inkling Metal allocated {d} positions with {d} KV bytes in {d:.3}ms and completed the first decode\n", .{
            full_context, retained_at_full, @as(f64, @floatFromInt(allocation_ns)) / 1e6,
        });
    }
    const compressed_plan = try RequestPlan.initWithFormat(decoder, prefix.len + 1, prefix.len, .q4_head128);
    var compressed: Request = undefined;
    try compressed.initWithPlan(a, decoder, compressed_plan);
    defer compressed.deinit();
    const compressed_start = time.monotonicNs();
    try compressed.appendTokens(&prefix);
    const compressed_ns = time.monotonicNs() - compressed_start;
    const compressed_logits = try compressed.step(last);
    try std.testing.expectEqual(argmax(reference), argmax(compressed_logits));
    var compact_error: f32 = 0;
    for (reference, compressed_logits) |expected, actual| {
        try std.testing.expect(std.math.isFinite(actual));
        compact_error = @max(compact_error, @abs(expected - actual));
    }
    std.debug.print("Inkling Metal Q4 prefill_ms={d:.3} peak_id={d} max_logit_delta={d:.5} full_kv_bytes={d} exact_kv_bytes={d}\n", .{
        @as(f64, @floatFromInt(compressed_ns)) / 1e6,           argmax(compressed_logits),                                compact_error,
        try State.deviceBytes(full_plan.bank, full_plan.width), try State.deviceBytes(full_exact.bank, full_exact.width),
    });

    // The same patterned RGB fixture runs in the released CUDA decoder suite.
    const image_width = 57;
    const image_height = 62;
    var pixels: [image_width * image_height * 3]u8 = undefined;
    for (&pixels, 0..) |*value, i| value.* = @truncate(i * 17);
    const vision_start = time.monotonicNs();
    const vision = if (resident.vision) |*encoder| encoder else return error.Inkling2FixtureRequired;
    var image = try vision.encodeRgb(a, decoder.runtime, &pixels, image_width, image_height);
    defer image.tensor.deinit();
    const vision_ns = time.monotonicNs() - vision_start;
    try std.testing.expectEqual(@as(u32, 4), image.rows);
    var multimodal: Request = undefined;
    try multimodal.initWithPlan(a, decoder, try RequestPlan.initPrefill(decoder, image.rows + 2, image.rows));
    defer multimodal.deinit();
    try multimodal.appendEmbeddings(&image.tensor, image.rows);
    const image_logits = try multimodal.step(42);
    const image_next = argmax(image_logits);
    try std.testing.expectEqual(@as(usize, 5), multimodal.state.sequence.committed_tokens);
    try std.testing.expectEqual(@as(usize, 12), image_next);
    {
        var fused: Request = undefined;
        const plan = (try RequestPlan.initPrefill(decoder, image.rows + 2, image.rows + 1)).withDeviceSelection();
        try fused.initWithPlan(a, decoder, plan);
        defer fused.deinit();
        const before = metal.runtimeMemorySnapshot(decoder.runtime).frame_submit_count;
        const next = try fused.appendPrefixGreedy(&.{
            .{ .embeddings = .{ .tensor = &image.tensor, .start = 0, .count = image.rows } },
            .{ .tokens = &.{42} },
        });
        try std.testing.expectEqual(image_next, next);
        try std.testing.expectEqual(before + 1, metal.runtimeMemorySnapshot(decoder.runtime).frame_submit_count);
        try std.testing.expectEqual(@as(usize, 5), fused.state.sequence.committed_tokens);
        fused.releasePrefill();
        try std.testing.expectEqual(try multimodal.stepGreedy(next), try fused.stepGreedy(next));
    }
    try std.testing.expectApproxEqAbs(@as(f32, 19.87989), image_logits[image_next], 0.25);
    std.debug.print("Inkling Metal image={d}x{d} projected_rows={d} next={d} peak={d:.5} vision_ms={d:.3}\n", .{
        image_width, image_height, image.rows, image_next, image_logits[image_next], @as(f64, @floatFromInt(vision_ns)) / 1e6,
    });

    const model_dir = try std.Io.Dir.openDirAbsolute(std.testing.io, dir, .{});
    defer model_dir.close(std.testing.io);
    var tokenizer = try @import("inference_hf_tokenizer").HfTokenizer.loadFromDir(a, model_dir, std.testing.io, "tokenizer.json");
    defer tokenizer.deinitSelf();
    const gen = @import("../pipelines/generation.zig");
    const config: gen.GenerationConfig = .{ .max_tokens = 4, .enable_thinking = false };
    const image_mod = @import("antfly_image");
    const dimensions = 80;
    var rgba: [dimensions * dimensions * 4]u8 = undefined;
    for (0..dimensions * dimensions) |index| {
        rgba[index * 4 ..][0..4].* = .{ 255, 0, 0, 255 };
    }
    const png = try image_mod.png.encodeRgba(a, dimensions, dimensions, &rgba);
    defer a.free(png);
    const messages: []const gen.Message = &.{.{
        .role = "user",
        .content = "",
        .image_bytes = &.{png},
        .content_parts = &.{ .{ .text = "What color is this image? Answer with one word." }, .{ .image = 0 } },
    }};
    const Pipeline = @import("inkling2_session_metal.zig").TextPipeline;
    var pipeline = try Pipeline.init(a, tokenizer.tokenizer(), .{}, messages, config, null, decoder.text.model_max_length, .{});
    defer pipeline.deinit();
    var result = try resident.generate(session, &pipeline, config, .{});
    defer result.deinit();
    try std.testing.expect(std.ascii.eqlIgnoreCase("red", std.mem.trim(u8, result.text, " .\n\t")));
    std.debug.print("Inkling Metal image chat prompt_tokens={d} answer={s}\n", .{ result.prompt_tokens, result.text });
}

test "Inkling Metal resident decoder executes the full visit schedule on a synthetic checkpoint" {
    try built_architectures.skipUnless(.inkling2);
    if (!@import("build_options").enable_metal or !metal.metalDeviceAvailable()) return error.SkipZigTest;
    const a = std.testing.allocator;
    var provider = try @import("../backends/metal_native_provider.zig").MetalNativeProvider.create();
    defer provider.deinitOwned();
    const runtime = provider.raw_decode_runtime orelse return error.SkipZigTest;

    var text: checkpoint.TextConfig = .{
        .model_type = "inkling2_loop_text",
        .model_max_length = 1048576,
        .hidden_size = 2304,
        .num_hidden_layers = 24,
        .vocab_size = 201024,
        .unpadded_vocab_size = 200058,
        .num_attention_heads = 24,
        .num_key_value_heads = 8,
        .head_dim = 128,
        .d_rel = 16,
        .rel_extent = 1024,
        .q_bias = false,
        .o_bias = false,
        .log_scaling_n_floor = 8192,
        .log_scaling_alpha = 1,
        .rms_norm_eps = 0.000001,
        .use_value_norm_no_gamma = true,
        .qk_l2_clip_threshold = 1,
        .rel_l2_clip_threshold = 1,
        .local_layer_ids = .{ 0, 1, 2, 3, 4, 6, 7, 8, 9, 10, 12, 13, 14, 15, 16, 18, 19, 20, 21, 22 },
        .sconv_kernel_size = 4,
        .final_logit_softcapping = 1,
        .swa_head_dim = 128,
        .swa_num_attention_heads = 24,
        .swa_num_key_value_heads = 8,
        .sliding_window_size = 1024,
        .n_layers_per_attn_res_block = 6,
        .attn_res_normalize_values = true,
        .n_routed_experts = 128,
        .num_experts_per_tok = 8,
        .n_shared_experts = 0,
        .intermediate_size = 1152,
        .mlp_gate_softcap = 3,
        .mlp_up_softcap = 2,
        .route_scale = 1,
        .use_gate_bias = true,
        .loop_config = .{ .is_varloop = false, .core_start = 6, .core_end = 18, .num_passes = 3, .gate_rank = 64 },
    };
    const config: checkpoint.Config = .{
        .model_type = "inkling2_loop",
        .eos_token_id = 0,
        .text_config = text,
        .quantization_config = .{ .quant_method = "modelopt", .quant_algo = "NVFP4" },
    };
    const schedule = try config.visits();
    // Quote released geometry while the model is still absent. The same
    // plan feeds the physical allocations exercised below at fixture sizes.
    const full = (try RequestPlan.initForGeometry(text, .nvfp4, text.model_max_length, 256, 32, .q4_head128, false, false)).withDeviceSelection();
    const physical = try full.deviceBytes();
    try std.testing.expectEqual(@as(usize, 256), full.bank.layout.max_append_tokens);
    try std.testing.expectEqual(@as(u32, 32), full.prefill.?.reduction_rows);
    const memory = @import("../runtime/tier/memory.zig");
    const vision = @import("inkling2_vision_metal.zig").admissionBytes(80, 80);
    const resident_bytes = 19_517_813_920;
    const combined_limit = 28_991_029_248;
    const retained = try State.deviceBytes(full.bank, full.width);
    const required: memory.AdmissionAmounts = .{
        .backend_weight_bytes = resident_bytes,
        .backend_kv_bytes = retained,
        .backend_scratch_bytes = physical - retained + vision.device,
        .host_scratch_bytes = vision.host,
    };
    try std.testing.expect(try required.fitsLimits(.{
        .combined_limit_bytes = combined_limit,
        .kv_limit_bytes = retained,
    }));
    try std.testing.expect(!try required.fitsLimits(.{
        .combined_limit_bytes = combined_limit,
        .kv_limit_bytes = retained - 1,
    }));
    const exact = try RequestPlan.initForGeometry(text, .nvfp4, text.model_max_length, 256, 32, .bf16, false, false);
    try std.testing.expect(resident_bytes + try exact.deviceBytes() > combined_limit);
    const width = 128;
    const intermediate = 32;
    text.hidden_size = width;
    text.num_attention_heads = 1;
    text.num_key_value_heads = 1;
    text.d_rel = 1;
    text.rel_extent = 1;
    text.n_routed_experts = 2;
    text.num_experts_per_tok = 1;
    text.intermediate_size = intermediate;
    text.loop_config.gate_rank = 1;
    text.vocab_size = 2;
    text.unpadded_vocab_size = 2;
    text.sliding_window_size = 2;

    const Fixture = struct {
        const zero: [width * width * 2]u8 = @splat(0);
        const norm: [width]u16 = @splat(0x3f80);

        pub fn layerTensor(_: @This(), _: usize, name: []const u8) ![]const u8 {
            const layout = @import("inkling2_attention_weights.zig");
            for ([_]layout.Weight{ .q, .k, .v, .gate, .out }) |key|
                if (std.mem.eql(u8, name, layout.tensorName(key, false))) return zero[0 .. width * width * 2];
            for ([_]layout.Weight{ .r, .sink, .q_scale }) |key|
                if (std.mem.eql(u8, name, layout.tensorName(key, false))) return zero[0 .. width * 2];
            if (std.mem.endsWith(u8, name, "sconv.weight_proj") or std.mem.endsWith(u8, name, "sconv.static_w") or
                std.mem.endsWith(u8, name, "sconv.weight")) return zero[0 .. 4 * width * 2];
            return zero[0..2];
        }

        fn load(runtime_arg: *Runtime, text_arg: checkpoint.TextConfig, index: usize) !Layer {
            var attn = try attention.Layer.loadTensors(std.testing.allocator, runtime_arg, @This(){}, text_arg, index);
            const bias = [2]f32{ 0, 0 };
            const scales: [2048]u8 = @splat(0x38);
            const outer = [2]f32{ 1, 1 };
            const divisor = [1]f32{1};
            const format: checkpoint.ExpertFormat = if (index < checkpoint.nvfp4_layers) .nvfp4 else .mxfp8;
            const gate: checkpoint.ExpertWeights = .{
                .format = format,
                .weights = &zero,
                .block_scales = &scales,
                .outer_amax = if (format == .nvfp4) std.mem.asBytes(&outer) else null,
                .outer_denominator = if (format == .nvfp4) std.mem.asBytes(&divisor) else null,
            };
            const experts = moe.Layer.fromWeights(std.testing.allocator, runtime_arg, .{
                .weight = zero[0 .. 2 * width * 2],
                .bias = std.mem.asBytes(&bias),
            }, gate, gate) catch |err| {
                attn.deinit();
                return err;
            };
            var result: Layer = .{ .attention = attn, .experts = experts };
            errdefer result.deinit();
            for (&result.weights, 0..) |*weight, slot| {
                weight.* = switch (slot) {
                    0...3 => try upload(std.testing.allocator, runtime_arg, .i16, std.mem.asBytes(&norm)),
                    4, 5 => try upload(std.testing.allocator, runtime_arg, .i16, zero[0 .. 4 * width * 2]),
                    6 => try upload(std.testing.allocator, runtime_arg, .f32, zero[0 .. 3 * width * 4]),
                    7 => try upload(std.testing.allocator, runtime_arg, .f32, zero[0 .. width * 4]),
                    else => unreachable,
                };
            }
            if (index >= 6 and index < 18) for (&result.controllers) |*controller| {
                controller.* = try Controller.fromWeights(std.testing.allocator, runtime_arg, width, 1, .{
                    .down = zero[0 .. width * 4],
                    .gain = zero[0 .. width * 2],
                    .forget = zero[0 .. width * 2],
                });
            };
            return result;
        }
    };

    var embeddings: [2 * width]u16 = @splat(0x3f80);
    @memset(embeddings[0..width], 0xbf80);
    var vocabulary: [2 * width]u16 = @splat(0);
    vocabulary[0] = 0x3f80;
    vocabulary[width] = 0xbf80;

    var model: Decoder = .{
        .runtime = runtime,
        .text = text,
        .schedule = schedule,
        .layers = undefined,
        .controller_queries = undefined,
        .endpoints = try Endpoints.fromBytes(a, runtime, width, 2, text.rms_norm_eps, 1, .{
            std.mem.asBytes(&embeddings),   std.mem.asBytes(&Fixture.norm), Fixture.zero[0 .. width * 4],
            std.mem.asBytes(&Fixture.norm), std.mem.asBytes(&vocabulary),
        }),
    };
    defer model.endpoints.deinit();
    var queries_loaded: usize = 0;
    defer for (model.controller_queries[0..queries_loaded]) |*weight| weight.deinit();
    for (&model.controller_queries) |*weight| {
        weight.* = try upload(a, runtime, .f32, Fixture.zero[0 .. 24 * width * 4]);
        queries_loaded += 1;
    }
    var loaded: usize = 0;
    defer for (model.layers[0..loaded]) |*layer| layer.deinit();
    for (&model.layers, 0..) |*layer, index| {
        layer.* = try Fixture.load(runtime, text, index);
        loaded += 1;
        try layer.bindQueryRows(text, &model.controller_queries, index);
    }
    const query_bytes = width * @sizeOf(f32);
    const looped = &model.layers[text.loop_config.core_start + 1];
    for ([_]usize{ 0, 1, 1, 0 }, [_]usize{ 2, 2, 3, 3 }, looped.controller_query_rows) |bank, row_index, cached| {
        const view = cached orelse return error.InvalidFixture;
        try std.testing.expectEqual(model.controller_queries[bank].deviceHandle(), view.deviceHandle());
        try std.testing.expectEqual(row_index * query_bytes, view.deviceByteOffset());
    }
    const weights_before = model.residentBytes();
    try std.testing.expect(weights_before > 0);
    const short_plan = try RequestPlan.init(&model, 3);
    const expanded_plan = try RequestPlan.init(&model, 17);
    // Each short-context bank has a plane arena, history arena and page table.
    const before_state = @import("../backends/metal_tensor.zig").memoryStatsSnapshot();
    {
        var state: State = undefined;
        try state.init(a, runtime, short_plan.bank, short_plan.width);
        defer state.deinit();
        const live_state = @import("../backends/metal_tensor.zig").memoryStatsSnapshot();
        try std.testing.expectEqual(@as(u64, 6), live_state.device_owned_buffers_created - before_state.device_owned_buffers_created);
        try std.testing.expectEqual(try State.deviceBytes(short_plan.bank, short_plan.width), live_state.device_owned_live_bytes - before_state.device_owned_live_bytes);
    }
    const retired_state = @import("../backends/metal_tensor.zig").memoryStatsSnapshot();
    try std.testing.expectEqual(before_state.device_owned_live_bytes, retired_state.device_owned_live_bytes);
    const new_page_bytes = checkpoint.visit_count * 16 * width * 2 * @sizeOf(u16) + 2 * @sizeOf(u32);
    try std.testing.expectEqual(@as(usize, new_page_bytes), (try expanded_plan.deviceBytes()) - (try short_plan.deviceBytes()));
    var request: Request = undefined;
    const before_request = @import("../backends/metal_tensor.zig").memoryStatsSnapshot();
    try request.init(a, &model, 3);
    defer request.deinit();
    const gate_up = request.decode.get(.gate_up);
    const projected = request.decode.get(.projected);
    try std.testing.expectEqual(gate_up.deviceHandle(), projected.deviceHandle());
    try std.testing.expectEqual(gate_up.deviceByteOffset(), projected.deviceByteOffset());
    try std.testing.expect(request.decode.get(.activated).deviceByteOffset() >= gate_up.deviceByteOffset() + @max(gate_up.deviceByteLen(), projected.deviceByteLen()));
    const request_memory = @import("../backends/metal_tensor.zig").memoryStatsSnapshot();
    // Six state buffers, one residual buffer, one attention buffer,
    // a private temporary arena, and a shared logits buffer.
    // Six state buffers, one private workspace, and one shared logits buffer.
    try std.testing.expectEqual(@as(u64, 8), request_memory.device_owned_buffers_created - before_request.device_owned_buffers_created);
    try std.testing.expectEqual(try short_plan.deviceBytes(), request_memory.device_owned_live_bytes - before_request.device_owned_live_bytes);
    var image_row = try upload(a, runtime, .i16, std.mem.sliceAsBytes(embeddings[0..width]));
    defer image_row.deinit();
    try std.testing.expectError(error.InvalidShape, request.appendEmbeddings(&model.controller_queries[0], 1));
    try std.testing.expectEqual(@as(usize, 0), request.state.sequence.committed_tokens);
    try request.appendEmbeddings(&image_row, 1);
    try std.testing.expectError(error.InvalidInkling2Token, request.append(2));
    try std.testing.expectEqual(@as(usize, 1), request.state.sequence.committed_tokens);
    const logits = try request.step(1);
    try std.testing.expectApproxEqAbs(@as(f32, 0.76159416), logits[0], 0.00001);
    try std.testing.expectApproxEqAbs(@as(f32, -0.76159416), logits[1], 0.00001);
    try std.testing.expectEqual(@as(usize, 2), request.state.sequence.committed_tokens);
    var batched: Request = undefined;
    const batch_plan = try RequestPlan.initPrefill(&model, 3, 2);
    try std.testing.expectEqual(@as(usize, 2 * @sizeOf(f32)), batch_plan.hostLogitBytes());
    {
        var training_request: Request = undefined;
        try training_request.initWithPlan(a, &model, batch_plan);
        defer training_request.deinit();
        var features = try allocate(a, runtime, .i16, 2 * width, .shared);
        defer features.deinit();
        try training_request.appendTrainingFeatures(&.{ 0, 1 }, &features);
        var actual: [2 * width]u16 = undefined;
        try features.downloadBytesInto(std.mem.asBytes(&actual));
        try std.testing.expectEqualSlices(u16, &embeddings, &actual);
    }
    const greedy_plan = batch_plan.withDeviceSelection();
    try std.testing.expectEqual(@as(usize, 0), greedy_plan.hostLogitBytes());
    try std.testing.expectEqual(try batch_plan.deviceBytes(), try greedy_plan.deviceBytes());
    try batched.initWithPlan(a, &model, greedy_plan);
    defer batched.deinit();
    try std.testing.expectError(error.InvalidInkling2Token, batched.appendTokens(&.{ 0, -1 }));
    try std.testing.expectEqual(@as(usize, 0), batched.state.sequence.committed_tokens);
    try batched.appendTokens(&.{ 0, 1 });
    try std.testing.expectEqual(@as(usize, 2), batched.state.sequence.committed_tokens);
    batched.releasePrefill();
    try std.testing.expect(batched.prefill == null);
    try std.testing.expectError(error.HostLogitsNotAdmitted, batched.step(0));
    try std.testing.expectEqual(@as(usize, 2), batched.state.sequence.committed_tokens);
    const expected_after_prefix = try request.stepGreedy(0);
    try std.testing.expectEqual(expected_after_prefix, try batched.stepGreedy(0));
    var fused: Request = undefined;
    try fused.initWithPlan(a, &model, greedy_plan);
    defer fused.deinit();
    const before_fused = metal.runtimeMemorySnapshot(runtime);
    try std.testing.expectEqual(@as(u32, 0), try fused.appendPrefixGreedy(&.{
        .{ .embeddings = .{ .tensor = &image_row, .start = 0, .count = 1 } },
        .{ .tokens = &.{1} },
    }));
    const after_fused = metal.runtimeMemorySnapshot(runtime);
    try std.testing.expectEqual(before_fused.frame_submit_count + 1, after_fused.frame_submit_count);
    // The frame's one small device copy is a compute dispatch in a scope of
    // its own rather than a blit encoder.
    try std.testing.expectEqual(@as(u64, 2), after_fused.last_frame_planned_compute_scope_count);
    try std.testing.expectEqual(@as(u64, 0), after_fused.last_frame_blit_encoder_count);
    try std.testing.expect(after_fused.last_frame_compute_encoder_count < 12);
    try std.testing.expectEqual(@as(usize, 2), fused.state.sequence.committed_tokens);
    fused.releasePrefill();
    try std.testing.expectEqual(expected_after_prefix, try fused.stepGreedy(0));
    var tail_request: Request = undefined;
    const wide_plan = try RequestPlan.initPrefill(&model, 6, 3);
    const tail_plan = try wide_plan.withPrefillTail(&model, 2);
    try tail_request.initWithPlan(a, &model, tail_plan);
    defer tail_request.deinit();
    try tail_request.appendTokens(&.{ 0, 1, 0 });
    const wide_storage = tail_request.prefill.?.storage.deviceHandle();
    try std.testing.expectEqual(try tail_plan.prefillWorkspaceBytes(), tail_request.prefillWorkspaceBytes());
    const buffers_before_tail = @import("../backends/metal_tensor.zig").memoryStatsSnapshot().device_owned_buffers_created;
    try tail_request.appendTokens(&.{ 1, 0 });
    try std.testing.expectEqual(wide_storage, tail_request.prefill.?.storage.deviceHandle());
    try std.testing.expectEqual(try tail_plan.prefillWorkspaceBytes(), tail_request.prefillWorkspaceBytes());
    try std.testing.expectEqual(buffers_before_tail, @import("../backends/metal_tensor.zig").memoryStatsSnapshot().device_owned_buffers_created);
    try std.testing.expectEqual(@as(usize, 5), tail_request.state.sequence.committed_tokens);
    if (groupedPrefillEnabled()) {
        var group_request: Request = undefined;
        const grouped_plan = (try RequestPlan.initPrefill(&model, 129, 16)).withDeviceSelection();
        try group_request.initWithPlan(a, &model, grouped_plan);
        defer group_request.deinit();
        const work = &group_request.prefill.?;
        const groups = work.groups orelse return error.InvalidFixture;
        const reduction = work.attention.reduction orelse return error.InvalidFixture;
        try std.testing.expectEqual(work.get(.router).deviceHandle(), reduction.deviceHandle());
        try std.testing.expectEqual(work.get(.router).deviceByteOffset(), reduction.deviceByteOffset());
        try std.testing.expectEqual(work.get(.selected).deviceHandle(), groups.deviceHandle());
        try std.testing.expect(groups.deviceByteOffset() >= work.get(.selected).deviceByteOffset() + work.get(.selected).deviceByteLen());
        try group_request.appendTokens(&@as([16]i32, @splat(1)));
        _ = try group_request.stepGreedy(0);
        try std.testing.expectEqual(@as(usize, 17), group_request.state.sequence.committed_tokens);
    }
    const hf_tokenizer = @import("inference_hf_tokenizer");
    var hf = try hf_tokenizer.HfTokenizer.loadFromBytes(a,
        \\{"version":"1.0","added_tokens":[{"id":14,"content":"<|end_message|>"}],"model":{"type":"BPE","unk_token":"<unk>","vocab":{"x":0,"y":1,"<unk>":2,"<|end_message|>":14},"merges":[]}}
    );
    defer hf.deinitSelf();
    var pipeline = @import("inkling2_session_metal.zig").TextPipeline{
        .allocator = a,
        .tokenizer = hf.tokenizer(),
        .control = .{},
        .prompt = .{ .media = &.{}, .suffix = try a.dupe(i32, &.{1}), .initial_channel = null },
        .options = .{},
    };
    defer pipeline.deinit();
    var diagnostics = @import("../execution/diagnostics.zig").Diagnostics{};
    diagnostics.configure(true);
    // Exercise the same greedy continuation with bounded GPU submissions.
    model.visits_per_frame = checkpoint.visit_count / 2;
    var generated = try pipeline.generate(&model, 1, .{ .max_tokens = 2, .ignore_eos = true }, .{}, .{ .diagnostics = &diagnostics });
    defer generated.deinit();
    try std.testing.expectEqualSlices(i32, &.{ 0, 1 }, generated.token_ids.?);
    try std.testing.expectEqualStrings("length", generated.finish_reason);
    try std.testing.expectEqual(@as(usize, 1), generated.prompt_tokens);
    const measured = diagnostics.snapshot().?;
    try std.testing.expectEqual(.decode_step, measured.operation);
    try std.testing.expectEqual(.success, measured.outcome);
    try std.testing.expect(measured.runtime.submission.?.metal_encoded_dispatches.? > 0);
    try std.testing.expectEqual(@as(u64, 1), measured.runtime.transfers.?.download_calls);
    try std.testing.expectEqual(@as(u64, @sizeOf(u32)), measured.runtime.transfers.?.download_bytes);
    try std.testing.expectEqual(.unavailable, measured.context_runtime_scope);
    try std.testing.expectEqual(weights_before, model.residentBytes());

    model.useAdapterNumerics();
    const rank = 2;
    model.layers[7].attention.adapters[0] = .{
        .a = try upload(a, runtime, .f32, Fixture.zero[0 .. rank * width * 4]),
        .b = try upload(a, runtime, .f32, Fixture.zero[0 .. rank * width * 4]),
        .scale = 1,
    };
    const adapted_plan = try (try RequestPlan.initPrefill(&model, 6, 3)).withPrefillTail(&model, 2);
    try std.testing.expectEqual(rank + width, adapted_plan.decode.adapter_elements);
    try std.testing.expectEqual(3 * (rank + width), adapted_plan.prefill.?.adapter_elements);
    try std.testing.expectEqual(2 * (rank + width), adapted_plan.prefill_tail.?.adapter_elements);
    var adapted: Request = undefined;
    try adapted.initWithPlan(a, &model, adapted_plan);
    defer adapted.deinit();
    const before_adapter = @import("../backends/metal_tensor.zig").memoryStatsSnapshot();
    try adapted.appendTokens(&.{ 0, 1, 0 });
    try adapted.appendTokens(&.{ 1, 0 });
    adapted.releasePrefill();
    try std.testing.expectEqual(@as(u32, 0), try adapted.stepGreedy(1));
    try std.testing.expectEqual(before_adapter.device_owned_buffers_created, @import("../backends/metal_tensor.zig").memoryStatsSnapshot().device_owned_buffers_created);
}

test {
    try built_architectures.skipUnless(.inkling2);
    _ = @import("inkling2_gguf.zig");
}

test "Inkling Metal catalog prefill benchmark" {
    try built_architectures.skipUnless(.inkling2);
    const platform = @import("antfly_platform");
    if (!@import("build_options").enable_metal or !metal.metalDeviceAvailable()) return error.SkipZigTest;
    const gguf_path = platform.env.getenv("ANTFLY_INKLING2_BENCHMARK_GGUF");
    const model_dir = platform.env.getenv("ANTFLY_INKLING2_METAL_MODEL_DIR");
    if (gguf_path == null and model_dir == null) return error.SkipZigTest;
    const prompts = platform.env.getenv("ANTFLY_INKLING2_BENCHMARK_PROMPTS") orelse return error.SkipZigTest;
    const batch_rows = if (platform.env.getenv("ANTFLY_INKLING2_BENCHMARK_BATCH_ROWS")) |value|
        try std.fmt.parseInt(u32, value, 10)
    else
        null;
    const reduction_rows = if (platform.env.getenv("ANTFLY_INKLING2_BENCHMARK_REDUCTION_ROWS")) |value|
        try std.fmt.parseInt(u32, value, 10)
    else
        null;
    const allocator = std.testing.allocator;
    const io = std.testing.io;
    const cwd = std.Io.Dir.cwd();
    const MetalSession = @import("inkling2_session_metal.zig").Runtime;
    const session = load: {
        if (gguf_path) |path|
            break :load try MetalSession.load(allocator, &.{ .allocator = allocator, .gguf_path = path });
        var source = try checkpoint.Checkpoint.open(allocator, model_dir.?);
        defer source.deinit();
        break :load try MetalSession.loadCheckpoint(allocator, &source);
    };
    defer session.close();
    const resident = MetalSession.fromSession(session) orelse return error.Inkling2FixtureRequired;
    const model = &resident.model;

    if (platform.env.getenv("ANTFLY_INKLING2_BENCHMARK_GGUF_NVFP4")) |overlay_path| {
        if (gguf_path != null) return error.InvalidInkling2Benchmark;
        var reader = try @import("inkling2_gguf.zig").Reader.open(allocator, overlay_path);
        defer reader.deinit();
        var source = try checkpoint.Checkpoint.open(allocator, model_dir.?);
        defer source.deinit();
        for (model.layers[0..checkpoint.nvfp4_layers], 0..) |*layer, index| {
            var gate = try reader.projection(index, .w13, model.text);
            defer gate.deinit();
            var down = try reader.projection(index, .w2, model.text);
            defer down.deinit();
            const replacement = try moe.Layer.fromWeights(allocator, model.runtime, try source.router(index), gate.weights(), down.weights());
            layer.experts.deinit();
            layer.experts = replacement;
        }
    }

    var paths = std.mem.splitScalar(u8, prompts, ',');
    while (paths.next()) |path| {
        const raw = try cwd.readFileAlloc(io, path, allocator, .limited(16 * 1024 * 1024));
        defer allocator.free(raw);
        const parsed = try std.json.parseFromSlice([]i32, allocator, raw, .{});
        defer parsed.deinit();
        const ids = parsed.value;
        const count = std.math.cast(u32, ids.len) orelse return error.InvalidInkling2Context;
        if (count == 0 or count > model.text.model_max_length - 8) return error.InvalidInkling2Context;
        const rows = @min(batch_rows orelse preferredPromptBatchRows(count), count);
        const shape = try RequestPlan.initWithReductionRows(model, count + 8, rows, @min(reduction_rows orelse preferredReductionRows(rows), rows), .bf16);
        const plan = (try shape.withPrefillTail(model, count % rows)).withDeviceSelection();
        {
            var warm: Request = undefined;
            try warm.initWithPlan(allocator, model, plan);
            defer warm.deinit();
            _ = try warm.appendPrefixGreedy(&.{.{ .tokens = ids[0..rows] }});
        }
        var request: Request = undefined;
        try request.initWithPlan(allocator, model, plan);
        defer request.deinit();
        const start = platform.time.monotonicNs();
        var first: usize = 0;
        var next: u32 = undefined;
        var device_ns: u64 = 0;
        while (first < count) {
            const end = @min(first + rows, count);
            if (end == count)
                next = try request.appendPrefixGreedy(&.{.{ .tokens = ids[first..end] }})
            else
                try request.appendTokens(ids[first..end]);
            device_ns += metal.lastFrameGpuNanos(model.runtime);
            if (first / 4096 < end / 4096) std.debug.print("inkling_bench progress count={d} rows={d} gpu_ms={d:.3}\n", .{
                count, end, @as(f64, @floatFromInt(device_ns)) / 1e6,
            });
            first = end;
        }
        const elapsed = platform.time.monotonicNs() - start;
        request.releasePrefill();
        const second = try request.stepGreedy(next);
        const third = try request.stepGreedy(second);
        std.debug.print("inkling_bench count={d} prefill_ms={d:.3} gpu_ms={d:.3} ids={any}\n", .{
            count, @as(f64, @floatFromInt(elapsed)) / 1e6, @as(f64, @floatFromInt(device_ns)) / 1e6, [_]u32{ next, second, third },
        });
        try std.testing.expectEqual([_]u32{ 82049, 200010, 200006 }, .{ next, second, third });
    }
}

const built_architectures = @import("built.zig");
