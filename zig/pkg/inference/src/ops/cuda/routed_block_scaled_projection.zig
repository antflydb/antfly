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

//! Projection for already-quantized, routed activation rows. Packed weights
//! and block scales retain their ordinary expert/column-major row layout.
const std = @import("std");
const buffer = @import("buffer.zig");
const Context = @import("context.zig").CudaContext;
const embedded = @import("embedded_module.zig");
const catalog = @import("../../tile/cuda_standalone.zig");
const DeviceBuffer = buffer.DeviceBuffer;
const Program = embedded.EmbeddedModule(struct {
    pub const image = embedded.profile(catalog.routed_block_scaled_projection).image;
}, catalog.routed_block_scaled_projection_entries);

const Matvec = embedded.EmbeddedModule(struct {
    pub const image = embedded.profile(catalog.routed_block_scaled_matvec).image;
}, catalog.routed_block_scaled_matvec_entries);

pub const Format = @import("antfly_tile").native_projection.BlockScaledFormat;
pub const ActivationPrecision = enum { block_scaled, bf16 };
const small_grouped_routes = 128;
const medium_grouped_routes = 512;
const wide_grouped_routes = 4096;
const max_grouped_routes = 32_768;
const min_grouped_input_rows = 16;
const min_grouped_bf16_ffn_rows = 8;
const routes_per_group = 8;
const routes_per_wide_group = 32;
const routes_per_large_group = 64;
/// Columns of the wide NVFP4 expert tile (`project_nvfp4_wide_expert_tile`).
const wide_tile_columns = 128;
const route_group_threads = 256;
const wide_route_group_threads = 128;

fn groupBytes(routes: u32) usize {
    return (@as(usize, routes) + 1) * @sizeOf(u32);
}

pub const Request = struct {
    use_pipelined_projection: bool = false,
    format: Format,
    activation: DeviceBuffer,
    activation_block_scale: DeviceBuffer,
    weight: DeviceBuffer,
    weight_block_scale: DeviceBuffer,
    expert_ids: DeviceBuffer,
    /// F32 product of activation and expert outer scales per routed row.
    /// MXFP8 requires only its per-block power-of-two scales.
    row_outer_scale: DeviceBuffer = .{},
    output: DeviceBuffer,
    rows: u32,
    in_dim: u32,
    out_dim: u32,
    expert_count: u32,
    interleaved: bool = false,
};

pub const QuantizeRequest = struct {
    format: Format,
    input: DeviceBuffer,
    expert_ids: DeviceBuffer = .{},
    weight_amax: DeviceBuffer = .{},
    weight_denominator: DeviceBuffer = .{},
    activation: DeviceBuffer,
    activation_block_scale: DeviceBuffer,
    row_outer_scale: DeviceBuffer = .{},
    input_rows: u32,
    repeat: u32,
    width: u32,
    expert_count: u32 = 0,
    /// A fixed per-expert scale (ModelOpt NVFP4 exports ship this as the
    /// projection's `input_scale`) in place of the row's own peak
    /// magnitude. NVFP4 only; routes to the non-matvec kernel family.
    calibrated_scale: DeviceBuffer = .{},
};

pub const PackedWeights = struct {
    values: DeviceBuffer,
    scales: DeviceBuffer,
    amax: DeviceBuffer = .{},
    denominator: DeviceBuffer = .{},
    interleaved: bool = false,
};

pub const Bf16Request = struct {
    format: Format,
    input: DeviceBuffer,
    weights: PackedWeights,
    expert_ids: DeviceBuffer,
    output: DeviceBuffer,
    input_rows: u32,
    repeat: u32,
    in_dim: u32,
    out_dim: u32,
    expert_count: u32,
};

const WeightedSwiGlu = struct {
    route_weights: DeviceBuffer,
    gate_cap: f32,
    up_cap: f32,
};

pub const FfnRequest = struct {
    use_pipelined_projection: bool = false,
    format: Format,
    input: DeviceBuffer,
    logits: DeviceBuffer,
    router_bias: DeviceBuffer,
    gate_up: PackedWeights,
    down: PackedWeights,
    output: DeviceBuffer,
    scratch: DeviceBuffer,
    rows: u32,
    hidden: u32,
    intermediate: u32,
    experts: u32,
    topk: u32,
    route_scale: f32,
    gate_cap: f32,
    up_cap: f32,
    activation_precision: ActivationPrecision = .block_scaled,
    /// Routes chosen by another selector (`ids` u32, `weights` f32, one per
    /// row and route). When set, `logits` and `router_bias` are unused.
    selected: ?SelectedRoutes = null,
};

pub const SelectedRoutes = struct {
    ids: DeviceBuffer,
    weights: DeviceBuffer,
};

const threads = 128;
const columns_per_block = threads / 32;

fn validate(r: Request) !void {
    if (r.rows == 0 or r.rows > 65535 or r.out_dim == 0 or r.expert_count == 0) return error.InvalidShape;
    const layout = try r.format.row(r.in_dim);
    const weight_rows = try std.math.mul(usize, r.expert_count, r.out_dim);
    const output_values = try std.math.mul(usize, r.rows, r.out_dim);
    const lengths = [7]usize{
        try std.math.mul(usize, r.rows, layout.values_bytes),
        try std.math.mul(usize, r.rows, layout.scales_bytes),
        try std.math.mul(usize, weight_rows, layout.values_bytes),
        try std.math.mul(usize, weight_rows, layout.scales_bytes),
        try std.math.mul(usize, r.rows, @sizeOf(u32)),
        if (r.format == .nvfp4) try std.math.mul(usize, r.rows, @sizeOf(f32)) else 0,
        try std.math.mul(usize, output_values, @sizeOf(u16)),
    };
    try buffer.validateRegions(7, .{ r.activation, r.activation_block_scale, r.weight, r.weight_block_scale, r.expert_ids, r.row_outer_scale, r.output }, lengths, .{ 1, 1, 1, 1, 4, 4, 2 }, 6);
}

fn sm120(ctx: *const Context) bool {
    return ctx.info.compute_major == 12 and ctx.info.compute_minor <= 1;
}

/// The block-scaled MMA ISA (`mma.sync` with `.block_scale`) that the
/// `routed_block_scaled_matvec_sm120` image (`compute_120f`) is built for:
/// the SM 12.x devices that image loads on.
fn blockScaledMmaIsa(ctx: *const Context) bool {
    return sm120(ctx);
}

fn supportsMatvec(ctx: *const Context, r: Request) bool {
    const fp4 = r.format == .nvfp4;
    if (!sm120(ctx) or r.out_dim % 16 != 0 or
        r.in_dim % @as(u32, if (fp4) 64 else 32) != 0) return false;
    if (r.interleaved and r.weight.ptr % 16 != 0) return false;
    const packed_addresses = r.activation.ptr | r.weight.ptr;
    const scales = if (fp4) r.activation_block_scale.ptr | r.weight_block_scale.ptr else 0;
    return (packed_addresses | scales) % @alignOf(u32) == 0;
}

const Span = buffer.ByteSpan;

/// Q8_1 packing runs before each routed Q4_0 projection. Gate/up and
/// down write disjoint phases of the same dense scratch on the CUDA stream.
pub const Q8FfnLayout = struct {
    ids: Span,
    weights: Span,
    encoded: Span,
    dense: Span,
    bytes: usize,

    pub const Views = struct { ids: DeviceBuffer, weights: DeviceBuffer, encoded: DeviceBuffer, dense: DeviceBuffer };
    pub fn bind(self: Q8FfnLayout, bank: DeviceBuffer) !Views {
        return .{ .ids = try self.ids.view(bank), .weights = try self.weights.view(bank), .encoded = try self.encoded.view(bank), .dense = try self.dense.view(bank) };
    }

    pub fn plan(rows: usize, top_k: usize, hidden: usize, intermediate: usize) !Q8FfnLayout {
        if (rows == 0 or top_k == 0 or hidden == 0 or intermediate == 0 or
            hidden % 32 != 0 or intermediate % 32 != 0) return error.InvalidShape;
        const routed = try std.math.mul(usize, rows, top_k);
        const route_bytes = try std.math.mul(usize, routed, @sizeOf(u32));
        const input_blocks = try std.math.mul(usize, rows, hidden / 32);
        const activated_blocks = try std.math.mul(usize, routed, intermediate / 32);
        const dense_elements = try std.math.mul(usize, routed, @max(hidden, intermediate));
        var cursor: usize = 0;
        const alignment = DeviceBuffer.allocation_alignment;
        const ids = try Span.append(&cursor, route_bytes, alignment);
        const weights = try Span.append(&cursor, route_bytes, alignment);
        const encoded = try Span.append(&cursor, try std.math.mul(usize, @max(input_blocks, activated_blocks), 36), alignment);
        const dense = try Span.append(&cursor, try std.math.mul(usize, dense_elements, @sizeOf(f32)), alignment);
        return .{ .ids = ids, .weights = weights, .encoded = encoded, .dense = dense, .bytes = cursor };
    }
};

const FfnLayout = struct {
    routed_rows: u32,
    ids: Span,
    route_weights: Span,
    group_count: Span,
    groups: Span,
    group_width: u32,
    group_metadata: Span,
    encoded: Span,
    block_scale: Span,
    outer_scale: Span,
    projected: Span,
    activated: Span,
    bytes: usize,

    fn plan(r: FfnRequest) !FfnLayout {
        const fp4 = r.format == .nvfp4;
        const group: u32 = if (fp4) 16 else 32;
        if (r.rows == 0 or r.hidden == 0 or r.intermediate == 0 or
            r.hidden > 65536 or r.intermediate > 65536 or r.hidden % group != 0 or r.intermediate % group != 0 or
            r.experts == 0 or r.experts > 256 or r.topk == 0 or r.topk > @min(8, r.experts))
            return error.InvalidShape;
        const routed_rows = try std.math.mul(u32, r.rows, r.topk);
        if (routed_rows > 65535) return error.InvalidShape;
        const packed_elements = if (r.activation_precision == .block_scaled) try std.math.mul(usize, routed_rows, @max(r.hidden, r.intermediate)) else 0;
        const expert_intermediate = try std.math.mul(usize, routed_rows, r.intermediate);
        const expert_hidden = try std.math.mul(usize, routed_rows, r.hidden);
        const group_rows = r.rows >= min_grouped_bf16_ffn_rows and routed_rows <= max_grouped_routes;
        const width: u32 = if (routed_rows <= medium_grouped_routes) routes_per_group else if (routed_rows <= wide_grouped_routes) routes_per_wide_group else routes_per_large_group;
        // The extra bucket collects invalid expert IDs and preserves zero output.
        // Each nonempty bucket contributes at most width - 1 padding slots.
        const buckets = @min(routed_rows, r.experts + 1);
        const max_groups = (routed_rows + (width - 1) * buckets) / width;
        var cursor: usize = 0;
        var result: FfnLayout = .{
            .routed_rows = routed_rows,
            .ids = try Span.append(&cursor, @as(usize, routed_rows) * 4, 16),
            .route_weights = try Span.append(&cursor, @as(usize, routed_rows) * 4, 16),
            .group_count = try Span.append(&cursor, if (group_rows) @sizeOf(u32) else 0, 16),
            .groups = try Span.append(&cursor, if (group_rows) @as(usize, max_groups) * groupBytes(width) else 0, 16),
            .group_width = width,
            .group_metadata = try Span.append(&cursor, if (group_rows and width == routes_per_large_group) 2 * @as(usize, r.experts + 1) * @sizeOf(u32) else 0, 16),
            .encoded = try Span.append(&cursor, if (fp4) packed_elements / 2 else packed_elements, 16),
            .block_scale = try Span.append(&cursor, packed_elements / group, 16),
            .outer_scale = try Span.append(&cursor, if (fp4 and packed_elements != 0) @as(usize, routed_rows) * 4 else 0, 16),
            // The activation consumes gate/up before down writes its result.
            .projected = try Span.append(&cursor, @max(try std.math.mul(usize, expert_intermediate, 4), try std.math.mul(usize, expert_hidden, 2)), 16),
            .activated = try Span.append(&cursor, try std.math.mul(usize, expert_intermediate, 2), 16),
            .bytes = undefined,
        };
        result.bytes = cursor;
        return result;
    }
};

test "CUDA routed expert workspace only reserves packed activations for block-scaled projections" {
    var request: FfnRequest = .{
        .format = .nvfp4,
        .input = .{},
        .logits = .{},
        .router_bias = .{},
        .gate_up = .{ .values = .{}, .scales = .{} },
        .down = .{ .values = .{}, .scales = .{} },
        .output = .{},
        .scratch = .{},
        .rows = 256,
        .hidden = 2304,
        .intermediate = 1152,
        .experts = 128,
        .topk = 8,
        .route_scale = 1,
        .gate_cap = 1,
        .up_cap = 1,
    };
    for ([_]Format{ .nvfp4, .mxfp8 }) |format| {
        request.format = format;
        request.activation_precision = .block_scaled;
        const quantized = try FfnLayout.plan(request);
        request.activation_precision = .bf16;
        const bf16 = try FfnLayout.plan(request);
        try std.testing.expectEqual(14_196_992, bf16.bytes);
        try std.testing.expectEqual(0, bf16.encoded.bytes + bf16.block_scale.bytes + bf16.outer_scale.bytes);
        try std.testing.expectEqual(quantized.bytes, bf16.bytes + quantized.encoded.bytes + quantized.block_scale.bytes + quantized.outer_scale.bytes);
    }
}

pub fn ffnScratchBytes(r: FfnRequest) !usize {
    return (try FfnLayout.plan(r)).bytes;
}

/// Gate, up and down as three fully independent NVFP4 matrices, each with
/// its own per-expert block scales and outer scale (checkpoints that
/// calibrate and export them that way, instead of fusing gate and up into
/// one matrix the way Inkling 2 does). Correctness first: no grouping or
/// fused tensor-core schedule, just the scalar projection kernel three
/// times plus a plain (uncapped) SwiGLU.
pub const SeparateFfnRequest = struct {
    format: Format,
    input: DeviceBuffer,
    logits: DeviceBuffer,
    router_bias: DeviceBuffer,
    gate: PackedWeights,
    up: PackedWeights,
    down: PackedWeights,
    output: DeviceBuffer,
    scratch: DeviceBuffer,
    rows: u32,
    hidden: u32,
    intermediate: u32,
    experts: u32,
    topk: u32,
    route_scale: f32,
    /// A fixed per-expert scale (the checkpoint's `input_scale`) for each
    /// projection's activation quantization, in place of the row's own
    /// peak magnitude. NVFP4 only.
    calibrated_gate_scale: DeviceBuffer = .{},
    calibrated_up_scale: DeviceBuffer = .{},
    calibrated_down_scale: DeviceBuffer = .{},
    selected: ?SelectedRoutes = null,
};

const SeparateFfnLayout = struct {
    routed_rows: u32,
    ids: Span,
    route_weights: Span,
    gate_encoded: Span,
    gate_scale: Span,
    gate_outer: Span,
    gate_out: Span,
    up_encoded: Span,
    up_scale: Span,
    up_outer: Span,
    up_out: Span,
    activated: Span,
    down_encoded: Span,
    down_scale: Span,
    down_outer: Span,
    down_out: Span,
    bytes: usize,

    fn plan(r: SeparateFfnRequest) !SeparateFfnLayout {
        if (r.format != .nvfp4) return error.UnsupportedWeightFormat;
        if (r.rows == 0 or r.hidden == 0 or r.intermediate == 0 or
            r.hidden > 65536 or r.intermediate > 65536 or r.hidden % 16 != 0 or r.intermediate % 16 != 0 or
            r.experts == 0 or r.experts > 256 or r.topk == 0 or r.topk > @min(8, r.experts))
            return error.InvalidShape;
        const routed_rows = try std.math.mul(u32, r.rows, r.topk);
        if (routed_rows > 65535) return error.InvalidShape;
        const hidden_values = try std.math.mul(usize, routed_rows, r.hidden);
        const intermediate_values = try std.math.mul(usize, routed_rows, r.intermediate);
        var cursor: usize = 0;
        var result: SeparateFfnLayout = .{
            .routed_rows = routed_rows,
            .ids = try Span.append(&cursor, @as(usize, routed_rows) * 4, 16),
            .route_weights = try Span.append(&cursor, @as(usize, routed_rows) * 4, 16),
            .gate_encoded = try Span.append(&cursor, hidden_values / 2, 16),
            .gate_scale = try Span.append(&cursor, hidden_values / 16, 16),
            .gate_outer = try Span.append(&cursor, @as(usize, routed_rows) * 4, 16),
            .gate_out = try Span.append(&cursor, intermediate_values * 2, 16),
            .up_encoded = try Span.append(&cursor, hidden_values / 2, 16),
            .up_scale = try Span.append(&cursor, hidden_values / 16, 16),
            .up_outer = try Span.append(&cursor, @as(usize, routed_rows) * 4, 16),
            .up_out = try Span.append(&cursor, intermediate_values * 2, 16),
            .activated = try Span.append(&cursor, intermediate_values * 2, 16),
            .down_encoded = try Span.append(&cursor, intermediate_values / 2, 16),
            .down_scale = try Span.append(&cursor, intermediate_values / 16, 16),
            .down_outer = try Span.append(&cursor, @as(usize, routed_rows) * 4, 16),
            .down_out = try Span.append(&cursor, hidden_values * 2, 16),
            .bytes = undefined,
        };
        result.bytes = cursor;
        return result;
    }
};

pub fn separateFfnScratchBytes(r: SeparateFfnRequest) !usize {
    return (try SeparateFfnLayout.plan(r)).bytes;
}

const GroupedRoutes = struct {
    table: DeviceBuffer = .{},
    count: DeviceBuffer = .{},
    width: u32 = routes_per_group,
};

pub const RouteRequest = struct {
    logits: DeviceBuffer,
    bias: DeviceBuffer,
    ids: DeviceBuffer,
    weights: DeviceBuffer,
    rows: u32,
    experts: u32,
    topk: u32,
    scale: f32,
};

pub const Module = struct {
    program: Program = .{},
    matvec: Matvec = .{},
    use_single_route: bool = false,
    /// Keep the 64-column NVFP4 expert tiles: the frozen originals the wide
    /// tile is qualified against bit for bit.
    use_narrow_expert_tiles: bool = false,

    pub fn deinit(self: *Module, ctx: *Context) void {
        self.matvec.deinit(ctx);
        self.program.deinit(ctx);
    }

    pub fn selectRoutes(self: *Module, ctx: *Context, r: RouteRequest) !void {
        if (r.rows == 0 or r.experts == 0 or r.experts > 256 or r.topk == 0 or r.topk > @min(8, r.experts) or
            !std.math.isFinite(r.scale) or r.scale <= 0) return error.InvalidShape;
        const route_count = try std.math.mul(u32, r.rows, r.topk);
        if (route_count > 65535) return error.InvalidShape;
        try buffer.validateRegions(4, .{ r.logits, r.bias, r.ids, r.weights }, .{
            @as(usize, r.rows) * r.experts * 4, @as(usize, r.experts) * 4, @as(usize, route_count) * 4, @as(usize, route_count) * 4,
        }, @splat(4), 2);
        if (ctx.info.compute_major < 8) return error.UnsupportedCudaDevice;
        try self.program.init(ctx);
        var ptrs = [_]u64{ r.ids.ptr, r.weights.ptr, r.logits.ptr, r.bias.ptr };
        var experts = r.experts;
        var topk = r.topk;
        var scale = r.scale;
        var args = [_]?*anyopaque{ &ptrs[0], &ptrs[1], &ptrs[2], &ptrs[3], &experts, &topk, &scale };
        const route_threads: u32 = if (r.experts == 128 and ctx.info.compute_major == 12 and ctx.info.compute_minor <= 1) 32 else 256;
        try self.program.launch(ctx, .route, r.rows, 1, route_threads, &args);
    }

    /// Repeat each BF16 token for the selected-route layout. For NVFP4,
    /// publish the combined activation/expert outer scale beside each row.
    pub fn quantize(self: *Module, ctx: *Context, r: QuantizeRequest) !void {
        const fp4 = r.format == .nvfp4;
        const group: u32 = if (fp4) 16 else 32;
        if (r.input_rows == 0 or r.repeat == 0 or r.width == 0 or r.width > 65536 or
            r.width % group != 0 or (fp4 and r.expert_count == 0)) return error.InvalidShape;
        const output_rows = try std.math.mul(u32, r.input_rows, r.repeat);
        if (output_rows > 65535) return error.InvalidShape;
        const input_values = try std.math.mul(usize, r.input_rows, r.width);
        const output_values = try std.math.mul(usize, output_rows, r.width);
        const lengths = [7]usize{
            try std.math.mul(usize, input_values, 2),
            if (fp4) @as(usize, output_rows) * 4 else 0,
            if (fp4) try std.math.mul(usize, r.expert_count, 4) else 0,
            if (fp4) 4 else 0,
            if (fp4) output_values / 2 else output_values,
            output_values / group,
            if (fp4) @as(usize, output_rows) * 4 else 0,
        };
        try buffer.validateRegions(7, .{ r.input, r.expert_ids, r.weight_amax, r.weight_denominator, r.activation, r.activation_block_scale, r.row_outer_scale }, lengths, .{ 2, 4, 4, 4, 1, 1, 4 }, 4);
        if (r.calibrated_scale.ptr != 0) {
            if (!fp4) return error.InvalidShape;
            try buffer.validateRegions(1, .{r.calibrated_scale}, .{try std.math.mul(usize, r.expert_count, 4)}, .{4}, 1);
        }
        if (ctx.info.compute_major < 8) return error.UnsupportedCudaDevice;
        var addresses = [8]u64{
            r.activation.ptr,         r.activation_block_scale.ptr, r.row_outer_scale.ptr,
            r.input.ptr,              r.expert_ids.ptr,             r.weight_amax.ptr,
            r.weight_denominator.ptr, r.calibrated_scale.ptr,
        };
        var width = r.width;
        var repeat = r.repeat;
        var experts = r.expert_count;
        if (r.calibrated_scale.ptr != 0) {
            // The calibrated quantize kernel lives only in the non-matvec
            // ("projection") family; it never takes the SM120 fast path.
            try self.program.init(ctx);
            var calibrated_args = [_]?*anyopaque{
                &addresses[0], &addresses[1], &addresses[2], &addresses[3], &addresses[4],
                &addresses[5], &addresses[6], &width,        &repeat,       &experts,
                &addresses[7],
            };
            try self.program.launch(ctx, .quantize_nvfp4_calibrated, output_rows, 1, 256, &calibrated_args);
            return;
        }
        var args = [_]?*anyopaque{ &addresses[0], &addresses[1], &addresses[2], &addresses[3], &addresses[4], &addresses[5], &addresses[6], &width, &repeat, &experts };
        if (fp4 and sm120(ctx)) {
            try self.matvec.init(ctx);
            const share = !self.use_single_route and r.repeat > 1 and r.activation.ptr % @alignOf(u64) == 0;
            try self.matvec.launch(ctx, if (share) .quantize_nvfp4_routes else .quantize_nvfp4, if (share) r.input_rows else output_rows, 1, 256, &args);
        } else if (!fp4 and !self.use_single_route and sm120(ctx) and r.input_rows >= min_grouped_input_rows and r.activation.ptr % @alignOf(u32) == 0) {
            try self.matvec.init(ctx);
            try self.matvec.launch(ctx, .quantize_mxfp8_routes, r.input_rows, 1, threads, &args);
        } else {
            try self.program.init(ctx);
            try self.program.launch(ctx, if (fp4) .quantize_nvfp4 else .quantize_mxfp8, output_rows, 1, 256, &args);
        }
    }

    /// Reorder owned packed checkpoint tensors into contiguous Tensor Core
    /// fragments once at residency time. Both buffers retain their byte size.
    pub fn interleaveWeights(self: *Module, ctx: *Context, weights: *PackedWeights, format: Format, k: u32, n: u32, experts: u32) !void {
        if (format == .q8_0) return error.UnsupportedWeightFormat;
        const group: u32 = if (format == .nvfp4) 64 else 32;
        if (weights.interleaved or !sm120(ctx) or k == 0 or k % group != 0 or n == 0 or n % 16 != 0 or experts == 0) return;
        if (weights.values.borrowed or weights.scales.borrowed) return error.InvalidShape;
        const groups = try std.math.mul(u32, n / 16, experts);
        const tile_count: usize = try std.math.mul(usize, groups, k / group);
        var scale_width: u32 = if (format == .nvfp4) 4 else 1;
        const value_bytes = try std.math.mul(usize, tile_count, 512);
        const scale_bytes = try std.math.mul(usize, tile_count, @as(usize, 16) * scale_width);
        if (format == .nvfp4 and weights.scales.ptr % 4 != 0) return error.InvalidShape;
        try buffer.validateRegions(2, .{ weights.values, weights.scales }, .{ value_bytes, scale_bytes }, .{ 4, 1 }, 2);
        var values = try DeviceBuffer.allocWithPurpose(ctx, value_bytes, .model_cache);
        errdefer values.free(ctx);
        var scales = try DeviceBuffer.allocWithPurpose(ctx, scale_bytes, .model_cache);
        errdefer scales.free(ctx);
        try self.matvec.init(ctx);
        var addresses = [_]u64{ values.ptr, scales.ptr, weights.values.ptr, weights.scales.ptr };
        var tiles = k / group;
        var args = [_]?*anyopaque{ &addresses[0], &addresses[1], &addresses[2], &addresses[3], &tiles, &scale_width };
        try self.matvec.launch(ctx, .pack, groups, 1, 256, &args);
        try ctx.synchronize();
        weights.values.free(ctx);
        weights.scales.free(ctx);
        weights.values = values;
        weights.scales = scales;
        weights.interleaved = true;
    }

    pub fn run(self: *Module, ctx: *Context, r: Request) !void {
        return self.projectBlockScaled(ctx, r, .{});
    }

    fn projectBlockScaled(self: *Module, ctx: *Context, r: Request, grouped: GroupedRoutes) !void {
        if (r.format == .q8_0) return error.UnsupportedWeightFormat;
        try validate(r);
        if (ctx.info.compute_major < 8) return error.UnsupportedCudaDevice;
        const routed = if (grouped.table.ptr != 0) grouped.table else r.expert_ids;
        var addresses = [7]u64{
            r.output.ptr,             r.activation.ptr, r.activation_block_scale.ptr, r.weight.ptr,
            r.weight_block_scale.ptr, routed.ptr,       r.row_outer_scale.ptr,
        };
        var k = r.in_dim;
        var n = r.out_dim;
        var experts = r.expert_count;
        var args = [_]?*anyopaque{ &addresses[0], &addresses[1], &addresses[2], &addresses[3], &addresses[4], &addresses[5], &addresses[6], &k, &n, &experts };
        if (r.interleaved) {
            if (!supportsMatvec(ctx, r)) return error.InvalidShape;
            try self.matvec.init(ctx);
            if (grouped.table.ptr == 0) {
                try self.matvec.launch(ctx, if (r.format == .nvfp4) .nvfp4 else .mxfp8, r.out_dim / 16, r.rows, threads, &args);
            } else {
                const fp4 = r.format == .nvfp4;
                const pipelined = r.use_pipelined_projection and fp4 and grouped.width == routes_per_large_group and
                    r.rows >= 8192 and r.out_dim % 64 == 0 and (r.activation.ptr | r.weight.ptr | r.output.ptr) % 16 == 0;
                // A tuned schedule for this shape, measured on the GB10
                // (SM 12.1), the one SM 12.x part we have; keyed on shape.
                const banded = pipelined and r.in_dim == 1152 and r.out_dim == 2304;
                // The wide tile: the same products over 128 columns, so each
                // expert's weights and each route's activation are read by
                // half as many blocks.
                const wide = banded and r.out_dim % wide_tile_columns == 0 and !self.use_narrow_expert_tiles;
                const more_columns = grouped.width == routes_per_large_group and r.out_dim % 32 == 0;
                const entry: Matvec.Entry = if (wide) .nvfp4_routes64_cols128_band16 else if (banded) .nvfp4_routes64_cols64_band16 else if (pipelined) .nvfp4_routes64_cols64_pipelined else switch (grouped.width) {
                    routes_per_group => if (fp4) .nvfp4_routes8 else .mxfp8_routes8,
                    routes_per_wide_group => if (fp4) .nvfp4_routes32 else .mxfp8_routes32,
                    routes_per_large_group => if (more_columns)
                        (if (fp4) .nvfp4_routes64_cols32 else .mxfp8_routes64_cols32)
                    else
                        (if (fp4) .nvfp4_routes64 else .mxfp8_routes64),
                    else => unreachable,
                };
                var count = grouped.count.ptr;
                var grouped_args = args ++ [_]?*anyopaque{&count};
                const columns: u32 = if (wide) wide_tile_columns else if (pipelined) 64 else if (more_columns) 32 else 16;
                const block_threads: u32 = if (pipelined) 256 else threads;
                const groups = grouped.table.len / groupBytes(grouped.width);
                const grid_y = if (banded) std.mem.alignForward(usize, groups, 16) else groups;
                try self.matvec.launch(ctx, entry, r.out_dim / columns, @intCast(grid_y), block_threads, &grouped_args);
            }
            return;
        }
        try self.program.init(ctx);
        const columns = (r.out_dim - 1) / columns_per_block + 1;
        try self.program.launch(ctx, switch (r.format) {
            .nvfp4 => .nvfp4,
            .mxfp8 => .mxfp8,
            .q8_0 => unreachable,
        }, columns, r.rows, threads, &args);
    }

    /// Multiply BF16 activations by weights expanded from packed checkpoint
    /// fragments to BF16 at the Tensor Core input, with F32 accumulation.
    pub fn runBf16(self: *Module, ctx: *Context, r: Bf16Request) !void {
        try self.projectBf16(ctx, r, .{}, null);
    }

    fn projectBf16(self: *Module, ctx: *Context, r: Bf16Request, grouped: GroupedRoutes, swiglu: ?WeightedSwiGlu) !void {
        if (r.format == .q8_0) return error.UnsupportedWeightFormat;
        const fp4 = r.format == .nvfp4;
        const tile_width: u32 = if (fp4) 64 else 32;
        const scale_group: u32 = if (fp4) 16 else 32;
        if (!sm120(ctx)) return error.UnsupportedCudaDevice;
        if (!r.weights.interleaved or r.input_rows == 0 or r.repeat == 0 or r.expert_count == 0 or
            r.in_dim == 0 or r.in_dim % tile_width != 0 or r.out_dim == 0 or r.out_dim % 16 != 0)
            return error.InvalidShape;
        const rows = try std.math.mul(u32, r.input_rows, r.repeat);
        if (rows > 65535) return error.InvalidShape;
        const weight_rows = try std.math.mul(usize, r.expert_count, r.out_dim);
        const input_elements = try std.math.mul(usize, r.input_rows, r.in_dim);
        const output_elements = try std.math.mul(usize, rows, r.out_dim);
        const route_weights = if (swiglu) |activation| activation.route_weights else DeviceBuffer{};
        const lengths = [8]usize{
            try std.math.mul(usize, input_elements, 2),
            try std.math.mul(usize, weight_rows, if (fp4) r.in_dim / 2 else r.in_dim),
            try std.math.mul(usize, weight_rows, r.in_dim / scale_group),
            @as(usize, rows) * 4,
            if (fp4) try std.math.mul(usize, r.expert_count, 4) else 0,
            if (fp4) 4 else 0,
            if (swiglu != null) @as(usize, rows) * @sizeOf(f32) else 0,
            try std.math.mul(usize, output_elements, if (swiglu == null) @sizeOf(u16) else 1),
        };
        try buffer.validateRegions(8, .{ r.input, r.weights.values, r.weights.scales, r.expert_ids, r.weights.amax, r.weights.denominator, route_weights, r.output }, lengths, .{ 4, 16, 1, 4, 4, 4, 4, 2 }, 7);
        if (fp4 and r.weights.scales.ptr % 4 != 0) return error.InvalidShape;
        try self.matvec.init(ctx);
        const share_weights = grouped.table.ptr != 0;
        const stream = !share_weights and blockScaledMmaIsa(ctx) and rows == 8 and r.out_dim == 2304;
        const routing = if (share_weights) grouped.table.ptr else r.expert_ids.ptr;
        var ptrs = [_]u64{ r.output.ptr, r.input.ptr, r.weights.values.ptr, r.weights.scales.ptr, routing, r.weights.amax.ptr, r.weights.denominator.ptr };
        var k = r.in_dim;
        var n = r.out_dim;
        var experts = r.expert_count;
        var repeat = r.repeat;
        var count = grouped.count.ptr;
        var args = [_]?*anyopaque{ &ptrs[0], &ptrs[1], &ptrs[2], &ptrs[3], &ptrs[4], &ptrs[5], &ptrs[6], &k, &n, &experts, &repeat, &count };
        if (swiglu) |activation| {
            if (share_weights or r.input_rows != 1) return error.InvalidShape;
            var weights = route_weights.ptr;
            var gate_cap = activation.gate_cap;
            var up_cap = activation.up_cap;
            var fused_args = args[0..11].* ++ [_]?*anyopaque{ &weights, &gate_cap, &up_cap };
            const entry: Matvec.Entry = if (stream and r.in_dim == 2304)
                if (fp4) .nvfp4_bf16_stream_swiglu else .mxfp8_bf16_stream_swiglu
            else if (fp4) .nvfp4_bf16_swiglu else .mxfp8_bf16_swiglu;
            try self.matvec.launch(ctx, entry, r.out_dim / 16, rows, threads, &fused_args);
        } else if (share_weights) {
            const entry: Matvec.Entry = switch (grouped.width) {
                routes_per_group => if (fp4) .nvfp4_bf16_grouped else .mxfp8_bf16_grouped,
                routes_per_wide_group => if (fp4) .nvfp4_bf16_routes32 else .mxfp8_bf16_routes32,
                routes_per_large_group => if (fp4) .nvfp4_bf16_routes64 else .mxfp8_bf16_routes64,
                else => unreachable,
            };
            try self.matvec.launch(ctx, entry, r.out_dim / 16, @intCast(grouped.table.len / groupBytes(grouped.width)), threads, &args);
        } else {
            const entry: Matvec.Entry = if (stream and r.in_dim == 1152)
                if (fp4) .nvfp4_bf16_stream else .mxfp8_bf16_stream
            else if (fp4) .nvfp4_bf16 else .mxfp8_bf16;
            try self.matvec.launch(ctx, entry, r.out_dim / 16, rows, threads, args[0..11]);
        }
    }

    fn groupRoutes(self: *Module, ctx: *Context, r: FfnRequest, layout: FfnLayout, ids: DeviceBuffer) !GroupedRoutes {
        if (self.use_single_route or !r.gate_up.interleaved or !r.down.interleaved or layout.groups.bytes == 0 or
            (r.activation_precision != .bf16 and r.rows < min_grouped_input_rows) or
            !blockScaledMmaIsa(ctx)) return .{};
        const groups: GroupedRoutes = .{ .table = try layout.groups.view(r.scratch), .count = try layout.group_count.view(r.scratch), .width = layout.group_width };
        try self.matvec.init(ctx);
        var ptrs = [_]u64{ groups.table.ptr, groups.count.ptr, ids.ptr };
        var rows = layout.routed_rows;
        var experts = r.experts;
        if (groups.width == routes_per_large_group) {
            const metadata = try layout.group_metadata.view(r.scratch);
            var prefixes = metadata.ptr;
            var cursors = metadata.ptr + metadata.len / 2;
            var count_args = [_]?*anyopaque{ &ptrs[0], &ptrs[1], &prefixes, &cursors, &ptrs[2], &rows, &experts };
            try self.matvec.launch(ctx, .group_rows64_count, 1, 1, route_group_threads, &count_args);
            var scatter_args = [_]?*anyopaque{ &ptrs[0], &prefixes, &cursors, &ptrs[2], &rows, &experts };
            try self.matvec.launch(ctx, .group_rows64_scatter, (rows - 1) / route_group_threads + 1, 1, route_group_threads, &scatter_args);
            return groups;
        }
        var args = [_]?*anyopaque{ &ptrs[0], &ptrs[1], &ptrs[2], &rows, &experts };
        const entry: Matvec.Entry = if (rows <= small_grouped_routes)
            .group_rows
        else if (rows <= medium_grouped_routes)
            .group_rows_512
        else
            .group_rows32_4096;
        const group_threads: u32 = if (groups.width == routes_per_wide_group) wide_route_group_threads else route_group_threads;
        try self.matvec.launch(ctx, entry, 1, 1, group_threads, &args);
        return groups;
    }

    fn projectFfn(self: *Module, ctx: *Context, precision: ActivationPrecision, projection: Request, input: QuantizeRequest, weights: PackedWeights, grouped: GroupedRoutes, swiglu: ?WeightedSwiGlu) !void {
        if (precision == .bf16) {
            try self.projectBf16(ctx, .{
                .format = projection.format,
                .input = input.input,
                .weights = weights,
                .expert_ids = projection.expert_ids,
                .output = projection.output,
                .input_rows = input.input_rows,
                .repeat = input.repeat,
                .in_dim = projection.in_dim,
                .out_dim = projection.out_dim,
                .expert_count = projection.expert_count,
            }, grouped, swiglu);
        } else {
            try self.quantize(ctx, input);
            try self.projectBlockScaled(ctx, projection, grouped);
        }
    }

    fn quantizeNvfp4Wide(self: *Module, ctx: *Context, r: QuantizeRequest) !void {
        const entry: Matvec.Entry = if (r.width == 2304) .quantize_nvfp4_w2304_compact8 else .quantize_nvfp4_w1152_quad;
        var pointers = [_]u64{
            r.activation.ptr, r.activation_block_scale.ptr, r.row_outer_scale.ptr,    r.input.ptr,
            r.expert_ids.ptr, r.weight_amax.ptr,            r.weight_denominator.ptr,
        };
        var experts = r.expert_count;
        var args = [_]?*anyopaque{ &pointers[0], &pointers[1], &pointers[2], &pointers[3], &pointers[4], &pointers[5], &pointers[6], &experts };
        try self.matvec.launch(ctx, entry, r.input_rows, 1, 128, &args);
    }

    fn projectGateUpWide(self: *Module, ctx: *Context, r: Request, grouped: GroupedRoutes, output: DeviceBuffer, swiglu: WeightedSwiGlu) !void {
        var pointers = [_]u64{
            output.ptr,            r.activation.ptr,         r.activation_block_scale.ptr,
            r.weight.ptr,          r.weight_block_scale.ptr, grouped.table.ptr,
            r.row_outer_scale.ptr, grouped.count.ptr,        swiglu.route_weights.ptr,
        };
        var k = r.in_dim;
        var n = r.out_dim;
        var experts = r.expert_count;
        var gate_cap = swiglu.gate_cap;
        var up_cap = swiglu.up_cap;
        var args = [_]?*anyopaque{
            &pointers[0], &pointers[1], &pointers[2], &pointers[3], &pointers[4], &pointers[5], &pointers[6],
            &k,           &n,           &experts,     &pointers[7], &pointers[8], &gate_cap,    &up_cap,
        };
        const fp4 = r.format == .nvfp4;
        const group_band: usize = if (fp4) 8 else 16;
        const groups = grouped.table.len / groupBytes(grouped.width);
        const grid_y = std.mem.alignForward(usize, groups, group_band);
        const wide = fp4 and r.out_dim % wide_tile_columns == 0 and !self.use_narrow_expert_tiles;
        const entry: Matvec.Entry = if (wide) .nvfp4_routes64_cols128_compact8_swiglu else if (fp4) .nvfp4_routes64_cols64_compact8_swiglu else .mxfp8_routes64_cols48_compact8_swiglu;
        const columns: u32 = if (wide) wide_tile_columns else if (fp4) 64 else 48;
        const block_threads: u32 = if (fp4) 256 else threads;
        try self.matvec.launch(ctx, entry, r.out_dim / columns, @intCast(grid_y), block_threads, &args);
    }

    /// Routed FFN for checkpoint-native packed weights. Router
    /// logits are supplied in F32 by the caller's BF16 projection.
    pub fn runFfn(self: *Module, ctx: *Context, r: FfnRequest) !void {
        if (r.format == .q8_0) return self.runQ8Ffn(ctx, r);
        const layout = try FfnLayout.plan(r);
        if (!std.math.isFinite(r.route_scale) or r.route_scale <= 0 or
            !std.math.isFinite(r.gate_cap) or r.gate_cap <= 0 or
            !std.math.isFinite(r.up_cap) or r.up_cap <= 0) return error.InvalidShape;
        const row_bytes = @as(usize, r.rows) * r.hidden * 2;
        const fp4 = r.format == .nvfp4;
        const columns = @as(usize, r.experts) * r.hidden * r.intermediate;
        const scale_group: usize = if (fp4) 16 else 32;
        const amax_bytes: usize = if (fp4) @as(usize, r.experts) * 4 else 0;
        const denominator_bytes: usize = if (fp4) 4 else 0;
        const selected = r.selected != null;
        try buffer.validateRegions(13, .{
            r.input,       r.logits,      r.router_bias, r.gate_up.values,   r.gate_up.scales, r.gate_up.amax, r.gate_up.denominator,
            r.down.values, r.down.scales, r.down.amax,   r.down.denominator, r.output,         r.scratch,
        }, .{
            row_bytes,                         if (selected) 0 else @as(usize, r.rows) * r.experts * 4, if (selected) 0 else @as(usize, r.experts) * 4,
            if (fp4) columns else 2 * columns, 2 * columns / scale_group,                               amax_bytes,
            denominator_bytes,                 if (fp4) columns / 2 else columns,                       columns / scale_group,
            amax_bytes,                        denominator_bytes,                                       row_bytes,
            layout.bytes,
        }, .{ 2, 4, 4, 1, 1, 4, 4, 1, 1, 4, 4, 2, 16 }, 11);

        const ids = try layout.ids.view(r.scratch);
        const route_weights = try layout.route_weights.view(r.scratch);
        const encoded = try layout.encoded.view(r.scratch);
        const block_scale = try layout.block_scale.view(r.scratch);
        const outer_scale = try layout.outer_scale.view(r.scratch);
        const projected = try layout.projected.view(r.scratch);
        const activated = try layout.activated.view(r.scratch);
        if (r.selected) |routes| {
            const bytes = @as(usize, layout.routed_rows) * 4;
            if (routes.ids.len < bytes or routes.weights.len < bytes) return error.InvalidShape;
            try ids.copyFromCurrentDevice(ctx, routes.ids, bytes);
            try route_weights.copyFromCurrentDevice(ctx, routes.weights, bytes);
        } else try self.selectRoutes(ctx, .{
            .logits = r.logits,
            .bias = r.router_bias,
            .ids = ids,
            .weights = route_weights,
            .rows = r.rows,
            .experts = r.experts,
            .topk = r.topk,
            .scale = r.route_scale,
        });
        var experts = r.experts;
        var topk = r.topk;
        const grouped = try self.groupRoutes(ctx, r, layout, ids);
        const swiglu: ?WeightedSwiGlu = if (!self.use_single_route and r.activation_precision == .bf16 and
            r.rows == 1 and blockScaledMmaIsa(ctx))
            .{ .route_weights = route_weights, .gate_cap = r.gate_cap, .up_cap = r.up_cap }
        else
            null;

        var quantize_request: QuantizeRequest = .{
            .format = r.format,
            .input = r.input,
            .expert_ids = ids,
            .weight_amax = r.gate_up.amax,
            .weight_denominator = r.gate_up.denominator,
            .activation = encoded,
            .activation_block_scale = block_scale,
            .row_outer_scale = outer_scale,
            .input_rows = r.rows,
            .repeat = r.topk,
            .width = r.hidden,
            .expert_count = r.experts,
        };
        var projection: Request = .{
            .use_pipelined_projection = r.use_pipelined_projection,
            .format = r.format,
            .activation = encoded,
            .activation_block_scale = block_scale,
            .weight = r.gate_up.values,
            .interleaved = r.gate_up.interleaved,
            .weight_block_scale = r.gate_up.scales,
            .expert_ids = ids,
            .row_outer_scale = outer_scale,
            .output = if (swiglu != null) activated else projected,
            .rows = layout.routed_rows,
            .in_dim = r.hidden,
            .out_dim = r.intermediate * 2,
            .expert_count = r.experts,
        };
        const fused_gate_up = r.use_pipelined_projection and r.activation_precision == .block_scaled and
            sm120(ctx) and ctx.info.compute_minor == 1 and grouped.width == routes_per_large_group and
            layout.routed_rows >= 8192 and r.hidden == 2304 and r.intermediate == 1152 and r.topk == 8 and
            (r.gate_up.values.ptr | r.gate_up.scales.ptr) % 16 == 0;
        if (fused_gate_up) {
            try self.matvec.init(ctx);
            if (fp4) {
                try self.quantizeNvfp4Wide(ctx, quantize_request);
            } else {
                var compact = quantize_request;
                compact.repeat = 1;
                try self.quantize(ctx, compact);
            }
            try self.projectGateUpWide(ctx, projection, grouped, activated, .{
                .route_weights = route_weights,
                .gate_cap = r.gate_cap,
                .up_cap = r.up_cap,
            });
        } else {
            try self.projectFfn(ctx, r.activation_precision, projection, quantize_request, r.gate_up, grouped, swiglu);
        }
        var activation_ptrs = [3]u64{ activated.ptr, projected.ptr, route_weights.ptr };
        var intermediate = r.intermediate;
        var routed_rows = layout.routed_rows;
        var gate_cap = r.gate_cap;
        var up_cap = r.up_cap;
        const fuse = !self.use_single_route and r.activation_precision == .block_scaled and sm120(ctx) and
            r.rows >= min_grouped_input_rows and r.intermediate == 1152;
        if (fuse and !fused_gate_up) {
            try self.matvec.init(ctx);
            var ptrs = [_]u64{ encoded.ptr, block_scale.ptr, outer_scale.ptr, projected.ptr, route_weights.ptr, ids.ptr, r.down.amax.ptr, r.down.denominator.ptr };
            var fused_args = [_]?*anyopaque{ &ptrs[0], &ptrs[1], &ptrs[2], &ptrs[3], &ptrs[4], &ptrs[5], &ptrs[6], &ptrs[7], &experts, &gate_cap, &up_cap };
            try self.matvec.launch(ctx, if (fp4) .activate_nvfp4_1152 else .activate_mxfp8_1152, layout.routed_rows, 1, if (fp4) 256 else threads, &fused_args);
        } else if (!fused_gate_up and swiglu == null) {
            // Routes given by the caller with tile-order banks never pass
            // through a path that loads the projection program.
            if (self.program.module == null) try self.program.init(ctx);
            var activation_args = [_]?*anyopaque{ &activation_ptrs[0], &activation_ptrs[1], &activation_ptrs[2], &intermediate, &routed_rows, &gate_cap, &up_cap };
            try self.program.launch(ctx, .activate, (r.intermediate - 1) / threads + 1, layout.routed_rows, threads, &activation_args);
        }

        quantize_request.input = activated;
        quantize_request.weight_amax = r.down.amax;
        quantize_request.weight_denominator = r.down.denominator;
        quantize_request.input_rows = layout.routed_rows;
        quantize_request.repeat = 1;
        quantize_request.width = r.intermediate;
        projection.interleaved = r.down.interleaved;
        projection.weight = r.down.values;
        projection.weight_block_scale = r.down.scales;
        projection.output = projected;
        projection.in_dim = r.intermediate;
        projection.out_dim = r.hidden;
        if (fused_gate_up) {
            if (fp4) try self.quantizeNvfp4Wide(ctx, quantize_request) else try self.quantize(ctx, quantize_request);
        }
        if (fuse) try self.projectBlockScaled(ctx, projection, grouped) else try self.projectFfn(ctx, r.activation_precision, projection, quantize_request, r.down, grouped, null);
        var output = r.output.ptr;
        var routed_output = projected.ptr;
        var hidden = r.hidden;
        var rows = r.rows;
        var combine_args = [_]?*anyopaque{ &output, &routed_output, &hidden, &rows, &topk };
        if (self.program.module == null) try self.program.init(ctx);
        try self.program.launch(ctx, .combine, (r.hidden - 1) / threads + 1, r.rows, threads, &combine_args);
    }

    /// `runFfn` over Q8_0 banks (BF16 activations, chosen routes only):
    /// the gate/up and down projections take `antfly_routed_q8_0_projection_bf16`
    /// (`antfly_tile.block_scaled.cuda_routed_q8_header`), between them the
    /// weighted capped SwiGLU and after them the route sum the other formats
    /// use. Every route computes on its own, so a row's outputs keep their
    /// bits at any row count.
    fn runQ8Ffn(self: *Module, ctx: *Context, r: FfnRequest) !void {
        var plain = r;
        plain.activation_precision = .bf16;
        const layout = try FfnLayout.plan(plain);
        const routes = r.selected orelse return error.InvalidShape;
        if (!std.math.isFinite(r.gate_cap) or r.gate_cap <= 0 or !std.math.isFinite(r.up_cap) or r.up_cap <= 0) return error.InvalidShape;
        const gate_up_values = @as(usize, r.experts) * 2 * r.intermediate * r.hidden;
        const down_values = @as(usize, r.experts) * r.hidden * r.intermediate;
        try buffer.validateRegions(7, .{ r.input, r.gate_up.values, r.gate_up.scales, r.down.values, r.down.scales, r.output, r.scratch }, .{
            @as(usize, r.rows) * r.hidden * 2, gate_up_values, gate_up_values / 16, down_values, down_values / 16, @as(usize, r.rows) * r.hidden * 2, layout.bytes,
        }, .{ 16, 16, 2, 16, 2, 2, 16 }, 6);
        const ids = try layout.ids.view(r.scratch);
        const route_weights = try layout.route_weights.view(r.scratch);
        const projected = try layout.projected.view(r.scratch);
        const activated = try layout.activated.view(r.scratch);
        const bytes = @as(usize, layout.routed_rows) * 4;
        if (routes.ids.len < bytes or routes.weights.len < bytes) return error.InvalidShape;
        try ids.copyFromCurrentDevice(ctx, routes.ids, bytes);
        try route_weights.copyFromCurrentDevice(ctx, routes.weights, bytes);
        try self.program.init(ctx);
        try self.projectQ8(ctx, projected, r.input, r.gate_up, ids, r.hidden, 2 * r.intermediate, r.experts, r.topk, layout.routed_rows);
        var activation_ptrs = [3]u64{ activated.ptr, projected.ptr, route_weights.ptr };
        var intermediate = r.intermediate;
        var routed_rows = layout.routed_rows;
        var gate_cap = r.gate_cap;
        var up_cap = r.up_cap;
        var activation_args = [_]?*anyopaque{ &activation_ptrs[0], &activation_ptrs[1], &activation_ptrs[2], &intermediate, &routed_rows, &gate_cap, &up_cap };
        try self.program.launch(ctx, .activate, (r.intermediate - 1) / threads + 1, layout.routed_rows, threads, &activation_args);
        try self.projectQ8(ctx, projected, activated, r.down, ids, r.intermediate, r.hidden, r.experts, 1, layout.routed_rows);
        var output = r.output.ptr;
        var routed_output = projected.ptr;
        var hidden = r.hidden;
        var rows = r.rows;
        var topk = r.topk;
        var combine_args = [_]?*anyopaque{ &output, &routed_output, &hidden, &rows, &topk };
        try self.program.launch(ctx, .combine, (r.hidden - 1) / threads + 1, r.rows, threads, &combine_args);
    }

    /// `routes` rows of `[routes, n]` BF16 from Q8_0 expert weights.
    pub fn projectQ8(self: *Module, ctx: *Context, out: DeviceBuffer, input: DeviceBuffer, weights: PackedWeights, ids: DeviceBuffer, k: u32, n: u32, experts: u32, repeat: u32, routes: u32) !void {
        if (k == 0 or k % 32 != 0 or n == 0 or routes == 0 or routes > 65535 or repeat == 0 or experts == 0) return error.InvalidShape;
        try self.program.init(ctx);
        var ptrs = [_]u64{ out.ptr, input.ptr, weights.values.ptr, weights.scales.ptr, ids.ptr };
        var kk = k;
        var nn = n;
        var ee = experts;
        var rr = repeat;
        var args = [_]?*anyopaque{ &ptrs[0], &ptrs[1], &ptrs[2], &ptrs[3], &ptrs[4], &kk, &nn, &ee, &rr };
        try self.program.launch(ctx, .q8_0, (n + 3) / 4, routes, 128, &args);
    }

    /// Gate, up and down as three independent NVFP4 projections (see
    /// `SeparateFfnRequest`): quantize and project each on its own, combine
    /// gate/up with a plain (uncapped) SwiGLU, quantize and project down,
    /// then reduce the `topk` routed rows per input row exactly as `runFfn`
    /// does.
    pub fn runSeparateFfn(self: *Module, ctx: *Context, r: SeparateFfnRequest) !void {
        const layout = try SeparateFfnLayout.plan(r);
        if (!std.math.isFinite(r.route_scale) or r.route_scale <= 0) return error.InvalidShape;
        const row_bytes = @as(usize, r.rows) * r.hidden * 2;
        const selected = r.selected != null;
        try buffer.validateRegions(3, .{ r.input, r.logits, r.router_bias }, .{
            row_bytes, if (selected) 0 else @as(usize, r.rows) * r.experts * 4, if (selected) 0 else @as(usize, r.experts) * 4,
        }, .{ 2, 4, 4 }, 1);
        if (r.scratch.len < layout.bytes) return error.InvalidShape;

        const ids = try layout.ids.view(r.scratch);
        const route_weights = try layout.route_weights.view(r.scratch);
        if (r.selected) |routes| {
            const bytes = @as(usize, layout.routed_rows) * 4;
            if (routes.ids.len < bytes or routes.weights.len < bytes) return error.InvalidShape;
            try ids.copyFromCurrentDevice(ctx, routes.ids, bytes);
            try route_weights.copyFromCurrentDevice(ctx, routes.weights, bytes);
        } else try self.selectRoutes(ctx, .{
            .logits = r.logits,
            .bias = r.router_bias,
            .ids = ids,
            .weights = route_weights,
            .rows = r.rows,
            .experts = r.experts,
            .topk = r.topk,
            .scale = r.route_scale,
        });

        const gate_encoded = try layout.gate_encoded.view(r.scratch);
        const gate_scale = try layout.gate_scale.view(r.scratch);
        const gate_outer = try layout.gate_outer.view(r.scratch);
        const gate_out = try layout.gate_out.view(r.scratch);
        try self.quantize(ctx, .{
            .format = r.format,
            .input = r.input,
            .expert_ids = ids,
            .weight_amax = r.gate.amax,
            .weight_denominator = r.gate.denominator,
            .activation = gate_encoded,
            .activation_block_scale = gate_scale,
            .row_outer_scale = gate_outer,
            .input_rows = r.rows,
            .repeat = r.topk,
            .width = r.hidden,
            .expert_count = r.experts,
            .calibrated_scale = r.calibrated_gate_scale,
        });
        try self.run(ctx, .{
            .format = r.format,
            .activation = gate_encoded,
            .activation_block_scale = gate_scale,
            .weight = r.gate.values,
            .weight_block_scale = r.gate.scales,
            .expert_ids = ids,
            .row_outer_scale = gate_outer,
            .output = gate_out,
            .rows = layout.routed_rows,
            .in_dim = r.hidden,
            .out_dim = r.intermediate,
            .expert_count = r.experts,
        });

        const up_encoded = try layout.up_encoded.view(r.scratch);
        const up_scale = try layout.up_scale.view(r.scratch);
        const up_outer = try layout.up_outer.view(r.scratch);
        const up_out = try layout.up_out.view(r.scratch);
        try self.quantize(ctx, .{
            .format = r.format,
            .input = r.input,
            .expert_ids = ids,
            .weight_amax = r.up.amax,
            .weight_denominator = r.up.denominator,
            .activation = up_encoded,
            .activation_block_scale = up_scale,
            .row_outer_scale = up_outer,
            .input_rows = r.rows,
            .repeat = r.topk,
            .width = r.hidden,
            .expert_count = r.experts,
            .calibrated_scale = r.calibrated_up_scale,
        });
        try self.run(ctx, .{
            .format = r.format,
            .activation = up_encoded,
            .activation_block_scale = up_scale,
            .weight = r.up.values,
            .weight_block_scale = r.up.scales,
            .expert_ids = ids,
            .row_outer_scale = up_outer,
            .output = up_out,
            .rows = layout.routed_rows,
            .in_dim = r.hidden,
            .out_dim = r.intermediate,
            .expert_count = r.experts,
        });

        // Unweighted: the calibrated NVFP4 down quantizer below assumes the
        // checkpoint's unweighted SwiGLU magnitude. `route_weights` is
        // applied after the down projection instead, in the combine step.
        const activated = try layout.activated.view(r.scratch);
        try self.program.init(ctx);
        var gate_ptr = gate_out.ptr;
        var up_ptr = up_out.ptr;
        var activated_ptr = activated.ptr;
        var intermediate = r.intermediate;
        var routed_rows = layout.routed_rows;
        var activate_args = [_]?*anyopaque{ &activated_ptr, &gate_ptr, &up_ptr, &intermediate, &routed_rows };
        try self.program.launch(ctx, .activate_separate, (r.intermediate - 1) / threads + 1, layout.routed_rows, threads, &activate_args);

        const down_encoded = try layout.down_encoded.view(r.scratch);
        const down_scale = try layout.down_scale.view(r.scratch);
        const down_outer = try layout.down_outer.view(r.scratch);
        const down_out = try layout.down_out.view(r.scratch);
        try self.quantize(ctx, .{
            .format = r.format,
            .input = activated,
            .expert_ids = ids,
            .weight_amax = r.down.amax,
            .weight_denominator = r.down.denominator,
            .activation = down_encoded,
            .activation_block_scale = down_scale,
            .row_outer_scale = down_outer,
            .input_rows = layout.routed_rows,
            .repeat = 1,
            .width = r.intermediate,
            .expert_count = r.experts,
            .calibrated_scale = r.calibrated_down_scale,
        });
        try self.run(ctx, .{
            .format = r.format,
            .activation = down_encoded,
            .activation_block_scale = down_scale,
            .weight = r.down.values,
            .weight_block_scale = r.down.scales,
            .expert_ids = ids,
            .row_outer_scale = down_outer,
            .output = down_out,
            .rows = layout.routed_rows,
            .in_dim = r.intermediate,
            .out_dim = r.hidden,
            .expert_count = r.experts,
        });

        var output = r.output.ptr;
        var routed_output = down_out.ptr;
        var route_weights_ptr = route_weights.ptr;
        var hidden = r.hidden;
        var rows = r.rows;
        var topk = r.topk;
        var combine_args = [_]?*anyopaque{ &output, &routed_output, &route_weights_ptr, &hidden, &rows, &topk };
        try self.program.launch(ctx, .combine_weighted, (r.hidden - 1) / threads + 1, r.rows, threads, &combine_args);
    }
};

/// Q8_0 expert banks for the tests: GGUF layer 23's (`ANTFLY_INKLING2_GGUF_DIR`)
/// when set, otherwise seeded codes and scales of the same geometry.
const Q8TestBanks = struct {
    gate_up_values: []u8,
    gate_up_scales: []u8,
    down_values: []u8,
    down_scales: []u8,
    from_gguf: bool,

    const hidden = 2304;
    const intermediate = 1152;
    const experts = 128;

    fn init(allocator: std.mem.Allocator) !Q8TestBanks {
        const platform = @import("antfly_platform");
        if (platform.env.getenv("ANTFLY_INKLING2_GGUF_DIR")) |dir| {
            const gguf_model = @import("../../architectures/inkling2_gguf.zig");
            var manifest = try @import("../../models/manifest.zig").loadListingFromDir(allocator, dir);
            defer manifest.deinit();
            var model = try gguf_model.Model.openForInspection(allocator, manifest.gguf_path.?);
            defer model.deinit();
            var gate_up = try model.reader.projection(23, .w13, model.text);
            defer gate_up.deinit();
            var down = try model.reader.projection(23, .w2, model.text);
            defer down.deinit();
            if (gate_up.outer_scale != null) return error.TestUnexpectedResult;
            return .{
                .gate_up_values = try allocator.dupe(u8, gate_up.values),
                .gate_up_scales = try allocator.dupe(u8, gate_up.scales),
                .down_values = try allocator.dupe(u8, down.values),
                .down_scales = try allocator.dupe(u8, down.scales),
                .from_gguf = true,
            };
        }
        var prng = std.Random.DefaultPrng.init(23);
        const self: Q8TestBanks = .{
            .gate_up_values = try allocator.alloc(u8, experts * 2 * intermediate * hidden),
            .gate_up_scales = try allocator.alloc(u8, experts * 2 * intermediate * hidden / 16),
            .down_values = try allocator.alloc(u8, experts * hidden * intermediate),
            .down_scales = try allocator.alloc(u8, experts * hidden * intermediate / 16),
            .from_gguf = false,
        };
        for ([_][]u8{ self.gate_up_values, self.down_values }) |values| for (values) |*v| {
            v.* = @bitCast(@as(i8, @intCast(prng.random().intRangeAtMost(i32, -127, 127))));
        };
        for ([_][]u8{ self.gate_up_scales, self.down_scales }) |scales| for (0..scales.len / 2) |i| {
            const scale: f16 = @floatCast(prng.random().float(f32) * 0.002 + 0.0001);
            std.mem.writeInt(u16, scales[2 * i ..][0..2], @bitCast(scale), .little);
        };
        return self;
    }

    fn deinit(self: *Q8TestBanks, allocator: std.mem.Allocator) void {
        for ([_][]u8{ self.gate_up_values, self.gate_up_scales, self.down_values, self.down_scales }) |bytes| allocator.free(bytes);
    }
};

test "CUDA Q8_0 routed projection is bit identical to its host reference over Q8_0 experts" {
    const build_options = @import("build_options");
    if (comptime !build_options.enable_cuda) return error.SkipZigTest;
    const allocator = std.testing.allocator;
    var ctx = Context.initDefault() catch return error.SkipZigTest;
    defer ctx.deinit();
    var module: Module = .{};
    defer module.deinit(&ctx);
    var banks = try Q8TestBanks.init(allocator);
    defer banks.deinit(allocator);
    const B = Q8TestBanks;
    const description = @import("antfly_tile").block_scaled;
    const routes = 16;
    const ids = [routes]u32{ 0, 5, 17, 42, 63, 64, 99, 127, 3, 3, 88, 101, 12, 77, 120, 200 };
    var prng = std.Random.DefaultPrng.init(5);
    const input = try allocator.alloc(u16, routes * B.hidden);
    defer allocator.free(input);
    for (input) |*v| v.* = @truncate(@as(u32, @bitCast((prng.random().float(f32) - 0.5) * 4)) >> 16);
    var device = struct { values: DeviceBuffer, scales: DeviceBuffer, x: DeviceBuffer, ids: DeviceBuffer, out: DeviceBuffer }{
        .values = try DeviceBuffer.allocWithPurpose(&ctx, banks.gate_up_values.len, .command_workspace),
        .scales = try DeviceBuffer.allocWithPurpose(&ctx, banks.gate_up_scales.len, .command_workspace),
        .x = try DeviceBuffer.allocWithPurpose(&ctx, input.len * 2, .command_workspace),
        .ids = try DeviceBuffer.allocWithPurpose(&ctx, routes * 4, .command_workspace),
        .out = try DeviceBuffer.allocWithPurpose(&ctx, routes * 2 * B.intermediate * 2, .command_workspace),
    };
    defer inline for (.{ "values", "scales", "x", "ids", "out" }) |name| @field(device, name).free(&ctx);
    try device.values.copyFromHost(&ctx, banks.gate_up_values);
    try device.scales.copyFromHost(&ctx, banks.gate_up_scales);
    try device.x.copyFromHost(&ctx, std.mem.sliceAsBytes(input));
    try device.ids.copyFromHost(&ctx, std.mem.sliceAsBytes(&ids));
    const n = 2 * B.intermediate;
    // Gate/up over one input row per route (repeat 1).
    try module.projectQ8(&ctx, device.out, device.x, .{ .values = device.values, .scales = device.scales }, device.ids, B.hidden, n, B.experts, 1, routes);
    const got = try allocator.alloc(u16, routes * n);
    defer allocator.free(got);
    try device.out.copyToHost(&ctx, std.mem.sliceAsBytes(got));
    var nonzero: usize = 0;
    for (0..routes) |route| for (0..n) |column| {
        const expected: u16 = if (ids[route] >= B.experts) 0 else blk: {
            const row = @as(usize, ids[route]) * n + column;
            const codes: []const i8 = @ptrCast(banks.gate_up_values[row * B.hidden ..][0..B.hidden]);
            const scales: []const u16 = @alignCast(std.mem.bytesAsSlice(u16, banks.gate_up_scales[row * (B.hidden / 16) ..][0 .. B.hidden / 16]));
            const value = description.routedQ8Reference(input[route * B.hidden ..][0..B.hidden], codes, scales);
            const bits: u32 = @bitCast(value);
            break :blk @truncate((bits +% (0x7fff + ((bits >> 16) & 1))) >> 16);
        };
        if (expected & 0x7fff != 0) nonzero += 1;
        try std.testing.expectEqual(expected, got[route * n + column]);
    };
    try std.testing.expect(nonzero > routes * n / 2);
    std.debug.print("Q8_0 routed projection: {d} outputs bit identical to the host reference ({s} experts)\n", .{ routes * n, if (banks.from_gguf) "GGUF layer 23" else "seeded" });
}

test "CUDA Q8_0 routed FFN gives each row the bits of its one-row FFN from 1 to 8 rows" {
    const build_options = @import("build_options");
    if (comptime !build_options.enable_cuda) return error.SkipZigTest;
    const allocator = std.testing.allocator;
    var ctx = Context.initDefault() catch return error.SkipZigTest;
    defer ctx.deinit();
    var module: Module = .{};
    defer module.deinit(&ctx);
    var banks = try Q8TestBanks.init(allocator);
    defer banks.deinit(allocator);
    const B = Q8TestBanks;
    const max_rows = 8;
    const topk = 8;
    var prng = std.Random.DefaultPrng.init(9);
    const input = try allocator.alloc(u16, max_rows * B.hidden);
    defer allocator.free(input);
    for (input) |*v| v.* = @truncate(@as(u32, @bitCast((prng.random().float(f32) - 0.5) * 4)) >> 16);
    var ids: [max_rows * topk]u32 = undefined;
    var weights: [max_rows * topk]f32 = undefined;
    for (&ids, &weights) |*id, *w| {
        id.* = prng.random().uintLessThan(u32, B.experts);
        w.* = prng.random().float(f32) * 0.3;
    }
    const D = DeviceBuffer;
    var values = [_]D{
        try D.allocWithPurpose(&ctx, banks.gate_up_values.len, .command_workspace),
        try D.allocWithPurpose(&ctx, banks.gate_up_scales.len, .command_workspace),
        try D.allocWithPurpose(&ctx, banks.down_values.len, .command_workspace),
        try D.allocWithPurpose(&ctx, banks.down_scales.len, .command_workspace),
    };
    defer for (&values) |*v| v.free(&ctx);
    for (&values, [_][]const u8{ banks.gate_up_values, banks.gate_up_scales, banks.down_values, banks.down_scales }) |*v, bytes| try v.copyFromHost(&ctx, bytes);
    var x = try D.allocWithPurpose(&ctx, input.len * 2, .command_workspace);
    defer x.free(&ctx);
    try x.copyFromHost(&ctx, std.mem.sliceAsBytes(input));
    var route_ids = try D.allocWithPurpose(&ctx, ids.len * 4, .command_workspace);
    defer route_ids.free(&ctx);
    var route_weights = try D.allocWithPurpose(&ctx, weights.len * 4, .command_workspace);
    defer route_weights.free(&ctx);
    try route_ids.copyFromHost(&ctx, std.mem.sliceAsBytes(&ids));
    try route_weights.copyFromHost(&ctx, std.mem.sliceAsBytes(&weights));
    var out = try D.allocWithPurpose(&ctx, max_rows * B.hidden * 2, .command_workspace);
    defer out.free(&ctx);
    var request: FfnRequest = .{
        .format = .q8_0,
        .input = x,
        .logits = .{},
        .router_bias = .{},
        .gate_up = .{ .values = values[0], .scales = values[1] },
        .down = .{ .values = values[2], .scales = values[3] },
        .output = out,
        .scratch = .{},
        .rows = max_rows,
        .hidden = B.hidden,
        .intermediate = B.intermediate,
        .experts = B.experts,
        .topk = topk,
        .route_scale = 1,
        .gate_cap = 10,
        .up_cap = 20,
        .activation_precision = .bf16,
        .selected = .{ .ids = route_ids, .weights = route_weights },
    };
    var scratch = try D.allocWithPurpose(&ctx, try ffnScratchBytes(request), .command_workspace);
    defer scratch.free(&ctx);
    request.scratch = scratch;
    const many = try allocator.alloc(u16, max_rows * B.hidden);
    defer allocator.free(many);
    const one = try allocator.alloc(u16, B.hidden);
    defer allocator.free(one);
    for (1..max_rows + 1) |rows| {
        var wide = request;
        wide.rows = @intCast(rows);
        try module.runFfn(&ctx, wide);
        try out.copyToHost(&ctx, std.mem.sliceAsBytes(many[0 .. rows * B.hidden]));
        for (0..rows) |r| {
            var single = request;
            single.rows = 1;
            single.input = try x.borrowRange(r * B.hidden * 2, B.hidden * 2);
            single.selected = .{ .ids = try route_ids.borrowRange(r * topk * 4, topk * 4), .weights = try route_weights.borrowRange(r * topk * 4, topk * 4) };
            try module.runFfn(&ctx, single);
            try out.copyToHost(&ctx, std.mem.sliceAsBytes(one));
            try std.testing.expectEqualSlices(u16, one, many[r * B.hidden ..][0..B.hidden]);
        }
    }
}
