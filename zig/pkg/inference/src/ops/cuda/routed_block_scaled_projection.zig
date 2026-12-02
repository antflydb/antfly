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

pub const Request = struct {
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

pub const FfnRequest = struct {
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
        var cursor: usize = 0;
        var result: FfnLayout = .{
            .routed_rows = routed_rows,
            .ids = try Span.append(&cursor, @as(usize, routed_rows) * 4, 16),
            .route_weights = try Span.append(&cursor, @as(usize, routed_rows) * 4, 16),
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
        try std.testing.expectEqual(14_172_160, bf16.bytes);
        try std.testing.expectEqual(0, bf16.encoded.bytes + bf16.block_scale.bytes + bf16.outer_scale.bytes);
        try std.testing.expectEqual(quantized.bytes, bf16.bytes + quantized.encoded.bytes + quantized.block_scale.bytes + quantized.outer_scale.bytes);
    }
}

pub fn ffnScratchBytes(r: FfnRequest) !usize {
    return (try FfnLayout.plan(r)).bytes;
}

pub const Module = struct {
    program: Program = .{},
    matvec: Matvec = .{},

    pub fn deinit(self: *Module, ctx: *Context) void {
        self.matvec.deinit(ctx);
        self.program.deinit(ctx);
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
        if (ctx.info.compute_major < 8) return error.UnsupportedCudaDevice;
        var addresses = [7]u64{
            r.activation.ptr,         r.activation_block_scale.ptr, r.row_outer_scale.ptr,
            r.input.ptr,              r.expert_ids.ptr,             r.weight_amax.ptr,
            r.weight_denominator.ptr,
        };
        var width = r.width;
        var repeat = r.repeat;
        var experts = r.expert_count;
        var args = [_]?*anyopaque{ &addresses[0], &addresses[1], &addresses[2], &addresses[3], &addresses[4], &addresses[5], &addresses[6], &width, &repeat, &experts };
        if (fp4 and sm120(ctx)) {
            try self.matvec.init(ctx);
            try self.matvec.launch(ctx, .quantize_nvfp4, output_rows, 1, 256, &args);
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
        if (r.format == .q8_0) return error.UnsupportedWeightFormat;
        try validate(r);
        if (ctx.info.compute_major < 8) return error.UnsupportedCudaDevice;
        var addresses = [7]u64{
            r.output.ptr,             r.activation.ptr, r.activation_block_scale.ptr, r.weight.ptr,
            r.weight_block_scale.ptr, r.expert_ids.ptr, r.row_outer_scale.ptr,
        };
        var k = r.in_dim;
        var n = r.out_dim;
        var experts = r.expert_count;
        var args = [_]?*anyopaque{ &addresses[0], &addresses[1], &addresses[2], &addresses[3], &addresses[4], &addresses[5], &addresses[6], &k, &n, &experts };
        if (r.interleaved) {
            if (!supportsMatvec(ctx, r)) return error.InvalidShape;
            try self.matvec.init(ctx);
            try self.matvec.launch(ctx, if (r.format == .nvfp4) .nvfp4 else .mxfp8, r.out_dim / 16, r.rows, threads, &args);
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
        const lengths = [7]usize{
            try std.math.mul(usize, input_elements, 2),
            try std.math.mul(usize, weight_rows, if (fp4) r.in_dim / 2 else r.in_dim),
            try std.math.mul(usize, weight_rows, r.in_dim / scale_group),
            @as(usize, rows) * 4,
            if (fp4) try std.math.mul(usize, r.expert_count, 4) else 0,
            if (fp4) 4 else 0,
            try std.math.mul(usize, output_elements, 2),
        };
        try buffer.validateRegions(7, .{ r.input, r.weights.values, r.weights.scales, r.expert_ids, r.weights.amax, r.weights.denominator, r.output }, lengths, .{ 4, 16, 1, 4, 4, 4, 2 }, 6);
        if (fp4 and r.weights.scales.ptr % 4 != 0) return error.InvalidShape;
        try self.matvec.init(ctx);
        var ptrs = [_]u64{ r.output.ptr, r.input.ptr, r.weights.values.ptr, r.weights.scales.ptr, r.expert_ids.ptr, r.weights.amax.ptr, r.weights.denominator.ptr };
        var k = r.in_dim;
        var n = r.out_dim;
        var experts = r.expert_count;
        var repeat = r.repeat;
        var args = [_]?*anyopaque{ &ptrs[0], &ptrs[1], &ptrs[2], &ptrs[3], &ptrs[4], &ptrs[5], &ptrs[6], &k, &n, &experts, &repeat };
        try self.matvec.launch(ctx, if (fp4) .nvfp4_bf16 else .mxfp8_bf16, r.out_dim / 16, rows, threads, &args);
    }

    fn projectFfn(self: *Module, ctx: *Context, precision: ActivationPrecision, projection: Request, input: QuantizeRequest, weights: PackedWeights) !void {
        if (precision == .bf16) {
            try self.runBf16(ctx, .{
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
            });
        } else {
            try self.quantize(ctx, input);
            try self.run(ctx, projection);
        }
    }

    /// Routed FFN for checkpoint-native packed weights. Router
    /// logits are supplied in F32 by the caller's BF16 projection.
    pub fn runFfn(self: *Module, ctx: *Context, r: FfnRequest) !void {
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
        try buffer.validateRegions(13, .{
            r.input,       r.logits,      r.router_bias, r.gate_up.values,   r.gate_up.scales, r.gate_up.amax, r.gate_up.denominator,
            r.down.values, r.down.scales, r.down.amax,   r.down.denominator, r.output,         r.scratch,
        }, .{
            row_bytes,                         @as(usize, r.rows) * r.experts * 4, @as(usize, r.experts) * 4,
            if (fp4) columns else 2 * columns, 2 * columns / scale_group,          amax_bytes,
            denominator_bytes,                 if (fp4) columns / 2 else columns,  columns / scale_group,
            amax_bytes,                        denominator_bytes,                  row_bytes,
            layout.bytes,
        }, .{ 2, 4, 4, 1, 1, 4, 4, 1, 1, 4, 4, 2, 16 }, 11);
        if (ctx.info.compute_major < 8) return error.UnsupportedCudaDevice;
        try self.program.init(ctx);

        const ids = try layout.ids.view(r.scratch);
        const route_weights = try layout.route_weights.view(r.scratch);
        const encoded = try layout.encoded.view(r.scratch);
        const block_scale = try layout.block_scale.view(r.scratch);
        const outer_scale = try layout.outer_scale.view(r.scratch);
        const projected = try layout.projected.view(r.scratch);
        const activated = try layout.activated.view(r.scratch);
        var route_ptrs = [4]u64{ ids.ptr, route_weights.ptr, r.logits.ptr, r.router_bias.ptr };
        var experts = r.experts;
        var topk = r.topk;
        var route_scale = r.route_scale;
        var args = [_]?*anyopaque{ &route_ptrs[0], &route_ptrs[1], &route_ptrs[2], &route_ptrs[3], &experts, &topk, &route_scale };
        const route_threads: u32 = if (r.experts == 128 and ctx.info.compute_major == 12 and ctx.info.compute_minor <= 1) 32 else 256;
        try self.program.launch(ctx, .route, r.rows, 1, route_threads, &args);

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
            .format = r.format,
            .activation = encoded,
            .activation_block_scale = block_scale,
            .weight = r.gate_up.values,
            .interleaved = r.gate_up.interleaved,
            .weight_block_scale = r.gate_up.scales,
            .expert_ids = ids,
            .row_outer_scale = outer_scale,
            .output = projected,
            .rows = layout.routed_rows,
            .in_dim = r.hidden,
            .out_dim = r.intermediate * 2,
            .expert_count = r.experts,
        };
        try self.projectFfn(ctx, r.activation_precision, projection, quantize_request, r.gate_up);
        var activation_ptrs = [3]u64{ activated.ptr, projected.ptr, route_weights.ptr };
        var intermediate = r.intermediate;
        var routed_rows = layout.routed_rows;
        var gate_cap = r.gate_cap;
        var up_cap = r.up_cap;
        var activation_args = [_]?*anyopaque{ &activation_ptrs[0], &activation_ptrs[1], &activation_ptrs[2], &intermediate, &routed_rows, &gate_cap, &up_cap };
        try self.program.launch(ctx, .activate, (r.intermediate - 1) / threads + 1, layout.routed_rows, threads, &activation_args);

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
        try self.projectFfn(ctx, r.activation_precision, projection, quantize_request, r.down);
        var output = r.output.ptr;
        var routed_output = projected.ptr;
        var hidden = r.hidden;
        var rows = r.rows;
        var combine_args = [_]?*anyopaque{ &output, &routed_output, &hidden, &rows, &topk };
        try self.program.launch(ctx, .combine, (r.hidden - 1) / threads + 1, r.rows, threads, &combine_args);
    }
};
