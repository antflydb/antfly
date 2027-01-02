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

//! Fixed-geometry visual backbone and 2x2 adapter of the released checkpoint.
const std = @import("std");
const checkpoint = @import("inkling2_checkpoint.zig");
const buffer = @import("../ops/cuda/buffer.zig");
const Context = @import("../ops/cuda/context.zig").CudaContext;
const Blas = @import("../ops/cuda/cublaslt.zig").CublasLt;
const Arena = @import("../ops/cuda/pinned_input_arena.zig").Arena;
const embedded = @import("../ops/cuda/embedded_module.zig");
const entries = @import("../tile/cuda_standalone.zig");
const launch_abi = @import("../ops/cuda/launch_abi.zig");
const MmapRegion = @import("../util/c_file.zig").MmapRegion;
const Program = embedded.EmbeddedModule(struct {
    pub const image = embedded.profile(entries.patch_transformer).image;
}, entries.patch_transformer_entries);
const DeviceBuffer = buffer.DeviceBuffer;

const vision_schema = @import("inkling2_vision.zig");
const width = vision_schema.width;
const inner = vision_schema.inner;
const text_width = vision_schema.text_width;
const patch_features = vision_schema.patch_features;
const layers = vision_schema.layers;
const eps = vision_schema.eps;
const Layer = vision_schema.Layer;
const Weight = vision_schema.Weight;
const threads = 128;
const Temp = vision_schema.Plane;
const WorkspaceRole = enum { planes, rgb, blas };

fn Buffers(comptime T: type) type {
    return [@typeInfo(T).@"enum".field_names.len]DeviceBuffer;
}

fn upload(ctx: *Context, source: *const checkpoint.Checkpoint, arena: *Arena, path: []const u8, shape: []const i64) !DeviceBuffer {
    const tensor = source.reader.header.tensors.get(path) orelse return error.MissingInkling2Weight;
    if (tensor.dtype != .bf16 or tensor.encoding != .dense or !std.mem.eql(i64, tensor.shape, shape)) return error.InvalidInkling2Weight;
    return arena.uploadWeight(ctx, try source.reader.rawTensorBytes(path));
}

const WorkspacePlan = struct {
    planes: vision_schema.WorkspacePlan,
    storage: buffer.WorkspaceLayout(WorkspaceRole),
    result_bytes: usize,

    fn init(geometry: vision_schema.Geometry, rgb_bytes: usize) !WorkspacePlan {
        const planes = vision_schema.WorkspacePlan.init(geometry);
        return .{
            .planes = planes,
            .storage = try .init(.init(.{ .planes = planes.bytes, .rgb = rgb_bytes, .blas = 8 * 1024 * 1024 })),
            .result_bytes = @as(usize, geometry.mergedRows()) * text_width * 2,
        };
    }
};

pub fn requestWorkspaceBytes(x: u32, y: u32) !usize {
    if (x == 0 or y == 0 or x > vision_schema.max_image_side or y > vision_schema.max_image_side)
        return error.InvalidInkling2Image;
    const plan = try WorkspacePlan.init(vision_schema.Geometry.fromDimensions(x, y), @as(usize, x) * y * 3);
    return std.math.add(usize, plan.storage.bytes, plan.result_bytes);
}

pub const Vision = struct {
    ctx: *Context,
    weights: Buffers(Weight) = @splat(.{}),
    layer_weights: [layers]Buffers(Layer) = @splat(@splat(.{})),
    program: Program = .{},

    pub fn load(ctx: *Context, source: *const checkpoint.Checkpoint) !Vision {
        var vision: Vision = .{ .ctx = ctx };
        errdefer vision.deinit();
        var arena: Arena = .{};
        defer arena.deinit(ctx);
        const mapping = if (source.reader.mmap_region) |region| region.data else null;
        var upload_read = MmapRegion.SequentialRead.begin(mapping, source.reader.file_bytes);
        defer upload_read.deinit();
        var name_buf: [128]u8 = undefined;
        inline for (std.enums.values(Weight)) |key| {
            const tensor = vision_schema.model_tensors.get(key);
            const name = try std.fmt.bufPrint(&name_buf, "model.visual.{s}", .{tensor.name});
            vision.weights[@backingInt(key)] = try upload(ctx, source, &arena, name, tensor.shape);
        }
        for (&vision.layer_weights, 0..) |*storage, i| {
            inline for (std.enums.values(Layer)) |key| {
                const tensor = vision_schema.layer_tensors.get(key);
                const name = try std.fmt.bufPrint(&name_buf, "model.visual.backbone.layers.{d}.{s}", .{ i, tensor.name });
                storage[@backingInt(key)] = try upload(ctx, source, &arena, name, tensor.shape);
            }
        }
        try ctx.synchronize();
        return vision;
    }

    pub fn deinit(self: *Vision) void {
        self.program.deinit(self.ctx);
        for (&self.layer_weights) |*layer| for (layer) |*weight| weight.free(self.ctx);
        for (&self.weights) |*weight| weight.free(self.ctx);
    }

    fn launch(self: *Vision, comptime entry: Program.Entry, x: u32, y: u32, args: anytype) !void {
        var abi = launch_abi.addresses(args);
        try self.program.launch(self.ctx, entry, x, y, threads, &abi);
    }

    fn layerNorm(self: *Vision, output: DeviceBuffer, input: DeviceBuffer, gamma: DeviceBuffer, beta: DeviceBuffer, rows: u32) !void {
        var pointers = [_]u64{ output.ptr, input.ptr, gamma.ptr, beta.ptr };
        var epsilon: f32 = eps;
        try self.launch(.norm, rows, 1, .{ &pointers[0], &pointers[1], &pointers[2], &pointers[3], &epsilon });
    }

    fn gelu(self: *Vision, storage: DeviceBuffer, values: u32) !void {
        var ptr = storage.ptr;
        var count = values;
        try self.launch(.gelu, blocks(values), 1, .{ &ptr, &count });
    }

    fn residual(self: *Vision, hidden: DeviceBuffer, update: DeviceBuffer, gamma: DeviceBuffer, values: u32) !void {
        var pointers = [_]u64{ hidden.ptr, update.ptr, gamma.ptr };
        var count = values;
        try self.launch(.residual, blocks(values), 1, .{ &pointers[0], &pointers[1], &pointers[2], &count });
    }

    pub fn encodeRgb(self: *Vision, blas: *Blas, rgb: []const u8, image_x: u32, image_y: u32) !Embeddings {
        const geometry = try vision_schema.Geometry.fromRgb(rgb, image_x, image_y);
        const ctx = self.ctx;
        var gx = geometry.grid_x;
        var gy = geometry.grid_y;
        const patch_rows = geometry.patchRows();
        var token_rows = patch_rows + 1;
        const merged_rows = geometry.mergedRows();
        const plan = try WorkspacePlan.init(geometry, rgb.len);
        var backing = try DeviceBuffer.allocWithPurpose(ctx, plan.storage.bytes, .command_workspace);
        defer backing.free(ctx);
        const storage = try plan.storage.bind(backing);
        const planes = storage[@backingInt(WorkspaceRole.planes)];
        var arena: Buffers(Temp) = undefined;
        for (plan.planes.offsets.values, plan.planes.elements.values, &arena) |offset, elements, *view|
            view.* = try planes.borrowRange(offset, elements * @sizeOf(u16));
        var pinned = try buffer.HostBuffer.alloc(ctx, rgb.len);
        defer pinned.free(ctx);
        var result: Embeddings = .{ .device = try DeviceBuffer.allocWithPurpose(ctx, plan.result_bytes, .command_workspace), .rows = merged_rows };
        errdefer result.deinit(ctx);
        errdefer ctx.synchronize() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
        const workspace = storage[@backingInt(WorkspaceRole.blas)];
        const hidden = arena[@backingInt(Temp.hidden)];
        const normed = arena[@backingInt(Temp.normalized)];
        const update = arena[@backingInt(Temp.update)];
        const wide = arena[@backingInt(Temp.wide)];
        try self.program.init(ctx);
        @memcpy(pinned.bytes(), rgb);
        try storage[@backingInt(WorkspaceRole.rgb)].copyFromHost(ctx, pinned.constBytes());
        var x = image_x;
        var y = image_y;
        var p = [_]u64{ arena[@backingInt(Temp.patches)].ptr, storage[@backingInt(WorkspaceRole.rgb)].ptr };
        try self.launch(.patches, patch_rows, 1, .{ &p[0], &p[1], &x, &y, &gx });
        const patch_embed = arena[@backingInt(Temp.embedded)];
        try blas.matmulBf16WeightBf16Out(ctx, patch_embed, arena[@backingInt(Temp.patches)], self.weights[@backingInt(Weight.patch)], workspace, patch_rows, patch_features, width);
        var positions = [_]u64{ normed.ptr, patch_embed.ptr, self.weights[@backingInt(Weight.pos)].ptr, self.weights[@backingInt(Weight.cls)].ptr, self.weights[@backingInt(Weight.cls_pos)].ptr };
        try self.launch(.positions, token_rows, 1, .{ &positions[0], &positions[1], &positions[2], &positions[3], &positions[4], &gx, &gy });
        try self.layerNorm(hidden, normed, self.weights[@backingInt(Weight.pre)], self.weights[@backingInt(Weight.pre_bias)], token_rows);
        const attention = arena[@backingInt(Temp.attention)];
        const q = arena[@backingInt(Temp.q)];
        const k = arena[@backingInt(Temp.k)];
        const v = arena[@backingInt(Temp.v)];
        for (&self.layer_weights) |*l| {
            try self.layerNorm(normed, hidden, l[@backingInt(Layer.ln1)], l[@backingInt(Layer.bias1)], token_rows);
            for ([_]DeviceBuffer{ q, k, v }, [_]Layer{ .q, .k, .v }, [_]Layer{ .q_bias, .k_bias, .v_bias }) |dst, w, bias| {
                try blas.matmulBf16WeightBiasBf16Out(ctx, dst, normed, l[@backingInt(w)], l[@backingInt(bias)], workspace, token_rows, width, width);
            }
            var qkv = [_]u64{ attention.ptr, q.ptr, k.ptr, v.ptr };
            try self.launch(.rotary, token_rows, 1, .{ &qkv[1], &qkv[2], &gx });
            try self.launch(.attention, (token_rows + 63) / 64, width / 64, .{ &qkv[0], &qkv[1], &qkv[2], &qkv[3], &token_rows });
            try blas.matmulBf16WeightBiasBf16Out(ctx, update, attention, l[@backingInt(Layer.out)], l[@backingInt(Layer.out_bias)], workspace, token_rows, width, width);
            try self.residual(hidden, update, l[@backingInt(Layer.scale1)], token_rows * width);
            try self.layerNorm(normed, hidden, l[@backingInt(Layer.ln2)], l[@backingInt(Layer.bias2)], token_rows);
            try blas.matmulBf16WeightBiasBf16Out(ctx, wide, normed, l[@backingInt(Layer.up)], l[@backingInt(Layer.up_bias)], workspace, token_rows, width, inner);
            try self.gelu(wide, token_rows * inner);
            try blas.matmulBf16WeightBiasBf16Out(ctx, update, wide, l[@backingInt(Layer.down)], l[@backingInt(Layer.down_bias)], workspace, token_rows, inner, width);
            try self.residual(hidden, update, l[@backingInt(Layer.scale2)], token_rows * width);
        }
        const merged = arena[@backingInt(Temp.merged)];
        var merge = [_]u64{ merged.ptr, hidden.ptr };
        try self.launch(.merge, merged_rows, 1, .{ &merge[0], &merge[1], &gx });
        try blas.matmulBf16WeightBf16Out(ctx, wide, merged, self.weights[@backingInt(Weight.in)], workspace, merged_rows, width * 4, inner);
        try self.gelu(wide, merged_rows * inner);
        try blas.matmulBf16WeightBf16Out(ctx, result.device, wide, self.weights[@backingInt(Weight.out)], workspace, merged_rows, inner, text_width);
        try ctx.synchronize();
        return result;
    }
};

fn blocks(values: u32) u32 {
    return (values - 1) / threads + 1;
}

pub const Embeddings = struct {
    device: DeviceBuffer,
    rows: u32,

    pub fn row(self: Embeddings, index: u32) !DeviceBuffer {
        if (index >= self.rows) return error.InvalidInkling2ImageRow;
        const bytes = text_width * 2;
        return .{ .ptr = self.device.ptr + @as(usize, index) * bytes, .len = bytes, .borrowed = true };
    }

    pub fn deinit(self: *Embeddings, ctx: *Context) void {
        self.device.free(ctx);
    }
};

test "CUDA BF16 bidirectional attention follows the F64 reference across query blocks and key tiles" {
    try built_architectures.skipUnless(.inkling2);
    var ctx = Context.initDefault() catch |err| return @import("../ops/cuda/testing/device.zig").unavailable(err);
    defer ctx.deinit();
    const a = std.testing.allocator;
    var vision: Vision = .{ .ctx = &ctx };
    defer vision.deinit();
    try vision.program.init(&ctx);
    for (vision_schema.AttentionFixture.row_counts, 0..) |rows, seed| {
        const fixture = try vision_schema.AttentionFixture.init(a, rows, seed);
        defer fixture.deinit(a);
        const bytes = @as(usize, rows) * width * 2;
        var host = try buffer.HostBuffer.alloc(&ctx, 4 * bytes);
        defer host.free(&ctx);
        var backing = try DeviceBuffer.alloc(&ctx, host.len);
        defer backing.free(&ctx);
        var planes: [4]DeviceBuffer = undefined;
        for (&planes, 0..) |*view, index| view.* = .{ .ptr = backing.ptr + index * bytes, .len = bytes, .borrowed = true };
        for ([_][]const u16{ fixture.q, fixture.k, fixture.v }, 1..) |values, index| @memcpy(host.bytes()[index * bytes ..][0..bytes], std.mem.sliceAsBytes(values));
        try backing.copyFromHost(&ctx, host.constBytes());
        var token_rows = rows;
        var p = [_]u64{ planes[0].ptr, planes[1].ptr, planes[2].ptr, planes[3].ptr };
        try vision.launch(.attention, (rows + 63) / 64, width / 64, .{ &p[0], &p[1], &p[2], &p[3], &token_rows });
        try planes[0].copyToHost(&ctx, host.bytes()[0..bytes]);
        try ctx.synchronize();
        const actual = try a.alloc(u16, @as(usize, rows) * width);
        defer a.free(actual);
        @memcpy(std.mem.sliceAsBytes(actual), host.constBytes()[0..bytes]);
        const worst = fixture.maxError(actual);
        std.debug.print("Inkling CUDA attention rows={d}: max error {d:.3} BF16 steps\n", .{ rows, worst });
        try std.testing.expect(worst <= 1.0);
    }
}

test "CUDA BF16 patch norm reads BF16 inputs, scales and biases" {
    try built_architectures.skipUnless(.inkling2);
    var ctx = Context.initDefault() catch |err| return @import("../ops/cuda/testing/device.zig").unavailable(err);
    defer ctx.deinit();
    var vision: Vision = .{ .ctx = &ctx };
    defer vision.deinit();
    try vision.program.init(&ctx);
    const row_bytes = width * 2;
    var host = try buffer.HostBuffer.alloc(&ctx, 4 * row_bytes);
    defer host.free(&ctx);
    var backing = try DeviceBuffer.alloc(&ctx, host.len);
    defer backing.free(&ctx);
    var device: [4]DeviceBuffer = undefined;
    for (&device, 0..) |*view, index| view.* = .{ .ptr = backing.ptr + index * row_bytes, .len = row_bytes, .borrowed = true };
    const signal = [_]u16{ 0xbf80, 0x3f80 };
    const gamma = [_]u16{ 0x3f80, 0x4000 };
    for (0..width) |i| {
        std.mem.writeInt(u16, host.bytes()[2 * i ..][0..2], signal[i % 2], .little);
        std.mem.writeInt(u16, host.bytes()[row_bytes + 2 * i ..][0..2], gamma[i % 2], .little);
        std.mem.writeInt(u16, host.bytes()[2 * row_bytes + 2 * i ..][0..2], 0x3f00, .little);
    }
    try backing.copyFromHost(&ctx, host.constBytes()[0 .. 3 * row_bytes]);
    try vision.layerNorm(device[3], device[0], device[1], device[2], 1);
    try device[3].copyToHost(&ctx, host.bytes()[3 * row_bytes ..]);
    try ctx.synchronize();
    const expected = [_]u16{ 0xbf00, 0x4020 };
    for (0..width) |i| {
        try std.testing.expectEqual(expected[i % 2], std.mem.readInt(u16, host.constBytes()[3 * row_bytes + 2 * i ..][0..2], .little));
    }
}

const built_architectures = @import("built.zig");
