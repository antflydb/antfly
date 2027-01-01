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

//! Device-resident token embeddings and output projection for Inkling.
const std = @import("std");
const checkpoint = @import("inkling2_checkpoint.zig");
const metal = @import("../backends/metal_runtime.zig");
const tensors = @import("../backends/metal_tensor.zig");
const Tensor = tensors.MetalTensor;

const layout = @import("inkling2_attention_weights.zig");
const QuantizedHead = struct { payloads: [5][]const u8 };

pub const Endpoints = struct {
    weights: [5]Tensor,
    adapter_numerics: bool = false,
    /// Serving's one-row and matrix projection schedules for the vocabulary head.
    prefer_matrix: bool = false,
    adapter: ?@import("inkling2_adapter_metal.zig").Factors = null,
    width: u32,
    vocab: u32,
    epsilon: f32,
    softcap: f32,

    /// `q8_head` stores the vocabulary projection as GGUF Q8_0 blocks
    /// (`layout.quantizeQ8Blocks`), its only resident copy, and takes the
    /// GGUF load's Q8 head program.
    pub fn load(a: std.mem.Allocator, runtime: *metal.RawMetalDecodeRuntime, source: *const checkpoint.Checkpoint, q8_head: bool) !Endpoints {
        const text = source.config.value.text_config;
        if (q8_head) {
            const payloads = [5][]const u8{
                try source.reader.rawTensorBytes("model.llm.embed.weight"),
                try source.reader.rawTensorBytes("model.llm.embed_norm.weight"),
                try source.reader.rawTensorBytes("model.llm.attn_res.output_query"),
                try source.reader.rawTensorBytes("model.llm.norm.weight"),
                try source.reader.rawTensorBytes("model.llm.unembed.weight"),
            };
            return loadFrom(a, runtime, text.hidden_size, text.unpadded_vocab_size, text.rms_norm_eps, text.final_logit_softcapping, QuantizedHead{ .payloads = payloads });
        }
        return fromBytes(a, runtime, text.hidden_size, text.unpadded_vocab_size, text.rms_norm_eps, text.final_logit_softcapping, .{
            try source.reader.rawTensorBytes("model.llm.embed.weight"),
            try source.reader.rawTensorBytes("model.llm.embed_norm.weight"),
            try source.reader.rawTensorBytes("model.llm.attn_res.output_query"),
            try source.reader.rawTensorBytes("model.llm.norm.weight"),
            try source.reader.rawTensorBytes("model.llm.unembed.weight"),
        });
    }

    pub fn fromBytes(a: std.mem.Allocator, runtime: *metal.RawMetalDecodeRuntime, width: u32, vocab: u32, epsilon: f32, softcap: f32, payloads: [5][]const u8) !Endpoints {
        if (width == 0 or vocab == 0) return error.InvalidShape;
        return loadFrom(a, runtime, width, vocab, epsilon, softcap, payloads);
    }

    pub fn loadGguf(a: std.mem.Allocator, runtime: *metal.RawMetalDecodeRuntime, source: *const @import("inkling2_gguf.zig").Model) !Endpoints {
        const text = source.text;
        return loadFrom(a, runtime, text.hidden_size, text.unpadded_vocab_size, text.rms_norm_eps, text.final_logit_softcapping, source);
    }

    fn loadFrom(a: std.mem.Allocator, runtime: *metal.RawMetalDecodeRuntime, width: u32, vocab: u32, epsilon: f32, softcap: f32, source: anytype) !Endpoints {
        var scratch = std.heap.ArenaAllocator.init(a);
        defer scratch.deinit();
        const matrix = try std.math.mul(usize, width, vocab);
        const elements = [5]usize{ matrix, width, width, width, matrix };
        const dtypes: [5]tensors.DType = .{ .i16, .i16, .f32, .i16, .i16 };
        var result: Endpoints = .{ .weights = undefined, .width = width, .vocab = vocab, .epsilon = epsilon, .softcap = softcap };
        var count: usize = 0;
        errdefer for (result.weights[0..count]) |*weight| weight.deinit();
        for (&result.weights, dtypes, elements, 0..) |*weight, dtype, len, index| {
            if (@TypeOf(source) == QuantizedHead and index == 4) {
                const bf16 = source.payloads[4];
                if (bf16.len < len * 2) return error.InvalidShape;
                const blocks = try scratch.allocator().alloc(u8, len / layout.q8_block_values * layout.q8_block_bytes);
                try layout.quantizeQ8Blocks(bf16[0 .. len * 2], blocks);
                weight.* = try Tensor.deviceAllocateTyped(a, runtime, .u8, .shared, &.{std.math.cast(i32, blocks.len) orelse return error.InvalidShape});
                count += 1;
                try weight.uploadBytes(try @import("inkling2_gguf.zig").interleaveQ8Blocks(scratch.allocator(), blocks, width));
                _ = scratch.reset(.free_all);
                continue;
            }
            if (@TypeOf(source) != [5][]const u8 and @TypeOf(source) != QuantizedHead and (index == 0 or index == 4)) {
                const view = try source.endpointView(index);
                if (view.conversion == .q8_to_bf16) {
                    const byte_count = len / 32 * 34;
                    weight.* = try Tensor.deviceAllocateTyped(a, runtime, .u8, .shared, &.{std.math.cast(i32, byte_count) orelse return error.InvalidShape});
                    count += 1;
                    const bytes = if (index == 4) try view.metalProjection(scratch.allocator(), width) else view.raw;
                    try weight.uploadBytes(bytes[0..byte_count]);
                    _ = scratch.reset(.free_all);
                    continue;
                }
            }
            const bytes = if (@TypeOf(source) == [5][]const u8) source[index] else if (@TypeOf(source) == QuantizedHead) source.payloads[index] else try source.endpoint(scratch.allocator(), index);
            const extent = std.math.cast(i32, len) orelse return error.InvalidShape;
            const size = try std.math.mul(usize, len, dtype.byteSize());
            if (bytes.len < size) return error.InvalidShape;
            weight.* = try Tensor.deviceAllocateTyped(a, runtime, dtype, .shared, &.{extent});
            count += 1;
            try weight.uploadBytes(bytes[0..size]);
            _ = scratch.reset(.free_all);
        }
        return result;
    }

    pub fn deinit(self: *Endpoints) void {
        if (self.adapter) |*f| f.deinit();
        for (&self.weights) |*weight| weight.deinit();
    }

    pub fn embed(self: *const Endpoints, runtime: *metal.RawMetalDecodeRuntime, token: u32, output: *Tensor) !void {
        if (token >= self.vocab) return error.InvalidInkling2Token;
        if (self.weights[0].dtype == .u8)
            return metal.indexedRowRmsBf16(runtime, &.{@intCast(token)}, self.vocab, self.width, self.epsilon, &self.weights[0], &self.weights[1], output, self.adapter_numerics);
        const bytes = @as(usize, self.width) * 2;
        var source = try self.weights[0].retainedView(@as(usize, token) * bytes, bytes, &.{@intCast(self.width)});
        defer source.deinit();
        try metal.rowRmsBf16(runtime, 1, self.width, self.epsilon, &source, &self.weights[1], output, self.adapter_numerics);
    }

    pub fn embedRows(self: *const Endpoints, runtime: *metal.RawMetalDecodeRuntime, ids: []const i32, output: *Tensor) !void {
        for (ids) |id| {
            if (id < 0 or @as(u32, @intCast(id)) >= self.vocab) return error.InvalidInkling2Token;
        }
        if (ids.len == 1) return self.embed(runtime, @intCast(ids[0]), output);
        try metal.indexedRowRmsBf16(runtime, ids, self.vocab, self.width, self.epsilon, &self.weights[0], &self.weights[1], output, self.adapter_numerics);
    }

    pub fn features(self: *const Endpoints, runtime: *metal.RawMetalDecodeRuntime, rows: u32, blocks: ?*const Tensor, last: *const Tensor, sources: u32, block_stride_rows: u32, block_indices: u32, normalized: *Tensor) !void {
        const mix: metal.ResidualMixBf16 = .{
            .ordered_reductions = self.adapter_numerics,
            .rows = rows,
            .width = self.width,
            .sources = sources,
            .block_stride_rows = block_stride_rows,
            .block_indices = block_indices,
            .epsilon = self.epsilon,
            .norm_epsilon = self.epsilon,
        };
        try mix.encode(runtime, .{ .blocks = blocks, .last = last, .query = &self.weights[2], .gamma = &self.weights[3] }, normalized);
    }

    pub fn logits(self: *const Endpoints, runtime: *metal.RawMetalDecodeRuntime, blocks: ?*const Tensor, last: *const Tensor, sources: u32, block_stride_rows: u32, block_indices: u32, normalized: *Tensor, output: *Tensor, scratch: ?*const Tensor) !void {
        if (output.dtype != .f32) return error.UnsupportedTensorType;
        try self.features(runtime, 1, blocks, last, sources, block_stride_rows, block_indices, normalized);
        if (self.adapter) |*f| return f.apply(runtime, normalized, &self.weights[4], output, 1, 1, self.softcap, scratch);
        const head: metal.DenseBf16Projection = .{
            .rows = 1,
            .input_width = self.width,
            .output_width = self.vocab,
            .softcap = self.softcap,
            .prefer_matrix = self.prefer_matrix,
            .interleaved_q8_0 = self.weights[4].dtype == .u8 and self.width % 128 == 0,
        };
        try head.encode(runtime, normalized, &self.weights[4], output);
    }
};

test "Inkling Metal decoder endpoints embed and project vocabulary logits in one frame" {
    try built_architectures.skipUnless(.inkling2);
    if (!@import("build_options").enable_metal or !metal.metalDeviceAvailable()) return error.SkipZigTest;
    const a = std.testing.allocator;
    var provider = try @import("../backends/metal_native_provider.zig").MetalNativeProvider.create();
    defer provider.deinitOwned();
    const runtime = provider.raw_decode_runtime orelse return error.SkipZigTest;
    const embeddings: [6]u16 = .{ 0xbf80, 0xbf80, 0x4000, 0x4000, 0, 0 };
    const norm: [2]u16 = @splat(0x3f80);
    const query: [2]f32 = @splat(0);
    const head: [6]u16 = .{ 0x3f80, 0, 0xbf80, 0, 0x4100, 0x4100 };
    var endpoints = try Endpoints.fromBytes(a, runtime, 2, 2, 0.000001, 1, .{
        std.mem.asBytes(&embeddings), std.mem.asBytes(&norm),
        std.mem.asBytes(&query),      std.mem.asBytes(&norm),
        std.mem.asBytes(&head),
    });
    defer endpoints.deinit();
    var embedded = try Tensor.deviceAllocateTyped(a, runtime, .i16, .private, &.{2});
    defer embedded.deinit();
    var batch = try Tensor.deviceAllocateTyped(a, runtime, .i16, .private, &.{6});
    defer batch.deinit();
    var normalized = try Tensor.deviceAllocateTyped(a, runtime, .i16, .private, &.{2});
    defer normalized.deinit();
    var logits = try Tensor.deviceAllocateTyped(a, runtime, .f32, .shared, &.{2});
    defer logits.deinit();

    try metal.beginFrame(runtime);
    errdefer metal.cancelFrame(runtime) catch {};
    try std.testing.expectError(error.InvalidInkling2Token, endpoints.embed(runtime, 2, &embedded));
    try std.testing.expectError(error.InvalidInkling2Token, endpoints.embedRows(runtime, &.{ 1, -1 }, &batch));
    try endpoints.embedRows(runtime, &.{ 1, 0, 1 }, &batch);
    try endpoints.embed(runtime, 1, &embedded);
    try endpoints.logits(runtime, null, &embedded, 1, 1, 0x76543210, &normalized, &logits, null);
    try metal.submitFrame(runtime);
    try metal.waitFrame(runtime);

    var bits: [2]u16 = undefined;
    try embedded.downloadBytesInto(std.mem.asBytes(&bits));
    try std.testing.expectEqual(norm, bits);
    var grouped: [6]u16 = undefined;
    try batch.downloadBytesInto(std.mem.asBytes(&grouped));
    try std.testing.expectEqual([_]u16{ 0x3f80, 0x3f80, 0xbf80, 0xbf80, 0x3f80, 0x3f80 }, grouped);
    var scores: [2]f32 = undefined;
    try logits.downloadF32Into(&scores);
    try std.testing.expectApproxEqAbs(@as(f32, 0.76159416), scores[0], 0.00001);
    try std.testing.expectApproxEqAbs(@as(f32, -0.76159416), scores[1], 0.00001);
}

const built_architectures = @import("built.zig");
