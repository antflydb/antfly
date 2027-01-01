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

//! Resident CUDA activation tape for two-layer EG2 recomputation segments.

const std = @import("std");
const cuda_compute = @import("../ops/cuda/cuda_compute.zig");
const buffer_mod = @import("../ops/cuda/buffer.zig");
const training = @import("embedding_gemma2_training.zig");

const CudaCompute = cuda_compute.CudaCompute;
const DeviceBuffer = buffer_mod.DeviceBuffer;

pub const segment_layers: u32 = 2;
const checkpoint = @import("ml").graph.checkpoint;
pub const schedule = checkpoint.Segments.init(24, .{ .layer_interval = segment_layers }) catch unreachable;
pub const checkpoint_count = schedule.count + 1;
pub const alignment: usize = 256;

pub const DType = enum {
    bf16,
    f32,

    pub fn bytes(self: DType) usize {
        return switch (self) {
            .bf16 => @sizeOf(u16),
            .f32 => @sizeOf(f32),
        };
    }
};

const Layout = checkpoint.Tape(schedule, alignment, training.layer_tape_order, DType);
const Geometry = struct {
    batch: u32,
    sequence: u32,
    pub fn layer(self: Geometry, id: u32) !Layer {
        return .{ .shape = self, .geometry = try training.officialLayerGeometry(id) };
    }
};
const Layer = struct {
    shape: Geometry,
    geometry: training.LayerGeometry,
    pub fn describe(self: Layer, slot: training.TapeSlot) !Layout.Value {
        // The pre-cast softmax probabilities seed the F32 backward pass.
        return .{ .dtype = if (slot == .attention_probabilities) .f32 else .bf16, .elements = try slotElements(slot, self.shape.batch, self.shape.sequence, self.geometry) };
    }
};

fn tapeGeometry(batch: u32, sequence: u32) !Geometry {
    if (batch == 0 or batch > 2 or sequence == 0 or sequence > training.training_sequence_cap) return error.InvalidEmbeddingGemma2TapeShape;
    return .{ .batch = batch, .sequence = sequence };
}

pub const TypedView = struct {
    buffer: DeviceBuffer,
    dtype: DType,
    elements: usize,
};

pub const SegmentView = struct {
    layout: Layout.Segment,
    arena: DeviceBuffer,
    checkpoint: DeviceBuffer,

    pub fn slot(self: *const SegmentView, relative_layer: u32, tape_slot: training.TapeSlot) !TypedView {
        const planned = try self.layout.slot(relative_layer, tape_slot);
        const storage = switch (planned.storage) {
            .arena => self.arena,
            .checkpoint => self.checkpoint,
        };
        if (planned.byte_offset > storage.len or planned.byte_len > storage.len - planned.byte_offset)
            return error.InvalidEmbeddingGemma2TapeView;
        return .{
            .buffer = try storage.borrowRange(planned.byte_offset, planned.byte_len),
            .dtype = planned.dtype,
            .elements = planned.elements,
        };
    }
};

pub const ResidentTape = struct {
    shape: Geometry,
    plan: Layout,
    segment_buffer: DeviceBuffer,
    checkpoint_buffer: DeviceBuffer,

    pub fn bind(compute: *CudaCompute, workspace: *buffer_mod.ResidentWorkspace(cuda_compute), batch: u32, sequence: u32) !ResidentTape {
        const shape = try tapeGeometry(batch, sequence);
        const plan = try Layout.init(shape);
        const layout = try buffer_mod.WorkspaceLayout(2).init(.{ plan.max_segment_bytes, plan.checkpoint_bytes });
        const storage = try workspace.acquire(compute, layout.bytes);
        const views = try layout.bind(storage);
        return .{ .shape = shape, .plan = plan, .segment_buffer = views[0], .checkpoint_buffer = views[1] };
    }

    /// Reuse the consolidated segment arena for the requested two-layer pair.
    /// Callers must preserve stream order; no host synchronization is inserted.
    pub fn rewind(self: *ResidentTape, start_layer: u32) !SegmentView {
        const layout = try Layout.segment(self.shape, start_layer);
        if (layout.total_bytes > self.segment_buffer.len) return error.InvalidEmbeddingGemma2TapeView;
        return .{
            .layout = layout,
            .checkpoint = (try self.layerCheckpoint(start_layer / segment_layers)).buffer,
            .arena = try self.segment_buffer.borrowRange(0, layout.total_bytes),
        };
    }

    /// Boundary is 0 for encoder input, then 1 after layer 1, ... 12 after
    /// layer 23. Every view is a BF16 [B,S,512] tensor.
    pub fn layerCheckpoint(self: *const ResidentTape, boundary: u32) !TypedView {
        const view = self.plan.checkpoint(boundary) catch return error.InvalidEmbeddingGemma2CheckpointBoundary;
        return .{ .buffer = try self.checkpoint_buffer.borrowRange(view.byte_offset, view.byte_len), .dtype = view.dtype, .elements = view.elements };
    }
};

fn slotElements(slot: training.TapeSlot, batch: u32, sequence: u32, geometry: training.LayerGeometry) !usize {
    const rows = std.math.mul(usize, batch, sequence) catch return error.EmbeddingGemma2TapeOverflow;
    const width: usize = switch (slot) {
        .layer_input,
        .attention_norm_input,
        .attention_residual,
        .ffn_norm_input,
        .ffn_residual,
        .ple_gate_post_activation,
        .layer_output_after_scalar,
        => 512,
        .q_pre_norm, .q_post_rope, .attention_context => geometry.queryWidth(),
        .k_pre_norm, .k_post_rope, .v_post_norm => geometry.kvWidth(),
        .gate_pre_activation, .gate_post_activation, .up_projection => 2048,
        .attention_probabilities => return std.math.mul(usize, try std.math.mul(usize, rows, geometry.query_heads), sequence) catch error.EmbeddingGemma2TapeOverflow,
    };
    return std.math.mul(usize, rows, width) catch error.EmbeddingGemma2TapeOverflow;
}

test "EmbeddingGemma2 CUDA tape uses exact local and global geometry" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const local = try Layout.segment(try tapeGeometry(2, 512), 0);
    const global_pair = try Layout.segment(try tapeGeometry(2, 512), 4);
    const local_q = try local.slot(0, .q_post_rope);
    const global_q = try global_pair.slot(1, .q_post_rope);
    try std.testing.expectEqual(@as(usize, 2 * 512 * 1024), local_q.elements);
    try std.testing.expectEqual(@as(usize, 2 * 512 * 2048), global_q.elements);
    try std.testing.expectEqual(DType.f32, (try local.slot(0, .attention_probabilities)).dtype);
    try std.testing.expectEqual(DType.bf16, global_q.dtype);
    for (local.layers[0]) |slot| try std.testing.expectEqual(@as(usize, 0), slot.byte_offset % alignment);
}

test "EmbeddingGemma2 CUDA tape admission covers all checkpoint boundaries" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const plan = try Layout.init(try tapeGeometry(2, 512));
    try std.testing.expectEqual(@as(u32, 13), checkpoint_count);
    // The largest segment contains one local and one global layer. Softmax's
    // pre-cast F32 probabilities add 4 MiB per layer at B2/S512.
    try std.testing.expectEqual(@as(usize, 76 * 1024 * 1024), plan.max_segment_bytes);
    try std.testing.expectEqual(@as(usize, 2 * 512 * 512 * 2), plan.checkpoint_stride_bytes);
    try std.testing.expectEqual(plan.checkpoint_stride_bytes * 13, plan.checkpoint_bytes);
    try std.testing.expectEqual(@as(usize, 89 * 1024 * 1024), try plan.totalBytes());
}

test "EmbeddingGemma2 CUDA tape rejects invalid shapes and offsets" {
    try built_architectures.skipUnless(.embedding_gemma2);
    try std.testing.expectError(error.InvalidEmbeddingGemma2TapeShape, tapeGeometry(3, 512));
    try std.testing.expectError(error.InvalidEmbeddingGemma2TapeShape, tapeGeometry(1, 513));
    try std.testing.expectError(error.InvalidActivationLayer, Layout.segment(try tapeGeometry(1, 8), 1));
    try std.testing.expectError(error.InvalidActivationLayer, (try Layout.segment(try tapeGeometry(1, 8), 22)).slot(2, .layer_input));
}

test "EmbeddingGemma2 CUDA tape borrows the correct immutable inputs across segment rewinds" {
    try built_architectures.skipUnless(.embedding_gemma2);
    for ([_]u32{ 1, 2 }) |batch| for ([_]u32{ 1, 7, 32, 512 }) |sequence| {
        const shape = try tapeGeometry(batch, sequence);
        const plan = try Layout.init(shape);
        var tape = ResidentTape{
            .shape = shape,
            .plan = plan,
            .segment_buffer = .{ .ptr = 0x10000000, .len = plan.max_segment_bytes },
            .checkpoint_buffer = .{ .ptr = 0x20000000, .len = plan.checkpoint_bytes },
        };
        for (0..checkpoint_count - 1) |index| {
            const view = try tape.rewind(@intCast(index * segment_layers));
            const first = try view.slot(0, .layer_input);
            const second = try view.slot(1, .layer_input);
            try std.testing.expectEqualDeep(try tape.layerCheckpoint(@intCast(index)), first);
            try std.testing.expectEqualDeep(try view.slot(0, .layer_output_after_scalar), second);
            try std.testing.expect(second.buffer.ptr != (try view.slot(1, .layer_output_after_scalar)).buffer.ptr);
            var invalid = view;
            invalid.checkpoint.len -= 1;
            try std.testing.expectError(error.InvalidEmbeddingGemma2TapeView, invalid.slot(0, .layer_input));
        }
    };
}

const built_architectures = @import("../architectures/built.zig");
