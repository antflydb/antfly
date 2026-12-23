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

const std = @import("std");
const ops = @import("../ops.zig");
const cuda = @import("cuda_compute.zig");
const tensor_mod = @import("../../backends/tensor.zig");
const nf4 = @import("../../finetune/qlora_nf4.zig");
const platform = @import("antfly_platform");

const tile_elements: usize = 4 * 1024 * 1024;

/// The embedded NF4 converters target SM80 and use PTX ISA 9.0.
pub fn supportsDevice(info: *const @import("context.zig").DeviceInfo) bool {
    return info.compute_major >= 8 and info.driver_version >= 13000;
}

/// A stream reads BF16 before writing the packed result, so the same
/// staging tile can serve both directions without aliasing live data.
pub fn initStaging(cb: *cuda.CudaCompute) !cuda.WeightStaging {
    if (!supportsDevice(&cb.ctx.info)) return .{};
    return cuda.WeightStaging.init(cb, tile_elements * @sizeOf(u16));
}

pub fn compress(self: *cuda.CudaCompute, tensor: *const tensor_mod.Tensor, staging: *cuda.WeightStaging) !nf4.NF4Tensor {
    const n = try cuda.elementCountFromShape(tensor.shape);
    if (tensor.dtype != .bf16 or n == 0 or try std.math.mul(usize, n, 2) != tensor.data.len) return error.InvalidTensorShape;
    const codes = try self.allocator.alloc(u8, (n - 1) / 2 + 1);
    errdefer self.allocator.free(codes);
    const scales = try self.allocator.alloc(f32, (n - 1) / 64 + 1);
    errdefer self.allocator.free(scales);
    const tile_blocks: usize = @min(tile_elements / 64, scales.len);
    const tile_count: usize = @min(tile_elements, n);
    const scale_bytes = tile_blocks * @sizeOf(f32);
    const dense_bytes = tile_count * @sizeOf(u16);
    if (staging.host.len != 0 and staging.host.len < tile_elements * @sizeOf(u16)) return error.InvalidShape;
    var scratch = try cuda.allocDeviceBuffer(self, scale_bytes + dense_bytes + @min(tile_elements / 2, codes.len));
    defer cuda.releaseDeviceBuffer(self, &scratch);
    const device_scales = try scratch.borrowRange(0, scale_bytes);
    const device_input = try scratch.borrowRange(scale_bytes, dense_bytes);
    const device_codes = try scratch.borrowRange(scale_bytes + dense_bytes, scratch.len - scale_bytes - dense_bytes);
    errdefer self.ctx.synchronize() catch platform.inference_process_supervisor.restartWorker();
    var start: usize = 0;
    while (start < n) {
        const count: usize = @min(n - start, tile_elements);
        const block_scales = scales[start / 64 ..][0 .. (count - 1) / 64 + 1];
        const nibbles = codes[start / 2 ..][0 .. (count - 1) / 2 + 1];
        const input = tensor.data[start * 2 ..][0 .. count * 2];
        const output = std.mem.sliceAsBytes(block_scales);
        const pinned = staging.host.bytes();
        if (pinned.len > 0) @memcpy(pinned[0..input.len], input);
        try cuda.copyFromHostTracked(self, device_input, if (pinned.len > 0) pinned[0..input.len] else input);
        try self.block_scaled_weight_decoder.convertNf4Block64(&self.ctx, .encode_bf16, device_input, device_codes, device_scales, @intCast(count), nf4.NF4_CODE);
        if (pinned.len > 0) {
            const scale_tile = pinned[0..output.len];
            const code_tile = pinned[output.len..][0..nibbles.len];
            try cuda.copyToHostTracked(self, device_scales, scale_tile);
            try cuda.copyToHostTracked(self, device_codes, code_tile);
            try cuda.synchronizeAndDrainDeferredDeviceFrees(self);
            @memcpy(output, scale_tile);
            @memcpy(nibbles, code_tile);
        } else {
            try cuda.copyToHostTracked(self, device_scales, output);
            try cuda.copyToHostTracked(self, device_codes, nibbles);
        }
        start += count;
    }
    if (staging.host.len == 0) try cuda.synchronizeAndDrainDeferredDeviceFrees(self);
    for (scales) |scale| if (scale < 0) return error.NonFiniteWeight;
    return .{ .allocator = self.allocator, .codes = codes, .scales = scales, .quant_scales = &.{}, .quant_scale_of_scales = &.{}, .num_elements = n, .config = .{ .double_quant = false } };
}

/// Expand a host-offloaded normal-float projection in bounded, stream-ordered
/// tiles. Host staging contains the packed nibbles and block scales only.
pub fn expand(self: *cuda.CudaCompute, compressed: nf4.NF4Tensor, dims: [2]i64) !ops.CT {
    const n = compressed.num_elements;
    if (n == 0 or compressed.config.block_size != 64 or compressed.config.double_quant or
        compressed.codes.len != (n - 1) / 2 + 1 or compressed.scales.len != (n - 1) / 64 + 1 or
        n != try cuda.elementCountFromShape(&dims)) return error.InvalidTensorShape;
    const shape = try cuda.dupeShape(self.allocator, &dims);
    errdefer self.allocator.free(shape);
    var result = try cuda.allocDeviceBuffer(self, try std.math.mul(usize, n, @sizeOf(f16)));
    errdefer cuda.discardUnpublishedDeviceBuffer(self, &result);

    const tile_blocks: usize = @min(tile_elements / 64, compressed.scales.len);
    const scale_bytes = tile_blocks * @sizeOf(f32);
    var scratch = try cuda.allocDeviceBuffer(self, scale_bytes + @min(tile_elements / 2, compressed.codes.len));
    defer cuda.releaseDeviceBuffer(self, &scratch);
    const scales = try scratch.borrowRange(0, scale_bytes);
    const codes = try scratch.borrowRange(scale_bytes, scratch.len - scale_bytes);
    errdefer self.ctx.synchronize() catch platform.inference_process_supervisor.restartWorker();
    var start: usize = 0;
    while (start < n) {
        const count: usize = @min(n - start, tile_elements);
        const blocks = (count - 1) / 64 + 1;
        const pairs = (count - 1) / 2 + 1;
        try cuda.copyFromHostTracked(self, scales, std.mem.sliceAsBytes(compressed.scales[start / 64 ..][0..blocks]));
        try cuda.copyFromHostTracked(self, codes, compressed.codes[start / 2 ..][0..pairs]);
        try self.block_scaled_weight_decoder.convertNf4Block64(&self.ctx, .decode_f16, try result.borrowRange(start * 2, count * 2), codes, scales, @intCast(count), nf4.NF4_CODE);
        start += count;
    }
    // The host code and scale arrays can retire when this lookup completes.
    try cuda.synchronizeAndDrainDeferredDeviceFrees(self);
    return cuda.createTensorWithDType(self, result, shape, n, .f16);
}
