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

//! Model-specific projection and normalization arithmetic for the native backends.
const ops = @import("../ops/ops.zig");
const CT = ops.CT;
const mps = @import("diffusion_gemma_mps_reference.zig");

pub fn cudaEnabled() bool {
    return @import("build_options").enable_cuda and @import("antfly_platform").env.getenvBool("ANTFLY_DIFFUSIONGEMMA_CUDA_REFERENCE");
}

pub fn cacheCudaLinearWorkspace() bool {
    return @import("antfly_platform").env.getenvBool("ANTFLY_DIFFUSIONGEMMA_CUDA_CACHE_LINEAR_WORKSPACE");
}

pub fn cudaActive(cb: *const ops.ComputeBackend) bool {
    return cb.kind() == .cuda and cudaEnabled();
}

/// Exact compact attention and eight-rank reduction were qualified on SM121.
pub fn qualifiedGroupedSource(cb: *const ops.ComputeBackend) bool {
    if (comptime !@import("build_options").enable_cuda) return false;
    if (!cudaActive(cb)) return false;
    const device: *const @import("../ops/cuda/cuda_compute.zig").CudaCompute = @ptrCast(@alignCast(cb.ptr));
    return device.ctx.info.compute_major == 12 and device.ctx.info.compute_minor == 1;
}

/// Both providers round operands to BF16 and widen an already rounded BF16 result.
pub fn linearUsesBf16(cb: *const ops.ComputeBackend) bool {
    return cudaActive(cb) or (cb.kind() == .metal and mps.active());
}

pub fn linear(cb: *const ops.ComputeBackend, input: CT, weight: CT, rows: usize, width: usize, columns: usize) !CT {
    if (!cudaActive(cb)) return mps.linear(cb, input, weight, rows, width, columns);
    return (try cb.tryBf16SourceOperation(&.{ .linear = .{
        .input = input,
        .cache_workspace = cacheCudaLinearWorkspace(),
        .weight = weight,
        .rows = rows,
        .width = width,
        .columns = columns,
    } })) orelse error.SourceArithmeticUnavailable;
}

pub fn linearPair(cb: *const ops.ComputeBackend, input: CT, gate: CT, up: CT, rows: usize, width: usize, columns: usize) !ops.LinearNoBiasPairResult {
    if (!cudaActive(cb)) return mps.linearPair(cb, input, gate, up, rows, width, columns);
    const first = try linear(cb, input, gate, rows, width, columns);
    errdefer cb.free(first);
    return .{ .first = first, .second = try linear(cb, input, up, rows, width, columns) };
}

fn cudaRms(cb: *const ops.ComputeBackend, input: CT, weight: ?CT, width: usize, epsilon: f32) !CT {
    const shape = (try cb.tensorShapeFixed(2, input)) orelse return error.InvalidShape;
    return (try cb.tryBf16SourceOperation(&.{ .rms_norm = .{
        .input = input,
        .weight = weight,
        .rows = @intCast(shape[0]),
        .width = width,
        .epsilon = epsilon,
    } })) orelse error.SourceArithmeticUnavailable;
}

pub fn rmsNorm(cb: *const ops.ComputeBackend, input: CT, weight: CT, width: usize, epsilon: f32) !CT {
    if (!cudaActive(cb)) return mps.rmsNorm(cb, input, weight, width, epsilon);
    return cudaRms(cb, input, weight, width, epsilon);
}

pub fn rmsNormBare(cb: *const ops.ComputeBackend, input: CT, width: usize, epsilon: f32) !?CT {
    if (!cudaActive(cb)) return mps.rmsNormBare(cb, input, width, epsilon);
    return try cudaRms(cb, input, null, width, epsilon);
}
