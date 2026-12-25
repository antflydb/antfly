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

/// Scoped by its callers around planning, admission, model load and each
/// request: the CLI for one generation, the serving session for its load and
/// every request it runs. Explicit `ANTFLY_DIFFUSIONGEMMA_CUDA_*` switches
/// override it.
threadlocal var resident_text: bool = false;

/// The resident BF16 text path (device expert banks, compact projections,
/// device sampling and the grouped expert kernels) was qualified on SM 12.1
/// for the 30-layer, top-8 checkpoint with canonical BF16 weights.
/// The resident path's CUDA temporary cache. A request's attention planes,
/// expert groups and projections are larger than the 1 GiB default, which
/// returned each of them to the driver and allocated it again: at 3,480
/// prompt tokens 7.1 s of a 13.8 s request went to cuMemAlloc and 2.0 s to
/// cuMemFree. 8 GiB halved the prefill; 24 GiB measured the same. Applied
/// only when `ANTFLY_INFERENCE_CUDA_TEMP_CACHE_MB` is unset.
pub const resident_cuda_temp_cache_mb: usize = 8192;

pub fn residentTextQualified(store: @import("../models/tensor_store.zig").TensorStore, layers: usize, experts_per_token: usize, compute_major: i32, compute_minor: i32) bool {
    return compute_major == 12 and compute_minor == 1 and layers == 30 and experts_per_token == 8 and canSelectResidentText(store);
}

pub fn setResidentText(enabled: bool) bool {
    const previous = resident_text;
    resident_text = enabled;
    return previous;
}

pub fn residentOption(comptime name: [:0]const u8) bool {
    return @import("antfly_platform").env.getenvBoolDefault(name, resident_text);
}

pub fn canSelectResidentText(store: @import("../models/tensor_store.zig").TensorStore) bool {
    const env = @import("antfly_platform").env;
    inline for (.{ "REFERENCE", "RESIDENT_EXPERT_SOURCE", "MAPPED_EXPERT_SOURCE", "GROUP_EXPERT_TRANSFERS", "GROUP_EXPERT_ACTIVATION", "DEVICE_EXPERT_MIX", "PACK_EXPERT_ROWS", "WIDE_EXPERT_GROUPS", "CACHE_LINEAR_WORKSPACE", "FULL_CONDITIONING", "COMPACT_PROJECTIONS", "DEVICE_SAMPLING" }) |setting| {
        if (env.getenv("ANTFLY_DIFFUSIONGEMMA_CUDA_" ++ setting) != null) return false;
    }
    return hasCanonicalBf16Weights(store);
}

pub fn hasCanonicalBf16Weights(store: @import("../models/tensor_store.zig").TensorStore) bool {
    const file = store.ggufFile() orelse return false;
    var banks: usize = 0;
    var embedding = false;
    for (file.tensors) |tensor| {
        if (@import("std").mem.endsWith(u8, tensor.name, "_exps.weight")) {
            if (tensor.tensor_type != .known or tensor.tensor_type.known != .BF16 or tensor.dimensions.len != 3 or tensor.dimensions[2] != 128) return false;
            banks += 1;
        } else if (@import("std").mem.eql(u8, tensor.name, "token_embd.weight")) {
            embedding = tensor.tensor_type == .known and tensor.tensor_type.known == .BF16 and @import("std").mem.eql(u64, tensor.dimensions, &.{ 2816, 262144 });
        }
    }
    return banks == 60 and embedding;
}

pub fn cudaEnabled() bool {
    return @import("build_options").enable_cuda and residentOption("ANTFLY_DIFFUSIONGEMMA_CUDA_REFERENCE");
}

pub fn cacheCudaLinearWorkspace() bool {
    return residentOption("ANTFLY_DIFFUSIONGEMMA_CUDA_CACHE_LINEAR_WORKSPACE");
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
