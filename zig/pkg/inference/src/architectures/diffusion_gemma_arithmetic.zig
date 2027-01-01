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
/// every request it runs.
threadlocal var resident_text: bool = false;

/// The resident BF16 text path (device expert banks, compact projections,
/// device sampling and the grouped expert kernels) serves a checkpoint with
/// canonical BF16 weights on a device whose BF16 kernels load: the grouped
/// expert and BF16 tile images (BF16 WMMA) accept its compute capability.
/// Callers that hold a context also require the BF16 source arithmetic
/// (`prepareBf16SourceOperations`) before they select it.
pub fn residentTextQualified(store: @import("../models/tensor_store.zig").TensorStore, compute_major: i32, compute_minor: i32) bool {
    return bf16KernelsSupported(compute_major, compute_minor) and canSelectResidentText(store);
}

fn bf16KernelsSupported(compute_major: i32, compute_minor: i32) bool {
    if (comptime !@import("build_options").enable_cuda) return false;
    const info: @import("../ops/cuda/context.zig").DeviceInfo = .{ .compute_major = compute_major, .compute_minor = compute_minor };
    return @import("../ops/cuda/grouped_bf16_matmul.zig").supportsDevice(&info) and
        @import("../ops/cuda/dense_bf16_tiles.zig").supportsDevice(&info);
}

pub fn setResidentText(enabled: bool) bool {
    const previous = resident_text;
    resident_text = enabled;
    return previous;
}

/// Whether the scope runs the resident BF16 text path.
pub fn residentText() bool {
    return resident_text;
}

pub fn canSelectResidentText(store: @import("../models/tensor_store.zig").TensorStore) bool {
    return hasCanonicalBf16Weights(store);
}

pub fn hasCanonicalBf16Weights(store: @import("../models/tensor_store.zig").TensorStore) bool {
    const file = store.ggufFile() orelse return false;
    var banks: usize = 0;
    var embedding = false;
    for (file.tensors) |tensor| {
        if (@import("std").mem.endsWith(u8, tensor.name, "_exps.weight")) {
            if (tensor.tensor_type != .known or tensor.tensor_type.known != .BF16 or tensor.dimensions.len != 3) return false;
            banks += 1;
        } else if (@import("std").mem.eql(u8, tensor.name, "token_embd.weight")) {
            embedding = tensor.tensor_type == .known and tensor.tensor_type.known == .BF16 and tensor.dimensions.len == 2;
        }
    }
    return banks != 0 and embedding;
}

pub fn cudaEnabled() bool {
    return @import("build_options").enable_cuda and resident_text;
}

pub fn cacheCudaLinearWorkspace() bool {
    return resident_text;
}

pub fn cudaActive(cb: *const ops.ComputeBackend) bool {
    return cb.kind() == .cuda and cudaEnabled();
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
