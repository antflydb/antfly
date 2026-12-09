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

//! F32 hyper-connection operations over [row, stream, channel] tensors.
const tile = @import("antfly_tile");
const gpu = tile.gpu_model;
const catalog = @import("../cuda_standalone.zig");
const entries = catalog.stream_gates_entries;

pub const Shape = extern struct { rows: u32, streams: u32, width: u32 };
pub const StridedAddShape = extern struct { rows: u32, streams: u32, width: u32, inject_row_stride: u32 };
const threads = catalog.stream_gates.threads;

const sigmoid = tile.native_math.activation(.sigmoid, .left_associated);

pub const source =
    "// Generated from src/tile/families/gated_residual_streams_f32.zig.\n" ++
    "#include <stdint.h>\n#include <math.h>\n" ++
    gpu.cudaShape("StreamShape", Shape) ++
    gpu.cudaShape("StridedAddShape", StridedAddShape) ++
    "static __device__ __forceinline__ float stream_sigmoid(float x) { return " ++
    tile.native_math.expression(sigmoid, tile.native_math.cuda, "x") ++ "; }\n" ++
    gpu.nativeCudaExport(entries.mean, threads, &.{
        .{ .name = "normalized" }, .{ .name = "gate" }, .{ .name = "mixed", .writable = true },
    }, "StreamShape",
        \\    const unsigned row = blockIdx.x, col = blockIdx.y * blockDim.x + threadIdx.x;
        \\    if (row >= p.rows || col >= p.width) return;
        \\    const uint64_t base = uint64_t(row) * p.streams * p.width + col;
        \\    float sum = 0.0f;
        \\    for (unsigned stream = 0; stream < p.streams; ++stream) {
        \\        const uint64_t i = base + uint64_t(stream) * p.width;
        \\        sum += normalized[i] * stream_sigmoid(gate[i]);
        \\    }
        \\    mixed[uint64_t(row) * p.width + col] = sum * (1.0f / float(p.streams));
        \\
    ) ++ addKernel(entries.add, "StreamShape", "p.streams") ++
    addKernel(entries.add_strided, "StridedAddShape", "p.inject_row_stride");

fn addKernel(comptime name: []const u8, comptime shape: []const u8, comptime stride: []const u8) []const u8 {
    return gpu.nativeCudaExport(name, threads, &.{
        .{ .name = "residual" }, .{ .name = "update" }, .{ .name = "inject" }, .{ .name = "out", .writable = true },
    }, shape, "    const unsigned inject_stride = " ++ stride ++ ";\n" ++
        \\    const unsigned row = blockIdx.x, col = blockIdx.y * blockDim.x + threadIdx.x, stream = blockIdx.z;
        \\    if (row >= p.rows || col >= p.width || stream >= p.streams) return;
        \\    const uint64_t stream_row = uint64_t(row) * p.streams + stream;
        \\    const uint64_t i = stream_row * p.width + col;
        \\    const float scale = 2.0f * stream_sigmoid(inject[uint64_t(row) * inject_stride + stream]);
        \\    out[i] = residual[i] + update[uint64_t(row) * p.width + col] * scale;
        \\
    );
}
