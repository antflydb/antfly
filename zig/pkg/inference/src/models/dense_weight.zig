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
const Tensor = @import("../backends/tensor.zig").Tensor;
const c_file = @import("../util/c_file.zig");

/// Convert a dense scalar tensor to f32 for backends that keep resident weights
/// in float buffers.
pub fn convertToF32(allocator: std.mem.Allocator, tensor: *const Tensor) !Tensor {
    if (tensor.dtype == .f32) return error.UnsupportedConversion;
    return denseF32View(allocator, tensor);
}

/// Borrow aligned F32 checkpoint bytes or materialize aligned host values.
pub fn denseF32View(allocator: std.mem.Allocator, tensor: *const Tensor) !Tensor {
    _ = try tensor.denseElementCount();
    if (tensor.dtype == .f32 and tensor.isAlignedFor(f32)) return tensor.borrowedView(tensor.name);
    var scan = c_file.MmapRegion.SequentialRead.begin(tensor.mmap_source_bytes, tensor.data);
    defer scan.deinit();
    const data = try tensor.toOwnedF32(allocator);
    errdefer allocator.free(data);
    return Tensor.initFloat32Owned(allocator, tensor.name, tensor.shape, data);
}

/// A weight mapping entry: maps a safetensors tensor name to a model scope path.
pub const WeightMapping = struct {
    tensor_name: []const u8,
    scope_path: []const u8,
};
