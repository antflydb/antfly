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

//! Reproduce the trainer's FP32 initialization and in-place epoch permutations
//! for offline framework comparisons. No CUDA or checkpoint access is required.
const std = @import("std");

pub fn main(init: std.process.Init) !void {
    const a = init.arena.allocator();
    const args = try init.minimal.args.toSlice(a);
    if (args.len != 6) return error.ExpectedSeedRankHiddenRowsEpochs;
    const seed = try std.fmt.parseInt(u64, args[1], 10);
    const rank = try std.fmt.parseInt(u32, args[2], 10);
    const hidden = try std.fmt.parseInt(u32, args[3], 10);
    const rows = try std.fmt.parseInt(usize, args[4], 10);
    const epochs = try std.fmt.parseInt(usize, args[5], 10);
    if (rank == 0 or hidden == 0 or rows == 0 or epochs == 0) return error.InvalidArguments;
    const out = std.Io.File.stdout();
    const values = try a.alloc(f32, try std.math.mul(usize, rank, hidden));
    var weights_rng = std.Random.DefaultPrng.init(seed);
    const bound = 1.0 / @sqrt(@as(f32, @floatFromInt(hidden)));
    for (values) |*value| value.* = (2 * weights_rng.random().float(f32) - 1) * bound;
    try out.writeStreamingAll(init.io, std.mem.sliceAsBytes(values));

    const order = try a.alloc(usize, rows);
    for (order, 0..) |*index, i| index.* = i;
    var rng = std.Random.DefaultPrng.init(seed);
    for (0..epochs) |_| {
        rng.random().shuffle(usize, order);
        try out.writeStreamingAll(init.io, std.mem.sliceAsBytes(order));
    }
}
