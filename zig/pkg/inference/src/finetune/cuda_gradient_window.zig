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

//! Accumulate rank-local FP32 gradients on device before one grouped average.
const Context = @import("../ops/cuda/context.zig").CudaContext;
const Buffer = @import("../ops/cuda/buffer.zig").DeviceBuffer;
const Blas = @import("../ops/cuda/libraries.zig").Cublas;
const Math = @import("../ops/cuda/softcapped_cross_entropy.zig").Module;

pub fn Window(comptime n: usize) type {
    return struct {
        const Self = @This();
        storage: Buffer = .{},
        sums: [n]Buffer = @splat(.{}),
        blas: ?Blas = null,
        math: Math = .{},

        pub fn init(ctx: *Context, gradients: [n]Buffer, accumulate: bool, clip: bool) !Self {
            var self = Self{};
            errdefer self.deinit(ctx);
            if (accumulate or clip) self.blas = try Blas.init(ctx.stream);
            if (accumulate) {
                var lengths: [n]usize = undefined;
                for (&lengths, gradients) |*len, g| len.* = g.len;
                const plan = try @import("../ops/cuda/buffer.zig").WorkspaceLayout(n).initAligned(lengths, 16);
                self.storage = try Buffer.alloc(ctx, plan.bytes);
                self.sums = try plan.bind(self.storage);
            }
            return self;
        }

        pub fn deinit(self: *Self, ctx: *Context) void {
            if (self.blas) |*blas| {
                ctx.synchronize() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
                blas.deinit();
            }
            self.math.deinit(ctx);
            self.storage.free(ctx);
        }

        pub fn scale(self: *Self, ctx: *Context, gradients: [n]Buffer, factor: f32) !void {
            if (factor == 1) return;
            for (gradients) |g| try self.blas.?.scaleF32(ctx.stream, @ptrFromInt(g.ptr), g.len / 4, factor);
        }

        pub fn add(self: *Self, ctx: *Context, gradients: [n]Buffer, micro: usize, count: u32) !void {
            if (count == 1) return;
            for (self.sums, gradients) |sum, g| {
                if (micro == 0) {
                    try sum.copyFromDevice(ctx, g, g.len);
                } else if (micro + 1 == count) {
                    try self.math.accumulateF32(ctx, g, sum, @intCast(g.len / 4));
                } else {
                    try self.math.accumulateF32(ctx, sum, g, @intCast(g.len / 4));
                }
            }
            if (micro + 1 == count) try self.scale(ctx, gradients, 1 / @as(f32, @floatFromInt(count)));
        }
    };
}
