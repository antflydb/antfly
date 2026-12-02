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

//! Fused AdamW with FP32 parameters, optimizer configuration and moment arithmetic.
const std = @import("std");
const buffer = @import("buffer.zig");
const Context = @import("context.zig").CudaContext;
const embedded = @import("embedded_module.zig");
const catalog = @import("../../tile/cuda_standalone.zig");
const Config = @import("ml").graph.optimizers.AdamWConfig;
const Program = embedded.EmbeddedModule(struct {
    pub const image = embedded.profile(catalog.adamw_f32).image;
}, catalog.adamw_f32_entries);

pub const Module = struct {
    program: Program = .{},

    pub fn deinit(self: *Module, ctx: *Context) void {
        self.program.deinit(ctx);
    }

    pub fn update(self: *Module, ctx: *Context, tensors: [4]buffer.DeviceBuffer, step: u32, rate: f32, config: Config) !void {
        if (step == 0 or step > 1 << 24 or !std.math.isFinite(rate) or rate < 0 or
            !std.math.isFinite(config.beta1) or config.beta1 < 0 or config.beta1 >= 1 or
            !std.math.isFinite(config.beta2) or config.beta2 < 0 or config.beta2 >= 1 or
            !std.math.isFinite(config.eps) or config.eps <= 0 or !std.math.isFinite(config.weight_decay)) return error.InvalidOptimizerState;
        const bytes = tensors[0].len;
        if (bytes == 0 or bytes % 4 != 0 or bytes / 4 > std.math.maxInt(u32)) return error.InvalidShape;
        try buffer.validateRegions(4, tensors, @splat(bytes), @splat(4), 0);
        var ptrs = [4]u64{ tensors[0].ptr, tensors[1].ptr, tensors[2].ptr, tensors[3].ptr };
        var count: u32 = @intCast(bytes / 4);
        var scalars = [5]f32{ rate, config.beta1, config.beta2, config.eps, config.weight_decay };
        var iteration = step;
        var args = [_]?*anyopaque{ &ptrs[0], &ptrs[1], &ptrs[2], &ptrs[3], &count, &scalars[0], &scalars[1], &scalars[2], &scalars[3], &scalars[4], &iteration };
        try self.program.init(ctx);
        try self.program.launch(ctx, .update, (count - 1) / 256 + 1, 1, 256, &args);
    }
};
