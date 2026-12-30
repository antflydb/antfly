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

//! The final-logit softcap over logits rounded to BF16 values (`lib/tile`
//! `logit_softcap`, standalone image `bf16_logit_heads`): the rounding a
//! BF16 runtime's vocabulary projection publishes, applied as the logits
//! are read, so no separate rounding pass runs.

const std = @import("std");
const buffer = @import("buffer.zig");
const context = @import("context.zig");
const embedded = @import("embedded_module.zig");
const catalog = @import("../../tile/cuda_standalone.zig");

const Program = embedded.EmbeddedModule(struct {
    pub const image = embedded.profile(catalog.bf16_logit_heads).image;
}, catalog.bf16_logit_heads_entries);

/// The embedded image targets SM80.
pub fn supportsDevice(info: *const context.DeviceInfo) bool {
    return info.compute_major >= 8;
}

pub const Module = struct {
    program: Program = .{},

    pub fn deinit(self: *Module, ctx: *context.CudaContext) void {
        self.program.deinit(ctx);
    }

    /// `dst = cap * tanh(bf16(src) / cap)` over `count` F32 values.
    pub fn softcap(self: *Module, ctx: *context.CudaContext, dst: buffer.DeviceBuffer, src: buffer.DeviceBuffer, count: usize, cap: f32) !void {
        if (count == 0 or !std.math.isFinite(cap) or cap <= 0 or dst.len < count * @sizeOf(f32) or src.len < count * @sizeOf(f32)) return error.InvalidTensorShape;
        const blocks = (count + 255) / 256;
        if (blocks > std.math.maxInt(u32)) return error.InvalidTensorShape;
        try self.program.init(ctx);
        var dst_ptr = dst.ptr;
        var src_ptr = src.ptr;
        var count_u64: u64 = count;
        var cap_v = cap;
        var args = [_]?*anyopaque{ &dst_ptr, &src_ptr, &count_u64, &cap_v };
        try self.program.launch(ctx, .softcap, @intCast(blocks), 1, 256, &args);
    }
};
