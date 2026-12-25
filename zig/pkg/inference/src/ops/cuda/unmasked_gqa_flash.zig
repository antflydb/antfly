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

//! Unmasked grouped-query flash attention for head width 256
//! (`unmasked_gqa_flash.cu`): token-major F32 queries, token-major F16 keys
//! and values, F32 output, every query row of the segment seeing every key.
//! The program is PTX for compute 8.0 (cp.async, ldmatrix, m16n8k16), so the
//! driver compiles it for the device at load.

const std = @import("std");
const context = @import("context.zig");
const driver = @import("driver.zig");
const Buffer = @import("buffer.zig").DeviceBuffer;

pub const head_dim: usize = 256;
const query_tile: usize = 64;
const threads: c_uint = 128;
/// Two stages of 32 key rows and 32 value rows, 264 halves a row.
pub const shared_bytes: usize = 2 * 2 * 32 * (head_dim + 8) * @sizeOf(u16);

pub fn supported(major: i32, driver_version: i32, heads: usize, kv_heads: usize, dim: usize) bool {
    return major >= 8 and driver_version >= 13000 and dim == head_dim and kv_heads != 0 and heads % kv_heads == 0 and
        heads <= std.math.maxInt(u16);
}

pub const Module = struct {
    module: driver.CUmodule = null,
    function: driver.CUfunction = null,
    calls: usize = 0,

    pub fn deinit(self: *Module, ctx: *context.CudaContext) void {
        if (self.module != null) {
            ctx.makeCurrent() catch {};
            _ = ctx.driver.fns.cuModuleUnload(self.module);
            self.* = .{};
        }
    }

    /// `out` and `q` hold `rows` rows of `heads * 256` F32 values, `k` and
    /// `v` `rows` rows of `kv_heads * 256` F16 values. Returns false when the
    /// device or the geometry is not supported, before any launch.
    pub fn run(self: *Module, ctx: *context.CudaContext, out: Buffer, q: Buffer, k: Buffer, v: Buffer, rows: usize, heads: usize, kv_heads: usize, scale: f32) !bool {
        if (!supported(ctx.info.compute_major, ctx.info.driver_version, heads, kv_heads, head_dim) or rows == 0) return false;
        if (rows > std.math.maxInt(u32) or !std.math.isFinite(scale)) return error.InvalidShape;
        const query_bytes = try std.math.mul(usize, try std.math.mul(usize, rows, heads * head_dim), @sizeOf(f32));
        const kv_bytes = try std.math.mul(usize, try std.math.mul(usize, rows, kv_heads * head_dim), @sizeOf(u16));
        if (out.len < query_bytes or q.len < query_bytes or k.len < kv_bytes or v.len < kv_bytes or
            (q.ptr | k.ptr | v.ptr | out.ptr) % 16 != 0) return error.InvalidShape;
        try ctx.makeCurrent();
        if (self.module == null) {
            var loaded: driver.CUmodule = null;
            const image = @embedFile("unmasked_gqa_flash.ptx") ++ "\x00";
            try ctx.driver.check(ctx.driver.fns.cuModuleLoadDataEx(&loaded, image.ptr, 0, null, null));
            errdefer _ = ctx.driver.fns.cuModuleUnload(loaded);
            var function: driver.CUfunction = null;
            try ctx.driver.check(ctx.driver.fns.cuModuleGetFunction(&function, loaded, "antfly_unmasked_gqa_flash_hd256_f16kv_f32"));
            // CU_FUNC_ATTRIBUTE_MAX_DYNAMIC_SHARED_SIZE_BYTES = 8.
            const set_attribute = ctx.driver.fns.cuFuncSetAttribute orelse return error.CudaKernelUnavailable;
            try ctx.driver.check(set_attribute(function, 8, @intCast(shared_bytes)));
            self.module = loaded;
            self.function = function;
        }
        var output = out.ptr;
        var query = q.ptr;
        var key = k.ptr;
        var value = v.ptr;
        var n: u32 = @intCast(rows);
        var h: u32 = @intCast(heads);
        var kvh: u32 = @intCast(kv_heads);
        var s = scale;
        var args = [_]?*anyopaque{ &output, &query, &key, &value, &n, &h, &kvh, &s };
        const tiles: c_uint = @intCast((rows + query_tile - 1) / query_tile);
        try ctx.driver.check(ctx.driver.fns.cuLaunchKernel(self.function, tiles, @intCast(heads), 1, threads, 1, 1, @intCast(shared_bytes), ctx.stream, &args, null));
        ctx.noteKernelLaunch();
        self.calls += 1;
        return true;
    }
};

test "unmasked GQA flash attention takes width 256 on compute 8.0 with CUDA 13 drivers" {
    try std.testing.expect(supported(12, 13020, 16, 4, 256));
    try std.testing.expect(supported(8, 13000, 8, 8, 256));
    try std.testing.expect(!supported(7, 13020, 16, 4, 256));
    try std.testing.expect(!supported(12, 12900, 16, 4, 256));
    try std.testing.expect(!supported(12, 13020, 16, 4, 128));
    try std.testing.expect(!supported(12, 13020, 16, 3, 256));
}

test "unmasked GQA flash attention artifact matches its CUDA source" {
    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(@embedFile("unmasked_gqa_flash.cu"), &digest, .{});
    const hex = std.fmt.bytesToHex(digest, .lower);
    const artifact = @embedFile("unmasked_gqa_flash.ptx");
    const marker = "// source-sha256: ";
    const offset = std.mem.indexOf(u8, artifact, marker) orelse return error.TestUnexpectedResult;
    try std.testing.expectEqualStrings(&hex, artifact[offset + marker.len ..][0..64]);
    try std.testing.expect(std.mem.indexOf(u8, artifact, ".version 9.0") != null);
}
