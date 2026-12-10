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
const attention = @import("src/attention.zig");
const bf16 = @import("src/attention_bf16.zig");

fn benchmarkBf16Vision(init: std.process.Init, writer: *std.Io.Writer) !void {
    if (!bf16.supported()) return error.UnsupportedCpu;
    const heads = 12;
    const dim = 64;
    const a = init.gpa;
    for ([_]usize{ 2051, 10904 }) |sequence| {
        const count = heads * sequence * dim;
        const inputs = try a.alloc(f32, count * 3);
        defer a.free(inputs);
        var rng = std.Random.DefaultPrng.init(40);
        for (inputs) |*x| x.* = rng.random().float(f32) * 2 - 1;
        const q = inputs[0..count];
        const k = inputs[count..][0..count];
        const v = inputs[2 * count ..];
        for (0..4) |sample| {
            const start = std.Io.Clock.awake.now(init.io).nanoseconds;
            const reference = try attention.denseAttentionPortableHostWithIo(a, init.io, q, k, v, 1, sequence, heads, dim);
            defer a.free(reference);
            const middle = std.Io.Clock.awake.now(init.io).nanoseconds;
            const result = try bf16.unmasked(a, init.io, q, k, v, sequence, heads);
            defer a.free(result);
            const end = std.Io.Clock.awake.now(init.io).nanoseconds;
            var max_error: f32 = 0;
            for (result, reference) |x, y| max_error = @max(max_error, @abs(x - y));
            try writer.print("{{\"sequence\":{d},\"sample\":{d},\"f32_ns\":{d},\"bf16_ns\":{d},\"max_abs_error\":{d:.7}}}\n", .{ sequence, sample, middle - start, end - middle, max_error });
            try writer.flush();
        }
    }
}

pub fn main(init: std.process.Init) !void {
    const a = init.gpa;
    var buffer: [8192]u8 = undefined;
    var writer = std.Io.File.stdout().writer(init.io, &buffer);
    var args = try std.process.Args.Iterator.initAllocator(init.minimal.args, a);
    defer args.deinit();
    _ = args.skip();
    if (args.next()) |mode| {
        if (std.mem.eql(u8, mode, "--bf16-vision") and args.next() == null)
            return benchmarkBf16Vision(init, &writer.interface);
        return error.UnknownBenchmark;
    }
    for ([_]usize{ 257, 882, 1260 }) |seq| {
        const batch = 2;
        const heads = 16;
        const dim = 64;
        const count = batch * heads * seq * dim;
        const q = try a.alloc(f32, count);
        defer a.free(q);
        const k = try a.alloc(f32, count);
        defer a.free(k);
        const v = try a.alloc(f32, count);
        defer a.free(v);
        const mask = try a.alloc(i64, batch * seq);
        defer a.free(mask);
        @memset(mask, 1);
        var random = std.Random.DefaultPrng.init(80155);
        for (q, k, v) |*x, *y, *z| {
            x.* = random.random().float(f32) * 2 - 1;
            y.* = random.random().float(f32) * 2 - 1;
            z.* = random.random().float(f32) * 2 - 1;
        }
        for (0..5) |sample| {
            const first = std.Io.Clock.awake.now(init.io).nanoseconds;
            const serial = try attention.flashAttentionHost(a, q, k, v, null, mask, batch, seq, heads, dim);
            defer a.free(serial);
            const middle = std.Io.Clock.awake.now(init.io).nanoseconds;
            const parallel = try attention.flashAttentionHostWithIo(a, init.io, q, k, v, null, mask, batch, seq, heads, dim);
            defer a.free(parallel);
            const last = std.Io.Clock.awake.now(init.io).nanoseconds;
            if (!std.mem.eql(f32, serial, parallel)) return error.AttentionMismatch;
            try writer.interface.print("{{\"batch\":2,\"heads\":16,\"dim\":64,\"seq\":{d},\"sample\":{d},\"serial_ns\":{d},\"parallel_ns\":{d},\"exact\":true}}\n", .{ seq, sample, middle - first, last - middle });
            try writer.interface.flush();
        }
    }
}
