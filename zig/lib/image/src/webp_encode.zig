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

//! Two-pass VP8L for bounded document transport. Subtract-green followed by
//! clamped-gradient prediction concentrates grayscale and neighboring pixels. Each
//! plane has one prefix tree. Histograms determine the exact payload size
//! before output allocation, including headers, bit alignment and RIFF padding.
const std = @import("std");
const png = @import("png.zig");

const Bits = struct {
    buffer: ?[]u8 = null,
    position: u64 = 0,

    fn put(self: *Bits, value: u16, count: u5) void {
        if (self.buffer) |buf| {
            const start: usize = @intCast(self.position / 8);
            const shift: u3 = @truncate(self.position);
            var bits = @as(u32, value) << shift;
            var i: usize = 0;
            while (i * 8 < @as(usize, count) + shift and count != 0) : (i += 1) {
                buf[start + i] |= @truncate(bits);
                bits >>= 8;
            }
        }
        self.position += count;
    }
};

const Code = struct { value: u16 = 0, len: u4 = 0 };
const Frequencies = [280]u32;
const Tree = struct {
    codes: [280]Code = @splat(.{}),
    symbols: [280]u16 = undefined,
    used: usize = 0,

    fn more(freq: *const Frequencies, a: u16, b: u16) bool {
        return freq[a] < freq[b] or (freq[a] == freq[b] and a < b);
    }

    // Leaves and completed branches are each sorted. Taking the smaller head
    // constructs the optimal unconstrained Huffman tree in linear time after
    // sorting. Raise the minimum weight only if VP8L's 15-bit limit is hit.
    fn assignLengths(self: *Tree, freq: *const Frequencies, minimum: u32) bool {
        var weights: [559]u32 = undefined;
        var parents: [559]usize = undefined;
        for (self.symbols[0..self.used], 0..) |symbol, i| weights[i] = @max(freq[symbol], minimum);
        var leaf: usize = 0;
        var branch = self.used;
        const root = self.used * 2 - 2;
        for (self.used..root + 1) |i| {
            weights[i] = 0;
            for (0..2) |_| {
                const child = if (leaf < self.used and (branch == i or weights[leaf] <= weights[branch])) take: {
                    leaf += 1;
                    break :take leaf - 1;
                } else take: {
                    branch += 1;
                    break :take branch - 1;
                };
                weights[i] += weights[child];
                parents[child] = i;
            }
        }
        weights[root] = 0;
        var i = root;
        while (i > 0) {
            i -= 1;
            weights[i] = weights[parents[i]] + 1;
            if (weights[i] > 15) return false;
            if (i < self.used) self.codes[self.symbols[i]].len = @intCast(weights[i]);
        }
        return true;
    }

    fn init(freq: *const Frequencies) Tree {
        var tree = Tree{};
        for (freq, 0..) |n, i| if (n != 0) {
            tree.symbols[tree.used] = @intCast(i);
            tree.used += 1;
        };
        if (tree.used == 1) return tree;
        std.mem.sort(u16, tree.symbols[0..tree.used], freq, more);
        var minimum: u32 = 1;
        while (!tree.assignLengths(freq, minimum)) minimum *= 2;
        var counts = @as([16]u16, @splat(0));
        for (tree.codes) |code| if (code.len != 0) {
            counts[code.len] += 1;
        };
        var next = @as([16]u16, @splat(0));
        for (1..16) |len| next[len] = (next[len - 1] + counts[len - 1]) << 1;
        for (&tree.codes) |*code| if (code.len != 0) {
            code.value = @bitReverse(next[code.len]) >> @intCast(16 - @as(u5, code.len));
            next[code.len] += 1;
        };
        return tree;
    }

    fn singleton(bits: *Bits, symbol: u8) void {
        bits.put(5, 3); // simple, one symbol, eight-bit symbol ID
        bits.put(symbol, 8);
    }

    fn header(self: *const Tree, bits: *Bits, alphabet: usize) void {
        if (self.used == 1) return singleton(bits, @intCast(self.symbols[0]));
        bits.put(0, 1); // normal tree
        bits.put(15, 4); // all 19 code-length-code lengths
        for ([_]u8{ 17, 18, 0, 1, 2, 3, 4, 5, 16, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15 }) |symbol|
            bits.put(if (symbol <= 15) 4 else 0, 3);
        bits.put(0, 1); // complete alphabet
        for (0..alphabet) |i| bits.put(@bitReverse(self.codes[i].len), 4);
    }
};

fn header(bits: *Bits, trees: *const [4]Tree) void {
    bits.put(5, 3); // subtract green
    bits.put(1, 3); // prediction transform
    bits.put(7, 3); // 512 x 512 predictor blocks, all with mode 12
    bits.put(0, 1); // predictor image has no color cache
    for ([_]u8{ 12, 0, 0, 255, 0 }) |symbol| Tree.singleton(bits, symbol);
    bits.put(0, 3); // end transforms, no color cache, one entropy group
    for (trees, 0..) |*tree, i| tree.header(bits, if (i == 0) 280 else 256);
    Tree.singleton(bits, 1); // plane code 2: the previous pixel
}

fn transformed(pixel: []const u8) @Vector(4, u8) {
    return .{ pixel[1], pixel[0] -% pixel[1], pixel[2] -% pixel[1], pixel[3] };
}

const Histogram = struct {
    planes: [4]Frequencies = @splat(@splat(0)),
    extra_bits: u64 = 0,

    fn symbol(self: *@This(), plane: usize, value: u16) void {
        self.planes[plane][value] += 1;
    }
    fn extra(self: *@This(), _: u16, n: u5) void {
        self.extra_bits += n;
    }
};

const Emitter = struct {
    trees: *const [4]Tree,
    bits: *Bits,

    fn symbol(self: @This(), plane: usize, value: u16) void {
        const code = self.trees[plane].codes[value];
        self.bits.put(code.value, code.len);
    }
    fn extra(self: @This(), value: u16, n: u5) void {
        self.bits.put(value, n);
    }
};

// Each copy refers to the preceding transformed pixel. Limiting matches to
// one neighbor gives a constant working set with no per-pixel match table.
fn flushRun(sink: anytype, count: u16, previous: @Vector(4, u8)) void {
    if (count < 3) {
        for (0..count) |_| {
            inline for (0..4) |c| sink.symbol(c, previous[c]);
        }
    } else {
        const value = count - 1;
        const n: u5 = @intCast(std.math.log2_int(u16, value) - 1);
        const prefix = 2 * @as(u16, n) + (value >> @intCast(n));
        sink.symbol(0, 256 + prefix);
        sink.extra(value & ((@as(u16, 1) << @intCast(n)) - 1), n);
    }
}

fn walk(rgba: []const u8, width: u32, height: u32, sink: anytype, cancel: png.CancellationProbe) !void {
    var last: @Vector(4, u8) = @splat(0);
    var repeated: u16 = 0;
    const stride = @as(usize, width) * 4;
    for (0..height) |y| {
        try cancel.check();
        const row = rgba[y * stride ..][0..stride];
        var prev: @Vector(4, u8) = if (y == 0) .{ 0, 0, 0, 255 } else transformed(rgba[(y - 1) * stride ..][0..4]);
        var top_left = prev;
        for (0..width) |x| {
            const current = transformed(row[x * 4 ..][0..4]);
            const prediction = if (y == 0 or x == 0) prev else blk: {
                const top = transformed(rgba[(y - 1) * stride + x * 4 ..][0..4]);
                const Wide = @Vector(4, i16);
                const gradient = @as(Wide, prev) + @as(Wide, top) - @as(Wide, top_left);
                top_left = top;
                break :blk @as(@Vector(4, u8), @intCast(@min(@max(gradient, @as(Wide, @splat(0))), @as(Wide, @splat(255)))));
            };
            const residual = current -% prediction;
            prev = current;
            if ((y != 0 or x != 0) and @reduce(.And, last == residual)) {
                repeated += 1;
                if (repeated == 4096) {
                    flushRun(sink, repeated, last);
                    repeated = 0;
                }
            } else {
                flushRun(sink, repeated, last);
                repeated = 0;
                inline for (0..4) |c| sink.symbol(c, residual[c]);
                last = residual;
            }
        }
    }
    flushRun(sink, repeated, last);
}

pub fn encodeRgba(output: std.mem.Allocator, width: u32, height: u32, rgba: []const u8, limit: usize, cancel: png.CancellationProbe) ![]u8 {
    try cancel.check();
    if (width == 0 or height == 0 or width > 16384 or height > 16384 or rgba.len != @as(u64, width) * height * 4) return error.InvalidRgbaSize;
    var histogram = Histogram{};
    try walk(rgba, width, height, &histogram, cancel);
    var trees: [4]Tree = undefined;
    var data_bits: u64 = histogram.extra_bits;
    for (&trees, &histogram.planes) |*tree, *f| {
        tree.* = Tree.init(f);
        for (tree.codes, f) |code, n| data_bits += @as(u64, n) * code.len;
    }
    var counter = Bits{};
    header(&counter, &trees);
    const payload = 5 + (counter.position + data_bits + 7) / 8;
    const size = 20 + payload + (payload & 1);
    if (size > limit or size > std.math.maxInt(u32)) return error.ImageTooLarge;
    const bytes = try output.alloc(u8, @intCast(size));
    errdefer output.free(bytes);
    @memcpy(bytes[0..4], "RIFF");
    std.mem.writeInt(u32, bytes[4..8], @intCast(size - 8), .little);
    @memcpy(bytes[8..16], "WEBPVP8L");
    std.mem.writeInt(u32, bytes[16..20], @intCast(payload), .little);
    bytes[20] = 0x2f;
    std.mem.writeInt(u32, bytes[21..25], (width - 1) | ((height - 1) << 14) | (1 << 28), .little);
    @memset(bytes[25..], 0);
    var bits = Bits{ .buffer = bytes[25..] };
    header(&bits, &trees);
    try walk(rgba, width, height, Emitter{ .trees = &trees, .bits = &bits }, cancel);
    std.debug.assert(bits.position == counter.position + data_bits);
    return bytes;
}
