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

//! Immutable F32 panels for reused transposed weights. No runtime dependencies.
const std = @import("std");
const builtin = @import("builtin");
const primitives = @import("primitives.zig");
pub const columns = 64;
const width = if (builtin.cpu.arch == .aarch64) 4 else primitives.vec_len;
const vectors = if (width <= 4) 4 else 2;
const nr = width * vectors;
const mr = 4;

pub const Panels = struct {
    data: []f32,
    n: usize,
    k: usize,
    pub fn bytes(n: usize, k: usize) !usize {
        const blocks = try std.math.divCeil(usize, n, columns);
        return std.math.mul(usize, try std.math.mul(usize, blocks, columns), try std.math.mul(usize, k, @sizeOf(f32)));
    }
    pub fn init(a: std.mem.Allocator, source: []const f32, n: usize, k: usize) !Panels {
        if (n == 0 or k == 0 or source.len != try std.math.mul(usize, n, k)) return error.InvalidTensorShape;
        const data = try a.alloc(f32, (try bytes(n, k)) / @sizeOf(f32));
        @memset(data, 0);
        var j: usize = 0;
        while (j < n) : (j += columns) {
            for (0..k) |l| for (0..@min(columns, n - j)) |c| {
                data[j / columns * k * columns + l * columns + c] = source[(j + c) * k + l];
            };
        }
        return .{ .data = data, .n = n, .k = k };
    }
    pub fn deinit(self: Panels, a: std.mem.Allocator) void {
        a.free(self.data);
    }
};

/// Cache blocks bound A to MC*KC and B to KC*64. Accumulate K panels in
/// order; vectorize independent output columns instead of reducing K lanes.
pub fn rows(p: Panels, start: usize, end: usize, a: []const f32, c: []f32) void {
    rowsTiled(256, 32, p, start, end, a, c);
}
pub fn rowsTiled(comptime kc: usize, comptime mc: usize, p: Panels, start: usize, end: usize, a: []const f32, c: []f32) void {
    const V = @Vector(width, f32);
    var jb: usize = 0;
    while (jb < p.n) : (jb += columns) {
        const je = @min(p.n, jb + columns);
        var ib = start;
        while (ib < end) : (ib += mc) {
            const ie = @min(end, ib + mc);
            var kb: usize = 0;
            while (kb < p.k) : (kb += kc) {
                const ke = @min(p.k, kb + kc);
                var i = ib;
                while (i < ie) : (i += mr) {
                    const count = @min(mr, ie - i);
                    var j = jb;
                    while (j + nr <= je) : (j += nr) {
                        var acc: [mr][vectors]V = undefined;
                        inline for (0..mr) |r| inline for (0..vectors) |v| {
                            acc[r][v] = if (r < count and kb != 0) c[(i + r) * p.n + j + v * width ..][0..width].* else @splat(0);
                        };
                        var l = kb;
                        while (l < ke) : (l += 1) {
                            const base = jb / columns * p.k * columns + l * columns + j - jb;
                            inline for (0..vectors) |v| {
                                const b: V = p.data[base + v * width ..][0..width].*;
                                inline for (0..mr) |r| if (r < count) {
                                    acc[r][v] = primitives.mulAdd(V, @splat(a[(i + r) * p.k + l]), b, acc[r][v]);
                                };
                            }
                        }
                        inline for (0..mr) |r| if (r < count) {
                            inline for (0..vectors) |v| c[(i + r) * p.n + j + v * width ..][0..width].* = acc[r][v];
                        };
                    }
                    while (j < je) : (j += 1) for (0..count) |r| {
                        var value: f32 = if (kb == 0) 0 else c[(i + r) * p.n + j];
                        for (kb..ke) |l| value = primitives.mulAdd(f32, a[(i + r) * p.k + l], p.data[jb / columns * p.k * columns + l * columns + j - jb], value);
                        c[(i + r) * p.n + j] = value;
                    };
                }
            }
        }
    }
}

/// Row encodings of a transposed weight matrix B[n, k] that `transBColumns`
/// decodes into panels. Block formats store 32 values per block behind an
/// f16 scale: q4_0 as 16 bytes of offset-8 nibbles (low halves first), q8_0
/// as 32 signed bytes.
pub const Encoding = enum(u8) {
    f32,
    f16,
    q4_0,
    q8_0,

    pub fn rowBytes(self: Encoding, k: usize) ?usize {
        return switch (self) {
            .f32 => k * 4,
            .f16 => k * 2,
            .q4_0 => if (k % 32 == 0) k / 32 * 18 else null,
            .q8_0 => if (k % 32 == 0) k / 32 * 34 else null,
        };
    }
};

/// Panel geometry for one target: `mr` rows of A against `panel_vectors`
/// vectors of panel columns per register tile, `depth` values of k per
/// packed block, `block_columns` columns of B per packed block. One block
/// of B (depth x block_columns f32, 256 KiB) lives on the calling thread's
/// stack; A is read in place.
///
/// The register tile follows the target's register file. Each k step holds
/// `mr * panel_vectors` sums, `panel_vectors` vectors of B and one broadcast
/// value of A, so six rows fill it: 6 x 2 + 2 + 1 = 15 of AVX2's 16 ymm, and
/// 6 x 4 + 4 + 1 = 29 of the 32 zmm (AVX-512) or q (Neon) registers.
pub fn PanelTile(comptime vector: usize, comptime registers: usize) type {
    return struct {
        pub const lanes = vector;
        // AVX-512 and AVX2 measured at 16-750 rows, 1024-4096 columns and
        // depths. Neon's 6 x 4 awaits an Arm host sweep (cpu-gemm-vs-openblas.md).
        // Targets without a known file (wasm, 8-lane vectors split over
        // 128-bit registers) keep 4 or 6 rows by two vectors.
        pub const panel_vectors = if (registers >= 32) 4 else 2;
        pub const nr = lanes * panel_vectors;
        pub const mr = if (lanes >= 8 or registers >= 32) 6 else 4;
        pub const depth = 256;
        pub const block_columns = 256;
    };
}

/// SIMD registers of the compiling target: 32 on AArch64 and AVX-512, else
/// the 16 of SSE/AVX2 (wasm engines lower to those too).
pub const vector_registers = if (builtin.cpu.arch == .aarch64 or
    (builtin.cpu.arch == .x86_64 and std.Target.x86.featureSetHas(builtin.cpu.features, .avx512f))) 32 else 16;
pub const panel_tile = PanelTile(width, vector_registers);

/// How B is stored for a panel GEMM over output columns.
pub const Layout = enum(u8) {
    /// `B[n, k]` rows in any `Encoding`: `C += A * B^T`.
    n_by_k,
    /// f32 or f16 column groups from `prepackColumns`: `C += A * B^T`.
    prepacked,
    /// f32 `B[k, n]` rows: `C += A * B`.
    k_by_n,
};

/// `C[0..m, n_start..n_end] = alpha * A * op(B) + beta * C` for B stored as
/// `layout`; `n_start` is a multiple of `prepacked_columns` for prepacked
/// weights. With `beta == 0` the first block of k stores its sums, so C is
/// neither read nor cleared beforehand; other values scale the worker's own
/// columns first, while they are cache-warm for the accumulation.
pub fn panelColumns(encoding: Encoding, layout: Layout, n_start: usize, n_end: usize, m: usize, n: usize, k: usize, alpha: f32, a: []const f32, b: []const u8, beta: f32, c: []f32) void {
    const overwrite = beta == 0;
    if (!overwrite and beta != 1) for (0..m) |i| {
        for (c[i * n + n_start .. i * n + n_end]) |*value| value.* *= beta;
    };
    switch (layout) {
        .n_by_k => transBColumns(encoding, n_start, n_end, m, n, k, alpha, a, b[0 .. n * encoding.rowBytes(k).?], overwrite, c),
        .prepacked => transBPrepacked(encoding, n_start, n_end, m, n, k, alpha, a, b[0..prepackedBytes(encoding, n, k).?], overwrite, c),
        .k_by_n => {
            std.debug.assert(encoding == .f32);
            const values: []align(1) const f32 = std.mem.bytesAsSlice(f32, b[0 .. k * n * 4]);
            columnsKByNTiled(panel_tile, n_start, n_end, m, n, k, alpha, a, values, overwrite, c);
        },
    }
}

/// `C[0..m, n_start..n_end] += alpha * A * B` with f32 `B[k, n]` rows. Each
/// block of B is copied into column panels a row segment at a time (no
/// transpose) and runs against every row tile of A, as in `transBColumns`.
pub fn columnsKByNTiled(comptime T: type, n_start: usize, n_end: usize, m: usize, n: usize, k: usize, alpha: f32, a: []const f32, b: []align(1) const f32, overwrite: bool, c: []f32) void {
    const NR = T.nr;
    const P = @Vector(NR, f32);
    var block: [T.depth * T.block_columns]f32 align(64) = undefined;
    var offsets: [T.block_columns / NR]usize = undefined;
    for (&offsets, 0..) |*offset, p| offset.* = p * T.depth * NR;
    var kb: usize = 0;
    while (kb < k) : (kb += T.depth) {
        const kc: usize = @min(T.depth, k - kb);
        var jb = n_start;
        while (jb < n_end) : (jb += T.block_columns) {
            const nc: usize = @min(T.block_columns, n_end - jb);
            const panels = (nc + NR - 1) / NR;
            for (0..panels) |p| {
                const col = jb + p * NR;
                const panel = block[p * T.depth * NR ..][0 .. kc * NR];
                const live = @min(NR, jb + nc - col);
                if (live == NR) {
                    for (0..kc) |l| {
                        const row: *align(1) const [NR]f32 = b[(kb + l) * n + col ..][0..NR];
                        panel[l * NR ..][0..NR].* = @as(P, row.*);
                    }
                } else for (0..kc) |l| {
                    for (0..NR) |x| panel[l * NR + x] = if (x < live) b[(kb + l) * n + col + x] else 0;
                }
            }
            computeBlock(T, NR, &block, offsets[0..panels], m, n, k, alpha, a, overwrite and kb == 0, c, kb, kc, jb, nc, null);
        }
    }
}

/// C[0..m, n_start..n_end] += alpha * A[m, k] * B[n, k]^T where B rows are
/// `encoding` values with `rowBytes(k)` bytes each. Per block of k and of
/// output columns, rows of B are decoded a vector at a time and transposed
/// in registers into column panels; then each `mr`-row tile of A is
/// streamed against every panel of the block with a broadcast FMA register
/// tile. Callers split work by output columns, so each worker
/// decodes only its own rows of B, once per call.
pub fn transBColumns(encoding: Encoding, n_start: usize, n_end: usize, m: usize, n: usize, k: usize, alpha: f32, a: []const f32, b: []const u8, overwrite: bool, c: []f32) void {
    switch (encoding) {
        inline else => |e| transBColumnsTiled(e, panel_tile, n_start, n_end, m, n, k, alpha, a, b, overwrite, c),
    }
}

pub fn transBColumnsTiled(comptime encoding: Encoding, comptime T: type, n_start: usize, n_end: usize, m: usize, n: usize, k: usize, alpha: f32, a: []const f32, b: []const u8, overwrite: bool, c: []f32) void {
    const NR = T.nr;
    const row_bytes = encoding.rowBytes(k).?;
    var block: [T.depth * T.block_columns]f32 align(64) = undefined;
    var offsets: [T.block_columns / NR]usize = undefined;
    for (&offsets, 0..) |*offset, p| offset.* = p * T.depth * NR;
    const tiles = (m + T.mr - 1) / T.mr;
    var kb: usize = 0;
    while (kb < k) : (kb += T.depth) {
        const kc: usize = @min(T.depth, k - kb);
        var jb = n_start;
        while (jb < n_end) : (jb += T.block_columns) {
            const nc: usize = @min(T.block_columns, n_end - jb);
            const panels = (nc + NR - 1) / NR;
            packColumns(encoding, T, b[jb * row_bytes ..], row_bytes, kb, kc, nc, panels * NR, &block);
            // Pull the next block's weight rows toward L2 while this block
            // computes, so packing does not stall on memory.
            var ahead = Prefetch.next(encoding, T, b, row_bytes, n_start, n_end, k, kb, jb, tiles * panels);
            computeBlock(T, NR, &block, offsets[0..panels], m, n, k, alpha, a, overwrite and kb == 0, c, kb, kc, jb, nc, &ahead);
        }
    }
}

/// Columns per group of a prepacked weight: `[ceil(n / 64)][k][64]`
/// values, zero past `n`. Every target's panel width divides it.
pub const prepacked_columns = 64;

/// Encodings a weight can be prepacked in: the element type is kept, so a
/// prepacked weight takes the bytes of its rows plus column padding.
pub fn prepackedBytes(encoding: Encoding, n: usize, k: usize) ?usize {
    const element: usize = switch (encoding) {
        .f32 => 4,
        .f16 => 2,
        else => return null,
    };
    const groups = std.math.divCeil(usize, n, prepacked_columns) catch return null;
    return std.math.mul(usize, groups * prepacked_columns, std.math.mul(usize, k, element) catch return null) catch null;
}

/// Rearrange rows `B[n, k]` of an f32 or f16 weight into prepacked column
/// groups (`out.len == prepackedBytes(encoding, n, k)`). Done once per
/// weight; values are copied, not converted.
pub fn prepackColumns(encoding: Encoding, n: usize, k: usize, b: []const u8, out: []u8) void {
    switch (encoding) {
        inline .f32, .f16 => |e| {
            const E = if (e == .f32) u32 else u16;
            const row_bytes = e.rowBytes(k).?;
            std.debug.assert(b.len >= n * row_bytes and out.len == prepackedBytes(e, n, k).?);
            const dst: []align(1) E = std.mem.bytesAsSlice(E, out);
            const G = prepacked_columns;
            var g: usize = 0;
            while (g * G < n) : (g += 1) {
                const group = dst[g * k * G ..][0 .. k * G];
                for (0..G) |col| {
                    const j = g * G + col;
                    if (j >= n) {
                        for (0..k) |l| group[l * G + col] = 0;
                        continue;
                    }
                    const src: []align(1) const E = std.mem.bytesAsSlice(E, b[j * row_bytes ..][0..row_bytes]);
                    for (src, 0..) |value, l| group[l * G + col] = value;
                }
            }
        },
        else => unreachable,
    }
}

/// `C[0..m, n_start..n_end] += alpha * A * B^T` over a prepacked weight;
/// `n_start` is a multiple of `prepacked_columns`. f32 groups are read in
/// place; f16 groups are widened a block at a time, without a transpose.
pub fn transBPrepacked(encoding: Encoding, n_start: usize, n_end: usize, m: usize, n: usize, k: usize, alpha: f32, a: []const f32, b: []const u8, overwrite: bool, c: []f32) void {
    switch (encoding) {
        .f32 => transBPrepackedTiled(.f32, panel_tile, n_start, n_end, m, n, k, alpha, a, b, overwrite, c),
        .f16 => transBPrepackedTiled(.f16, panel_tile, n_start, n_end, m, n, k, alpha, a, b, overwrite, c),
        else => unreachable,
    }
}

/// Fewer rows of A than a register tile over prepacked column groups: each
/// group streams once, contiguously, against up to `16 / (64 / N)` rows at
/// a time, so no FMAs go to the clamped rows a full tile would repeat. Even
/// and odd steps of k accumulate apart to keep twice the loads in flight.
fn prepackedFewRows(comptime encoding: Encoding, comptime N: usize, comptime panel_nr: usize, comptime depth: usize, n_start: usize, n_end: usize, m: usize, n: usize, k: usize, alpha: f32, a: []const f32, b: []const u8, c: []f32) void {
    const G = prepacked_columns;
    const W = G / N;
    const rows_max: usize = @max(1, 16 / W);
    var i: usize = 0;
    while (i < m) {
        const group_rows = @min(rows_max, m - i);
        inline for (1..rows_max + 1) |R| if (group_rows == R) prepackedRowGroup(encoding, N, panel_nr, depth, R, i, n_start, n_end, n, k, alpha, a, b, c);
        i += group_rows;
    }
}

/// Steps of k ahead that `prepackedRowGroup` prefetches its column group.
const prepacked_prefetch_steps = 32;

fn prepackedRowGroup(comptime encoding: Encoding, comptime N: usize, comptime panel_nr: usize, comptime depth: usize, comptime R: usize, i: usize, n_start: usize, n_end: usize, n: usize, k: usize, alpha: f32, a: []const f32, b: []const u8, c: []f32) void {
    const G = prepacked_columns;
    const W = G / N;
    const V = @Vector(N, f32);
    const E = if (encoding == .f32) f32 else f16;
    const values: []align(1) const E = std.mem.bytesAsSlice(E, b);
    // Sums run per `depth` block of k and fold into C as the panel tiles do.
    var kb: usize = 0;
    while (kb < k) : (kb += depth) {
        const kc: usize = @min(depth, k - kb);
        var g = n_start / G;
        while (g * G < n_end) : (g += 1) {
            const group = values[g * k * G + kb * G ..][0 .. kc * G];
            var acc: [R][W]V = undefined;
            inline for (0..R) |r| inline for (0..W) |w| {
                acc[r][w] = @splat(0);
            };
            var odd: [R][W]V = undefined;
            inline for (0..R) |r| inline for (0..W) |w| {
                odd[r][w] = @splat(0);
            };
            var l: usize = 0;
            while (l + 2 <= kc) : (l += 2) {
                // The group is one contiguous stream per worker; pulling it 32
                // steps of k ahead measured 1.07-1.7x at 1-8 rows (AVX-512).
                inline for (0..2 * G * @sizeOf(E) / 64) |q| @prefetch(@as([*]const u8, @ptrCast(group.ptr)) + (l + prepacked_prefetch_steps) * G * @sizeOf(E) + q * 64, .{ .locality = 3 });
                inline for (0..2) |h| {
                    var bv: [W]V = undefined;
                    inline for (0..W) |w| {
                        const raw: @Vector(N, E) = group[(l + h) * G + w * N ..][0..N].*;
                        bv[w] = if (encoding == .f32) raw else @floatCast(raw);
                    }
                    inline for (0..R) |r| {
                        const av: V = @splat(a[(i + r) * k + kb + l + h]);
                        inline for (0..W) |w| {
                            if (h == 0) acc[r][w] = primitives.mulAdd(V, av, bv[w], acc[r][w]) else odd[r][w] = primitives.mulAdd(V, av, bv[w], odd[r][w]);
                        }
                    }
                }
            }
            if (l < kc) {
                var bv: [W]V = undefined;
                inline for (0..W) |w| {
                    const raw: @Vector(N, E) = group[l * G + w * N ..][0..N].*;
                    bv[w] = if (encoding == .f32) raw else @floatCast(raw);
                }
                inline for (0..R) |r| {
                    const av: V = @splat(a[(i + r) * k + kb + l]);
                    inline for (0..W) |w| acc[r][w] = primitives.mulAdd(V, av, bv[w], acc[r][w]);
                }
            }
            inline for (0..R) |r| inline for (0..W) |w| {
                acc[r][w] += odd[r][w];
            };
            const live = @min(G, n_end - g * G);
            const scale: V = @splat(alpha);
            inline for (0..R) |r| {
                const out = c[(i + r) * n + g * G ..];
                inline for (0..W) |w| {
                    // Fused only where the panel tiles' whole column panel is live.
                    if ((w * N / panel_nr + 1) * panel_nr <= live) {
                        out[w * N ..][0..N].* = primitives.mulAdd(V, acc[r][w], scale, out[w * N ..][0..N].*);
                    } else {
                        const flat: [N]f32 = acc[r][w];
                        for (0..N) |x| {
                            if (w * N + x < live) out[w * N + x] += alpha * flat[x];
                        }
                    }
                }
            }
        }
    }
}

pub fn transBPrepackedTiled(comptime encoding: Encoding, comptime T: type, n_start: usize, n_end: usize, m: usize, n: usize, k: usize, alpha: f32, a: []const f32, b: []const u8, overwrite: bool, c: []f32) void {
    const G = prepacked_columns;
    const NR = T.nr;
    comptime std.debug.assert(G % NR == 0 and T.block_columns % G == 0);
    std.debug.assert(n_start % G == 0);
    if (m < T.mr) {
        if (overwrite) for (0..m) |i| @memset(c[i * n + n_start .. i * n + n_end], 0);
        return prepackedFewRows(encoding, T.lanes, T.nr, T.depth, n_start, n_end, m, n, k, alpha, a, b, c);
    }
    var block: if (encoding == .f32) void else [T.depth * T.block_columns]f32 align(64) = undefined;
    var offsets: [T.block_columns / NR]usize = undefined;
    var kb: usize = 0;
    while (kb < k) : (kb += T.depth) {
        const kc: usize = @min(T.depth, k - kb);
        var jb = n_start;
        while (jb < n_end) : (jb += T.block_columns) {
            const nc: usize = @min(T.block_columns, n_end - jb);
            const panels = (nc + NR - 1) / NR;
            const groups = (nc + G - 1) / G;
            const source: []const f32 = if (encoding == .f32) blk: {
                const values: []align(1) const f32 = std.mem.bytesAsSlice(f32, b);
                for (offsets[0..panels], 0..) |*offset, p| {
                    const j = jb + p * NR;
                    offset.* = (j / G) * k * G + kb * G + j % G;
                }
                break :blk @alignCast(values);
            } else blk: {
                const N = T.lanes;
                for (0..groups) |gi| {
                    const g = jb / G + gi;
                    const from = b[(g * k * G + kb * G) * 2 ..][0 .. kc * G * 2];
                    const to = block[gi * T.depth * G ..][0 .. kc * G];
                    var x: usize = 0;
                    while (x < kc * G) : (x += N) {
                        const halves: *align(1) const [N]f16 = @ptrCast(from[x * 2 ..][0 .. N * 2].ptr);
                        const h: @Vector(N, f16) = halves.*;
                        to[x..][0..N].* = @as(@Vector(N, f32), @floatCast(h));
                    }
                }
                for (offsets[0..panels], 0..) |*offset, p| {
                    const j = p * NR;
                    offset.* = (j / G) * T.depth * G + j % G;
                }
                break :blk &block;
            };
            computeBlock(T, G, source, offsets[0..panels], m, n, k, alpha, a, overwrite and kb == 0, c, kb, kc, jb, nc, null);
        }
    }
}

/// One packed block of B against every `mr`-row tile of A: panel `p`
/// holds `nr` columns starting at `source[offsets[p]]`, `stride` values
/// apart per step of k. A is broadcast straight from its rows, which stay
/// in L1 across the block's panels; a short last tile repeats row `m - 1`
/// and drops those results. Packing A into tiles instead cost 4-25% at
/// 83-368 rows on AVX-512. `first` stores the sums over whatever C holds,
/// for `beta == 0` on the first block of k.
inline fn computeBlock(comptime T: type, comptime stride: usize, source: []const f32, offsets: []const usize, m: usize, n: usize, k: usize, alpha: f32, a: []const f32, first: bool, c: []f32, kb: usize, kc: usize, jb: usize, nc: usize, ahead: ?*Prefetch) void {
    const V = @Vector(T.lanes, f32);
    const NR = T.nr;
    var i: usize = 0;
    while (i < m) : (i += T.mr) {
        const live = @min(T.mr, m - i);
        var a_rows: [T.mr][*]const f32 = undefined;
        inline for (0..T.mr) |r| a_rows[r] = a[@min(i + r, m - 1) * k + kb ..].ptr;
        for (offsets, 0..) |offset, p| {
            if (ahead) |prefetch| prefetch.step();
            const panel = source[offset..];
            var acc: [T.mr][T.panel_vectors]V = undefined;
            inline for (0..T.mr) |r| inline for (0..T.panel_vectors) |v| {
                acc[r][v] = @splat(0);
            };
            for (0..kc) |l| {
                var bv: [T.panel_vectors]V = undefined;
                inline for (0..T.panel_vectors) |v| bv[v] = panel[l * stride + v * T.lanes ..][0..T.lanes].*;
                inline for (0..T.mr) |r| {
                    const av: V = @splat(a_rows[r][l]);
                    inline for (0..T.panel_vectors) |v| acc[r][v] = primitives.mulAdd(V, av, bv[v], acc[r][v]);
                }
            }
            const j = jb + p * NR;
            const cols = @min(NR, jb + nc - j);
            const scale: V = @splat(alpha);
            inline for (0..T.mr) |r| if (r < live) {
                const row = c[(i + r) * n + j ..];
                if (cols == NR) {
                    inline for (0..T.panel_vectors) |v| {
                        const old: V = if (first) @splat(0) else row[v * T.lanes ..][0..T.lanes].*;
                        row[v * T.lanes ..][0..T.lanes].* = primitives.mulAdd(V, acc[r][v], scale, old);
                    }
                } else {
                    const flat: [NR]f32 = @bitCast(acc[r]);
                    for (0..cols) |col| row[col] = (if (first) 0 else row[col]) + alpha * flat[col];
                }
            };
        }
    }
}

/// Software prefetch of one packed block's source bytes, spread evenly over
/// the micro-tiles that compute the previous block.
const Prefetch = struct {
    const line = 64;
    base: [*]const u8 = undefined,
    row_bytes: usize = 0,
    segment: usize = 0,
    rows: usize = 0,
    row: usize = 0,
    offset: usize = 0,
    per_step: usize = 0,

    fn next(comptime encoding: Encoding, comptime T: type, b: []const u8, row_bytes: usize, n_start: usize, n_end: usize, k: usize, kb: usize, jb: usize, steps: usize) Prefetch {
        var next_kb = kb;
        var next_jb = jb + T.block_columns;
        if (next_jb >= n_end) {
            next_kb += T.depth;
            next_jb = n_start;
        }
        if (next_kb >= k or steps == 0) return .{};
        const start = encoding.rowBytes(next_kb) orelse return .{};
        const end = encoding.rowBytes(@min(k, next_kb + T.depth)) orelse row_bytes;
        const count = @min(T.block_columns, n_end - next_jb);
        const segment = end - start;
        const lines = count * ((segment + line - 1) / line);
        return .{
            .base = b.ptr + next_jb * row_bytes + start,
            .row_bytes = row_bytes,
            .segment = segment,
            .rows = count,
            .per_step = (lines + steps - 1) / steps,
        };
    }

    inline fn step(self: *Prefetch) void {
        var left = self.per_step;
        while (left > 0 and self.row < self.rows) : (left -= 1) {
            @prefetch(self.base + self.row * self.row_bytes + self.offset, .{ .locality = 2 });
            self.offset += line;
            if (self.offset >= self.segment) {
                self.offset = 0;
                self.row += 1;
            }
        }
    }
};

/// Decodes rows [0, nc) of `rows` (B rows starting at the block's first
/// column), values [kb, kb + kc), into panels `[panel][l][nr]`; columns
/// [nc, padded) are zero. Full `lanes x lanes` squares are decoded a row
/// vector at a time and transposed in registers.
fn packColumns(comptime encoding: Encoding, comptime T: type, source: []const u8, row_bytes: usize, kb: usize, kc: usize, nc: usize, padded: usize, block: []f32) void {
    const N = T.lanes;
    const V = @Vector(N, f32);
    var col: usize = 0;
    while (col < padded) : (col += N) {
        const panel = block[(col / T.nr) * T.depth * T.nr ..];
        const lane = col % T.nr;
        var l: usize = 0;
        if (col + N <= nc) {
            while (l + N <= kc) : (l += N) {
                var square: [N]V = undefined;
                inline for (0..N) |r| square[r] = decodeVector(encoding, N, source[(col + r) * row_bytes ..][0..row_bytes], kb + l);
                const transposed = transposeSquare(N, square);
                inline for (0..N) |t| panel[(l + t) * T.nr + lane ..][0..N].* = transposed[t];
            }
        }
        for (0..N) |r| {
            if (col + r < nc) {
                const row = source[(col + r) * row_bytes ..][0..row_bytes];
                for (l..kc) |x| panel[x * T.nr + lane + r] = decodeScalar(encoding, row, kb + x);
            } else for (l..kc) |x| {
                panel[x * T.nr + lane + r] = 0;
            }
        }
    }
}

/// `out[i][j] = in[j][i]`: swap off-diagonal blocks at every scale.
fn transposeSquare(comptime N: usize, in: [N]@Vector(N, f32)) [N]@Vector(N, f32) {
    var square = in;
    comptime var h = N / 2;
    inline while (h >= 1) : (h /= 2) {
        const low = comptime blk: {
            var mask: [N]i32 = undefined;
            for (0..N) |j| mask[j] = if (j & h == 0) @intCast(j) else ~@as(i32, @intCast(j - h));
            break :blk mask;
        };
        const high = comptime blk: {
            var mask: [N]i32 = undefined;
            for (0..N) |j| mask[j] = if (j & h == 0) @intCast(j + h) else ~@as(i32, @intCast(j));
            break :blk mask;
        };
        inline for (0..N) |i| if (i & h == 0) {
            const top = square[i];
            const bottom = square[i + h];
            square[i] = @shuffle(f32, top, bottom, low);
            square[i + h] = @shuffle(f32, top, bottom, high);
        };
    }
    return square;
}

fn blockScale(block: []const u8) f32 {
    return @as(f16, @bitCast(std.mem.readInt(u16, block[0..2], .little)));
}

/// Values [l, l + N) of one row; `l` is a multiple of N and N divides 16.
inline fn decodeVector(comptime encoding: Encoding, comptime N: usize, row: []const u8, l: usize) @Vector(N, f32) {
    switch (encoding) {
        .f32 => {
            const values: *align(1) const [N]f32 = @ptrCast(row[l * 4 ..][0 .. N * 4].ptr);
            return values.*;
        },
        .f16 => {
            const values: *align(1) const [N]f16 = @ptrCast(row[l * 2 ..][0 .. N * 2].ptr);
            const half: @Vector(N, f16) = values.*;
            return @floatCast(half);
        },
        .q4_0 => {
            const block = row[l / 32 * 18 ..][0..18];
            const j = l % 32;
            const q: @Vector(N, u8) = block[2 + j % 16 ..][0..N].*;
            const nibbles = if (j < 16) q & @as(@Vector(N, u8), @splat(0x0f)) else q >> @splat(4);
            const centered = @as(@Vector(N, i16), nibbles) - @as(@Vector(N, i16), @splat(8));
            return @as(@Vector(N, f32), @floatFromInt(centered)) * @as(@Vector(N, f32), @splat(blockScale(block)));
        },
        .q8_0 => {
            const block = row[l / 32 * 34 ..][0..34];
            const q: @Vector(N, i8) = @bitCast(block[2 + l % 32 ..][0..N].*);
            return @as(@Vector(N, f32), @floatFromInt(q)) * @as(@Vector(N, f32), @splat(blockScale(block)));
        },
    }
}

fn decodeScalar(comptime encoding: Encoding, row: []const u8, l: usize) f32 {
    return switch (encoding) {
        .f32 => @bitCast(std.mem.readInt(u32, row[l * 4 ..][0..4], .little)),
        .f16 => @as(f16, @bitCast(std.mem.readInt(u16, row[l * 2 ..][0..2], .little))),
        .q4_0 => blk: {
            const block = row[l / 32 * 18 ..][0..18];
            const j = l % 32;
            const byte = block[2 + j % 16];
            const nibble: i32 = if (j < 16) byte & 0x0f else byte >> 4;
            break :blk @as(f32, @floatFromInt(nibble - 8)) * blockScale(block);
        },
        .q8_0 => blk: {
            const block = row[l / 32 * 34 ..][0..34];
            break :blk @as(f32, @floatFromInt(@as(i8, @bitCast(block[2 + l % 32])))) * blockScale(block);
        },
    };
}

test "prepared GEMM tails blocks row partitions and independent double reference" {
    const a = std.testing.allocator;
    for ([_][3]usize{ .{ 1, 1, 1 }, .{ 7, 19, 137 }, .{ 35, 67, 259 }, .{ 64, 256, 512 } }) |s| {
        const m, const n, const k = .{ s[0], s[1], s[2] };
        const x = try a.alloc(f32, m * k);
        defer a.free(x);
        const w = try a.alloc(f32, n * k);
        defer a.free(w);
        const y = try a.alloc(f32, m * n);
        defer a.free(y);
        for (x, 0..) |*v, i| v.* = @as(f32, @floatFromInt(@as(i32, @intCast(i % 31)) - 15)) / 31;
        for (w, 0..) |*v, i| v.* = @as(f32, @floatFromInt(@as(i32, @intCast(i % 37)) - 18)) / 37;
        const p = try Panels.init(a, w, n, k);
        defer p.deinit(a);
        @memset(w, 999); // Panels must own their immutable snapshot.
        @memset(y, std.math.nan(f32));
        rows(p, 0, m / 2, x, y);
        rows(p, m / 2, m, x, y);
        for (0..m) |i| for (0..n) |j| {
            var expected: f64 = 0;
            for (0..k) |l| expected += @as(f64, x[i * k + l]) * (@as(f64, @floatFromInt(@as(i32, @intCast((j * k + l) % 37)) - 18)) / 37);
            try std.testing.expectApproxEqAbs(@as(f32, @floatCast(expected)), y[i * n + j], 2e-5);
        };
    }
}

test "transposed panel GEMM decodes f32 f16 q4_0 q8_0 rows against a double reference" {
    const a = std.testing.allocator;
    for ([_][3]usize{ .{ 1, 1, 32 }, .{ 13, 37, 64 }, .{ 29, 67, 288 }, .{ 50, 130, 544 }, .{ 31, 300, 96 }, .{ 5, 200, 544 }, .{ 3, 70, 320 }, .{ 2, 129, 32 } }) |s| {
        const m, const n, const k = .{ s[0], s[1], s[2] };
        const x = try a.alloc(f32, m * k);
        defer a.free(x);
        for (x, 0..) |*v, i| v.* = @as(f32, @floatFromInt(@as(i32, @intCast(i % 31)) - 15)) / 31;
        const reference = try a.alloc(f32, n * k);
        defer a.free(reference);
        inline for (.{ Encoding.f32, Encoding.f16, Encoding.q4_0, Encoding.q8_0 }) |encoding| {
            const row_bytes = encoding.rowBytes(k).?;
            const bytes = try a.alloc(u8, n * row_bytes);
            defer a.free(bytes);
            for (0..n) |j| {
                const row = bytes[j * row_bytes ..][0..row_bytes];
                for (0..k) |l| {
                    const code: i32 = @intCast((j * 7 + l * 3) % 15);
                    switch (encoding) {
                        .f32 => {
                            const value = @as(f32, @floatFromInt(code - 7)) / 9;
                            std.mem.writeInt(u32, row[l * 4 ..][0..4], @bitCast(value), .little);
                            reference[j * k + l] = value;
                        },
                        .f16 => {
                            const value: f16 = @floatCast(@as(f32, @floatFromInt(code - 7)) / 8);
                            std.mem.writeInt(u16, row[l * 2 ..][0..2], @bitCast(value), .little);
                            reference[j * k + l] = value;
                        },
                        .q4_0, .q8_0 => {
                            const block_bytes: usize = if (encoding == .q4_0) 18 else 34;
                            const block = row[l / 32 * block_bytes ..][0..block_bytes];
                            const scale: f16 = @floatCast(0.125 * @as(f32, @floatFromInt(1 + j % 3)));
                            std.mem.writeInt(u16, block[0..2], @bitCast(scale), .little);
                            const q: i32 = if (encoding == .q4_0) code - 8 else code * 9 - 63;
                            if (encoding == .q4_0) {
                                const index = l % 32;
                                const nibble: u8 = @intCast(q + 8);
                                if (index < 16) block[2 + index] = (block[2 + index] & 0xf0) | nibble else block[2 + index - 16] = (block[2 + index - 16] & 0x0f) | (nibble << 4);
                            } else block[2 + l % 32] = @bitCast(@as(i8, @intCast(q)));
                            reference[j * k + l] = @as(f32, @floatFromInt(q)) * @as(f32, scale);
                        },
                    }
                }
            }
            const y = try a.alloc(f32, m * n);
            defer a.free(y);
            @memset(y, 0.5);
            const split = (n / 2) / panel_tile.nr * panel_tile.nr;
            transBColumns(encoding, 0, split, m, n, k, 2, x, bytes, false, y);
            transBColumns(encoding, split, n, m, n, k, 2, x, bytes, false, y);
            for (0..m) |i| for (0..n) |j| {
                var expected: f64 = 0;
                for (0..k) |l| expected += @as(f64, x[i * k + l]) * reference[j * k + l];
                try std.testing.expectApproxEqAbs(@as(f32, @floatCast(0.5 + 2 * expected)), y[i * n + j], 1e-3);
            };
            // Prepacked column groups give the decoded result exactly: the
            // same products accumulate in the same order. Fewer rows than a
            // tile split each sum over two chains, so they match closely.
            if (prepackedBytes(encoding, n, k)) |packed_len| {
                const prepacked = try a.alignedAlloc(u8, .@"64", packed_len);
                defer a.free(prepacked);
                prepackColumns(encoding, n, k, bytes, prepacked);
                const z = try a.alloc(f32, m * n);
                defer a.free(z);
                @memset(z, 0.5);
                const group_split = (n / 2) / prepacked_columns * prepacked_columns;
                transBPrepacked(encoding, 0, group_split, m, n, k, 2, x, prepacked, false, z);
                transBPrepacked(encoding, group_split, n, m, n, k, 2, x, prepacked, false, z);
                if (m >= panel_tile.mr) {
                    try std.testing.expectEqualSlices(f32, y, z);
                } else for (y, z) |expected, actual| try std.testing.expectApproxEqAbs(expected, actual, 1e-3);
            } else try std.testing.expect(encoding == .q4_0 or encoding == .q8_0);
        }
    }
}
