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

//! Metal numerical check of rendered attention descriptions. Writes
//! `rendered.metal` / `rendered.cu` (every description in
//! `attention_tests.rendered`) and, per Metal case, random inputs with the
//! F64 `reference` and `runScalar` outputs under `data/`, plus
//! `data/manifest.txt` (name, stage and merge buffer orders, grids, threads,
//! shared bytes, output element). `run.swift` dispatches the kernels and
//! prints max |gpu - f64| per case. `run.sh` drives both; it writes into the
//! directory it is given (default: the inference package's .zig-cache).

const std = @import("std");
const t = @import("tests");
const attention = t.attention;
const gpu = t.gpu;

const Case = struct {
    batch: u32 = 2,
    tq: u32 = 77,
    tk: u32 = 77,
    heads: u32 = 4,
    causal: bool = false,
    q_offset: u32 = 0,
    window: u32 = 0,
    relative_max: u32 = 0,
    padded: u32 = 0,
    lengths: ?[]const u32 = null,
    segment_every: u32 = 0,
    scale: f32 = 0.17,
    head_dim: u32 = 0,
    bias_present: bool = true,
};

fn bytesOf(comptime e: attention.Element, alloc: std.mem.Allocator, x: []const f32) ![]u8 {
    switch (e) {
        .f32 => return alloc.dupe(u8, std.mem.sliceAsBytes(x)),
        .f16 => {
            const h = try alloc.alloc(f16, x.len);
            for (h, x) |*a, b| a.* = @floatCast(b);
            return std.mem.sliceAsBytes(h);
        },
        .bf16 => {
            const h = try alloc.alloc(u16, x.len);
            for (h, x) |*a, b| a.* = @intCast(@as(u32, @bitCast(attention.roundTo(.bf16, b))) >> 16);
            return std.mem.sliceAsBytes(h);
        },
    }
}

/// F64 agreement bound by the coarsest rounding point of the description.
fn tolerance(comptime att: attention.Attention) f32 {
    const s = att.storage;
    if (s.operand == .bf16 or s.probabilities == .bf16 or s.out == .bf16 or s.q == .bf16) return 2e-2;
    if (s.operand == .f16 or s.probabilities == .f16 or s.out == .f16 or s.q == .f16) return 4e-3;
    return 2e-5;
}

fn emit(comptime att: attention.Attention, c: Case, io: std.Io, dir: std.Io.Dir, alloc: std.mem.Allocator, manifest: *std.ArrayList(u8)) !void {
    var prng = std.Random.DefaultPrng.init(0xabc ^ att.head_dim);
    const rng = prng.random();
    const d: u32 = if (att.head_dim == 0) c.head_dim else att.head_dim;
    const kvh = c.heads / att.kv_group;
    const q = try alloc.alloc(f32, c.batch * c.tq * c.heads * d);
    const k = try alloc.alloc(f32, c.batch * c.tk * kvh * d);
    const v = try alloc.alloc(f32, k.len);
    for (q) |*x| x.* = attention.roundTo(att.storage.q, rng.float(f32) * 2 - 1);
    for (k) |*x| x.* = attention.roundTo(att.storage.k, rng.float(f32) * 2 - 1);
    for (v) |*x| x.* = attention.roundTo(att.storage.v, rng.float(f32) * 2 - 1);
    const mask = try alloc.alloc(i64, c.batch * c.tk);
    for (0..c.batch) |b| for (0..c.tk) |j| {
        mask[b * c.tk + j] = if (j + c.padded * (b + 1) >= c.tk) 0 else 1;
    };
    const segments = try alloc.alloc(u32, c.batch * @max(c.tq, c.tk));
    for (segments, 0..) |*s, n| s.* = if (c.segment_every == 0) 0 else @intCast((n % c.tk) / c.segment_every);
    var starts: [9]u32 = undefined;
    if (c.lengths) |ls| {
        starts[0] = 0;
        for (ls, 0..) |l, b| starts[b + 1] = starts[b] + l;
    }
    const bias_len: usize = switch (att.bias) {
        .none => 1,
        .additive => c.batch * c.heads * c.tq * c.tk,
        .relative => c.heads * (2 * c.relative_max + 1),
    };
    const bias = try alloc.alloc(f32, bias_len);
    for (bias) |*x| x.* = rng.float(f32) * 2 - 1;
    const want = try alloc.alloc(f32, q.len);
    @memset(want, 0);
    const cpu = try alloc.alloc(f32, q.len);
    @memset(cpu, 0);
    var args: attention.Args = .{ .q = q, .k = k, .v = v, .out = want, .tq = c.tq, .tk = c.tk, .heads = c.heads, .ld_q = c.heads * d, .ld_k = kvh * d, .ld_v = kvh * d, .ld_o = c.heads * d, .scale = c.scale, .causal = c.causal, .q_offset = c.q_offset, .batch = c.batch, .key_mask = mask, .segments = segments, .seq_starts = if (c.lengths != null) starts[0 .. c.batch + 1] else null, .bias = bias, .bias_strides = .{ c.heads * c.tq * c.tk, c.tq * c.tk, c.tk, 1 }, .relative_max = c.relative_max, .window = c.window, .head_dim = d, .bias_present = c.bias_present };
    try attention.reference(att, args);
    args.out = cpu;
    attention.runScalar(att, args);
    var p: attention.Params = .{ .batch = c.batch, .tq = c.tq, .tk = c.tk, .heads = c.heads, .ld_q = c.heads * d, .ld_k = kvh * d, .ld_v = kvh * d, .ld_o = c.heads * d, .causal = @intFromBool(c.causal), .q_offset = c.q_offset, .window = c.window, .relative_max = c.relative_max, .bias_batch = c.heads * c.tq * c.tk, .bias_head = c.tq * c.tk, .bias_query = c.tk, .bias_key = 1, .splits = 1, .head_dim = d, .bias_present = @intFromBool(c.bias_present), .scale = c.scale };
    p.splits = attention.splitCount(att, c.tk);
    const L = attention.launch(att, p);
    const name = att.name;
    const W = struct {
        fn f(io2: std.Io, dir2: std.Io.Dir, n: []const u8, suffix: []const u8, data: []const u8) !void {
            var buf: [256]u8 = undefined;
            try dir2.writeFile(io2, .{ .sub_path = try std.fmt.bufPrint(&buf, "data/{s}.{s}", .{ n, suffix }), .data = data });
        }
    };
    try W.f(io, dir, name, "q", try bytesOf(att.storage.q, alloc, q));
    try W.f(io, dir, name, "k", try bytesOf(att.storage.k, alloc, k));
    try W.f(io, dir, name, "v", try bytesOf(att.storage.v, alloc, v));
    try W.f(io, dir, name, "mask", std.mem.sliceAsBytes(mask));
    try W.f(io, dir, name, "segments", std.mem.sliceAsBytes(segments));
    try W.f(io, dir, name, "seq_starts", std.mem.sliceAsBytes(starts[0..9]));
    try W.f(io, dir, name, "bias", std.mem.sliceAsBytes(bias));
    try W.f(io, dir, name, "params", std.mem.asBytes(&p));
    try W.f(io, dir, name, "want", std.mem.sliceAsBytes(want));
    try W.f(io, dir, name, "cpu", std.mem.sliceAsBytes(cpu));
    comptime var stage: []const u8 = "q,k,v," ++ (if (att.split != null) "partials" else "out");
    if (att.mask.key_padding != null) stage = stage ++ ",mask";
    if (att.mask.segments) stage = stage ++ ",segments";
    if (att.mask.ragged) stage = stage ++ ",seq_starts";
    if (att.bias != .none) stage = stage ++ ",bias";
    const merge: []const u8 = if (att.split != null) (if (att.mask.ragged) "partials,out,seq_starts" else "partials,out") else "";
    const out_bytes: usize = q.len * @as(usize, if (att.storage.out == .f32) 4 else 2);
    const ml = attention.mergeLaunch(p);
    var line: [1024]u8 = undefined;
    try manifest.appendSlice(alloc, try std.fmt.bufPrint(&line, "{s} {s} {s} {d} {d} {d} {d} {d} {d} {d} {d} {d} {d} {d} {s} {e}\n", .{ name, stage, if (merge.len == 0) "-" else merge, L.grid[0], L.grid[1], L.grid[2], L.threads, L.shared_bytes, out_bytes, attention.partialFloats(att, p) * 4, ml.grid[0], ml.grid[1], ml.grid[2], q.len, @tagName(att.storage.out), tolerance(att) }));
}

fn emitSoftmax(comptime sm: attention.ScoreSoftmax, batch: u32, heads: u32, width: u32, window: u32, io: std.Io, dir: std.Io.Dir, alloc: std.mem.Allocator, manifest: *std.ArrayList(u8)) !void {
    var prng = std.Random.DefaultPrng.init(0x50f7);
    const rng = prng.random();
    const n = batch * heads * width * width;
    const scores = try alloc.alloc(f32, n);
    for (scores) |*x| x.* = attention.roundTo(sm.input, rng.float(f32) * 12 - 6);
    const mask = try alloc.alloc(i64, batch * width);
    for (mask, 0..) |*m, i| m.* = if (i % width >= width - 5 * (i / width + 1)) 0 else 1;
    const want = try alloc.alloc(f32, n);
    const cpu = try alloc.alloc(f32, n);
    const args: attention.ScoreSoftmaxArgs = .{ .scores = scores, .out = want, .batch = batch, .heads = heads, .rows = width, .width = width, .mask = mask, .window = window };
    attention.scoreSoftmaxReference(sm, args);
    var low = args;
    low.out = cpu;
    attention.scoreSoftmaxRun(sm, low);
    const p: attention.ScoreSoftmaxParams = .{ .batch = batch, .heads = heads, .rows = width, .width = width, .window = window };
    const L = attention.scoreSoftmaxLaunch(sm, p);
    var buf: [256]u8 = undefined;
    try dir.writeFile(io, .{ .sub_path = try std.fmt.bufPrint(&buf, "data/{s}.scores", .{sm.name}), .data = try bytesOf(sm.input, alloc, scores) });
    try dir.writeFile(io, .{ .sub_path = try std.fmt.bufPrint(&buf, "data/{s}.mask", .{sm.name}), .data = std.mem.sliceAsBytes(mask) });
    try dir.writeFile(io, .{ .sub_path = try std.fmt.bufPrint(&buf, "data/{s}.params", .{sm.name}), .data = std.mem.asBytes(&p) });
    try dir.writeFile(io, .{ .sub_path = try std.fmt.bufPrint(&buf, "data/{s}.want", .{sm.name}), .data = std.mem.sliceAsBytes(want) });
    try dir.writeFile(io, .{ .sub_path = try std.fmt.bufPrint(&buf, "data/{s}.cpu", .{sm.name}), .data = std.mem.sliceAsBytes(cpu) });
    const stage = if (sm.key_padding != null) "out,scores,mask" else "out,scores";
    var line: [512]u8 = undefined;
    try manifest.appendSlice(alloc, try std.fmt.bufPrint(&line, "{s} {s} - {d} {d} {d} {d} 0 {d} 0 1 1 1 {d} f32 {e}\n", .{ sm.name, stage, L.grid[0], L.grid[1], L.grid[2], L.threads, n * 4, n, @as(f32, 2e-6) }));
}

/// Score softmax descriptions the check renders and runs.
const softmaxes = [_]attention.ScoreSoftmax{
    .{ .name = "antfly_tile_score_softmax_warp32_f32", .key_padding = .i64, .query_padding = true, .window = true },
    .{ .name = "antfly_tile_score_softmax_block1024_f32", .threads = 1024 },
};

pub fn main(init: std.process.Init) !void {
    const io = init.io;
    const alloc = std.heap.page_allocator;
    const dir = std.Io.Dir.cwd();
    inline for (.{ .metal, .cuda }) |lang| {
        comptime var src: []const u8 = "";
        inline for (comptime std.meta.declarations(t.rendered)) |decl| {
            const att = @field(t.rendered, decl);
            if (comptime lang == .metal and att.schedule == .matrix_tile and (att.schedule.matrix_tile.accumulate != .shared or attention.matrixShared(att).total > 32768)) continue;
            src = src ++ comptime gpu.renderSource(att, lang) ++ "\n";
        }
        inline for (softmaxes) |sm| src = src ++ comptime gpu.renderScoreSoftmax(sm, lang) ++ "\n";
        try dir.writeFile(io, .{ .sub_path = if (lang == .metal) "rendered.metal" else "rendered.cu", .data = src });
    }
    try dir.createDirPath(io, "data");
    var manifest: std.ArrayList(u8) = .empty;
    const R = t.rendered;
    try emit(R.thread_per_output, .{ .padded = 7 }, io, dir, alloc, &manifest);
    try emit(R.warp_split, .{ .tq = 40, .tk = 600, .heads = 8, .causal = true, .q_offset = 560, .window = 300 }, io, dir, alloc, &manifest);
    try emit(R.row_window, .{ .tq = 300, .tk = 300, .padded = 20, .window = 50 }, io, dir, alloc, &manifest);
    try emit(R.row_exact, .{ .tq = 256, .tk = 256 }, io, dir, alloc, &manifest);
    try emit(R.row_ragged, .{ .batch = 3, .tq = 90, .tk = 90, .lengths = &.{ 90, 41, 9 }, .segment_every = 17, .relative_max = 8 }, io, dir, alloc, &manifest);
    try emit(R.matrix_f16_small, .{ .tq = 133, .tk = 160, .padded = 11, .causal = true, .q_offset = 20 }, io, dir, alloc, &manifest);
    try emit(R.row_block_dot, .{ .tq = 200, .tk = 200, .head_dim = 72, .causal = true, .padded = 9 }, io, dir, alloc, &manifest);
    try emit(R.query_tile, .{ .tq = 256, .tk = 256, .heads = 3 }, io, dir, alloc, &manifest);
    try emit(R.row_tails, .{ .tq = 90, .tk = 90, .head_dim = 200, .bias_present = false }, io, dir, alloc, &manifest);
    try emitSoftmax(softmaxes[0], 2, 3, 300, 40, io, dir, alloc, &manifest);
    try emitSoftmax(softmaxes[1], 1, 4, 2500, 0, io, dir, alloc, &manifest);
    try dir.writeFile(io, .{ .sub_path = "data/manifest.txt", .data = manifest.items });
}
