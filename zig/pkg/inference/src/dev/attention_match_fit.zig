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

//! `gpt attention-match-fit`: fit dumped attention-matching heads with one FP64
//! backend and write the fitted rows, so the CUDA device fit and the host fit
//! can be compared on identical inputs. Each fixture is one donor head as
//! written by `ANTFLY_INFERENCE_ATTENTION_MATCH_FIT_FIXTURE` (with the
//! `_FULL_HEAD` and `_ALL_HEADS` switches): LE f32 [version, rows, dim,
//! train_rows, heldout_rows, scale], keys, values, train and held-out queries.
//!
//! The fit uses the serving policy (`PrepareRequest.fittingOptions`). The
//! output, `<fixture>.<backend>.fit`, is LE: u32 kept rows, u32 dim, then the
//! kept source positions (u64), bias, keys and values (f32).
const std = @import("std");
const build_options = @import("build_options");
const direct = @import("direct.zig");
const engine = @import("../runtime/kv/attention_match_engine.zig");
const checkpoint = @import("../runtime/kv/attention_match_checkpoint.zig");
const solver = @import("../runtime/kv/attention_match.zig");
const host_fit = @import("../runtime/kv/attention_match_host_fit.zig");
const decoder_checkpoint = @import("../execution/decoder_checkpoint.zig");

const Kind = enum { host, cuda };

pub fn run(allocator: std.mem.Allocator, io: std.Io, args: direct.Args) anyerror!void {
    var kind: Kind = if (build_options.enable_cuda) .cuda else .host;
    var fixtures: std.ArrayListUnmanaged([]const u8) = .empty;
    defer fixtures.deinit(allocator);
    var i: usize = 0;
    while (i < args.rest.len) : (i += 1) {
        if (std.mem.eql(u8, args.rest[i], "--backend")) {
            i += 1;
            if (i == args.rest.len) return error.InvalidArguments;
            kind = std.meta.stringToEnum(Kind, args.rest[i]) orelse return error.InvalidArguments;
        } else try fixtures.append(allocator, args.rest[i]);
    }
    if (fixtures.items.len == 0) {
        std.debug.print("attention-match-fit needs at least one fixture\n", .{});
        return error.InvalidArguments;
    }
    switch (kind) {
        .host => {
            if (comptime !host_fit.available) return error.UnsupportedCompactionQueryRoute;
            var fitter: host_fit.Fitter = .{};
            try fitAll(allocator, io, fixtures.items, fitter.backend(), "host");
        },
        .cuda => {
            if (comptime !build_options.enable_cuda) return error.UnsupportedCompactionQueryRoute;
            const Context = @import("../ops/cuda/context.zig").CudaContext;
            const Fitter = @import("../ops/cuda/attention_match_fit.zig").Fitter;
            var context = try Context.initDefault();
            defer context.deinit();
            try context.device_allocations.setLimit(18 * 1024 * 1024 * 1024);
            var fitter = try Fitter.init(allocator, &context, 18 * 1024 * 1024 * 1024);
            defer fitter.deinit();
            // The serving prepare path fits with the cooperative selection.
            fitter.cooperative_enabled = fitter.cooperative_blocks > 0;
            try fitAll(allocator, io, fixtures.items, fitter.backend(), "cuda");
            std.debug.print("CUDA cooperative_launches={d} cooperative_restarts={d}\n", .{ fitter.cooperative_launches, fitter.cooperative_restarts });
        },
    }
}

fn fitAll(allocator: std.mem.Allocator, io: std.Io, fixtures: []const []const u8, backend: solver.Backend, name: []const u8) !void {
    var total_ns: u64 = 0;
    for (fixtures) |path| total_ns += try fitOne(allocator, io, path, backend, name);
    std.debug.print("TOTAL backend={s} heads={d} fit_ms={d:.1}\n", .{ name, fixtures.len, @as(f64, @floatFromInt(total_ns)) / 1e6 });
}

fn fitOne(allocator: std.mem.Allocator, io: std.Io, path: []const u8, backend: solver.Backend, name: []const u8) !u64 {
    const a = std.heap.page_allocator;
    const bytes = try std.Io.Dir.cwd().readFileAlloc(io, path, a, .limited(256 * 1024 * 1024));
    defer a.free(bytes);
    if (bytes.len % 4 != 0 or bytes.len < 24) return error.InvalidFixture;
    const x = try a.alloc(f32, bytes.len / 4);
    defer a.free(x);
    for (x, 0..) |*v, index| {
        v.* = @bitCast(std.mem.readInt(u32, bytes[index * 4 ..][0..4], .little));
        if (!std.math.isFinite(v.*)) return error.InvalidFixture;
    }
    if (x[0] != 1 or x[1] < 2 or x[1] > checkpoint.max_context_tokens or x[2] < 1 or x[2] > 1024 or x[3] < 1 or x[4] < 1) return error.InvalidFixture;
    const n: usize = @intFromFloat(x[1]);
    const d: usize = @intFromFloat(x[2]);
    const qt: usize = @intFromFloat(x[3]);
    const qh: usize = @intFromFloat(x[4]);
    if (x.len != 6 + (2 * n + qt + qh) * d) return error.InvalidFixture;
    const positions = try a.alloc(u64, n);
    defer a.free(positions);
    const ends = try a.alloc(u64, n);
    defer a.free(ends);
    const bias = try a.alloc(f32, n);
    defer a.free(bias);
    @memset(bias, 0);
    const tokens = try a.alloc(u32, n);
    defer a.free(tokens);
    @memset(tokens, 0);
    for (positions, ends, 0..) |*p, *end, row| {
        p.* = row;
        end.* = row + 1;
    }
    const tp = try a.alloc(u64, qt);
    defer a.free(tp);
    const hp = try a.alloc(u64, qh);
    defer a.free(hp);
    for (tp, 0..) |*p, row| p.* = n + row;
    for (hp, 0..) |*p, row| p.* = n + qt + row;
    // Synthetic metadata: one donor head, its consumers' queries pooled.
    const head: checkpoint.Head = .{ .dim = @intCast(d), .positions = positions, .coverage_ends = ends, .bias = bias, .keys = x[6..][0 .. n * d], .values = x[6 + n * d ..][0 .. n * d] };
    const state: checkpoint.State = .{ .identity = .{ .weights = @splat(0), .tokenizer = @splat(0), .template = @splat(0), .layout = @splat(0) }, .logical_length = n, .tokens = tokens, .logits = &.{0}, .layer_donors = &.{0}, .donors = &.{.{ .layer = 0, .heads = &.{head} }} };
    const batches = [_]engine.ReferenceBatch{.{ .consumer_layer = 0, .query_head = 0, .train = x[6 + 2 * n * d ..][0 .. qt * d], .heldout = x[6 + (2 * n + qt) * d ..][0 .. qh * d], .train_positions = tp, .heldout_positions = hp }};
    var stats: engine.Stats = .{};
    var options = decoder_checkpoint.PrepareRequest.fittingOptions();
    options.stats = &stats;
    options.rejected_head_policy = .preserve_original;
    options.max_queries_per_consumer = @max(qt, qh);
    options.max_transient_host_bytes = decoder_checkpoint.PrepareRequest.max_transient_host_bytes;
    options.fit.backend = backend;
    const started = std.Io.Timestamp.now(io, .awake);
    var result = try engine.prepare(a, state, &batches, .{ .query_heads_by_layer = &.{1}, .scales_by_donor = &.{1.0 / @sqrt(@as(f64, @floatFromInt(d)))}, .softcaps_by_donor = &.{0} }, options);
    defer result.deinit();
    const elapsed: u64 = @intCast(started.untilNow(io, .awake).nanoseconds);
    const fitted = result.state.donors[0].heads[0];
    const kept = fitted.positions.len;
    const out_path = try std.fmt.allocPrint(allocator, "{s}.{s}.fit", .{ path, name });
    defer allocator.free(out_path);
    var out: std.ArrayListUnmanaged(u8) = .empty;
    defer out.deinit(allocator);
    var header: [8]u8 = undefined;
    std.mem.writeInt(u32, header[0..4], @intCast(kept), .little);
    std.mem.writeInt(u32, header[4..8], @intCast(d), .little);
    try out.appendSlice(allocator, &header);
    for (fitted.positions) |p| {
        var word: [8]u8 = undefined;
        std.mem.writeInt(u64, &word, p, .little);
        try out.appendSlice(allocator, &word);
    }
    for ([_][]const f32{ fitted.bias, fitted.keys, fitted.values }) |plane| for (plane) |value| {
        var word: [4]u8 = undefined;
        std.mem.writeInt(u32, &word, @bitCast(value), .little);
        try out.appendSlice(allocator, &word);
    };
    try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = out_path, .data = out.items });
    std.debug.print("FIT backend={s} fixture={s} rows={d} dim={d} train={d} heldout={d} kept={d} preserved={d} completed_chunks={d} retention_retries={d} mass={d} output={d} fit_ms={d:.1}\n", .{ name, path, n, d, qt, qh, kept, stats.preserved_heads, stats.completed_chunks, stats.retention_retries, stats.max_head_mass_error, stats.max_head_output_rmse, @as(f64, @floatFromInt(elapsed)) / 1e6 });
    return elapsed;
}
