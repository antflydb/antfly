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

//! `embedding_gemma2 embed --model <dir> [<text>] [--tokens N] [--batch B]
//! [--uniform] [--dimensions D] [--eager] [--compare] [--repeat N]
//! [--backend native|metal|cuda]`: pooled text embeddings of one cohort.
//!
//! The cohort holds `--batch` copies of the text's tokens, cycled to
//! `--tokens` (default: the text's own length); unless `--uniform`, item `i`
//! keeps `N - i * N / (2 * B)` of them, so the cohort carries padding. The
//! forward runs through the model's plans, or eagerly with `--eager`.
//! `--compare` runs both each pass and prints
//! their largest difference and lowest cosine. Prints each pass's time and
//! a hash of the first pass's vectors. `--dump <prefix>` writes the cohort's
//! ids, mask and each arm's first-pass vectors to `<prefix>.<arm>.json`, for
//! a reference implementation to run the same tokens. `--image PATH` or
//! `--audio PATH` embeds one image or clip through the model's media pipeline
//! instead and prints the vector's hash; `--vector-out PATH` writes the first
//! pass's vector as JSON for a reference comparison.

const std = @import("std");
const build_options = @import("build_options");
const direct = @import("direct.zig");
const session_factory = @import("../architectures/session_factory.zig");
const pipeline = @import("../pipelines/embedding_gemma2.zig");

const Arm = enum { planned, eager };

pub fn embed(allocator: std.mem.Allocator, io: std.Io, args: direct.Args) anyerror!void {
    var tokens: ?usize = null;
    var batch: usize = 1;
    var dimensions: usize = 768;
    var uniform = false;
    var eager = false;
    var compare = false;
    var dump: ?[]const u8 = null;
    var image_path: ?[]const u8 = null;
    var audio_path: ?[]const u8 = null;
    var vector_out: ?[]const u8 = null;
    var rest: std.ArrayListUnmanaged([]const u8) = .empty;
    defer rest.deinit(allocator);
    var i: usize = 0;
    while (i < args.rest.len) : (i += 1) {
        const arg = args.rest[i];
        if (std.mem.eql(u8, arg, "--uniform")) {
            uniform = true;
        } else if (std.mem.eql(u8, arg, "--eager")) {
            eager = true;
        } else if (std.mem.eql(u8, arg, "--compare")) {
            compare = true;
        } else if (std.mem.eql(u8, arg, "--image") or std.mem.eql(u8, arg, "--audio") or std.mem.eql(u8, arg, "--vector-out")) {
            i += 1;
            if (i >= args.rest.len) return error.MissingArgument;
            if (std.mem.eql(u8, arg, "--image")) image_path = args.rest[i] else if (std.mem.eql(u8, arg, "--audio")) audio_path = args.rest[i] else vector_out = args.rest[i];
        } else if (std.mem.eql(u8, arg, "--dump")) {
            i += 1;
            if (i >= args.rest.len) return error.MissingArgument;
            dump = args.rest[i];
        } else if (std.mem.eql(u8, arg, "--tokens") or std.mem.eql(u8, arg, "--batch") or std.mem.eql(u8, arg, "--dimensions")) {
            i += 1;
            if (i >= args.rest.len) return error.MissingArgument;
            const value = try std.fmt.parseInt(usize, args.rest[i], 10);
            if (std.mem.eql(u8, arg, "--tokens")) tokens = value else if (std.mem.eql(u8, arg, "--batch")) batch = @max(1, value) else dimensions = value;
        } else try rest.append(allocator, arg);
    }
    const common = try direct.Common.parse(rest.items);
    const text = if (common.positional_count > 0) common.positionals()[0] else "task: search result | query: how do planned forwards replay a recorded segment on the device?";
    // The backends' own session constructors, as the encoder benchmark
    // opens the model (the manifest route does not load it).
    const Open = struct {
        fn metal(a: std.mem.Allocator, dir: []const u8) anyerror!@import("../backends/backends.zig").Session {
            if (comptime build_options.enable_metal) return session_factory.createMetalSession(a, dir);
            return error.MetalNotEnabled;
        }
        fn cuda(a: std.mem.Allocator, dir: []const u8) anyerror!@import("../backends/backends.zig").Session {
            _ = a;
            if (comptime build_options.enable_cuda) return session_factory.createCudaSession(std.heap.c_allocator, dir);
            return error.CudaNotEnabled;
        }
        fn native(a: std.mem.Allocator, dir: []const u8) anyerror!@import("../backends/backends.zig").Session {
            return session_factory.createNativeSession(a, dir);
        }
    };
    const create: *const fn (std.mem.Allocator, []const u8) anyerror!@import("../backends/backends.zig").Session = switch (common.backend) {
        .metal => &Open.metal,
        .cuda => &Open.cuda,
        else => &Open.native,
    };
    const model = try direct.Model.openWith(allocator, io, args.model, common.backend, create);
    defer model.deinit();
    const cfg = session_factory.getEmbeddingGemma2Config(model.session) orelse {
        std.debug.print("embedding_gemma2 embed needs an EmbeddingGemma 2 model\n", .{});
        return error.InvalidArguments;
    };

    if (image_path orelse audio_path) |path| {
        const bytes = try std.Io.Dir.cwd().readFileAlloc(io, path, allocator, .limited(64 * 1024 * 1024));
        defer allocator.free(bytes);
        const part: pipeline.Part = if (image_path != null) .{ .image = bytes } else .{ .audio = .{ .bytes = bytes } };
        const kind = if (image_path != null) "image" else "audio";
        for (0..common.repeat) |pass| {
            const started = std.Io.Clock.awake.now(io);
            const result = try pipeline.embed(allocator, model.session, model.tokenizer(), .{ .content = &.{part} }, .{}, null, .{ .native_call_policy = .in_process, .io = io });
            defer allocator.free(result.vector);
            const ms = direct.elapsedMs(io, started);
            var hasher = std.hash.Wyhash.init(0);
            hasher.update(std.mem.sliceAsBytes(result.vector));
            std.debug.print("embedding_gemma2: pass={d} {s}_ms={d:.3} hash={x:0>16} first={d:.6}\n", .{ pass, kind, ms, hasher.final(), result.vector[0] });
            if (pass == 0) if (vector_out) |out| {
                const json = try std.json.Stringify.valueAlloc(allocator, .{ .vector = result.vector }, .{});
                defer allocator.free(json);
                try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = out, .data = json });
            };
        }
        printPeakMemory();
        return;
    }

    var encoded = try model.tokenizer().encodeForModel(allocator, text, 8193);
    defer encoded.deinit();
    const own = std.mem.indexOfScalar(i32, encoded.attention_mask, 0) orelse encoded.ids.len;
    if (own == 0) return error.EmptyEmbeddingInput;
    const sequence = tokens orelse own;
    if (sequence == 0 or sequence > 8192) return error.InvalidEmbeddingInputLength;
    const ids = try allocator.alloc(i64, batch * sequence);
    defer allocator.free(ids);
    const mask = try allocator.alloc(i64, batch * sequence);
    defer allocator.free(mask);
    @memset(ids, 0);
    @memset(mask, 0);
    var active_total: usize = 0;
    for (0..batch) |item| {
        const length = if (uniform) sequence else @max(1, sequence - item * sequence / (2 * batch));
        active_total += length;
        for (0..length) |at| {
            ids[item * sequence + at] = encoded.ids[at % own];
            mask[item * sequence + at] = 1;
        }
    }

    var cb = try session_factory.getComputeBackend(model.session, allocator);
    defer cb.deinit();
    cb.execution_control = .{ .native_call_policy = .in_process, .io = io };
    const cache = try session_factory.getEmbeddingGemma2PlanCache(model.session);
    std.debug.print("embedding_gemma2: backend={s} load_ms={d:.1} batch={d} sequence={d} active={d} dimensions={d} plans={}\n", .{ @tagName(model.session.backend()), @as(f64, @floatFromInt(model.load_ns)) / std.time.ns_per_ms, batch, sequence, active_total, dimensions, cache != null });

    const arms: []const Arm = if (compare) &.{ .eager, .planned } else if (eager) &.{.eager} else &.{.planned};
    for (0..common.repeat) |pass| {
        var results: [2]?[][]f32 = .{ null, null };
        defer for (results) |maybe| if (maybe) |rows| {
            for (rows) |row| allocator.free(row);
            allocator.free(rows);
        };
        for (arms, 0..) |arm, slot| {
            const started = std.Io.Clock.awake.now(io);
            results[slot] = try run(&cb, allocator, cfg, ids, mask, batch, sequence, dimensions, if (arm == .planned) cache else null, arm);
            const ms = direct.elapsedMs(io, started);
            const rows = results[slot].?;
            var hasher = std.hash.Wyhash.init(0);
            for (rows) |row| hasher.update(std.mem.sliceAsBytes(row));
            std.debug.print("embedding_gemma2: pass={d} arm={s} embed_ms={d:.3} hash={x:0>16}\n", .{ pass, @tagName(arm), ms, hasher.final() });
            if (pass == 0) if (dump) |path| try writeDump(allocator, io, path, @tagName(arm), ids, mask, batch, sequence, rows);
        }
        if (compare) {
            var worst: f32 = 0;
            var lowest: f64 = 1;
            for (results[0].?, results[1].?) |x, y| {
                var dot: f64 = 0;
                var xx: f64 = 0;
                var yy: f64 = 0;
                for (x, y) |a, b| {
                    worst = @max(worst, @abs(a - b));
                    dot += @as(f64, a) * b;
                    xx += @as(f64, a) * a;
                    yy += @as(f64, b) * b;
                }
                lowest = @min(lowest, dot / @sqrt(xx * yy));
            }
            std.debug.print("embedding_gemma2: pass={d} max_abs_diff={e} min_cosine={d:.8}\n", .{ pass, worst, lowest });
        }
    }
    printPeakMemory();
}

fn run(cb: *const @import("../ops/ops.zig").ComputeBackend, allocator: std.mem.Allocator, cfg: @import("../architectures/embedding_gemma2.zig").Config, ids: []const i64, mask: []const i64, batch: usize, sequence: usize, dimensions: usize, cache: ?*@import("../plan/root.zig").Cache, arm: Arm) ![][]f32 {
    _ = arm;
    return pipeline.preparedTextsPlanned(cb, allocator, cfg, ids, mask, batch, sequence, dimensions, cache);
}

fn printPeakMemory() void {
    const usage = std.posix.getrusage(std.posix.rusage.SELF);
    const bytes: u64 = @intCast(if (@import("builtin").os.tag == .macos) usage.maxrss else usage.maxrss * 1024);
    std.debug.print("embedding_gemma2: peak_rss_mib={d}\n", .{bytes / (1024 * 1024)});
}

fn writeDump(allocator: std.mem.Allocator, io: std.Io, prefix: []const u8, arm: []const u8, ids: []const i64, mask: []const i64, batch: usize, sequence: usize, vectors: []const []f32) !void {
    const json = try std.json.Stringify.valueAlloc(allocator, .{ .batch = batch, .sequence = sequence, .ids = ids, .mask = mask, .vectors = vectors }, .{});
    defer allocator.free(json);
    const path = try std.fmt.allocPrint(allocator, "{s}.{s}.json", .{ prefix, arm });
    defer allocator.free(path);
    try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = path, .data = json });
}
