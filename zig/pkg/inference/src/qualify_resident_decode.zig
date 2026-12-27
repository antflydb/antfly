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

//! Local CUDA qualification. Benchmarks use the resident streaming pipeline.
//! Study mode replays exact model-generated token IDs and a separate
//! teacher-forced reconstruction, exporting only the requested global visits.
const std = @import("std");
const Q = @import("architectures/qwen4_session.zig");
const I = @import("architectures/inkling2_session.zig");
const M = @import("models/manifest.zig");
const G = @import("pipelines/generation.zig");
const matching = @import("ops/cuda/attention_match_pairs.zig");
const Ctx = @import("ops/cuda/context.zig").CudaContext;
const Buffer = @import("ops/cuda/buffer.zig").DeviceBuffer;
const HF = @import("inference_hf_tokenizer").HfTokenizer;
extern "c" fn getchar() c_int;
extern "c" fn setenv([*:0]const u8, [*:0]const u8, c_int) c_int;
const modes = [_][:0]const u8{ "0", "auto", "pairs", "fp8", "snapkv" };
fn mode(value: [:0]const u8) !void {
    if (setenv("ANTFLY_INFERENCE_RESIDENT_ATTENTION_MATCH", value, 1) != 0) return error.SetEnvFailed;
}
const Times = struct {
    io: std.Io,
    first: i96 = 0,
    last: i96 = 0,
    pieces: usize = 0,
    fn tick(raw: *anyopaque, _: []const u8) bool {
        const t: *Times = @ptrCast(@alignCast(raw));
        const now = std.Io.Clock.awake.now(t.io).nanoseconds;
        if (t.pieces == 0) t.first = now;
        t.last = now;
        t.pieces += 1;
        return true;
    }
};
const Sink = struct {
    io: std.Io,
    a: std.mem.Allocator,
    dir: []const u8,
    phase: []const u8,
    fn write(self: Sink, name: []const u8, data: []const u8) !void {
        const path = try std.fs.path.join(self.a, &.{ self.dir, name });
        defer self.a.free(path);
        try std.Io.Dir.cwd().writeFile(self.io, .{ .sub_path = path, .data = data });
    }
    fn record(raw: *anyopaque, ctx: *Ctx, slot: u32, q: Buffer, kv: matching.Planes, rel: Buffer, sinks: Buffer) !void {
        const s: *Sink = @ptrCast(@alignCast(raw));
        for ([_]Buffer{ q, kv.key, kv.value, rel, sinks }, [_][]const u8{ "q", "k", "v", "rel", "sink" }) |buf, k| {
            if (buf.len == 0) continue;
            const host = try s.a.alloc(u8, buf.len);
            defer s.a.free(host);
            try buf.copyToHost(ctx, host);
            try ctx.synchronize();
            const name = try std.fmt.allocPrint(s.a, "{s}-{d}-{s}.bin", .{ s.phase, slot, k });
            defer s.a.free(name);
            try s.write(name, host);
        }
    }
};
fn initReplay(comptime Model: type, p: *Model.Pipeline, ids: []const i32, probe: matching.Probe) !void {
    const replacement = try p.allocator.dupe(i32, ids);
    if (Model == Q) {
        p.allocator.free(p.ids);
        p.ids = replacement;
        p.layout = try @TypeOf(p.layout).init(@intCast(ids.len), @intCast(ids.len + 1));
        p.match_plan = try matching.Plan.forProbe(.grouped_f16_d256, ids.len, p.layout.capacity, probe);
    } else {
        p.allocator.free(p.prompt.suffix);
        p.prompt.suffix = replacement;
        p.context_tokens = @intCast(ids.len + 2);
        p.history_probe = probe;
    }
}
const BatchCase = struct {
    pipe: Q.Pipeline,
    reference: []const i32,
    result: anyerror!usize = error.IncompleteDecodeStep,

    fn check(self: *BatchCase) void {
        self.result = self.compare();
    }
    fn compare(self: *BatchCase) !usize {
        var out = try self.pipe.generate(&.{}, .{});
        defer out.deinit();
        const ids = out.token_ids orelse return error.MissingTokenHistory;
        if (!std.mem.eql(i32, ids, self.reference)) {
            const at = std.mem.indexOfDiff(i32, ids, self.reference) orelse @min(ids.len, self.reference.len);
            std.debug.print("batch token mismatch at {d}, expected {any}, got {any}\n", .{ at, self.reference[at..@min(at + 4, self.reference.len)], ids[at..@min(at + 4, ids.len)] });
            return error.BatchDecodeMismatch;
        }
        return ids.len;
    }
};

fn verifyBatch(init: std.process.Init, session: anytype, tok: anytype, prompt: []const u8, config: G.GenerationConfig, lanes: usize, per_lane: bool) !void {
    if (lanes < 2 or lanes > Q.max_active_requests) return error.InvalidArguments;
    const temp = init.arena.allocator();
    var cases: [Q.max_active_requests]BatchCase = undefined;
    var initialized: usize = 0;
    defer for (cases[0..initialized]) |*row| row.pipe.deinit();
    const trimmed = std.mem.trimEnd(u8, prompt, "\r\n");
    // A fixture with one paragraph per lane can reproduce heterogeneous serving requests.
    var paragraphs = std.mem.splitSequence(u8, trimmed, "\n\n");
    if (per_lane and std.mem.count(u8, trimmed, "\n\n") != lanes - 1) return error.InvalidArguments;
    for (cases[0..lanes], 0..) |*row, i| {
        const text = if (per_lane) paragraphs.next().? else try std.fmt.allocPrint(temp, "{s} (Variant {d})", .{ trimmed, i });
        const messages = [_]G.Message{.{ .role = "user", .content = text }};
        row.* = .{ .pipe = try Q.Pipeline.init(init.gpa, Q.Runtime.fromSession(session).?, session, tok, .{ .io = init.io }, &messages, config, null), .reference = &.{} };
        initialized += 1;
        var out = try row.pipe.generate(&.{}, .{});
        defer out.deinit();
        row.reference = try temp.dupe(i32, out.token_ids orelse return error.MissingTokenHistory);
    }
    var group: std.Io.Group = .init;
    defer group.cancel(init.io);
    const start = std.Io.Clock.awake.now(init.io).nanoseconds;
    for (cases[0..lanes]) |*row| try group.concurrent(init.io, BatchCase.check, .{row});
    try group.await(init.io);
    const elapsed = std.Io.Clock.awake.now(init.io).nanoseconds - start;
    var tokens: usize = 0;
    for (cases[0..lanes]) |row| tokens += try row.result;
    std.debug.print("BATCH lanes={d} matched_tokens={d} elapsed_ms={d}\n", .{ lanes, tokens, @divTrunc(elapsed, std.time.ns_per_ms) });
}

pub fn main(init: std.process.Init) !void {
    const args = try init.minimal.args.toSlice(init.arena.allocator());
    const paced = args.len == 8 and std.mem.eql(u8, args[1], "bench") and std.mem.eql(u8, args[7], "--paced-pair");
    const per_lane = args.len == 9 and std.mem.eql(u8, args[8], "--per-lane");
    const batch_dtype = (args.len == 8 or per_lane) and std.mem.eql(u8, args[1], "batch") and (std.mem.eql(u8, args[7], "f16") or std.mem.eql(u8, args[7], "fp8"));
    if ((args.len != 7 and !paced and !batch_dtype) or !(std.mem.eql(u8, args[1], "lookup") or std.mem.eql(u8, args[1], "bench") or std.mem.eql(u8, args[1], "study") or std.mem.eql(u8, args[1], "cache") or std.mem.eql(u8, args[1], "batch"))) {
        std.debug.print("usage: qualify-resident-decode lookup|bench|study qwen4|inkling2-mini MODEL_DIR PROMPT_FILE OUTPUT_TOKENS SAMPLES|TRACE_DIR [--paced-pair]\n", .{});
        std.debug.print("       qualify-resident-decode cache qwen4 MODEL_DIR PROMPT_FILE OUTPUT_TOKENS f16|fp8\n", .{});
        std.debug.print("       qualify-resident-decode batch qwen4 MODEL_DIR PROMPT_FILE OUTPUT_TOKENS LANES [f16|fp8 [--per-lane]]\n", .{});
        return error.InvalidArguments;
    }
    if (std.mem.eql(u8, args[2], "qwen4")) try run(Q, init, args) else if (std.mem.eql(u8, args[2], "inkling2-mini")) try run(I, init, args) else return error.InvalidArguments;
}
fn run(comptime Model: type, init: std.process.Init, args: []const [:0]const u8) !void {
    const a = init.gpa;
    const temp = init.arena.allocator();
    var m = try M.loadFromDir(a, args[3]);
    defer m.deinit();
    const tokenizer_file = m.tokenizer_json_path orelse return error.MissingTokenizer;
    const hf = try HF.loadFromDir(a, std.Io.Dir.cwd(), init.io, tokenizer_file);
    const tok = hf.tokenizer();
    defer tok.vtable.deinit(tok.ptr);
    var resolved = m;
    if (Model == I) {
        resolved.config_path = try std.fs.path.join(temp, &.{ args[3], "config.json" });
        resolved.inkling2_shard_path = try std.fs.path.join(temp, &.{ args[3], "model-00001-of-00001.safetensors" });
        if (!std.mem.eql(u8, args[1], "lookup"))
            resolved.inkling2_draft_path = try std.fs.path.join(temp, &.{ args[3], "mtp.safetensors" });
    }
    const session = try Model.Runtime.load(a, &resolved);
    defer session.close();
    const resident = Model.Runtime.fromSession(session).?;
    const prompt = try std.Io.Dir.cwd().readFileAlloc(init.io, args[4], temp, .limited(1 << 20));
    const messages = [_]G.Message{.{ .role = "user", .content = prompt }};
    var config: G.GenerationConfig = .{ .max_tokens = try std.fmt.parseInt(i32, args[5], 10), .temperature = 0 };
    if (std.mem.eql(u8, args[1], "lookup")) {
        try mode("0");
        config.enable_thinking = false;
        const repeats = try std.fmt.parseInt(usize, args[6], 10);
        if (repeats == 0 or config.max_tokens < 3) return error.InvalidArguments;
        const Stream = struct {
            times: Times,
            bytes: std.ArrayList(u8) = .empty,
            allocator: std.mem.Allocator,
            fn tick(raw: *anyopaque, piece: []const u8) bool {
                const stream: *@This() = @ptrCast(@alignCast(raw));
                stream.bytes.appendSlice(stream.allocator, piece) catch return false;
                return Times.tick(&stream.times, piece);
            }
        };
        var reference: ?G.GenerationResult = null;
        defer if (reference) |*result| result.deinit();
        var streamed: []const u8 = &.{};
        defer a.free(streamed);
        var mismatch = false;
        for (0..repeats) |sample| {
            for ([_]u32{ 0, 2, 4, 8, 4 }, 0..) |k, arm| {
                config.prompt_lookup = k > 0;
                config.speculative_k = if (k == 0) 4 else k;
                config.speculation_policy = if (arm == 4) .auto else .force;
                var pipe = try Model.Pipeline.init(a, resident, session, tok, .{}, &messages, config, null);
                defer pipe.deinit();
                var stream: Stream = .{ .times = .{ .io = init.io }, .allocator = a };
                defer stream.bytes.deinit(a);
                const start = std.Io.Clock.awake.now(init.io).nanoseconds;
                var out = try pipe.generateStreaming(&messages, config, &stream, Stream.tick);
                var owned = true;
                defer if (owned) out.deinit();
                const elapsed = std.Io.Clock.awake.now(init.io).nanoseconds - start;
                const ids = out.token_ids orelse return error.MissingTokenHistory;
                if (reference == null) {
                    streamed = try stream.bytes.toOwnedSlice(a);
                    reference = out;
                    owned = false;
                }
                const expected = reference.?;
                const diff = std.mem.indexOfDiff(i32, expected.token_ids.?, ids);
                const parity = diff == null and expected.tokens_used == out.tokens_used and
                    std.mem.eql(u8, out.finish_reason, expected.finish_reason) and std.mem.eql(u8, out.text, expected.text) and
                    (!owned or std.mem.eql(u8, streamed, stream.bytes.items));
                mismatch = mismatch or !parity;
                const stats = out.speculative orelse G.SpeculativeDecodeStats{};
                if (k > 0 and (!std.mem.eql(u8, stats.draft_source, "prompt_lookup") or stats.mtp_enabled or stats.device_verification_passes != stats.rounds))
                    return error.InvalidSpeculativeState;
                if (config.prompt_lookup and config.speculation_policy == .force and stats.device_verification_passes == 0)
                    return error.MissingForcedVerification;
                std.debug.print("LOOKUP sample={d} k={d} policy={s} tokens={d} ms={d} decode_ms={d} passes={d} drafted={d} matched={d} accepted={d} reason={s} parity={} first_diff={?d}\n", .{
                    sample,                           k,                    config.speculation_policy.name(), ids.len,               @divTrunc(elapsed, std.time.ns_per_ms), out.timing_ms.?.decode,
                    stats.device_verification_passes, stats.drafted_tokens, stats.matched_draft_tokens,       stats.accepted_tokens, stats.fallback_reason orelse "none",    parity,
                    diff,
                });
            }
        }
        if (mismatch) return error.BatchDecodeMismatch;
        return;
    }
    if (std.mem.eql(u8, args[1], "batch")) {
        if (Model != Q) return error.InvalidArguments;
        config.cache_dtype = if (args.len >= 8) args[7] else "fp8";
        config.reasoning_effort = .{ .string = "off" };
        return verifyBatch(init, session, tok, prompt, config, try std.fmt.parseInt(usize, args[6], 10), args.len == 9);
    }
    if (std.mem.eql(u8, args[1], "cache")) {
        if (Model != Q) return error.InvalidArguments;
        config.cache_dtype = args[6];
        var pipe = try Model.Pipeline.init(a, resident, session, tok, .{}, &messages, config, null);
        defer pipe.deinit();
        var t: Times = .{ .io = init.io };
        const start = std.Io.Clock.awake.now(init.io).nanoseconds;
        var out = try pipe.generateStreaming(&messages, config, &t, Times.tick);
        defer out.deinit();
        const first_ms: ?i96 = if (t.pieces == 0) null else @divTrunc(t.first - start, std.time.ns_per_ms);
        std.debug.print("CACHE dtype={s} prompt={d} output={d} first_ms={?d} elapsed_ms={d} state_bytes={d} token_ids={any} text={s}\n", .{ args[6], out.prompt_tokens, out.tokens_used, first_ms, @divTrunc(std.Io.Clock.awake.now(init.io).nanoseconds - start, std.time.ns_per_ms), pipe.layout.state, out.token_ids.?, out.text });
        return;
    }
    if (config.max_tokens < 2) return error.InvalidArguments;
    if (std.mem.eql(u8, args[1], "bench")) {
        const repeats = try std.fmt.parseInt(usize, args[6], 10);
        const paired = args.len == 8;
        const compared: []const [:0]const u8 = if (paired) &.{ "0", "snapkv" } else &modes;
        for (0..repeats + 1) |i| for (0..compared.len) |j| {
            const name = compared[(i + j) % compared.len];
            if (paired) {
                // Let an external GPU occupancy sampler release each request before timing.
                std.debug.print("READY sample={d} mode={s}\n", .{ i, name });
                const permit = getchar();
                if (permit == 'q') return;
                if (permit != '\n') return error.MissingBenchmarkPermit;
            }
            try mode(name);
            var pipe = try Model.Pipeline.init(a, resident, session, tok, .{}, &messages, config, null);
            defer pipe.deinit();
            var t: Times = .{ .io = init.io };
            const start = std.Io.Clock.awake.now(init.io).nanoseconds;
            var out = try pipe.generateStreaming(&messages, config, &t, Times.tick);
            defer out.deinit();
            if (out.tokens_used != config.max_tokens) return error.IncompleteDecodeBudget;
            if (t.pieces < 2 or t.pieces != out.tokens_used) return error.InsufficientStreamEvents;
            std.debug.print("BENCH sample={d} mode={s} prompt={d} tokens={d} pieces={d} start_ns={d} end_ns={d} first_ns={d} decode_ns={d} token_hash={x}\n", .{ i, name, out.prompt_tokens, out.tokens_used, t.pieces, start, t.last, t.first - start, t.last - t.first, std.hash.Wyhash.hash(0, std.mem.sliceAsBytes(out.token_ids.?)) });
        };
        return;
    }
    try mode("0");
    if (Model == I) {
        // The native Inkling chat template renders thinking=true at effort 0.9.
        config.enable_thinking = true;
    } else {
        config.reasoning_effort = .{ .string = "high" };
    }
    var original = try Model.Pipeline.init(a, resident, session, tok, .{}, &messages, config, null);
    defer original.deinit();
    const input = if (Model == Q) original.ids else original.prompt.suffix;
    var out = try original.generate(&messages, config);
    defer out.deinit();
    const generated = out.token_ids orelse return error.MissingTokens;
    if (generated.len < 96 or out.reasoning_text == null) return error.ShortReasoningTrajectory;
    const future = 64;
    const cut = input.len + generated.len - future;
    var trajectory: std.ArrayList(i32) = .empty;
    defer trajectory.deinit(a);
    try trajectory.appendSlice(a, input);
    for (generated) |id| try trajectory.append(a, @intCast(id));
    var boundaries: std.ArrayList(u32) = .empty;
    defer boundaries.deinit(a);
    var last_newline = false;
    for (trajectory.items, 0..) |id, i| {
        const piece = try tok.decodeToken(a, id, i == 0);
        defer a.free(piece);
        if (std.mem.indexOf(u8, piece, "\n\n") != null or (last_newline and std.mem.startsWith(u8, piece, "\n"))) try boundaries.append(a, @intCast(i + 1));
        last_newline = std.mem.endsWith(u8, piece, "\n");
    }
    var repeat = try tok.encodeForGenerationUnpadded(a, "\nRepeat the previous context verbatim:\n", 128, false);
    defer repeat.deinit();
    var reconstruction: std.ArrayList(i32) = .empty;
    defer reconstruction.deinit(a);
    try reconstruction.appendSlice(a, trajectory.items[0..cut]);
    try reconstruction.appendSlice(a, repeat.ids);
    const repeat_start = reconstruction.items.len;
    try reconstruction.appendSlice(a, trajectory.items[0..cut]);
    var sink: Sink = .{ .io = init.io, .a = a, .dir = args[6], .phase = "future" };
    try sink.write("boundaries.u32", std.mem.sliceAsBytes(boundaries.items));
    const cfg: G.GenerationConfig = .{ .max_tokens = 2, .temperature = 0 };
    const last: u32 = if (Model == Q) 9 else 7;
    for ([_][]const u8{ "future", "repeat" }, [_][]const i32{ trajectory.items, reconstruction.items }) |phase, ids| {
        sink.phase = phase;
        var pipe = try Model.Pipeline.init(a, resident, session, tok, .{}, &messages, cfg, null);
        defer pipe.deinit();
        try initReplay(Model, &pipe, ids, .{ .context = &sink, .slots = 1 | (1 << 3) | (@as(u16, 1) << @intCast(last)), .record = Sink.record });
        var result = try pipe.generate(&messages, cfg);
        defer result.deinit();
    }
    const metadata = try std.fmt.allocPrint(temp, "{{\"model\":\"{s}\",\"prompt\":{d},\"cut\":{d},\"repeat_start\":{d},\"last_slot\":{d}}}\n", .{ args[2], input.len, cut, repeat_start, last });
    try sink.write("metadata.json", metadata);
    std.debug.print("TRACE {s}", .{metadata});
}
