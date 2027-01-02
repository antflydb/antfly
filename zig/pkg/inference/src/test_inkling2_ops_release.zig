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

//! Released-weight checks of the Inkling 2 ops forward
//! (`architectures/inkling2_ops.zig`) on the build's GPU backend: a
//! multi-row append against one-token steps, chunked and planned appends,
//! and decoder input rows against token ids. Needs
//! `ANTFLY_INKLING2_MODEL_DIR` (the safetensors checkpoint); skipped
//! without it.

const std = @import("std");
const build_options = @import("build_options");
const platform = @import("antfly_platform");
const ops = @import("ops/ops.zig");
const cli = @import("native_inkling2_ops.zig");
const checkpoint = @import("architectures/inkling2_checkpoint.zig");
const inkling2 = @import("architectures/inkling2_ops.zig");
const plan_mod = @import("plan/root.zig");

const CT = ops.CT;

fn backendKind() cli.Backend {
    return if (build_options.enable_cuda) .cuda else .metal;
}

/// Logits of one forward on the host.
fn hostLogits(cb: *const ops.ComputeBackend, allocator: std.mem.Allocator, logits: CT, vocab: usize) ![]f32 {
    defer cb.free(logits);
    const values = try cb.toFloat32(logits, allocator);
    if (values.len < vocab) {
        allocator.free(values);
        return error.InvalidShape;
    }
    return values;
}

const Comparison = struct {
    max_difference: f32,
    reference_best: usize,
    candidate_best: usize,
    /// The reference's margin between its winner and the candidate's.
    margin: f32,

    fn of(reference: []const f32, candidate: []const f32, vocab: usize) Comparison {
        var result: Comparison = .{ .max_difference = 0, .reference_best = 0, .candidate_best = 0, .margin = 0 };
        for (reference[0..vocab], candidate[0..vocab], 0..) |a, b, i| {
            result.max_difference = @max(result.max_difference, @abs(a - b));
            if (a > reference[result.reference_best]) result.reference_best = i;
            if (b > candidate[result.candidate_best]) result.candidate_best = i;
        }
        result.margin = reference[result.reference_best] - reference[result.candidate_best];
        return result;
    }

    /// Same winner, or a different one only where the reference ranks the
    /// pair within 0.25 nats (the near-tie rule of the CUDA decoder's
    /// batched checks), and every logit within `bound`.
    fn agrees(self: Comparison, bound: f32) bool {
        return self.max_difference <= bound and (self.reference_best == self.candidate_best or self.margin <= 0.25);
    }
};

const Harness = struct {
    allocator: std.mem.Allocator,
    source: checkpoint.Checkpoint,
    opened: cli.Opened,
    model: inkling2.Model,

    fn init(allocator: std.mem.Allocator, dir: []const u8) !*Harness {
        return initWith(allocator, dir, .{});
    }

    fn initWith(allocator: std.mem.Allocator, dir: []const u8, options: inkling2.Model.LoadOptions) !*Harness {
        const self = try allocator.create(Harness);
        errdefer allocator.destroy(self);
        self.allocator = allocator;
        self.source = try checkpoint.Checkpoint.open(allocator, dir);
        errdefer self.source.deinit();
        self.opened = try cli.open(allocator, std.testing.io, backendKind());
        errdefer self.opened.close(allocator);
        self.model = try inkling2.Model.loadWith(&self.opened.cb, allocator, &self.source, options);
        return self;
    }

    fn deinit(self: *Harness) void {
        self.model.deinit(&self.opened.cb);
        self.opened.close(self.allocator);
        self.source.deinit();
        self.allocator.destroy(self);
    }

    fn cb(self: *Harness) *const ops.ComputeBackend {
        return &self.opened.cb;
    }

    fn vocab(self: *const Harness) usize {
        return self.model.text.unpadded_vocab_size;
    }
};

/// Deterministic prompt ids spread over the vocabulary.
fn promptIds(buffer: []u32) void {
    for (buffer, 0..) |*id, i| id.* = @intCast(100 + (i * 7919) % 150_000);
}

/// Total variation between the softmax distributions of two logit rows
/// over the reference's 20 most likely tokens, as the image tests measure
/// against vLLM: far in the tail, logits differ between schedules without
/// moving probability.
fn totalVariation(reference: []const f32, candidate: []const f32) f64 {
    var maxima: [2]f32 = .{ -std.math.inf(f32), -std.math.inf(f32) };
    for (reference, candidate) |a, b| {
        maxima[0] = @max(maxima[0], a);
        maxima[1] = @max(maxima[1], b);
    }
    var sums: [2]f64 = .{ 0, 0 };
    for (reference, candidate) |a, b| {
        sums[0] += @exp(@as(f64, a - maxima[0]));
        sums[1] += @exp(@as(f64, b - maxima[1]));
    }
    var top: [20]usize = undefined;
    var count: usize = 0;
    for (reference, 0..) |value, i| {
        var at = count;
        if (count == top.len) {
            if (value <= reference[top[top.len - 1]]) continue;
            at = top.len - 1;
        }
        while (at > 0 and reference[top[at - 1]] < value) : (at -= 1) top[at] = top[at - 1];
        top[at] = i;
        if (count < top.len) count += 1;
    }
    var total: f64 = 0;
    for (top[0..count]) |i| total += @abs(@exp(@as(f64, reference[i] - maxima[0])) / sums[0] - @exp(@as(f64, candidate[i] - maxima[1])) / sums[1]);
    return total / 2;
}

/// `expectAgreement`, except that a different winner also passes where the
/// two distributions are within `max_variation` of each other over the
/// reference's top 20: the winner of a nearly flat distribution is not a
/// prediction either engine makes.
fn expectDistributionAgreement(label: []const u8, reference: []const f32, candidate: []const f32, vocab: usize, bound: f32, max_variation: f64) !void {
    const result = Comparison.of(reference, candidate, vocab);
    const variation = totalVariation(reference[0..vocab], candidate[0..vocab]);
    std.debug.print("Inkling ops {s}: max logit difference {d:.4}, winners {d}/{d}, reference margin {d:.4}, total variation {d:.4}\n", .{ label, result.max_difference, result.reference_best, result.candidate_best, result.margin, variation });
    try std.testing.expect(result.agrees(bound) or (result.max_difference <= bound and variation <= max_variation));
}

fn expectAgreement(label: []const u8, reference: []const f32, candidate: []const f32, vocab: usize, bound: f32) !void {
    const result = Comparison.of(reference, candidate, vocab);
    std.debug.print("Inkling ops {s}: max logit difference {d:.4}, winners {d}/{d}, reference margin {d:.4}\n", .{ label, result.max_difference, result.reference_best, result.candidate_best, result.margin });
    try std.testing.expect(result.agrees(bound));
}

test "Inkling 2 ops appends prompt rows at once as it steps them one at a time" {
    try built_architectures.skipUnless(.inkling2);
    const allocator = std.testing.allocator;
    const dir = platform.env.getenv("ANTFLY_INKLING2_MODEL_DIR") orelse return error.SkipZigTest;
    const h = try Harness.init(allocator, dir);
    defer h.deinit();
    const cb = h.cb();
    const vocab = h.vocab();

    // 40 prompt rows cross two KV pages; six teacher-forced steps after
    // them read the histories and pages the append left.
    var prompt: [40]u32 = undefined;
    promptIds(&prompt);
    const suffix = [_]u32{ 72, 1883, 13, 42, 600, 9 };
    const capacity: u32 = prompt.len + suffix.len + 1;

    var serial_logits: [suffix.len + 1][]f32 = undefined;
    var serial_count: usize = 0;
    defer for (serial_logits[0..serial_count]) |values| allocator.free(values);
    {
        var seq = try inkling2.Sequence.initRows(cb, allocator, &h.model, capacity, 1);
        defer seq.deinit(cb);
        var last: ?[]f32 = null;
        for (prompt) |id| {
            if (last) |values| allocator.free(values);
            last = try hostLogits(cb, allocator, try inkling2.step(cb, allocator, &h.model, &seq, id), vocab);
        }
        serial_logits[0] = last.?;
        serial_count = 1;
        for (suffix) |id| {
            serial_logits[serial_count] = try hostLogits(cb, allocator, try inkling2.step(cb, allocator, &h.model, &seq, id), vocab);
            serial_count += 1;
        }
    }

    // The whole prompt in one append, then the same steps.
    {
        var seq = try inkling2.Sequence.initAppend(cb, allocator, &h.model, capacity, 1, prompt.len);
        defer seq.deinit(cb);
        const wide = try hostLogits(cb, allocator, try inkling2.append(cb, allocator, &h.model, &seq, .{ .tokens = &prompt }), vocab);
        defer allocator.free(wide);
        try std.testing.expectEqual(@as(usize, prompt.len), seq.position());
        try expectAgreement("40-row append", serial_logits[0], wide, vocab, 4);
        for (suffix, 1..) |id, i| {
            const values = try hostLogits(cb, allocator, try inkling2.step(cb, allocator, &h.model, &seq, id), vocab);
            defer allocator.free(values);
            try expectAgreement("step after the 40-row append", serial_logits[i], values, vocab, 4);
        }
    }

    // Decoder input rows (each token's embedding row with its norm) enter
    // the stack as the token append's rows do. CUDA's routed experts sum
    // in an order that can change between runs, so the logits agree, not
    // bit for bit.
    {
        var by_ids = try inkling2.Sequence.initAppend(cb, allocator, &h.model, capacity, 1, prompt.len);
        defer by_ids.deinit(cb);
        const ids_logits = try hostLogits(cb, allocator, try inkling2.append(cb, allocator, &h.model, &by_ids, .{ .tokens = &prompt }), vocab);
        defer allocator.free(ids_logits);
        var by_rows = try inkling2.Sequence.initAppend(cb, allocator, &h.model, capacity, 1, prompt.len);
        defer by_rows.deinit(cb);
        const rows = try inkling2.embedTokens(cb, &h.model, &prompt);
        defer cb.free(rows);
        const rows_logits = try hostLogits(cb, allocator, try inkling2.append(cb, allocator, &h.model, &by_rows, .{ .rows = .{ .tensor = rows, .count = prompt.len } }), vocab);
        defer allocator.free(rows_logits);
        try expectAgreement("40 input rows against 40 token ids", ids_logits, rows_logits, vocab, 4);
    }

    // Planned appends of 16, 16 and 8 rows: the second 16-row append
    // reuses the first one's recording; the 8-row one records its own.
    {
        var seq = try inkling2.Sequence.initAppend(cb, allocator, &h.model, capacity, 1, 16);
        defer seq.deinit(cb);
        var plan_options = plan_mod.optionsFor(cb);
        plan_options.adopt_foreign = true;
        const plan = try plan_mod.PlanCompute.create(allocator, cb.*, plan_options);
        defer plan.destroy();
        var last: ?[]f32 = null;
        defer if (last) |values| allocator.free(values);
        var offset: usize = 0;
        while (offset < prompt.len) {
            const rows = @min(16, prompt.len - offset);
            if (last) |values| allocator.free(values);
            last = null;
            last = try hostLogits(cb, allocator, try inkling2.appendPlanned(cb, plan, allocator, &h.model, &seq, .{ .tokens = prompt[offset..][0..rows] }), vocab);
            offset += rows;
        }
        try expectAgreement("planned 16/16/8-row appends", serial_logits[0], last.?, vocab, 4);
        for (suffix, 1..) |id, i| {
            const values = try hostLogits(cb, allocator, try inkling2.stepPlanned(cb, plan, allocator, &h.model, &seq, id), vocab);
            defer allocator.free(values);
            try expectAgreement("planned step after chunked appends", serial_logits[i], values, vocab, 4);
        }
        std.debug.print("Inkling ops planned appends: {d} forwards, {d} guided\n", .{ plan.stats.forwards, plan.stats.guided_forwards });
    }
}

test "Inkling 2 ops prompt lookup verification after a wide append agrees with one-row steps" {
    try built_architectures.skipUnless(.inkling2);
    // The ops session's prompt lookup: a sequence of 8-row steps whose
    // prompt goes in as one planned wide append, a several-row
    // verification step of which only a prefix is kept, then one-row
    // steps from the kept position.
    const allocator = std.testing.allocator;
    const dir = platform.env.getenv("ANTFLY_INKLING2_MODEL_DIR") orelse return error.SkipZigTest;
    const h = try Harness.init(allocator, dir);
    defer h.deinit();
    const cb = h.cb();
    const vocab = h.vocab();
    var prompt: [40]u32 = undefined;
    promptIds(&prompt);
    const forced = [_]u32{ 72, 1883, 13, 42, 600, 9, 311, 2048 };
    const kept = 5;
    const capacity: u32 = prompt.len + forced.len + 1;

    // Reference: one-row steps of the prompt, then of the forced tokens.
    var serial: [forced.len][]f32 = undefined;
    var serial_count: usize = 0;
    defer for (serial[0..serial_count]) |values| allocator.free(values);
    {
        var seq = try inkling2.Sequence.initRows(cb, allocator, &h.model, capacity, 1);
        defer seq.deinit(cb);
        for (prompt) |id| allocator.free(try hostLogits(cb, allocator, try inkling2.step(cb, allocator, &h.model, &seq, id), vocab));
        for (forced) |id| {
            serial[serial_count] = try hostLogits(cb, allocator, try inkling2.step(cb, allocator, &h.model, &seq, id), vocab);
            serial_count += 1;
        }
    }

    var seq = try inkling2.Sequence.initAppend(cb, allocator, &h.model, capacity, inkling2.max_step_rows, prompt.len);
    defer seq.deinit(cb);
    var plan_options = plan_mod.optionsFor(cb);
    plan_options.adopt_foreign = true;
    const plan = try plan_mod.PlanCompute.create(allocator, cb.*, plan_options);
    defer plan.destroy();
    cb.free(try inkling2.appendPlanned(cb, plan, allocator, &h.model, &seq, .{ .tokens = &prompt }));
    {
        var rows = try inkling2.stepRowsPlanned(cb, plan, allocator, &h.model, &seq, &forced, null);
        defer rows.deinit();
        const values = try cb.toFloat32(rows.logits.?, allocator);
        defer allocator.free(values);
        for (0..forced.len) |row| {
            var label_buffer: [64]u8 = undefined;
            const label = try std.fmt.bufPrint(&label_buffer, "8-row verification row {d}", .{row});
            try expectAgreement(label, serial[row], values[row * vocab ..][0..vocab], vocab, 4);
        }
        try rows.commit(kept);
    }
    try std.testing.expectEqual(@as(usize, prompt.len + kept), seq.position());
    for (forced[kept..], kept..) |id, row| {
        const values = try hostLogits(cb, allocator, try inkling2.stepPlanned(cb, plan, allocator, &h.model, &seq, id), vocab);
        defer allocator.free(values);
        try expectAgreement("one-row step after a partly kept verification", serial[row], values, vocab, 4);
    }
}

test "Inkling 2 ops batched steps of sequences at different positions agree with their one-row steps" {
    const allocator = std.testing.allocator;
    const dir = platform.env.getenv("ANTFLY_INKLING2_MODEL_DIR") orelse return error.SkipZigTest;
    const h = try Harness.init(allocator, dir);
    defer h.deinit();
    const cb = h.cb();
    const vocab = h.vocab();
    var ids: [60]u32 = undefined;
    promptIds(&ids);
    // Three prompts of different lengths (one past a KV page boundary),
    // then four forced tokens each.
    const lengths = [_]usize{ 20, 33, 47 };
    const forced = [_][4]u32{ .{ 72, 1883, 13, 42 }, .{ 600, 9, 311, 2048 }, .{ 13, 13, 72, 9 } };
    const capacity: u32 = 64;

    var reference: [lengths.len][forced[0].len][]f32 = undefined;
    var made: usize = 0;
    defer for (0..made) |i| allocator.free(reference[i / forced[0].len][i % forced[0].len]);
    for (lengths, forced, 0..) |len, tokens, lane| {
        var seq = try inkling2.Sequence.initAppend(cb, allocator, &h.model, capacity, 1, 48);
        defer seq.deinit(cb);
        cb.free(try inkling2.append(cb, allocator, &h.model, &seq, .{ .tokens = ids[lane .. lane + len] }));
        for (tokens, 0..) |id, i| {
            reference[lane][i] = try hostLogits(cb, allocator, try inkling2.step(cb, allocator, &h.model, &seq, id), vocab);
            made += 1;
        }
    }

    var seqs: [lengths.len]inkling2.Sequence = undefined;
    var opened: usize = 0;
    defer for (seqs[0..opened]) |*seq| seq.deinit(cb);
    for (lengths, 0..) |len, lane| {
        seqs[lane] = try inkling2.Sequence.initAppend(cb, allocator, &h.model, capacity, inkling2.max_batch_lanes, 48);
        opened += 1;
        cb.free(try inkling2.append(cb, allocator, &h.model, &seqs[lane], .{ .tokens = ids[lane .. lane + len] }));
    }
    const lanes = [_]*inkling2.Sequence{ &seqs[0], &seqs[1], &seqs[2] };
    for (0..forced[0].len) |i| {
        var tokens: [lengths.len]u32 = undefined;
        for (&tokens, forced) |*t, lane_tokens| t.* = lane_tokens[i];
        // The first step batches two lanes, the rest all three.
        const count: usize = if (i == 0) 2 else lengths.len;
        if (i == 0) allocator.free(try hostLogits(cb, allocator, try inkling2.step(cb, allocator, &h.model, &seqs[2], tokens[2]), vocab));
        var batch = try inkling2.stepBatch(cb, allocator, &h.model, lanes[0..count], tokens[0..count]);
        defer batch.deinit();
        const values = try cb.toFloat32(batch.logits.?, allocator);
        defer allocator.free(values);
        for (0..count) |lane| {
            var label_buffer: [64]u8 = undefined;
            const label = try std.fmt.bufPrint(&label_buffer, "batched step {d} lane {d}", .{ i, lane });
            try expectAgreement(label, reference[lane][i], values[lane * vocab ..][0..vocab], vocab, 4);
        }
        try batch.commit();
    }
    for (seqs[0..lengths.len], lengths) |*seq, len| try std.testing.expectEqual(len + forced[0].len, seq.position());
}

test "Inkling 2 ops wide appends past the local window agree with narrower ones" {
    try built_architectures.skipUnless(.inkling2);
    const allocator = std.testing.allocator;
    const dir = platform.env.getenv("ANTFLY_INKLING2_MODEL_DIR") orelse return error.SkipZigTest;
    const h = try Harness.init(allocator, dir);
    defer h.deinit();
    const cb = h.cb();
    const vocab = h.vocab();
    // 1,300 rows: the local layers' 1,024-token window slides inside the
    // later appends, and the length scale of global queries takes hold.
    var prompt: [1300]u32 = undefined;
    promptIds(&prompt);
    const suffix = [_]u32{ 72, 1883, 13, 42 };
    const capacity: u32 = prompt.len + suffix.len + 1;
    var results: [2][suffix.len + 1][]f32 = undefined;
    var filled: [2]usize = .{ 0, 0 };
    defer for (results, filled) |set, count| for (set[0..count]) |values| allocator.free(values);
    for ([_]u32{ 650, 100 }, 0..) |chunk, variant| {
        var seq = try inkling2.Sequence.initAppend(cb, allocator, &h.model, capacity, 1, chunk);
        defer seq.deinit(cb);
        var offset: usize = 0;
        var last: ?[]f32 = null;
        while (offset < prompt.len) {
            const rows = @min(chunk, prompt.len - offset);
            if (last) |values| allocator.free(values);
            last = try hostLogits(cb, allocator, try inkling2.append(cb, allocator, &h.model, &seq, .{ .tokens = prompt[offset..][0..rows] }), vocab);
            offset += rows;
        }
        results[variant][0] = last.?;
        filled[variant] = 1;
        for (suffix) |id| {
            results[variant][filled[variant]] = try hostLogits(cb, allocator, try inkling2.step(cb, allocator, &h.model, &seq, id), vocab);
            filled[variant] += 1;
        }
    }
    // These ids are not text, so most positions are nearly flat: after the
    // first suffix id the reference's best token has 0.24% of the mass and
    // vLLM itself ranks 157 over 220 by 0.24 nats under its default schedule
    // and by 0.33 under 256-token chunks. A different winner is accepted where
    // the two distributions are as close as vLLM's schedules are to each
    // other on these ids (total variation over the top 20 up to 0.037).
    try expectDistributionAgreement("650-row against 100-row appends at 1,300 rows", results[1][0], results[0][0], vocab, 4, 0.02);
    for (1..suffix.len + 1) |i| try expectDistributionAgreement("step after 1,300 appended rows", results[1][i], results[0][i], vocab, 4, 0.02);
}

test "Inkling 2 ops planned prefill with another sequence's steps between narrowed appends agrees with a plain prefill" {
    try built_architectures.skipUnless(.inkling2);
    const allocator = std.testing.allocator;
    const dir = platform.env.getenv("ANTFLY_INKLING2_MODEL_DIR") orelse return error.SkipZigTest;
    const h = try Harness.init(allocator, dir);
    defer h.deinit();
    const cb = h.cb();
    const vocab = h.vocab();
    const prompt_ops = @import("architectures/inkling2_ops_prompt.zig");
    var plan_options = plan_mod.optionsFor(cb);
    plan_options.adopt_foreign = true;
    const plan = try plan_mod.PlanCompute.create(allocator, cb.*, plan_options);
    defer plan.destroy();
    // As a serving session interleaves them: a 1,300-token prompt whose
    // appends narrow from 650 to 100 rows while a second sequence decodes,
    // one planned step of it before each append.
    var raw: [1300]u32 = undefined;
    promptIds(&raw);
    var ids: [raw.len]i32 = undefined;
    for (raw, &ids) |id, *out| out.* = @intCast(id);
    const prompt: @import("architectures/inkling2_chat.zig").Prompt = .{ .media = &.{}, .suffix = &ids, .initial_channel = null };
    const neighbour_prompt = [_]u32{ 72, 1883, 13, 42, 977, 5, 3181, 64 };
    const neighbour_steps = [_]u32{ 11, 29, 310, 4021, 88, 17, 2, 900 };
    const Neighbour = struct {
        cb: *const ops.ComputeBackend,
        plan: *plan_mod.PlanCompute,
        allocator: std.mem.Allocator,
        model: *const inkling2.Model,
        seq: *inkling2.Sequence,
        vocab: usize,
        logits: [neighbour_steps.len][]f32 = undefined,
        taken: usize = 0,
        narrowed: u32,

        fn run(ctx: *anyopaque, committed: u32) anyerror!u32 {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            _ = committed;
            if (self.taken < neighbour_steps.len) {
                self.logits[self.taken] = try hostLogits(self.cb, self.allocator, try inkling2.stepPlanned(self.cb, self.plan, self.allocator, self.model, self.seq, neighbour_steps[self.taken]), self.vocab);
                self.taken += 1;
            }
            return self.narrowed;
        }
    };
    // The neighbour's steps without interleaving, for reference.
    var alone: [neighbour_steps.len][]f32 = undefined;
    var alone_count: usize = 0;
    defer for (alone[0..alone_count]) |values| allocator.free(values);
    {
        var seq = try inkling2.Sequence.initAppend(cb, allocator, &h.model, 32, 1, neighbour_prompt.len);
        defer seq.deinit(cb);
        cb.free(try inkling2.append(cb, allocator, &h.model, &seq, .{ .tokens = &neighbour_prompt }));
        for (neighbour_steps) |id| {
            alone[alone_count] = try hostLogits(cb, allocator, try inkling2.stepPlanned(cb, plan, allocator, &h.model, &seq, id), vocab);
            alone_count += 1;
        }
    }
    const capacity: u32 = raw.len + 2;
    var timing: prompt_ops.Timing = .{};
    const plain = blk: {
        var seq = try inkling2.Sequence.initAppend(cb, allocator, &h.model, capacity, 1, 650);
        defer seq.deinit(cb);
        break :blk try hostLogits(cb, allocator, try prompt_ops.prefill(cb, plan, allocator, &h.model, null, null, &seq, prompt, 650, &timing, null), vocab);
    };
    defer allocator.free(plain);
    var neighbour_seq = try inkling2.Sequence.initAppend(cb, allocator, &h.model, 32, 1, neighbour_prompt.len);
    defer neighbour_seq.deinit(cb);
    cb.free(try inkling2.append(cb, allocator, &h.model, &neighbour_seq, .{ .tokens = &neighbour_prompt }));
    var neighbour: Neighbour = .{ .cb = cb, .plan = plan, .allocator = allocator, .model = &h.model, .seq = &neighbour_seq, .vocab = vocab, .narrowed = 100 };
    defer for (neighbour.logits[0..neighbour.taken]) |values| allocator.free(values);
    const interleaved = blk: {
        var seq = try inkling2.Sequence.initAppend(cb, allocator, &h.model, capacity, 1, 650);
        defer seq.deinit(cb);
        break :blk try hostLogits(cb, allocator, try prompt_ops.prefillBetween(cb, plan, allocator, &h.model, null, null, &seq, prompt, 650, &timing, null, .{ .ctx = &neighbour, .func = Neighbour.run }), vocab);
    };
    defer allocator.free(interleaved);
    // The hook runs before every append: thirteen appends of 100 rows, the
    // first eight of them after one of the neighbour's steps each.
    try std.testing.expectEqual(@as(usize, neighbour_steps.len), neighbour.taken);
    try expectAgreement("prefill of 100-row appends with interleaved steps against 650-row appends", plain, interleaved, vocab, 4);
    for (alone[0..neighbour.taken], neighbour.logits[0..neighbour.taken]) |reference, candidate|
        try expectAgreement("neighbour step between another prompt's appends", reference, candidate, vocab, 0);
}

test "Inkling 2 ops planned prompts of 35,000 tokens run back to back on one plan" {
    try built_architectures.skipUnless(.inkling2);
    const allocator = std.testing.allocator;
    const dir = platform.env.getenv("ANTFLY_INKLING2_MODEL_DIR") orelse return error.SkipZigTest;
    const h = try Harness.init(allocator, dir);
    defer h.deinit();
    const cb = h.cb();
    const vocab = h.vocab();
    // Two requests as a served session makes them: a new sequence each, one
    // plan, the prompt in 2,304-row appends of input rows, then a step. The
    // second request's first append replays the first's arena layout; a
    // page table it made inside that forward took an arena place that
    // later forwards overwrote (CUDA_ERROR_ILLEGAL_ADDRESS past 15,000
    // tokens).
    const total = 35_000;
    const chunk = 2304;
    const prompt = try allocator.alloc(u32, total);
    defer allocator.free(prompt);
    promptIds(prompt);
    const rows = try h.model.tokenRows(cb, prompt);
    defer cb.free(rows);
    const hidden: usize = h.model.text.hidden_size;
    var plan_options = plan_mod.optionsFor(cb);
    plan_options.adopt_foreign = true;
    const plan = try plan_mod.PlanCompute.create(allocator, cb.*, plan_options);
    defer plan.destroy();
    var logits: [2][]f32 = undefined;
    var filled: usize = 0;
    defer for (logits[0..filled]) |values| allocator.free(values);
    for (0..2) |request| {
        var seq = try inkling2.Sequence.initAppend(cb, allocator, &h.model, total + 2, 1, chunk);
        defer seq.deinit(cb);
        var offset: u32 = 0;
        while (offset < total) {
            const count: u32 = @min(chunk, total - offset);
            const part = (try cb.elementView(&.{ .tensor = rows, .first = @as(usize, offset) * hidden, .rows = count, .cols = h.model.text.hidden_size })) orelse return error.UnsupportedOperation;
            defer cb.free(part);
            cb.free(try inkling2.appendPlanned(cb, plan, allocator, &h.model, &seq, .{ .rows = .{ .tensor = part, .count = count } }));
            // As `inkling2_ops_prompt.prefill` does: the last width's
            // recording goes once the prompt is past it.
            if (count != chunk) plan.forget(inkling2.appendKey(count, true));
            offset += count;
        }
        logits[request] = try hostLogits(cb, allocator, try inkling2.stepPlanned(cb, plan, allocator, &h.model, &seq, 42), vocab);
        filled += 1;
        std.debug.print("Inkling ops request {d} at {d} tokens: {d} forwards, {d} guided\n", .{ request, total, plan.stats.forwards, plan.stats.guided_forwards });
    }
    try expectAgreement("second 35,000-token planned request against the first", logits[0], logits[1], vocab, 0.05);
}

const vision_ops = @import("architectures/inkling2_vision.zig");
const vision_schema = @import("architectures/inkling2_vision.zig");

/// The synthetic image of the CUDA decoder's batched image check.
fn fixtureImage(comptime x: u32, comptime y: u32) [x * y * 3]u8 {
    var pixels: [x * y * 3]u8 = undefined;
    for (&pixels, 0..) |*value, i| value.* = @truncate(i * 17);
    return pixels;
}

fn bf16Value(bits: u16) f32 {
    return @bitCast(@as(u32, bits) << 16);
}

fn deviceBf16(h: *Harness, allocator: std.mem.Allocator, tensor: CT, count: usize) ![]u16 {
    const bits = try allocator.alloc(u16, count);
    errdefer allocator.free(bits);
    if (comptime build_options.enable_cuda) {
        const cuda = @import("ops/cuda/cuda_compute.zig");
        const compute = h.opened.cuda_compute.?;
        try compute.ctx.synchronize();
        try cuda.tensorFromCt(tensor).buffer.copyToHost(&compute.ctx, std.mem.sliceAsBytes(bits));
        try compute.ctx.synchronize();
    } else {
        const MetalCompute = @import("ops/metal_compute.zig").MetalCompute;
        const source = MetalCompute.metalTensorOf(tensor) orelse return error.UnsupportedTensorType;
        try source.downloadBytesInto(std.mem.sliceAsBytes(bits));
    }
    return bits;
}

/// The resident encoder's rows for the same image, on the build's backend.
fn residentImageRows(h: *Harness, allocator: std.mem.Allocator, pixels: []const u8, x: u32, y: u32, count: usize) ![]u16 {
    const cb = h.cb();
    if (comptime build_options.enable_cuda) {
        const vision = @import("architectures/inkling2_vision_cuda.zig");
        const compute = h.opened.cuda_compute.?;
        var encoder = try vision.Vision.load(&compute.ctx, &h.source);
        defer encoder.deinit();
        var image = try encoder.encodeRgb(&compute.cublaslt.?, pixels, x, y);
        defer image.deinit(&compute.ctx);
        const bits = try allocator.alloc(u16, count);
        errdefer allocator.free(bits);
        try image.device.copyToHost(&compute.ctx, std.mem.sliceAsBytes(bits));
        try compute.ctx.synchronize();
        return bits;
    } else {
        const vision = @import("architectures/inkling2_vision_metal.zig");
        const MetalCompute = @import("ops/metal_compute.zig").MetalCompute;
        const compute: *MetalCompute = @ptrCast(@alignCast(cb.ptr));
        const runtime = compute.provider_impl.raw_decode_runtime orelse return error.SkipZigTest;
        var encoder = try vision.Vision.load(allocator, runtime, &h.source);
        defer encoder.deinit();
        var image = try encoder.encodeRgb(allocator, runtime, pixels, x, y);
        defer image.tensor.deinit();
        const bits = try allocator.alloc(u16, count);
        errdefer allocator.free(bits);
        try image.tensor.downloadBytesInto(std.mem.sliceAsBytes(bits));
        return bits;
    }
}

test "Inkling 2 ops vision tower gives the resident encoder's image rows" {
    try built_architectures.skipUnless(.inkling2);
    const allocator = std.testing.allocator;
    const dir = platform.env.getenv("ANTFLY_INKLING2_MODEL_DIR") orelse return error.SkipZigTest;
    const h = try Harness.init(allocator, dir);
    defer h.deinit();
    const cb = h.cb();
    var tower = try vision_ops.Vision.load(cb, &h.source);
    defer tower.deinit(cb);
    inline for (.{ .{ 57, 62 }, .{ 201, 123 } }) |size| {
        const x = size[0];
        const y = size[1];
        const pixels = fixtureImage(x, y);
        const geometry = vision_schema.Geometry.fromDimensions(x, y);
        const count = @as(usize, geometry.mergedRows()) * vision_schema.text_width;
        const rows = try vision_ops.encode(cb, &tower, &pixels, x, y);
        defer cb.free(rows);
        const ours = try deviceBf16(h, allocator, rows, count);
        defer allocator.free(ours);
        const resident = try residentImageRows(h, allocator, &pixels, x, y, count);
        defer allocator.free(resident);
        var differing: usize = 0;
        var largest: f32 = 0;
        var worst: f32 = 0;
        var total: f64 = 0;
        for (resident, ours) |a, b| {
            differing += @intFromBool(a != b);
            largest = @max(largest, @abs(bf16Value(a)));
            const difference = @abs(bf16Value(a) - bf16Value(b));
            worst = @max(worst, difference);
            total += difference;
        }
        // The hash compares two trees' ops towers bit for bit.
        std.debug.print("Inkling ops vision {d}x{d}: {d} rows (hash {x:0>16}), {d} of {d} values differ from the resident encoder; largest difference {d:.5} (mean {d:.6}) against a largest value of {d:.4}\n", .{ x, y, geometry.mergedRows(), std.hash.Wyhash.hash(0, std.mem.sliceAsBytes(ours)), differing, count, worst, total / @as(f64, @floatFromInt(count)), largest });
        // The ops projections may take other cuBLASLt reductions (their
        // workspace differs), so rows agree to BF16 rounding: about one
        // step of the largest values (measured 0.032 at 1.98), mean one
        // step of typical values.
        try std.testing.expect(worst <= largest / 32.0);
        try std.testing.expect(total / @as(f64, @floatFromInt(count)) <= largest / 256.0);

        // Planned: the same rows.
        var plan_options = plan_mod.optionsFor(cb);
        plan_options.adopt_foreign = true;
        const plan = try plan_mod.PlanCompute.create(allocator, cb.*, plan_options);
        defer plan.destroy();
        for (0..2) |_| {
            const planned = try vision_ops.encodePlanned(cb, plan, &tower, &pixels, x, y);
            defer cb.free(planned);
            const planned_bits = try deviceBf16(h, allocator, planned, count);
            defer allocator.free(planned_bits);
            try std.testing.expectEqualSlices(u16, ours, planned_bits);
        }
    }
}

/// `fixtureImage` at a runtime size.
fn fixtureImageAlloc(allocator: std.mem.Allocator, x: u32, y: u32) ![]u8 {
    const pixels = try allocator.alloc(u8, @as(usize, x) * y * 3);
    for (pixels, 0..) |*value, i| value.* = @truncate(i * 17);
    return pixels;
}

/// Agreement of BF16 rows with F32 reference rows.
const LayerAgreement = struct {
    relative_l2: f64,
    worst_cosine: f64,
    max_difference: f32,

    fn of(reference: []const f32, ours: []const u16, width: usize) LayerAgreement {
        var difference_sq: f64 = 0;
        var reference_sq: f64 = 0;
        var worst: f64 = 1;
        var largest: f32 = 0;
        var row: usize = 0;
        while (row * width < reference.len) : (row += 1) {
            var dot: f64 = 0;
            var a_sq: f64 = 0;
            var b_sq: f64 = 0;
            for (reference[row * width ..][0..width], ours[row * width ..][0..width]) |a, bits| {
                const b = bf16Value(bits);
                const d: f64 = a - b;
                difference_sq += d * d;
                reference_sq += @as(f64, a) * a;
                dot += @as(f64, a) * b;
                a_sq += @as(f64, a) * a;
                b_sq += @as(f64, b) * b;
                largest = @max(largest, @abs(a - b));
            }
            if (a_sq > 0 and b_sq > 0) worst = @min(worst, dot / @sqrt(a_sq * b_sq));
        }
        return .{ .relative_l2 = @sqrt(difference_sq / @max(reference_sq, 1e-30)), .worst_cosine = worst, .max_difference = largest };
    }
};

fn readF32File(allocator: std.mem.Allocator, dir: []const u8, size: []const u8, stage: []const u8, count: usize) ![]f32 {
    const path = try std.fmt.allocPrint(allocator, "{s}/{s}/{s}.f32", .{ dir, size, stage });
    defer allocator.free(path);
    const values = try allocator.alloc(f32, count);
    errdefer allocator.free(values);
    const file = try std.Io.Dir.cwd().openFile(std.testing.io, path, .{});
    defer file.close(std.testing.io);
    const read = try file.readPositionalAll(std.testing.io, std.mem.sliceAsBytes(values), 0);
    if (read != count * 4) return error.InvalidShape;
    return values;
}

test "Inkling 2 ops vision tower layers follow the F32 reference" {
    try built_architectures.skipUnless(.inkling2);
    // `ANTFLY_INKLING2_VISION_REFERENCE`: the output directory of
    // scripts/inkling2/vision_reference.py (vLLM's tower restated in F32);
    // every `fixture:<x>x<y>` directory in it is checked layer by layer.
    const allocator = std.testing.allocator;
    const dir = platform.env.getenv("ANTFLY_INKLING2_MODEL_DIR") orelse return error.SkipZigTest;
    const reference = platform.env.getenv("ANTFLY_INKLING2_VISION_REFERENCE") orelse return error.SkipZigTest;
    const h = try Harness.init(allocator, dir);
    defer h.deinit();
    const cb = h.cb();
    var tower = try vision_ops.Vision.load(cb, &h.source);
    defer tower.deinit(cb);
    // vLLM 0.35's own BF16 tower against the same reference at each size
    // (scripts/inkling2/vision_reference_vllm.py, GB10): rows relative L2
    // and worst row cosine. Ours may be at most 10% above vLLM's relative
    // L2 and 1.5x its cosine deficit.
    const Size = struct { x: u32, y: u32, vllm_relative_l2: f64, vllm_worst_cosine: f64 };
    const sizes = [_]Size{
        .{ .x = 57, .y = 62, .vllm_relative_l2 = 0.00835, .vllm_worst_cosine = 0.999863 },
        .{ .x = 201, .y = 123, .vllm_relative_l2 = 0.01281, .vllm_worst_cosine = 0.999203 },
        .{ .x = 2048, .y = 1536, .vllm_relative_l2 = 0.02764, .vllm_worst_cosine = 0.961818 },
        .{ .x = 4096, .y = 4096, .vllm_relative_l2 = 0.01375, .vllm_worst_cosine = 0.990967 },
    };
    var checked: usize = 0;
    for (sizes) |size| {
        const x = size.x;
        const y = size.y;
        var name_buf: [32]u8 = undefined;
        const name = try std.fmt.bufPrint(&name_buf, "{d}x{d}", .{ x, y });
        const geometry = vision_schema.Geometry.fromDimensions(x, y);
        const rows: usize = geometry.patchRows() + 1;
        const width: usize = vision_schema.width;
        // Directories the reference did not write are skipped.
        const first = readF32File(allocator, reference, name, "layer_0", rows * width) catch |err| switch (err) {
            error.FileNotFound => continue,
            else => return err,
        };
        allocator.free(first);
        const pixels = try fixtureImageAlloc(allocator, x, y);
        defer allocator.free(pixels);
        const Captured = struct {
            h: *Harness,
            allocator: std.mem.Allocator,
            reference: []const u8,
            name: []const u8,
            rows: usize,
            worst: f64 = 0,

            fn call(context: *anyopaque, layer: usize, hidden: CT) anyerror!void {
                const self: *@This() = @ptrCast(@alignCast(context));
                const count = self.rows * vision_schema.width;
                const ours = try deviceBf16(self.h, self.allocator, hidden, count);
                defer self.allocator.free(ours);
                var stage_buf: [16]u8 = undefined;
                const expected = try readF32File(self.allocator, self.reference, self.name, try std.fmt.bufPrint(&stage_buf, "layer_{d}", .{layer}), count);
                defer self.allocator.free(expected);
                const agreement = LayerAgreement.of(expected, ours, vision_schema.width);
                self.worst = @max(self.worst, agreement.relative_l2);
                std.debug.print("Inkling vision {s} layer {d}: relative L2 {d:.5}, worst row cosine {d:.6}, largest difference {d:.4}\n", .{ self.name, layer, agreement.relative_l2, agreement.worst_cosine, agreement.max_difference });
            }
        };
        var captured: Captured = .{ .h = h, .allocator = allocator, .reference = reference, .name = name, .rows = rows };
        const image = try vision_ops.encodeCaptured(cb, &tower, pixels, x, y, .{ .context = &captured, .call = Captured.call });
        defer cb.free(image);
        const merged: usize = @as(usize, geometry.mergedRows()) * vision_schema.text_width;
        const ours = try deviceBf16(h, allocator, image, merged);
        defer allocator.free(ours);
        const expected = try readF32File(allocator, reference, name, "rows", merged);
        defer allocator.free(expected);
        const agreement = LayerAgreement.of(expected, ours, vision_schema.text_width);
        std.debug.print("Inkling vision {s} rows: relative L2 {d:.5}, worst row cosine {d:.6}, largest difference {d:.4} (worst layer relative L2 {d:.5})\n", .{ name, agreement.relative_l2, agreement.worst_cosine, agreement.max_difference, captured.worst });
        try std.testing.expect(agreement.relative_l2 <= size.vllm_relative_l2 * 1.1);
        try std.testing.expect(agreement.worst_cosine >= 1 - (1 - size.vllm_worst_cosine) * 1.5);
        checked += 1;
    }
    if (checked == 0) return error.SkipZigTest;
}

test "Inkling 2 ops image prompt in one wide append agrees with one-row appends" {
    try built_architectures.skipUnless(.inkling2);
    const allocator = std.testing.allocator;
    const dir = platform.env.getenv("ANTFLY_INKLING2_MODEL_DIR") orelse return error.SkipZigTest;
    const h = try Harness.init(allocator, dir);
    defer h.deinit();
    const cb = h.cb();
    const vocab = h.vocab();
    var tower = try vision_ops.Vision.load(cb, &h.source);
    defer tower.deinit(cb);
    const x = 201;
    const y = 123;
    const pixels = fixtureImage(x, y);
    const image = try vision_ops.encode(cb, &tower, &pixels, x, y);
    defer cb.free(image);
    const image_rows: u32 = 24;
    const prefix = [_]u32{ 200006, 1428, 200008 };
    const forced = [_]u32{ 72, 1883, 13, 42, 600, 9, 3, 77 };
    const head = try inkling2.embedTokens(cb, &h.model, &prefix);
    defer cb.free(head);
    const tail = try inkling2.embedTokens(cb, &h.model, forced[0..3]);
    defer cb.free(tail);
    const joined = try inkling2.joinRows(cb, allocator, &h.model, &.{ head, image, tail }, &.{ prefix.len, image_rows, 3 });
    defer cb.free(joined);
    const total: u32 = prefix.len + image_rows + 3;
    const capacity: u32 = total + forced.len;
    // The third arm is the wide append with its attention row by row:
    // where it agrees with the one-row appends and the plain wide append
    // does not, the wide attention is the difference.
    var variants: [3]std.ArrayList([]f32) = .{ .empty, .empty, .empty };
    defer for (&variants) |*list| {
        for (list.items) |values| allocator.free(values);
        list.deinit(allocator);
    };
    defer inkling2.test_wide_attention_by_rows = false;
    for ([_]u32{ 1, total, total }, &variants, 0..) |chunk, *results, arm| {
        inkling2.test_wide_attention_by_rows = arm == 2;
        var seq = try inkling2.Sequence.initAppend(cb, allocator, &h.model, capacity, 1, chunk);
        defer seq.deinit(cb);
        var offset: u32 = 0;
        var last: ?[]f32 = null;
        while (offset < total) {
            const rows = @min(chunk, total - offset);
            const part = try cb.elementView(&.{ .tensor = joined, .first = @as(usize, offset) * h.model.text.hidden_size, .rows = rows, .cols = h.model.text.hidden_size });
            defer cb.free(part.?);
            if (last) |values| allocator.free(values);
            last = try hostLogits(cb, allocator, try inkling2.append(cb, allocator, &h.model, &seq, .{ .rows = .{ .tensor = part.?, .count = rows } }), vocab);
            offset += rows;
        }
        try results.append(allocator, last.?);
        for (forced[3..]) |id| try results.append(allocator, try hostLogits(cb, allocator, try inkling2.step(cb, allocator, &h.model, &seq, id), vocab));
    }
    for (variants[0].items, variants[2].items) |serial, by_rows| {
        const result = Comparison.of(serial, by_rows, vocab);
        std.debug.print("Inkling ops image prompt, 30-row append attending row by row against one-row appends: max logit difference {d:.4}, winners {d}/{d}, reference margin {d:.4}\n", .{ result.max_difference, result.reference_best, result.candidate_best, result.margin });
    }
    for (variants[0].items, variants[1].items) |serial, wide| try expectAgreement("image prompt, 30-row append against one-row appends", serial, wide, vocab, 4);
}

const built_architectures = @import("architectures/built.zig");

/// First-token log-probabilities from `log_softmax` over the logits.
fn logSoftmax(values: []f32) void {
    var best: f32 = -std.math.inf(f32);
    for (values) |v| best = @max(best, v);
    var sum: f64 = 0;
    for (values) |v| sum += @exp(@as(f64, v - best));
    const log_sum: f32 = @floatCast(@log(sum));
    for (values) |*v| v.* = v.* - best - log_sum;
}

const FirstToken = struct {
    best: usize,
    margin: f64,
    distance: f64,
    top_two: [2]f64,
    /// Our probability of each of vLLM's top k, in vLLM's order.
    probabilities: [max_reference_top]f64,
};

const max_reference_top = 64;

/// Total variation distance between two of our arms over vLLM's top k.
fn armDistance(a: *const FirstToken, b: *const FirstToken, k: usize) f64 {
    var sum: f64 = 0;
    for (a.probabilities[0..k], b.probabilities[0..k]) |x, y| sum += @abs(x - y);
    return sum / 2;
}

/// One prefill of `prompt` in appends of `rows` and its first token against
/// vLLM's top k (`top`, descending `[id, logprob]`): our winner, vLLM's
/// margin over it, the total variation distance over vLLM's top k, and our
/// probabilities of vLLM's top two.
fn firstTokenAgainst(cb: *const ops.ComputeBackend, allocator: std.mem.Allocator, model: *const inkling2.Model, tower: *const vision_ops.Vision, plan: ?*plan_mod.PlanCompute, prompt: @import("architectures/inkling2_chat.zig").Prompt, rows: u32, vocab: usize, top: []const [2]f64) !FirstToken {
    const prompt_ops = @import("architectures/inkling2_ops_prompt.zig");
    const capacity: u32 = @intCast(prompt.count() + 1);
    var seq = try inkling2.Sequence.initAppend(cb, allocator, model, capacity, 1, @min(rows, capacity));
    defer seq.deinit(cb);
    var timing: prompt_ops.Timing = .{};
    const values = try hostLogits(cb, allocator, try prompt_ops.prefill(cb, plan, allocator, model, tower, null, &seq, prompt, rows, &timing, null), vocab);
    defer allocator.free(values);
    logSoftmax(values[0..vocab]);
    var best: usize = 0;
    for (values[0..vocab], 0..) |v, i| {
        if (v > values[best]) best = i;
    }
    // Log-probabilities far in the tail (vLLM's k-th is near -9) differ by
    // nats between engines without moving probability, so the distance is
    // taken on probabilities.
    if (top.len > max_reference_top) return error.InvalidArguments;
    var distance: f64 = 0;
    var ours_in_reference: ?f64 = null;
    var probabilities: [max_reference_top]f64 = @splat(0);
    for (top, probabilities[0..top.len]) |entry, *p| {
        const id: usize = @intFromFloat(entry[0]);
        p.* = @exp(@as(f64, values[id]));
        distance += @abs(p.* - @exp(entry[1]));
        if (id == best) ours_in_reference = entry[1];
    }
    return .{
        .probabilities = probabilities,
        .best = best,
        .margin = if (ours_in_reference) |lp| top[0][1] - lp else std.math.inf(f64),
        .distance = distance / 2,
        .top_two = .{ @exp(values[@as(usize, @intFromFloat(top[0][0]))]), @exp(values[@as(usize, @intFromFloat(top[1][0]))]) },
    };
}

test "Inkling 2 ops image prompts agree with vLLM's first token" {
    try checkVllmFirstToken(.bf16, true);
}

test "Inkling 2 ops image prompts with Q8_0 attention agree with vLLM's first token" {
    try checkVllmFirstToken(.q8_0, false);
}

/// `all_arms` adds the eager wide and one-row arms, printed beside the
/// served and 8-row arms the check reads.
fn checkVllmFirstToken(format: ops.DenseWeightFormat, all_arms: bool) !void {
    // Reference: scripts/inkling2/vllm_first_token.py, whose JSON lists
    // each image prompt's vLLM first-token top-k log-probabilities. The
    // prompt goes in as the served session sends it: planned wide appends
    // of up to 2,304 rows.
    const allocator = std.testing.allocator;
    const dir = platform.env.getenv("ANTFLY_INKLING2_MODEL_DIR") orelse return error.SkipZigTest;
    const reference_path = platform.env.getenv("ANTFLY_INKLING2_VLLM_FIRST_TOKEN") orelse return error.SkipZigTest;
    const chat = @import("architectures/inkling2_chat.zig");
    const generation = @import("pipelines/generation.zig");
    const io = std.testing.io;
    const reference_bytes = try std.Io.Dir.cwd().readFileAlloc(io, reference_path, allocator, .unlimited);
    defer allocator.free(reference_bytes);
    const Case = struct { image: []const u8, text: []const u8, prompt_tokens: usize, top: []const [2]f64, drift: f64 };
    const parsed = try std.json.parseFromSlice([]const Case, allocator, reference_bytes, .{ .ignore_unknown_fields = true });
    defer parsed.deinit();

    const h = try Harness.initWith(allocator, dir, .{ .attention_format = format });
    defer h.deinit();
    const cb = h.cb();
    const vocab = h.vocab();
    const tokenizer_path = try std.fs.path.join(allocator, &.{ dir, "tokenizer.json" });
    defer allocator.free(tokenizer_path);
    const tokenizer_bytes = try std.Io.Dir.cwd().readFileAlloc(io, tokenizer_path, allocator, .unlimited);
    defer allocator.free(tokenizer_bytes);
    const hf = try @import("inference_hf_tokenizer").HfTokenizer.loadFromBytes(allocator, tokenizer_bytes);
    defer hf.deinitSelf();
    var tower = try vision_ops.Vision.load(cb, &h.source);
    defer tower.deinit(cb);
    var plan_options = plan_mod.optionsFor(cb);
    plan_options.adopt_foreign = true;
    const plan = try plan_mod.PlanCompute.create(allocator, cb.*, plan_options);
    defer plan.destroy();

    var failures: usize = 0;
    for (parsed.value) |case| {
        const png = try std.Io.Dir.cwd().readFileAlloc(io, case.image, allocator, .unlimited);
        defer allocator.free(png);
        const images = [_][]const u8{png};
        const messages = [_]generation.Message{.{ .role = "user", .content = case.text, .image_bytes = &images }};
        const prompt = try chat.Prompt.init(allocator, hf.tokenizer(), &messages, .{}, false);
        defer prompt.deinit(allocator);
        try std.testing.expectEqual(case.prompt_tokens, prompt.count());
        // The served shape (planned appends of up to 2,304 rows) is the one
        // checked; eager and narrower appends are printed beside it to show
        // where a difference from vLLM comes from.
        const arms = [_]struct { name: []const u8, rows: u32, planned: bool }{
            .{ .name = "planned 2304-row appends", .rows = 2304, .planned = true },
            .{ .name = "eager 2304-row appends", .rows = 2304, .planned = false },
            .{ .name = "eager 8-row appends", .rows = 8, .planned = false },
            .{ .name = "eager one-row appends", .rows = 1, .planned = false },
        };
        var served: ?FirstToken = null;
        var narrow: ?FirstToken = null;
        for (arms, 0..) |arm, arm_index| {
            // One-row appends of a long prompt take minutes in Debug.
            if (arm.rows == 1 and prompt.count() > 900) continue;
            if (!all_arms and arm_index != 0 and arm.rows != 8) continue;
            const result = try firstTokenAgainst(cb, allocator, &h.model, &tower, if (arm.planned) plan else null, prompt, arm.rows, vocab, case.top);
            std.debug.print("Inkling ops against vLLM first token ({s}, {d} tokens, {s}): winners {d}/{d}, vLLM margin {d:.4}, total variation over vLLM's top {d} {d:.4} (vLLM's own drift {d:.4}), probabilities of vLLM's top two {d:.4}/{d:.4} against {d:.4}/{d:.4}\n", .{
                std.fs.path.basename(case.image), prompt.count(),       arm.name,             result.best, @as(usize, @intFromFloat(case.top[0][0])),
                result.margin,                    case.top.len,         result.distance,      case.drift,  result.top_two[0],
                result.top_two[1],                @exp(case.top[0][1]), @exp(case.top[1][1]),
            });
            if (arm_index == 0) served = result;
            if (arm.rows == 8) narrow = result;
        }
        // vLLM's winner, and no more probability moved than vLLM's own
        // schedule drift on this prompt (`drift`: first_token_drift.py, the
        // largest of chunk-64, chunk-256 and eager against vLLM's default)
        // plus our own spread between the served wide appends and 8-row
        // appends (total variation between the two over vLLM's top k).
        const wide = served.?;
        const spread = armDistance(&wide, &narrow.?, case.top.len);
        const bound = case.drift + spread;
        const agrees = wide.best == @as(usize, @intFromFloat(case.top[0][0])) and wide.distance <= bound;
        std.debug.print("Inkling ops against vLLM first token ({s}, {s} attention): served distance {d:.4}, bound {d:.4} (vLLM drift {d:.4} + wide against 8-row {d:.4}), {s}\n", .{ std.fs.path.basename(case.image), @tagName(format), wide.distance, bound, case.drift, spread, if (agrees) "agrees" else "DISAGREES" });
        if (!agrees) failures += 1;
    }
    try std.testing.expectEqual(@as(usize, 0), failures);
}

test "Inkling 2 ops greedy head chooses the logits' argmax" {
    // Two sequences in lockstep through planned one-row steps: one writes
    // the logits and takes their argmax, the other stops at the normalized
    // rows and chooses on the backend's greedy head. Both take the logits
    // arm's token. They may part only at a near tie of the logits.
    try built_architectures.skipUnless(.inkling2);
    const allocator = std.testing.allocator;
    const dir = platform.env.getenv("ANTFLY_INKLING2_MODEL_DIR") orelse return error.SkipZigTest;
    const h = try Harness.init(allocator, dir);
    defer h.deinit();
    const cb = h.cb();
    const vocab = h.vocab();
    if (!h.model.greedy_head) return error.SkipZigTest;
    var plan_options = plan_mod.optionsFor(cb);
    plan_options.adopt_foreign = true;
    const plan = try plan_mod.PlanCompute.create(allocator, cb.*, plan_options);
    defer plan.destroy();
    var prompt: [24]u32 = undefined;
    promptIds(&prompt);
    const steps = 96;
    const capacity: u32 = prompt.len + steps + 1;
    var by_logits = try inkling2.Sequence.initAppend(cb, allocator, &h.model, capacity, 1, prompt.len);
    defer by_logits.deinit(cb);
    var by_head = try inkling2.Sequence.initAppend(cb, allocator, &h.model, capacity, 1, prompt.len);
    defer by_head.deinit(cb);
    cb.free(try inkling2.append(cb, allocator, &h.model, &by_logits, .{ .tokens = prompt[0 .. prompt.len - 1] }));
    cb.free(try inkling2.append(cb, allocator, &h.model, &by_head, .{ .tokens = prompt[0 .. prompt.len - 1] }));
    var token = prompt[prompt.len - 1];
    var parted: usize = 0;
    for (0..steps) |index| {
        var a = try inkling2.stepRowsPlannedHead(cb, plan, allocator, &h.model, &by_logits, &.{token}, null, .logits);
        defer a.deinit();
        var b = try inkling2.stepRowsPlannedHead(cb, plan, allocator, &h.model, &by_head, &.{token}, null, .hidden);
        defer b.deinit();
        const values = try cb.toFloat32(a.logits.?, allocator);
        defer allocator.free(values);
        const ids_a = try inkling2.greedyRows(cb, allocator, &h.model, &a);
        defer allocator.free(ids_a);
        const ids_b = try inkling2.greedyRows(cb, allocator, &h.model, &b);
        defer allocator.free(ids_b);
        try a.commit(1);
        try b.commit(1);
        if (ids_a[0] != ids_b[0]) {
            const margin = values[ids_a[0]] - values[ids_b[0]];
            std.debug.print("Inkling ops greedy head step {d}: logits argmax {d}, head {d}, logit margin {e}\n", .{ index, ids_a[0], ids_b[0], margin });
            try std.testing.expect(@abs(margin) < 1e-2);
            parted += 1;
        }
        token = ids_a[0];
        _ = vocab;
    }
    std.debug.print("Inkling ops greedy head: {d} of {d} steps chose another token than the logits' argmax\n", .{ parted, steps });
    try std.testing.expect(parted <= 2);
}

test "Inkling 2 ops GGUF NVFP4 expert banks hold the checkpoint's NVFP4 banks" {
    // The released GGUF's NVFP4 layers are the safetensors checkpoint's banks:
    // after `Reader.projection` splits its blocks, codes and block scales are
    // the same bytes, and each expert's F32 scale is the checkpoint's
    // amax / denominator to the bit. So the routed NVFP4 kernels see the
    // same operands from either source.
    try built_architectures.skipUnless(.inkling2);
    const allocator = std.testing.allocator;
    const dir = platform.env.getenv("ANTFLY_INKLING2_MODEL_DIR") orelse return error.SkipZigTest;
    const gguf_dir = platform.env.getenv("ANTFLY_INKLING2_GGUF_DIR") orelse return error.SkipZigTest;
    var source = try checkpoint.Checkpoint.open(allocator, dir);
    defer source.deinit();
    var manifest = try @import("models/manifest.zig").loadListingFromDir(allocator, gguf_dir);
    defer manifest.deinit();
    var gguf = try @import("architectures/inkling2_gguf.zig").Model.openForInspection(allocator, manifest.gguf_path orelse return error.SkipZigTest);
    defer gguf.deinit();
    for ([_]usize{ 0, checkpoint.nvfp4_layers - 1 }) |layer| for ([_]checkpoint.Projection{ .w13, .w2 }) |kind| {
        const st = try source.experts(layer, kind);
        var held = try gguf.reader.projection(layer, kind, gguf.text);
        defer held.deinit();
        const gg = held.weights();
        try std.testing.expectEqual(checkpoint.ExpertFormat.nvfp4, gg.format);
        try std.testing.expectEqualSlices(u8, st.weights, gg.weights);
        try std.testing.expectEqualSlices(u8, st.block_scales, gg.block_scales);
        const denominator: f32 = @bitCast(std.mem.readInt(u32, st.outer_denominator.?[0..4], .little));
        const experts = st.outer_amax.?.len / 4;
        try std.testing.expectEqual(experts * 4, gg.outer_amax.?.len);
        for (0..experts) |e| {
            const amax: f32 = @bitCast(std.mem.readInt(u32, st.outer_amax.?[e * 4 ..][0..4], .little));
            const scale: f32 = @bitCast(std.mem.readInt(u32, gg.outer_amax.?[e * 4 ..][0..4], .little));
            try std.testing.expectEqual(amax / denominator, scale);
        }
    };
}
