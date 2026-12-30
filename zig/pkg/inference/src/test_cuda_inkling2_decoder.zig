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
const platform = @import("antfly_platform");
const checkpoint = @import("architectures/inkling2_checkpoint.zig");
const decoder = @import("architectures/inkling2_decoder_cuda.zig");
const vision = @import("architectures/inkling2_vision_cuda.zig");
const dspark = @import("architectures/inkling2_dspark_cuda.zig");
const Context = @import("ops/cuda/context.zig").CudaContext;
const buffer = @import("ops/cuda/buffer.zig");

const head_tokens = [_]u32{ 42, 34851, 220, 110104, 314, 159, 9599, 42, 1883, 220, 481 };
const qualification_prompts = [_]struct { name: []const u8, tokens: []const u32 }{
    .{ .name = "code", .tokens = &.{ 1719, 152397, 7, 87, 8, 25, 198, 149862, 150583 } },
    .{ .name = "german", .tokens = &.{ 31814, 155465, 52015, 149993, 154307, 150012 } },
    .{ .name = "math", .tokens = &.{ 68107, 196987, 220, 68028, 196977 } },
    .{ .name = "holdout-product", .tokens = &.{ 68237, 196987, 220, 68429, 196977 } },
    .{ .name = "holdout-root", .tokens = &.{ 371, 152397, 151798, 149879, 220, 72916, 149884 } },
    .{ .name = "holdout-french", .tokens = &.{ 2658, 184184, 149877, 149902, 6, 127341, 149987 } },
    .{ .name = "holdout-code", .tokens = &.{ 1719, 150935, 888, 7, 77, 8, 25, 198, 149862, 150003, 149934, 196982, 220, 17, 25 } },
};

fn topToken(logits: []const f32, cap: f32) !u32 {
    var best: usize = 0;
    for (logits, 0..) |logit, i| {
        try std.testing.expect(std.math.isFinite(logit));
        try std.testing.expect(@abs(logit) <= cap);
        if (logit > logits[best]) best = i;
    }
    return @intCast(best);
}

fn verifyReplay(allocator: std.mem.Allocator, model: *decoder.Decoder, limit: u32) !void {
    const ctx = model.ctx;
    if (ctx.info.compute_major != 12 or ctx.info.compute_minor > 1) return;
    var eager: decoder.Request = undefined;
    try eager.init(allocator, model, limit);
    defer eager.deinit() catch @panic("unable to drain eager Inkling request");
    eager.replay_enabled = false;
    eager.use_separate_controllers = true;
    var captured: decoder.Request = undefined;
    try captured.init(allocator, model, limit);
    defer captured.deinit() catch @panic("unable to drain captured Inkling request");
    defer model.attn.attention.use_serial_chunks = false;
    const before = ctx.stats.graph_submissions;
    for (0..limit) |position| {
        const token: u32 = @intCast(42 + position % 5 * 313);
        model.attn.attention.use_serial_chunks = true;
        const reference: ?[]const f32 = if (position <= 4 or (position >= 15 and position <= 17) or
            (position >= 126 and position <= 129) or position + 4 >= limit)
            try eager.step(token)
        else blk: {
            try eager.append(token);
            break :blk null;
        };
        model.attn.attention.use_serial_chunks = false;
        if (reference) |expected| {
            const replayed = try captured.step(token);
            try std.testing.expectEqualSlices(f32, expected, replayed);
        } else {
            try captured.append(token);
        }
    }
    try std.testing.expectEqual(@as(usize, limit), captured.position());
    try std.testing.expectEqual(@as(usize, limit - 3), ctx.stats.graph_submissions - before);
    std.debug.print("Inkling CUDA Graph logits matched eager serial attention through position {d}, {d} graph submissions\n", .{ limit, ctx.stats.graph_submissions - before });
}

fn verifyInitialGreedyReplay(allocator: std.mem.Allocator, model: *decoder.Decoder) !void {
    const ctx = model.ctx;
    const window = model.text.sliding_window_size;
    const comparison_steps = 48;
    const prefix = window - comparison_steps - 3;
    const limit = window + 32;
    const chunk_rows = @min(decoder.preferredPrefillRows(prefix, true), limit);
    const tokens = try allocator.alloc(u32, prefix);
    defer allocator.free(tokens);
    for (tokens, 0..) |*token, i| token.* = head_tokens[i % head_tokens.len];
    var eager: decoder.Request = undefined;
    try eager.initWithPlan(allocator, try decoder.RequestPlan.initForPrefill(model, limit, chunk_rows, true));
    defer eager.deinit() catch @panic("unable to drain eager Inkling request");
    eager.replay_enabled = false;
    var replay: decoder.Request = undefined;
    try replay.initWithPlan(allocator, try decoder.RequestPlan.initForPrefill(model, limit, chunk_rows, true));
    defer replay.deinit() catch @panic("unable to drain replayed Inkling request");
    for ([_]*decoder.Request{ &eager, &replay }) |request| {
        request.use_dense = true;
        request.use_native_prefill = true;
        try request.appendTokens(tokens);
        request.use_native_prefill = false;
        // Prime the row-one plans before counting graph submissions.
        try request.append(head_tokens[0]);
    }
    const before = ctx.stats.graph_submissions;
    var token = head_tokens[1];
    const requests = [2]*decoder.Request{ &eager, &replay };
    var timings: [2][comparison_steps]u64 = undefined;
    for (prefix + 1..limit) |position| {
        var next: [2]u32 = undefined;
        const first = position % 2;
        for ([_]usize{ first, 1 - first }) |index| {
            const start = platform.time.monotonicNs();
            next[index] = try requests[index].stepGreedy(token);
            if (position >= window - comparison_steps and position < window)
                timings[index][position - (window - comparison_steps)] = platform.time.monotonicNs() - start;
        }
        try std.testing.expectEqual(next[0], next[1]);
        try std.testing.expectEqual(position + 1, replay.position());
        token = next[0];
    }
    // Rolling replay takes over at the window, so every step replays.
    try std.testing.expectEqual(@as(usize, limit - prefix - 1), ctx.stats.graph_submissions - before);
    for (&timings) |*sample| std.mem.sort(u64, sample, {}, std.sort.asc(u64));
    std.debug.print("Inkling initial CUDA Graph matched eager across window rollover, paired median eager={d} ns replay={d} ns\n", .{
        timings[0][comparison_steps / 2], timings[1][comparison_steps / 2],
    });
}

fn exportQualificationLogits(allocator: std.mem.Allocator, model: *decoder.Decoder, dir: std.Io.Dir) !void {
    for ([_]bool{ false, true }) |fast| {
        var request: decoder.Request = undefined;
        try request.init(allocator, model, head_tokens.len);
        defer request.deinit() catch @panic("unable to drain Inkling qualification request");
        request.use_dense = fast;
        for (head_tokens, 0..) |token, i| {
            if (i != 0 and i != 1 and i != 4 and i != head_tokens.len - 1) {
                try request.append(token);
                continue;
            }
            const logits = try request.step(token);
            var filename: [48]u8 = undefined;
            const name = try std.fmt.bufPrint(&filename, "cuda-{s}-{d}.f32", .{ if (fast) "fast" else "default", i });
            try dir.writeFile(std.testing.io, .{ .sub_path = name, .data = std.mem.sliceAsBytes(logits) });
        }
        for (qualification_prompts) |prompt| {
            var heldout: decoder.Request = undefined;
            const chunk_rows = if (fast) @min(decoder.prefill_chunk_rows, prompt.tokens.len - 1) else 1;
            try heldout.initWithPrefill(allocator, model, @intCast(prompt.tokens.len), @intCast(chunk_rows));
            defer heldout.deinit() catch @panic("unable to drain Inkling prompt");
            heldout.use_dense = fast;
            try heldout.appendTokens(prompt.tokens[0 .. prompt.tokens.len - 1]);
            const logits = try heldout.step(prompt.tokens[prompt.tokens.len - 1]);
            var filename: [48]u8 = undefined;
            const name = try std.fmt.bufPrint(&filename, "cuda-{s}-{s}.f32", .{ if (fast) "fast" else "default", prompt.name });
            try dir.writeFile(std.testing.io, .{ .sub_path = name, .data = std.mem.sliceAsBytes(logits) });
        }
    }
}

fn exportQualificationImage(allocator: std.mem.Allocator, model: *decoder.Decoder, image: vision.Embeddings, dir: std.Io.Dir) !void {
    for ([_]bool{ false, true }) |fast| {
        var request: decoder.Request = undefined;
        try request.initWithPrefill(allocator, model, image.rows + 1, if (fast) image.rows else 1);
        defer request.deinit() catch @panic("unable to drain Inkling probe image");
        request.use_dense = fast;
        try request.appendEmbeddings(image.device, image.rows);
        const logits = try request.step(42);
        try dir.writeFile(std.testing.io, .{ .sub_path = if (fast) "cuda-fast-image.f32" else "cuda-image.f32", .data = std.mem.sliceAsBytes(logits) });
    }
}

fn verifyBatchedImagePrefill(allocator: std.mem.Allocator, model: *decoder.Decoder, encoder: *vision.Vision) !void {
    const width = 201;
    const height = 123;
    var pixels: [width * height * 3]u8 = undefined;
    for (&pixels, 0..) |*value, i| value.* = @truncate(i * 17);
    var image = try encoder.encodeRgb(&model.blas, &pixels, width, height);
    defer image.deinit(model.ctx);
    try std.testing.expectEqual(@as(u32, 24), image.rows);
    const prefix = head_tokens[0..3];
    const suffix = head_tokens[3..];
    const limit = prefix.len + 24 + suffix.len;
    var eager: decoder.Request = undefined;
    try eager.init(allocator, model, limit);
    defer eager.deinit() catch @panic("unable to drain serial Inkling image prefill");
    eager.use_dense = true;
    var batched: decoder.Request = undefined;
    try batched.initWithPrefill(allocator, model, limit, decoder.prefill_chunk_rows);
    defer batched.deinit() catch @panic("unable to drain batched Inkling image prefill");
    batched.use_dense = true;
    try eager.appendTokens(prefix);
    try batched.appendTokens(prefix);
    try std.testing.expectError(error.InvalidShape, batched.appendEmbeddings(try image.row(0), image.rows));
    try std.testing.expectEqual(@as(usize, prefix.len), batched.position());
    try eager.appendEmbeddings(image.device, image.rows);
    try batched.appendEmbeddings(image.device, image.rows);
    try std.testing.expectEqual(@as(usize, prefix.len + image.rows), batched.position());
    try eager.appendTokens(suffix[0..3]);
    try batched.appendTokens(suffix[0..3]);
    var max_difference: f32 = 0;
    var near_ties: usize = 0;
    var widest_tie: f32 = 0;
    for (suffix[3..]) |token| {
        const expected = try eager.step(token);
        const actual = try batched.step(token);
        const want = try topToken(expected, model.text.final_logit_softcapping);
        const got = try topToken(actual, model.text.final_logit_softcapping);
        // The suffix is teacher-forced, so a different winner does not
        // diverge. It is allowed only where both paths rank the pair
        // within the BF16 margin: after token 1883 the serial top two
        // are 0.025 nats apart while the paths differ by up to 0.4.
        if (want != got) {
            widest_tie = @max(widest_tie, @max(expected[want] - expected[got], actual[got] - actual[want]));
            near_ties += 1;
        }
        for (expected, actual) |a, b| max_difference = @max(max_difference, @abs(a - b));
    }
    try std.testing.expectEqual(@as(usize, limit), batched.position());
    std.debug.print("Inkling batched image prefill: max logit difference {d:.5} against serial, {d} different winners (margin up to {d:.5})\n", .{ max_difference, near_ties, widest_tie });
    try std.testing.expect(widest_tie < 0.25);
    try std.testing.expect(max_difference <= 4.0);
}

fn verifyPrefillWidths(allocator: std.mem.Allocator, model: *decoder.Decoder, dir: ?std.Io.Dir) !void {
    const positions = [_]usize{ 65, 134, 269 };
    var tokens: [positions[positions.len - 1]]u32 = undefined;
    for (&tokens, 0..) |*token, index| token.* = head_tokens[(index * 7 + (index / 11) * 5) % head_tokens.len];
    const vocab = model.text.unpadded_vocab_size;
    const reference = try allocator.alloc(f32, vocab * positions.len);
    defer allocator.free(reference);
    for ([_]u32{ 16, 32, 64, 0 }) |rows| {
        const alternating = rows == 0;
        var request: decoder.Request = undefined;
        try request.initWithPrefill(allocator, model, tokens.len, if (alternating) 64 else rows);
        defer request.deinit() catch @panic("unable to drain Inkling width fixture");
        request.use_dense = true;
        request.replay_enabled = false;
        var start: usize = 0;
        for (positions, 0..) |end, sample| {
            if (alternating) {
                var offset = start;
                var width: usize = decoder.prefill_chunk_rows;
                while (offset < end - 1) {
                    const next = @min(offset + width, end - 1);
                    try request.appendTokens(tokens[offset..next]);
                    offset = next;
                    width = if (width == decoder.prefill_chunk_rows) 64 else decoder.prefill_chunk_rows;
                }
            } else try request.appendTokens(tokens[start .. end - 1]);
            const logits = try request.step(tokens[end - 1]);
            try std.testing.expectEqual(end, request.position());
            const best = try topToken(logits, model.text.final_logit_softcapping);
            const expected = reference[sample * vocab ..][0..vocab];
            var max_delta: f32 = 0;
            if (rows == 16) {
                @memcpy(expected, logits);
            } else {
                try std.testing.expectEqual(try topToken(expected, model.text.final_logit_softcapping), best);
                for (expected, logits) |a, b| max_delta = @max(max_delta, @abs(a - b));
                try std.testing.expect(max_delta <= 4.0);
            }
            var width_label: [3]u8 = undefined;
            const label = if (alternating) "mixed" else try std.fmt.bufPrint(&width_label, "{d}", .{rows});
            if (dir) |output| {
                var filename: [48]u8 = undefined;
                const name = try std.fmt.bufPrint(&filename, "cuda-prefill-{s}-{d}.f32", .{ label, end });
                try output.writeFile(std.testing.io, .{ .sub_path = name, .data = std.mem.sliceAsBytes(logits) });
            }
            std.debug.print("Inkling prefill width={s} position={d} argmax={d}, max delta vs width 16={d:.5}\n", .{ label, end, best, max_delta });
            start = end;
        }
    }
}

fn verifyPagedPrefill(allocator: std.mem.Allocator, model: *decoder.Decoder, dir: ?std.Io.Dir) !void {
    const positions = [_]usize{ 1153, 1346 };
    var tokens: [positions[positions.len - 1]]u32 = undefined;
    for (&tokens, 0..) |*token, index| token.* = head_tokens[(index * 7 + (index / 11) * 5) % head_tokens.len];
    if (dir) |output| {
        const data = output.readFileAlloc(std.testing.io, "attention-tokens.u32", allocator, .limited(@sizeOf(@TypeOf(tokens)) + 1)) catch |err| switch (err) {
            error.FileNotFound => null,
            else => return err,
        };
        if (data) |raw| {
            defer allocator.free(raw);
            try std.testing.expectEqual(@sizeOf(@TypeOf(tokens)), raw.len);
            for (&tokens, 0..) |*token, i| token.* = std.mem.readInt(u32, raw[i * 4 ..][0..4], .little);
        }
    }
    const vocab = model.text.unpadded_vocab_size;
    const reference = try allocator.alloc(f32, vocab * positions.len);
    defer allocator.free(reference);
    const previous_policy = model.attn.attention.use_page_rows;
    defer model.attn.attention.use_page_rows = previous_policy;
    const policies = [_]enum { baseline, paged, serving }{ .baseline, .paged, .serving };
    for (policies) |policy| {
        model.attn.attention.use_page_rows = policy != .baseline;
        var request: decoder.Request = undefined;
        const width: u32 = switch (policy) {
            .baseline, .paged => 64,
            else => @min(decoder.max_prefill_chunk_rows, tokens.len),
        };
        try request.initWithPrefill(allocator, model, tokens.len, width);
        defer request.deinit() catch @panic("unable to drain Inkling paged prefill fixture");
        request.use_dense = true;
        request.use_native_prefill = policy == .serving;
        var start: usize = 0;
        for (positions, 0..) |end, sample| {
            try request.appendTokens(tokens[start .. end - 1]);
            const logits = try request.step(tokens[end - 1]);
            try std.testing.expectEqual(end, request.position());
            const best = try topToken(logits, model.text.final_logit_softcapping);
            const expected = reference[sample * vocab ..][0..vocab];
            switch (policy) {
                .baseline => @memcpy(expected, logits),
                .paged => try std.testing.expectEqualSlices(f32, expected, logits),
                else => {},
            }
            const label = @tagName(policy);
            if (dir) |output| {
                var filename: [48]u8 = undefined;
                const name = try std.fmt.bufPrint(&filename, "cuda-attention-{s}-{d}.f32", .{ label, end });
                try output.writeFile(std.testing.io, .{ .sub_path = name, .data = std.mem.sliceAsBytes(logits) });
            }
            std.debug.print("Inkling prefill attention={s} position={d} argmax={d}\n", .{ label, end, best });
            start = end;
        }
    }
}

fn verifyDSparkTransactions(allocator: std.mem.Allocator, model: *decoder.Decoder, model_dir: []const u8, config: checkpoint.DraftConfig, limit: u32) !void {
    const rowwise_verification = !decoder.speculativeBlockContextSupported(model.text, limit);
    const verification_prefill_rows = 64;
    const prefill_rows: u32 = if (rowwise_verification) verification_prefill_rows else decoder.prefill_chunk_rows;
    var draft = try dspark.Draft.load(allocator, model.ctx, &model.blas, model_dir, config, model.sharedDraftWeights(), limit, prefill_rows);
    defer draft.deinit();
    try std.testing.expectError(error.InvalidInkling2DraftContext, draft.beginRequest(limit, 1));
    try std.testing.expectEqual(dspark.Draft.requestWorkspaceBytes(prefill_rows), draft.feature_bank.allocation_bytes);
    for (draft.stage, 0..) |plane, i| {
        try std.testing.expect(plane.borrowed);
        try std.testing.expectEqual(draft.feature_bank.ptr + i * plane.len, plane.ptr);
    }
    try std.testing.expectEqual(draft.feature_bank.ptr + draft.feature_bank.len, draft.context_mix.ptr + draft.context_mix.len);
    var reference: decoder.Request = undefined;
    try reference.initWithPrefill(allocator, model, limit, if (rowwise_verification) prefill_rows else 1);
    defer reference.deinit() catch @panic("unable to drain the serial Inkling request");
    reference.use_dense = true;
    var actual: decoder.Request = undefined;
    try actual.initWithPrefill(allocator, model, limit, prefill_rows);
    defer actual.deinit() catch @panic("unable to drain the speculative Inkling request");
    actual.use_dense = true;
    try actual.attachDraft(&draft);
    if (rowwise_verification) {
        var prefix: [2 * verification_prefill_rows]u32 = undefined;
        for (&prefix, 0..) |*token, index| token.* = head_tokens[index % head_tokens.len];
        try reference.appendTokens(&prefix);
        try actual.appendTokens(&prefix);
    }
    for (0..14) |i| {
        const token = head_tokens[i % head_tokens.len];
        try reference.append(token);
        try actual.append(token);
    }
    var anchor = try reference.stepGreedy(head_tokens[3]);
    try std.testing.expectEqual(anchor, try actual.stepGreedy(head_tokens[3]));
    try std.testing.expectError(error.InvalidInkling2Token, actual.verifyDraft(anchor, &.{ 42, model.text.unpadded_vocab_size }));
    try std.testing.expectEqual(reference.position(), actual.position());
    for ([_]u32{ 0, 2, 7 }) |accepted| {
        var guesses: [dspark.proposal_rows]u32 = @splat(42);
        var expected: [dspark.block_rows]u32 = undefined;
        var token = anchor;
        for (expected[0 .. accepted + 1], 0..) |*id, i| {
            token = try reference.stepGreedy(token);
            id.* = token;
            if (i < accepted) guesses[i] = token;
        }
        if (accepted < guesses.len) guesses[accepted] = (token + 1) % model.text.unpadded_vocab_size;
        const checked = try actual.verifyDraft(anchor, &guesses);
        try std.testing.expectEqual(accepted + 1, checked.count);
        try std.testing.expectEqualSlices(u32, expected[0..checked.count], checked.ids[0..checked.count]);
        try std.testing.expectEqual(reference.position(), actual.position());
        try std.testing.expectEqual(actual.position(), draft.position);
        if (accepted == 0) {
            const next_page = actual.position() / actual.kv.sequence.layout.page_tokens;
            try std.testing.expectEqual(null, actual.kv.sequence.pageId(.full, next_page));
            const prepared_tail: usize = @intFromBool(decoder.speculativeBlockContextSupported(model.text, limit));
            try std.testing.expectEqual(prepared_tail, actual.kv.full.storage.hostPool().?.freeListBlocks());
        }
        anchor = token;
    }
    const proposals = try draft.propose(&model.blas, anchor, dspark.proposal_rows);
    const checked = try actual.verifyDraft(anchor, &proposals);
    for (checked.ids[0..checked.count]) |id| {
        anchor = try reference.stepGreedy(anchor);
        try std.testing.expectEqual(anchor, id);
    }
    try std.testing.expectEqual(reference.position(), actual.position());
    std.debug.print("Inkling DSpark verified full, partial and zero acceptance across page boundaries\n", .{});
}

fn verifyLongContext(allocator: std.mem.Allocator, model: *decoder.Decoder) !void {
    const window = model.text.sliding_window_size;
    const floor = model.text.log_scaling_n_floor;
    const limit = floor + 2;
    var request: decoder.Request = undefined;
    try request.init(allocator, model, limit);
    defer request.deinit() catch @panic("unable to drain long Inkling request");
    const graphs_before = model.ctx.stats.graph_submissions;
    request.use_dense = true;
    const start = platform.time.monotonicNs();
    for (0..limit) |i| {
        const token = head_tokens[i % head_tokens.len];
        const position = i + 1;
        if (position == window - 1 or position == window or position == window + 1 or
            position == floor - 1 or position == floor or position == floor + 1 or position == limit)
        {
            const logits = try request.step(token);
            const best = try topToken(logits, model.text.final_logit_softcapping);
            std.debug.print("Inkling long context through {d} tokens, argmax={d}, peak={d:.5}\n", .{ position, best, logits[best] });
        } else {
            try request.append(token);
        }
        try std.testing.expectEqual(position, request.position());
    }
    try std.testing.expectError(error.KvCapacityTooSmall, request.step(head_tokens[0]));
    try std.testing.expectEqual(@as(usize, limit), request.position());
    try std.testing.expectEqual(graphs_before, model.ctx.stats.graph_submissions);
    std.debug.print("Inkling long context completed {d} tokens in {d:.3}s\n", .{
        limit, @as(f64, @floatFromInt(platform.time.monotonicNs() - start)) / 1e9,
    });
}

fn verifyLongGreedyReplay(allocator: std.mem.Allocator, model: *decoder.Decoder) !void {
    const ctx = model.ctx;
    if (ctx.info.compute_major != 12 or ctx.info.compute_minor != 1) return;
    const min_position = @import("ops/cuda/paged_relative_attention.zig").shared_decode_replay_min_position;
    const prefix = min_position - 1;
    const limit = min_position + 48;
    const chunk_rows = @min(decoder.preferredPrefillRows(limit, true), limit);
    const tokens = try allocator.alloc(u32, prefix);
    defer allocator.free(tokens);
    for (tokens, 0..) |*token, i| token.* = head_tokens[i % head_tokens.len];
    var eager: decoder.Request = undefined;
    try eager.initWithPlan(allocator, try decoder.RequestPlan.initForPrefill(model, limit, chunk_rows, true));
    defer eager.deinit() catch @panic("unable to drain eager Inkling request");
    eager.replay_enabled = false;
    var replay: decoder.Request = undefined;
    try replay.initWithPlan(allocator, try decoder.RequestPlan.initForPrefill(model, limit, chunk_rows, true));
    defer replay.deinit() catch @panic("unable to drain replayed Inkling request");
    for ([_]*decoder.Request{ &eager, &replay }) |request| {
        request.use_dense = true;
        request.use_native_prefill = true;
        try request.appendTokens(tokens);
        request.use_native_prefill = false;
    }
    const before = ctx.stats.graph_submissions;
    var token = head_tokens[0];
    for (prefix..limit) |position| {
        const expected = try eager.stepGreedy(token);
        try std.testing.expectEqual(expected, try replay.stepGreedy(token));
        try std.testing.expectEqual(position + 1, replay.position());
        token = expected;
    }
    try std.testing.expectEqual(@as(usize, limit - min_position), ctx.stats.graph_submissions - before);
    std.debug.print("Inkling long greedy CUDA Graph matched eager across {d} replays and KV rollover\n", .{ctx.stats.graph_submissions - before});
}

fn verifyOutputHead(allocator: std.mem.Allocator, model: *decoder.Decoder) !void {
    if (model.ctx.info.compute_major != 12 or model.ctx.info.compute_minor > 1) return;
    const sequence = head_tokens;
    var reference: decoder.Request = undefined;
    try reference.init(allocator, model, sequence.len);
    defer reference.deinit() catch @panic("unable to drain Inkling cuBLAS output head");
    reference.use_reference_head = true;
    var native: decoder.Request = undefined;
    try native.init(allocator, model, sequence.len);
    defer native.deinit() catch @panic("unable to drain Inkling native output head");
    var max_difference: f32 = 0;
    for (sequence) |token| {
        const expected = try reference.step(token);
        const actual = try native.step(token);
        for (expected, actual) |a, b| max_difference = @max(max_difference, @abs(a - b));
        try std.testing.expectEqual(try topToken(expected, model.text.final_logit_softcapping), try topToken(actual, model.text.final_logit_softcapping));
    }
    std.debug.print("Inkling F32 output head max absolute error {d:.8} against cuBLAS, matching greedy tokens at {d} positions\n", .{ max_difference, sequence.len });
    try std.testing.expect(max_difference < 0.002);
}

fn verifyPackedWeights(allocator: std.mem.Allocator, model: *decoder.Decoder) !void {
    if (model.ctx.info.compute_major != 12 or model.ctx.info.compute_minor > 1) return;
    try std.testing.expect(model.packed_head.storage.len > 0);
    for (&model.layers) |*layer| {
        try std.testing.expect(layer.attn.packed_input_weights.storage.len > 0);
        try std.testing.expect(layer.attn.packed_output_weights.storage.len > 0);
    }
    const sequence = head_tokens;
    var raw: decoder.Request = undefined;
    try raw.init(allocator, model, sequence.len);
    defer raw.deinit() catch @panic("unable to drain raw BF16 decode request");
    raw.use_dense = true;
    raw.use_packed_weights = false;
    raw.use_separate_controllers = true;
    var compressed: decoder.Request = undefined;
    try compressed.init(allocator, model, sequence.len);
    defer compressed.deinit() catch @panic("unable to drain packed BF16 decode request");
    compressed.use_dense = true;
    for (sequence) |token| {
        const expected = try raw.step(token);
        const actual = try compressed.step(token);
        try std.testing.expectEqualSlices(f32, expected, actual);
    }
    std.debug.print("Inkling losslessly packed BF16 attention and output weights matched full native logits at {d} positions\n", .{sequence.len});
}

fn verifyGreedyShortlist(allocator: std.mem.Allocator, model: *decoder.Decoder) !void {
    const ctx = model.ctx;
    if (ctx.info.compute_major != 12 or ctx.info.compute_minor > 1) return;
    try std.testing.expect(model.head_shortlist.storage.len > 0);
    for ([_]bool{ false, true }) |fast| {
        var full: decoder.Request = undefined;
        try full.init(allocator, model, head_tokens.len);
        defer full.deinit() catch @panic("unable to drain full-logit request");
        full.use_dense = fast;
        var greedy: decoder.Request = undefined;
        try greedy.init(allocator, model, head_tokens.len);
        defer greedy.deinit() catch @panic("unable to drain greedy request");
        greedy.use_dense = fast;
        try std.testing.expect(greedy.shortlist_workspace.len > 0);
        for (head_tokens) |token| {
            const expected = try topToken(try full.step(token), model.text.final_logit_softcapping);
            try std.testing.expectEqual(expected, try greedy.stepGreedy(token));
        }
        try std.testing.expectEqual(@as(usize, head_tokens.len), greedy.position());
    }
    std.debug.print("Inkling packed greedy selection matched full capped logits at {d} positions in each decode mode\n", .{head_tokens.len});

    const k = 2304;
    const rows = 1025;
    var host_weights = try buffer.HostBuffer.alloc(ctx, k * rows * 2);
    defer host_weights.free(ctx);
    const weight_bytes: []align(2) u8 = @alignCast(host_weights.bytes());
    const weights = std.mem.bytesAsSlice(u16, weight_bytes);
    @memset(weights[0 .. k * (rows - 1)], 0x3d00);
    @memset(weights[k * (rows - 1) ..], 0x3d80);
    var raw = try buffer.DeviceBuffer.alloc(ctx, host_weights.len);
    defer raw.free(ctx);
    try raw.copyFromHost(ctx, host_weights.constBytes());
    var exact = try model.matvec.tryPack(ctx, raw, k, rows, .f32);
    defer exact.deinit(ctx);
    var shortlist = try model.matvec.tryPrepareShortlist(ctx, raw, exact);
    defer shortlist.deinit(ctx);
    try std.testing.expect(shortlist.rows == rows);
    var scratch = try buffer.DeviceBuffer.alloc(ctx, shortlist.workspaceBytes());
    defer scratch.free(ctx);
    var input = try buffer.DeviceBuffer.alloc(ctx, k * 2);
    defer input.free(ctx);
    var host_input = try buffer.HostBuffer.alloc(ctx, k * 2 + 4);
    defer host_input.free(ctx);
    const input_bytes: []align(2) u8 = @alignCast(host_input.bytes()[0 .. k * 2]);
    const values = std.mem.bytesAsSlice(u16, input_bytes);
    const output = host_input.bytes()[k * 2 ..][0..4];
    @memset(values, 0x4100);
    try input.copyFromHost(ctx, input_bytes);
    try model.matvec.runGreedy(ctx, input, exact, shortlist, scratch, output, 30);
    try ctx.synchronize();
    // Soft-capping saturates all rows, including the final partial block.
    // The larger raw score in the final row must lose the capped tie.
    try std.testing.expectEqual(@as(u32, 0), std.mem.readInt(u32, output, .little));

    values[0] = 0x7fc0;
    try input.copyFromHost(ctx, input_bytes);
    try model.matvec.runGreedy(ctx, input, exact, shortlist, scratch, output, 30);
    try ctx.synchronize();
    try std.testing.expectEqual(std.math.maxInt(u32), std.mem.readInt(u32, output, .little));

    @memset(values, 0);
    values[0] = 0x4800;
    try input.copyFromHost(ctx, input_bytes);
    try model.matvec.runGreedy(ctx, input, exact, shortlist, scratch, output, 65536);
    try ctx.synchronize();
    try std.testing.expectEqual(@as(u32, rows - 1), std.mem.readInt(u32, output, .little));
    std.debug.print("Packed greedy selection preserved soft-cap ties, non-finite errors and the out-of-range exact scan\n", .{});
}

fn verifyPackedBatchProjection(model: *decoder.Decoder) !void {
    const ctx = model.ctx;
    const width = 3072;
    const columns = 1024;
    const lanes = decoder.decode_batch_rows;
    var host_weights = try buffer.HostBuffer.alloc(ctx, width * columns * 2);
    defer host_weights.free(ctx);
    var host_input = try buffer.HostBuffer.alloc(ctx, width * lanes * 2);
    defer host_input.free(ctx);
    var actual = try buffer.HostBuffer.alloc(ctx, lanes * columns * 2);
    defer actual.free(ctx);
    var expected = try buffer.HostBuffer.alloc(ctx, lanes * columns * 2);
    defer expected.free(ctx);
    var weights = try buffer.DeviceBuffer.alloc(ctx, host_weights.len);
    defer weights.free(ctx);
    var inputs = try buffer.DeviceBuffer.alloc(ctx, host_input.len);
    defer inputs.free(ctx);
    var output = try buffer.DeviceBuffer.alloc(ctx, actual.len);
    defer output.free(ctx);
    errdefer ctx.synchronize() catch {};

    const weight_bits: []u16 = std.mem.bytesAsSlice(u16, @as([]align(2) u8, @alignCast(host_weights.bytes())));
    const input_bits: []u16 = std.mem.bytesAsSlice(u16, @as([]align(2) u8, @alignCast(host_input.bytes())));
    const values = [_]u16{ 0x3f80, 0x3fc0, 0xbf80, 0xbfc0, 0x4000, 0xc000 };
    for (weight_bits, 0..) |*value, index| value.* = values[(index ^ (index >> 9)) % values.len] - 0x0500;
    weight_bits[0] = 0x3f80; // One tile needs the out-of-range exponent path.
    for (input_bits, 0..) |*value, index| value.* = values[(index ^ (index >> 5)) % values.len];
    try weights.copyFromHost(ctx, host_weights.constBytes());
    try inputs.copyFromHost(ctx, host_input.constBytes());
    var matrix = try model.matvec.tryPack(ctx, weights, width, columns, .bf16);
    defer matrix.deinit(ctx);
    try std.testing.expect(matrix.storage.ptr != 0);
    for (0..lanes) |lane| {
        const source: buffer.DeviceBuffer = .{ .ptr = inputs.ptr + lane * width * 2, .len = width * 2, .borrowed = true };
        const destination: buffer.DeviceBuffer = .{ .ptr = output.ptr + lane * columns * 2, .len = columns * 2, .borrowed = true };
        try std.testing.expect(try model.matvec.tryRunPacked(ctx, destination, source, matrix, 0, columns, .bf16));
    }
    try output.copyToHost(ctx, expected.bytes());
    for (2..lanes + 1) |count| {
        try std.testing.expect(try model.matvec.tryRunPackedBatch(ctx, output, inputs, matrix, @intCast(count)));
        try output.copyToHost(ctx, actual.bytes());
        try ctx.synchronize();
        const compared = count * columns * 2;
        try std.testing.expectEqualSlices(u8, expected.constBytes()[0..compared], actual.constBytes()[0..compared]);
        for (0..count) |lane| {
            for ([_]usize{ 0, 1, 13, 461, columns - 1 }) |col| {
                var sum: f32 = 0;
                for (input_bits[lane * width ..][0..width], weight_bits[col * width ..][0..width]) |a, b| {
                    sum += @as(f32, @bitCast(@as(u32, a) << 16)) * @as(f32, @bitCast(@as(u32, b) << 16));
                }
                const bits: u32 = @bitCast(sum);
                const rounded: u16 = @truncate((bits + 0x7fff + ((bits >> 16) & 1)) >> 16);
                try std.testing.expectEqual(rounded, std.mem.readInt(u16, actual.constBytes()[(lane * columns + col) * 2 ..][0..2], .little));
            }
        }
    }
    std.debug.print("Packed batch projection matched row-one BF16 bits and sampled CPU dots for widths 2–4\n", .{});
}

fn verifyBatchedDecode(allocator: std.mem.Allocator, model: *decoder.Decoder) !void {
    if (model.ctx.info.compute_major != 12 or model.ctx.info.compute_minor != 1) return;
    try verifyPackedBatchProjection(model);
    var batched: [decoder.decode_batch_rows]decoder.Request = undefined;
    var scalars: [decoder.decode_batch_rows]decoder.Request = undefined;
    const limits = [_]u32{ 38, 53, 68, 83 };
    var initialized: usize = 0;
    defer for (0..initialized) |lane| {
        batched[lane].deinit() catch @panic("unable to drain batched decode");
        scalars[lane].deinit() catch @panic("unable to drain scalar decode");
    };
    for (&batched, &scalars, limits, 0..) |*member, *scalar, limit, lane| {
        try member.initWithPrefill(allocator, model, limit, decoder.decode_batch_rows);
        scalar.init(allocator, model, limit) catch |err| {
            member.deinit() catch @panic("unable to drain batched decode");
            return err;
        };
        initialized += 1;
        member.use_dense = true;
        scalar.use_dense = true;
        for (0..3 + 12 * lane) |index| {
            const token = head_tokens[index % head_tokens.len];
            try member.append(token);
            try scalar.append(token);
        }
    }
    var requests: [decoder.decode_batch_rows]*decoder.Request = undefined;
    for (&requests, &batched) |*request, *member| request.* = member;
    var tokens: [decoder.decode_batch_rows]u32 = .{ 42, model.text.unpadded_vocab_size, 42, 42 };
    var results: [decoder.decode_batch_rows]u32 = undefined;
    try std.testing.expectError(error.InvalidInkling2Token, decoder.Request.stepGreedyBatch(&requests, &tokens, &results));
    const duplicate = [_]*decoder.Request{ requests[0], requests[0] };
    const valid_tokens = [_]u32{ 42, 42 };
    try std.testing.expectError(error.InvalidInkling2DecodeBatch, decoder.Request.stepGreedyBatch(&duplicate, &valid_tokens, results[0..2]));
    model.ctx.enableRuntimeObservation();
    const observation = model.ctx.observation.load(.acquire) orelse return error.MissingCudaObservation;
    const prior = [_]usize{ requests[0].position(), requests[1].position() };
    @memset(&results, std.math.maxInt(u32));
    try requests[1].kv.prepareAppend(1);
    const rollback_fences = observation.counterValue("host_stream_synchronizations");
    try std.testing.expectError(error.KvAppendPending, decoder.Request.stepGreedyBatch(requests[0..2], &valid_tokens, results[0..2]));
    try std.testing.expectEqual(rollback_fences + 1, observation.counterValue("host_stream_synchronizations"));
    try requests[1].kv.abort();
    for (requests[0..2], prior, results[0..2]) |member, position, output| {
        try std.testing.expectEqual(position, member.position());
        try std.testing.expectEqual(std.math.maxInt(u32), output);
    }
    for (0..24) |index| {
        const lanes = 2 + index % (decoder.decode_batch_rows - 1);
        for (tokens[0..lanes], 0..) |*token, lane| token.* = head_tokens[(index + lane * 7) % head_tokens.len];
        const before_fences = observation.counterValue("host_stream_synchronizations");
        try decoder.Request.stepGreedyBatch(requests[0..lanes], tokens[0..lanes], results[0..lanes]);
        if (index >= decoder.decode_batch_rows) try std.testing.expectEqual(before_fences + 1, observation.counterValue("host_stream_synchronizations"));
        for (batched[0..lanes], scalars[0..lanes], tokens[0..lanes], results[0..lanes]) |*member, *scalar, token, actual| {
            try std.testing.expectEqual(try scalar.stepGreedy(token), actual);
            try std.testing.expectEqual(scalar.position(), member.position());
        }
    }
    std.debug.print("Inkling batched decode matched scalar streams at 24 heterogeneous positions with 2 to 4 lanes\n", .{});
}

fn verifyPrefillAdmission(model: *decoder.Decoder) !void {
    const memory = @import("runtime/tier/memory.zig");
    const serving = @import("architectures/inkling2_session.zig");
    var controller: memory.AdmissionController = .{};
    var session: @import("backends/session.zig").Session = .{ .ptr = &controller, .vtable = undefined, .run_admission = .{
        .controller = &controller,
        .backend_class = .gpu,
        .limits = .{},
        .static_workspace_bytes = 0,
        .check_live_memory = false,
    } };
    const context = 8192;
    const preferred = try decoder.RequestPlan.init(model, context, decoder.preferredPrefillRows(context, true));
    for ([_]u32{ preferred.chunk_rows, decoder.prefill_chunk_rows }) |rows| {
        const plan = try decoder.RequestPlan.init(model, context, rows);
        const amount = try plan.memory(false, false);
        session.run_admission.?.limits.combined_limit_bytes = amount.host + amount.kv + amount.workspace;
        var admitted = try serving.admitPrefill(session, preferred, false, false, 0, 0);
        defer admitted.permit.deinit();
        try std.testing.expectEqual(rows, admitted.plan.chunk_rows);
        try std.testing.expectEqual(amount.workspace, controller.snapshot().backend_scratch_bytes);
    }
    session.run_admission.?.limits.combined_limit_bytes -= 1;
    try std.testing.expectError(error.ResourceLimitExceeded, serving.admitPrefill(session, preferred, false, false, 0, 0));
    // A peer can occupy capacity even when the wide plan fits in isolation.
    var failure: memory.AdmissionFailure = .{};
    session = session.withAdmissionFailure(&failure);
    const wide = try preferred.memory(false, false);
    session.run_admission.?.limits.combined_limit_bytes = wide.host + wide.kv + wide.workspace;
    {
        var peer = try session.admitRetainedStateWithWorkspace(0, 0, 1);
        defer peer.deinit();
        var admitted = try serving.admitPrefill(session, preferred, false, false, 0, 0);
        defer admitted.permit.deinit();
        try std.testing.expectEqual(decoder.prefill_chunk_rows, admitted.plan.chunk_rows);
        try std.testing.expect(failure.contentionSnapshot() == null);
    }
    try std.testing.expectEqualDeep(memory.AdmissionAmounts{}, controller.snapshot());
}

test "CUDA Inkling 2 runs the fixed loop with all released text weights" {
    try built_architectures.skipUnless(.inkling2);
    const allocator = std.testing.allocator;
    const dir = platform.env.getenv("ANTFLY_INKLING2_MODEL_DIR") orelse return error.Inkling2FixtureRequired;
    var source = try checkpoint.Checkpoint.open(allocator, dir);
    defer source.deinit();
    var ctx = try Context.initDefault();
    defer ctx.deinit();
    const load_start = platform.time.monotonicNs();
    if (platform.env.getenv("ANTFLY_INKLING2_INT8_QUALIFICATION")) |path| {
        const dir_handle = try std.Io.Dir.openDirAbsolute(std.testing.io, path, .{});
        defer dir_handle.close(std.testing.io);
        var trial = try decoder.Decoder.load(allocator, &ctx, &source, .{
            .pack_attention_weights = true,
            .attention_pack_mode = .int8,
        });
        defer trial.deinit();
        try exportQualificationLogits(allocator, &trial, dir_handle);
        var encoder = try vision.Vision.load(&ctx, &source);
        defer encoder.deinit();
        var pixels: [57 * 62 * 3]u8 = undefined;
        for (&pixels, 0..) |*pixel, i| pixel.* = @truncate(i * 17);
        var image = try encoder.encodeRgb(&trial.blas, &pixels, 57, 62);
        defer image.deinit(&ctx);
        try exportQualificationImage(allocator, &trial, image, dir_handle);
        return;
    }
    var model = try decoder.Decoder.load(allocator, &ctx, &source, .{ .pack_attention_weights = true, .retain_raw_head = true, .prepare_greedy = true });
    defer model.deinit();
    std.debug.print("Inkling resident text model loaded in {d:.3}s, {d} weight layers, {d} visits\n", .{
        @as(f64, @floatFromInt(platform.time.monotonicNs() - load_start)) / 1e9, model.loaded_layers, model.schedule.len,
    });
    var request: decoder.Request = undefined;
    try verifyPrefillAdmission(&model);
    const context_limit = 18;
    const plan = try decoder.RequestPlan.init(&model, context_limit, 1);
    const amounts = try plan.memory(false, false);
    const before = ctx.device_allocations.snapshot().physical_live;
    try request.initWithPlan(allocator, plan);
    defer request.deinit() catch @panic("unable to drain Inkling decode request");
    try std.testing.expectEqual(plan.workspace.bytes, request.command_workspace.allocation_bytes);
    try std.testing.expectEqual(plan.workspace.bytes + plan.shortlist_bytes, amounts.workspace);
    for (request.temps) |view| {
        if (view.len == 0) continue;
        try std.testing.expect(view.borrowed and view.ptr >= request.command_workspace.ptr);
        try std.testing.expect(view.ptr - request.command_workspace.ptr + view.len <= plan.workspace.bytes);
    }
    const added = ctx.device_allocations.snapshot().physical_live - before;
    try std.testing.expectEqual(amounts.kv + plan.workspace.bytes + request.shortlist_workspace.len, added);
    try std.testing.expectError(error.InvalidInkling2Token, request.step(model.text.unpadded_vocab_size));
    try std.testing.expectEqual(@as(usize, 0), request.position());
    var token: u32 = 42;
    var first_peak: f32 = 0;
    for (1..context_limit + 1) |position| {
        const start = platform.time.monotonicNs();
        const logits = try request.step(token);
        const elapsed_ms = @as(f64, @floatFromInt(platform.time.monotonicNs() - start)) / 1e6;
        try std.testing.expectEqual(@as(usize, model.text.unpadded_vocab_size), logits.len);
        try std.testing.expectEqual(position, request.position());
        const next = try topToken(logits, model.text.final_logit_softcapping);
        try std.testing.expect(logits[next] > 0);
        if (position == 1) first_peak = logits[next] else try std.testing.expect(first_peak != logits[next]);
        if (position <= 3 or position >= 17) std.debug.print("Inkling text position={d} token={d} next={d} peak={d:.5} latency_ms={d:.3}\n", .{ position, token, next, logits[next], elapsed_ms });
        token = next;
    }
    try std.testing.expectError(error.KvCapacityTooSmall, request.step(token));
    try std.testing.expectEqual(@as(usize, context_limit), request.position());
    const qualification_dir = if (platform.env.getenv("ANTFLY_INKLING2_QUALIFICATION_DIR")) |path|
        try std.Io.Dir.openDirAbsolute(std.testing.io, path, .{})
    else
        null;
    const long_qualification = platform.env.getenv("ANTFLY_INKLING2_QUALIFICATION_LONG") != null;
    defer if (qualification_dir) |dir_handle| dir_handle.close(std.testing.io);
    try verifyBatchedDecode(allocator, &model);
    try verifyReplay(allocator, &model, if (long_qualification) model.text.sliding_window_size else 130);
    try verifyOutputHead(allocator, &model);
    try verifyPackedWeights(allocator, &model);
    try verifyGreedyShortlist(allocator, &model);
    if (qualification_dir) |dir_handle| try exportQualificationLogits(allocator, &model, dir_handle);
    if (ctx.info.compute_major == 12 and ctx.info.compute_minor == 1) {
        try verifyInitialGreedyReplay(allocator, &model);
        try verifyPrefillWidths(allocator, &model, qualification_dir);
        try verifyPagedPrefill(allocator, &model, qualification_dir);
    }

    var encoder = try vision.Vision.load(&ctx, &source);
    defer encoder.deinit();
    const width = 57;
    const height = 62;
    var pixels: [width * height * 3]u8 = undefined;
    for (&pixels, 0..) |*value, i| value.* = @truncate(i * 17);
    var image = try encoder.encodeRgb(&model.blas, &pixels, width, height);
    defer image.deinit(&ctx);
    try std.testing.expectEqual(@as(u32, 4), image.rows);
    try std.testing.expectError(error.InvalidInkling2ImageRow, image.row(image.rows));
    var multimodal: decoder.Request = undefined;
    try multimodal.init(allocator, &model, image.rows + 1);
    defer multimodal.deinit() catch @panic("unable to drain Inkling multimodal request");
    for (0..image.rows) |i| try multimodal.appendEmbedding(try image.row(@intCast(i)));
    const image_logits = try multimodal.step(42);
    const image_next = try topToken(image_logits, model.text.final_logit_softcapping);
    try std.testing.expectEqual(@as(usize, 5), multimodal.position());
    try std.testing.expect(image_logits[image_next] != first_peak);
    std.debug.print("Inkling vision layers=23 image={d}x{d} projected_rows={d} next={d} peak={d:.5}\n", .{
        width, height, image.rows, image_next, image_logits[image_next],
    });
    if (qualification_dir) |dir_handle| try exportQualificationImage(allocator, &model, image, dir_handle);
    if (ctx.info.compute_major == 12 and ctx.info.compute_minor <= 1) try verifyBatchedImagePrefill(allocator, &model, &encoder);
    if (ctx.info.compute_major == 12 and ctx.info.compute_minor == 1) {
        if (source.config.value.mtp_config) |config| {
            try verifyDSparkTransactions(allocator, &model, dir, config, 64);
            try verifyDSparkTransactions(allocator, &model, dir, config, model.text.log_scaling_n_floor + 1);
        }
    }
    if (long_qualification) {
        try verifyLongContext(allocator, &model);
        try verifyLongGreedyReplay(allocator, &model);
    }
}

const dense_matvec = @import("ops/cuda/dense_bf16_matvec.zig");

test {
    try built_architectures.skipUnless(.inkling2);
    _ = @import("ops/cuda/paged_relative_attention.zig");
}

fn bf16Bits(value: f32) u16 {
    const bits: u32 = @bitCast(value);
    return @intCast((bits +% 0x7fff +% ((bits >> 16) & 1)) >> 16);
}

fn bf16Value(bits: u16) f32 {
    return @bitCast(@as(u32, bits) << 16);
}

/// The Q8 block every kernel must reproduce: the absolute maximum over 127
/// rounded to F16, codes rounded to nearest even and clamped to 127.
fn q8Reference(weights: []const u16, restored: []u16, products: []f64) void {
    var block: usize = 0;
    while (block < weights.len) : (block += 32) {
        var max_value: f32 = 0;
        for (weights[block..][0..32]) |bits| max_value = @max(max_value, @abs(bf16Value(bits)));
        const scale: f32 = @floatCast(@as(f16, @floatCast(max_value / 127.0)));
        for (weights[block..][0..32], restored[block..][0..32], products[block..][0..32]) |bits, *out, *product| {
            const ratio = if (scale == 0) 0 else bf16Value(bits) / scale;
            // Round to nearest even, as CUDA's rintf.
            const nearest = if (@abs(ratio - @trunc(ratio)) == 0.5) 2 * @round(ratio / 2) else @round(ratio);
            // Integer codes carry no negative zero.
            const rounded: f32 = @floatFromInt(@as(i8, @intFromFloat(std.math.clamp(nearest, -127, 127))));
            out.* = bf16Bits(rounded * scale);
            product.* = @as(f64, rounded) * scale;
        }
    }
}

test "CUDA Q8 block attention projections restore, project, segment and batch" {
    try built_architectures.skipUnless(.inkling2);
    const allocator = std.testing.allocator;
    var ctx = Context.initDefault() catch return error.SkipZigTest;
    defer ctx.deinit();
    if (ctx.info.compute_major != 12 or ctx.info.compute_minor > 1) return error.SkipZigTest;
    var dense: dense_matvec.Module = .{};
    defer dense.deinit(&ctx);
    var prng = std.Random.DefaultPrng.init(0x51ab);
    const random = prng.random();
    // Both shapes leave at least 1,024 rows past the sliced offset.
    for ([_][2]u32{ .{ 2304, 1032 }, .{ 3072, 1040 } }) |shape| {
        const k = shape[0];
        const n = shape[1];
        const elements = @as(usize, k) * n;
        const weights = try allocator.alloc(u16, elements);
        defer allocator.free(weights);
        for (weights, 0..) |*bits, i| {
            // Vary the block magnitude, include zero blocks and exact halves.
            const magnitude: f32 = if (i / 32 % 97 == 5) 0 else std.math.pow(f32, 2, @as(f32, @floatFromInt(i / 32 % 13)) - 12);
            bits.* = bf16Bits(random.floatNorm(f32) * magnitude);
        }
        const restored_reference = try allocator.alloc(u16, elements);
        defer allocator.free(restored_reference);
        const products = try allocator.alloc(f64, elements);
        defer allocator.free(products);
        q8Reference(weights, restored_reference, products);
        var raw = try buffer.DeviceBuffer.alloc(&ctx, elements * 2);
        defer raw.free(&ctx);
        try raw.copyFromHost(&ctx, std.mem.sliceAsBytes(weights));
        var matrix = try dense.tryPackQ8Blocks(&ctx, raw, k, n);
        defer matrix.deinit(&ctx);
        try std.testing.expect(matrix.storage.len == elements + elements / 16);

        // Restore rows from a warp-aligned offset: the BF16 products.
        const first_row: u32 = 8;
        const restored = try allocator.alloc(u16, elements);
        defer allocator.free(restored);
        var restore = try buffer.DeviceBuffer.alloc(&ctx, elements * 2);
        defer restore.free(&ctx);
        try dense.restoreBf16(&ctx, restore, matrix, first_row, n - first_row);
        try restore.copyToHost(&ctx, std.mem.sliceAsBytes(restored[0 .. (n - first_row) * k]));
        try ctx.synchronize();
        try std.testing.expectEqualSlices(u16, restored_reference[first_row * k ..], restored[0 .. (n - first_row) * k]);

        // One row against the f64 sum over the exact products.
        const rows_in = 4;
        const inputs = try allocator.alloc(u16, @as(usize, k) * rows_in);
        defer allocator.free(inputs);
        for (inputs) |*bits| bits.* = bf16Bits(random.floatNorm(f32));
        var input = try buffer.DeviceBuffer.alloc(&ctx, inputs.len * 2);
        defer input.free(&ctx);
        try input.copyFromHost(&ctx, std.mem.sliceAsBytes(inputs));
        var output = try buffer.DeviceBuffer.alloc(&ctx, @as(usize, n) * rows_in * 2);
        defer output.free(&ctx);
        const single = try allocator.alloc(u16, @as(usize, n) * rows_in);
        defer allocator.free(single);
        for (0..rows_in) |lane| {
            const source: buffer.DeviceBuffer = .{ .ptr = input.ptr + lane * k * 2, .len = k * 2, .borrowed = true };
            const destination: buffer.DeviceBuffer = .{ .ptr = output.ptr + lane * n * 2, .len = n * 2, .borrowed = true };
            try std.testing.expect(try dense.tryRunPacked(&ctx, destination, source, matrix, 0, n, .bf16));
        }
        try output.copyToHost(&ctx, std.mem.sliceAsBytes(single));
        try ctx.synchronize();
        var max_error: f64 = 0;
        for (0..rows_in) |lane| for (0..n) |row| {
            var sum: f64 = 0;
            for (0..k) |j| sum += products[row * k + j] * bf16Value(inputs[lane * k + j]);
            const got: f64 = bf16Value(single[lane * n + row]);
            // BF16 publication plus F32 accumulation.
            try std.testing.expect(@abs(got - sum) <= @abs(sum) * 0x1p-8 + 1e-6);
            max_error = @max(max_error, @abs(got - sum));
        };
        // A sliced matvec reads the same packets as the full one.
        var slice_out = try buffer.DeviceBuffer.alloc(&ctx, @as(usize, n - first_row) * 2);
        defer slice_out.free(&ctx);
        const source0: buffer.DeviceBuffer = .{ .ptr = input.ptr, .len = k * 2, .borrowed = true };
        try std.testing.expect(try dense.tryRunPacked(&ctx, slice_out, source0, matrix, first_row, n - first_row, .bf16));
        const sliced = try allocator.alloc(u16, n - first_row);
        defer allocator.free(sliced);
        try slice_out.copyToHost(&ctx, std.mem.sliceAsBytes(sliced));
        try ctx.synchronize();
        try std.testing.expectEqualSlices(u16, single[first_row..n], sliced);
        if (k == 2304) {
            // Segments select an input by output row; each equals its own matvec.
            const ends = [_]u32{ 520, 260, n - 780 };
            const segment_inputs = [3]buffer.DeviceBuffer{
                .{ .ptr = input.ptr, .len = k * 2, .borrowed = true },
                .{ .ptr = input.ptr + k * 2, .len = k * 2, .borrowed = true },
                .{ .ptr = input.ptr + 2 * k * 2, .len = k * 2, .borrowed = true },
            };
            try std.testing.expect(try dense.tryRunSegmented(&ctx, output, segment_inputs, matrix, ends));
            const segmented = try allocator.alloc(u16, n);
            defer allocator.free(segmented);
            try output.copyToHost(&ctx, std.mem.sliceAsBytes(segmented));
            try ctx.synchronize();
            for (0..n) |row| {
                const lane: usize = if (row < 520) 0 else if (row < 780) 1 else 2;
                try std.testing.expectEqual(single[lane * n + row], segmented[row]);
            }
        } else {
            // Batched rows reuse each packet and keep every row's bits.
            for (2..rows_in + 1) |batch| {
                try std.testing.expect(try dense.tryRunPackedBatch(&ctx, output, input, matrix, @intCast(batch)));
                const batched = try allocator.alloc(u16, n * batch);
                defer allocator.free(batched);
                try output.copyToHost(&ctx, std.mem.sliceAsBytes(batched));
                try ctx.synchronize();
                try std.testing.expectEqualSlices(u16, single[0 .. n * batch], batched);
            }
        }
        std.debug.print("Q8 block matvec k={d} n={d}: restore exact, max error {d:.6} against the f64 products\n", .{ k, n, max_error });
    }
}

test "CUDA Inkling 2 Q8 block attention keeps one weight copy and follows the BF16 logits" {
    try built_architectures.skipUnless(.inkling2);
    const allocator = std.testing.allocator;
    const dir = platform.env.getenv("ANTFLY_INKLING2_MODEL_DIR") orelse return error.Inkling2FixtureRequired;
    var source = try checkpoint.Checkpoint.open(allocator, dir);
    defer source.deinit();
    var ctx = try Context.initDefault();
    defer ctx.deinit();
    if (ctx.info.compute_major != 12 or ctx.info.compute_minor != 1) return error.SkipZigTest;
    const vocab = source.config.value.text_config.unpadded_vocab_size;
    const reference = try allocator.alloc(f32, vocab * head_tokens.len);
    defer allocator.free(reference);
    var resident: [2]usize = undefined;
    for ([_]dense_matvec.PackMode{ .lossless_bf16, .q8_blocks }, 0..) |mode, pass| {
        const before = ctx.device_allocations.snapshot().physical_live;
        var model = try decoder.Decoder.load(allocator, &ctx, &source, .{ .pack_attention_weights = true, .attention_pack_mode = mode });
        defer model.deinit();
        resident[pass] = ctx.device_allocations.snapshot().physical_live - before;
        const cap = model.text.final_logit_softcapping;
        for (&model.layers) |*layer| {
            try std.testing.expectEqual(mode == .q8_blocks, layer.attn.raw_released);
            try std.testing.expectEqual(mode, layer.attn.packed_input_weights.mode);
            if (mode == .q8_blocks) try std.testing.expectEqual(@as(usize, 0), layer.attn.packed_projection.ptr);
        }
        var request: decoder.Request = undefined;
        try request.init(allocator, &model, head_tokens.len);
        defer request.deinit() catch @panic("unable to drain Inkling Q8 attention request");
        request.use_dense = true;
        var max_delta: f32 = 0;
        var near_ties: usize = 0;
        var widest_tie: f32 = 0;
        for (head_tokens, 0..) |token, index| {
            const logits = try request.step(token);
            const expected = reference[index * vocab ..][0..vocab];
            if (mode == .lossless_bf16) {
                @memcpy(expected, logits);
                continue;
            }
            for (expected, logits) |a, b| max_delta = @max(max_delta, @abs(a - b));
            const want = try topToken(expected, cap);
            const got = try topToken(logits, cap);
            // A different winner is allowed only inside the BF16 margin.
            if (want != got) {
                widest_tie = @max(widest_tie, expected[want] - expected[got]);
                near_ties += 1;
            }
        }
        if (mode == .lossless_bf16) continue;
        std.debug.print("Inkling Q8 block attention: max logit delta {d:.4} over {d} steps, {d} different winners (BF16 margin up to {d:.4}), resident {d} MiB against {d} MiB\n", .{
            max_delta, head_tokens.len, near_ties, widest_tie, resident[1] >> 20, resident[0] >> 20,
        });
        try std.testing.expect(widest_tie < 0.25);
        try std.testing.expect(max_delta < 2.0);
        // Prefill restores the BF16 products for its GEMMs.
        var prefill: decoder.Request = undefined;
        try prefill.initWithPrefill(allocator, &model, head_tokens.len, 8);
        defer prefill.deinit() catch @panic("unable to drain Inkling Q8 attention prefill");
        prefill.use_dense = true;
        try prefill.appendTokens(head_tokens[0 .. head_tokens.len - 1]);
        const logits = try prefill.step(head_tokens[head_tokens.len - 1]);
        var prefill_delta: f32 = 0;
        const last = reference[(head_tokens.len - 1) * vocab ..][0..vocab];
        for (last, logits) |a, b| prefill_delta = @max(prefill_delta, @abs(a - b));
        std.debug.print("Inkling Q8 block attention prefill: max logit delta {d:.4} against BF16 decode\n", .{prefill_delta});
        try std.testing.expectEqual(try topToken(last, cap), try topToken(logits, cap));
        try std.testing.expect(prefill_delta < 4.0);
        try std.testing.expect(resident[0] - resident[1] > 1 << 30);
    }
}

const built_architectures = @import("architectures/built.zig");
