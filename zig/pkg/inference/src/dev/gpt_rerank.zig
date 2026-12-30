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

//! `gpt rerank --model <dir> --input <file.json> [--batch B] [--repeat N]
//! [--vary] [--eager] [--backend native|metal|cuda]`: one query against N documents through the
//! reranking pipeline a served Qwen3 generative reranker uses (pointwise
//! yes/no scoring, `--batch` pairs per forward, 8 like the server).
//!
//! The input file is `{"query": "...", "documents": ["...", ...]}`. Prints
//! each pass's wall time, the median and minimum, the longest prompt in
//! tokens and the first pass's raw scores, so another runtime's scores for
//! the same pairs can be compared by order and difference. `--vary` gives
//! every pass new padded widths, as a stream of distinct requests has.
//! The forward runs through the model's plans, or eagerly with `--eager`.

const std = @import("std");
const direct = @import("direct.zig");
const session_factory = @import("../architectures/session_factory.zig");
const reranking = @import("../pipelines/reranking.zig");
const qwen3vl_reranker = @import("../architectures/qwen3vl_reranker.zig");

const Input = struct {
    query: []const u8,
    documents: []const []const u8,
};

pub fn rerank(allocator: std.mem.Allocator, io: std.Io, args: direct.Args) anyerror!void {
    var input_path: ?[]const u8 = null;
    var batch: usize = 8;
    var vary = false;
    var eager = false;
    var rest: std.ArrayListUnmanaged([]const u8) = .empty;
    defer rest.deinit(allocator);
    var i: usize = 0;
    while (i < args.rest.len) : (i += 1) {
        const arg = args.rest[i];
        if (std.mem.eql(u8, arg, "--vary")) {
            vary = true;
        } else if (std.mem.eql(u8, arg, "--eager")) {
            eager = true;
        } else if (std.mem.eql(u8, arg, "--input") or std.mem.eql(u8, arg, "--batch")) {
            i += 1;
            if (i >= args.rest.len) return error.MissingArgument;
            if (std.mem.eql(u8, arg, "--input")) {
                input_path = args.rest[i];
            } else {
                batch = @max(1, try std.fmt.parseInt(usize, args.rest[i], 10));
            }
        } else try rest.append(allocator, arg);
    }
    const common = try direct.Common.parse(rest.items);
    const path = input_path orelse {
        std.debug.print("gpt rerank needs --input <file.json>\n", .{});
        return error.InvalidArguments;
    };
    const bytes = try std.Io.Dir.cwd().readFileAlloc(io, path, allocator, .limited(256 * 1024 * 1024));
    defer allocator.free(bytes);
    const parsed = try std.json.parseFromSlice(Input, allocator, bytes, .{ .ignore_unknown_fields = true });
    defer parsed.deinit();
    const input = parsed.value;
    if (input.documents.len == 0) return error.InvalidArguments;

    const model = try direct.Model.open(allocator, io, args.model, common.backend);
    defer model.deinit();
    const man = &model.manifest;
    if (!man.isQwen3GenerativeReranker()) {
        std.debug.print("gpt rerank needs a Qwen3 generative reranker\n", .{});
        return error.InvalidArguments;
    }
    if (eager) session_factory.disableSessionPlans(model.session);
    std.debug.print("load_ms={d:.1}\n", .{@as(f64, @floatFromInt(model.load_ns)) / std.time.ns_per_ms});

    var pipeline = reranking.RerankingPipeline.init(allocator, model.session, model.tokenizer(), .{
        .max_length = @min(man.maxTextSequenceLength(), qwen3vl_reranker.default_max_length),
        .mode = .generative_yes_no,
        .batch_size = batch,
        .single_text_encoding = .generation,
        .generative_prompt_profile = if (man.isQwen3TextReranker()) .qwen3_text else .qwen3_vl,
        .add_bos_token = man.add_bos_token,
    });

    var times: std.ArrayListUnmanaged(f64) = .empty;
    defer times.deinit(allocator);
    var first: ?[]f32 = null;
    defer if (first) |scores| allocator.free(scores);
    // `--vary`: pass p drops its last 3p characters from every document, so
    // each pass brings new padded widths as distinct requests do; scores are
    // then compared only between arms, not between passes.
    const varied = try allocator.alloc([]const u8, input.documents.len);
    defer allocator.free(varied);
    for (0..common.repeat) |pass| {
        for (input.documents, varied) |document, *out| {
            const cut = if (vary) @min(document.len -| 1, pass * 3) else 0;
            out.* = document[0 .. document.len - cut];
        }
        const started = std.Io.Clock.awake.now(io);
        const scores = try pipeline.rerank(input.query, varied);
        const ms = direct.elapsedMs(io, started);
        try times.append(allocator, ms);
        std.debug.print("pass {d}: {d:.2} ms\n", .{ pass, ms });
        if (first == null) first = scores else if (vary) allocator.free(scores) else {
            for (first.?, scores) |a, b| if (a != b) {
                std.debug.print("pass {d}: scores differ from pass 0\n", .{pass});
                break;
            };
            allocator.free(scores);
        }
    }

    const longest = try pipeline.maxInputTokensPerItem(input.query, input.documents);
    const sorted = try allocator.dupe(f64, times.items);
    defer allocator.free(sorted);
    std.mem.sort(f64, sorted, {}, std.sort.asc(f64));
    const warm = if (sorted.len > 1) times.items[1..] else times.items;
    const warm_sorted = try allocator.dupe(f64, warm);
    defer allocator.free(warm_sorted);
    std.mem.sort(f64, warm_sorted, {}, std.sort.asc(f64));
    std.debug.print("docs={d} batch={d} longest_tokens={d} first_ms={d:.2} warm_median_ms={d:.2} warm_min_ms={d:.2}\n", .{
        input.documents.len,
        batch,
        longest,
        times.items[0],
        warm_sorted[warm_sorted.len / 2],
        warm_sorted[0],
    });
    var hasher = std.hash.Wyhash.init(0);
    hasher.update(std.mem.sliceAsBytes(first.?));
    std.debug.print("scores_hash={x}\nscores:", .{hasher.final()});
    for (first.?) |score| std.debug.print(" {d:.6}", .{score});
    std.debug.print("\n", .{});
}
