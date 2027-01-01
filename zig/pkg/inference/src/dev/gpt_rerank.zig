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
//! [--vary] [--eager] [--q8-tc] [--backend native|metal|cuda]`: one query against N documents through the
//! reranking pipeline a served Qwen3 generative reranker uses (pointwise
//! yes/no scoring, `--batch` pairs per forward, 8 like the server).
//!
//! The input file is `{"query": "...", "documents": ["...", ...]}`. Prints
//! each pass's wall time, the median and minimum, the longest prompt in
//! tokens and the first pass's raw scores, so another runtime's scores for
//! the same pairs can be compared by order and difference. `--vary` gives
//! every pass new padded widths, as a stream of distinct requests has.
//! The forward runs through the model's plans, or eagerly with `--eager`;
//! `--compare` times both arms in one process. `--input` may repeat: every
//! input runs against the one loaded model.
//! `"image_documents": [{"text": "...", "images": ["a.png"]}]` in the input
//! scores image documents through the Qwen3-VL multimodal pipeline instead.

const std = @import("std");
const direct = @import("direct.zig");
const session_factory = @import("../architectures/session_factory.zig");
const reranking = @import("../pipelines/reranking.zig");
const qwen3vl_reranker = @import("../architectures/qwen3vl_reranker.zig");
const multimodal = @import("../pipelines/qwen3vl_multimodal_reranker.zig");

const ImageDocument = struct {
    text: []const u8 = "",
    images: []const []const u8,
};

const Input = struct {
    query: []const u8,
    documents: []const []const u8 = &.{},
    image_documents: []const ImageDocument = &.{},
};

pub fn rerank(allocator: std.mem.Allocator, io: std.Io, args: direct.Args) anyerror!void {
    var inputs: std.ArrayListUnmanaged([]const u8) = .empty;
    defer inputs.deinit(allocator);
    var batch: usize = 8;
    var vary = false;
    var eager = false;
    var compare = false;
    var q8_tc = false;
    var rest: std.ArrayListUnmanaged([]const u8) = .empty;
    defer rest.deinit(allocator);
    var i: usize = 0;
    while (i < args.rest.len) : (i += 1) {
        const arg = args.rest[i];
        if (std.mem.eql(u8, arg, "--vary")) {
            vary = true;
        } else if (std.mem.eql(u8, arg, "--eager")) {
            eager = true;
        } else if (std.mem.eql(u8, arg, "--compare")) {
            compare = true;
        } else if (std.mem.eql(u8, arg, "--q8-tc")) {
            q8_tc = true;
        } else if (std.mem.eql(u8, arg, "--input") or std.mem.eql(u8, arg, "--batch")) {
            i += 1;
            if (i >= args.rest.len) return error.MissingArgument;
            if (std.mem.eql(u8, arg, "--input")) {
                try inputs.append(allocator, args.rest[i]);
            } else {
                batch = @max(1, try std.fmt.parseInt(usize, args.rest[i], 10));
            }
        } else try rest.append(allocator, arg);
    }
    const common = try direct.Common.parse(rest.items);
    if (inputs.items.len == 0) {
        std.debug.print("gpt rerank needs --input <file.json>\n", .{});
        return error.InvalidArguments;
    }

    const model = try direct.Model.open(allocator, io, args.model, common.backend);
    defer model.deinit();
    const man = &model.manifest;
    if (!man.isQwen3GenerativeReranker()) {
        std.debug.print("gpt rerank needs a Qwen3 generative reranker\n", .{});
        return error.InvalidArguments;
    }
    std.debug.print("load_ms={d:.1}\n", .{@as(f64, @floatFromInt(model.load_ns)) / std.time.ns_per_ms});
    if (q8_tc) session_factory.setCudaQ8ActivationTiles(model.session, false);

    // `--compare` times every input planned, then every input eagerly, in
    // this one process; plans cannot be turned back on once off.
    const arms: []const Arm = if (compare) &.{ .planned, .eager } else if (eager) &.{.eager} else &.{.planned};
    for (arms) |arm| {
        if (arm == .eager and model.session.backend() == .native) {
            std.debug.print("arm=eager skipped: native text rerankers score only through their plan\n", .{});
            continue;
        }
        if (arm == .eager) session_factory.disableSessionPlans(model.session);
        for (inputs.items) |path| {
            const bytes = try std.Io.Dir.cwd().readFileAlloc(io, path, allocator, .limited(256 * 1024 * 1024));
            defer allocator.free(bytes);
            const parsed = try std.json.parseFromSlice(Input, allocator, bytes, .{ .ignore_unknown_fields = true });
            defer parsed.deinit();
            const input = parsed.value;
            if (input.documents.len == 0 and input.image_documents.len == 0) return error.InvalidArguments;
            std.debug.print("arm={s} input={s}\n", .{ @tagName(arm), path });
            if (input.image_documents.len != 0) {
                try rerankImages(allocator, io, model, input, common.repeat, batch, arm == .planned);
            } else {
                try rerankTexts(allocator, io, model, input, batch, common.repeat, vary);
            }
        }
    }
}

const Arm = enum { planned, eager };

fn rerankTexts(allocator: std.mem.Allocator, io: std.Io, model: *direct.Model, input: Input, batch: usize, repeat: usize, vary: bool) !void {
    const man = &model.manifest;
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
    for (0..repeat) |pass| {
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
    const warm_sorted = try allocator.dupe(f64, if (times.items.len > 1) times.items[1..] else times.items);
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

/// Image documents, scored through the Qwen3-VL multimodal reranking
/// pipeline as the server scores a request's image documents: `--batch` to
/// a forward, ordered by prompt length.
fn rerankImages(allocator: std.mem.Allocator, io: std.Io, model: *direct.Model, input: Input, repeat: usize, batch: usize, planned: bool) !void {
    const man = &model.manifest;
    const projector_path = man.gguf_projector_path orelse return error.MissingQwen3VlProjector;
    const gpt_config = session_factory.getGptConfig(model.session) orelse return error.MissingDecoderConfig;
    var image_bytes: std.ArrayListUnmanaged([]u8) = .empty;
    defer {
        for (image_bytes.items) |item| allocator.free(item);
        image_bytes.deinit(allocator);
    }
    var contents: std.ArrayListUnmanaged([]u8) = .empty;
    defer {
        for (contents.items) |item| allocator.free(item);
        contents.deinit(allocator);
    }
    const spans = try allocator.alloc([2]usize, input.image_documents.len);
    defer allocator.free(spans);
    for (input.image_documents, spans) |document, *span| {
        span.* = .{ image_bytes.items.len, document.images.len };
        var content: std.ArrayListUnmanaged(u8) = .empty;
        errdefer content.deinit(allocator);
        for (document.images) |image_path| {
            try image_bytes.append(allocator, try std.Io.Dir.cwd().readFileAlloc(io, image_path, allocator, .limited(64 * 1024 * 1024)));
            try content.appendSlice(allocator, qwen3vl_reranker.image_marker);
        }
        try content.appendSlice(allocator, document.text);
        try contents.append(allocator, try content.toOwnedSlice(allocator));
    }
    const images: []const []const u8 = @ptrCast(image_bytes.items);
    var cb = try session_factory.getComputeBackend(model.session, allocator);
    defer cb.deinit();
    cb.execution_control = .{ .native_call_policy = .in_process, .io = io };
    var pipeline = try multimodal.Pipeline.init(allocator, &cb, model.tokenizer(), gpt_config, projector_path, .{
        .max_length = @min(man.maxTextSequenceLength(), qwen3vl_reranker.default_max_length),
        .batch_size = batch,
        .planned = planned,
    });
    const documents = try allocator.alloc(multimodal.Document, input.image_documents.len);
    defer allocator.free(documents);
    for (documents, contents.items, spans) |*document, content, span| document.* = .{ .content = content, .images = images[span[0]..][0..span[1]] };
    const results = try allocator.alloc(multimodal.ScoreResult, input.image_documents.len);
    defer allocator.free(results);
    const scores = try allocator.alloc(f32, input.image_documents.len);
    defer allocator.free(scores);
    var times: std.ArrayListUnmanaged(f64) = .empty;
    defer times.deinit(allocator);
    var tokens: usize = 0;
    for (0..repeat) |pass| {
        const started = std.Io.Clock.awake.now(io);
        tokens = 0;
        try pipeline.scoreDocuments(input.query, documents, results);
        for (results, scores) |result, *score| {
            score.* = result.score;
            tokens += result.prompt_tokens;
        }
        const ms = direct.elapsedMs(io, started);
        try times.append(allocator, ms);
        std.debug.print("pass {d}: {d:.2} ms\n", .{ pass, ms });
    }
    const warm = try allocator.dupe(f64, if (times.items.len > 1) times.items[1..] else times.items);
    defer allocator.free(warm);
    std.mem.sort(f64, warm, {}, std.sort.asc(f64));
    var hasher = std.hash.Wyhash.init(0);
    hasher.update(std.mem.sliceAsBytes(scores));
    std.debug.print("image_docs={d} prompt_tokens={d} first_ms={d:.2} warm_median_ms={d:.2} warm_min_ms={d:.2}\nscores_hash={x}\nscores:", .{ input.image_documents.len, tokens, times.items[0], warm[warm.len / 2], warm[0], hasher.final() });
    for (scores) |score| std.debug.print(" {d:.6}", .{score});
    std.debug.print("\n", .{});
}
