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

//! Bounded word windows for span encoders. Token admission precedes every
//! forward pass; document mergers own offset rebasing and overlap semantics.
const std = @import("std");
const executor = @import("gliner_span_v2_executor.zig");
const processor = @import("../pipelines/gliner_boundary_processor.zig");
const document = @import("../pipelines/gliner_boundary_long_document.zig");
const long_relations = @import("../pipelines/gliner_boundary_long_relations.zig");
const pipeline = @import("../pipelines/gliner_boundary_pipeline.zig");
const compute = @import("../ops/ops.zig");
const wire = @import("extraction_v2.zig");
const Tokenizer = @import("inference_tokenizer").Tokenizer;
const A = std.mem.Allocator;

// Preserve generic caller limits; only the exact qualified 1B route supplies
// the separately published caps. Generic planner byte/word defaults are unchanged.
fn planningLimits(options: executor.Options) @import("../models/gliner_span_window_limits.zig").Limits {
    return options.long_document_limits orelse .{
        .max_windows = options.max_sequences_per_item,
        .max_request_tokens = options.max_request_tokens,
    };
}

test "span window limits remain model scoped" {
    try built_architectures.skipUnless(.gliner);
    const generic = planningLimits(.{ .max_sequences_per_item = 128, .max_request_tokens = 200000 });
    try std.testing.expectEqual(@as(usize, 128), generic.max_windows);
    try std.testing.expectEqual(@as(usize, 200000), generic.max_request_tokens);
    const qualified = planningLimits(.{ .max_sequences_per_item = 128, .max_request_tokens = 200000, .long_document_limits = @import("../models/gliner_span_window_limits.zig").qualified });
    try std.testing.expectEqual(@as(usize, 64), qualified.max_windows);
    try std.testing.expectEqual(@as(usize, 65536), qualified.max_request_tokens);
}

pub fn prepare(a: A, tokenizer: Tokenizer, item: *const wire.Item, preprocessing: processor.Options, options: executor.Options) !executor.PreparedItem {
    const selected = item.options.long_document;
    var body_words: usize = @min(selected.window_words, preprocessing.max_sequence_tokens);
    if (selected.overlap_words >= body_words) return error.InvalidExtractionOptions;
    var retrying = false;
    while (true) {
        if (options.control) |control| try control.check();
        return prepareAttempt(a, tokenizer, item, preprocessing, options, body_words) catch |err| {
            // At minimum stride, a separate synthetic period can leave
            // no room for a new source word. Preserve the token limit error
            // that led to trying this geometry.
            if (retrying and err == error.InvalidLongDocumentLimits and body_words - selected.overlap_words == 1)
                return error.BoundarySequenceLimitExceeded;
            if (err != error.WindowBodyTooLong) return err;
            const stride = body_words - selected.overlap_words;
            if (stride == 1) return error.BoundarySequenceLimitExceeded;
            body_words = selected.overlap_words + if (stride == 2) @as(usize, 1) else @max(2, stride / 2);
            retrying = true;
            continue;
        };
    }
}

// One owner per attempt. All failures, including retries after partial batches,
// release the same resources exactly once through errdefer.
fn prepareAttempt(a: A, tokenizer: Tokenizer, item: *const wire.Item, preprocessing: processor.Options, options: executor.Options, body_words: usize) !executor.PreparedItem {
    const selected = item.options.long_document;
    const limits = planningLimits(options);
    const windows = @min(selected.max_windows, @min(options.max_sequences_per_item, limits.max_windows));
    var planned = document.plan(a, item.text, item.compiled.fingerprint, .{
        .mode = .windowed,
        .word_splitter = item.options.word_splitter,
        .max_window_body_words = body_words,
        .overlap_words = selected.overlap_words,
        .max_windows = windows,
        .max_document_bytes = limits.max_document_bytes,
        .max_document_words = limits.max_document_words,
        .control = options.control,
        .inference_fingerprint = @splat(0),
    }) catch |err| {
        if (err == error.LongDocumentWindowLimitExceeded) {
            if (options.failure) |failure| failure.limit = .{ .name = "sequences_per_input", .used = windows +| 1, .allowed = windows, .lower_bound = true };
        }
        return err;
    };
    errdefer planned.deinit();
    const batches = try a.alloc(processor.PreparedBatch, planned.windows.len);
    errdefer a.free(batches);
    var built: usize = 0;
    errdefer for (batches[0..built]) |*batch| batch.deinit();
    var total: usize = 0;

    for (planned.windows, batches) |window, *batch| {
        var process = preprocessing;
        process.max_text_words = body_words;
        batch.* = try processor.prepareWindow(a, tokenizer, .{ .text = try planned.windowText(window.index), .schema = &item.compiled }, process);
        built += 1;
        total = try std.math.add(usize, total, batch.input_ids.len);
        const allowed = @min(options.max_request_tokens, limits.max_request_tokens);
        if (total > allowed) {
            if (options.failure) |failure| failure.limit = .{ .name = "request_tokens", .used = total, .allowed = allowed, .lower_bound = built < batches.len };
            return error.ExtractionRequestLimitExceeded;
        }
    }
    const ranges = try a.alloc(executor.TaskRange, batches.len);
    for (ranges) |*range| range.* = .{ .start = 0, .end = item.compiled.schema.classifications.len };
    return .{ .document = planned, .ranges = ranges, .batches = batches, .prompt_tokens = total };
}

pub fn classificationLogits(cb: *const compute.ComputeBackend, a: A, config: executor.EncoderConfig, item: *const wire.Item, prepared: *const executor.PreparedItem) !executor.ItemLogits {
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    const counts = try scratch.alloc(usize, item.compiled.schema.classifications.len);
    for (counts, item.compiled.schema.classifications) |*count, task| count.* = task.task.labels.len;
    const windows = try scratch.alloc(document.WindowLogits, prepared.batches.len);
    const planned = prepared.document.?;
    for (prepared.batches, windows, 0..) |batch, *window, i| {
        var window_arena = std.heap.ArenaAllocator.init(a);
        defer window_arena.deinit();
        const rows = try executor.classificationLogits(cb, window_arena.allocator(), config, batch.samples[0], counts);
        const const_rows = try scratch.alloc([]const f64, rows.len);
        for (rows, const_rows) |row, *out| out.* = try scratch.dupe(f64, row);
        window.* = .{ .identity = try planned.identity(i), .logits = const_rows };
    }
    var merged = try document.aggregateClassificationLogits(a, planned, &item.compiled, windows, .{});
    defer merged.deinit();
    const rows = try a.alloc([]f64, merged.logits.len);
    var built: usize = 0;
    errdefer {
        for (rows[0..built]) |row| a.free(row);
        a.free(rows);
    }
    for (merged.logits, rows) |row, *out| {
        out.* = try a.dupe(f64, row);
        built += 1;
    }
    return .{ .rows = rows, .prompt_tokens = prepared.prompt_tokens, .sequences = prepared.batches.len };
}

pub fn extract(cb: *const compute.ComputeBackend, allocator: A, config: @import("../architectures/modern_bert.zig").Config, item: *const wire.Item, prepared: *const executor.PreparedItem, options: pipeline.Options) !pipeline.Result {
    return extractEncoder(cb, allocator, .{ .modern_bert = config }, item, prepared, options, .{}, 1);
}

/// Shared long-document path: exact tokenizer/schema admission happens in
/// prepare; the selected encoder/head retains the checkpoint's native contract.
pub fn extractEncoder(cb: *const compute.ComputeBackend, allocator: A, config: executor.EncoderConfig, item: *const wire.Item, prepared: *const executor.PreparedItem, options: pipeline.Options, head_options: @import("gliner_span_extraction.zig").HeadOptions, batch_items: usize) !pipeline.Result {
    var arena = std.heap.ArenaAllocator.init(allocator);
    errdefer arena.deinit();
    const a = arena.allocator();
    const planned = prepared.document.?;
    const mentions = try a.alloc(document.WindowMentions, prepared.batches.len);
    const relations = try a.alloc(long_relations.Window, prepared.batches.len);
    var offset: usize = 0;
    while (offset < prepared.batches.len) {
        if (options.control) |control| try control.check();
        const width = if (config == .deberta and (cb.kind() == .metal or cb.kind() == .cuda)) @min(@min(batch_items, 8), prepared.batches.len - offset) else 1;
        var local_options = options;
        local_options.overlap = .allow;
        var window_head = head_options;
        window_head.legacy_greedy_overlap = false;
        var result = try extractWindows(cb, allocator, config, item, prepared.batches[offset..][0..width], local_options, window_head);
        defer result.deinit();
        for (result.samples, 0..) |sample, row| {
            const i = offset + row;
            var candidates: std.ArrayList(document.MentionCandidate) = .empty;
            for (sample.entities, 0..) |entity, kind| for (entity.values) |value| {
                try candidates.append(a, .{ .entity_type = kind, .source = value.source.?, .probability = value.confidence });
            };
            mentions[i] = .{ .identity = try planned.identity(i), .pre_overlap_candidates = candidates.items };
            relations[i] = .{ .identity = try planned.identity(i), .relations = try copyRelations(a, sample.relations) };
        }
        offset += width;
    }
    const samples = try a.alloc(pipeline.Sample, 1);
    samples[0] = try presentWindows(cb, allocator, a, config, item, prepared, options, head_options, mentions, relations);
    return .{ .arena = arena, .samples = samples };
}

/// A batched encoder row still passes through the ordinary window merger, so
/// offsets, dtype selection, overlap policy and completion receipts stay equal
/// to the serial window path. Only the encoder/head execution is shared.
pub fn presentSingleWindow(cb: *const compute.ComputeBackend, allocator: A, config: executor.EncoderConfig, item: *const wire.Item, prepared: *const executor.PreparedItem, sample: pipeline.Sample, options: pipeline.Options, head_options: @import("gliner_span_extraction.zig").HeadOptions) !pipeline.Result {
    if (prepared.batches.len != 1 or prepared.document == null) return error.InvalidExtractionInput;
    var arena = std.heap.ArenaAllocator.init(allocator);
    errdefer arena.deinit();
    const a = arena.allocator();
    var candidates: std.ArrayList(document.MentionCandidate) = .empty;
    for (sample.entities, 0..) |entity, kind| for (entity.values) |value| {
        try candidates.append(a, .{ .entity_type = kind, .source = value.source.?, .probability = value.confidence });
    };
    const identity = try prepared.document.?.identity(0);
    const mentions = [_]document.WindowMentions{.{ .identity = identity, .pre_overlap_candidates = candidates.items }};
    const relations = [_]long_relations.Window{.{ .identity = identity, .relations = sample.relations }};
    const samples = try a.alloc(pipeline.Sample, 1);
    samples[0] = try presentWindows(cb, allocator, a, config, item, prepared, options, head_options, &mentions, &relations);
    return .{ .arena = arena, .samples = samples };
}

fn presentWindows(cb: *const compute.ComputeBackend, allocator: A, a: A, config: executor.EncoderConfig, item: *const wire.Item, prepared: *const executor.PreparedItem, options: pipeline.Options, head_options: @import("gliner_span_extraction.zig").HeadOptions, mentions: []const document.WindowMentions, relations: []const long_relations.Window) !pipeline.Sample {
    const planned = prepared.document.?;
    var merged = try document.mergeMentions(allocator, planned, &item.compiled, mentions, options.overlap, options.offset_unit, .{ .control = options.control });
    defer merged.deinit();
    const groups = try a.alloc(pipeline.EntityGroup, item.compiled.schema.entities.len);
    for (groups, item.compiled.schema.entities, 0..) |*group, entity, kind| {
        var values: std.ArrayList(pipeline.Value) = .empty;
        for (merged.selected) |mention| if (mention.entity_type == kind) {
            const source = mention.source;
            const value: pipeline.Value = .{ .text = try a.dupe(u8, planned.text[source.byte_start..source.byte_end]), .confidence = mention.probability, .source = source, .token_span = null };
            if (entity.dtype == .str and values.items.len > 0) {
                if (value.confidence > values.items[0].confidence) values.items[0] = value;
            } else try values.append(a, value);
        };
        const Order = struct {
            fn less(_: void, left: pipeline.Value, right: pipeline.Value) bool {
                if (left.confidence != right.confidence) return left.confidence > right.confidence;
                if (left.source.?.byte_start != right.source.?.byte_start) return left.source.?.byte_start < right.source.?.byte_start;
                return left.source.?.byte_end < right.source.?.byte_end;
            }
        };
        std.mem.sort(pipeline.Value, values.items, {}, Order.less);
        if (head_options.legacy_greedy_overlap) {
            var count: usize = 0;
            for (values.items) |candidate| {
                const source = candidate.source.?;
                const overlaps = for (values.items[0..count]) |prior| {
                    if (source.byte_start < prior.source.?.byte_end and prior.source.?.byte_start < source.byte_end) break true;
                } else false;
                if (!overlaps) {
                    values.items[count] = candidate;
                    count += 1;
                }
            }
            values.shrinkRetainingCapacity(count);
        }
        group.* = .{ .name = entity.name, .dtype = entity.dtype, .values = values.items };
    }
    var edges = try long_relations.merge(allocator, planned, &item.compiled, relations, .{ .output_unit = options.offset_unit, .merge = .{ .control = options.control } });
    defer edges.deinit();
    const copied_edges = try copyRelations(a, edges.relations);
    var classes: []const pipeline.Classification = &.{};
    if (item.compiled.schema.classifications.len != 0) {
        var logits = try classificationLogits(cb, allocator, config, item, prepared);
        defer logits.deinit(allocator);
        const rows = try a.alloc([]const f64, logits.rows.len);
        for (rows, logits.rows) |*out, row| out.* = row;
        var presented = try pipeline.presentClassifications(a, &item.compiled, rows, 1, options);
        defer presented.deinit();
        const copied = try a.dupe(pipeline.Classification, presented.classifications);
        for (copied) |*task| task.labels = try a.dupe(pipeline.Label, task.labels);
        classes = copied;
    }
    var output_values = copied_edges.len;
    for (groups) |group| output_values = try std.math.add(usize, output_values, group.values.len);
    for (classes) |task| output_values = try std.math.add(usize, output_values, task.labels.len);
    if (output_values > options.max_output_values) return error.ExtractionOutputLimitExceeded;
    return .{ .entities = groups, .relations = copied_edges, .classifications = classes, .long_document = .{ .window_count = prepared.batches.len, .other_record_identity = .occurrence } };
}

fn extractWindows(cb: *const compute.ComputeBackend, a: A, config: executor.EncoderConfig, item: *const wire.Item, batches: []const processor.PreparedBatch, options: pipeline.Options, head_options: @import("gliner_span_extraction.zig").HeadOptions) !pipeline.Result {
    const core = @import("gliner_span_extraction.zig");
    if (batches.len == 1) {
        const hidden = try executor.encodeSample(cb, a, config, batches[0].samples[0]);
        defer cb.free(hidden);
        return core.runFromHidden(cb, a, hidden, config.hiddenSize(), batches[0].samples[0], &item.compiled, options, head_options);
    }
    if (std.meta.activeTag(config) != .deberta or batches.len == 0 or batches.len > 8) return error.InvalidExtractionInput;
    var sequence_length: usize = 0;
    for (batches) |batch| sequence_length = @max(sequence_length, batch.samples[0].input_ids.len);
    if (sequence_length == 0 or sequence_length > 512) return error.InvalidExtractionInput;
    const tokens = try std.math.mul(usize, sequence_length, batches.len);
    const ids = try a.alloc(i64, tokens);
    defer a.free(ids);
    const mask = try a.alloc(i64, tokens);
    defer a.free(mask);
    @memset(ids, 0);
    @memset(mask, 0);
    const items = try a.alloc(core.BatchItem, batches.len);
    defer a.free(items);
    for (batches, items, 0..) |batch, *out, row| {
        const sample = batch.samples[0];
        @memcpy(ids[row * sequence_length ..][0..sample.input_ids.len], sample.input_ids);
        @memset(mask[row * sequence_length ..][0..sample.input_ids.len], 1);
        out.* = .{ .sample = sample, .compiled = &item.compiled, .options = options, .head_options = head_options };
    }
    cb.preferEagerQuantMirrors(true);
    const hidden = try @import("../architectures/deberta.zig").forwardCtProfiled(cb, a, config.deberta, ids, mask, batches.len, sequence_length, @import("../models/deberta.zig").glinerPrefersWeightMirrors(config.deberta), null);
    defer cb.free(hidden);
    return core.runBatchFromHidden(cb, a, hidden, config.hiddenSize(), sequence_length, items);
}

// A merged result must own every string after both intermediate arenas close.
fn copyRelations(a: A, input: []const pipeline.Relation) ![]pipeline.Relation {
    const result = try a.dupe(pipeline.Relation, input);
    for (result) |*edge| {
        edge.name = try a.dupe(u8, edge.name);
        edge.head.text = try a.dupe(u8, edge.head.text);
        edge.tail.text = try a.dupe(u8, edge.tail.text);
    }
    return result;
}

test "windowed relation copies own names and endpoints" {
    try built_architectures.skipUnless(.gliner);
    var output = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer output.deinit();
    var source = std.heap.ArenaAllocator.init(std.testing.allocator);
    const a = source.allocator();
    const input = [_]pipeline.Relation{.{
        .name = try a.dupe(u8, "works_for"),
        .head = .{ .text = try a.dupe(u8, "Alice"), .confidence = 0.9, .source = null, .token_span = null },
        .tail = .{ .text = try a.dupe(u8, "Antfly"), .confidence = 0.8, .source = null, .token_span = null },
        .confidence = 0.7,
    }};
    const copied = try copyRelations(output.allocator(), &input);
    try std.testing.expect(copied[0].name.ptr != input[0].name.ptr);
    try std.testing.expect(copied[0].head.text.ptr != input[0].head.text.ptr);
    try std.testing.expect(copied[0].tail.text.ptr != input[0].tail.text.ptr);
    source.deinit();
    try std.testing.expectEqualStrings("works_for", copied[0].name);
    try std.testing.expectEqualStrings("Alice", copied[0].head.text);
    try std.testing.expectEqualStrings("Antfly", copied[0].tail.text);
}

const built_architectures = @import("../architectures/built.zig");
