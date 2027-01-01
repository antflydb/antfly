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

//! schema_version:2 classification for legacy span (`SpanExtractor`) GLiNER2
//! checkpoints such as fastino/GLiNER2.5-Decide.
//!
//! Upstream gliner2 shares one SchemaTransformer between the span and boundary
//! architectures, so the boundary processor produces the exact model-facing
//! prompt. Only the head differs: the span model scores each `[L]` marker's
//! raw encoder state with `classifier` (Linear H→2H, ReLU, Linear 2H→1) at
//! model temperature 1. Activation, thresholds, top_k and constraints are the
//! shared boundary presentation.

const compute_provider = @import("../backends/compute_provider.zig");
const std = @import("std");
const wire = @import("extraction_v2.zig");
const processor = @import("../pipelines/gliner_boundary_processor.zig");
const pipeline = @import("../pipelines/gliner_boundary_pipeline.zig");
const schema_mod = @import("../pipelines/extraction_schema.zig");
const boundary_executor = @import("gliner_boundary_executor.zig");
const compute = @import("../ops/ops.zig");
const deberta_mod = @import("../models/deberta.zig");
const deberta_arch = @import("../architectures/deberta.zig");
const modern_bert_arch = @import("../architectures/modern_bert.zig");
const Tokenizer = @import("inference_tokenizer").Tokenizer;
const Control = @import("../execution_control.zig").InferenceExecutionControl;
const Allocator = std.mem.Allocator;
const decision_api = @import("antfly_decisions");
const decide = decision_api.legacy;
const observation = @import("extraction_observer.zig");
const CT = compute.CT;
const document = @import("../pipelines/gliner_boundary_long_document.zig");
const specialty_qualification = @import("../models/gliner_specialty_qualification.zig");

pub const SpanExtractionProfile = struct {
    pub const CountLayer = enum { count_lstm };
    pub const OmittedOverlap = enum { api, legacy_greedy };

    count_layer: CountLayer = .count_lstm,
    max_width: usize = 8,
    omitted_overlap: OmittedOverlap = .api,
    allow_long_documents: bool = false,
};

pub const Options = struct {
    /// Exact specialty profiles set this only after artifact qualification.
    span_extraction_profile: ?SpanExtractionProfile = null,
    /// Compatibility switch for the already-qualified ModernBERT span model.
    modern_span_extraction: bool = false,
    /// Bound only after exact original FP32 artifact qualification.
    specialty_profile: ?@import("../models/gliner_specialty_qualification.zig").Profile = null,
    /// Admitted accelerator classification rows per physical forward.
    classification_batch_items: usize = 1,
    /// Padded tokens per physical classification forward, shared with admission.
    classification_batch_tokens: usize = std.math.maxInt(usize),
    /// Trusted, caller-owned logits from a drained shared classification forward.
    classification_results: ?[]const ItemLogits = null,
    compiled_session: ?@import("../backends/session.zig").Session = null,
    /// Physical PII encoder/head rows, admitted with padded word/label geometry.
    extraction_batch_items: usize = 1,
    max_response_bytes: usize = 64 * 1024 * 1024,
    /// `max_sequence_tokens` is the hard per-sequence ceiling. It defaults to
    /// DeBERTa-v3's 512 pretraining positions, the same cap the legacy span
    /// route applies; beyond it the Metal encoder leaves flash attention and
    /// materializes full score matrices. The server passes the model's
    /// max_position_embeddings.
    processor: processor.Options = .{ .max_sequence_tokens = 512, .max_batch_tokens = 512 },
    /// Split classification tasks across sequences so each sequence (its task
    /// prompts plus the full text) stays within this many tokens, repeating
    /// the text rather than truncating it. When some task's prompt plus the
    /// text alone already exceeds it no split can reach it, so the item runs
    /// as one sequence, still bounded by `processor.max_sequence_tokens`.
    /// Zero disables splitting (upstream behavior).
    max_prompt_tokens: usize = 512,
    /// Each split sequence re-encodes the full text; bound that amplification.
    max_sequences_per_item: usize = 8,
    /// Encoded tokens across every sequence of the request.
    max_request_tokens: usize = 64 * 1024,
    /// Only bound for an exact qualified artifact by the serving layer.
    long_document_limits: ?@import("../models/gliner_span_window_limits.zig").Limits = null,
    pipeline: pipeline.Options = .{},
    control: ?Control = null,
    failure: ?*wire.FailureContext = null,
    observer: ?observation.Observer = null,
    /// Trusted single-item Decide route; normal extraction keeps its wire format.
    decide_request: ?decision_api.Request = null,
};

fn spanExtractionProfile(options: Options) ?SpanExtractionProfile {
    if (options.specialty_profile == .pii) return .{ .omitted_overlap = .legacy_greedy, .allow_long_documents = true };
    if (options.span_extraction_profile) |profile| return profile;
    if (options.modern_span_extraction) return .{ .allow_long_documents = true };
    return null;
}

test "span extraction requires an explicit profile and keeps generic windows opt in" {
    try built_architectures.skipUnless(.gliner);
    const a = std.testing.allocator;
    var request = try wire.parseJson(a,
        \\{"schema_version":2,"model":"m","schema":{"entities":["person"]},"inputs":[{"content":"Ada"}]}
    , .{});
    defer request.deinit();
    try std.testing.expectError(error.UnsupportedGlinerSpanV2Task, preflight(&request, .{}));
    try preflight(&request, .{ .span_extraction_profile = .{} });

    var windowed = try wire.parseJson(a,
        \\{"schema_version":2,"model":"m","schema":{"entities":["person"]},"inputs":[{"content":"Ada","options":{"long_document":{"mode":"window"}}}]}
    , .{});
    defer windowed.deinit();
    try std.testing.expectError(error.UnsupportedGlinerSpanV2Task, preflight(&windowed, .{ .span_extraction_profile = .{} }));
}

fn progress(options: Options, index: ?usize, stage: []const u8) !void {
    if (options.control) |control| try control.check();
    if (observation.Stage.fromFailure(stage)) |phase| observation.emit(options.observer, .{ .phase = phase });
    if (options.failure) |failure| failure.* = .{ .input_index = index, .stage = stage };
}

/// Classification is always available on this route. Entity/relation span
/// heads require an exact, service-selected extraction profile; unsupported
/// structured heads remain fail-closed.
pub fn preflight(request: *const wire.Request, options: Options) !void {
    try boundary_executor.preflight(request, .{ .control = options.control, .failure = options.failure, .max_response_bytes = options.max_response_bytes, .pipeline = options.pipeline });
    for (request.items, 0..) |item, index| {
        try progress(options, index, "preflight");
        const schema = item.compiled.schema;
        const spans = schema.entities.len != 0 or schema.relations.len != 0;
        if (schema.classifications.len == 0 and !spans) return error.UnsupportedGlinerSpanV2Task;
        if (options.specialty_profile) |profile| {
            if (profile == .gliguard and item.options.long_document.mode != .reject) return error.UnsupportedGlinerSpanV2Task;
            switch (profile) {
                .pii => if (schema.entities.len == 0 or schema.classifications.len != 0 or schema.relations.len != 0) return error.UnsupportedGlinerSpanV2Task,
                .gliguard => if (spans) return error.UnsupportedGlinerSpanV2Task,
            }
        }
        const extraction_profile = spanExtractionProfile(options);
        if (spans and extraction_profile == null) return error.UnsupportedGlinerSpanV2Task;
        if (spans and extraction_profile.?.max_width != 8) return error.UnsupportedGlinerSpanV2Task;
        if (spans and item.options.long_document.mode == .window and !extraction_profile.?.allow_long_documents) return error.UnsupportedGlinerSpanV2Task;
        if (schema.entity_attributes.len != 0 or schema.structures.len != 0 or schema.joint_ie != null) return error.UnsupportedGlinerSpanV2Task;
        for (schema.entities) |entity| if (entity.validators.len != 0) return error.UnsupportedGlinerSpanV2Task;
        for (schema.relations) |relation| if (relation.source != null or relation.target != null) return error.UnsupportedGlinerSpanV2Task;
    }
}

/// Stage timings; profiling synchronizes the backend between stages.
pub const Profile = struct {
    encoder: deberta_arch.EncoderProfile = .{},
    encoder_ns: u64 = 0,
    head_ns: u64 = 0,
    readback_ns: u64 = 0,
};

/// The span wrapper's classifier head is encoder-independent. The nested
/// encoder config selects the actual backbone at load time.
pub const EncoderConfig = union(enum) {
    deberta: deberta_mod.Config,
    modern_bert: modern_bert_arch.Config,

    pub fn hiddenSize(self: EncoderConfig) u32 {
        return switch (self) {
            inline else => |config| config.hidden_size,
        };
    }

    pub fn intermediateSize(self: EncoderConfig) u32 {
        return switch (self) {
            inline else => |config| config.intermediate_size,
        };
    }

    pub fn attentionHeads(self: EncoderConfig) u32 {
        return switch (self) {
            inline else => |config| config.num_attention_heads,
        };
    }

    pub fn maxPositionEmbeddings(self: EncoderConfig) u32 {
        return switch (self) {
            inline else => |config| config.max_position_embeddings,
        };
    }
};

fn nowNs() u64 {
    return @import("antfly_platform").time.monotonicNs();
}

/// Classifier logits for every `[L]` marker of one prepared sample, grouped by
/// classification task in schema order. Rows are owned by `allocator`.
pub fn classificationLogits(
    cb: *const compute.ComputeBackend,
    allocator: Allocator,
    config: EncoderConfig,
    sample: processor.Sample,
    task_label_counts: []const usize,
) ![][]f64 {
    return classificationLogitsProfiled(cb, allocator, config, sample, task_label_counts, null);
}

pub fn classificationLogitsProfiled(
    cb: *const compute.ComputeBackend,
    allocator: Allocator,
    config: EncoderConfig,
    sample: processor.Sample,
    task_label_counts: []const usize,
    profile: ?*Profile,
) ![][]f64 {
    const batches = try classificationBatchLogits(cb, allocator, config, &.{sample}, &.{task_label_counts}, profile);
    defer allocator.free(batches);
    return batches[0];
}

/// One prepared sequence through the same qualified encoder path used by the
/// span classifier. The caller owns the returned backend tensor.
pub fn encodeSample(
    cb: *const compute.ComputeBackend,
    allocator: Allocator,
    config: EncoderConfig,
    sample: processor.Sample,
) !CT {
    if (sample.input_ids.len == 0) return error.InvalidExtractionInput;
    const attention_mask = try allocator.alloc(i64, sample.input_ids.len);
    defer allocator.free(attention_mask);
    @memset(attention_mask, 1);
    return switch (config) {
        .deberta => |deberta| blk: {
            cb.preferEagerQuantMirrors(true);
            break :blk try deberta_arch.forwardCtProfiled(cb, allocator, deberta, sample.input_ids, attention_mask, 1, sample.input_ids.len, deberta_mod.glinerPrefersWeightMirrors(deberta), null);
        },
        .modern_bert => |modern| blk: {
            var execution_config = modern;
            execution_config.metal_f16_weight_mirrors = true;
            break :blk try modern_bert_arch.forwardCT(cb, allocator, execution_config, sample.input_ids, attention_mask, 1, sample.input_ids.len);
        },
    };
}

/// One padded encoder forward and one classifier/readback for distinct rows.
/// Marker positions include each physical row's stride; padded keys are masked.
/// Ragged task/label metadata is scattered back in the caller's original order.
pub fn classificationBatchLogits(
    cb: *const compute.ComputeBackend,
    allocator: Allocator,
    config: EncoderConfig,
    samples: []const processor.Sample,
    task_counts: []const []const usize,
    profile: ?*Profile,
) ![][][]f64 {
    if (samples.len == 0 or samples.len != task_counts.len) return error.InvalidExtractionInput;
    var stage_start = if (profile != null) nowNs() else 0;
    const H: usize = config.hiddenSize();
    var seq_len: usize = 0;
    var label_count: usize = 0;
    for (samples) |sample| {
        if (sample.input_ids.len == 0 or sample.classification_labels.len == 0) return error.InvalidExtractionInput;
        seq_len = @max(seq_len, sample.input_ids.len);
        label_count = try std.math.add(usize, label_count, sample.classification_labels.len);
    }
    if (config == .modern_bert and cb.kind() == .cuda and seq_len > 8192)
        return error.UnsupportedModernBertCudaSequenceLength;
    const tokens = try std.math.mul(usize, samples.len, seq_len);
    const ids = try allocator.alloc(i64, tokens);
    defer allocator.free(ids);
    const attention_mask = try allocator.alloc(i64, tokens);
    defer allocator.free(attention_mask);
    @memset(ids, 0);
    @memset(attention_mask, 0);
    const positions = try allocator.alloc(u32, label_count);
    defer allocator.free(positions);
    var marker: usize = 0;
    for (samples, 0..) |sample, row| {
        const offset = row * seq_len;
        @memcpy(ids[offset..][0..sample.input_ids.len], sample.input_ids);
        @memset(attention_mask[offset..][0..sample.input_ids.len], 1);
        for (sample.classification_labels) |label| {
            if (label.marker_index >= sample.input_ids.len) return error.InvalidExtractionInput;
            positions[marker] = std.math.cast(u32, offset + label.marker_index) orelse return error.InvalidExtractionInput;
            marker += 1;
        }
    }
    const hidden = switch (config) {
        .deberta => |deberta| blk: {
            cb.preferEagerQuantMirrors(true);
            break :blk try deberta_arch.forwardCtProfiled(cb, allocator, deberta, ids, attention_mask, samples.len, seq_len, deberta_mod.glinerPrefersWeightMirrors(deberta), if (profile) |p| &p.encoder else null);
        },
        .modern_bert => |modern| blk: {
            var execution_config = modern;
            execution_config.metal_f16_weight_mirrors = true;
            break :blk try modern_bert_arch.forwardCT(cb, allocator, execution_config, ids, attention_mask, samples.len, seq_len);
        },
    };
    defer cb.free(hidden);
    if (profile) |p| {
        try cb.evalTensor(hidden);
        const now = nowNs();
        p.encoder_ns += now - stage_start;
        stage_start = now;
    }
    // One Metal frame for the whole head instead of a synchronous command
    // buffer per op; the readback below happens after it completes.
    var head_frame_active = false;
    if (cb.kind() == .metal and !cb.decoderRuntimeHasActiveFrame()) {
        head_frame_active = cb.decoderRuntimeBeginFrame() catch false;
    }
    errdefer if (head_frame_active) cb.decoderRuntimeCancelFrame() catch {};
    const marker_states = (try cb.takeRows(hidden, positions, label_count, H)) orelse gather: {
        const marker_ids = try allocator.alloc(i64, label_count);
        defer allocator.free(marker_ids);
        for (positions, marker_ids) |position, *id| id.* = position;
        break :gather try cb.embeddingLookup(hidden, marker_ids, label_count, H);
    };
    defer cb.free(marker_states);

    const w0 = try cb.getWeight("classifier.0.weight");
    defer cb.free(w0);
    const b0 = try cb.getWeight("classifier.0.bias");
    defer cb.free(b0);
    const first = if (try cb.linearRelu(marker_states, w0, b0, label_count, H, 2 * H)) |fused|
        fused
    else blk: {
        const linear = try cb.linear(marker_states, w0, b0, label_count, H, 2 * H);
        defer cb.free(linear);
        break :blk try cb.relu(linear);
    };
    defer cb.free(first);
    const w2 = try cb.getWeight("classifier.2.weight");
    defer cb.free(w2);
    const b2 = try cb.getWeight("classifier.2.bias");
    defer cb.free(b2);
    const logits_ct = try cb.linear(first, w2, b2, label_count, 2 * H, 1);
    defer cb.free(logits_ct);
    if (head_frame_active) {
        head_frame_active = false;
        try cb.decoderRuntimeSubmitAndWaitFrame();
    }
    if (profile) |p| {
        try cb.evalTensor(logits_ct);
        const now = nowNs();
        p.head_ns += now - stage_start;
        stage_start = now;
    }
    const logits = try cb.toFloat32(logits_ct, allocator);
    defer allocator.free(logits);
    if (profile) |p| p.readback_ns += nowNs() - stage_start;
    if (logits.len != label_count) return error.InvalidExtractionOutput;

    const batches = try allocator.alloc([][]f64, samples.len);
    var built: usize = 0;
    errdefer {
        for (batches[0..built]) |rows| freeRows(allocator, rows);
        allocator.free(batches);
    }
    var logit_start: usize = 0;
    for (samples, task_counts, batches) |sample, counts, *batch| {
        const rows = try allocator.alloc([]f64, counts.len);
        var rows_built: usize = 0;
        errdefer {
            for (rows[0..rows_built]) |row| allocator.free(row);
            allocator.free(rows);
        }
        for (counts, rows) |count, *row| {
            row.* = try allocator.alloc(f64, count);
            @memset(row.*, std.math.nan(f64));
            rows_built += 1;
        }
        const labels = sample.classification_labels;
        for (labels, logits[logit_start..][0..labels.len]) |label, logit| {
            if (label.schema_index >= rows.len or label.label_index >= rows[label.schema_index].len) return error.InvalidExtractionOutput;
            rows[label.schema_index][label.label_index] = logit;
        }
        logit_start += labels.len;
        batch.* = rows;
        built += 1;
    }
    return batches;
}

fn freeRows(allocator: Allocator, rows: [][]f64) void {
    for (rows) |row| allocator.free(row);
    allocator.free(rows);
}

pub const TaskRange = struct { start: usize, end: usize };

/// Greedy contiguous split of `task_count` tasks: each range grows while its
/// full prompt length (reported by `prompt_len` for tasks [start, end)) stays
/// within `budget`. If a single task cannot fit, splitting only multiplies
/// encoder work without reaching the budget, so all tasks share one range.
pub fn planTaskRanges(
    allocator: Allocator,
    task_count: usize,
    budget: usize,
    context: anytype,
    comptime prompt_len: fn (@TypeOf(context), usize, usize) anyerror!usize,
) ![]TaskRange {
    var ranges = std.ArrayListUnmanaged(TaskRange).empty;
    errdefer ranges.deinit(allocator);
    if (task_count == 0) return ranges.toOwnedSlice(allocator);
    if (budget == 0 or try prompt_len(context, 0, task_count) <= budget) {
        try ranges.append(allocator, .{ .start = 0, .end = task_count });
        return ranges.toOwnedSlice(allocator);
    }
    var start: usize = 0;
    while (start < task_count) {
        if (try prompt_len(context, start, start + 1) > budget) {
            ranges.clearRetainingCapacity();
            try ranges.append(allocator, .{ .start = 0, .end = task_count });
            return ranges.toOwnedSlice(allocator);
        }
        var end = start + 1;
        while (end < task_count and try prompt_len(context, start, end + 1) <= budget) end += 1;
        try ranges.append(allocator, .{ .start = start, .end = end });
        start = end;
    }
    return ranges.toOwnedSlice(allocator);
}

/// Borrowed view of `compiled` restricted to classification tasks [start, end).
/// Never deinit the returned value; it aliases the original arena.
fn classificationView(compiled: *const schema_mod.CompiledSchema, range: TaskRange) schema_mod.CompiledSchema {
    var view = compiled.*;
    view.schema.classifications = compiled.schema.classifications[range.start..range.end];
    return view;
}

/// Prompt lengths for contiguous task ranges without re-tokenizing the text
/// per candidate. The processor encodes every group fragment independently of
/// the text and joins groups with one `[SEP_STRUCT]`, so a range's length is
/// the sum of its groups, plus separators, plus the (range-independent) text
/// part. Group costs are measured against an empty text; the text part once.
const PromptLengths = struct {
    /// Length of task i alone with an empty text.
    alone_empty: []usize,
    /// Empty-text part (`[SEP_TEXT]` plus the synthetic period).
    empty_text: usize,
    /// Length of task 0 with the real text.
    first_with_text: usize,

    fn init(allocator: Allocator, tokenizer: Tokenizer, item: *const wire.Item, options: processor.Options) !PromptLengths {
        const count = item.compiled.schema.classifications.len;
        const alone = try allocator.alloc(usize, count);
        errdefer allocator.free(alone);
        for (alone, 0..) |*length, i| length.* = try preparedLength(allocator, tokenizer, item, "", .{ .start = i, .end = i + 1 }, options);
        const empty_text = if (count >= 2) blk: {
            const pair = try preparedLength(allocator, tokenizer, item, "", .{ .start = 0, .end = 2 }, options);
            // pair = (alone0 - E) + (alone1 - E) + 1 + E
            break :blk std.math.sub(usize, alone[0] + alone[1] + 1, pair) catch return error.InvalidExtractionOutput;
        } else 0;
        return .{
            .alone_empty = alone,
            .empty_text = empty_text,
            .first_with_text = try preparedLength(allocator, tokenizer, item, item.text, .{ .start = 0, .end = 1 }, options),
        };
    }

    pub fn deinit(self: *PromptLengths, allocator: Allocator) void {
        allocator.free(self.alone_empty);
        self.* = undefined;
    }

    fn measure(self: *const PromptLengths, start: usize, end: usize) anyerror!usize {
        const n = end - start;
        var total = self.first_with_text + (n - 1) - self.alone_empty[0];
        for (self.alone_empty[start..end]) |length| total += length;
        return total - (n - 1) * self.empty_text;
    }
};

fn preparedLength(allocator: Allocator, tokenizer: Tokenizer, item: *const wire.Item, text: []const u8, range: TaskRange, options: processor.Options) !usize {
    const view = classificationView(&item.compiled, range);
    var prepared = try processor.prepare(allocator, tokenizer, &.{.{ .text = text, .schema = &view }}, options);
    defer prepared.deinit();
    return prepared.samples[0].input_ids.len;
}

/// Tokenized sequences of one item, one per contiguous task range.
pub const PreparedItem = struct {
    document: ?document.Plan = null,
    ranges: []TaskRange,
    batches: []processor.PreparedBatch,
    prompt_tokens: usize,

    pub fn deinit(self: *PreparedItem, allocator: Allocator) void {
        for (self.batches) |*batch| batch.deinit();
        allocator.free(self.batches);
        allocator.free(self.ranges);
        if (self.document) |*owned| owned.deinit();
        self.* = undefined;
    }
};

/// Tokenizes and splits one item. Needs no backend or model lock.
pub fn prepareItem(allocator: Allocator, tokenizer: Tokenizer, item: *const wire.Item, processor_options: processor.Options, options: Options) !PreparedItem {
    if (options.specialty_profile == .gliguard and item.options.long_document.mode != .reject) return error.UnsupportedGlinerSpanV2Task;
    var bounded_processor_options = processor_options;
    if (options.specialty_profile != null) {
        bounded_processor_options.max_sequence_tokens = @min(bounded_processor_options.max_sequence_tokens, 512);
    }
    if (item.options.long_document.mode == .window) return @import("gliner_span_long_executor.zig").prepare(allocator, tokenizer, item, bounded_processor_options, options);
    const classifications = item.compiled.schema.classifications;
    const split_budget = if (options.specialty_profile != null) 0 else options.max_prompt_tokens;
    // Disabled splitting needs only the final composed prompt. Measuring every
    // task separately would repeat tokenization without affecting its range.
    if (item.compiled.schema.entities.len != 0 or item.compiled.schema.relations.len != 0 or
        (classifications.len != 0 and split_budget == 0))
    {
        const batches = try allocator.alloc(processor.PreparedBatch, 1);
        errdefer allocator.free(batches);
        batches[0] = try processor.prepare(allocator, tokenizer, &.{.{ .text = item.text, .schema = &item.compiled }}, bounded_processor_options);
        errdefer batches[0].deinit();
        const ranges = try allocator.alloc(TaskRange, 1);
        ranges[0] = .{ .start = 0, .end = classifications.len };
        return .{ .ranges = ranges, .batches = batches, .prompt_tokens = batches[0].samples[0].input_ids.len };
    }
    var lengths = try PromptLengths.init(allocator, tokenizer, item, processor_options);
    defer lengths.deinit(allocator);
    const ranges = try planTaskRanges(allocator, classifications.len, split_budget, &lengths, PromptLengths.measure);
    errdefer allocator.free(ranges);
    if (ranges.len > options.max_sequences_per_item) {
        if (options.failure) |failure| failure.limit = .{ .name = "sequences_per_input", .used = ranges.len, .allowed = options.max_sequences_per_item };
        return error.ExtractionSchemaLimitExceeded;
    }
    const batches = try allocator.alloc(processor.PreparedBatch, ranges.len);
    var prepared: usize = 0;
    errdefer {
        for (batches[0..prepared]) |*batch| batch.deinit();
        allocator.free(batches);
    }
    var prompt_tokens: usize = 0;
    for (ranges, batches) |range, *batch| {
        const view = classificationView(&item.compiled, range);
        // Enforces processor_options.max_sequence_tokens on every sequence.
        batch.* = try processor.prepare(allocator, tokenizer, &.{.{ .text = item.text, .schema = &view }}, bounded_processor_options);
        prepared += 1;
        prompt_tokens = try std.math.add(usize, prompt_tokens, batch.samples[0].input_ids.len);
    }
    return .{ .ranges = ranges, .batches = batches, .prompt_tokens = prompt_tokens };
}

pub const ItemLogits = struct {
    rows: [][]f64,
    prompt_tokens: usize,
    sequences: usize,

    pub fn deinit(self: *ItemLogits, allocator: Allocator) void {
        freeRows(allocator, self.rows);
        self.* = undefined;
    }
};

/// Classifier logits for every task of a prepared item, grouped in schema order.
/// Operation boundary for eager-task and compiled-task qualification. The
/// provider owns the encoder/head and returns only final classifier logits.
pub fn classificationSessionLogits(session: @import("../backends/session.zig").Session, a: Allocator, sample: processor.Sample, counts: []const usize, control: ?Control) ![][]f64 {
    const seq = sample.input_ids.len;
    const labels = sample.classification_labels.len;
    var expected: usize = 0;
    for (counts) |n| {
        if (n == 0) return error.InvalidExtractionInput;
        expected = try std.math.add(usize, expected, n);
    }
    if (expected != labels or seq == 0 or labels == 0) return error.InvalidExtractionInput;
    const bytes = try std.math.mul(usize, try std.math.add(usize, seq, labels), 4 * @sizeOf(i64));
    var reservation = try session.withAdmissionControl(control).admitRetainedMedia(bytes, 0);
    defer reservation.deinit();
    const attention = try a.alloc(i64, seq);
    defer a.free(attention);
    @memset(attention, 1);
    const positions = try a.alloc(i64, labels);
    defer a.free(positions);
    const mask = try a.alloc(i64, labels);
    defer a.free(mask);
    @memset(mask, 1);
    for (positions, sample.classification_labels) |*position, label| position.* = @intCast(label.marker_index);
    var inputs = try @import("../architectures/frontends/marker_classifier.zig").Inputs.init(a, 1, seq, labels, sample.input_ids, attention, positions, mask);
    defer inputs.deinit();
    const outputs = try session.runWithControl(&inputs.values, a, control);
    defer a.free(outputs);
    defer for (outputs) |*output| output.deinit();
    if (outputs.len != 1 or outputs[0].dtype != .f32 or !std.mem.eql(i64, outputs[0].shape, &.{ 1, @as(i64, @intCast(labels)) })) return error.InvalidExtractionOutput;
    const logits = outputs[0].asFloat32();
    for (logits) |value| if (!std.math.isFinite(value)) return error.InvalidExtractionOutput;
    const rows = try a.alloc([]f64, counts.len);
    var built: usize = 0;
    errdefer {
        for (rows[0..built]) |row| a.free(row);
        a.free(rows);
    }
    var offset: usize = 0;
    for (counts) |n| {
        const row = try a.alloc(f64, n);
        for (row, logits[offset..][0..n]) |*value, logit| value.* = logit;
        rows[built] = row;
        built += 1;
        offset += n;
    }
    return rows;
}

/// Execute the same marker-classifier stage as typed decisions. Task schema
/// splitting and presentation stay here; the session owns compilation, provider
/// placement, stage admission and parameter lifetime.
fn compiledItemLogits(session: @import("../backends/session.zig").Session, a: Allocator, item: *const wire.Item, prepared: *const PreparedItem, control: ?Control) !ItemLogits {
    if (prepared.document != null) return error.UnsupportedGlinerSpanV2Task;
    const rows = try a.alloc([]f64, item.compiled.schema.classifications.len);
    var built: usize = 0;
    errdefer {
        for (rows[0..built]) |row| a.free(row);
        a.free(rows);
    }
    for (prepared.ranges, prepared.batches) |range, batch| {
        const counts = try a.alloc(usize, range.end - range.start);
        defer a.free(counts);
        for (item.compiled.schema.classifications[range.start..range.end], counts) |classification, *count| count.* = classification.task.labels.len;
        const chunk = try classificationSessionLogits(session, a, batch.samples[0], counts, control);
        defer a.free(chunk);
        for (chunk) |row| {
            rows[built] = row;
            built += 1;
        }
    }
    if (built != rows.len) return error.InvalidExtractionOutput;
    return .{ .rows = rows, .prompt_tokens = prepared.prompt_tokens, .sequences = prepared.ranges.len };
}

pub fn preparedItemLogits(
    cb: *const compute.ComputeBackend,
    allocator: Allocator,
    config: EncoderConfig,
    item: *const wire.Item,
    prepared_item: *const PreparedItem,
    profile: ?*Profile,
) !ItemLogits {
    if (prepared_item.document != null) return @import("gliner_span_long_executor.zig").classificationLogits(cb, allocator, config, item, prepared_item);
    const classifications = item.compiled.schema.classifications;
    const rows = try allocator.alloc([]f64, classifications.len);
    var built: usize = 0;
    errdefer {
        for (rows[0..built]) |row| allocator.free(row);
        allocator.free(rows);
    }
    for (prepared_item.ranges, prepared_item.batches) |range, batch| {
        const counts = try allocator.alloc(usize, range.end - range.start);
        defer allocator.free(counts);
        for (classifications[range.start..range.end], counts) |classification, *count| count.* = classification.task.labels.len;
        const chunk_rows = try classificationLogitsProfiled(cb, allocator, config, batch.samples[0], counts, profile);
        defer allocator.free(chunk_rows);
        for (chunk_rows) |row| {
            rows[built] = row;
            built += 1;
        }
    }
    if (built != rows.len) return error.InvalidExtractionOutput;
    return .{ .rows = rows, .prompt_tokens = prepared_item.prompt_tokens, .sequences = prepared_item.ranges.len };
}

/// Classifier logits for every task of `item`, grouped in schema order, using
/// as many sequences as `options.max_prompt_tokens` requires.
pub fn itemClassificationLogits(
    cb: *const compute.ComputeBackend,
    allocator: Allocator,
    config: EncoderConfig,
    tokenizer: Tokenizer,
    item: *const wire.Item,
    options: Options,
    profile: ?*Profile,
) !ItemLogits {
    var prepared_item = try prepareItem(allocator, tokenizer, item, item.options.preprocessing(options.processor), options);
    defer prepared_item.deinit(allocator);
    return preparedItemLogits(cb, allocator, config, item, &prepared_item, profile);
}

/// Conservative device scratch for one sequence of `tokens` on `config`:
/// hidden-sized activations, the FFN intermediate, disentangled-attention
/// score/c2p/p2c matrices (as if materialized), relative-position tables and
/// the classifier head. The caller multiplies this per-row bound by the
/// physical batch width before acquiring device admission.
pub fn deviceScratchUpperBound(config: EncoderConfig, tokens: usize) !usize {
    const h: usize = config.hiddenSize();
    const i: usize = config.intermediateSize();
    const heads: usize = config.attentionHeads();
    const buckets: usize = switch (config) {
        .deberta => |deberta| deberta.position_buckets,
        .modern_bert => 0,
    };
    const f = @sizeOf(f32);
    var total: usize = 0;
    total = try std.math.add(usize, total, try std.math.mul(usize, 8 * f, try std.math.mul(usize, tokens, h)));
    total = try std.math.add(usize, total, try std.math.mul(usize, 2 * f, try std.math.mul(usize, tokens, i)));
    // DeBERTa retains a correctness fallback that materializes C2C/C2P/P2C.
    // ModernBERT's supported routes are bounded: native and Metal use segment
    // attention, CUDA launches attention directly without a score allocation.
    if (config == .deberta)
        total = try std.math.add(usize, total, try std.math.mul(usize, 3 * f * heads, try std.math.mul(usize, tokens, tokens)));
    total = try std.math.add(usize, total, try std.math.mul(usize, 4 * f, try std.math.mul(usize, buckets, h)));
    total = try std.math.add(usize, total, try std.math.mul(usize, 2 * f, try std.math.mul(usize, tokens, h)));
    if (config == .modern_bert)
        total = try std.math.add(usize, total, try std.math.mul(usize, 8 * 6 * f, try std.math.mul(usize, tokens, h)));
    // Allocator rounding and transient copies.
    return std.math.mul(usize, total, 2);
}

pub fn plannedDeviceScratchUpperBound(config: EncoderConfig, request: *const wire.Request, request_plan: *const Plan, options: Options) !usize {
    if (request.items.len != request_plan.items.len) return error.InvalidExtractionInput;
    if (options.specialty_profile == .pii) {
        var geometry = try maxSpanExtractionGeometry(request, request_plan, spanExtractionProfile(options).?);
        geometry.batch_items = physicalSpanBatchItems(request, request_plan, options);
        return std.math.add(usize, try spanExtractionDeviceScratchUpperBound(config, geometry), specialty_qualification.cuda_matmul_workspace_bytes);
    }
    const encoder = try std.math.mul(usize, try deviceScratchUpperBound(config, maxPlannedSequenceTokens(request_plan)), classificationBatchItems(request, request_plan, options));
    var head_peak: usize = 0;
    const H: usize = config.hiddenSize();
    for (request.items, request_plan.items) |item, prepared| {
        for (prepared.batches) |batch| {
            const sample = batch.samples[0];
            var labels: usize = sample.classification_labels.len;
            for (sample.groups) |group| labels = @max(labels, group.child_markers.len);
            var elements = try std.math.mul(usize, 12 * H, labels);
            if (item.compiled.schema.entities.len != 0 or item.compiled.schema.relations.len != 0) {
                const rows = try std.math.mul(usize, sample.words.len, 8);
                // Span start/end and gathered pairs coexist with the 4H MLP
                // intermediates. Device frees release these before label scores.
                elements = try std.math.add(usize, elements, try std.math.mul(usize, 16 * H, rows));
                elements = try std.math.add(usize, elements, try std.math.mul(usize, 4 * H, sample.words.len));
                // Scores coexist with staging during readback; the next label
                // replaces disposable candidate/selection scratch.
                elements = try std.math.add(usize, elements, try std.math.mul(usize, 2 * labels, rows));
            }
            head_peak = @max(head_peak, try std.math.mul(usize, 2 * @sizeOf(f32), elements));
        }
    }
    const activations = try std.math.add(usize, encoder, try std.math.mul(usize, head_peak, classificationBatchItems(request, request_plan, options)));
    // All GEMMs and physical chunks share one workspace under the model's
    // execution lock. Reserve it once, rather than multiplying by batch size.
    return std.math.add(usize, activations, if (options.specialty_profile != null) specialty_qualification.cuda_matmul_workspace_bytes else 0);
}

pub const SpanExtractionGeometry = struct {
    batch_items: usize = 1,
    source_bytes: usize = 0,
    tokens: usize = 0,
    words: usize = 0,
    labels: usize = 0,
    max_width: usize = 8,

    pub fn spanRows(self: SpanExtractionGeometry) !usize {
        return std.math.mul(usize, self.words, self.max_width) catch return error.ResourceLimitExceeded;
    }
};

/// Geometry is derived from prepared inputs, after the schema and text have
/// consumed the same hard sequence budget that execution will use. Specialty
/// span extraction is serial, so independent maxima are a safe request bound.
pub fn maxSpanExtractionGeometry(request: *const wire.Request, request_plan: *const Plan, profile: SpanExtractionProfile) !SpanExtractionGeometry {
    if (request.items.len != request_plan.items.len or profile.max_width != 8) return error.InvalidExtractionInput;
    var result = SpanExtractionGeometry{ .max_width = profile.max_width };
    for (request.items, request_plan.items) |item, prepared| {
        if (item.compiled.schema.entities.len == 0 and item.compiled.schema.relations.len == 0) continue;
        if (prepared.batches.len == 0) return error.InvalidExtractionInput;
        for (prepared.batches) |batch| {
            if (batch.samples.len != 1) return error.UnsupportedGlinerSpanV2Task;
            const sample = batch.samples[0];
            result.tokens = @max(result.tokens, sample.input_ids.len);
            result.source_bytes = @max(result.source_bytes, sample.original_text.len);
            result.words = @max(result.words, sample.words.len);
            var labels: usize = 0;
            for (sample.groups) |group| {
                if (group.kind != .classification) labels = @max(labels, group.child_markers.len);
            }
            result.labels = @max(result.labels, labels);
        }
    }
    return result;
}

fn checkedProduct(values: []const usize) !usize {
    var result: usize = 1;
    for (values) |value| result = std.math.mul(usize, result, value) catch return error.ResourceLimitExceeded;
    return result;
}

fn checkedAdd(left: usize, right: usize) !usize {
    return std.math.add(usize, left, right) catch return error.ResourceLimitExceeded;
}

/// Backend scratch for one serial markerV0/count_lstm extraction sequence.
/// The encoder and head are sequential. The head bound follows the shortened
/// lifetimes in `gliner_span_extraction`: at most the retained encoder hidden
/// plus span construction, or retained spans plus CountLSTM projection and
/// score/readback buffers. A factor of two covers backend workspace and
/// allocator rounding, consistent with the classifier estimator above.
pub fn spanExtractionDeviceScratchUpperBound(config: EncoderConfig, geometry: SpanExtractionGeometry) !usize {
    if (geometry.batch_items == 0 or geometry.batch_items > 8 or geometry.tokens == 0 or geometry.words == 0 or geometry.labels == 0 or geometry.max_width != 8) return error.InvalidExtractionInput;
    const h: usize = config.hiddenSize();
    const f = @sizeOf(f32);
    const spans = try geometry.spanRows();
    const encoder_peak = try checkedProduct(&.{ geometry.batch_items, try deviceScratchUpperBound(config, geometry.tokens) });
    const hidden_bytes = try checkedProduct(&.{ geometry.batch_items, geometry.tokens, h, f });
    const word_values = try checkedProduct(&.{ geometry.batch_items, geometry.words, h });
    const span_values = try checkedProduct(&.{ geometry.batch_items, spans, h });
    const label_values = try checkedProduct(&.{ geometry.batch_items, geometry.labels, h });
    const score_values = try checkedProduct(&.{ geometry.batch_items, spans, geometry.labels });

    // Two word projections with one retained output peak at <=10*W*H.
    // Gather/concat/out-project peak at <=10*S*H after prompt frees.
    const construction_values = @max(try checkedProduct(&.{ 10, word_values }), try checkedProduct(&.{ 10, span_values }));
    // Resident slot-zero CountLSTM: label + GRU + concat + 4H projector
    // intermediates/output <=9*Q*H. Scoring retains spans and permits one
    // device score tensor plus one readback staging tensor.
    var scoring_values = try checkedAdd(span_values, try checkedProduct(&.{ 9, label_values }));
    scoring_values = try checkedAdd(scoring_values, try checkedProduct(&.{ 2, score_values }));
    const head_values = @max(construction_values, scoring_values);
    const rounded_head = try checkedProduct(&.{ 2, head_values, f });
    const head_peak = try checkedAdd(hidden_bytes, rounded_head);
    return @max(encoder_peak, head_peak);
}

/// Host-side readback and one disposable per-label decoder workspace. Output
/// values and request text remain covered by the normal response/working-set
/// budgets; this prevents all label decoders from accumulating in the result
/// arena while retaining a deterministic admission estimate.
pub fn spanExtractionHostScratchUpperBound(geometry: SpanExtractionGeometry, max_candidates: usize) !usize {
    if (geometry.batch_items == 0 or geometry.batch_items > 8 or geometry.words == 0 or geometry.labels == 0 or geometry.max_width != 8 or max_candidates == 0) return error.InvalidExtractionInput;
    const spans = try geometry.spanRows();
    const readback = try checkedProduct(&.{ geometry.batch_items, spans, geometry.labels, @sizeOf(f32) });
    const candidate_bytes = @sizeOf(@import("../pipelines/gliner_boundary_decode.zig").Candidate);
    // Candidate builder capacity (up to about 2C), ranked rows, by-end rows,
    // and the selected result coexist in the explicit weighted decoder.
    const candidate_arrays = try checkedProduct(&.{ 5, max_candidates, candidate_bytes });
    const words = std.math.divCeil(usize, max_candidates, 64) catch return error.ResourceLimitExceeded;
    const candidate_rows = try checkedAdd(max_candidates, 1);
    const history = try checkedProduct(&.{ candidate_rows, words, @sizeOf(u64) });
    const scalar_arrays = try checkedProduct(&.{ 2, candidate_rows, @sizeOf(usize) });
    var decoder = try checkedAdd(candidate_arrays, history);
    decoder = try checkedAdd(decoder, scalar_arrays);
    decoder = try checkedAdd(decoder, max_candidates); // keep flags
    const packed_words = try checkedProduct(&.{ geometry.batch_items, geometry.words, @sizeOf(processor.Word) + 2 * @sizeOf(usize) });
    const packed_labels = try checkedProduct(&.{ geometry.batch_items, geometry.labels, 2 * @sizeOf(usize) });
    const packed_spans = try checkedProduct(&.{ geometry.batch_items, spans, 2 * @sizeOf(u32) + 4 * @sizeOf(usize) });
    const coordinate_maps = try checkedProduct(&.{ try checkedAdd(geometry.source_bytes, 1), 2 * @sizeOf(usize) });
    const packed_metadata = try checkedProduct(&.{ geometry.batch_items, @sizeOf(@import("gliner_span_extraction.zig").BatchItem) + 20 * @sizeOf(f32) + @sizeOf(usize) + @sizeOf(bool) });
    var packed_bytes = try checkedAdd(try checkedAdd(packed_words, packed_labels), packed_metadata);
    packed_bytes = try checkedAdd(packed_bytes, packed_spans);
    packed_bytes = try checkedAdd(packed_bytes, coordinate_maps);
    packed_bytes = try checkedAdd(packed_bytes, 64 * 1024); // host tensor descriptors and temporary names
    return checkedAdd(try checkedAdd(readback, decoder), packed_bytes);
}

/// DeBERTa span checkpoints retain their established request ceiling. A
/// ModernBERT span checkpoint may use its declared context because all three
/// supported backends use bounded-memory attention; runtime admission still
/// accounts for its linear activations and FFN workspace.
pub fn sequenceTokenCeiling(config: EncoderConfig, deberta_limit: usize, cuda_backend: bool) usize {
    return switch (config) {
        .deberta => |deberta| @min(@as(usize, deberta.max_position_embeddings), deberta_limit),
        .modern_bert => |modern| @min(@as(usize, modern.max_position_embeddings), if (cuda_backend) @as(usize, 8192) else std.math.maxInt(usize)),
    };
}

/// Longest planned sequence, for executor-contract token validation and
/// device admission.
pub fn maxPlannedSequenceTokens(request_plan: *const Plan) usize {
    var longest: usize = 0;
    for (request_plan.items) |item| for (item.batches) |batch| {
        longest = @max(longest, batch.samples[0].input_ids.len);
    };
    return longest;
}

test "gliner span v2 device scratch bound covers a large 512-token sequence" {
    try built_architectures.skipUnless(.gliner);
    const large = deberta_mod.Config{ .hidden_size = 1024, .num_hidden_layers = 24, .num_attention_heads = 16, .intermediate_size = 4096 };
    const bytes = try deviceScratchUpperBound(.{ .deberta = large }, 512);
    // Materialized 16-head 512x512 scores alone are 16 MiB per matrix.
    try std.testing.expect(bytes >= 3 * 16 * 512 * 512 * 4);
    try std.testing.expect(bytes < 512 * 1024 * 1024);
}

test "PII span scratch includes width-eight construction scoring and readback" {
    try built_architectures.skipUnless(.gliner);
    const config = EncoderConfig{ .deberta = .{
        .hidden_size = 768,
        .num_hidden_layers = 12,
        .num_attention_heads = 12,
        .intermediate_size = 3072,
        .position_buckets = 256,
    } };
    const geometry = SpanExtractionGeometry{ .tokens = 512, .words = 400, .labels = 42, .max_width = 8 };
    const classifier = try deviceScratchUpperBound(config, geometry.tokens);
    const extraction = try spanExtractionDeviceScratchUpperBound(config, geometry);
    try std.testing.expect(extraction > classifier);
    // The retained span matrix alone is about 9.4 MiB; construction carries
    // several simultaneous width-expanded projections and must dominate it.
    try std.testing.expect(extraction > 128 * 1024 * 1024);
    try std.testing.expect(extraction < 1024 * 1024 * 1024);

    const host = try spanExtractionHostScratchUpperBound(geometry, 4096);
    try std.testing.expect(host > 400 * 8 * 42 * @sizeOf(f32));
    try std.testing.expect(host < 16 * 1024 * 1024);
}

test "PII span scratch rejects unsupported geometry and checked overflow" {
    try built_architectures.skipUnless(.gliner);
    const config = EncoderConfig{ .deberta = .{} };
    try std.testing.expectError(error.InvalidExtractionInput, spanExtractionDeviceScratchUpperBound(config, .{ .tokens = 32, .words = 8, .labels = 4, .max_width = 7 }));
    try std.testing.expectError(error.ResourceLimitExceeded, spanExtractionDeviceScratchUpperBound(config, .{ .tokens = 32, .words = std.math.maxInt(usize), .labels = 4 }));
}

test "gliner span v2 preserves DeBERTa 512 ceiling and admits Decide 1B context with bounded scratch" {
    try built_architectures.skipUnless(.gliner);
    const deberta = EncoderConfig{ .deberta = .{ .max_position_embeddings = 512 } };
    const modern = EncoderConfig{ .modern_bert = .{
        .vocab_size = 50378,
        .hidden_size = 1792,
        .num_hidden_layers = 28,
        .num_attention_heads = 28,
        .intermediate_size = 3840,
        .max_position_embeddings = 7999,
        .local_attention_window = 128,
        .global_attn_every_n_layers = 3,
    } };
    try std.testing.expectEqual(@as(usize, 512), sequenceTokenCeiling(deberta, 512, false));
    try std.testing.expectEqual(@as(usize, 7999), sequenceTokenCeiling(modern, 512, false));
    try std.testing.expectEqual(@as(usize, 7999), sequenceTokenCeiling(modern, 512, true));
    const oversized_modern = EncoderConfig{ .modern_bert = .{ .max_position_embeddings = 8193 } };
    try std.testing.expectEqual(@as(usize, 8192), sequenceTokenCeiling(oversized_modern, 512, true));
    const bytes = try deviceScratchUpperBound(modern, 7999);
    try std.testing.expect(bytes > 1024 * 1024 * 1024);
    try std.testing.expect(bytes < 8 * 1024 * 1024 * 1024);
}

/// Tokenized, split request. Built before the model lock is taken.
pub const Plan = struct {
    items: []PreparedItem,
    prompt_tokens: usize,

    pub fn deinit(self: *Plan, allocator: Allocator) void {
        for (self.items) |*item| item.deinit(allocator);
        allocator.free(self.items);
        self.* = undefined;
    }
};

/// Preflight, tokenization and splitting for the whole request, including
/// the request-wide encoded-token budget. Uses only the tokenizer.
pub fn plan(allocator: Allocator, tokenizer: Tokenizer, request: *const wire.Request, options: Options) !Plan {
    try preflight(request, options);
    const items = try allocator.alloc(PreparedItem, request.items.len);
    var prepared: usize = 0;
    errdefer {
        for (items[0..prepared]) |*item| item.deinit(allocator);
        allocator.free(items);
    }
    var prompt_tokens: usize = 0;
    for (request.items, items, 0..) |*item, *out, index| {
        try progress(options, index, "tokenizing");
        var processor_options = item.options.preprocessing(options.processor);
        processor_options.control = options.control;
        var overflow: usize = 0;
        processor_options.overflow_tokens = &overflow;
        out.* = prepareItem(allocator, tokenizer, item, processor_options, options) catch |err| {
            if (options.failure) |failure| {
                // Window planning can stop inside this input. Include earlier
                // inputs in the request count without tokenizing the suffix.
                if (err == error.ExtractionRequestLimitExceeded) {
                    if (failure.limit) |*limit| {
                        limit.used +|= prompt_tokens;
                        limit.lower_bound = limit.lower_bound or index + 1 < items.len;
                    }
                }
                if (err == error.BoundarySequenceLimitExceeded) {
                    const allowed = if (options.specialty_profile != null) @min(512, processor_options.max_sequence_tokens) else processor_options.max_sequence_tokens;
                    failure.limit = .{ .name = "sequence_tokens", .used = @max(overflow, allowed +| 1), .allowed = allowed, .lower_bound = true };
                }
            }
            return err;
        };
        prepared += 1;
        prompt_tokens = std.math.add(usize, prompt_tokens, out.prompt_tokens) catch return error.ExtractionRequestLimitExceeded;
        if (prompt_tokens > options.max_request_tokens) {
            if (options.failure) |failure| failure.limit = .{ .name = "request_tokens", .used = prompt_tokens, .allowed = options.max_request_tokens, .lower_bound = index + 1 < items.len };
            return error.ExtractionRequestLimitExceeded;
        }
    }
    return .{ .items = items, .prompt_tokens = prompt_tokens };
}

pub fn canBatchClassifications(request: *const wire.Request, request_plan: *const Plan) bool {
    if (request.items.len == 0 or request.items.len != request_plan.items.len) return false;
    for (request.items, request_plan.items) |item, prepared| {
        if (item.compiled.schema.entities.len != 0 or item.compiled.schema.relations.len != 0 or prepared.document != null or prepared.batches.len != 1 or prepared.batches[0].samples.len != 1 or prepared.ranges.len != 1) return false;
    }
    return true;
}

/// Shared physical reservation for request rows and windows within one item.
pub fn physicalSpanBatchItems(request: *const wire.Request, request_plan: *const Plan, options: Options) usize {
    var result = extractionBatchItems(request, request_plan, options);
    if (options.specialty_profile == .pii) for (request_plan.items) |item| {
        if (item.document != null) result = @max(result, @min(@min(item.batches.len, options.extraction_batch_items), 8));
    };
    return result;
}

pub fn extractionBatchItems(request: *const wire.Request, request_plan: *const Plan, options: Options) usize {
    if (options.specialty_profile != .pii or options.extraction_batch_items <= 1 or request.items.len <= 1 or request.items.len != request_plan.items.len) return 1;
    for (request.items, request_plan.items) |item, prepared| {
        if (item.compiled.schema.entities.len == 0 or item.compiled.schema.relations.len != 0 or item.compiled.schema.classifications.len != 0 or
            prepared.batches.len != 1 or prepared.batches[0].samples.len != 1) return 1;
    }
    return @min(@min(options.extraction_batch_items, 8), request.items.len);
}

fn executePiiBatches(cb: *const compute.ComputeBackend, allocator: Allocator, config: EncoderConfig, request: *const wire.Request, request_plan: *const Plan, options: Options, writer: *wire.ResponseWriter) !void {
    if (std.meta.activeTag(config) != .deberta) return error.UnsupportedGlinerSpanV2Task;
    const core = @import("gliner_span_extraction.zig");
    var remaining_values = options.pipeline.max_output_values;
    var offset: usize = 0;
    while (offset < request.items.len) {
        if (remaining_values == 0) return error.ExtractionOutputLimitExceeded;
        try progress(options, offset, "encoder");
        const n = @min(extractionBatchItems(request, request_plan, options), request.items.len - offset);
        var sequence_length: usize = 0;
        for (request_plan.items[offset..][0..n]) |prepared|
            sequence_length = @max(sequence_length, prepared.batches[0].samples[0].input_ids.len);
        if (sequence_length == 0 or sequence_length > 512) return error.InvalidExtractionInput;
        const tokens = try std.math.mul(usize, n, sequence_length);
        const ids = try allocator.alloc(i64, tokens);
        defer allocator.free(ids);
        const mask = try allocator.alloc(i64, tokens);
        defer allocator.free(mask);
        @memset(ids, 0);
        @memset(mask, 0);
        const items = try allocator.alloc(core.BatchItem, n);
        defer allocator.free(items);
        for (items, request.items[offset..][0..n], request_plan.items[offset..][0..n], 0..) |*out, *item, prepared, row| {
            const sample = prepared.batches[0].samples[0];
            @memcpy(ids[row * sequence_length ..][0..sample.input_ids.len], sample.input_ids);
            @memset(mask[row * sequence_length ..][0..sample.input_ids.len], 1);
            var native_options = item.options.native(options.pipeline);
            native_options.control = options.control;
            native_options.max_output_values = remaining_values;
            // Window candidates must remain unfiltered until the shared
            // document merger rebases coordinates and resolves overlaps.
            if (prepared.document != null) native_options.overlap = .allow;
            out.* = .{
                .sample = sample,
                .compiled = &item.compiled,
                .options = native_options,
                .head_options = .{ .require_device_gru = true, .legacy_greedy_overlap = prepared.document == null and !item.options.overlap_explicit },
            };
        }
        cb.preferEagerQuantMirrors(true);
        const hidden = try deberta_arch.forwardCtProfiled(cb, allocator, config.deberta, ids, mask, n, sequence_length, deberta_mod.glinerPrefersWeightMirrors(config.deberta), null);
        defer cb.free(hidden);
        try progress(options, offset, "decoding");
        var extracted = try core.runBatchFromHidden(cb, allocator, hidden, config.hiddenSize(), sequence_length, items);
        defer extracted.deinit();
        for (extracted.samples, request.items[offset..][0..n], request_plan.items[offset..][0..n], 0..) |decoded, *item, *prepared, row| {
            try progress(options, offset + row, "decoding");
            var windowed: ?pipeline.Result = null;
            defer if (windowed) |*result| result.deinit();
            if (prepared.document != null) {
                var native_options = item.options.native(options.pipeline);
                native_options.control = options.control;
                native_options.max_output_values = remaining_values;
                windowed = try @import("gliner_span_long_executor.zig").presentSingleWindow(cb, allocator, config, item, prepared, decoded, native_options, .{ .require_device_gru = true, .legacy_greedy_overlap = !item.options.overlap_explicit });
            }
            const sample = if (windowed) |result| result.samples[0] else decoded;
            var used: usize = 0;
            for (sample.entities) |entity| used = try std.math.add(usize, used, entity.values.len);
            if (used > remaining_values) return error.ExtractionOutputLimitExceeded;
            remaining_values -= used;
            try writer.append(item.*, sample);
        }
        offset += n;
    }
}

/// Shared by device admission and execution. Split-task and windowed plans keep
/// their single-sequence reservation even when ordinary items support batching.
pub fn classificationBatchItems(request: *const wire.Request, request_plan: *const Plan, options: Options) usize {
    if (options.classification_batch_items <= 1 or request.items.len <= 1 or !canBatchClassifications(request, request_plan)) return 1;
    const admitted = if (options.specialty_profile == .gliguard) @min(options.classification_batch_items, 8) else options.classification_batch_items;
    const token_limited = if (options.classification_batch_tokens == std.math.maxInt(usize))
        admitted
    else
        @max(1, options.classification_batch_tokens / @max(1, maxPlannedSequenceTokens(request_plan)));
    return @min(admitted, token_limited, request.items.len);
}

test "GLiNER Decide Metal classification batches respect padded token admission" {
    try built_architectures.skipUnless(.gliner);
    const a = std.testing.allocator;
    var request = try wire.parseJson(a,
        \\{"schema_version":2,"model":"m","schema":{"classifications":[{"name":"intent","labels":["sales","support"]}]},"inputs":[{"content":"a"},{"content":"b"},{"content":"c"},{"content":"d"},{"content":"e"},{"content":"f"},{"content":"g"},{"content":"h"}]}
    , .{});
    defer request.deinit();
    var ids: [384]i64 = @splat(1);
    var samples: [1]processor.Sample = undefined;
    samples[0].input_ids = &ids;
    var batches: [1]processor.PreparedBatch = undefined;
    batches[0].samples = &samples;
    var ranges = [_]TaskRange{.{ .start = 0, .end = 1 }};
    var items: [8]PreparedItem = undefined;
    for (&items) |*item| item.* = .{ .batches = &batches, .ranges = &ranges, .prompt_tokens = 384 };
    const prepared = Plan{ .items = &items, .prompt_tokens = 8 * 384 };
    const policy = @import("../models/gliner_decide_qualification.zig").MetalExecutionPolicy{};
    const options = Options{ .classification_batch_items = policy.batch_items, .classification_batch_tokens = policy.padded_batch_tokens };
    try std.testing.expectEqual(@as(usize, 2), classificationBatchItems(&request, &prepared, options));
}

test "gliner span v2 batch admission preserves serial scratch for split tasks" {
    try built_architectures.skipUnless(.gliner);
    const a = std.testing.allocator;
    var request = try wire.parseJson(a,
        \\{"schema_version":2,"model":"m","schema":{"classifications":[{"name":"intent","labels":["sales","support"]}]},"inputs":[{"content":"Help"},{"content":"Buy"}]}
    , .{});
    defer request.deinit();
    // Only cardinality is inspected; no token or model buffers are needed for
    // the admission decision. One item later splits into two encoder rows.
    var samples: [1]processor.Sample = undefined;
    var batches: [2]processor.PreparedBatch = undefined;
    batches[0].samples = &samples;
    var ranges = [_]TaskRange{ .{ .start = 0, .end = 1 }, .{ .start = 1, .end = 2 } };
    var items = [_]PreparedItem{
        .{ .batches = batches[0..1], .ranges = ranges[0..1], .prompt_tokens = 16 },
        .{ .batches = batches[0..1], .ranges = ranges[0..1], .prompt_tokens = 32 },
    };
    const prepared = Plan{ .items = &items, .prompt_tokens = 48 };
    const options = Options{ .classification_batch_items = 8 };
    try std.testing.expectEqual(@as(usize, 2), classificationBatchItems(&request, &prepared, options));
    items[0].batches = &batches;
    items[0].ranges = &ranges;
    try std.testing.expectEqual(@as(usize, 1), classificationBatchItems(&request, &prepared, options));
}

fn plannedClassificationBatch(cb: *const compute.ComputeBackend, allocator: Allocator, config: EncoderConfig, request: *const wire.Request, request_plan: *const Plan, options: Options) ![]ItemLogits {
    const result = try allocator.alloc(ItemLogits, request.items.len);
    var built: usize = 0;
    errdefer {
        for (result[0..built]) |*item| item.deinit(allocator);
        allocator.free(result);
    }
    while (built < result.len) {
        try progress(options, built, "encoder");
        const n = @min(classificationBatchItems(request, request_plan, options), result.len - built);
        const samples = try allocator.alloc(processor.Sample, n);
        defer allocator.free(samples);
        const counts = try allocator.alloc([]const usize, n);
        defer allocator.free(counts);
        var counts_built: usize = 0;
        defer for (counts[0..counts_built]) |row| allocator.free(row);
        for (samples, counts, 0..) |*sample, *row, i| {
            const classifications = request.items[built + i].compiled.schema.classifications;
            const values = try allocator.alloc(usize, classifications.len);
            for (classifications, values) |classification, *value| value.* = classification.task.labels.len;
            row.* = values;
            counts_built += 1;
            sample.* = request_plan.items[built + i].batches[0].samples[0];
        }
        const rows = try classificationBatchLogits(cb, allocator, config, samples, counts, null);
        defer allocator.free(rows);
        for (rows, 0..) |row, i| result[built + i] = .{ .rows = row, .prompt_tokens = request_plan.items[built + i].prompt_tokens, .sequences = 1 };
        built += n;
    }
    return result;
}

/// Runs a plan built by `plan` for the same request. The caller owns the
/// managed backend, model lock and admission for the complete execution.
pub fn executePlanned(cb: ?*const compute.ComputeBackend, allocator: Allocator, config: EncoderConfig, request: *const wire.Request, request_plan: *const Plan, options: Options) ![]u8 {
    if (options.classification_results) |results| {
        if (cb != null or results.len != request.items.len or !canBatchClassifications(request, request_plan)) return error.InvalidExtractionInput;
    } else if (options.compiled_session == null) {
        const backend = cb orelse return error.InvalidExtractionInput;
        if (backend.kind() != .native and backend.kind() != .metal and backend.kind() != .cuda and backend.kind() != .wasm) return error.UnsupportedExtractionBackend;
    }
    if (request_plan.items.len != request.items.len) return error.InvalidExtractionInput;
    if (options.compiled_session) |session| {
        if (session.backend() != .pjrt) return error.UnsupportedExtractionBackend;
        if (cb != null or options.classification_results != null) return error.InvalidExtractionInput;
        for (request.items, request_plan.items) |item, prepared| {
            if (item.compiled.schema.entities.len != 0 or item.compiled.schema.relations.len != 0 or prepared.document != null) return error.UnsupportedGlinerSpanV2Task;
        }
    }
    if (options.classification_batch_items == 0 or options.classification_batch_tokens == 0) return error.InvalidExtractionInput;
    if (options.extraction_batch_items == 0) return error.InvalidExtractionInput;
    if (options.decide_request != null and request.items.len != 1) return error.InvalidExtractionInput;
    var writer = wire.ResponseWriter.init(allocator, options.max_response_bytes, request.items.len);
    defer writer.deinit();
    try writer.begin(request.model);
    if (options.compiled_session == null and options.classification_results == null and (cb.?.kind() == .cuda or cb.?.kind() == .metal) and extractionBatchItems(request, request_plan, options) > 1) {
        try executePiiBatches(cb.?, allocator, config, request, request_plan, options, &writer);
        return writer.finish(request_plan.prompt_tokens);
    }
    const batched: ?[]const ItemLogits = if (options.classification_results) |results| results else if (options.compiled_session == null and options.classification_results == null and (cb.?.kind() == .cuda or cb.?.kind() == .metal) and classificationBatchItems(request, request_plan, options) > 1)
        try plannedClassificationBatch(cb.?, allocator, config, request, request_plan, options)
    else
        null;
    defer if (options.classification_results == null) if (batched) |items| {
        for (items) |item| {
            var owned = item;
            owned.deinit(allocator);
        }
        allocator.free(items);
    };
    var remaining_values = options.pipeline.max_output_values;
    for (request.items, request_plan.items, 0..) |*item, *prepared_item, index| {
        if (remaining_values == 0) return error.ExtractionOutputLimitExceeded;
        try progress(options, index, "encoder");
        if (item.compiled.schema.entities.len != 0 or item.compiled.schema.relations.len != 0) {
            const extraction_profile = spanExtractionProfile(options) orelse return error.UnsupportedGlinerSpanV2Task;
            var native_options = item.options.native(options.pipeline);
            native_options.control = options.control;
            native_options.max_output_values = remaining_values;
            var extracted = if (prepared_item.document != null)
                if (extraction_profile.allow_long_documents)
                    try @import("gliner_span_long_executor.zig").extractEncoder(cb.?, allocator, config, item, prepared_item, native_options, .{ .require_device_gru = options.specialty_profile == .pii, .legacy_greedy_overlap = extraction_profile.omitted_overlap == .legacy_greedy and !item.options.overlap_explicit }, options.extraction_batch_items)
                else
                    return error.UnsupportedGlinerSpanV2Task
            else blk: {
                const sample = prepared_item.batches[0].samples[0];
                // Preserve the established ModernBERT wrapper. Exact specialty
                // profiles use the shared hidden-state head and may select the
                // already-qualified DeBERTa encoder.
                if (config == .modern_bert and options.span_extraction_profile == null)
                    break :blk try @import("gliner_span_extraction.zig").run(cb.?, allocator, config.modern_bert, sample, &item.compiled, native_options);
                const hidden = try encodeSample(cb.?, allocator, config, sample);
                defer cb.?.free(hidden);
                break :blk try @import("gliner_span_extraction.zig").runFromHidden(cb.?, allocator, hidden, @intCast(config.hiddenSize()), sample, &item.compiled, native_options, .{
                    .max_width = extraction_profile.max_width,
                    .require_device_gru = options.specialty_profile == .pii,
                    .legacy_greedy_overlap = extraction_profile.omitted_overlap == .legacy_greedy and !item.options.overlap_explicit,
                });
            };
            defer extracted.deinit();
            const sample = extracted.samples[0];
            var used = sample.relations.len;
            for (sample.entities) |entity| used += entity.values.len;
            for (sample.classifications) |task| used += task.labels.len;
            if (used > remaining_values) return error.ExtractionOutputLimitExceeded;
            remaining_values -= used;
            try writer.append(item.*, sample);
            continue;
        }
        var logits = if (batched) |items| items[index] else if (options.compiled_session) |session| try compiledItemLogits(session, allocator, item, prepared_item, options.control) else try preparedItemLogits(cb.?, allocator, config, item, prepared_item, null);
        defer if (batched == null) logits.deinit(allocator);
        const const_rows = try allocator.alloc([]const f64, logits.rows.len);
        defer allocator.free(const_rows);
        for (logits.rows, const_rows) |row, *out| out.* = row;

        try progress(options, index, "decoding");
        var pipeline_options = item.options.native(options.pipeline);
        pipeline_options.control = options.control;
        pipeline_options.max_output_values = remaining_values;
        var presented = try pipeline.presentClassifications(allocator, &item.compiled, const_rows, 1.0, pipeline_options);
        defer presented.deinit();
        if (presented.output_values > remaining_values) return error.ExtractionOutputLimitExceeded;
        remaining_values -= presented.output_values;

        observation.emit(options.observer, .{ .sample_decoded = .{ .prompt_tokens = prepared_item.prompt_tokens, .output_values = presented.output_values } });
        try progress(options, index, "serializing");
        if (options.decide_request) |decision| {
            var arena = std.heap.ArenaAllocator.init(allocator);
            defer arena.deinit();
            const json = try decision_api.trainedClassifications(arena.allocator(), decision, presented.classifications, request_plan.prompt_tokens);
            if (json.len > options.max_response_bytes) return error.ExtractionOutputLimitExceeded;
            return allocator.dupe(u8, json);
        }
        try writer.append(item.*, .{ .classifications = presented.classifications, .classification_solver = presented.diagnostics });
    }
    try progress(options, null, "serializing");
    return writer.finish(request_plan.prompt_tokens);
}

pub fn execute(cb: *const compute.ComputeBackend, allocator: Allocator, config: EncoderConfig, tokenizer: Tokenizer, request: *const wire.Request, options: Options) ![]u8 {
    var request_plan = try plan(allocator, tokenizer, request, options);
    defer request_plan.deinit(allocator);
    return executePlanned(cb, allocator, config, request, &request_plan, options);
}

test "gliner span v2 task split is greedy, contiguous and never splits an unreachable budget" {
    try built_architectures.skipUnless(.gliner);
    const a = std.testing.allocator;
    // Prompt length = text + sum of task costs.
    const Costs = struct {
        text: usize,
        tasks: []const usize,
        fn len(self: *const @This(), start: usize, end: usize) anyerror!usize {
            var total = self.text;
            for (self.tasks[start..end]) |cost| total += cost;
            return total;
        }
    };
    const fits = Costs{ .text = 100, .tasks = &.{ 50, 50, 50 } };
    const one = try planTaskRanges(a, 3, 512, &fits, Costs.len);
    defer a.free(one);
    try std.testing.expectEqualSlices(TaskRange, &.{.{ .start = 0, .end = 3 }}, one);

    const split = Costs{ .text = 300, .tasks = &.{ 100, 100, 150, 200, 50 } };
    const ranges = try planTaskRanges(a, 5, 512, &split, Costs.len);
    defer a.free(ranges);
    // 400, 500 | 450 | 500 | 350: tasks 3 and 4 together would be 550.
    try std.testing.expectEqualSlices(TaskRange, &.{ .{ .start = 0, .end = 2 }, .{ .start = 2, .end = 3 }, .{ .start = 3, .end = 4 }, .{ .start = 4, .end = 5 } }, ranges);

    // Task 3 alone (300 + 400) exceeds the budget: one sequence, not four.
    const unreachable_budget = Costs{ .text = 300, .tasks = &.{ 100, 100, 150, 400, 50 } };
    const single = try planTaskRanges(a, 5, 512, &unreachable_budget, Costs.len);
    defer a.free(single);
    try std.testing.expectEqualSlices(TaskRange, &.{.{ .start = 0, .end = 5 }}, single);

    const disabled = try planTaskRanges(a, 5, 0, &split, Costs.len);
    defer a.free(disabled);
    try std.testing.expectEqualSlices(TaskRange, &.{.{ .start = 0, .end = 5 }}, disabled);
}

test "gliner span v2 preflight accepts classification and rejects span tasks" {
    try built_architectures.skipUnless(.gliner);
    const a = std.testing.allocator;
    var ok = try wire.parseJson(a,
        \\{"schema_version":2,"model":"decide","schema":{"classifications":[{"name":"intent","labels":["a","b"]}]},"inputs":[{"content":"x"}]}
    , .{});
    defer ok.deinit();
    try preflight(&ok, .{});
    var mixed = try wire.parseJson(a,
        \\{"schema_version":2,"model":"decide","schema":{"entities":["person"],"classifications":[{"name":"intent","labels":["a","b"]}]},"inputs":[{"content":"x"}]}
    , .{});
    defer mixed.deinit();
    try std.testing.expectError(error.UnsupportedGlinerSpanV2Task, preflight(&mixed, .{}));
}

fn jsonNumber(value: std.json.Value) f64 {
    return switch (value) {
        .float => |f| f,
        .integer => |i| @floatFromInt(i),
        else => std.math.nan(f64),
    };
}

fn thresholdMargin(logits: []const std.json.Value, threshold: f64) f64 {
    const cut = @log(threshold / (1 - threshold));
    var margin = std.math.inf(f64);
    for (logits) |value| margin = @min(margin, @abs(jsonNumber(value) - cut));
    return margin;
}

fn topTwoMargin(logits: []const std.json.Value) f64 {
    var first = -std.math.inf(f64);
    var second = -std.math.inf(f64);
    for (logits) |value| {
        const logit = jsonNumber(value);
        if (logit > first) {
            second = first;
            first = logit;
        } else if (logit > second) second = logit;
    }
    return first - second;
}

// Parity against testdata/gliner25/decide/cases.json, captured from upstream
// gliner2==2.0.0 by scripts/gliner25/decide_oracle.py. Checks the exact
// model-facing ids, every classifier logit, and the presented decisions.
fn testDecideParity(directory: []const u8, backend: enum { native, metal, cuda }, logit_tolerance: f64) !void {
    const a = std.testing.allocator;
    const fixtures = @import("../architectures/gliner/boundary_parity_test.zig");
    const bytes = try fixtures.fixtureBytes(a, "decide/cases.json");
    defer a.free(bytes);
    var fixture = try std.json.parseFromSlice(std.json.Value, a, bytes, .{});
    defer fixture.deinit();

    const factory = @import("../architectures/session_factory.zig");
    const session = switch (backend) {
        .native => try factory.createNativeSession(a, directory),
        .metal => try factory.createMetalSession(a, directory),
        // This oracle records the original FP32 encoder, or the packed Q8
        // checkpoint's existing route. Test automatic BF16 against its own oracle.
        .cuda => try factory.createGlinerCudaSessionWithPrecision(a, directory, .fp32),
    };
    defer session.close();
    const session_config = try factory.getGlinerSpanConfig(session);
    const config: EncoderConfig = switch (session_config) {
        .deberta => |value| .{ .deberta = value },
        .modern_bert => |value| .{ .modern_bert = value },
    };
    const deberta = switch (session_config) {
        .deberta => |value| value,
        else => return error.TestUnexpectedResult,
    };
    try std.testing.expectEqual(@as(u32, 1024), deberta.hidden_size);
    try std.testing.expectEqual(deberta_mod.GlinerCountLayer.count_lstm, deberta.gliner_count_layer);
    const tokenizer_path = try std.fs.path.join(a, &.{ directory, "tokenizer.json" });
    defer a.free(tokenizer_path);
    const tokenizer_bytes = try @import("../util/c_file.zig").readFile(a, tokenizer_path);
    defer a.free(tokenizer_bytes);
    const tokenizer = try @import("inference_hf_tokenizer").HfTokenizer.loadFromBytes(a, tokenizer_bytes);
    defer tokenizer.tokenizer().deinitTokenizer();

    // Accelerator sessions require process isolation for uninterruptible work.
    const watchdog = if (backend != .native) try @import("../hard_cancellation_watchdog.zig").HardCancellationWatchdog.create(a) else null;
    defer if (watchdog) |owner| owner.destroy();
    if (watchdog) |owner| try owner.start(std.testing.io);
    const control = Control{ .hard_cancellation = if (watchdog) |owner| owner.boundary() else null, .deadline_ns = @import("antfly_platform").time.monotonicNs() + 600 * std.time.ns_per_s };
    var managed = try compute_provider.acquire(session, a, null, control);
    defer managed.deinit();
    const cb = &managed.backend;

    var max_logit_error: f64 = 0;
    for (fixture.value.object.get("classification").?.array.items) |case_value| {
        const case = case_value.object;
        const name = case.get("name").?.string;
        const raw = try std.json.Stringify.valueAlloc(a, .{
            .schema_version = @as(u32, 2),
            .model = "fastino/GLiNER2.5-Decide",
            .schema = case.get("v2_schema").?,
            .inputs = .{.{ .content = case.get("text").?.string }},
        }, .{});
        defer a.free(raw);
        var request = try wire.parseJson(a, raw, .{});
        defer request.deinit();
        const item = request.items[0];

        var prepared = try processor.prepare(a, tokenizer.tokenizer(), &.{.{ .text = item.text, .schema = &item.compiled }}, (Options{}).processor);
        defer prepared.deinit();
        const sample = prepared.samples[0];
        const expected_ids = case.get("input_ids").?.array.items;
        errdefer std.debug.print("case {s}: ids differ\n", .{name});
        try std.testing.expectEqual(expected_ids.len, sample.input_ids.len);
        for (expected_ids, sample.input_ids) |expected, actual| try std.testing.expectEqual(expected.integer, actual);

        const classifications = item.compiled.schema.classifications;
        const counts = try a.alloc(usize, classifications.len);
        defer a.free(counts);
        for (classifications, counts) |classification, *count| count.* = classification.task.labels.len;
        const cuda_before = if (comptime @import("build_options").enable_cuda) factory.getCudaRuntimeStats(session) else null;
        const rows = try classificationLogits(cb, a, config, sample, counts);
        defer freeRows(a, rows);
        if (comptime @import("build_options").enable_cuda) {
            if (cuda_before) |before| {
                const after = factory.getCudaRuntimeStats(session).?;
                try std.testing.expect(after.kernel_launches > before.kernel_launches);
                try std.testing.expectEqual(before.to_float32_calls + 1, after.to_float32_calls);
            }
        }
        const expected_rows = case.get("classifier_logits").?.array.items;
        try std.testing.expectEqual(expected_rows.len, rows.len);
        for (expected_rows, rows) |expected_row, row| {
            try std.testing.expectEqual(expected_row.array.items.len, row.len);
            for (expected_row.array.items, row) |expected, actual| {
                const want: f64 = switch (expected) {
                    .float => |f| f,
                    .integer => |i| @floatFromInt(i),
                    else => return error.InvalidFixture,
                };
                max_logit_error = @max(max_logit_error, @abs(want - actual));
            }
        }

        const const_rows = try a.alloc([]const f64, rows.len);
        defer a.free(const_rows);
        for (rows, const_rows) |row, *out| out.* = row;
        var presented = try pipeline.presentClassifications(a, &item.compiled, const_rows, 1.0, item.options.native(.{}));
        defer presented.deinit();
        const expected_result = case.get("result").?.object;
        try std.testing.expectEqual(expected_result.count(), presented.classifications.len);
        for (presented.classifications, expected_rows, item.compiled.schema.classifications) |classification, expected_row, task| {
            // A reference decision margin inside the logit tolerance is a
            // genuine tie at this precision (e.g. Q8_0): the top-2 gap for a
            // single-label task, the distance from the threshold for a
            // multi-label one. Either outcome is acceptable there.
            const margin = if (task.mode == .multi)
                thresholdMargin(expected_row.array.items, task.task.threshold)
            else
                topTwoMargin(expected_row.array.items);
            if (backend != .cuda and margin < 2 * logit_tolerance) {
                std.debug.print("case {s} task {s}: near-tie (margin {d:.4}), decision not compared\n", .{ name, classification.name, margin });
                continue;
            }
            const expected = expected_result.get(classification.name).?;
            const expected_labels: []const std.json.Value = switch (expected) {
                .array => |list| list.items,
                .object => &.{expected},
                else => return error.InvalidFixture,
            };
            errdefer std.debug.print("case {s} task {s}: decision differs\n", .{ name, classification.name });
            try std.testing.expectEqual(expected_labels.len, classification.labels.len);
            for (expected_labels, classification.labels) |want, got| {
                try std.testing.expectEqualStrings(want.object.get("label").?.string, got.label);
                try std.testing.expectApproxEqAbs(@as(f32, @floatCast(want.object.get("confidence").?.float)), got.confidence, @as(f32, @floatCast(if (backend == .cuda) @min(logit_tolerance, 5e-3) else logit_tolerance)));
            }
        }
    }
    std.debug.print("GLiNER2.5-Decide {s} max classifier logit error {e}\n", .{ @tagName(backend), max_logit_error });
    try std.testing.expect(max_logit_error <= logit_tolerance);
}

test "gliner span v2 GLiNER2.5-Decide native parity" {
    try built_architectures.skipUnless(.gliner);
    const directory = @import("antfly_platform").env.getenv("ANTFLY_GLINER25_DECIDE_MODEL_DIR") orelse @import("antfly_platform").env.getenv("ANTFLY_GLINER_DECIDE_MODEL") orelse return error.SkipZigTest;
    try testDecideParity(directory, .native, 2e-3);
}

test "gliner span v2 GLiNER2.5-Decide Metal parity" {
    try built_architectures.skipUnless(.gliner);
    if (!@import("build_options").enable_metal) return error.SkipZigTest;
    const directory = @import("antfly_platform").env.getenv("ANTFLY_GLINER25_DECIDE_MODEL_DIR") orelse @import("antfly_platform").env.getenv("ANTFLY_GLINER_DECIDE_MODEL") orelse return error.SkipZigTest;
    try testDecideParity(directory, .metal, 5e-3);
}

// Span head + CountLSTM v1 parity on upstream's exact entity inputs, which
// isolates the head from the legacy entity pipeline's prompt construction.
test "gliner span v2 GLiNER2.5-Decide CountLSTM v1 entity head parity" {
    try built_architectures.skipUnless(.gliner);
    const directory = @import("antfly_platform").env.getenv("ANTFLY_GLINER25_DECIDE_MODEL_DIR") orelse @import("antfly_platform").env.getenv("ANTFLY_GLINER_DECIDE_MODEL") orelse return error.SkipZigTest;
    const a = std.testing.allocator;
    const factory = @import("../architectures/session_factory.zig");
    const gliner_head = @import("../architectures/gliner_head.zig");
    const session = try factory.createNativeSession(a, directory);
    defer session.close();
    const span_config = try factory.getGlinerSpanConfig(session);
    const config = switch (span_config) {
        .deberta => |value| value,
        else => return error.TestUnexpectedResult,
    };
    var managed = try compute_provider.acquire(session, a, null, null);
    defer managed.deinit();
    const cb = &managed.backend;
    // "My name is Clara and I live in Berkeley, California." with
    // ["person", "location"], from gliner2==2.0.0 SchemaTransformer.
    const ids = [_]i64{ 287, 128003, 6967, 287, 128005, 604, 128005, 1250, 1263, 1263, 128002, 312, 601, 269, 66753, 452, 263, 584, 685, 267, 507, 108030, 366, 28225, 323 };
    const words = [_]i64{ 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 2, 3, 4, 4, 5, 6, 7, 8, 9, 9, 10, 11, 12 };
    const num_words = 12;
    const max_width = 8;
    var spans: [num_words * max_width * 2]i64 = undefined;
    for (0..num_words) |w| for (0..max_width) |k| {
        const valid = w + k < num_words;
        spans[(w * max_width + k) * 2] = if (valid) @intCast(w) else 0;
        spans[(w * max_width + k) * 2 + 1] = if (valid) @intCast(w + k) else 0;
    };
    var mask: [ids.len]i64 = undefined;
    @memset(&mask, 1);
    const hidden = try deberta_arch.forwardCt(cb, a, config, &ids, &mask, 1, ids.len, true);
    defer cb.free(hidden);
    const head = try gliner_head.forwardCtWithLabelMarkers(cb, a, hidden, &ids, &words, &spans, 1, ids.len, config.hidden_size, .{
        .classification = config.classification_token_id,
        .entity = config.entity_token_id,
        .relation = config.relation_token_id,
        .count_layer = .count_lstm,
    });
    defer cb.free(head.logits);
    const logits = try cb.toFloat32(head.logits, a);
    defer a.free(logits);
    try std.testing.expectEqual(@as(usize, 2), head.num_labels);
    const Expect = struct { word: usize, label: usize, score: f32 };
    // Upstream width-1 span probabilities.
    const expected = [_]Expect{ .{ .word = 3, .label = 0, .score = 0.9999 }, .{ .word = 8, .label = 1, .score = 0.9812 }, .{ .word = 10, .label = 1, .score = 0.8735 }, .{ .word = 3, .label = 1, .score = 0 }, .{ .word = 8, .label = 0, .score = 0 } };
    for (expected) |e| {
        const logit = logits[(e.word * max_width) * 2 + e.label];
        const probability = 1.0 / (1.0 + @exp(-logit));
        std.debug.print("word {d} label {d}: zig {d:.4} upstream {d:.4}\n", .{ e.word, e.label, probability, e.score });
        try std.testing.expectApproxEqAbs(e.score, probability, 1e-3);
    }
}

test "gliner span v2 GLiNER2.5-Decide Q8_0 bundle native parity" {
    try built_architectures.skipUnless(.gliner);
    const directory = @import("antfly_platform").env.getenv("ANTFLY_GLINER25_DECIDE_Q8_BUNDLE_DIR") orelse return error.SkipZigTest;
    try testDecideParity(directory, .native, 5e-2);
}

test "gliner span v2 GLiNER2.5-Decide Q8_0 bundle Metal parity" {
    try built_architectures.skipUnless(.gliner);
    if (!@import("build_options").enable_metal) return error.SkipZigTest;
    const directory = @import("antfly_platform").env.getenv("ANTFLY_GLINER25_DECIDE_Q8_BUNDLE_DIR") orelse return error.SkipZigTest;
    // Q8_0 encoder weights: decisions must match exactly; probabilities and
    // logits carry quantization error.
    try testDecideParity(directory, .metal, 5e-2);
}

// Warm Metal latency breakdown: ANTFLY_GLINER25_DECIDE_BENCH=1 plus the model dir.
test "gliner span v2 GLiNER2.5-Decide Metal latency profile" {
    try built_architectures.skipUnless(.gliner);
    if (!@import("build_options").enable_metal) return error.SkipZigTest;
    const env = @import("antfly_platform").env;
    const directory = env.getenv("ANTFLY_GLINER25_DECIDE_MODEL_DIR") orelse return error.SkipZigTest;
    if (!env.getenvBool("ANTFLY_GLINER25_DECIDE_BENCH")) return error.SkipZigTest;
    const a = std.testing.allocator;
    const factory = @import("../architectures/session_factory.zig");
    const backend_name = env.getenv("ANTFLY_GLINER25_DECIDE_BENCH_BACKEND") orelse "metal";
    const metal = std.mem.eql(u8, backend_name, "metal");
    const session = if (metal) try factory.createMetalSession(a, directory) else try factory.createNativeSession(a, directory);
    defer session.close();
    const session_config = try factory.getGlinerSpanConfig(session);
    const config: EncoderConfig = switch (session_config) {
        .deberta => |value| .{ .deberta = value },
        .modern_bert => |value| .{ .modern_bert = value },
    };
    const tokenizer_path = try std.fs.path.join(a, &.{ directory, "tokenizer.json" });
    defer a.free(tokenizer_path);
    const tokenizer_bytes = try @import("../util/c_file.zig").readFile(a, tokenizer_path);
    defer a.free(tokenizer_bytes);
    const tokenizer = try @import("inference_hf_tokenizer").HfTokenizer.loadFromBytes(a, tokenizer_bytes);
    defer tokenizer.tokenizer().deinitTokenizer();
    const watchdog = if (metal) try @import("../hard_cancellation_watchdog.zig").HardCancellationWatchdog.create(a) else null;
    defer if (watchdog) |owner| owner.destroy();
    if (watchdog) |owner| try owner.start(std.testing.io);
    const control = Control{ .hard_cancellation = if (watchdog) |owner| owner.boundary() else null, .deadline_ns = nowNs() + 900 * std.time.ns_per_s };

    const raw =
        \\{"schema_version":2,"model":"decide","schema":{"classifications":[
        \\{"name":"intent","labels":["maintenance","room_change","checkout","billing","complaint","amenity_request"]},
        \\{"name":"priority","labels":["low","normal","high","urgent"]},
        \\{"name":"needs_human","labels":["yes","no"]},
        \\{"name":"topics","labels":["hvac","billing","housekeeping","noise","safety"],"multi_label":true,"threshold":0.4}]},
        \\"inputs":[{"content":"Guest in room 1408 says the AC has been out since yesterday and they want to move tonight or leave. They also asked for the incidentals hold to be released."}]}
    ;
    const tiny =
        \\{"schema_version":2,"model":"decide","schema":{"classifications":[{"name":"answer","labels":["yes","no"]}]},"inputs":[{"content":"ok thanks"}]}
    ;
    var request = try wire.parseJson(a, if (env.getenvBool("ANTFLY_GLINER25_DECIDE_BENCH_TINY")) tiny else raw, .{});
    defer request.deinit();
    const item = request.items[0];
    const counts = try a.alloc(usize, item.compiled.schema.classifications.len);
    defer a.free(counts);
    for (item.compiled.schema.classifications, counts) |classification, *count| count.* = classification.task.labels.len;

    const token_count = count: {
        var prepared = try processor.prepare(a, tokenizer.tokenizer(), &.{.{ .text = item.text, .schema = &item.compiled }}, (Options{}).processor);
        defer prepared.deinit();
        break :count prepared.samples[0].input_ids.len;
    };
    const iterations = env.getenvUsize("ANTFLY_GLINER25_DECIDE_BENCH_ITERS") orelse 20;
    for (0..2) |phase| {
        const profiled = phase == 0;
        var profile = Profile{};
        var prepare_ns: u64 = 0;
        var total_ns: u64 = 0;
        var min_ns: u64 = std.math.maxInt(u64);
        for (0..iterations + 2) |iteration| {
            const start = nowNs();
            var managed = try compute_provider.acquire(session, a, null, control);
            defer managed.deinit();
            // Measurement only: without execution control the encoder skips
            // its per-2-layer cancellation submit-and-wait.
            if (env.getenvBool("ANTFLY_GLINER25_DECIDE_BENCH_NO_CONTROL_SYNC")) managed.backend.execution_control = null;
            var prepared = try processor.prepare(a, tokenizer.tokenizer(), &.{.{ .text = item.text, .schema = &item.compiled }}, (Options{}).processor);
            defer prepared.deinit();
            const prepared_at = nowNs();
            var sample_profile = Profile{};
            const rows = try classificationLogitsProfiled(&managed.backend, a, config, prepared.samples[0], counts, if (profiled) &sample_profile else null);
            freeRows(a, rows);
            const elapsed = nowNs() - start;
            if (iteration < 2) continue; // warmup
            prepare_ns += prepared_at - start;
            total_ns += elapsed;
            min_ns = @min(min_ns, elapsed);
            profile.encoder_ns += sample_profile.encoder_ns;
            profile.head_ns += sample_profile.head_ns;
            profile.readback_ns += sample_profile.readback_ns;
            profile.encoder.add(sample_profile.encoder);
        }
        const n: f64 = @floatFromInt(iterations);
        const ms = struct {
            fn f(ns: u64, count: f64) f64 {
                return @as(f64, @floatFromInt(ns)) / count / 1e6;
            }
        }.f;
        std.debug.print("decide {s} {s} tokens={d}: mean {d:.2}ms min {d:.2}ms prepare {d:.2}ms encoder {d:.2}ms head {d:.2}ms readback {d:.2}ms\n", .{
            backend_name,                          if (profiled) "profiled" else "unsynced",
            token_count,                           ms(total_ns, n),
            @as(f64, @floatFromInt(min_ns)) / 1e6, ms(prepare_ns, n),
            ms(profile.encoder_ns, n),             ms(profile.head_ns, n),
            ms(profile.readback_ns, n),
        });
        if (profiled) {
            const e = profile.encoder;
            std.debug.print("  encoder host: embeddings {d:.2} relpos {d:.2} layers {d:.2} (qkv {d:.2} relqk {d:.2} attn {d:.2} attn_out {d:.2} ffn_in {d:.2} ffn_out {d:.2} ln {d:.2})\n", .{
                ms(e.embeddings_ns, n), ms(e.relative_position_ns, n), ms(e.layer_total_ns, n), ms(e.qkv_ns, n), ms(e.relative_qk_ns, n), ms(e.attention_ns, n), ms(e.attention_output_ns, n), ms(e.ffn_intermediate_ns, n), ms(e.ffn_output_ns, n), ms(e.layernorm_residual_ns, n),
            });
        }
    }
}

test "gliner span v2 GLiNER2.5-Decide splits an over-budget prompt across sequences" {
    try built_architectures.skipUnless(.gliner);
    const directory = @import("antfly_platform").env.getenv("ANTFLY_GLINER25_DECIDE_MODEL_DIR") orelse @import("antfly_platform").env.getenv("ANTFLY_GLINER_DECIDE_MODEL") orelse return error.SkipZigTest;
    const a = std.testing.allocator;
    const factory = @import("../architectures/session_factory.zig");
    const session = try factory.createNativeSession(a, directory);
    defer session.close();
    const session_config = try factory.getGlinerSpanConfig(session);
    const config: EncoderConfig = switch (session_config) {
        .deberta => |value| .{ .deberta = value },
        .modern_bert => |value| .{ .modern_bert = value },
    };
    const tokenizer_path = try std.fs.path.join(a, &.{ directory, "tokenizer.json" });
    defer a.free(tokenizer_path);
    const tokenizer_bytes = try @import("../util/c_file.zig").readFile(a, tokenizer_path);
    defer a.free(tokenizer_bytes);
    const tokenizer = try @import("inference_hf_tokenizer").HfTokenizer.loadFromBytes(a, tokenizer_bytes);
    defer tokenizer.tokenizer().deinitTokenizer();
    var managed = try compute_provider.acquire(session, a, null, null);
    defer managed.deinit();

    const raw =
        \\{"schema_version":2,"model":"decide","schema":{"classifications":[
        \\{"name":"intent","labels":["order_status","refund_request","cancel_subscription","update_payment","login_problem","shipping_delay","bug_report","speak_to_human","other"]},
        \\{"name":"priority","labels":["low","normal","high","urgent"]},
        \\{"name":"sentiment","labels":["positive","negative","mixed","neutral"]},
        \\{"name":"needs_human","labels":["yes","no"]},
        \\{"name":"channel","labels":["email","chat","phone","social_media"]},
        \\{"name":"product","labels":["streaming","music","bundle"],"label_definitions":{"streaming":{"description":"The video streaming subscription"},"music":{"description":"The music subscription"},"bundle":{"description":"The combined streaming and music bundle"}}},
        \\{"name":"topics","labels":["billing","outage","account","content","device","privacy"],"multi_label":true,"threshold":0.4},
        \\{"name":"churn_risk","labels":["low","medium","high"],"prompt":"How likely is this customer to cancel within a month?"}]},
        \\"inputs":[{"content":"Hello, I have been a customer for six years and I am writing because my subscription renewed on April 15 for 5,400 yen even though the service had been down for most of the previous week. I tried to log in several times from my television and my phone, and each time the app showed an error saying the account could not be verified. I contacted support by chat twice and was told that an engineer would look into it, but nobody ever followed up. On top of that I noticed a second charge on my card for a music add-on that I never ordered. I would like both charges refunded, and I want someone to explain why my account was locked in the first place. If this cannot be resolved this week I will cancel everything and move to a different provider, which I would honestly regret because the catalog has always been excellent. Please call me back rather than sending another automated email, because the last three emails I received did not address any of my questions and one of them even asked me to reset a password I had already reset. A week later nothing has changed. The television app still says my account cannot be verified, the second charge is still on my statement, and the chat agent I spoke to this morning told me that refunds for outages are only issued as account credit, which is not acceptable to me because I intend to leave if this continues. I have attached screenshots of both charges and of the error message, and I have already reset my password twice as instructed."}]}
    ;
    var request = try wire.parseJson(a, raw, .{});
    defer request.deinit();
    const item = &request.items[0];
    const processor_options = item.options.preprocessing((Options{}).processor);

    // The additive length model must agree with real tokenization for every
    // contiguous task range.
    var lengths = try PromptLengths.init(a, tokenizer.tokenizer(), item, processor_options);
    defer lengths.deinit(a);
    const task_count = item.compiled.schema.classifications.len;
    for (0..task_count) |start| for (start + 1..task_count + 1) |end| {
        const actual = try preparedLength(a, tokenizer.tokenizer(), item, item.text, .{ .start = start, .end = end }, processor_options);
        try std.testing.expectEqual(actual, try lengths.measure(start, end));
    };

    var whole = try itemClassificationLogits(&managed.backend, a, config, tokenizer.tokenizer(), item, .{ .max_prompt_tokens = 0 }, null);
    defer whole.deinit(a);
    const budget: usize = 400;
    var split = try itemClassificationLogits(&managed.backend, a, config, tokenizer.tokenizer(), item, .{ .max_prompt_tokens = budget }, null);
    defer split.deinit(a);
    std.debug.print("decide split: whole {d} tokens in {d} sequence, split {d} tokens in {d} sequences\n", .{ whole.prompt_tokens, whole.sequences, split.prompt_tokens, split.sequences });
    try std.testing.expect(whole.prompt_tokens > budget);
    try std.testing.expect(split.sequences > 1);
    try std.testing.expectEqual(whole.rows.len, split.rows.len);

    var disagreements: usize = 0;
    for (item.compiled.schema.classifications, whole.rows, split.rows) |classification, w, s| {
        try std.testing.expectEqual(w.len, s.len);
        for (s) |logit| try std.testing.expect(std.math.isFinite(logit));
        const best_w = std.mem.indexOfMax(f64, w);
        const best_s = std.mem.indexOfMax(f64, s);
        if (best_w != best_s) {
            disagreements += 1;
            std.debug.print("  task {s}: whole={s} split={s}\n", .{ classification.task.name, classification.task.labels[best_w], classification.task.labels[best_s] });
        }
    }
    std.debug.print("decide split: {d}/{d} top-label disagreements vs unsplit\n", .{ disagreements, whole.rows.len });
    try std.testing.expectEqual(@as(usize, 0), disagreements);
}

test "gliner span v2 GLiNER2.5-Decide execute serves the wire response and enforces limits" {
    try built_architectures.skipUnless(.gliner);
    const directory = @import("antfly_platform").env.getenv("ANTFLY_GLINER25_DECIDE_MODEL_DIR") orelse @import("antfly_platform").env.getenv("ANTFLY_GLINER_DECIDE_MODEL") orelse return error.SkipZigTest;
    const a = std.testing.allocator;
    const factory = @import("../architectures/session_factory.zig");
    const session = try factory.createNativeSession(a, directory);
    defer session.close();
    const session_config = try factory.getGlinerSpanConfig(session);
    const config: EncoderConfig = switch (session_config) {
        .deberta => |value| .{ .deberta = value },
        .modern_bert => |value| .{ .modern_bert = value },
    };
    const tokenizer_path = try std.fs.path.join(a, &.{ directory, "tokenizer.json" });
    defer a.free(tokenizer_path);
    const tokenizer_bytes = try @import("../util/c_file.zig").readFile(a, tokenizer_path);
    defer a.free(tokenizer_bytes);
    const tokenizer = try @import("inference_hf_tokenizer").HfTokenizer.loadFromBytes(a, tokenizer_bytes);
    defer tokenizer.tokenizer().deinitTokenizer();
    var managed = try compute_provider.acquire(session, a, null, null);
    defer managed.deinit();

    var request = try wire.parseJson(a,
        \\{"schema_version":2,"model":"decide","schema":{"classifications":[
        \\{"name":"intent","labels":["maintenance","room_change","checkout","billing","complaint","amenity_request"]},
        \\{"name":"topics","labels":["hvac","billing","housekeeping","noise","safety"],"multi_label":true,"threshold":0.4}]},
        \\"inputs":[{"content":"Guest in room 1408 says the AC has been out since yesterday and they want to move tonight or leave. They also asked for the incidentals hold to be released."}]}
    , .{});
    defer request.deinit();
    const response = try execute(&managed.backend, a, config, tokenizer.tokenizer(), &request, .{});
    defer a.free(response);
    var parsed = try std.json.parseFromSlice(std.json.Value, a, response, .{});
    defer parsed.deinit();
    const decisions = parsed.value.object.get("data").?.array.items[0].object.get("classifications").?.array.items;
    try std.testing.expectEqualStrings("intent", decisions[0].object.get("name").?.string);
    try std.testing.expectEqualStrings("room_change", decisions[0].object.get("label").?.string);
    try std.testing.expectEqualStrings("topics", decisions[1].object.get("name").?.string);
    try std.testing.expectEqualStrings("hvac", decisions[1].object.get("label").?.string);
    try std.testing.expect(parsed.value.object.get("usage").?.object.get("prompt_tokens").?.integer > 0);

    // One sequence over the 512-token ceiling cannot run and cannot be split.
    var long_text = std.ArrayListUnmanaged(u8).empty;
    defer long_text.deinit(a);
    try long_text.appendSlice(a, "{\"schema_version\":2,\"model\":\"decide\",\"schema\":{\"classifications\":[{\"name\":\"answer\",\"labels\":[\"yes\",\"no\"]}]},\"inputs\":[{\"content\":\"");
    for (0..700) |_| try long_text.appendSlice(a, "word ");
    try long_text.appendSlice(a, "\"}]}");
    var too_long = try wire.parseJson(a, long_text.items, .{});
    defer too_long.deinit();
    try expectExecuteError(error.BoundarySequenceLimitExceeded, execute(&managed.backend, a, config, tokenizer.tokenizer(), &too_long, .{}));

    // Splitting beyond the per-item sequence budget is rejected before
    // encoding. A budget equal to the longer single-task prompt forces two
    // sequences (both tasks together are longer still).
    var lengths = try PromptLengths.init(a, tokenizer.tokenizer(), &request.items[0], request.items[0].options.preprocessing((Options{}).processor));
    defer lengths.deinit(a);
    const budget = @max(try lengths.measure(0, 1), try lengths.measure(1, 2));
    try std.testing.expect(try lengths.measure(0, 2) > budget);
    var failure: wire.FailureContext = .{};
    try expectExecuteError(error.ExtractionSchemaLimitExceeded, execute(&managed.backend, a, config, tokenizer.tokenizer(), &request, .{ .max_prompt_tokens = budget, .max_sequences_per_item = 1, .failure = &failure }));
    try std.testing.expectEqualStrings("sequences_per_input", failure.limit.?.name);
    try std.testing.expectEqual(2, failure.limit.?.used);
    try std.testing.expectError(error.ExtractionRequestLimitExceeded, plan(a, tokenizer.tokenizer(), &request, .{ .max_request_tokens = 1, .failure = &failure }));
    try std.testing.expectEqualStrings("request_tokens", failure.limit.?.name);
}

fn expectExecuteError(expected: anyerror, result: anyerror![]u8) !void {
    if (result) |unexpected| {
        std.testing.allocator.free(unexpected);
        return error.TestUnexpectedResult;
    } else |err| try std.testing.expectEqual(expected, err);
}

test "decide typed envelope retains schema and text admission limits" {
    try built_architectures.skipUnless(.gliner);
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const request = try decide.parse(a,
        \\{"model":"m","state":"long text","questions":{"act":{"type":"noul","instructions":"Act?"}}}
    );
    const input = try decide.extractionValue(a, request, .span_marker);
    var parsed = try wire.parseValue(a, input.value, .{});
    defer parsed.deinit();
    try std.testing.expectEqualStrings(request.state, parsed.items[0].text);
    try std.testing.expectEqualStrings("false", parsed.items[0].compiled.schema.classifications[0].task.labels[0]);
    try std.testing.expectEqualStrings("true", parsed.items[0].compiled.schema.classifications[0].task.labels[1]);
    try std.testing.expectError(error.ExtractionTextLimitExceeded, wire.parseValue(a, input.value, .{ .limits = .{ .max_text_bytes_per_input = 1 } }));
    try std.testing.expectError(error.ExtractionSchemaLimitExceeded, wire.parseValue(a, input.value, .{ .limits = .{ .max_total_schema_bytes = 1 } }));
}

test "gliner span v2 GLiNER2.5-Decide CUDA classification oracle parity" {
    try built_architectures.skipUnless(.gliner);
    if (!@import("build_options").enable_cuda) return error.SkipZigTest;
    const directory = @import("antfly_platform").env.getenv("ANTFLY_GLINER_DECIDE_MODEL") orelse return error.SkipZigTest;
    try testDecideParity(directory, .cuda, 2e-3);
}

test "gliner span v2 GLiNER2.5-Decide Q8 CUDA classification oracle parity" {
    try built_architectures.skipUnless(.gliner);
    if (!@import("build_options").enable_cuda) return error.SkipZigTest;
    const directory = @import("antfly_platform").env.getenv("ANTFLY_GLINER_DECIDE_Q8_MODEL") orelse return error.SkipZigTest;
    try testDecideParity(directory, .cuda, 5e-2);
}

test "gliner specialty profiles restrict tasks and preserve overlap omission" {
    try built_architectures.skipUnless(.gliner);
    const a = std.testing.allocator;
    var pii = try wire.parseJson(a,
        \\{"schema_version":2,"model":"pii","schema":{"entities":["email","name"]},"inputs":[{"content":"a@example.com"}]}
    , .{});
    defer pii.deinit();
    try preflight(&pii, .{ .specialty_profile = .pii });
    try std.testing.expect(!pii.items[0].options.overlap_explicit);
    try std.testing.expectError(error.UnsupportedGlinerSpanV2Task, preflight(&pii, .{ .specialty_profile = .gliguard }));
    pii.items[0].options.long_document.mode = .window;
    try preflight(&pii, .{ .specialty_profile = .pii });
    var guard = try wire.parseJson(a,
        \\{"schema_version":2,"model":"guard","schema":{"classifications":[{"name":"safety","labels":["safe","unsafe"]}]},"inputs":[{"content":"hello"}],"options":{"overlap":"flat"}}
    , .{});
    defer guard.deinit();
    try std.testing.expect(guard.items[0].options.overlap_explicit);
    try preflight(&guard, .{ .specialty_profile = .gliguard });
    try std.testing.expectError(error.UnsupportedGlinerSpanV2Task, preflight(&guard, .{ .specialty_profile = .pii }));
}

const CountingTokenizer = struct {
    preparations: usize = 0,
    invalid_marker: bool = false,
    const names = [_][]const u8{ "[P]", "[C]", "[E]", "[R]", "[L]", "[SEP_STRUCT]", "[SEP_TEXT]", "[DESCRIPTION]", "[EXAMPLE]", "[OUTPUT]" };
    fn tokenizer(self: *@This()) Tokenizer {
        return .{ .ptr = self, .vtable = &.{
            .encode = encode,
            .encodeInto = encodeInto,
            .encodeForModel = undefined,
            .encodeGeneration = undefined,
            .decode = undefined,
            .specialTokens = specialTokens,
            .allSpecialTokenIds = specialIds,
            .vocabSize = vocabSize,
            .deinit = undefined,
        } };
    }
    fn encode(raw: *anyopaque, allocator: Allocator, text: []const u8) ![]i32 {
        const self: *@This() = @ptrCast(@alignCast(raw));
        if (std.mem.eql(u8, text, names[0])) self.preparations += 1;
        for (names, 0..) |name, i| if (std.mem.eql(u8, text, name)) {
            const ids = try allocator.alloc(i32, 1);
            ids[0] = if (self.invalid_marker) 1 else @intCast(300 + i);
            return ids;
        };
        const ids = try allocator.alloc(i32, text.len);
        for (text, ids) |byte, *id| id.* = @as(i32, byte) + 10;
        return ids;
    }
    fn encodeInto(raw: *anyopaque, allocator: Allocator, text: []const u8, out: *std.ArrayListUnmanaged(i32)) !void {
        const ids = try encode(raw, allocator, text);
        defer allocator.free(ids);
        try out.appendSlice(allocator, ids);
    }
    fn specialTokens(_: *anyopaque) @import("inference_tokenizer").SpecialTokens {
        return .{ .unk_id = 1 };
    }
    fn specialIds(_: *anyopaque, allocator: Allocator) ![]u32 {
        const ids = try allocator.alloc(u32, names.len);
        for (ids, 0..) |*id, i| id.* = @intCast(300 + i);
        return ids;
    }
    fn vocabSize(_: *anyopaque) usize {
        return 512;
    }
};

test "gliner span v2 diagnostics count split sequences and request tokens without model execution" {
    try built_architectures.skipUnless(.gliner);
    const a = std.testing.allocator;
    var tokenizer = CountingTokenizer{};
    var request = try wire.parseJson(a,
        \\{"schema_version":2,"model":"decide","schema":{"classifications":[{"name":"x","labels":["yes","no"]},{"name":"y","labels":["yes","no"]}]},"inputs":[{"content":"hello"}]}
    , .{});
    defer request.deinit();
    var lengths = try PromptLengths.init(a, tokenizer.tokenizer(), &request.items[0], (Options{}).processor);
    defer lengths.deinit(a);
    const budget = @max(try lengths.measure(0, 1), try lengths.measure(1, 2));
    var failure: wire.FailureContext = .{};
    try std.testing.expectError(error.ExtractionSchemaLimitExceeded, plan(a, tokenizer.tokenizer(), &request, .{ .max_prompt_tokens = budget, .max_sequences_per_item = 1, .failure = &failure }));
    try std.testing.expectEqualStrings("sequences_per_input", failure.limit.?.name);
    try std.testing.expectEqual(2, failure.limit.?.used);
    try std.testing.expectError(error.ExtractionRequestLimitExceeded, plan(a, tokenizer.tokenizer(), &request, .{ .max_request_tokens = 1, .failure = &failure }));
    try std.testing.expectEqualStrings("request_tokens", failure.limit.?.name);
}

test "gliner span v2 partial request diagnostics include prior inputs and flag unencoded suffixes" {
    try built_architectures.skipUnless(.gliner);
    const a = std.testing.allocator;
    var tokenizer = CountingTokenizer{};
    var request = try wire.parseJson(a,
        \\{"schema_version":2,"model":"decide","schema":{"classifications":[{"name":"x","labels":["yes","no"]}]},
        \\"inputs":[{"content":"a"},{"content":"a much longer input","options":{"long_document":{"mode":"window"}}},{"content":"remaining"}]}
    , .{});
    defer request.deinit();
    var full = try plan(a, tokenizer.tokenizer(), &request, .{});
    defer full.deinit(a);
    const first = full.items[0].prompt_tokens;
    const second = full.items[1].prompt_tokens;
    try std.testing.expect(second > first);
    var failure: wire.FailureContext = .{};
    for ([_]usize{ first, second }) |allowed| {
        try std.testing.expectError(error.ExtractionRequestLimitExceeded, plan(a, tokenizer.tokenizer(), &request, .{ .max_request_tokens = allowed, .failure = &failure }));
        try std.testing.expectEqual(1, failure.input_index.?);
        try std.testing.expectEqual(first + second, failure.limit.?.used);
        try std.testing.expect(failure.limit.?.lower_bound);
    }
}

test "gliner span v2 window admission rejects oversized examples once and recovers" {
    try built_architectures.skipUnless(.gliner);
    const a = std.testing.allocator;
    var json: std.ArrayList(u8) = .empty;
    defer json.deinit(a);
    try json.appendSlice(a,
        \\{"schema_version":2,"model":"decide","schema":{"classifications":[{"name":"kind","labels":["yes","no"],"examples":[
    );
    const examples_start = json.items.len;
    for (0..24) |n| {
        if (n != 0) try json.append(a, ',');
        try json.print(a, "{{\"input\":\"Quarterly vendor review number {d} was moved to Thursday.\",\"label\":\"yes\"}}", .{n});
    }
    const suffix =
        \\]}]},"inputs":[{"content":"The nightly build passed on all platforms."}],"options":{"long_document":{"mode":"window"}}}
    ;
    try json.appendSlice(a, suffix);
    var tokenizer = CountingTokenizer{};
    {
        var request = try wire.parseJson(a, json.items, .{});
        defer request.deinit();
        var failure: wire.FailureContext = .{};
        try std.testing.expectError(error.BoundarySequenceLimitExceeded, plan(a, tokenizer.tokenizer(), &request, .{ .failure = &failure }));
        try std.testing.expectEqual(@as(usize, 1), tokenizer.preparations);
        try std.testing.expectEqualStrings("tokenizing", failure.stage);
        try std.testing.expectEqualStrings("sequence_tokens", failure.limit.?.name);
        try std.testing.expect(failure.limit.?.used > failure.limit.?.allowed);
        try std.testing.expectEqual(413, wire.errorDetails(error.BoundarySequenceLimitExceeded).?.status);
    }
    json.shrinkRetainingCapacity(examples_start);
    try json.appendSlice(a, suffix);
    var request = try wire.parseJson(a, json.items, .{});
    defer request.deinit();
    var valid = try plan(a, tokenizer.tokenizer(), &request, .{});
    defer valid.deinit(a);
    const item = &request.items[0];
    // The first batch fits. The last word overflows even at minimum
    // stride, so each retry must release its completed batches exactly once.
    item.options.long_document.window_words = 5;
    item.options.long_document.overlap_words = 1;
    var text: [610]u8 = @splat('x');
    @memcpy(text[0..10], "a b c d e ");
    item.text = &text;
    try std.testing.expectError(error.BoundarySequenceLimitExceeded, prepareItem(a, tokenizer.tokenizer(), item, .{ .max_sequence_tokens = 512 }, .{}));
}

test "gliner span v2 window retries can advance one source word" {
    try built_architectures.skipUnless(.gliner);
    const a = std.testing.allocator;
    var request = try wire.parseJson(a,
        \\{"schema_version":2,"model":"decide","schema":{"classifications":[{"name":"kind","labels":["yes","no"]}]},"inputs":[{"content":"aaaaaaaa bbbbbbbb."}],"options":{"long_document":{"mode":"window"}}}
    , .{});
    defer request.deinit();
    const item = &request.items[0];
    for ([_]processor.WordSplitter{ .char, .whitespace }) |splitter| {
        item.text = "aaaaaaaa bbbbbbbb";
        item.options.word_splitter = splitter;
        item.options.long_document.window_words = if (splitter == .char) 2 else 3;
        item.options.long_document.overlap_words = 0;
        var tokenizer: CountingTokenizer = .{};
        const processor_options: processor.Options = .{ .word_splitter = splitter };
        var full = try prepareItem(a, tokenizer.tokenizer(), item, processor_options, .{});
        defer full.deinit(a);
        try std.testing.expectEqual(@as(usize, 1), full.batches.len);
        const sample = full.batches[0].samples[0];
        var bounded = processor_options;
        bounded.max_sequence_tokens = sample.words[sample.prefix_word_count].input_start;
        tokenizer.preparations = 0;
        try std.testing.expectError(error.BoundarySequenceLimitExceeded, prepareItem(a, tokenizer.tokenizer(), item, bounded, .{}));
        try std.testing.expectEqual(@as(usize, 1), tokenizer.preparations);

        bounded.max_sequence_tokens = sample.input_ids.len - 1;
        var split = try prepareItem(a, tokenizer.tokenizer(), item, bounded, .{});
        defer split.deinit(a);
        try std.testing.expectEqual(@as(usize, 2), split.batches.len);
        try std.testing.expectEqualStrings("aaaaaaaa", try split.document.?.windowText(0));
        try std.testing.expectEqualStrings("bbbbbbbb", try split.document.?.windowText(1));
    }
}

test "gliner span v2 disabled task splitting prepares only the composed prompt" {
    try built_architectures.skipUnless(.gliner);
    const a = std.testing.allocator;
    var request = try wire.parseJson(a,
        \\{"schema_version":2,"model":"guard","schema":{"classifications":[{"name":"one","labels":["yes","no"]},{"name":"two","labels":["yes","no"]},{"name":"three","labels":["yes","no"]},{"name":"four","labels":["yes","no"]},{"name":"five","labels":["yes","no"]},{"name":"six","labels":["yes","no"]}]},"inputs":[{"content":"hello world"}]}
    , .{});
    defer request.deinit();
    const item = &request.items[0];
    var tokenizer = CountingTokenizer{};
    var direct = try processor.prepare(a, tokenizer.tokenizer(), &.{.{ .text = item.text, .schema = &item.compiled }}, .{});
    defer direct.deinit();
    const expected = direct.samples[0];
    inline for (.{ Options{ .max_prompt_tokens = 0 }, Options{ .specialty_profile = .gliguard } }) |options| {
        tokenizer.preparations = 0;
        var prepared = try prepareItem(a, tokenizer.tokenizer(), item, .{}, options);
        defer prepared.deinit(a);
        try std.testing.expectEqual(@as(usize, 1), tokenizer.preparations);
        try std.testing.expectEqual(@as(usize, 1), prepared.ranges.len);
        try std.testing.expectEqual(TaskRange{ .start = 0, .end = 6 }, prepared.ranges[0]);
        try std.testing.expectEqualSlices(i64, expected.input_ids, prepared.batches[0].samples[0].input_ids);
        const actual = prepared.batches[0].samples[0];
        try std.testing.expectEqual(expected.classification_labels.len, actual.classification_labels.len);
        for (expected.classification_labels, actual.classification_labels) |want, got| {
            try std.testing.expectEqual(want.marker_index, got.marker_index);
            try std.testing.expectEqual(want.group_index, got.group_index);
            try std.testing.expectEqual(want.schema_index, got.schema_index);
            try std.testing.expectEqual(want.label_index, got.label_index);
            try std.testing.expectEqualStrings(want.name, got.name);
        }
        var limited: processor.Options = .{};
        limited.max_sequence_tokens = expected.input_ids.len - 1;
        try std.testing.expectError(error.BoundarySequenceLimitExceeded, prepareItem(a, tokenizer.tokenizer(), item, limited, options));
        tokenizer.invalid_marker = true;
        try std.testing.expectError(error.InvalidGlinerBoundaryTokenizer, prepareItem(a, tokenizer.tokenizer(), item, .{}, options));
        tokenizer.invalid_marker = false;
    }
    // Enabled splitting retains its measured-length path.
    tokenizer.preparations = 0;
    var measured = try prepareItem(a, tokenizer.tokenizer(), item, .{}, .{ .max_prompt_tokens = 512 });
    defer measured.deinit(a);
    try std.testing.expectEqual(@as(usize, 9), tokenizer.preparations);
    try std.testing.expectEqualSlices(i64, expected.input_ids, measured.batches[0].samples[0].input_ids);

    // Privacy windows use the exact prepared-token budget, including schema,
    // while preserving complete original-source coordinates.
    var pii = try wire.parseJson(a,
        \\{"schema_version":2,"model":"pii","schema":{"entities":["email","person"]},"inputs":[{"content":"placeholder"}],"options":{"long_document":{"mode":"window","window_words":128,"overlap_words":16,"max_windows":16}}}
    , .{});
    defer pii.deinit();
    // The default privacy producer requests windows even for short fields.
    // Such items must share physical encoder rows and keep their receipts.
    var short = try wire.parseJson(a,
        \\{"schema_version":2,"model":"pii","schema":{"entities":["email","person"]},"inputs":[{"content":"Éva: maria@example.dk"},{"content":"Contact John at john@example.dk"}],"options":{"long_document":{"mode":"window","window_words":384,"overlap_words":32,"max_windows":64}}}
    , .{});
    defer short.deinit();
    var short_plan = try plan(a, tokenizer.tokenizer(), &short, .{ .specialty_profile = .pii, .extraction_batch_items = 8 });
    defer short_plan.deinit(a);
    for (short_plan.items) |prepared| {
        try std.testing.expect(prepared.document != null);
        try std.testing.expectEqual(@as(usize, 1), prepared.batches.len);
    }
    try std.testing.expectEqual(@as(usize, 2), extractionBatchItems(&short, &short_plan, .{ .specialty_profile = .pii, .extraction_batch_items = 8 }));
    try std.testing.expectEqual(@as(usize, 2), physicalSpanBatchItems(&short, &short_plan, .{ .specialty_profile = .pii, .extraction_batch_items = 8 }));
    const long_text = try a.alloc(u8, 2000);
    defer a.free(long_text);
    for (0..400) |i| @memcpy(long_text[i * 5 ..][0..5], "word ");
    pii.items[0].text = long_text;
    var windowed = try plan(a, tokenizer.tokenizer(), &pii, .{ .specialty_profile = .pii, .max_sequences_per_item = 16, .extraction_batch_items = 8 });
    defer windowed.deinit(a);
    const windows = windowed.items[0].document.?;
    try std.testing.expect(windows.windows.len > 1);
    try std.testing.expectEqual(@as(usize, 0), windows.windows[0].bytes.start);
    try std.testing.expectEqual(long_text.len, windows.windows[windows.windows.len - 1].bytes.end);
    for (windowed.items[0].batches) |batch| try std.testing.expect(batch.samples[0].input_ids.len <= 512);
    try std.testing.expectEqual(@min(@as(usize, 8), windows.windows.len), physicalSpanBatchItems(&pii, &windowed, .{ .specialty_profile = .pii, .extraction_batch_items = 8 }));
    _ = try maxSpanExtractionGeometry(&pii, &windowed, .{});
}

test "gliner specialty scratch reserves prepared span geometry and every physical classification row" {
    try built_architectures.skipUnless(.gliner);
    const a = std.testing.allocator;
    var pii = try wire.parseJson(a,
        \\{"schema_version":2,"model":"pii","schema":{"entities":["name"]},"inputs":[{"content":"x"}]}
    , .{});
    defer pii.deinit();
    const config = EncoderConfig{ .deberta = .{ .hidden_size = 768, .intermediate_size = 3072, .num_attention_heads = 12 } };
    // Only slice cardinalities are inspected. Avoid model or token buffers in
    // this geometry test; fake prepared values are never executed or deinit'd.
    const words: [400]processor.Word = undefined;
    const ids: [512]i64 = undefined;
    const markers: [42]usize = undefined;
    var groups = [_]processor.Group{std.mem.zeroes(processor.Group)};
    groups[0].child_markers = markers[0..2];
    var samples = [_]processor.Sample{.{
        .original_text = pii.items[0].text,
        .schema_fingerprint = @splat(0),
        .input_ids = &ids,
        .words = words[0..8],
        .groups = &groups,
        .queries = &.{},
        .classification_labels = &.{},
        .enum_choices = &.{},
        .prefix_word_count = 0,
        .body_word_count = 8,
        .terminal_period_added = false,
        .is_joint_ie = false,
    }};
    var batches: [1]processor.PreparedBatch = undefined;
    batches[0].samples = &samples;
    var ranges = [_]TaskRange{.{ .start = 0, .end = 0 }};
    var items = [_]PreparedItem{.{ .ranges = &ranges, .batches = &batches, .prompt_tokens = 512 }};
    var request_plan = Plan{ .items = &items, .prompt_tokens = 512 };
    const small = try plannedDeviceScratchUpperBound(config, &pii, &request_plan, .{ .specialty_profile = .pii });
    samples[0].words = &words;
    samples[0].body_word_count = words.len;
    groups[0].child_markers = &markers;
    const large = try plannedDeviceScratchUpperBound(config, &pii, &request_plan, .{ .specialty_profile = .pii });
    const encoder = try deviceScratchUpperBound(config, 512);
    try std.testing.expect(large > small);
    try std.testing.expect(large >= encoder + words.len * 8 * 768 * @sizeOf(f32));
    var guard = try wire.parseJson(a,
        \\{"schema_version":2,"model":"guard","schema":{"classifications":[{"name":"safety","labels":["safe","unsafe"]}]},"inputs":[{"content":"one"},{"content":"two"}]}
    , .{});
    defer guard.deinit();
    var paired = [_]PreparedItem{ items[0], items[0] };
    request_plan.items = &paired;
    ranges[0].end = 1;
    const serial = try plannedDeviceScratchUpperBound(config, &guard, &request_plan, .{ .specialty_profile = .gliguard });
    const batched = try plannedDeviceScratchUpperBound(config, &guard, &request_plan, .{ .specialty_profile = .gliguard, .classification_batch_items = 8 });
    try std.testing.expectEqual(2 * serial - specialty_qualification.cuda_matmul_workspace_bytes, batched);
    const generic = try plannedDeviceScratchUpperBound(config, &guard, &request_plan, .{});
    try std.testing.expectEqual(generic + specialty_qualification.cuda_matmul_workspace_bytes, serial);
}

const built_architectures = @import("../architectures/built.zig");
