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

//! Admitted serial windows followed by document-global task decisions. Model
//! tensors die after each window; only bounded scalar evidence survives.
const compute_provider = @import("../backends/compute_provider.zig");
const std = @import("std");
const Allocator = std.mem.Allocator;
const wire = @import("extraction_v2.zig");
const model = @import("../models/gliner_boundary.zig");
const artifact = @import("../models/gliner_boundary_bundle.zig");
const processor = @import("../pipelines/gliner_boundary_processor.zig");
const pipeline = @import("../pipelines/gliner_boundary_pipeline.zig");
const document_mod = @import("../pipelines/gliner_boundary_long_document.zig");
const long_relations = @import("../pipelines/gliner_boundary_long_relations.zig");
const boundary = @import("../pipelines/gliner_boundary_decode.zig");
const engine = @import("../architectures/gliner/boundary_engine.zig");
const head = @import("../architectures/gliner/boundary_head.zig");
const device_request = @import("../architectures/gliner/boundary_request_device.zig");
const compute = @import("../ops/ops.zig");
const Tokenizer = @import("inference_tokenizer").Tokenizer;
const Control = @import("../execution_control.zig").InferenceExecutionControl;
const BoundedAllocator = @import("../runtime/bounded_allocator.zig").BoundedAllocator;
const observation = @import("extraction_observer.zig");
const qualification = @import("gliner_boundary_qualification.zig");

pub const Limits = struct {
    plan: document_mod.PlanOptions = .{},
    merge: document_mod.MergeOptions = .{},
    max_total_encoded_tokens: usize = 131072,
    max_prepared_bytes: usize = 32 * 1024 * 1024,
    /// Null derives a cumulative budget from one fully admitted encoder call
    /// across every layer. A measured short-context constant must not make a
    /// valid full-context window unusable. Explicit smaller budgets are honored.
    max_total_attention_work: ?u64 = null,
    max_retained_evidence_bytes: usize = 128 * 1024 * 1024,
    max_request_windows: usize = 256,
    /// A document's windows are executed in groups of up to this many per
    /// forward pass (the encoder/head/scorer APIs already accept a
    /// multi-sample PreparedBatch; see request_device.zig's
    /// runWindowsWithOutputAllocator and pipeline.zig's runScoredWindows),
    /// instead of one window per call. Bounded and independent of document
    /// length by construction: peak per-call device/host memory scales with
    /// this constant group size, never with the document's total window
    /// count. 1 reproduces the original strictly-serial behavior. Only
    /// JointIE windows remain serial. Classification windows are grouped on
    /// CUDA; other backends preserve their qualified classification shapes.
    window_batch_size: usize = 4,

    pub fn attentionWorkLimit(self: Limits, config: *const model.Config, encoder_limits: engine.Limits) !u64 {
        if (self.max_total_attention_work) |limit| return limit;
        return std.math.mul(u64, encoder_limits.max_attention_work_items, config.encoder.num_hidden_layers) catch error.LongDocumentWorkLimitExceeded;
    }
};
pub const Options = struct {
    compiled_session: ?@import("../backends/session.zig").Session = null,
    plan_cache: ?*@import("../plan/root.zig").Cache = null,
    preparations: ?*PreparationStore = null,
    identity: artifact.Identity,
    processor: processor.Options = .{},
    engine: engine.Options = .{},
    device: device_request.Limits = .{},
    metal_execution_policy: device_request.ExecutionPolicy = .reference_v1,
    profile_encoder_device_limit: ?usize = null,
    pipeline: pipeline.Options = .{},
    limits: Limits = .{},
    control: ?Control = null,
    observer: ?observation.Observer = null,
};
pub const Result = struct {
    arena: std.heap.ArenaAllocator,
    sample: pipeline.Sample,
    prompt_tokens: usize,
    encoded_tokens: usize,
    attention_work_items: u64,
    window_count: usize,
    descriptor: document_mod.Descriptor,
    inference_fingerprint: [32]u8,
    peak_evidence_bytes: usize,
    pub fn deinit(self: *Result) void {
        self.arena.deinit();
        self.* = undefined;
    }
};

fn check(options: Options) !void {
    if (options.control) |control| try control.check();
}

const EvidenceAllocationFailure = ?BoundedAllocator.AllocationFailure;
fn observeEvidenceAllocation(raw: ?*anyopaque, failure: BoundedAllocator.AllocationFailure) void {
    const terminal: *EvidenceAllocationFailure = @ptrCast(@alignCast(raw.?));
    terminal.* = failure;
}
fn evidenceAllocationError(terminal: EvidenceAllocationFailure, err: anyerror) anyerror {
    // A speculative resize/remap miss may recover. Only the terminal alloc
    // determines whether the configured ceiling or the backing owner failed.
    if (err != error.OutOfMemory) return err;
    const failure = terminal orelse return err;
    return if (failure.kind == .declared_limit) error.MemoryBudgetExceeded else err;
}

/// Hash semantic knobs explicitly: allocator addresses and cancellation
/// callbacks are not inference identity. Resource ceilings are included when
/// they affect retained candidates or search. Schema identity lives in Plan.
fn hashOptions(hash: *std.crypto.hash.sha2.Sha256, value: anytype) void {
    const T = @TypeOf(value);
    switch (@typeInfo(T)) {
        .@"struct" => |info| inline for (info.field_names) |reflected_name| {
            // These carry ownership/cancellation/validator execution, not
            // semantics. Compiled validator expressions live in schema IDs.
            if (comptime !std.mem.eql(u8, reflected_name, "overflow_tokens") and !std.mem.eql(u8, reflected_name, "control") and !std.mem.eql(u8, reflected_name, "check_context") and !std.mem.eql(u8, reflected_name, "check_fn") and
                !std.mem.eql(u8, reflected_name, "regex_context") and !std.mem.eql(u8, reflected_name, "validate_value_fn") and !std.mem.eql(u8, reflected_name, "scope") and !std.mem.eql(u8, reflected_name, "independent_rows"))
            {
                hash.update(reflected_name);
                hash.update("\x00");
                hashOptions(hash, @field(value, reflected_name));
            }
        },
        .array => |info| {
            if (info.child != u8) @compileError("Add explicit array hashing for " ++ @typeName(T));
            hash.update(&value);
        },
        .optional => {
            hash.update(if (value == null) "0" else "1");
            if (value) |present| hashOptions(hash, present);
        },
        .@"enum" => {
            hash.update(@tagName(value));
            hash.update("\x00");
        },
        .bool => hash.update(if (value) "1" else "0"),
        .int => {
            var bytes: [8]u8 = undefined;
            std.mem.writeInt(u64, &bytes, @intCast(value), .little);
            hash.update(&bytes);
        },
        .float => |info| {
            const Bits = @Int(.unsigned, info.bits);
            var bytes: [info.bits / 8]u8 = undefined;
            std.mem.writeInt(Bits, &bytes, @bitCast(value), .little);
            hash.update(&bytes);
        },
        else => @compileError("Add an explicit semantic profile encoding for " ++ @typeName(T)),
    }
}

fn profile(a: Allocator, config: *const model.Config, item: *const wire.Item, options: Options, backend: []const u8) ![32]u8 {
    if (config.backbone != options.identity.backbone) return error.GlinerBoundaryArtifactMismatch;
    const bytes = try std.json.Stringify.valueAlloc(a, .{
        .version = document_mod.semantics_version,
        .request = item.options,
        .head = config.head,
        .word_splitter = options.processor.word_splitter,
        .head_limits = options.pipeline.head_limits,
        .task_math_limits = options.pipeline.task_limits.math,
        .max_output_values = options.pipeline.max_output_values,
        .classification = .{
            .algorithm = options.pipeline.classification_solver.algorithm,
            .beam_width = options.pipeline.classification_solver.beam_width,
            .exact_nodes = options.pipeline.classification_solver.exact_node_budget,
            .beam_nodes = options.pipeline.classification_solver.beam_node_budget,
            .max_local_assignments = options.pipeline.classification_solver.max_local_assignments,
        },
        .joint = .{
            .profile = options.pipeline.joint_solver.profile,
            .algorithm = options.pipeline.joint_solver.algorithm,
            .beam_width = options.pipeline.joint_solver.beam_width,
            .max_nodes = options.pipeline.joint_solver.max_nodes,
            .max_edges = options.pipeline.joint_solver.max_edges,
            .max_graph_edges = options.pipeline.joint_solver.max_graph_edges,
        },
    }, .{});
    defer a.free(bytes);
    var hash = std.crypto.hash.sha2.Sha256.init(.{});
    hash.update("antfly-gliner-boundary-window-inference/v1\x00");
    hash.update(&options.identity.fingerprint());
    if (options.compiled_session) |session| {
        if (comptime !@import("build_options").enable_pjrt) return error.PjrtNotEnabled;
        if (session.backend() != .pjrt) return error.UnsupportedGlinerBoundaryBackend;
        const factory = @import("../architectures/session_factory.zig");
        const live = try factory.getGlinerBoundaryIdentity(session);
        if (!std.mem.eql(u8, &options.identity.fingerprint(), &live.fingerprint())) return error.GlinerBoundaryArtifactMismatch;
        const client: *@import("pjrt").pjrt.Client = @ptrCast(@alignCast(factory.getPjrtClientPtr(session) orelse return error.MissingPjrtClient));
        const precision = factory.getPjrtPrecision(session) orelse return error.UnsupportedGlinerBoundaryBackend;
        hash.update("pjrt\x00");
        hash.update(try client.platformName());
        hash.update("\x00");
        hash.update(@tagName(precision));
    } else hash.update(backend);
    hash.update("\x00");
    hashOptions(&hash, options.pipeline);
    hash.update("global-joint/native-window-resources-v1\x00");
    hashOptions(&hash, document_mod.globalJointOptions(options.pipeline.joint_solver));
    hashOptions(&hash, options.processor);
    hashOptions(&hash, options.engine);
    var profile_device = options.device;
    if (options.profile_encoder_device_limit) |declared| {
        if (declared < profile_device.max_encoder_device_bytes or
            declared > profile_device.max_combined_device_bytes or
            profile_device.head.max_device_bytes > profile_device.max_combined_device_bytes - declared)
            return error.ResourceLimitExceeded;
        profile_device.max_encoder_device_bytes = declared;
    }
    hashOptions(&hash, profile_device);
    hash.update(bytes);
    return hash.finalResult();
}

const Window = struct {
    /// Non-null only when this window ran its own single-sample forward pass
    /// (the unbatched/JointIE path, where document_mod's global JointIE
    /// solve still needs the raw retained candidate graph via
    /// `result.joint_candidates[0]`). A batched window's shared
    /// WindowResult -- one per executed group, covering several windows --
    /// is owned separately by executeChecked's `batch_results` list, so
    /// `relations` below (a plain borrowed view, valid for either path) is
    /// how mergeAll reads ordinary relations without needing `.result`.
    result: ?pipeline.WindowResult,
    relations: []const pipeline.Relation,
    logits: []const []const f64,
    mentions: []const document_mod.MentionCandidate,
    mention_values: []const pipeline.Value,
    records: []const document_mod.RecordCandidate,
};

/// `result`/`prepared` may cover several windows at once (a batched group);
/// `index` selects this window's entry within them. `owns_result` controls
/// whether this Window becomes responsible for `result`'s lifetime (the
/// unbatched path, one Window per WindowResult) or not (the batched path,
/// where the caller retains one shared WindowResult per group instead).
fn classificationRow(logits: []const f32, batch: usize, width: usize, index: usize) ![]const f32 {
    const size = std.math.mul(usize, batch, width) catch return error.InvalidBoundaryScorerOutput;
    if (index >= batch or width == 0 or logits.len != size) return error.InvalidBoundaryScorerOutput;
    return logits[index * width ..][0..width];
}

test "boundary window classification selects the correct padded batch row" {
    try built_architectures.skipUnless(.gliner);
    const logits = [_]f32{ 9, -2, 0, -3, 8, 0 };
    try std.testing.expectEqualSlices(f32, &.{ -3, 8, 0 }, try classificationRow(&logits, 2, 3, 1));
    try std.testing.expectError(error.InvalidBoundaryScorerOutput, classificationRow(&logits, 2, 2, 1));
    try std.testing.expectError(error.InvalidBoundaryScorerOutput, classificationRow(&logits, 2, 3, 2));
}

fn collectWindow(a: Allocator, result: pipeline.WindowResult, index: usize, prepared: *const processor.PreparedBatch, item: *const wire.Item, owns_result: bool) !Window {
    if (index >= result.outputs.samples.len or index >= result.joint_candidates.len or index >= prepared.samples.len) return error.InvalidExtractionOutput;
    const sample = result.outputs.samples[index];
    const classes = item.compiled.schema.classifications;
    const rows = try a.alloc([]const f64, classes.len);
    for (classes, rows, 0..) |classification, *row, task_index| {
        const values = try a.alloc(f64, classification.task.labels.len);
        @memset(values, std.math.nan(f64));
        const scores = result.classification_scores orelse return error.InvalidBoundaryScorerOutput;
        const batch_logits = try classificationRow(scores.logits, prepared.samples.len, prepared.classification_width, index);
        for (prepared.samples[index].classification_labels, 0..) |label, li| {
            if (label.schema_index != task_index) continue;
            if (label.label_index >= values.len or li >= batch_logits.len or !std.math.isNan(values[label.label_index])) return error.InvalidBoundaryPipelineRouting;
            values[label.label_index] = batch_logits[li];
        }
        for (values) |value| if (!std.math.isFinite(value)) return error.InvalidBoundaryPipelineRouting;
        row.* = values;
    }
    var mentions = std.ArrayListUnmanaged(document_mod.MentionCandidate).empty;
    var values = std.ArrayListUnmanaged(pipeline.Value).empty;
    if (item.compiled.schema.joint_ie == null) {
        if (sample.entities.len != item.compiled.schema.entities.len) return error.InvalidExtractionOutput;
        for (sample.entities, item.compiled.schema.entities, 0..) |group, spec, entity_type| {
            if (!std.mem.eql(u8, group.name, spec.name)) return error.InvalidBoundaryPipelineRouting;
            for (group.values) |value| {
                try mentions.append(a, .{ .entity_type = entity_type, .source = value.source orelse return error.InvalidLongDocumentMention, .probability = value.confidence });
                try values.append(a, value);
            }
        }
    }
    var records = std.ArrayListUnmanaged(document_mod.RecordCandidate).empty;
    for (sample.structures) |group| {
        var structure_index: ?usize = null;
        for (item.compiled.schema.structures, 0..) |spec, index2| if (std.mem.eql(u8, spec.name, group.name)) {
            if (structure_index != null) return error.InvalidBoundaryPipelineRouting;
            structure_index = index2;
        };
        for (group.instances, 0..) |record, record_index| try records.append(a, .{ .structure_index = structure_index orelse return error.InvalidBoundaryPipelineRouting, .record_index = record_index, .record = record });
    }
    return .{ .result = if (owns_result) result else null, .relations = sample.relations, .logits = rows, .mentions = try mentions.toOwnedSlice(a), .mention_values = try values.toOwnedSlice(a), .records = try records.toOwnedSlice(a) };
}

const Copier = struct {
    a: Allocator,
    document: document_mod.Plan,
    options: pipeline.Options,
    values: usize = 0,
    bytes: usize = 0,
    fn text(self: *Copier, value: []const u8) ![]const u8 {
        if (value.len > self.options.max_output_string_bytes -| self.bytes) return error.ExtractionOutputLimitExceeded;
        self.bytes += value.len;
        return self.a.dupe(u8, value);
    }
    fn charge(self: *Copier) !void {
        if (self.values >= self.options.max_output_values) return error.ExtractionOutputLimitExceeded;
        self.values += 1;
        if (self.options.control) |control| try control.check();
    }
    fn labels(self: *Copier, input: []const pipeline.Label) ![]const pipeline.Label {
        const out = try self.a.alloc(pipeline.Label, input.len);
        for (input, out) |label, *value| {
            try self.charge();
            value.* = .{ .label = try self.text(label.label), .confidence = label.confidence };
        }
        return out;
    }
    fn copyValue(self: *Copier, input: pipeline.Value, window: ?usize) !pipeline.Value {
        try self.charge();
        var out = input;
        out.text = try self.text(input.text);
        out.token_span = null;
        if (window) |index| if (input.source) |source| {
            out.source = try self.document.rebaseSource(index, source, self.options.offset_unit);
        };
        const attributes = try self.a.alloc(pipeline.Attribute, input.attributes.len);
        for (input.attributes, attributes) |attr, *copied| copied.* = .{ .name = try self.text(attr.name), .multi_label = attr.multi_label, .labels = try self.labels(attr.labels) };
        out.attributes = attributes;
        return out;
    }
    fn copyRecord(self: *Copier, original: pipeline.Record, window: ?usize) !pipeline.Record {
        const fields = try self.a.alloc(pipeline.Field, original.fields.len);
        for (original.fields, fields) |field, *out| {
            const values = try self.a.alloc(pipeline.Value, field.values.len);
            for (field.values, values) |value, *copied| copied.* = try self.copyValue(value, window);
            out.* = .{ .name = try self.text(field.name), .dtype = field.dtype, .values = values };
        }
        const anchor = if (original.anchor) |source| if (window) |index| try self.document.rebaseSource(index, source, self.options.offset_unit) else source else null;
        // Occurrence metadata belongs to pre-merge evidence only.
        return .{ .confidence = original.confidence, .anchor = anchor, .fields = fields };
    }
};

fn findRecord(window: Window, structure: usize, record: usize) !pipeline.Record {
    for (window.records) |candidate| if (candidate.structure_index == structure and candidate.record_index == record) return candidate.record;
    return error.InvalidBoundaryPipelineRouting;
}

fn mergeAll(allocator: Allocator, result_allocator: Allocator, document: document_mod.Plan, windows: []const Window, item: *const wire.Item, config: *const model.Config, options: Options) !pipeline.Sample {
    var scratch = std.heap.ArenaAllocator.init(allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    var copier = Copier{ .a = result_allocator, .document = document, .options = options.pipeline };
    var merge_options = options.limits.merge;
    merge_options.control = options.control;
    var output = pipeline.Sample{};
    if (item.compiled.schema.joint_ie) |joint_schema| {
        const inputs = try a.alloc(document_mod.WindowJointCandidates, windows.len);
        for (windows, inputs, 0..) |window, *input, index| {
            // JointIE never takes the batched path (see the batchable check
            // in executeChecked), so every JointIE window still owns its own
            // single-sample WindowResult here.
            const owned = window.result orelse return error.InvalidBoundaryPipelineRouting;
            const candidates = owned.joint_candidates[0] orelse return error.InvalidBoundaryPipelineRouting;
            input.* = .{ .identity = try document.identity(index), .nodes = candidates.nodes, .edges = candidates.edges };
        }
        var global = try document_mod.solveJoint(allocator, document, &item.compiled, inputs, .{ .merge = merge_options, .solver = options.pipeline.joint_solver, .best_effort = options.pipeline.best_effort });
        defer global.deinit();
        const nodes = global.result.nodes;
        const values = try a.alloc(pipeline.Value, nodes.len);
        for (nodes, values) |node, *value| {
            // mergeJointCandidates uses global UTF-8 coordinates.
            const source = boundary.Offsets{ .start = node.start, .end = node.end };
            const converted = try document.offsets.convert(source, options.pipeline.offset_unit);
            value.* = .{ .text = document.text[source.start..source.end], .confidence = @floatCast(node.probability), .source = .{ .start = converted.start, .end = converted.end, .unit = options.pipeline.offset_unit, .byte_start = source.start, .byte_end = source.end }, .token_span = null };
        }
        const groups = try result_allocator.alloc(pipeline.EntityGroup, joint_schema.entities.len);
        for (joint_schema.entities, groups, 0..) |spec, *group, kind| {
            var selected = std.ArrayListUnmanaged(pipeline.Value).empty;
            for (nodes, values) |node, value| if (node.entity_type == kind) try selected.append(result_allocator, try copier.copyValue(value, null));
            const SourceOrder = struct {
                fn less(_: void, left: pipeline.Value, right: pipeline.Value) bool {
                    return if (left.source.?.byte_start != right.source.?.byte_start) left.source.?.byte_start < right.source.?.byte_start else left.source.?.byte_end < right.source.?.byte_end;
                }
            };
            std.mem.sort(pipeline.Value, selected.items, {}, SourceOrder.less);
            group.* = .{ .name = try copier.text(spec.name), .dtype = .list, .values = try selected.toOwnedSlice(result_allocator) };
        }
        output.entities = groups;
        const edges = try result_allocator.alloc(pipeline.Relation, global.result.edges.len);
        for (global.result.edges, edges) |edge, *out| out.* = .{ .name = try copier.text(joint_schema.relations[edge.relation_type].name), .head = try copier.copyValue(values[edge.head], null), .tail = try copier.copyValue(values[edge.tail], null), .confidence = @floatCast(edge.probability), .derived = edge.derived, .head_entity_type = nodes[edge.head].entity_type, .tail_entity_type = nodes[edge.tail].entity_type };
        output.relations = edges;
        output.joint_solver = .{ .status = if (global.result.status == .optimal and !global.result.exhausted) .optimal else .feasible, .visited_nodes = global.result.visited_nodes, .utility = global.result.utility, .exhausted = global.result.exhausted };
        return output;
    }
    const mention_windows = try a.alloc(document_mod.WindowMentions, windows.len);
    const class_windows = try a.alloc(document_mod.WindowLogits, windows.len);
    const relation_windows = try a.alloc(long_relations.Window, windows.len);
    const record_windows = try a.alloc(document_mod.WindowRecords, windows.len);
    for (windows, 0..) |window, index| {
        const identity = try document.identity(index);
        mention_windows[index] = .{ .identity = identity, .pre_overlap_candidates = window.mentions };
        class_windows[index] = .{ .identity = identity, .logits = window.logits };
        relation_windows[index] = .{ .identity = identity, .relations = window.relations };
        record_windows[index] = .{ .identity = identity, .records = window.records };
    }
    var mentions = try document_mod.mergeMentions(allocator, document, &item.compiled, mention_windows, options.pipeline.overlap, options.pipeline.offset_unit, merge_options);
    defer mentions.deinit();
    const groups = try result_allocator.alloc(pipeline.EntityGroup, item.compiled.schema.entities.len);
    for (item.compiled.schema.entities, groups, 0..) |spec, *group, kind| {
        var selected = std.ArrayListUnmanaged(pipeline.Value).empty;
        var best: ?document_mod.SelectedMention = null;
        for (mentions.selected) |mention| if (mention.entity_type == kind) {
            if (spec.dtype == .str) {
                if (best == null or mention.probability > best.?.probability) best = mention;
                continue;
            }
            const original = windows[mention.origin.window_index].mention_values[mention.origin.candidate_index];
            try selected.append(result_allocator, try copier.copyValue(original, mention.origin.window_index));
        };
        if (best) |mention| {
            const original = windows[mention.origin.window_index].mention_values[mention.origin.candidate_index];
            try selected.append(result_allocator, try copier.copyValue(original, mention.origin.window_index));
        }
        const Order = struct {
            fn less(_: void, left: pipeline.Value, right: pipeline.Value) bool {
                if (left.confidence != right.confidence) return left.confidence > right.confidence;
                if (left.source.?.byte_start != right.source.?.byte_start) return left.source.?.byte_start < right.source.?.byte_start;
                return left.source.?.byte_end < right.source.?.byte_end;
            }
        };
        std.mem.sort(pipeline.Value, selected.items, {}, Order.less);
        group.* = .{ .name = try copier.text(spec.name), .dtype = spec.dtype, .values = try selected.toOwnedSlice(result_allocator) };
    }
    output.entities = groups;
    if (item.compiled.schema.classifications.len > 0) {
        var raw = try document_mod.aggregateClassificationLogits(allocator, document, &item.compiled, class_windows, merge_options);
        defer raw.deinit();
        var classes = try pipeline.presentClassifications(allocator, &item.compiled, raw.logits, config.head.classification_temperature, options.pipeline);
        defer classes.deinit();
        const presented = try result_allocator.alloc(pipeline.Classification, classes.classifications.len);
        for (classes.classifications, presented) |classification, *out| out.* = .{ .name = try copier.text(classification.name), .multi_label = classification.multi_label, .labels = try copier.labels(classification.labels) };
        output.classifications = presented;
        output.classification_solver = classes.diagnostics;
    }
    if (item.compiled.schema.relations.len > 0) {
        var relation_merge_options = merge_options;
        relation_merge_options.max_work = @min(relation_merge_options.max_work, options.pipeline.relation_dedup_limits.max_comparisons);
        relation_merge_options.max_text_bytes = @min(relation_merge_options.max_text_bytes, options.pipeline.relation_dedup_limits.max_text_bytes);
        var relations = try long_relations.merge(allocator, document, &item.compiled, relation_windows, .{ .merge = relation_merge_options, .output_unit = options.pipeline.offset_unit, .max_edges_per_type = options.pipeline.relation_dedup_limits.max_edges });
        defer relations.deinit();
        const edges = try result_allocator.alloc(pipeline.Relation, relations.relations.len);
        for (relations.relations, edges) |edge, *out| {
            out.* = edge;
            out.name = try copier.text(edge.name);
            out.head = try copier.copyValue(edge.head, null);
            out.tail = try copier.copyValue(edge.tail, null);
        }
        output.relations = edges;
    }
    if (item.compiled.schema.structures.len > 0) {
        var legacy = try document_mod.mergeLegacyStructures(allocator, document, &item.compiled, record_windows, merge_options, options.pipeline);
        defer legacy.deinit();
        var records = try document_mod.mergeRecords(allocator, document, &item.compiled, record_windows, .{
            .merge = merge_options,
            .solver = .{
                .algorithm = switch (options.pipeline.classification_solver.algorithm) {
                    .auto => .auto,
                    .exact => .exact,
                    .beam => .beam,
                },
                .beam_width = options.pipeline.classification_solver.beam_width,
                .exact_node_budget = options.pipeline.classification_solver.exact_node_budget,
                .beam_node_budget = options.pipeline.classification_solver.beam_node_budget,
                .max_candidates = @min(4096, merge_options.max_input_candidates),
                .max_work = merge_options.max_work,
                .control = options.control,
            },
            .best_effort = options.pipeline.best_effort,
            .output_unit = options.pipeline.offset_unit,
            .regex_context = options.pipeline.regex_context,
            .validate_value_fn = options.pipeline.validate_value_fn,
        });
        defer records.deinit();
        var structures = std.ArrayListUnmanaged(pipeline.Structure).empty;
        var has_explicit = false;
        for (item.compiled.schema.structures, 0..) |spec, kind| {
            var selected = std.ArrayListUnmanaged(pipeline.Record).empty;
            if (spec.mode == null) {
                for (legacy.structures) |group| if (std.mem.eql(u8, group.name, spec.name)) {
                    for (group.instances) |record| try selected.append(result_allocator, try copier.copyRecord(record, null));
                };
                if (selected.items.len > 0) try structures.append(result_allocator, .{ .name = try copier.text(spec.name), .instances = try selected.toOwnedSlice(result_allocator) });
                continue;
            }
            has_explicit = true;
            for (records.selected) |record| if (record.structure_index == kind) {
                const original = try findRecord(windows[record.origin.window_index], kind, record.origin.record_index);
                try selected.append(result_allocator, try copier.copyRecord(original, record.origin.window_index));
            };
            if (selected.items.len > 0) try structures.append(result_allocator, .{ .name = try copier.text(spec.name), .instances = try selected.toOwnedSlice(result_allocator) });
        }
        output.structures = try structures.toOwnedSlice(result_allocator);
        output.record_solver = if (has_explicit) records.diagnostics else null;
    }
    return output;
}

pub fn executeNative(cb: *const compute.ComputeBackend, allocator: Allocator, config: *const model.Config, tokenizer: Tokenizer, item: *const wire.Item, supplied: Options) !Result {
    if (cb.kind() != .native) return error.UnsupportedGlinerBoundaryBackend;
    return execute(cb, allocator, config, tokenizer, item, supplied);
}

pub fn executeBrowser(cb: *const compute.ComputeBackend, allocator: Allocator, config: *const model.Config, tokenizer: Tokenizer, item: *const wire.Item, supplied: Options) !Result {
    if (cb.kind() != .wasm) return error.UnsupportedGlinerBoundaryBackend;
    return execute(cb, allocator, config, tokenizer, item, supplied);
}

pub fn executeDevice(cb: *const compute.ComputeBackend, allocator: Allocator, config: *const model.Config, tokenizer: Tokenizer, item: *const wire.Item, supplied: Options) !Result {
    if ((cb.kind() != .metal and cb.kind() != .cuda)) return error.UnsupportedGlinerBoundaryBackend;
    if (cb.decoderRuntimeHasActiveFrame()) return error.GlinerBoundaryExternalFrame;
    return execute(cb, allocator, config, tokenizer, item, supplied);
}

pub const GeometryUsage = struct { prompt_tokens: usize, encoded_tokens: usize, attention_work_items: u64, window_count: usize };
const PhysicalGroup = struct { start: usize, count: usize };
const PreparedCache = struct {
    backing: Allocator,
    budget: BoundedAllocator,
    terminal: EvidenceAllocationFailure = null,
    batches: []processor.PreparedBatch = &.{},
    initialized: usize = 0,
    groups: []PhysicalGroup = &.{},
    group_count: usize = 0,

    fn create(backing: Allocator, count: usize, limit: usize) !*PreparedCache {
        if (limit == 0 or limit > 128 * 1024 * 1024) return error.InvalidLongDocumentLimits;
        const self = try backing.create(PreparedCache);
        self.* = .{ .backing = backing, .budget = .{ .backing = backing, .limit = limit } };
        self.budget.failure_context = &self.terminal;
        self.budget.allocation_failed = observeEvidenceAllocation;
        errdefer self.deinit();
        self.batches = self.budget.allocator().alloc(processor.PreparedBatch, count) catch |err| return evidenceAllocationError(self.terminal, err);
        self.groups = self.budget.allocator().alloc(PhysicalGroup, count) catch |err| return evidenceAllocationError(self.terminal, err);
        return self;
    }
    fn deinit(self: *PreparedCache) void {
        for (self.batches[0..self.initialized]) |*batch| batch.deinit();
        self.budget.allocator().free(self.batches);
        self.budget.allocator().free(self.groups);
        std.debug.assert(self.budget.live == 0);
        self.backing.destroy(self);
    }
};

const PreparedDocument = struct {
    options: Options,
    document: document_mod.Plan,
    process_options: processor.Options,
    engine_options: engine.Options,
    device_options: device_request.Options,
    cache: ?*PreparedCache = null,
    borrowed: bool = false,
    fn deinit(self: *PreparedDocument) void {
        if (self.borrowed) return;
        if (self.cache) |cache| cache.deinit();
        self.document.deinit();
    }
};

fn resolveOptions(config: *const model.Config, item: *const wire.Item, supplied: Options) !Options {
    var options = supplied;
    try check(options);
    options.processor = item.options.preprocessing(options.processor);
    options.limits.max_total_attention_work = try options.limits.attentionWorkLimit(config, options.engine.limits);
    try item.options.validateNativeLimits(supplied.pipeline);
    options.pipeline = item.options.native(supplied.pipeline);
    options.pipeline.control = options.control;
    try pipeline.validateOptions(options.pipeline);
    try config.head.validate();
    if (options.pipeline.validate_value_fn == null) {
        for (item.compiled.schema.entities) |entity| if (entity.validators.len != 0) return error.MissingExtractionValidator;
        for (item.compiled.schema.structures) |structure| for (structure.fields) |field| if (field.validators.len != 0) return error.MissingExtractionValidator;
    }
    if (item.options.long_document.mode != .window or options.limits.max_total_encoded_tokens == 0 or options.limits.max_total_attention_work.? == 0 or
        options.limits.max_retained_evidence_bytes == 0 or options.limits.max_retained_evidence_bytes > 1024 * 1024 * 1024) return error.InvalidLongDocumentLimits;
    return options;
}

fn prepareDocument(backend: compute.BackendKind, allocator: Allocator, config: *const model.Config, item: *const wire.Item, supplied: Options) !PreparedDocument {
    const options = try resolveOptions(config, item, supplied);
    var planning = try qualification.longPlanning(config, item, options.limits.plan, options.control);
    planning.inference_fingerprint = try profile(allocator, config, item, options, @tagName(backend));
    observation.emit(options.observer, .{ .phase = .windowing });
    var document = try document_mod.plan(allocator, item.text, item.compiled.fingerprint, planning);
    errdefer document.deinit();
    observation.emit(options.observer, .{ .document_planned = document.windows.len });
    const process_options = qualification.windowProcessor(item, options.processor, planning, qualification.sequenceLimit(config, @min(options.engine.limits.max_sequence_tokens, options.engine.limits.max_batch_tokens, options.processor.max_batch_tokens)), options.control);
    var engine_options = options.engine;
    engine_options.control = options.control;
    var device_options = device_request.Options{ .backend = backend, .precision = options.identity.precision, .execution_policy = options.metal_execution_policy, .limits = options.device, .pipeline = options.pipeline, .plan_cache = options.plan_cache };
    // The service encoder policy is shared by both execution backends.
    device_options.limits.encoder = options.engine.limits;
    device_options.pipeline.max_output_values = options.limits.merge.max_input_candidates;
    return .{ .options = options, .document = document, .process_options = process_options, .engine_options = engine_options, .device_options = device_options };
}

// Fit complete prompts to actual processor/model capacity, independently of
// measured qualification shapes. Exact per-word costs select a uniform width
// without repeated document tokenization or a monotonic partition assumption.
// No model executes during fitting and no document text is truncated.
/// Serial, request-local store. The request, tokenizer and configuration must
/// remain immutable and outlive this store; it is never shared across requests.
/// All retained plans and token samples, including fitting trials, are bounded.
pub const PreparationStore = struct {
    budget: BoundedAllocator,
    terminal: EvidenceAllocationFailure = null,
    entries: std.ArrayListUnmanaged(Entry) = .empty,
    const Entry = struct { key: [32]u8, document: PreparedDocument };

    pub fn init(backing: Allocator) PreparationStore {
        return .{ .budget = .{ .backing = backing, .limit = 64 * 1024 * 1024 } };
    }
    pub fn deinit(self: *PreparationStore) void {
        for (self.entries.items) |*entry| entry.document.deinit();
        self.entries.deinit(self.budget.allocator());
        std.debug.assert(self.budget.live == 0);
    }
};

fn prepareTokenizedDocument(backend: compute.BackendKind, allocator: Allocator, config: *const model.Config, tokenizer: Tokenizer, item: *const wire.Item, supplied: Options) !PreparedDocument {
    const store = supplied.preparations orelse return fitTokenizedDocument(backend, allocator, config, tokenizer, item, supplied);
    const effective = try resolveOptions(config, item, supplied);
    var hash = std.crypto.hash.sha2.Sha256.init(.{});
    hash.update(&effective.identity.fingerprint());
    hash.update(@tagName(backend));
    hash.update(&item.compiled.fingerprint);
    hash.update(item.text);
    // Decoder/output budgets do not change tokenization. Geometry keys only
    // include values that can change the word plan or prepared input routes.
    var process = effective.processor;
    process.max_sequence_tokens = qualification.sequenceLimit(config, @min(process.max_sequence_tokens, effective.engine.limits.max_sequence_tokens, effective.engine.limits.max_batch_tokens, process.max_batch_tokens));
    process.max_text_words = @min(process.max_text_words, config.max_len);
    hashOptions(&hash, process);
    hashOptions(&hash, try qualification.longPlanning(config, item, effective.limits.plan, effective.control));
    hashOptions(&hash, effective.limits.max_prepared_bytes);
    // Pointer identity prevents reuse with another tokenizer implementation.
    hashOptions(&hash, @intFromPtr(tokenizer.ptr));
    const key = hash.finalResult();
    for (store.entries.items) |*entry| if (std.mem.eql(u8, &key, &entry.key)) {
        var result = entry.document;
        result.borrowed = true;
        result.options = effective;
        result.options.limits.plan.max_window_body_words = entry.document.options.limits.plan.max_window_body_words;
        result.document.rebindInferenceProfile(try profile(allocator, config, item, effective, @tagName(backend)));
        // Only callbacks and the current admitted device ceiling may change
        // without changing the semantic key. Always rebind these live values.
        result.engine_options = effective.engine;
        result.engine_options.control = effective.control;
        result.process_options.control = effective.control;
        result.device_options.execution_policy = effective.metal_execution_policy;
        result.device_options.pipeline = effective.pipeline;
        result.device_options.pipeline.max_output_values = effective.limits.merge.max_input_candidates;
        result.device_options.limits = effective.device;
        result.device_options.limits.encoder = effective.engine.limits;
        observation.emit(effective.observer, .{ .phase = .windowing });
        observation.emit(effective.observer, .{ .document_planned = result.document.windows.len });
        return result;
    };
    store.terminal = null;
    store.budget.failure_context = &store.terminal;
    store.budget.allocation_failed = observeEvidenceAllocation;
    var retained = fitTokenizedDocument(backend, store.budget.allocator(), config, tokenizer, item, effective) catch |err| return evidenceAllocationError(store.terminal, err);
    errdefer retained.deinit();
    store.entries.append(store.budget.allocator(), .{ .key = key, .document = retained }) catch |err| return evidenceAllocationError(store.terminal, err);
    retained.borrowed = true;
    return retained;
}

fn fittingCheckpoint(raw: *const anyopaque) !void {
    const control: *const Control = @ptrCast(@alignCast(raw));
    try control.check();
}

fn fittingWordCost(allocator: Allocator, tokenizer: Tokenizer, word: []const u8, options: processor.Options) !usize {
    return processor.bodyWordTokenCost(allocator, tokenizer, word, options) catch |err| switch (err) {
        // An unusable endpoint must not reject partitions that never use it.
        error.BoundaryFragmentLimitExceeded, error.UnencodableBoundaryFragment, error.InvalidGlinerBoundaryTokenizer => options.max_sequence_tokens + 1,
        else => return err,
    };
}

fn fitTokenizedDocument(backend: compute.BackendKind, allocator: Allocator, config: *const model.Config, tokenizer: Tokenizer, item: *const wire.Item, supplied: Options) !PreparedDocument {
    var options = try resolveOptions(config, item, supplied);
    options.limits.plan.max_window_body_words = @min(options.limits.plan.max_window_body_words, options.processor.max_text_words);
    const planning = try qualification.longPlanning(config, item, options.limits.plan, options.control);
    // Preserve the common path: a fitting ceiling is prepared exactly once.
    var initial = try prepareDocument(backend, allocator, config, item, options);
    var initial_live = true;
    defer if (initial_live) initial.deinit();
    const initial_refusal = switch (try prepareTokenizedWindows(allocator, tokenizer, item, &initial)) {
        .fits => {
            initial_live = false;
            return initial;
        },
        .capacity_refusal => |err| err,
    };
    // Width changes repartition the document: fitting is NOT monotonic. Index
    // exact independent word costs once, then inspect every candidate width
    // using prefix sums and the same source geometry used by final execution.
    const process = initial.process_options;
    var prefix_options = process;
    prefix_options.max_sequence_tokens = std.math.maxInt(i32);
    prefix_options.max_batch_tokens = std.math.maxInt(i32);
    var empty = try processor.prepare(allocator, tokenizer, &.{.{ .text = "", .schema = &item.compiled }}, prefix_options);
    defer empty.deinit();
    const empty_sample = empty.samples[0];
    const period_word = empty_sample.words[empty_sample.words.len - 1];
    const period_cost = period_word.input_end - period_word.input_start;
    const prompt_cost = empty_sample.input_ids.len - period_cost;
    // The empty prompt validates invariant schema fragments before indexing
    // source words. A bad schema cannot become valid by changing boundaries.
    const windows = @import("antfly_extracting").text_processing.windows;
    var geometry = try windows.GeometryIndex.init(allocator, item.text, initial.document.words, planning.word_splitter, if (options.control) |*control| .{ .ptr = control, .check_fn = fittingCheckpoint } else null);
    defer geometry.deinit();
    const ranges = initial.document.words;
    const sums = try allocator.alloc(usize, ranges.len + 1);
    defer allocator.free(sums);
    const endings = try allocator.alloc(usize, ranges.len);
    defer allocator.free(endings);
    sums[0] = 0;
    for (ranges, 0..) |range, i| {
        try check(options);
        const word = item.text[range.start..range.end];
        const cost = try fittingWordCost(allocator, tokenizer, word, process);
        sums[i + 1] = try std.math.add(usize, sums[i], cost);
        if (std.mem.indexOfScalar(u8, ".!?", word[word.len - 1]) != null) {
            endings[i] = cost;
        } else if (geometry.terminal_after_word[i]) {
            endings[i] = try std.math.add(usize, cost, period_cost);
        } else {
            const suffixed = try std.mem.concat(allocator, u8, &.{ word, "." });
            defer allocator.free(suffixed);
            endings[i] = try fittingWordCost(allocator, tokenizer, suffixed, process);
        }
    }
    if (ranges.len != 0 and ranges[ranges.len - 1].end < item.text.len)
        endings[ranges.len - 1] = try std.math.add(usize, sums[ranges.len] - sums[ranges.len - 1], period_cost);
    const scratch = try allocator.alloc(windows.Window, planning.max_windows);
    defer allocator.free(scratch);
    const minimum = planning.overlap_words + 1;
    // Wider one-window plans have the same rejected prompt as the ceiling.
    var width = @min(planning.max_window_body_words, ranges.len + @intFromBool(geometry.full_terminal));
    while (width > minimum) {
        width -= 1;
        try check(options);
        var trial = planning;
        trial.max_window_body_words = width;
        const parts = geometry.planWindows(scratch, .{
            .mode = trial.mode,
            .word_splitter = trial.word_splitter,
            .max_window_body_words = width,
            .overlap_words = trial.overlap_words,
            .max_windows = trial.max_windows,
            .max_window_scan_bytes = trial.max_window_scan_bytes,
        }) catch |err| {
            if (err == error.LongDocumentWindowLimitExceeded or err == error.InvalidLongDocumentLimits or err == error.LongDocumentWorkLimitExceeded) {
                continue;
            }
            return err;
        };
        var fits = true;
        for (parts) |part| {
            const begin = part.words.start;
            const end = part.words.end;
            const body_cost = if (begin == end) period_cost else sums[end - 1] - sums[begin] + endings[end - 1];
            if (prompt_cost + body_cost > process.max_sequence_tokens) {
                fits = false;
                break;
            }
        }
        if (!fits) continue;
        options.limits.plan.max_window_body_words = width;
        // Release the failed ceiling before retaining the final token batches.
        initial.deinit();
        initial_live = false;
        var result = try prepareDocument(backend, allocator, config, item, options);
        errdefer result.deinit();
        switch (try prepareTokenizedWindows(allocator, tokenizer, item, &result)) {
            .fits => {},
            .capacity_refusal => |err| return err,
        }
        return result;
    }
    return initial_refusal;
}

const WindowFit = union(enum) { fits, capacity_refusal: anyerror };

fn prepareTokenizedWindows(allocator: Allocator, tokenizer: Tokenizer, item: *const wire.Item, planned: *PreparedDocument) !WindowFit {
    const cache = try PreparedCache.create(allocator, planned.document.windows.len, planned.options.limits.max_prepared_bytes);
    var retained = false;
    defer if (!retained) cache.deinit();
    for (planned.document.windows, 0..) |window, i| {
        cache.batches[i] = processor.prepare(cache.budget.allocator(), tokenizer, &.{.{ .text = try planned.document.windowText(window.index), .schema = &item.compiled }}, planned.process_options) catch |err| {
            // A synthetic terminal period can make only this partition's
            // final fragment too large, even when its source word is valid.
            if (err == error.BoundarySequenceLimitExceeded or err == error.BoundaryFragmentLimitExceeded)
                return .{ .capacity_refusal = err };
            return evidenceAllocationError(cache.terminal, err);
        };
        cache.initialized += 1;
    }
    planned.cache = cache;
    retained = true;
    return .fits;
}

/// Plan the same physical group for workspace admission and execution. Group
/// limits are aggregate limits: a valid full-context window must not be refused
/// merely because several windows together exceed encoder/device capacity.
fn prepareWindowGroup(backend: compute.BackendKind, allocator: Allocator, config: *const model.Config, tokenizer: Tokenizer, item: *const wire.Item, planned: *const PreparedDocument, start: usize, maximum: usize) !processor.PreparedBatch {
    _ = tokenizer;
    var count = @min(maximum, planned.options.processor.max_batch_items, planned.engine_options.limits.max_batch, planned.options.pipeline.head_limits.max_batch, planned.options.pipeline.task_limits.math.max_batch);
    if (backend == .native or backend == .metal or backend == .cuda) count = @min(count, planned.options.device.head.max_batch);
    if (count == 0) return error.ResourceLimitExceeded;
    while (true) {
        try check(planned.options);
        const samples = try allocator.alloc(processor.Sample, count);
        defer allocator.free(samples);
        for (samples, planned.cache.?.batches[start..][0..count]) |*sample, batch| sample.* = batch.samples[0];
        var prepared = processor.packSamples(allocator, samples, planned.process_options) catch |err| {
            if (err == error.BoundaryBatchLimitExceeded and count > 1) {
                count = (count + 1) / 2;
                continue;
            }
            return err;
        };
        const admitted = switch (backend) {
            .wasm => checkNativeGroup(config, &prepared, planned.engine_options, planned.options.pipeline.head_limits),
            .native, .metal, .cuda => checkDeviceGroup(allocator, config, &prepared, item, planned.device_options),
            else => error.UnsupportedGlinerBoundaryBackend,
        };
        admitted catch |err| {
            prepared.deinit();
            if (err == error.ResourceLimitExceeded and count > 1) {
                count = (count + 1) / 2;
                continue;
            }
            return err;
        };
        return prepared;
    }
}

fn checkNativeGroup(config: *const model.Config, prepared: *const processor.PreparedBatch, options: engine.Options, head_limits: head.Limits) !void {
    _ = try engine.plan(config, prepared, options);
    if (prepared.query_width != 0) _ = try head.planShape(config, .{ .batch = prepared.samples.len, .text_length = prepared.word_width, .queries = prepared.query_width }, head_limits);
}

fn checkDeviceGroup(allocator: Allocator, config: *const model.Config, prepared: *const processor.PreparedBatch, item: *const wire.Item, options: device_request.Options) !void {
    const schemas = try allocator.alloc(@TypeOf(&item.compiled), prepared.samples.len);
    defer allocator.free(schemas);
    for (schemas) |*schema| schema.* = &item.compiled;
    _ = try device_request.plan(config, prepared, schemas, options);
}

fn physicalUsage(config: *const model.Config, prepared: *const processor.PreparedBatch, options: engine.Options) !struct { tokens: usize, attention: u64 } {
    const per_layer = (try engine.plan(config, prepared, options)).attention_work_items;
    return .{ .tokens = prepared.input_ids.len, .attention = std.math.mul(u64, per_layer, config.encoder.num_hidden_layers) catch return error.LongDocumentWorkLimitExceeded };
}

fn admitWindows(backend: compute.BackendKind, allocator: Allocator, config: *const model.Config, tokenizer: Tokenizer, item: *const wire.Item, planned: *const PreparedDocument, receiver: anytype) !GeometryUsage {
    const options = planned.options;
    const document = planned.document;
    const cache = planned.cache.?;
    var tokens: usize = 0;
    for (cache.batches) |*prepared| {
        try check(options);
        try receiver.observe(item.text.len, document.words.len, document.windows.len, prepared);
        tokens = std.math.add(usize, tokens, prepared.samples[0].input_ids.len) catch return error.LongDocumentWorkLimitExceeded;
    }
    const batchable = item.compiled.schema.joint_ie == null and
        (item.compiled.schema.classifications.len == 0 or backend == .cuda);
    var encoded: usize = 0;
    var attention: u64 = 0;
    var start: usize = 0;
    cache.group_count = 0;
    while (start < document.windows.len) {
        const n = if (batchable) @max(1, @min(options.limits.window_batch_size, document.windows.len - start)) else 1;
        var prepared = try prepareWindowGroup(backend, allocator, config, tokenizer, item, planned, start, n);
        defer prepared.deinit();
        const usage = try physicalUsage(config, &prepared, planned.engine_options);
        encoded = std.math.add(usize, encoded, usage.tokens) catch return error.LongDocumentWorkLimitExceeded;
        attention = std.math.add(u64, attention, usage.attention) catch return error.LongDocumentWorkLimitExceeded;
        if (encoded > options.limits.max_total_encoded_tokens or attention > options.limits.max_total_attention_work.?) return error.LongDocumentWorkLimitExceeded;
        if (comptime @hasDecl(@TypeOf(receiver.*), "observeWindowGroup")) receiver.observeWindowGroup(&prepared);
        cache.groups[cache.group_count] = .{ .start = start, .count = prepared.samples.len };
        cache.group_count += 1;
        start += prepared.samples.len;
    }
    return .{ .prompt_tokens = tokens, .encoded_tokens = encoded, .attention_work_items = attention, .window_count = document.windows.len };
}

/// Quiet bounded tokenization/planning only. The caller retains one policy
/// candidate set across the complete request; this function cannot run a model.
/// A compile-time scalar receiver lets model-free tests inspect this same path;
/// learned executeQualified still requires concrete runtime admission.
pub fn qualifyGeometry(cb: *const compute.ComputeBackend, allocator: Allocator, config: *const model.Config, tokenizer: Tokenizer, item: *const wire.Item, supplied: Options, receiver: anytype) !GeometryUsage {
    return planGeometry(cb.kind(), allocator, config, tokenizer, item, supplied, receiver);
}

/// Host planning can run before acquiring an accelerator execution mutex.
/// This explicit backend tag permits no dispatch or backend construction.
pub fn planGeometry(backend: compute.BackendKind, allocator: Allocator, config: *const model.Config, tokenizer: Tokenizer, item: *const wire.Item, supplied: Options, receiver: anytype) !GeometryUsage {
    if (backend != .native and backend != .wasm and (backend != .metal and backend != .cuda)) return error.UnsupportedGlinerBoundaryBackend;
    var quiet = supplied;
    quiet.observer = null;
    var planned = try prepareTokenizedDocument(backend, allocator, config, tokenizer, item, quiet);
    defer planned.deinit();
    const used = try admitWindows(backend, allocator, config, tokenizer, item, &planned, receiver);

    try check(quiet);
    return used;
}

pub fn executeQualified(cb: *const compute.ComputeBackend, allocator: Allocator, config: *const model.Config, tokenizer: Tokenizer, item: *const wire.Item, supplied: Options, gate: *qualification.Admission) !Result {
    if (supplied.compiled_session != null) return error.UnsupportedGlinerBoundaryRuntime;
    if (cb.kind() != .native and (cb.kind() != .metal and cb.kind() != .cuda)) return error.UnsupportedGlinerBoundaryBackend;
    if (cb.kind() == .metal and cb.decoderRuntimeHasActiveFrame()) return error.GlinerBoundaryExternalFrame;
    return executeChecked(cb, allocator, config, tokenizer, item, supplied, gate);
}

fn execute(cb: *const compute.ComputeBackend, allocator: Allocator, config: *const model.Config, tokenizer: Tokenizer, item: *const wire.Item, supplied: Options) !Result {
    return executeChecked(cb, allocator, config, tokenizer, item, supplied, null);
}

const WindowGate = struct {
    value: ?*qualification.Admission,
    fn observe(self: *const WindowGate, bytes: usize, words: usize, count: usize, prepared: *const processor.PreparedBatch) !void {
        if (self.value) |gate| try gate.observe(bytes, words, count, prepared);
    }
};

/// One forward pass (encode, optional head, score) over `schemas.len`
/// windows, sharing one WindowResult. Callers own retry-on-OutOfMemory with a
/// smaller group; this always attempts exactly the group it is given.
fn encodeGroup(
    cb: *const compute.ComputeBackend,
    allocator: Allocator,
    config: *const model.Config,
    prepared: *const processor.PreparedBatch,
    engine_options: engine.Options,
    device_options: device_request.Options,
    schemas: anytype,
    output_allocator: Allocator,
    pipeline_options: pipeline.Options,
    control: ?Control,
    head_limits: head.Limits,
    compiled_session: ?@import("../backends/session.zig").Session,
) !pipeline.WindowResult {
    if (compiled_session) |session| return @import("../pipelines/gliner_boundary_program.zig").runWindows(session, allocator, output_allocator, config, prepared, schemas, pipeline_options, engine_options);
    return switch (cb.kind()) {
        .wasm => native: {
            var encoded = try engine.encodeNative(cb, allocator, config, prepared, engine_options);
            defer encoded.deinit();
            var headed: ?head.Result = if (prepared.query_width > 0) try head.forwardNative(cb, allocator, config, encoded.asHeadInput(control), head_limits) else null;
            defer if (headed) |*value| value.deinit();
            var scorer = pipeline.scoring.NativeContext{ .cb = cb, .config = config, .prepared = prepared, .core = .{ .text_states = encoded.text_states, .query_states = encoded.query_states, .classification_states = encoded.classification_states, .text_lengths = encoded.text_lengths }, .scores = if (headed) |*value| value else null };
            break :native try pipeline.runScoredWindows(output_allocator, config, prepared, schemas, if (headed) |*value| pipeline.scoring.CandidateScoreView.fromNative(value) else null, scorer.scorer(), pipeline_options, &.{});
        },
        .native, .metal, .cuda => (try device_request.runWindowsWithOutputAllocator(cb, allocator, output_allocator, config, prepared, schemas, device_options)).outputs,
        else => return error.UnsupportedGlinerBoundaryBackend,
    };
}

fn executeChecked(cb: *const compute.ComputeBackend, allocator: Allocator, config: *const model.Config, tokenizer: Tokenizer, item: *const wire.Item, supplied: Options, gate: ?*qualification.Admission) !Result {
    var planned = try prepareTokenizedDocument(cb.kind(), allocator, config, tokenizer, item, supplied);
    defer planned.deinit();
    const options = planned.options;
    const document = planned.document;
    const engine_options = planned.engine_options;
    const device_options = planned.device_options;
    const used = try admitWindows(cb.kind(), allocator, config, tokenizer, item, &planned, &WindowGate{ .value = gate });
    const tokens = used.prompt_tokens;
    var attention: u64 = 0;
    var encoded_tokens: usize = 0;
    // Both addresses remain valid until all retained window/metadata owners
    // have deinitialized. No callback or failure pointer escapes this call.
    var terminal: EvidenceAllocationFailure = null;
    var budget = BoundedAllocator{ .backing = allocator, .limit = options.limits.max_retained_evidence_bytes, .failure_context = &terminal, .allocation_failed = observeEvidenceAllocation };
    defer std.debug.assert(budget.live == 0);
    var metadata = std.heap.ArenaAllocator.init(budget.allocator());
    defer metadata.deinit();
    const windows = metadata.allocator().alloc(Window, document.windows.len) catch |err| return evidenceAllocationError(terminal, err);
    var completed: usize = 0;
    defer for (windows[0..completed]) |*window| if (window.result) |*r| r.deinit();
    // Groups share one WindowResult (one forward pass) across up to
    // window_batch_size windows; each group's shared result is retained here
    // until merge finishes, independent of `windows[i].result` (see Window's
    // doc comment). The unbatched path (below) still gives each window its
    // own WindowResult directly, exactly as before.
    var batch_results = std.ArrayListUnmanaged(pipeline.WindowResult).empty;
    defer for (batch_results.items) |*br| br.deinit();

    // CUDA classification uses the shared padded label dimension; collectWindow
    // selects each row before the existing global-logit merge. JointIE remains
    // serial until its candidate ownership is qualified for batched windows.
    const batchable = item.compiled.schema.joint_ie == null and
        (item.compiled.schema.classifications.len == 0 or cb.kind() == .cuda);

    var start: usize = 0;
    var group_index: usize = 0;
    while (start < document.windows.len) {
        try check(options);
        // The configured group size is a starting point, not a fixed shape:
        // a genuine allocation failure while encoding/scoring this exact
        // group (host or device memory pressure -- never a declared-limit
        // rejection, already handled by prepareWindowGroup; see
        // evidenceAllocationError) retries the SAME starting position with a
        // strictly smaller group, down to one window, instead of failing the
        // whole document or repeating the identical shape. Every window's
        // admission already ran through admitWindows above one window at a
        // time, independent of how windows get grouped for execution, so a
        // smaller runtime group needs no re-admission.
        const group = planned.cache.?.groups[group_index];
        const group_end = group.start + group.count;
        // OOM subdivisions never cross an admitted group's boundary.
        var n = group_end - start;
        var prepared: processor.PreparedBatch = undefined;
        var result: pipeline.WindowResult = attempt: while (true) {
            observation.emit(options.observer, .{ .phase = .tokenizing });
            prepared = try prepareWindowGroup(cb.kind(), allocator, config, tokenizer, item, &planned, start, n);
            n = prepared.samples.len;
            errdefer prepared.deinit();
            var pipeline_options = options.pipeline;
            pipeline_options.control = options.control;
            // Retained candidates and final presented outputs have different
            // budgets: a scalar output may need many alternatives for merging.
            pipeline_options.max_output_values = options.limits.merge.max_input_candidates;
            observation.emit(options.observer, .{ .phase = .execution });
            const SchemaPtr = @TypeOf(&item.compiled);
            const schemas = allocator.alloc(SchemaPtr, n) catch |err| return evidenceAllocationError(terminal, err);
            defer allocator.free(schemas);
            for (schemas) |*s| s.* = &item.compiled;
            // Charge every attempted physical group, including work that may
            // precede a backing OOM. Retry work cannot escape request budgets.
            const attempt_usage = try physicalUsage(config, &prepared, engine_options);
            if (attempt_usage.tokens > options.limits.max_total_encoded_tokens - encoded_tokens or
                attempt_usage.attention > options.limits.max_total_attention_work.? - attention) return error.LongDocumentWorkLimitExceeded;
            encoded_tokens += attempt_usage.tokens;
            attention += attempt_usage.attention;
            if (encodeGroup(cb, allocator, config, &prepared, engine_options, device_options, schemas, budget.allocator(), pipeline_options, options.control, options.pipeline.head_limits, options.compiled_session)) |value| {
                break :attempt value;
            } else |err| {
                const classified = evidenceAllocationError(terminal, err);
                if (classified == error.OutOfMemory and n > 1) {
                    prepared.deinit();
                    n = (n + 1) / 2;
                    continue :attempt;
                }
                return classified;
            }
        };
        defer prepared.deinit();
        if (batchable) {
            batch_results.append(metadata.allocator(), result) catch |err| {
                result.deinit();
                return evidenceAllocationError(terminal, err);
            };
            for (0..n) |i| {
                windows[start + i] = collectWindow(metadata.allocator(), result, i, &prepared, item, false) catch |err| return evidenceAllocationError(terminal, err);
                completed += 1;
                observation.emit(options.observer, .window_completed);
            }
        } else {
            errdefer result.deinit();
            windows[start] = collectWindow(metadata.allocator(), result, 0, &prepared, item, true) catch |err| return evidenceAllocationError(terminal, err);
            completed += 1;
            observation.emit(options.observer, .window_completed);
        }
        start += n;
        if (start == group_end) group_index += 1;
    }
    // The last completed window is a cut too: a request cancelled during
    // the final group stops before merging.
    try check(options);
    var arena = std.heap.ArenaAllocator.init(allocator);
    errdefer arena.deinit();
    observation.emit(options.observer, .{ .phase = .merging });
    var sample = try mergeAll(allocator, arena.allocator(), document, windows, item, config, options);
    sample.long_document = .{ .window_count = windows.len, .other_record_identity = if (document.descriptor.other_record_identity == .occurrence) .occurrence else .semantic };
    try check(options);
    return .{ .arena = arena, .sample = sample, .prompt_tokens = tokens, .encoded_tokens = encoded_tokens, .attention_work_items = attention, .window_count = windows.len, .descriptor = document.descriptor, .inference_fingerprint = document.inference_fingerprint.?, .peak_evidence_bytes = budget.peak };
}

test "boundary qualification default document work admits the full encoder context" {
    try built_architectures.skipUnless(.gliner);
    const a = std.testing.allocator;
    const fixtures = @import("../architectures/gliner/boundary_parity_test.zig");
    const config_bytes = try fixtures.fixtureBytes(a, "models/base/config.json");
    defer a.free(config_bytes);
    const encoder_bytes = try fixtures.fixtureBytes(a, "models/base/encoder_config.json");
    defer a.free(encoder_bytes);
    const config = try model.parseConfig(a, config_bytes, encoder_bytes);
    const limits = Limits{};
    const encoder_limits = engine.Limits{};
    const full = try std.math.mul(u64, config.encoder.num_hidden_layers, try std.math.mul(u64, config.encoder.num_attention_heads, encoder_limits.max_sequence_tokens * encoder_limits.max_sequence_tokens));
    try std.testing.expect(try limits.attentionWorkLimit(&config, encoder_limits) >= full);
    try std.testing.expectEqual(@as(u64, 1), try (Limits{ .max_total_attention_work = 1 }).attentionWorkLimit(&config, encoder_limits));
    var overflowing = encoder_limits;
    overflowing.max_attention_work_items = std.math.maxInt(u64);
    try std.testing.expectError(error.LongDocumentWorkLimitExceeded, limits.attentionWorkLimit(&config, overflowing));
}

test "gliner boundary long executor profile includes effective caps and excludes callback addresses" {
    try built_architectures.skipUnless(.gliner);
    const Cancel = struct {
        fn check(_: ?*anyopaque) !void {
            return error.Cancelled;
        }
    };
    var left = pipeline.Options{};
    var first = std.crypto.hash.sha2.Sha256.init(.{});
    hashOptions(&first, left);
    left.control = .{ .check_fn = Cancel.check };
    var second = std.crypto.hash.sha2.Sha256.init(.{});
    hashOptions(&second, left);
    const first_digest = first.finalResult();
    const second_digest = second.finalResult();
    try std.testing.expectEqualSlices(u8, &first_digest, &second_digest);
    left.record_limits.max_instances -= 1;
    var third = std.crypto.hash.sha2.Sha256.init(.{});
    hashOptions(&third, left);
    const third_digest = third.finalResult();
    try std.testing.expect(!std.mem.eql(u8, &second_digest, &third_digest));
    left.joint_solver.profile = .native;
    var fourth = std.crypto.hash.sha2.Sha256.init(.{});
    hashOptions(&fourth, left);
    const fourth_digest = fourth.finalResult();
    try std.testing.expect(!std.mem.eql(u8, &third_digest, &fourth_digest));
}

test "gliner boundary long executor profile excludes browser encoder execution scope" {
    try built_architectures.skipUnless(.gliner);
    const Host = struct {
        fn enter(_: *anyopaque) void {}
    };
    var context: u8 = 0;
    var options = engine.Options{};
    var cpu = std.crypto.hash.sha2.Sha256.init(.{});
    hashOptions(&cpu, options);
    options.scope = .{ .ptr = &context, .enter = Host.enter, .leave = Host.enter };
    var gpu = std.crypto.hash.sha2.Sha256.init(.{});
    hashOptions(&gpu, options);
    try std.testing.expectEqualSlices(u8, &cpu.finalResult(), &gpu.finalResult());
}

test "gliner boundary long executor profile preserves declared policy across workspace growth" {
    try built_architectures.skipUnless(.gliner);
    const a = std.testing.allocator;
    var request = try wire.parseJson(a,
        \\{"schema_version":2,"model":"profile","schema":{"entities":["person"]},"inputs":[{"content":"Ada"}]}
    , .{});
    defer request.deinit();
    const config = @import("../architectures/gliner/boundary_engine.zig").TestBatch.config();
    var options = Options{ .identity = .{ .backbone = config.backbone, .precision = .fp32, .weight = artifact.Digest.of("profile weights"), .sidecars = @splat(artifact.Digest.of("profile config")) } };
    const original = try profile(a, &config, &request.items[0], options, "metal");
    options.profile_encoder_device_limit = options.device.max_encoder_device_bytes;
    for ([_]usize{ 1024 * 1024, 4 * 1024 * 1024 }) |workspace_bytes| {
        options.device.max_encoder_device_bytes = options.profile_encoder_device_limit.? - workspace_bytes;
        try std.testing.expectEqual(original, try profile(a, &config, &request.items[0], options, "metal"));
    }
    options.pipeline.record_limits.max_instances -= 1;
    try std.testing.expect(!std.mem.eql(u8, &original, &try profile(a, &config, &request.items[0], options, "metal")));
    options.profile_encoder_device_limit = options.device.max_encoder_device_bytes - 1;
    try std.testing.expectError(error.ResourceLimitExceeded, profile(a, &config, &request.items[0], options, "metal"));
}

test "gliner boundary long executor declared evidence cap preserves backing OOM and releases partial allocations" {
    try built_architectures.skipUnless(.gliner);
    var terminal: EvidenceAllocationFailure = null;
    var budget = BoundedAllocator{ .backing = std.testing.allocator, .limit = 64, .failure_context = &terminal, .allocation_failed = observeEvidenceAllocation };
    const a = budget.allocator();
    const first = try a.alloc(u8, 32);
    const denied: anyerror = failed: {
        const unexpected = a.alloc(u8, 33) catch |err| break :failed evidenceAllocationError(terminal, err);
        a.free(unexpected);
        return error.TestUnexpectedResult;
    };
    a.free(first);
    try std.testing.expectEqual(error.MemoryBudgetExceeded, denied);
    try std.testing.expectEqual(@as(usize, 0), budget.live);
    const recovered = try a.alloc(u8, 64);
    a.free(recovered);
    try std.testing.expectEqual(@as(usize, 0), budget.live);
    try std.testing.expectEqual(error.Cancelled, evidenceAllocationError(terminal, error.Cancelled));

    var fail = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = 0 });
    var backing_terminal: EvidenceAllocationFailure = null;
    var backing = BoundedAllocator{ .backing = fail.allocator(), .limit = 64, .failure_context = &backing_terminal, .allocation_failed = observeEvidenceAllocation };
    const failure: anyerror = failed: {
        const unexpected = backing.allocator().alloc(u8, 32) catch |err| break :failed evidenceAllocationError(backing_terminal, err);
        backing.allocator().free(unexpected);
        return error.TestUnexpectedResult;
    };
    try std.testing.expectEqual(error.OutOfMemory, failure);
    try std.testing.expect(!backing.denied);
    try std.testing.expectEqual(@as(usize, 0), backing.live);
}

test "gliner boundary long executor word splitter binds inference and window identities" {
    try built_architectures.skipUnless(.gliner);
    const a = std.testing.allocator;
    var request = try wire.parseJson(a,
        \\{"schema_version":2,"model":"m","schema":{"entities":["person"]},"inputs":[{"content":"東京 京都"},{"content":"東京 京都","options":{"word_splitter":"whitespace"}},{"content":"東京 京都","options":{"word_splitter":"char"}}]}
    , .{});
    defer request.deinit();
    const config = model.Config{ .version = 3, .architecture_version = 1, .max_len = 4096, .backbone = .small, .head = .{}, .encoder = std.mem.zeroes(model.EncoderConfig) };
    const digest = artifact.Digest.of("identity fixture");
    const identity = artifact.Identity{ .backbone = .small, .precision = .fp32, .weight = digest, .sidecars = @as([4]artifact.Digest, @splat(digest)) };
    var fingerprints: [3][32]u8 = undefined;
    var plan_fingerprints: [3][32]u8 = undefined;
    for (request.items, 0..) |*item, index| {
        const process = item.options.preprocessing(.{});
        fingerprints[index] = try profile(a, &config, item, .{ .identity = identity, .processor = process }, "native");
        var plan = try document_mod.plan(a, item.text, item.compiled.fingerprint, .{
            .mode = .windowed,
            .word_splitter = process.word_splitter,
            .max_window_body_words = 3,
            .overlap_words = 0,
            .inference_fingerprint = fingerprints[index],
        });
        defer plan.deinit();
        plan_fingerprints[index] = plan.fingerprint;
    }
    try std.testing.expectEqualSlices(u8, &fingerprints[0], &fingerprints[1]);
    try std.testing.expectEqualSlices(u8, &plan_fingerprints[0], &plan_fingerprints[1]);
    try std.testing.expect(!std.mem.eql(u8, &fingerprints[0], &fingerprints[2]));
    try std.testing.expect(!std.mem.eql(u8, &plan_fingerprints[0], &plan_fingerprints[2]));
}

test "gliner boundary long executor pinned small one-window task parity and global admission" {
    try built_architectures.skipUnless(.gliner);
    const directory = @import("antfly_platform").env.getenv("ANTFLY_GLINER25_SMALL_MODEL_DIR") orelse return error.SkipZigTest;
    try testPinnedSmallWindows(directory, false);
}

test "gliner boundary long executor pinned small Metal one-window task parity and global admission" {
    try built_architectures.skipUnless(.gliner);
    if (!@import("build_options").enable_metal) return error.SkipZigTest;
    const directory = @import("antfly_platform").env.getenv("ANTFLY_GLINER25_SMALL_MODEL_DIR") orelse return error.SkipZigTest;
    try testPinnedSmallWindows(directory, true);
}

fn testPinnedSmallWindows(directory: []const u8, metal: bool) !void {
    const a = std.testing.allocator;
    const fixtures = @import("../architectures/gliner/boundary_parity_test.zig");
    const bytes = try fixtures.fixtureBytes(a, "pipeline_cases.json");
    defer a.free(bytes);
    var reference = try std.json.parseFromSlice(pipeline.ReferenceFixture, a, bytes, .{});
    defer reference.deinit();
    const factory = @import("../architectures/session_factory.zig");
    const session = if (metal) try factory.createMetalSession(a, directory) else try factory.createNativeSession(a, directory);
    defer session.close();
    const identity = try factory.getGlinerBoundaryIdentity(session);
    try std.testing.expectEqualStrings(reference.value.model_files.@"model.safetensors".sha256, &identity.weight.sha256);
    const config = try factory.getGlinerBoundaryConfig(session);
    const path = try std.fs.path.join(a, &.{ directory, "tokenizer.json" });
    defer a.free(path);
    const tokenizer_bytes = try @import("../util/c_file.zig").readFileMax(a, path, 32 * 1024 * 1024);
    defer a.free(tokenizer_bytes);
    try std.testing.expectEqualStrings(reference.value.model_files.@"tokenizer.json".sha256, &artifact.Digest.of(tokenizer_bytes).sha256);
    const tokenizer = try @import("inference_hf_tokenizer").HfTokenizer.loadFromBytes(a, tokenizer_bytes);
    defer tokenizer.tokenizer().deinitTokenizer();
    const watchdog = if (metal) try @import("../hard_cancellation_watchdog.zig").HardCancellationWatchdog.create(a) else null;
    defer if (watchdog) |owner| owner.destroy();
    if (watchdog) |owner| try owner.start(std.testing.io);
    const control = Control{ .hard_cancellation = if (watchdog) |owner| owner.boundary() else null, .deadline_ns = @import("antfly_platform").time.monotonicNs() + 180 * std.time.ns_per_s };
    var managed = try compute_provider.acquire(session, a, null, control);
    defer managed.deinit();
    for (reference.value.cases) |case| {
        errdefer std.debug.print("long executor case: {s}\n", .{case.id});
        const raw = try std.json.Stringify.valueAlloc(a, .{ .schema_version = @as(u32, 2), .model = "boundary", .schema = case.schema, .inputs = .{.{ .content = case.text }}, .options = .{ .long_document = .{ .mode = "window" }, .offset_unit = "unicode_codepoints" } }, .{});
        defer a.free(raw);
        var request = try wire.parseJson(a, raw, .{});
        defer request.deinit();
        const item = &request.items[0];
        var options = Options{ .identity = identity, .pipeline = item.options.native(.{}), .control = control };
        var result = try execute(&managed.backend, a, &config, tokenizer.tokenizer(), item, options);
        defer result.deinit();
        try std.testing.expectEqual(@as(usize, 1), result.window_count);
        try pipeline.expectSample(case.expected, result.sample, pipeline.fp32_confidence_tolerance);
        options.limits.max_total_encoded_tokens = 1;
        try std.testing.expectError(error.LongDocumentWorkLimitExceeded, execute(&managed.backend, a, &config, tokenizer.tokenizer(), item, options));
    }
}

const FakeMergeMode = enum { success, output_limit, cancelled, exhausted };
fn fakeSourceValue(text: []const u8, start: usize, end: usize, confidence: f32) pipeline.Value {
    return .{ .text = text[start..end], .confidence = confidence, .source = .{ .start = start, .end = end, .unit = .utf8_bytes, .byte_start = start, .byte_end = end }, .token_span = null };
}
fn fakeWindow(a: Allocator, sample: pipeline.Sample, rows: []const []const f64, mentions: []const document_mod.MentionCandidate, values: []const pipeline.Value, records: []const document_mod.RecordCandidate) !Window {
    var arena = std.heap.ArenaAllocator.init(a);
    errdefer arena.deinit();
    const samples = try arena.allocator().alloc(pipeline.Sample, 1);
    samples[0] = sample;
    const joints = try a.alloc(?@import("../pipelines/gliner_boundary_joint.zig").Candidates, 1);
    joints[0] = null;
    return .{ .result = .{ .allocator = a, .outputs = .{ .arena = arena, .samples = samples }, .classification_scores = null, .joint_candidates = joints }, .relations = sample.relations, .logits = rows, .mentions = mentions, .mention_values = values, .records = records };
}

/// All packets below are synthetic post-score evidence. No tokenizer, encoder,
/// boundary head, or checkpoint is used by these global integration tests.
fn exerciseFakeMerge(a: Allocator, mode: FakeMergeMode) !void {
    const fixtures = @import("../architectures/gliner/boundary_parity_test.zig");
    const config_bytes = try fixtures.fixtureBytes(a, "models/small/config.json");
    defer a.free(config_bytes);
    const encoder_bytes = try fixtures.fixtureBytes(a, "models/small/encoder_config.json");
    defer a.free(encoder_bytes);
    const config = try model.parseConfig(a, config_bytes, encoder_bytes);
    var request = try wire.parseJson(a,
        \\{"schema_version":2,"model":"synthetic","schema":{"entities":["symbol"],"entity_attributes":{"mood":{"labels":["calm","happy"]}},"classifications":[{"name":"choice","labels":["accept","reject"],"min_labels":1,"max_labels":1,"candidate_threshold":0.8}],"classification_constraints":[{"type":"Cardinality","task":"choice","minimum":1,"maximum":1}],"relations":[{"type":"connects"}],"structures":{"summary":{"fields":{"first":{"type":"str","cardinality":"required_one"},"last":{"type":"str","cardinality":"required_one"}}},"events":{"mode":"natural","anchor":"name","fields":{"name":{"type":"str","cardinality":"required_one"},"value":{"type":"str","cardinality":"required_one","exclusive":true}}}}},"inputs":[{"content":"Α X 😀 Y Z"}],"options":{"long_document":{"mode":"window","window_words":5,"overlap_words":3},"offset_unit":"utf16_codeunits"}}
    , .{});
    var request_live = true;
    defer if (request_live) request.deinit();
    const item = &request.items[0];
    var document = try document_mod.plan(a, item.text, item.compiled.fingerprint, .{ .mode = .windowed, .max_window_body_words = 5, .overlap_words = 3, .inference_fingerprint = @as([32]u8, @splat(7)) });
    var document_live = true;
    defer if (document_live) document.deinit();
    const left_text = try document.windowText(0);
    const right_text = try document.windowText(1);
    var left_entity = fakeSourceValue(left_text, 5, 9, 0.6);
    var right_entity = fakeSourceValue(right_text, 2, 6, 0.8);
    const mood = item.compiled.schema.entity_attributes[0];
    left_entity.attributes = &.{.{ .name = mood.name, .multi_label = false, .labels = &.{.{ .label = mood.labels[0], .confidence = 0.6 }} }};
    right_entity.attributes = &.{.{ .name = mood.name, .multi_label = false, .labels = &.{.{ .label = mood.labels[1], .confidence = 0.9 }} }};
    const left_records = [_]document_mod.RecordCandidate{
        .{ .structure_index = 0, .record_index = 0, .record = .{ .fields = &.{ .{ .name = "first", .dtype = .str, .values = &.{fakeSourceValue(left_text, 0, 2, 0.7)} }, .{ .name = "last", .dtype = .str, .values = &.{} } } } },
        .{ .structure_index = 1, .record_index = 0, .record = .{ .confidence = 0.8, .anchor = fakeSourceValue(left_text, 5, 9, 0.8).source, .fields = &.{ .{ .name = "name", .dtype = .str, .values = &.{fakeSourceValue(left_text, 5, 9, 0.8)} }, .{ .name = "value", .dtype = .str, .values = &.{fakeSourceValue(left_text, 3, 4, 0.8)} } } } },
    };
    const right_records = [_]document_mod.RecordCandidate{
        .{ .structure_index = 0, .record_index = 0, .record = .{ .fields = &.{ .{ .name = "first", .dtype = .str, .values = &.{} }, .{ .name = "last", .dtype = .str, .values = &.{fakeSourceValue(right_text, 9, 10, 0.8)} } } } },
        .{ .structure_index = 1, .record_index = 0, .record = .{ .confidence = 0.9, .anchor = fakeSourceValue(right_text, 2, 6, 0.9).source, .fields = &.{ .{ .name = "name", .dtype = .str, .values = &.{fakeSourceValue(right_text, 2, 6, 0.9)} }, .{ .name = "value", .dtype = .str, .values = &.{fakeSourceValue(right_text, 7, 8, 0.9)} } } } },
        .{ .structure_index = 1, .record_index = 1, .record = .{ .confidence = 0.85, .anchor = fakeSourceValue(right_text, 9, 10, 0.85).source, .fields = &.{ .{ .name = "name", .dtype = .str, .values = &.{fakeSourceValue(right_text, 9, 10, 0.85)} }, .{ .name = "value", .dtype = .str, .values = &.{fakeSourceValue(right_text, 7, 8, 0.85)} } } } },
    };
    var windows: [2]Window = undefined;
    var completed: usize = 0;
    defer for (windows[0..completed]) |*window| window.result.?.deinit();
    windows[0] = try fakeWindow(a, .{ .relations = &.{.{ .name = "connects", .schema_index = 0, .head = fakeSourceValue(left_text, 3, 4, 0.7), .tail = fakeSourceValue(left_text, 10, 11, 0.7), .confidence = 0.7 }} }, &.{&.{ -2, 2 }}, &.{.{ .entity_type = 0, .source = left_entity.source.?, .probability = left_entity.confidence }}, &.{left_entity}, &left_records);
    completed = 1;
    windows[1] = try fakeWindow(a, .{ .relations = &.{.{ .name = "connects", .schema_index = 0, .head = fakeSourceValue(right_text, 0, 1, 0.9), .tail = fakeSourceValue(right_text, 7, 8, 0.9), .confidence = 0.9 }} }, &.{&.{ 6, -6 }}, &.{.{ .entity_type = 0, .source = right_entity.source.?, .probability = right_entity.confidence }}, &.{right_entity}, &right_records);
    completed = 2;
    const constraints = @import("../pipelines/extraction_constraints.zig");
    var local = try constraints.solve(a, item.compiled.schema.classification_constraints, windows[0].logits, .{ .algorithm = .exact });
    defer local.deinit();
    // Local choices conflict. The final response must solve once from raw
    // aggregated logits, rather than unioning already selected labels.
    try std.testing.expectEqual(constraints.Status.optimal, local.status);
    try std.testing.expectEqual(@as(constraints.Selection, 2), local.selections[0]);
    const Cancellation = struct {
        calls: usize = 0,
        fn check(raw: ?*anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            self.calls += 1;
            if (self.calls >= 4) return error.Cancelled;
        }
    };
    var cancelled = Cancellation{};
    var options = Options{ .identity = std.mem.zeroes(artifact.Identity), .pipeline = item.options.native(.{}) };
    options.pipeline.max_output_values = if (mode == .output_limit) 10 else 11;
    options.pipeline.classification_solver.algorithm = .exact;
    if (mode == .cancelled) {
        options.control = .{ .ptr = &cancelled, .check_fn = Cancellation.check };
        options.pipeline.control = options.control;
    }
    if (mode == .exhausted) options.pipeline.classification_solver.exact_node_budget = 0;
    var output_arena = std.heap.ArenaAllocator.init(a);
    defer output_arena.deinit();
    switch (mode) {
        .output_limit => return std.testing.expectError(error.ExtractionOutputLimitExceeded, mergeAll(a, output_arena.allocator(), document, &windows, item, &config, options)),
        .cancelled => {
            try std.testing.expectError(error.Cancelled, mergeAll(a, output_arena.allocator(), document, &windows, item, &config, options));
            try std.testing.expectEqual(@as(usize, 4), cancelled.calls);
            return;
        },
        .exhausted => return std.testing.expectError(error.ClassificationSearchExhausted, mergeAll(a, output_arena.allocator(), document, &windows, item, &config, options)),
        .success => {},
    }
    const output = try mergeAll(a, output_arena.allocator(), document, &windows, item, &config, options);
    // Destroy every source owner before inspecting the assembled response.
    for (&windows) |*window| window.result.?.deinit();
    completed = 0;
    document.deinit();
    document_live = false;
    request.deinit();
    request_live = false;
    try std.testing.expectEqualStrings("symbol", output.entities[0].name);
    const entity = output.entities[0].values[0];
    try std.testing.expectEqual(@as(usize, 1), output.entities[0].values.len);
    try std.testing.expectEqualStrings("😀", entity.text);
    try std.testing.expectEqual(@as(usize, 4), entity.source.?.start);
    try std.testing.expectEqual(@as(usize, 6), entity.source.?.end);
    try std.testing.expectEqualStrings("mood", entity.attributes[0].name);
    try std.testing.expectEqualStrings("happy", entity.attributes[0].labels[0].label);
    try std.testing.expectEqualStrings("accept", output.classifications[0].labels[0].label);
    try std.testing.expectEqual(pipeline.SolverStatus.optimal, output.classification_solver.?.status);
    try std.testing.expectEqual(@as(usize, 1), output.relations.len);
    try std.testing.expectEqualStrings("X", output.relations[0].head.text);
    try std.testing.expectEqualStrings("Y", output.relations[0].tail.text);
    try std.testing.expectEqual(@as(f32, 0.9), output.relations[0].confidence);
    try std.testing.expectEqual(@as(usize, 2), output.structures.len);
    try std.testing.expectEqualStrings("summary", output.structures[0].name);
    try std.testing.expectEqual(@as(usize, 1), output.structures[0].instances.len);
    try std.testing.expectEqualStrings("Α", output.structures[0].instances[0].fields[0].values[0].text);
    try std.testing.expectEqualStrings("Z", output.structures[0].instances[0].fields[1].values[0].text);
    const records = output.structures[1].instances;
    try std.testing.expectEqual(@as(usize, 2), records.len);
    try std.testing.expectEqualStrings("😀", records[0].fields[0].values[0].text);
    try std.testing.expectEqualStrings("X", records[0].fields[1].values[0].text);
    try std.testing.expectEqual(@as(?f32, 0.8), records[0].confidence);
    try std.testing.expectEqualStrings("Z", records[1].fields[0].values[0].text);
    try std.testing.expectEqualStrings("Y", records[1].fields[1].values[0].text);
    try std.testing.expectEqual(pipeline.SolverStatus.optimal, output.record_solver.?.status);
}

test "gliner boundary long executor fake windows preserve global decisions ownership and atomic limits" {
    try built_architectures.skipUnless(.gliner);
    for ([_]FakeMergeMode{ .success, .output_limit, .cancelled, .exhausted }) |mode| try exerciseFakeMerge(std.testing.allocator, mode);
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, exerciseFakeMerge, .{FakeMergeMode.success});
}

// The current Zig arena can reject a larger speculative resize then try a
// smaller fresh node. This is a real allocator path, not a manually set denial.
test "gliner boundary long executor evidence terminal allocation preserves backing failure after speculative resize" {
    try built_architectures.skipUnless(.gliner);
    var fail = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = 1 });
    var terminal: EvidenceAllocationFailure = null;
    var budget = BoundedAllocator{ .backing = fail.allocator(), .limit = 2048, .failure_context = &terminal, .allocation_failed = observeEvidenceAllocation };
    defer std.debug.assert(budget.live == 0);
    var arena = std.heap.ArenaAllocator.init(budget.allocator());
    defer arena.deinit();
    _ = try arena.allocator().alloc(u8, 8);
    const actual: anyerror = if (arena.allocator().alloc(u8, 1024)) |_| return error.ExpectedBackingAllocationFailure else |err| err;
    try std.testing.expect(budget.denied);
    const observed = terminal orelse return error.MissingTerminalAllocationFailure;
    try std.testing.expectEqual(.backing_allocator, observed.kind);
    try std.testing.expect(observed.requested_bytes <= observed.limit_bytes - observed.live_bytes);
    try std.testing.expectEqual(error.OutOfMemory, evidenceAllocationError(terminal, actual));
    try std.testing.expectEqual(error.Cancelled, evidenceAllocationError(terminal, error.Cancelled));
}

// Inject one real backing-allocation failure inside the learned native encoder.
// A fixed whole-request byte ceiling also constrains retained decoder evidence
// and is sensitive to platform allocation layout; it cannot isolate this retry.
test "gliner boundary long executor adaptive group shrink recovers from injected encode-phase OutOfMemory" {
    try built_architectures.skipUnless(.gliner);
    const directory = @import("antfly_platform").env.getenv("ANTFLY_GLINER25_BASE_MODEL_DIR") orelse return error.SkipZigTest;
    const a = std.testing.allocator;
    const factory = @import("../architectures/session_factory.zig");
    const session = try factory.createNativeSession(a, directory);
    defer session.close();
    const identity = try factory.getGlinerBoundaryIdentity(session);
    const config = try factory.getGlinerBoundaryConfig(session);
    const path = try std.fs.path.join(a, &.{ directory, "tokenizer.json" });
    defer a.free(path);
    const tokenizer_bytes = try @import("../util/c_file.zig").readFileMax(a, path, 32 * 1024 * 1024);
    defer a.free(tokenizer_bytes);
    const tokenizer = try @import("inference_hf_tokenizer").HfTokenizer.loadFromBytes(a, tokenizer_bytes);
    defer tokenizer.tokenizer().deinitTokenizer();
    var managed = try compute_provider.acquire(session, a, null, null);
    defer managed.deinit();

    // 12 repeats of an 11-word sentence, windowed at word_words=20/overlap=2,
    // produces exactly 10 windows -- several full window_batch_size=4 groups,
    // so the retry path is exercised more than once.
    var words = std.ArrayListUnmanaged(u8).empty;
    defer words.deinit(a);
    for (0..12) |_| try words.appendSlice(a, "Alice met Bob at the Antfly office to discuss the metadata server. ");
    const raw = try std.json.Stringify.valueAlloc(a, .{
        .schema_version = @as(u32, 2),
        .model = "boundary",
        .schema = .{ .entities = &[_][]const u8{"person"}, .relations = &[_]struct { type: []const u8 }{.{ .type = "depends_on" }} },
        .inputs = &.{.{ .content = words.items }},
        .options = .{ .long_document = .{ .mode = "window", .window_words = @as(u32, 20), .overlap_words = @as(u32, 2) } },
    }, .{});
    defer a.free(raw);
    var request = try wire.parseJson(a, raw, .{});
    defer request.deinit();
    const item = &request.items[0];
    const options = Options{ .identity = identity, .pipeline = item.options.native(.{}) };

    // Unbounded control: proves 10 windows is the real shape this document
    // produces, independent of the pressure below.
    var unbounded = try execute(&managed.backend, a, &config, tokenizer.tokenizer(), item, options);
    defer unbounded.deinit();
    try std.testing.expectEqual(@as(usize, 10), unbounded.window_count);

    const Failure = struct {
        allocator: std.testing.FailingAllocator,
        armed: bool = false,
        attempts: usize = 0,
        fn observe(context: ?*anyopaque, event: observation.Event) void {
            const self: *@This() = @ptrCast(@alignCast(context.?));
            if (event != .phase) return;
            if (event.phase == .tokenizing and self.allocator.has_induced_failure)
                self.allocator.fail_index = std.math.maxInt(usize);
            if (event.phase == .execution) {
                self.attempts += 1;
                if (!self.armed) {
                    // Let the schema-pointer array allocate, then fail the
                    // encoder's first allocation. Preparation already finished.
                    self.allocator.fail_index = self.allocator.alloc_index + 1;
                    self.armed = true;
                }
            }
        }
    };
    var failure = Failure{ .allocator = std.testing.FailingAllocator.init(a, .{}) };
    var retry_options = options;
    retry_options.observer = .{ .context = &failure, .emit_fn = Failure.observe };
    var result = try execute(&managed.backend, failure.allocator.allocator(), &config, tokenizer.tokenizer(), item, retry_options);
    defer result.deinit();
    try std.testing.expect(failure.allocator.has_induced_failure);
    try std.testing.expect(failure.attempts > (unbounded.window_count + options.limits.window_batch_size - 1) / options.limits.window_batch_size);
    try std.testing.expectEqual(@as(usize, 10), result.window_count);
    try std.testing.expect(result.sample.entities.len > 0);
    var mentions: usize = 0;
    for (result.sample.entities) |group| mentions += group.values.len;
    try std.testing.expect(mentions > 0);
}

test "gliner boundary long executor adaptive group shrink strictly decreases and always reaches one" {
    try built_architectures.skipUnless(.gliner);
    // The core correctness property of the OutOfMemory retry in the group
    // execution loop: starting from any group size, repeatedly halving
    // (rounding up) strictly decreases the group and reaches exactly 1 in a
    // bounded number of steps, so a caller can never retry the identical
    // shape and can never loop indefinitely.
    for ([_]usize{ 1, 2, 3, 4, 5, 7, 16, 128, 4096 }) |start_n| {
        var n = start_n;
        var steps: usize = 0;
        while (n > 1) {
            const next = (n + 1) / 2;
            try std.testing.expect(next < n);
            n = next;
            steps += 1;
            try std.testing.expect(steps <= 64);
        }
        try std.testing.expectEqual(@as(usize, 1), n);
    }
}

test "gliner boundary long executor evidence terminal allocation retains declared memory limit" {
    try built_architectures.skipUnless(.gliner);
    var terminal: EvidenceAllocationFailure = null;
    var budget = BoundedAllocator{ .backing = std.testing.allocator, .limit = 64, .failure_context = &terminal, .allocation_failed = observeEvidenceAllocation };
    defer std.debug.assert(budget.live == 0);
    var arena = std.heap.ArenaAllocator.init(budget.allocator());
    defer arena.deinit();
    const actual: anyerror = if (arena.allocator().alloc(u8, 1024)) |_| return error.ExpectedDeclaredAllocationFailure else |err| err;
    const observed = terminal orelse return error.MissingTerminalAllocationFailure;
    try std.testing.expectEqual(.declared_limit, observed.kind);
    try std.testing.expectEqual(error.MemoryBudgetExceeded, evidenceAllocationError(terminal, actual));
    try std.testing.expectEqual(error.OutOfMemory, evidenceAllocationError(null, error.OutOfMemory));
}

const built_architectures = @import("../architectures/built.zig");
