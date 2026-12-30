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

//! Typed GLiNER2.5 boundary architecture contract. The encoder's relative
//! position table length and the extractor's input limit are independent.
//! Parsing this contract does not imply that a serving backend is qualified.

const std = @import("std");
const deberta = @import("deberta.zig");

pub const Architecture = enum { unknown, span, boundary };
pub const config_version: u32 = 3;
pub const architecture_version: u32 = 1;
pub const model_type = "gliner2.5";

/// Enable task advertisement only alongside a qualified boundary runtime.
/// A true value does not itself qualify any artifact: it only lets the
/// family-wide coarse checks (ModelManifest.mayLoadQualifiedGlinerBoundaryRuntime,
/// gliner_boundary_qualification.hasPublishedProfiles) return true once at
/// least one production row exists. The exact weight/sidecar identity,
/// backend and feature set are enforced against the live session; actual
/// geometry is admitted by processor/encoder/device plans before
/// any request executes. See gliner_boundary_qualification.zig's production
/// table and zig/pkg/inference/models/gliner2/GLINER25.md for the reviewed
/// artifacts this currently covers.
pub const runtime_available = true;

pub const Backbone = enum {
    base,
    small,
    multi,
    /// Any ModernBERT or mmBERT encoder, identified by its encoder config
    /// (`model_type: modernbert`) rather than by `model_name`. Its tensor
    /// inventory is derived from the config. Training only.
    modern_bert,

    pub fn modelName(self: Backbone) []const u8 {
        return switch (self) {
            .base => "microsoft/deberta-v3-base",
            .small => "microsoft/deberta-v3-xsmall",
            .multi => "microsoft/mdeberta-v3-base",
            .modern_bert => "",
        };
    }
};

pub const CandidatePool = enum { per_query, shared };
pub const ExportMode = enum { auto, streaming, vectorized };
pub const MarginalLoss = enum { bce, asymmetric_focal };
pub const LossReduction = enum { global, per_query, sum };
pub const OverlapPolicy = enum { flat, nested, longest };

/// Defaults match the pinned upstream BoundaryHeadSettings for config v3.
/// Unknown keys are rejected: a new semantic switch must not be ignored.
pub const HeadConfig = struct {
    boundary_dim: u32 = 128,
    pair_dim: u32 = 128,
    boundary_refinement_layers: u32 = 1,
    boundary_ffn_multiplier: f32 = 2.0,
    start_top_k: u32 = 16,
    end_top_k: u32 = 16,
    ends_per_start: u32 = 8,
    starts_per_end: u32 = 8,
    candidate_budget: u32 = 128,
    training_candidate_budget: u32 = 160,
    max_gold_per_query: u32 = 32,
    end_block_size: u32 = 256,
    bidirectional_proposals: bool = true,
    use_inside_evidence: bool = true,
    dropout: f32 = 0.1,
    export_mode: ExportMode = .auto,
    vectorized_pair_elements: u32 = 16_777_216,
    boundary_negative_weight: f32 = 1.0,
    boundary_marginal_loss: MarginalLoss = .bce,
    loss_reduction: LossReduction = .global,
    boundary_focal_gamma_positive: f32 = 0.0,
    boundary_focal_gamma_negative: f32 = 2.0,
    boundary_focal_clip: f32 = 0.05,
    hard_negatives_per_positive: u32 = 5,
    minimum_hard_negatives: u32 = 8,
    hard_negative_keep_all_when_absent: bool = false,
    enable_span_content: bool = false,
    content_dim: u32 = 64,
    content_soft_max_pool: bool = false,
    enable_rotary_endpoints: bool = false,
    rotary_base: f32 = 10000.0,
    boundary_attention_layers: u32 = 0,
    boundary_attention_heads: u32 = 4,
    boundary_attention_window: u32 = 0,
    query_conditioned_inside_weight: bool = false,
    endpoint_difference_features: bool = false,
    reranker_endpoint_compat: bool = true,
    multihead_pair_compat_heads: u32 = 8,
    boundary_top_k_alpha: f32 = 0.0,
    boundary_top_k_max: u32 = 128,
    boundary_top_k_bucket: u32 = 8,
    candidate_pool: CandidatePool = .per_query,
    pool_boundary_top_k: u32 = 64,
    pool_size: u32 = 384,
    min_pool_per_query: u32 = 8,
    candidate_attention_layers: u32 = 2,
    candidate_attention_heads: u32 = 4,
    query_attention_layers: u32 = 1,
    enable_abstention: bool = true,
    abstention_threshold: f32 = 0.5,
    proposal_loss_weight: f32 = 0.3,
    consistency_loss_weight: f64 = 0.1,
    rerank_listwise_weight: f32 = 0.3,
    soft_iou_aux_weight: f64 = 0.2,
    soft_iou_anneal_steps: u32 = 20_000,
    abstention_loss_weight: f32 = 0.2,
    consistency_warmup_steps: u32 = 2000,
    enable_count_head: bool = true,
    count_loss_weight: f32 = 0.2,
    adaptive_threshold: bool = false,
    overlap_policy: OverlapPolicy = .flat,
    pair_temperature: f32 = 1.0,
    relation_temperature: f32 = 1.0,
    record_temperature: f32 = 1.0,
    classification_temperature: f32 = 1.0,
    negative_query_ratio: f32 = 0.5,
    max_negative_queries_per_batch: u32 = 64,
    classification_loss_weight: f32 = 1.0,
    enable_records: bool = true,
    record_dim: u32 = 128,
    record_instance_queries: u32 = 32,
    record_anchor_proposal_threshold: f32 = 0.2,
    record_anchor_threshold: f32 = 0.5,
    record_field_threshold: f32 = 0.5,
    record_loss_weight: f32 = 1.0,
    enable_relations: bool = true,
    relation_heads_per_type: u32 = 32,
    relation_tails_per_type: u32 = 32,
    relation_pair_cap: u32 = 128,
    relation_loss_weight: f32 = 1.0,
    relation_argument_proposal_threshold: f32 = 0.0,
    directional_relation_states: bool = false,
    relation_biaffine_content: bool = false,

    pub fn validate(self: HeadConfig) !void {
        inline for (@typeInfo(HeadConfig).@"struct".field_names, @typeInfo(HeadConfig).@"struct".field_types) |reflected_name, field_type| {
            const value = @field(self, reflected_name);
            if (field_type == f32 or field_type == f64) {
                if (!std.math.isFinite(value) or value < 0) return error.InvalidGlinerBoundaryConfig;
            } else if (field_type == u32) {
                if (value > std.math.maxInt(i32)) return error.InvalidGlinerBoundaryConfig;
            }
        }
        const positive = [_]u32{
            self.boundary_dim,             self.pair_dim,                    self.start_top_k,               self.end_top_k,
            self.ends_per_start,           self.starts_per_end,              self.candidate_budget,          self.training_candidate_budget,
            self.max_gold_per_query,       self.end_block_size,              self.vectorized_pair_elements,  self.content_dim,
            self.boundary_attention_heads, self.multihead_pair_compat_heads, self.boundary_top_k_max,        self.boundary_top_k_bucket,
            self.pool_boundary_top_k,      self.pool_size,                   self.candidate_attention_heads, self.record_dim,
            self.record_instance_queries,  self.relation_heads_per_type,     self.relation_tails_per_type,   self.relation_pair_cap,
        };
        for (positive) |value| if (value == 0) return error.InvalidGlinerBoundaryConfig;
        if (self.dropout >= 1 or self.boundary_focal_clip >= 1 or
            self.abstention_threshold > 1 or self.record_anchor_proposal_threshold > 1 or
            self.record_anchor_threshold > 1 or self.record_field_threshold > 1 or
            self.relation_argument_proposal_threshold > 1 or
            self.boundary_ffn_multiplier == 0 or self.rotary_base == 0 or
            self.pair_temperature == 0 or self.relation_temperature == 0 or
            self.record_temperature == 0 or self.classification_temperature == 0)
            return error.InvalidGlinerBoundaryConfig;
        if (self.boundary_dim % self.boundary_attention_heads != 0 or
            self.pair_dim % self.candidate_attention_heads != 0 or
            self.pair_dim % self.multihead_pair_compat_heads != 0 or
            (self.enable_rotary_endpoints and (self.pair_dim % 2 != 0 or self.boundary_dim % 2 != 0)) or
            self.min_pool_per_query > self.pool_size)
            return error.InvalidGlinerBoundaryConfig;
        const ffn_dim = @as(f64, @floatFromInt(self.boundary_dim)) * self.boundary_ffn_multiplier;
        if (ffn_dim < 1 or ffn_dim > std.math.maxInt(i32)) return error.InvalidGlinerBoundaryConfig;
    }
};

/// DeBERTa-v3 is the only encoder of released GLiNER2.5 checkpoints and the
/// only one inference and export support. ModernBERT is a training-only
/// encoder for now (zig/pkg/inference/models/antenna/ANTENNA.md).
pub const EncoderFamily = enum { deberta, modern_bert };

pub const EncoderConfig = struct {
    hidden_size: u32,
    intermediate_size: u32,
    num_hidden_layers: u32,
    num_attention_heads: u32,
    vocab_size: u32,
    max_position_embeddings: u32,
    /// DeBERTa relative-position buckets; 0 for ModernBERT.
    position_buckets: u32,
    layer_norm_eps: f32,
    hidden_dropout_prob: f32,
    attention_probs_dropout_prob: f32,
    pad_token_id: u32,
    family: EncoderFamily = .deberta,
    // ModernBERT only: split-half RoPE for global and local layers, the local
    // sliding window (total width, so each side sees half), and the global
    // layer period.
    global_rope_theta: f32 = 0,
    local_rope_theta: f32 = 0,
    local_attention_window: u32 = 0,
    global_attn_every_n_layers: u32 = 0,

    pub fn toDeberta(self: EncoderConfig) deberta.Config {
        return .{
            .hidden_size = self.hidden_size,
            .intermediate_size = self.intermediate_size,
            .num_hidden_layers = self.num_hidden_layers,
            .num_attention_heads = self.num_attention_heads,
            .vocab_size = self.vocab_size,
            .max_position_embeddings = self.max_position_embeddings,
            .position_buckets = self.position_buckets,
            .layer_norm_eps = self.layer_norm_eps,
            .use_exact_gelu = true,
        };
    }
};

/// An Antenna GLiNER neck: a learned map from the trunk's final hidden states
/// into the space the boundary heads read, applied to every token before
/// routing. It lets a trunk distilled against another encoder's feature space
/// keep that encoder's heads. Declared as the top-level `antenna_neck`; only
/// ModernBERT checkpoints carry one.
pub const Neck = enum { none, linear };
pub const neck_prefix = "gliner_neck";

pub const Config = struct {
    version: u32,
    architecture_version: u32,
    max_len: u32,
    backbone: Backbone,
    head: HeadConfig,
    encoder: EncoderConfig,
    neck: Neck = .none,
};

/// Detect from executable architecture metadata, never from repository names.
pub fn detectArchitecture(allocator: std.mem.Allocator, bytes: []const u8) !Architecture {
    const parsed = std.json.parseFromSlice(std.json.Value, allocator, bytes, .{}) catch |err| {
        if (err == error.OutOfMemory) return err;
        // Unrelated upstream metadata historically remains best-effort. A
        // malformed file carrying a boundary marker must still fail closed;
        // these strings only reject metadata and never select an architecture.
        for ([_][]const u8{ "\"boundary_head\"", "\"BoundaryExtractor\"", "\"boundary\"", "\"gliner2.5\"" }) |marker| {
            if (std.mem.indexOf(u8, bytes, marker) != null) return error.InvalidGlinerBoundaryConfig;
        }
        return .unknown;
    };
    defer parsed.deinit();
    if (parsed.value != .object) return .unknown;
    return detectArchitectureObject(parsed.value.object);
}

/// Whether a span checkpoint declares the gliner2 2.x processor and marker
/// contract implemented by the schema-v2 classifier route. Other span models
/// can retain their legacy route without being guessed into this one.
pub fn declaresSpanArchitecture(allocator: std.mem.Allocator, bytes: []const u8) !bool {
    const parsed = std.json.parseFromSlice(std.json.Value, allocator, bytes, .{}) catch |err| {
        if (err == error.OutOfMemory) return err;
        return false;
    };
    defer parsed.deinit();
    if (parsed.value != .object) return false;
    const obj = parsed.value.object;
    const model_type_value = obj.get("model_type") orelse return false;
    if (model_type_value != .string or !std.mem.eql(u8, model_type_value.string, "extractor")) return false;
    const architecture = obj.get("architecture") orelse return false;
    if (architecture != .string or !std.mem.eql(u8, architecture.string, "span")) return false;
    const version = obj.get("config_version") orelse return false;
    const arch_version = obj.get("architecture_version") orelse return false;
    if (version != .integer or version.integer != config_version or
        arch_version != .integer or arch_version.integer != architecture_version) return false;
    const head = obj.get("span_head") orelse return false;
    if (head != .object) return false;
    const mode = head.object.get("span_mode") orelse return false;
    if (mode != .string or !std.mem.eql(u8, mode.string, "markerV0")) return false;
    const counting_layer = obj.get("counting_layer") orelse return false;
    return counting_layer == .string and std.mem.eql(u8, counting_layer.string, "count_lstm");
}

test "declared span architecture requires the supported marker contract" {
    try built_architectures.skipUnless(.gliner);
    const a = std.testing.allocator;
    const supported = "{\"model_type\":\"extractor\",\"architecture\":\"span\",\"config_version\":3,\"architecture_version\":1,\"counting_layer\":\"count_lstm\",\"span_head\":{\"span_mode\":\"markerV0\"}}";
    try std.testing.expect(try declaresSpanArchitecture(a, supported));
    try std.testing.expect(!try declaresSpanArchitecture(a, "{\"model_type\":\"extractor\",\"architecture\":\"span\",\"config_version\":4,\"architecture_version\":1,\"counting_layer\":\"count_lstm\",\"span_head\":{\"span_mode\":\"markerV0\"}}"));
    try std.testing.expect(!try declaresSpanArchitecture(a, "{\"model_type\":\"extractor\",\"architecture\":\"span\",\"config_version\":3,\"architecture_version\":1,\"counting_layer\":\"count_lstm\",\"span_head\":{\"span_mode\":\"other\"}}"));
    try std.testing.expect(!try declaresSpanArchitecture(a, "{\"model_type\":\"extractor\",\"architecture\":\"span\",\"config_version\":3,\"architecture_version\":1,\"counting_layer\":\"count_lstm_v2\",\"span_head\":{\"span_mode\":\"markerV0\"}}"));
    try std.testing.expect(!try declaresSpanArchitecture(a, "{\"model_type\":\"extractor\",\"architecture\":\"span\",\"config_version\":3,\"architecture_version\":1,\"span_head\":{\"span_mode\":\"markerV0\"}}"));
    try std.testing.expect(!try declaresSpanArchitecture(a, "{\"model_type\":\"extractor\"}"));
    try std.testing.expect(!try declaresSpanArchitecture(a, "not json"));
}

fn detectArchitectureObject(obj: std.json.ObjectMap) !Architecture {
    const model = obj.get("model_type");
    const is_extractor = model != null and model.? == .string and std.mem.eql(u8, model.?.string, "extractor");
    var boundary_marker = obj.contains("boundary_head") or
        (model != null and model.? == .string and std.mem.eql(u8, model.?.string, model_type));
    if (obj.get("architectures")) |architectures| {
        if (architectures == .array) for (architectures.array.items) |value| {
            if (value == .string and std.mem.eql(u8, value.string, "BoundaryExtractor")) boundary_marker = true;
        };
    }
    if (obj.get("architecture")) |value| {
        if (value == .string and std.mem.eql(u8, value.string, "boundary")) return .boundary;
        if (is_extractor or boundary_marker) {
            if (value != .string) return error.InvalidGlinerBoundaryConfig;
            if (!boundary_marker and std.mem.eql(u8, value.string, "span")) return .span;
            return error.UnsupportedGlinerArchitecture;
        }
    }
    if (boundary_marker) return error.InvalidGlinerBoundaryConfig;
    if (is_extractor) if (obj.get("config_version")) |version| {
        if (version == .integer and version.integer >= config_version) return error.InvalidGlinerBoundaryConfig;
    };
    return if (is_extractor) .span else .unknown;
}

// Config files are untrusted even before their artifact identity is checked.
// JSON parsing uses a heap stack; bound this recursive comparison separately.
const max_encoder_comparison_depth = 64;

fn sameIntegerFloat(integer: i64, float: f64) bool {
    if (!std.math.isFinite(float) or
        float < @as(f64, @floatFromInt(std.math.minInt(i64))) or
        float >= @as(f64, @floatFromInt(std.math.maxInt(i64)))) return false;
    // The round trip rejects fractions and integers rounded by f64, while
    // accepting equivalent serialization such as pooler_dropout: 0 or 0.0.
    return @as(i64, @intFromFloat(float)) == integer and @as(f64, @floatFromInt(integer)) == float;
}

fn sameJson(left: std.json.Value, right: std.json.Value, depth: usize) bool {
    if (depth > max_encoder_comparison_depth) return false;
    if (left == .integer and right == .float) return sameIntegerFloat(left.integer, right.float);
    if (left == .float and right == .integer) return sameIntegerFloat(right.integer, left.float);
    if (std.meta.activeTag(left) != std.meta.activeTag(right)) return false;
    return switch (left) {
        .null => true,
        .bool => |value| value == right.bool,
        .integer => |value| value == right.integer,
        .float => |value| value == right.float,
        .string, .number_string => |value| std.mem.eql(u8, value, if (left == .string) right.string else right.number_string),
        .array => |items| blk: {
            if (items.items.len != right.array.items.len) break :blk false;
            for (items.items, right.array.items) |a, b| if (!sameJson(a, b, depth + 1)) break :blk false;
            break :blk true;
        },
        .object => |obj| blk: {
            if (obj.count() != right.object.count()) break :blk false;
            var iterator = obj.iterator();
            while (iterator.next()) |entry| {
                const other = right.object.get(entry.key_ptr.*) orelse break :blk false;
                if (!sameJson(entry.value_ptr.*, other, depth + 1)) break :blk false;
            }
            break :blk true;
        },
    };
}

pub fn parseConfig(allocator: std.mem.Allocator, bytes: []const u8, encoder_bytes: []const u8) !Config {
    const parsed = std.json.parseFromSlice(std.json.Value, allocator, bytes, .{}) catch |err| return configError(err);
    defer parsed.deinit();
    if (parsed.value != .object) return error.InvalidGlinerBoundaryConfig;
    const obj = parsed.value.object;
    if (try detectArchitectureObject(obj) != .boundary) return error.UnsupportedGlinerArchitecture;
    const kind = obj.get("model_type") orelse return error.InvalidGlinerBoundaryConfig;
    if (kind != .string) return error.InvalidGlinerBoundaryConfig;
    const transformers_wrapper = std.mem.eql(u8, kind.string, "gliner2");
    if (!transformers_wrapper and !std.mem.eql(u8, kind.string, "extractor"))
        return error.UnsupportedGlinerBoundaryConfiguration;
    if (transformers_wrapper) {
        const architectures = obj.get("architectures") orelse return error.InvalidGlinerBoundaryConfig;
        if (architectures != .array or architectures.array.items.len != 1 or
            architectures.array.items[0] != .string or
            !std.mem.eql(u8, architectures.array.items[0].string, "Gliner2ForSchemaExtraction"))
            return error.UnsupportedGlinerBoundaryConfiguration;
        if (!obj.contains("encoder_config")) return error.InvalidGlinerBoundaryConfig;
    }
    // Two declarations must describe the same encoder, including fields that
    // this runtime does not consume. Object key order is immaterial.
    if (obj.get("encoder_config")) |inline_encoder| {
        if (inline_encoder != .object) return error.InvalidGlinerBoundaryConfig;
        const sidecar = std.json.parseFromSlice(std.json.Value, allocator, encoder_bytes, .{}) catch |err| return configError(err);
        defer sidecar.deinit();
        if (!sameJson(inline_encoder, sidecar.value, 0)) return error.UnsupportedGlinerBoundaryEncoder;
    }
    try requireString(obj, "token_pooling", "first");
    const version = try requiredU32(obj, "config_version", false);
    const arch_version = try requiredU32(obj, "architecture_version", false);
    if (version != config_version or arch_version != architecture_version) return error.UnsupportedGlinerBoundaryVersion;
    // The nested encoder config is the executable contract. `model_name` is
    // retained as provenance only; aliases and repository renames must not
    // select a geometry or runtime implementation.
    const modern_encoder = try encoderIsModernBert(allocator, encoder_bytes);
    const unlimited = modern_encoder and if (obj.get("max_len")) |value| value == .null else false;
    const max_len = if (unlimited) 0 else try requiredU32(obj, "max_len", false);
    const model_name = obj.get("model_name") orelse return error.InvalidGlinerBoundaryConfig;
    if (model_name != .string) return error.InvalidGlinerBoundaryConfig;
    const deberta_encoder: ?EncoderConfig = if (modern_encoder) null else try parseEncoderConfig(allocator, encoder_bytes);
    const backbone: Backbone = if (modern_encoder) .modern_bert else try releasedDebertaBackbone(deberta_encoder.?);
    const head_value = obj.get("boundary_head") orelse return error.InvalidGlinerBoundaryConfig;
    if (head_value != .object) return error.InvalidGlinerBoundaryConfig;
    const head = try parseHeadConfig(head_value.object);
    try head.validate();
    const encoder = if (modern_encoder) try parseModernBertEncoderConfig(allocator, encoder_bytes) else deberta_encoder.?;
    const neck: Neck = if (obj.get("antenna_neck")) |value| switch (value) {
        .null => .none,
        .string => |name| std.meta.stringToEnum(Neck, name) orelse return error.UnsupportedGlinerBoundaryConfiguration,
        else => return error.InvalidGlinerBoundaryConfig,
    } else .none;
    if (neck != .none and !modern_encoder) return error.UnsupportedGlinerBoundaryConfiguration;
    // Without a word limit, the encoder's position limit bounds the words.
    return .{ .version = version, .architecture_version = arch_version, .max_len = if (unlimited) encoder.max_position_embeddings else max_len, .backbone = backbone, .head = head, .encoder = encoder, .neck = neck };
}

pub fn parseHeadConfig(obj: std.json.ObjectMap) !HeadConfig {
    var head = HeadConfig{};
    var iterator = obj.iterator();
    while (iterator.next()) |entry| {
        var known = false;
        inline for (comptime std.meta.fieldNames(HeadConfig)) |reflected_name| {
            if (std.mem.eql(u8, entry.key_ptr.*, reflected_name)) known = true;
        }
        if (!known) return error.UnsupportedGlinerBoundaryConfiguration;
    }
    inline for (@typeInfo(HeadConfig).@"struct".field_names, @typeInfo(HeadConfig).@"struct".field_types) |reflected_name, field_type| {
        if (obj.get(reflected_name)) |value| {
            if (field_type == u32) {
                @field(head, reflected_name) = try requiredU32(obj, reflected_name, true);
            } else if (field_type == f32 or field_type == f64) {
                @field(head, reflected_name) = try requiredFloat(field_type, obj, reflected_name);
            } else if (field_type == bool) {
                if (value != .bool) return error.InvalidGlinerBoundaryConfig;
                @field(head, reflected_name) = value.bool;
            } else {
                if (value != .string) return error.InvalidGlinerBoundaryConfig;
                @field(head, reflected_name) = std.meta.stringToEnum(field_type, value.string) orelse
                    return error.UnsupportedGlinerBoundaryConfiguration;
            }
        }
    }
    try head.validate();
    return head;
}

fn parseEncoderConfig(allocator: std.mem.Allocator, bytes: []const u8) !EncoderConfig {
    const parsed = std.json.parseFromSlice(std.json.Value, allocator, bytes, .{}) catch |err| return configError(err);
    defer parsed.deinit();
    if (parsed.value != .object) return error.InvalidGlinerBoundaryConfig;
    const obj = parsed.value.object;
    try requireString(obj, "model_type", "deberta-v2");
    try requireString(obj, "hidden_act", "gelu");
    try requireString(obj, "norm_rel_ebd", "layer_norm");
    try requireBool(obj, "relative_attention", true);
    try requireBool(obj, "share_att_key", true);
    try requireBool(obj, "position_biased_input", false);
    const relative_positions = obj.get("max_relative_positions") orelse return error.InvalidGlinerBoundaryConfig;
    if (relative_positions != .integer or relative_positions.integer != -1) return error.UnsupportedGlinerBoundaryEncoder;
    if (try requiredU32(obj, "type_vocab_size", true) != 0) return error.UnsupportedGlinerBoundaryEncoder;
    const pos_att_type = obj.get("pos_att_type") orelse return error.InvalidGlinerBoundaryConfig;
    if (pos_att_type != .array or pos_att_type.array.items.len != 2) return error.UnsupportedGlinerBoundaryEncoder;
    var has_p2c = false;
    var has_c2p = false;
    for (pos_att_type.array.items) |value| {
        if (value != .string) return error.InvalidGlinerBoundaryConfig;
        if (std.mem.eql(u8, value.string, "p2c")) has_p2c = true;
        if (std.mem.eql(u8, value.string, "c2p")) has_c2p = true;
    }
    if (!has_p2c or !has_c2p) return error.UnsupportedGlinerBoundaryEncoder;
    const result = EncoderConfig{
        .hidden_size = try requiredU32(obj, "hidden_size", false),
        .intermediate_size = try requiredU32(obj, "intermediate_size", false),
        .num_hidden_layers = try requiredU32(obj, "num_hidden_layers", false),
        .num_attention_heads = try requiredU32(obj, "num_attention_heads", false),
        .vocab_size = try requiredU32(obj, "vocab_size", false),
        .max_position_embeddings = try requiredU32(obj, "max_position_embeddings", false),
        .position_buckets = try requiredU32(obj, "position_buckets", false),
        .layer_norm_eps = try requiredF32(obj, "layer_norm_eps"),
        .hidden_dropout_prob = try requiredF32(obj, "hidden_dropout_prob"),
        .attention_probs_dropout_prob = try requiredF32(obj, "attention_probs_dropout_prob"),
        .pad_token_id = try requiredU32(obj, "pad_token_id", true),
    };
    if (result.hidden_size % result.num_attention_heads != 0 or result.pad_token_id >= result.vocab_size or
        result.layer_norm_eps <= 0 or result.hidden_dropout_prob >= 1 or result.attention_probs_dropout_prob >= 1)
        return error.InvalidGlinerBoundaryConfig;
    return result;
}

fn releasedDebertaBackbone(encoder: EncoderConfig) !Backbone {
    if (encoder.num_hidden_layers != 12 or encoder.max_position_embeddings != 512 or encoder.position_buckets != 256)
        return error.UnsupportedGlinerBoundaryEncoder;
    if (encoder.hidden_size == 384 and encoder.intermediate_size == 1536 and
        encoder.num_attention_heads == 6 and encoder.vocab_size == 128011)
        return .small;
    if (encoder.hidden_size == 768 and encoder.intermediate_size == 3072 and encoder.num_attention_heads == 12) {
        if (encoder.vocab_size == 128011) return .base;
        if (encoder.vocab_size == 250112) return .multi;
    }
    return error.UnsupportedGlinerBoundaryEncoder;
}

fn encoderIsModernBert(allocator: std.mem.Allocator, bytes: []const u8) !bool {
    const parsed = std.json.parseFromSlice(std.json.Value, allocator, bytes, .{}) catch |err| return configError(err);
    defer parsed.deinit();
    if (parsed.value != .object) return error.InvalidGlinerBoundaryConfig;
    const value = parsed.value.object.get("model_type") orelse return error.InvalidGlinerBoundaryConfig;
    return value == .string and std.mem.eql(u8, value.string, "modernbert");
}

/// Hugging Face ModernBERT (and mmBERT) encoder config. Only the bias-free,
/// exact-GELU, dropout-free layout the training trunk implements is accepted.
fn parseModernBertEncoderConfig(allocator: std.mem.Allocator, bytes: []const u8) !EncoderConfig {
    const parsed = std.json.parseFromSlice(std.json.Value, allocator, bytes, .{}) catch |err| return configError(err);
    defer parsed.deinit();
    if (parsed.value != .object) return error.InvalidGlinerBoundaryConfig;
    const obj = parsed.value.object;
    try requireString(obj, "model_type", "modernbert");
    try requireString(obj, "hidden_activation", "gelu");
    inline for (.{ "norm_bias", "attention_bias", "mlp_bias" }) |name| try requireBool(obj, name, false);
    inline for (.{ "attention_dropout", "embedding_dropout", "mlp_dropout" }) |name|
        if (try requiredF32(obj, name) != 0) return error.UnsupportedGlinerBoundaryEncoder;
    // RoPE scaling would change the rotation the trunk applies.
    if (obj.get("rope_scaling")) |value| if (value != .null) return error.UnsupportedGlinerBoundaryEncoder;
    const result = EncoderConfig{
        .hidden_size = try requiredU32(obj, "hidden_size", false),
        .intermediate_size = try requiredU32(obj, "intermediate_size", false),
        .num_hidden_layers = try requiredU32(obj, "num_hidden_layers", false),
        .num_attention_heads = try requiredU32(obj, "num_attention_heads", false),
        .vocab_size = try requiredU32(obj, "vocab_size", false),
        .max_position_embeddings = try requiredU32(obj, "max_position_embeddings", false),
        .position_buckets = 0,
        .layer_norm_eps = try requiredF32(obj, "norm_eps"),
        .hidden_dropout_prob = 0,
        .attention_probs_dropout_prob = 0,
        .pad_token_id = try requiredU32(obj, "pad_token_id", true),
        .family = .modern_bert,
        .global_rope_theta = try requiredF32(obj, "global_rope_theta"),
        .local_rope_theta = try requiredF32(obj, "local_rope_theta"),
        .local_attention_window = try requiredU32(obj, "local_attention", false),
        .global_attn_every_n_layers = try requiredU32(obj, "global_attn_every_n_layers", false),
    };
    if (result.hidden_size % result.num_attention_heads != 0 or (result.hidden_size / result.num_attention_heads) % 2 != 0 or
        result.pad_token_id >= result.vocab_size or result.layer_norm_eps <= 0 or result.global_rope_theta <= 0 or result.local_rope_theta <= 0)
        return error.InvalidGlinerBoundaryConfig;
    return result;
}

fn requiredU32(obj: std.json.ObjectMap, name: []const u8, allow_zero: bool) !u32 {
    const value = obj.get(name) orelse return error.InvalidGlinerBoundaryConfig;
    if (value != .integer or value.integer < 0) return error.InvalidGlinerBoundaryConfig;
    const result = std.math.cast(u32, value.integer) orelse return error.InvalidGlinerBoundaryConfig;
    if ((!allow_zero and result == 0) or result > std.math.maxInt(i32)) return error.InvalidGlinerBoundaryConfig;
    return result;
}

fn requiredF32(obj: std.json.ObjectMap, name: []const u8) !f32 {
    return requiredFloat(f32, obj, name);
}
fn requiredFloat(comptime Float: type, obj: std.json.ObjectMap, name: []const u8) !Float {
    const value = obj.get(name) orelse return error.InvalidGlinerBoundaryConfig;
    const result: Float = switch (value) {
        .integer => @floatFromInt(value.integer),
        .float => @floatCast(value.float),
        else => return error.InvalidGlinerBoundaryConfig,
    };
    if (!std.math.isFinite(result) or result < 0) return error.InvalidGlinerBoundaryConfig;
    return result;
}

fn requireString(obj: std.json.ObjectMap, name: []const u8, expected: []const u8) !void {
    const value = obj.get(name) orelse return error.InvalidGlinerBoundaryConfig;
    if (value != .string) return error.InvalidGlinerBoundaryConfig;
    if (!std.mem.eql(u8, value.string, expected)) return error.UnsupportedGlinerBoundaryConfiguration;
}

fn requireBool(obj: std.json.ObjectMap, name: []const u8, expected: bool) !void {
    const value = obj.get(name) orelse return error.InvalidGlinerBoundaryConfig;
    if (value != .bool) return error.InvalidGlinerBoundaryConfig;
    if (value.bool != expected) return error.UnsupportedGlinerBoundaryEncoder;
}

fn configError(err: anyerror) anyerror {
    return if (err == error.OutOfMemory) err else error.InvalidGlinerBoundaryConfig;
}

fn loadFixture(allocator: std.mem.Allocator, backbone: Backbone, name: []const u8) ![]u8 {
    const c_file = @import("../util/c_file.zig");
    for ([_][]const u8{ "", "pkg/inference/", "zig/pkg/inference/" }) |prefix| {
        const path = try std.fmt.allocPrint(allocator, "{s}testdata/gliner25/models/{s}/{s}", .{ prefix, @tagName(backbone), name });
        defer allocator.free(path);
        const bytes = c_file.readFile(allocator, path) catch |err| switch (err) {
            error.FileNotFound => continue,
            else => return err,
        };
        return bytes;
    }
    return error.FileNotFound;
}

test "gliner boundary parses the three pinned release configurations" {
    try built_architectures.skipUnless(.gliner);
    const fixtures = .{
        .{ Backbone.base, @as(u32, 768), @as(u32, 128011) },
        .{ Backbone.small, @as(u32, 384), @as(u32, 128011) },
        .{ Backbone.multi, @as(u32, 768), @as(u32, 250112) },
    };
    inline for (fixtures) |fixture| {
        const bytes = try loadFixture(std.testing.allocator, fixture[0], "config.json");
        defer std.testing.allocator.free(bytes);
        const encoder_bytes = try loadFixture(std.testing.allocator, fixture[0], "encoder_config.json");
        defer std.testing.allocator.free(encoder_bytes);
        const config = try parseConfig(std.testing.allocator, bytes, encoder_bytes);
        try std.testing.expectEqual(fixture[0], config.backbone);
        try std.testing.expectEqual(fixture[1], config.encoder.hidden_size);
        try std.testing.expectEqual(fixture[2], config.encoder.vocab_size);
        try std.testing.expectEqual(@as(u32, 4096), config.max_len);
        try std.testing.expectEqual(@as(u32, 512), config.encoder.max_position_embeddings);
        try std.testing.expect(config.encoder.toDeberta().use_exact_gelu);
        try std.testing.expectEqual(CandidatePool.shared, config.head.candidate_pool);
        try std.testing.expectEqual(@as(u32, 192), config.head.pool_size);
        try std.testing.expect(config.head.enable_records and config.head.enable_relations);
    }
}

test "gliner boundary derives released backbone from encoder geometry rather than model name" {
    try built_architectures.skipUnless(.gliner);
    const a = std.testing.allocator;
    const multi_config = try loadFixture(a, .multi, "config.json");
    defer a.free(multi_config);
    const multi_encoder = try loadFixture(a, .multi, "encoder_config.json");
    defer a.free(multi_encoder);
    const renamed = try std.mem.replaceOwned(u8, a, multi_config, "microsoft/mdeberta-v3-base", "publisher/renamed-multilingual-encoder");
    defer a.free(renamed);
    const config = try parseConfig(a, renamed, multi_encoder);
    try std.testing.expectEqual(Backbone.multi, config.backbone);
    try std.testing.expectEqual(@as(u32, 250112), config.encoder.vocab_size);
}

test "gliner boundary rejects malformed values versions and unknown architecture switches" {
    try built_architectures.skipUnless(.gliner);
    const base_config = try loadFixture(std.testing.allocator, .base, "config.json");
    defer std.testing.allocator.free(base_config);
    const base_encoder = try loadFixture(std.testing.allocator, .base, "encoder_config.json");
    defer std.testing.allocator.free(base_encoder);
    const replacements = .{
        .{ "\"config_version\": 3", "\"config_version\": 4", error.UnsupportedGlinerBoundaryVersion },
        .{ "\"architecture_version\": 1", "\"architecture_version\": 2", error.UnsupportedGlinerBoundaryVersion },
        .{ "\"max_len\": 4096", "\"max_len\": -1", error.InvalidGlinerBoundaryConfig },
        .{ "\"max_len\": 4096", "\"max_len\": 4294967296", error.InvalidGlinerBoundaryConfig },
        .{ "\"candidate_budget\": 192", "\"candidate_budget\": 0", error.InvalidGlinerBoundaryConfig },
        .{ "\"candidate_budget\": 192", "\"candidate_budget\": -1", error.InvalidGlinerBoundaryConfig },
        .{ "\"dropout\": 0.1", "\"dropout\": 1.0", error.InvalidGlinerBoundaryConfig },
        .{ "\"pair_temperature\": 1.0", "\"pair_temperature\": 0.0", error.InvalidGlinerBoundaryConfig },
        .{ "\"enable_records\": true", "\"enable_records\": 1", error.InvalidGlinerBoundaryConfig },
        .{ "\"content_dim\": 64", "\"future_content_dim\": 64", error.UnsupportedGlinerBoundaryConfiguration },
        .{ "\"candidate_budget\": 192", "\"candidate_budget\": 4294967296", error.InvalidGlinerBoundaryConfig },
        .{ "\"candidate_budget\": 192", "\"candidate_budget\": 192.5", error.InvalidGlinerBoundaryConfig },
        .{ "\"candidate_pool\": \"shared\"", "\"candidate_pool\": \"future\"", error.UnsupportedGlinerBoundaryConfiguration },
    };
    inline for (replacements) |replacement| {
        const bytes = try std.mem.replaceOwned(u8, std.testing.allocator, base_config, replacement[0], replacement[1]);
        defer std.testing.allocator.free(bytes);
        try std.testing.expectError(replacement[2], parseConfig(std.testing.allocator, bytes, base_encoder));
    }
    try std.testing.expectEqual(Architecture.span, try detectArchitecture(std.testing.allocator, "{\"model_type\":\"extractor\"}"));
    try std.testing.expectEqual(Architecture.unknown, try detectArchitecture(std.testing.allocator, "{\"model_type\":\"bert\"}"));
    try std.testing.expectError(error.InvalidGlinerBoundaryConfig, detectArchitecture(std.testing.allocator, "{\"boundary_head\":{}}"));
    try std.testing.expectError(error.UnsupportedGlinerArchitecture, detectArchitecture(std.testing.allocator, "{\"model_type\":\"extractor\",\"architecture\":\"future\"}"));
    try std.testing.expectError(error.InvalidGlinerBoundaryConfig, detectArchitecture(std.testing.allocator, "{\"architecture\":\"boundary\","));
    try std.testing.expectError(error.InvalidGlinerBoundaryConfig, parseConfig(std.testing.allocator, base_config, "[]"));
}

test "gliner boundary parsing propagates and cleans up every allocation failure" {
    try built_architectures.skipUnless(.gliner);
    const base_config = try loadFixture(std.testing.allocator, .base, "config.json");
    defer std.testing.allocator.free(base_config);
    const base_encoder = try loadFixture(std.testing.allocator, .base, "encoder_config.json");
    defer std.testing.allocator.free(base_encoder);
    const Check = struct {
        fn run(allocator: std.mem.Allocator, bytes: []const u8, encoder_bytes: []const u8) !void {
            const config = try parseConfig(allocator, bytes, encoder_bytes);
            try std.testing.expectEqual(@as(u32, 768), config.encoder.hidden_size);
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Check.run, .{ base_config, base_encoder });
}

test "gliner boundary encoder rejects negative overflowing and incompatible dimensions" {
    try built_architectures.skipUnless(.gliner);
    const base_config = try loadFixture(std.testing.allocator, .base, "config.json");
    defer std.testing.allocator.free(base_config);
    const base_encoder = try loadFixture(std.testing.allocator, .base, "encoder_config.json");
    defer std.testing.allocator.free(base_encoder);
    const replacements = .{
        .{ "\"hidden_size\": 768", "\"hidden_size\": -1", error.InvalidGlinerBoundaryConfig },
        .{ "\"vocab_size\": 128011", "\"vocab_size\": 4294967296", error.InvalidGlinerBoundaryConfig },
        .{ "\"num_attention_heads\": 12", "\"num_attention_heads\": 0", error.InvalidGlinerBoundaryConfig },
        .{ "\"hidden_size\": 768", "\"hidden_size\": 576", error.UnsupportedGlinerBoundaryEncoder },
        .{ "\"share_att_key\": true", "\"share_att_key\": false", error.UnsupportedGlinerBoundaryEncoder },
        .{ "\"hidden_dropout_prob\": 0.1", "\"hidden_dropout_prob\": 1.0", error.InvalidGlinerBoundaryConfig },
    };
    inline for (replacements) |replacement| {
        try std.testing.expect(std.mem.indexOf(u8, base_encoder, replacement[0]) != null);
        const bytes = try std.mem.replaceOwned(u8, std.testing.allocator, base_encoder, replacement[0], replacement[1]);
        defer std.testing.allocator.free(bytes);
        try std.testing.expectError(replacement[2], parseConfig(std.testing.allocator, base_config, bytes));
    }
}

test "gliner boundary retains precise consistency weight and rejects nonfinite doubles" {
    try built_architectures.skipUnless(.gliner);
    const parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, "{\"consistency_loss_weight\":0.100000000123}", .{});
    defer parsed.deinit();
    var head = try parseHeadConfig(parsed.value.object);
    try std.testing.expectEqual(@as(f64, 0.100000000123), head.consistency_loss_weight);
    try std.testing.expect(head.consistency_loss_weight != @as(f64, @as(f32, @floatCast(head.consistency_loss_weight))));
    head.consistency_loss_weight = std.math.nan(f64);
    try std.testing.expectError(error.InvalidGlinerBoundaryConfig, head.validate());
}

const modern_encoder_json =
    \\{"attention_bias":false,"attention_dropout":0.0,"embedding_dropout":0.0,"global_attn_every_n_layers":2,"global_rope_theta":160000.0,"hidden_activation":"gelu","hidden_size":32,"intermediate_size":48,"local_attention":8,"local_rope_theta":10000.0,"max_position_embeddings":512,"mlp_bias":false,"mlp_dropout":0.0,"model_type":"modernbert","norm_bias":false,"norm_eps":1e-05,"num_attention_heads":4,"num_hidden_layers":3,"pad_token_id":0,"vocab_size":394}
;

/// The published base config with a free-text model name and `max_len: null`,
/// as upstream saves a boundary extractor built on a non-DeBERTa encoder.
fn modernConfigBytes(a: std.mem.Allocator) ![]u8 {
    const base = try loadFixture(a, .base, "config.json");
    defer a.free(base);
    const renamed = try std.mem.replaceOwned(u8, a, base, "\"microsoft/deberta-v3-base\"", "\"tiny-modernbert-fixture\"");
    defer a.free(renamed);
    return std.mem.replaceOwned(u8, a, renamed, "\"max_len\": 4096", "\"max_len\": null");
}

test "gliner boundary parses a ModernBERT encoder from its own config and bounds words by its positions" {
    try built_architectures.skipUnless(.gliner);
    const a = std.testing.allocator;
    const bytes = try modernConfigBytes(a);
    defer a.free(bytes);
    try std.testing.expect(std.mem.indexOf(u8, bytes, "\"max_len\": null") != null);
    const config = try parseConfig(a, bytes, modern_encoder_json);
    try std.testing.expectEqual(Backbone.modern_bert, config.backbone);
    try std.testing.expectEqual(EncoderFamily.modern_bert, config.encoder.family);
    try std.testing.expectEqual(@as(u32, 512), config.max_len);
    try std.testing.expectEqual(@as(u32, 0), config.encoder.position_buckets);
    try std.testing.expectEqual(@as(u32, 8), config.encoder.local_attention_window);
    try std.testing.expectEqual(@as(u32, 2), config.encoder.global_attn_every_n_layers);
    try std.testing.expectEqual(@as(f32, 160000), config.encoder.global_rope_theta);
    try std.testing.expectEqual(@as(f32, 1e-5), config.encoder.layer_norm_eps);
    // A DeBERTa encoder still needs a numeric word limit and a published name.
    const base_encoder = try loadFixture(a, .base, "encoder_config.json");
    defer a.free(base_encoder);
    try std.testing.expectError(error.InvalidGlinerBoundaryConfig, parseConfig(a, bytes, base_encoder));
    for ([_][2][]const u8{
        .{ "\"mlp_dropout\":0.0", "\"mlp_dropout\":0.1" },
        .{ "\"norm_bias\":false", "\"norm_bias\":true" },
        .{ "\"hidden_activation\":\"gelu\"", "\"hidden_activation\":\"gelu_new\"" },
        .{ "\"num_attention_heads\":4", "\"num_attention_heads\":32" }, // head_dim 1 is odd
        .{ "\"max_position_embeddings\":512", "\"max_position_embeddings\":512,\"rope_scaling\":{\"type\":\"linear\"}" },
    }) |change| {
        errdefer std.debug.print("ModernBERT encoder change: {s}\n", .{change[1]});
        const encoder = try std.mem.replaceOwned(u8, a, modern_encoder_json, change[0], change[1]);
        defer a.free(encoder);
        try std.testing.expect(!std.mem.eql(u8, encoder, modern_encoder_json));
        if (parseConfig(a, bytes, encoder)) |_| return error.TestExpectedError else |_| {}
    }
}

test "gliner boundary reads an Antenna neck only on a ModernBERT checkpoint" {
    try built_architectures.skipUnless(.gliner);
    const a = std.testing.allocator;
    const bytes = try modernConfigBytes(a);
    defer a.free(bytes);
    try std.testing.expectEqual(Neck.none, (try parseConfig(a, bytes, modern_encoder_json)).neck);
    for ([_]struct { []const u8, ?Neck }{
        .{ "\"antenna_neck\": \"linear\"", .linear },
        .{ "\"antenna_neck\": null", .none },
        .{ "\"antenna_neck\": \"mlp\"", null },
        .{ "\"antenna_neck\": true", null },
    }) |case| {
        const replacement = try std.fmt.allocPrint(a, "\"max_len\": null, {s}", .{case[0]});
        defer a.free(replacement);
        const necked = try std.mem.replaceOwned(u8, a, bytes, "\"max_len\": null", replacement);
        defer a.free(necked);
        if (case[1]) |want| {
            try std.testing.expectEqual(want, (try parseConfig(a, necked, modern_encoder_json)).neck);
        } else if (parseConfig(a, necked, modern_encoder_json)) |_| return error.TestExpectedError else |_| {}
    }
    // Published DeBERTa checkpoints never carry a neck.
    const base_config = try loadFixture(a, .base, "config.json");
    defer a.free(base_config);
    const base_encoder = try loadFixture(a, .base, "encoder_config.json");
    defer a.free(base_encoder);
    const necked_base = try std.mem.replaceOwned(u8, a, base_config, "\"max_len\":", "\"antenna_neck\": \"linear\", \"max_len\":");
    defer a.free(necked_base);
    try std.testing.expect(!std.mem.eql(u8, necked_base, base_config));
    try std.testing.expectError(error.UnsupportedGlinerBoundaryConfiguration, parseConfig(a, necked_base, base_encoder));
}

test "gliner boundary Transformers wrapper preserves the pinned executable contract" {
    try built_architectures.skipUnless(.gliner);
    const a = std.testing.allocator;
    const legacy = try loadFixture(a, .base, "config.json");
    defer a.free(legacy);
    const wrapper = try loadFixture(a, .base, "config_transformers.json");
    defer a.free(wrapper);
    const encoder = try loadFixture(a, .base, "encoder_config.json");
    defer a.free(encoder);
    try std.testing.expectEqualDeep(try parseConfig(a, legacy, encoder), try parseConfig(a, wrapper, encoder));
    // Sidecar serialization and object insertion order do not change semantics.
    var reordered = try std.json.parseFromSlice(std.json.Value, a, encoder, .{});
    defer reordered.deinit();
    const hidden_size = reordered.value.object.fetchSwapRemove("hidden_size").?;
    try reordered.value.object.put(reordered.arena.allocator(), "hidden_size", hidden_size.value);
    const reordered_bytes = try std.json.Stringify.valueAlloc(a, reordered.value, .{});
    defer a.free(reordered_bytes);
    try std.testing.expectEqualDeep(try parseConfig(a, wrapper, encoder), try parseConfig(a, wrapper, reordered_bytes));
    const replacements = .{
        .{ "\"hidden_size\": 768", "\"hidden_size\": 1024", error.UnsupportedGlinerBoundaryEncoder },
        .{ "\"legacy\": true", "\"legacy\": false", error.UnsupportedGlinerBoundaryEncoder },
        .{ "\"encoder_config\": {", "\"other_encoder_config\": {", error.InvalidGlinerBoundaryConfig },
        .{ "Gliner2ForSchemaExtraction", "FutureExtractor", error.UnsupportedGlinerBoundaryConfiguration },
        .{ "\"model_type\": \"gliner2\"", "\"model_type\": \"future\"", error.UnsupportedGlinerBoundaryConfiguration },
    };
    inline for (replacements) |replacement| {
        const bytes = try std.mem.replaceOwned(u8, a, wrapper, replacement[0], replacement[1]);
        defer a.free(bytes);
        try std.testing.expectError(replacement[2], parseConfig(a, bytes, encoder));
    }
    try @import("antfly_platform").allocator.checkAllAllocationFailures(a, struct {
        fn run(allocator: std.mem.Allocator, bytes: []const u8, encoder_bytes: []const u8) !void {
            _ = try parseConfig(allocator, bytes, encoder_bytes);
        }
    }.run, .{ wrapper, encoder });
}

test "gliner boundary Transformers wrapper rejects deeply nested encoder metadata" {
    try built_architectures.skipUnless(.gliner);
    const a = std.testing.allocator;
    const wrapper = try loadFixture(a, .base, "config_transformers.json");
    defer a.free(wrapper);
    const encoder = try loadFixture(a, .base, "encoder_config.json");
    defer a.free(encoder);
    // Both declarations are valid and identical, and fit well below the
    // one-MiB sidecar limit. Their depth must not exhaust the process stack.
    const depth = 20000;
    const nested = try a.alloc(u8, 2 * depth + 1);
    defer a.free(nested);
    @memset(nested[0..depth], '[');
    nested[depth] = '0';
    @memset(nested[depth + 1 ..], ']');
    const field = try std.fmt.allocPrint(a, "\"encoder_config\": {{\"extra\":{s},", .{nested});
    defer a.free(field);
    const with_inline = try std.mem.replaceOwned(u8, a, wrapper, "\"encoder_config\": {", field);
    defer a.free(with_inline);
    const with_sidecar = try std.fmt.allocPrint(a, "{{\"extra\":{s},{s}", .{ nested, encoder[1..] });
    defer a.free(with_sidecar);
    try std.testing.expectError(error.UnsupportedGlinerBoundaryEncoder, parseConfig(a, with_inline, with_sidecar));
}

test "gliner boundary encoder comparison preserves numeric values across JSON serialization" {
    try built_architectures.skipUnless(.gliner);
    try std.testing.expect(sameJson(.{ .integer = 0 }, .{ .float = 0.0 }, 0));
    try std.testing.expect(sameJson(.{ .float = 0.0 }, .{ .integer = 0 }, 0));
    try std.testing.expect(!sameJson(.{ .integer = 0 }, .{ .float = 0.5 }, 0));
    try std.testing.expect(!sameJson(.{ .integer = 9007199254740993 }, .{ .float = 9007199254740992.0 }, 0));
    try std.testing.expect(!sameJson(.{ .integer = std.math.maxInt(i64) }, .{ .float = 9223372036854775808.0 }, 0));
}

const built_architectures = @import("../architectures/built.zig");
