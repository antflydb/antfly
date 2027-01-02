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

//! Backend-independent extraction score boundary. CPU and resident-device
//! implementations expose only proposal metadata and final scalar scores.
//! Encoder, boundary and candidate-state tensors stay behind callbacks.
const std = @import("std");
const Allocator = std.mem.Allocator;
const head = @import("../architectures/gliner/boundary_head.zig");
const tasks = @import("../architectures/gliner/boundary_tasks.zig");
const ops = @import("../architectures/gliner/boundary_ops.zig");
pub const Control = @import("../execution_control.zig").InferenceExecutionControl;

pub const CoreView = struct {
    text_states: []const f32,
    query_states: []const f32,
    classification_states: []const f32,
    text_lengths: []const usize,
};
pub const CandidateScoreView = struct {
    batch: usize,
    text_length: usize,
    queries: usize,
    pool: *const ops.SharedPool,
    pair_logits: []const f32,
    null_logits: ?[]const f32,
    count_log_rates: ?[]const f32,
};
pub const Storage = struct {
    allocator: Allocator,
    /// Optional provider outputs; retire their admissions before arena bytes.
    outputs: []@import("../backends/tensor.zig").Tensor = &.{},
    arena: *std.heap.ArenaAllocator,
    pub fn init(allocator: Allocator) !Storage {
        const arena = try allocator.create(std.heap.ArenaAllocator);
        arena.* = std.heap.ArenaAllocator.init(allocator);
        return .{ .allocator = allocator, .arena = arena };
    }
    pub fn alloc(self: Storage) Allocator {
        return self.arena.allocator();
    }
    pub fn deinit(self: *Storage) void {
        for (self.outputs) |*output| output.deinit();
        self.arena.deinit();
        self.allocator.destroy(self.arena);
        self.* = undefined;
    }
};
pub const ClassificationScores = struct {
    storage: Storage,
    logits: []const f32, // [B, classification_width]
    pub fn deinit(self: *ClassificationScores) void {
        self.storage.deinit();
        self.* = undefined;
    }
};
pub const ExplicitRequest = struct {
    sample_index: usize,
    query_ids: []const usize,
    capacity: usize,
    indices: []const head.SignedSpan, // [selected_queries, capacity]
    valid_mask: ?[]const bool = null,

    pub fn validate(self: ExplicitRequest, limits: anytype) !void {
        if (self.query_ids.len > limits.max_queries or self.capacity > limits.max_explicit_candidates) return error.ExtractionCandidateLimitExceeded;
        if (comptime @hasField(@TypeOf(limits), "max_explicit_elements")) {
            if (self.indices.len > limits.max_explicit_elements) return error.ExtractionCandidateLimitExceeded;
        }
        if (comptime @hasField(@TypeOf(limits), "max_intermediate_bytes")) {
            if ((std.math.mul(usize, self.indices.len, @sizeOf(head.SignedSpan)) catch return error.ExtractionCandidateLimitExceeded) > limits.max_intermediate_bytes) return error.ExtractionCandidateLimitExceeded;
        }
    }
};
pub const ExplicitScores = struct {
    storage: Storage,
    logits: []const f32,
    valid: []const bool,
    pub fn deinit(self: *ExplicitScores) void {
        self.storage.deinit();
        self.* = undefined;
    }
};
pub const RelationRequest = struct {
    sample_index: usize,
    query_pairs: []const [2]usize,
    /// Per-sample coordinates: batch_index must be zero for a valid pair.
    /// Invalid/padded values retain the existing scorer's masked semantics.
    pairs: []const tasks.RelationPair,
};
pub const RelationScores = struct {
    storage: Storage,
    logits: []const f32,
    valid: []const bool,
    pub fn deinit(self: *RelationScores) void {
        self.storage.deinit();
        self.* = undefined;
    }
};
pub const RecordFieldRoute = struct {
    query_id: usize,
    /// Ordered indices into this sample's shared pool. Preserve duplicates:
    /// latent seed identity is a (field, candidate-position) pair.
    pool_indices: []const usize,
};
pub const RecordRequest = struct {
    sample_index: usize,
    mode: tasks.RecordMode,
    anchor_field: ?usize = null,
    fields: []const RecordFieldRoute,

    /// Pure row admission. Keep these typed rejections distinct from a
    /// ResourceLimitExceeded raised later by shared device/workspace owners.
    pub fn validate(self: RecordRequest, instance_queries: usize, limits: anytype) !void {
        if (self.fields.len == 0) return error.InvalidBoundaryScorerRouting;
        if (self.fields.len > limits.max_record_fields) return error.ExtractionRecordLimitExceeded;
        var total: usize = 0;
        for (self.fields) |field| {
            if (field.pool_indices.len > limits.max_candidates_per_field) return error.ExtractionCandidateLimitExceeded;
            total = std.math.add(usize, total, field.pool_indices.len) catch return error.ExtractionCandidateLimitExceeded;
        }
        if (comptime @hasField(@TypeOf(limits), "max_record_candidates")) {
            if (total > limits.max_record_candidates) return error.ExtractionCandidateLimitExceeded;
        }
        const instances = switch (self.mode) {
            .natural => blk: {
                const anchor = self.anchor_field orelse return error.InvalidBoundaryScorerRouting;
                if (anchor >= self.fields.len) return error.InvalidBoundaryScorerRouting;
                break :blk self.fields[anchor].pool_indices.len;
            },
            .latent => total,
            .anchorless => instance_queries,
        };
        if (instances > limits.max_record_instances) return error.ExtractionRecordLimitExceeded;
        const columns = std.math.add(usize, total, self.fields.len) catch return error.ExtractionAssignmentLimitExceeded;
        const assignments = std.math.mul(usize, instances, columns) catch return error.ExtractionAssignmentLimitExceeded;
        const assignment_limit = if (comptime @hasField(@TypeOf(limits), "max_record_assignment_elements")) limits.max_record_assignment_elements else limits.math.max_intermediate_bytes / @sizeOf(f32);
        if (assignments > assignment_limit) return error.ExtractionAssignmentLimitExceeded;
        if (comptime @hasField(@TypeOf(limits), "max_record_attention_work")) {
            if (self.mode == .anchorless and (std.math.mul(usize, instances, total) catch return error.ExtractionAssignmentLimitExceeded) > limits.max_record_attention_work) return error.ExtractionAssignmentLimitExceeded;
        }
    }
};
pub const RecordScores = struct {
    storage: Storage,
    object_logits: []const f32,
    instance_seeds: []const ?tasks.RecordSeed,
    fields: []const tasks.RecordFieldResult,
    pub fn deinit(self: *RecordScores) void {
        self.storage.deinit();
        self.* = undefined;
    }
};

pub const Scorer = struct {
    context: *anyopaque,
    check_fn: *const fn (*anyopaque) anyerror!void,
    classify_fn: *const fn (*anyopaque, Allocator, tasks.Limits, ?Control) anyerror!ClassificationScores,
    explicit_fn: *const fn (*anyopaque, Allocator, ExplicitRequest, head.Limits, ?Control) anyerror!ExplicitScores,
    relations_fn: *const fn (*anyopaque, Allocator, RelationRequest, tasks.Limits, ?Control) anyerror!RelationScores,
    record_fn: *const fn (*anyopaque, Allocator, RecordRequest, tasks.Limits, ?Control) anyerror!RecordScores,
    pub fn check(self: Scorer) !void {
        try self.check_fn(self.context);
    }
    pub fn classify(self: Scorer, allocator: Allocator, limits: tasks.Limits, control: ?Control) !ClassificationScores {
        return self.classify_fn(self.context, allocator, limits, control);
    }
    pub fn explicit(self: Scorer, allocator: Allocator, request: ExplicitRequest, limits: head.Limits, control: ?Control) !ExplicitScores {
        try request.validate(limits);
        return self.explicit_fn(self.context, allocator, request, limits, control);
    }
    pub fn relations(self: Scorer, allocator: Allocator, request: RelationRequest, limits: tasks.Limits, control: ?Control) !RelationScores {
        if (request.query_pairs.len > limits.math.max_queries or request.pairs.len > limits.max_relation_pairs) return error.RelationProposalLimitExceeded;
        return self.relations_fn(self.context, allocator, request, limits, control);
    }
    pub fn record(self: Scorer, allocator: Allocator, request: RecordRequest, limits: tasks.Limits, control: ?Control) !RecordScores {
        return self.record_fn(self.context, allocator, request, limits, control);
    }
};

test "gliner microbatch record admission distinguishes row ceilings before scorer execution" {
    try built_architectures.skipUnless(.gliner);
    const DeviceLimits = @import("../architectures/gliner/boundary_tasks_device.zig").Limits;
    const fields = [_]RecordFieldRoute{.{ .query_id = 0, .pool_indices = &.{ 0, 1 } }};
    var request = RecordRequest{ .sample_index = 0, .mode = .latent, .fields = &fields };
    try request.validate(2, DeviceLimits{});
    try std.testing.expectError(error.ExtractionRecordLimitExceeded, request.validate(2, DeviceLimits{ .max_record_instances = 1 }));
    try std.testing.expectError(error.ExtractionRecordLimitExceeded, request.validate(2, DeviceLimits{ .max_record_fields = 0 }));
    try std.testing.expectError(error.ExtractionCandidateLimitExceeded, request.validate(2, DeviceLimits{ .max_candidates_per_field = 1 }));
    try std.testing.expectError(error.ExtractionCandidateLimitExceeded, request.validate(2, DeviceLimits{ .max_record_candidates = 1 }));
    try std.testing.expectError(error.ExtractionAssignmentLimitExceeded, request.validate(2, DeviceLimits{ .max_record_assignment_elements = 5 }));
    try std.testing.expectError(error.ExtractionAssignmentLimitExceeded, request.validate(2, tasks.Limits{ .math = .{ .max_intermediate_bytes = 20 } }));
    request.mode = .anchorless;
    try std.testing.expectError(error.ExtractionAssignmentLimitExceeded, request.validate(2, DeviceLimits{ .max_record_attention_work = 3 }));
    request.mode = .natural;
    try std.testing.expectError(error.InvalidBoundaryScorerRouting, request.validate(2, DeviceLimits{}));
    request.anchor_field = 0;
    try request.validate(2, DeviceLimits{});
}

test "gliner microbatch explicit admission honors tighter device-only ceilings" {
    try built_architectures.skipUnless(.gliner);
    const DeviceLimits = @import("../architectures/gliner/boundary_device_math.zig").Limits;
    const request = ExplicitRequest{ .sample_index = 0, .query_ids = &.{0}, .capacity = 2, .indices = &.{ .{ .start = 0, .end = 1 }, .{ .start = 1, .end = 2 } } };
    try request.validate(head.Limits{});
    try request.validate(DeviceLimits{});
    try std.testing.expectError(error.ExtractionCandidateLimitExceeded, request.validate(DeviceLimits{ .max_explicit_elements = 1 }));
    try std.testing.expectError(error.ExtractionCandidateLimitExceeded, request.validate(DeviceLimits{ .max_explicit_candidates = 1 }));
    try std.testing.expectError(error.ExtractionCandidateLimitExceeded, request.validate(DeviceLimits{ .max_queries = 0 }));
    try std.testing.expectError(error.ExtractionCandidateLimitExceeded, request.validate(head.Limits{ .max_intermediate_bytes = @sizeOf(head.SignedSpan) }));
}

const built_architectures = @import("../architectures/built.zig");
