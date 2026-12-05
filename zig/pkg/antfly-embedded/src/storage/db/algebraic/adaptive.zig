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
const Allocator = std.mem.Allocator;
const ir = @import("ir.zig");
const token = @import("token.zig");
const policy_hooks = @import("../../../policy/hooks.zig");

pub const Lifecycle = enum {
    observing,
    recommended,
    backfilling,
    ready,
    stale,
    rebuild_required,
    dematerialize_recommended,
};

pub const Policy = struct {
    observe: bool = true,
    lazy_materialization: bool = false,
    dematerialization: bool = false,
    min_observations: u64 = 3,
    max_auto_materializations_per_index: u64 = 32,
    max_backfill_rows_per_tick: u64 = 10_000,
    min_estimated_scan_rows_saved: u64 = 1_000,
    dematerialize_after_observation_misses: u64 = 3,
    observation_decay_after_misses: u64 = 0,
    observation_decay_retain_percent: u8 = 50,
    path_profile_history_retention: u64 = 64,
};

pub const Observation = struct {
    shape: []u8,
    count: u64 = 0,
    last_reason: []u8,
    recommendation: ?[]u8 = null,
    lifecycle: Lifecycle = .observing,

    pub fn deinit(self: *Observation, alloc: Allocator) void {
        alloc.free(self.shape);
        alloc.free(self.last_reason);
        if (self.recommendation) |value| alloc.free(value);
        self.* = undefined;
    }
};

pub fn shapeKeyAlloc(alloc: Allocator, query: ir.Query) ![]u8 {
    var parts = std.ArrayListUnmanaged([]const u8).empty;
    defer parts.deinit(alloc);
    try parts.append(alloc, "shape:v1");
    try parts.append(alloc, @tagName(query.kind));
    try parts.append(alloc, query.aggregation_name);
    try parts.append(alloc, query.bucket_field orelse "");
    try parts.append(alloc, query.time_field orelse "");
    try parts.append(alloc, query.time_bucket orelse "");
    if (query.metric) |metric| {
        try parts.append(alloc, metric.name);
        try parts.append(alloc, @tagName(metric.op));
        try parts.append(alloc, metric.field);
    }
    for (query.constraints) |constraint| {
        try parts.append(alloc, "where");
        try parts.append(alloc, constraint.field);
    }
    for (query.child_metrics) |metric| {
        try parts.append(alloc, "child");
        try parts.append(alloc, metric.name);
        try parts.append(alloc, @tagName(metric.op));
        try parts.append(alloc, metric.field);
    }
    if (query.join) |join_ref| {
        try parts.append(alloc, "join");
        try parts.append(alloc, join_ref.name);
        try parts.append(alloc, @tagName(join_ref.kind));
        try parts.append(alloc, join_ref.group_side orelse "");
        try parts.append(alloc, join_ref.measure_side orelse "");
    }
    return try token.canonicalTupleAlloc(alloc, parts.items);
}

pub fn recommendationAlloc(alloc: Allocator, query: ir.Query) ![]u8 {
    var parts = std.ArrayListUnmanaged([]const u8).empty;
    defer parts.deinit(alloc);
    try parts.append(alloc, "recommendation:v1");
    try parts.append(alloc, query.aggregation_name);
    if (query.metric) |metric| {
        try parts.append(alloc, @tagName(metric.op));
        try parts.append(alloc, metric.field);
    } else {
        try parts.append(alloc, "count");
        try parts.append(alloc, "");
    }
    if (query.bucket_field) |field| {
        try parts.append(alloc, "group");
        try parts.append(alloc, field);
    }
    for (query.constraints) |constraint| {
        try parts.append(alloc, "group");
        try parts.append(alloc, constraint.field);
    }
    if (query.time_field) |field| {
        try parts.append(alloc, "time");
        try parts.append(alloc, field);
        try parts.append(alloc, query.time_bucket orelse "");
    }
    if (query.join) |join_ref| {
        if (join_ref.group_side == null or join_ref.measure_side == null) return error.InvalidAlgebraicAdaptiveRecommendation;
        try parts.append(alloc, "join");
        try parts.append(alloc, join_ref.name);
        try parts.append(alloc, @tagName(join_ref.kind));
        try parts.append(alloc, join_ref.group_side.?);
        try parts.append(alloc, join_ref.measure_side.?);
    }
    return try token.canonicalTupleAlloc(alloc, parts.items);
}

pub fn pathPromotionRecommendationAlloc(
    alloc: Allocator,
    path: []const u8,
    stable_kind: ?[]const u8,
    reason: []const u8,
) ![]u8 {
    return try token.canonicalTupleAlloc(alloc, &.{
        "path-recommendation:v1",
        path,
        stable_kind orelse "",
        reason,
    });
}

pub fn observationKeyAlloc(alloc: Allocator, index_name: []const u8, shape: []const u8) ![]u8 {
    return try token.canonicalTupleAlloc(alloc, &.{ "\x00\x00__algebraic__", index_name, "v4", "observe", shape });
}

pub fn materializationStateKeyAlloc(alloc: Allocator, index_name: []const u8, recommendation: []const u8) ![]u8 {
    return try token.canonicalTupleAlloc(alloc, &.{ "\x00\x00__algebraic__", index_name, "v4", "materialization-state", recommendation });
}

pub fn materializationIdAlloc(alloc: Allocator, recommendation: []const u8) ![]u8 {
    const hash = token.hash128(recommendation);
    return try std.fmt.allocPrint(alloc, "am_{x:0>16}{x:0>16}", .{ hash.hi, hash.lo });
}

pub fn candidateKeyAlloc(alloc: Allocator, index_name: []const u8, recommendation: []const u8) ![]u8 {
    return try token.canonicalTupleAlloc(alloc, &.{ "\x00\x00__algebraic__", index_name, "v4", "adaptive-candidate", recommendation });
}

pub fn progressKeyAlloc(alloc: Allocator, index_name: []const u8, recommendation: []const u8) ![]u8 {
    return try token.canonicalTupleAlloc(alloc, &.{ "\x00\x00__algebraic__", index_name, "v4", "adaptive-progress", recommendation });
}

pub fn validLifecycleTransition(from: Lifecycle, to: Lifecycle) bool {
    if (from == to) return true;
    return switch (from) {
        .observing => to == .recommended or to == .stale or to == .rebuild_required,
        .recommended => to == .backfilling or to == .stale or to == .rebuild_required or to == .dematerialize_recommended,
        .backfilling => to == .ready or to == .stale or to == .rebuild_required,
        .ready => to == .stale or to == .rebuild_required or to == .dematerialize_recommended,
        .stale => to == .backfilling or to == .rebuild_required or to == .dematerialize_recommended,
        .rebuild_required => to == .backfilling or to == .dematerialize_recommended,
        .dematerialize_recommended => to == .stale or to == .rebuild_required,
    };
}

pub fn nextLifecycle(policy: Policy, observation_count: u64, current: Lifecycle) Lifecycle {
    if (current == .ready or current == .stale or current == .rebuild_required) return current;
    if (!policy.observe) return current;
    if (observation_count < policy.min_observations) return .observing;
    if (!policy.lazy_materialization) return .recommended;
    return if (current == .backfilling) .backfilling else .recommended;
}

/// Input to the `storage.materialize` policy hook for a shape observed
/// `observation_count` times, or null when `nextLifecycle` makes no decision
/// for it. `progress_pct >= 100` exactly when the count reaches the minimum,
/// so the hook's default policy agrees with `nextLifecycle`.
pub fn materializeHookInput(policy: Policy, observation_count: u64, current: Lifecycle) ?policy_hooks.Materialize.Input {
    if (!policy.observe) return null;
    switch (current) {
        .observing, .recommended, .backfilling => {},
        else => return null,
    }
    const count: u64 = @min(observation_count, 1_000_000);
    const min = @max(policy.min_observations, 1);
    return .{
        .observations = @intCast(count),
        .progress_pct = @intCast(@min(count * 100 / min, policy_hooks.pct_cap)),
        .lazy = policy.lazy_materialization,
    };
}

/// The lifecycle after an observation when an active `storage.materialize`
/// policy decided (`decision`): it decides whether a shape still observed
/// becomes recommended. Every other transition, and every decision when no
/// policy decided, is `nextLifecycle`'s.
pub fn decidedLifecycle(policy: Policy, observation_count: u64, current: Lifecycle, decision: ?policy_hooks.MaterializeAction) Lifecycle {
    const action = decision orelse return nextLifecycle(policy, observation_count, current);
    if (current != .observing or !policy.observe) return nextLifecycle(policy, observation_count, current);
    return switch (action) {
        .observe => .observing,
        .recommend => .recommended,
    };
}

test "a materialize policy decides only when a shape leaves observing" {
    const policy: Policy = .{ .min_observations = 4 };
    try std.testing.expectEqual(Lifecycle.observing, decidedLifecycle(policy, 2, .observing, null));
    try std.testing.expectEqual(Lifecycle.recommended, decidedLifecycle(policy, 2, .observing, .recommend));
    try std.testing.expectEqual(Lifecycle.observing, decidedLifecycle(policy, 9, .observing, .observe));
    // A shape already recommended stays so, whatever the policy says.
    try std.testing.expectEqual(Lifecycle.recommended, decidedLifecycle(policy, 9, .recommended, .observe));
    try std.testing.expectEqual(Lifecycle.ready, decidedLifecycle(policy, 9, .ready, .recommend));
    try std.testing.expectEqual(Lifecycle.observing, decidedLifecycle(.{ .observe = false }, 9, .observing, .recommend));
}

test "materialize hook input agrees with the lifecycle threshold" {
    const policy: Policy = .{ .min_observations = 3 };
    try std.testing.expectEqual(@as(u32, 66), materializeHookInput(policy, 2, .observing).?.progress_pct);
    try std.testing.expectEqual(@as(u32, 100), materializeHookInput(policy, 3, .observing).?.progress_pct);
    try std.testing.expectEqual(@as(u32, policy_hooks.pct_cap), materializeHookInput(policy, 900_000, .recommended).?.progress_pct);
    try std.testing.expect(materializeHookInput(policy, 3, .ready) == null);
    try std.testing.expect(materializeHookInput(.{ .observe = false }, 3, .observing) == null);
    for (1..8) |n| {
        const input = materializeHookInput(policy, n, .observing).?;
        const recommended = nextLifecycle(policy, n, .observing) == .recommended;
        try std.testing.expectEqual(recommended, input.progress_pct >= 100);
    }
}

test "adaptive shapes are canonical and recommendation-ready" {
    const alloc = std.testing.allocator;
    const constraints = [_]ir.Constraint{.{ .field = "tenant", .value = "t1" }};
    const query = ir.Query{
        .kind = .terms,
        .aggregation_name = "amount_by_customer",
        .bucket_field = "customer",
        .constraints = constraints[0..],
        .metric = .{ .name = "amount", .op = .sum, .field = "amount" },
    };
    const shape = try shapeKeyAlloc(alloc, query);
    defer alloc.free(shape);
    const recommendation = try recommendationAlloc(alloc, query);
    defer alloc.free(recommendation);
    try std.testing.expect(std.mem.indexOf(u8, shape, "shape:v1") != null);
    try std.testing.expect(std.mem.indexOf(u8, recommendation, "recommendation:v1") != null);
}

test "adaptive schemaless path promotion recommendations are canonical" {
    const alloc = std.testing.allocator;
    const recommendation = try pathPromotionRecommendationAlloc(alloc, "/meta/score", "string", "stable_numeric_string_path");
    defer alloc.free(recommendation);
    const again = try pathPromotionRecommendationAlloc(alloc, "/meta/score", "string", "stable_numeric_string_path");
    defer alloc.free(again);
    const different = try pathPromotionRecommendationAlloc(alloc, "/meta/score", "string", "stable_datetime_string_path");
    defer alloc.free(different);

    try std.testing.expectEqualStrings(recommendation, again);
    try std.testing.expect(!std.mem.eql(u8, recommendation, different));
    try std.testing.expect(std.mem.indexOf(u8, recommendation, "path-recommendation:v1") != null);
    try std.testing.expect(std.mem.indexOf(u8, recommendation, "/meta/score") != null);
}

test "adaptive join recommendations require explicit query sides" {
    const alloc = std.testing.allocator;
    const missing_sides = ir.Query{
        .kind = .terms,
        .aggregation_name = "amount_by_segment",
        .bucket_field = "segment",
        .metric = .{ .name = "amount", .op = .sum, .field = "amount" },
        .join = .{ .name = "orders_customers" },
    };
    const shape = try shapeKeyAlloc(alloc, missing_sides);
    defer alloc.free(shape);
    try std.testing.expect(std.mem.indexOf(u8, shape, "shape:v1") != null);
    try std.testing.expectError(error.InvalidAlgebraicAdaptiveRecommendation, recommendationAlloc(alloc, missing_sides));

    const sided = ir.Query{
        .kind = .terms,
        .aggregation_name = "amount_by_segment",
        .bucket_field = "segment",
        .metric = .{ .name = "amount", .op = .sum, .field = "amount" },
        .join = .{ .name = "orders_customers", .group_side = "right", .measure_side = "left" },
    };
    const recommendation = try recommendationAlloc(alloc, sided);
    defer alloc.free(recommendation);
    const parts = try token.decodeTupleAlloc(alloc, recommendation);
    defer {
        for (parts) |part| alloc.free(part);
        alloc.free(parts);
    }
    try std.testing.expect(std.mem.indexOf(u8, recommendation, "recommendation:v1") != null);
    try std.testing.expect(std.mem.indexOf(u8, recommendation, "right") != null);
    try std.testing.expect(std.mem.indexOf(u8, recommendation, "left") != null);
}

test "adaptive lifecycle gates lazy materialization" {
    const passive = Policy{ .lazy_materialization = false, .min_observations = 2 };
    try std.testing.expectEqual(Lifecycle.observing, nextLifecycle(passive, 1, .observing));
    try std.testing.expectEqual(Lifecycle.recommended, nextLifecycle(passive, 2, .observing));

    const lazy = Policy{ .lazy_materialization = true, .min_observations = 2 };
    try std.testing.expectEqual(Lifecycle.recommended, nextLifecycle(lazy, 2, .observing));
    try std.testing.expectEqual(Lifecycle.ready, nextLifecycle(lazy, 10, .ready));
}

test "adaptive materialization ids and lifecycle transitions are deterministic" {
    const alloc = std.testing.allocator;
    const recommendation = try token.canonicalTupleAlloc(alloc, &.{ "recommendation:v1", "sales", "sum", "amount" });
    defer alloc.free(recommendation);
    const a = try materializationIdAlloc(alloc, recommendation);
    defer alloc.free(a);
    const b = try materializationIdAlloc(alloc, recommendation);
    defer alloc.free(b);
    try std.testing.expectEqualStrings(a, b);
    try std.testing.expect(std.mem.startsWith(u8, a, "am_"));
    try std.testing.expect(validLifecycleTransition(.recommended, .backfilling));
    try std.testing.expect(!validLifecycleTransition(.backfilling, .recommended));
}
