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

//! One bounded owner step per supervisor turn. The durable metadata
//! publication, not this cursor, is the source of truth after a crash.
const std = @import("std");
const publication = @import("../metadata/fk_generation_publication.zig");
const owner = @import("relational_fk_generation_publication.zig");

const Selection = @import("table_retirement_preparation.zig").Selection;

pub const Target = union(enum) {
    child: struct { selection: Selection, action: owner.SourceAction },
    parent: struct { selection: Selection, action: owner.Action },
    publish_child,
};

fn contains(receipts: []const publication.Receipt, group_id: u64) bool {
    var left: usize = 0;
    var right = receipts.len;
    while (left < right) {
        const mid = left + (right - left) / 2;
        if (receipts[mid].group_id < group_id) left = mid + 1 else right = mid;
    }
    return left < receipts.len and receipts[left].group_id == group_id;
}

fn childWithoutReceipt(value: publication.Publication, receipts: []const publication.Receipt, action: owner.SourceAction, offset: usize) ?Target {
    const ranges = value.plan.child_ranges;
    for (0..ranges.len) |index| {
        const range = ranges[(offset % ranges.len + index) % ranges.len];
        if (!contains(receipts, range.group_id)) return .{ .child = .{
            .selection = .{ .table = value.plan.child_before, .range = range },
            .action = action,
        } };
    }
    return null;
}

fn parentWithoutReceipt(value: publication.Publication, receipts: []const publication.Receipt, action: owner.Action) ?Target {
    for (value.plan.parents) |parent| {
        if (value.phase == .acknowledging_reference_coverage and !value.plan.needsParentCoverage(parent)) continue;
        for (parent.ranges) |range| {
            if (!contains(receipts, range.group_id)) return .{ .parent = .{
                .selection = .{ .table = parent.table, .range = range },
                .action = action,
            } };
        }
    }
    return null;
}

pub fn next(value: publication.Publication) !?Target {
    return nextWithInstallOffset(value, 0);
}

pub fn nextWithInstallOffset(value: publication.Publication, offset: usize) !?Target {
    return switch (value.phase) {
        .fencing_child => childWithoutReceipt(value, value.child_fenced, .fence, 0) orelse error.GenerationPublicationChanged,
        .staging_parents => parentWithoutReceipt(value, value.parent_staged, .stage) orelse error.GenerationPublicationChanged,
        .activating_parents => parentWithoutReceipt(value, value.parent_activated, .activate) orelse error.GenerationPublicationChanged,
        .acknowledging_parents => parentWithoutReceipt(value, value.parent_acknowledged, .acknowledge) orelse error.GenerationPublicationChanged,
        .acknowledging_reference_coverage => parentWithoutReceipt(value, value.parent_coverage_acknowledged, .acknowledge) orelse error.GenerationPublicationChanged,
        .publishing_child => .publish_child,
        .installing_child => childWithoutReceipt(value, value.child_installed, .install, offset) orelse error.GenerationPublicationChanged,
        .canceling => parentWithoutReceipt(value, value.parent_canceled, .cancel) orelse
            childWithoutReceipt(value, value.child_canceled, .cancel, 0) orelse
            error.GenerationPublicationChanged,
        .published, .canceled => null,
    };
}

test "FK generation publication coordinator resumes from durable owner receipts" {
    const Range = @import("../metadata/table_manager.zig").RangeRecord;
    const child_range: Range = .{ .table_id = 7, .group_id = 11, .range_id = 11, .start_key = "", .end_key = null };
    const parent_range: Range = .{ .table_id = 9, .group_id = 13, .range_id = 13, .start_key = "", .end_key = null };
    var value: publication.Publication = .{
        .plan = .{
            .id = @splat(1),
            .child_before = .{ .table_id = 7, .name = "children" },
            .child_after = .{ .table_id = 7, .name = "children" },
            .child_catalog_before_b64 = "",
            .child_ranges = &.{child_range},
            .child_fences = &.{undefined},
            .parents = &.{.{ .table = .{ .table_id = 9, .name = "parents" }, .ranges = &.{parent_range}, .fences = &.{undefined}, .transitions = &.{} }},
        },
        .plan_digest = @splat(2),
        .child_identity = undefined,
        .revision = 1,
        .phase = .fencing_child,
    };
    const child = (try next(value)).?.child;
    try std.testing.expectEqual(owner.SourceAction.fence, child.action);
    try std.testing.expectEqualDeep(child_range, child.selection.range);
    try std.testing.expectEqualDeep(value.plan.child_before, child.selection.table);
    value.phase = .staging_parents;
    const parent = (try next(value)).?.parent;
    try std.testing.expectEqual(owner.Action.stage, parent.action);
    try std.testing.expectEqualDeep(parent_range, parent.selection.range);
    try std.testing.expectEqualDeep(value.plan.parents[0].table, parent.selection.table);
    value.phase = .activating_parents;
    try std.testing.expectEqual(owner.Action.activate, (try next(value)).?.parent.action);
    value.phase = .acknowledging_parents;
    try std.testing.expectEqual(owner.Action.acknowledge, (try next(value)).?.parent.action);
    value.phase = .publishing_child;
    try std.testing.expect((try next(value)).? == .publish_child);
    value.phase = .installing_child;
    try std.testing.expectEqual(owner.SourceAction.install, (try next(value)).?.child.action);
    var second_range = child_range;
    second_range.group_id = 12;
    value.plan.child_ranges = &.{ child_range, second_range };
    try std.testing.expectEqual(@as(u64, 11), (try nextWithInstallOffset(value, 0)).?.child.selection.range.group_id);
    try std.testing.expectEqual(@as(u64, 12), (try nextWithInstallOffset(value, 1)).?.child.selection.range.group_id);
    try std.testing.expectEqual(@as(u64, 11), (try nextWithInstallOffset(value, 2)).?.child.selection.range.group_id);
    value.child_installed = &.{.{ .group_id = 12, .digest = @splat(4) }};
    try std.testing.expectEqual(@as(u64, 11), (try nextWithInstallOffset(value, 1)).?.child.selection.range.group_id);
    value.phase = .canceling;
    try std.testing.expectEqual(owner.Action.cancel, (try next(value)).?.parent.action);
    value.parent_canceled = &.{.{ .group_id = 13, .digest = @splat(3) }};
    try std.testing.expectEqual(owner.SourceAction.cancel, (try next(value)).?.child.action);
    value.phase = .published;
    try std.testing.expect((try next(value)) == null);
}
