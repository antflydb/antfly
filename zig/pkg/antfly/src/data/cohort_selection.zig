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

//! The durable replica selection record and its independently bound identity.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const raft = @import("raft_engine").core;
const checkpoint_wire = @import("storage/managed_apply_snapshot.zig");
const local = @import("antfly_local_sources");
const record = local.common_secret_record;

pub const max_bytes = 16 * 1024;

pub const Binding = struct {
    group: u64,
    enrollment: [32]u8,
    cohort: [32]u8,
    file_id: [16]u8,

    pub fn identity(self: Binding, output: []u8) !record.Identity {
        if (self.group == 0 or std.mem.allEqual(u8, &self.enrollment, 0) or
            std.mem.allEqual(u8, &self.cohort, 0) or std.mem.allEqual(u8, &self.file_id, 0))
            return error.InvalidManagedApplyIdentity;
        const key = try std.fmt.bufPrint(output, "group-{d}/{x}/{x}/{x}", .{ self.group, &self.enrollment, &self.cohort, &self.file_id });
        return .{ .scope = "antfly/managed-cohort/local-selection/v1", .key = key, .revision = 1 };
    }

    pub fn open(self: Binding, a: std.mem.Allocator, provider: record.KeyProvider, encoded: []const u8) !CohortSelectionRecord {
        if (encoded.len == 0 or encoded.len > max_bytes) return error.InvalidManagedApplyIdentity;
        var key: [224]u8 = undefined;
        var clear = try record.open(a, provider, try self.identity(&key), encoded);
        defer clear.deinit(a);
        const parsed = try record_reader.parseFromSlice(CohortSelectionRecord, a, clear.bytes, .{});
        defer parsed.deinit();
        const value = parsed.value;
        const selection = value.selection();
        try validateSelection(self.group, self.cohort, selection);
        if (value.rotation_fence) |fence| {
            try validateRotationFence(selection, fence.recipient_state);
            if (fence.previous) |previous| {
                try validateSelection(self.group, self.cohort, previous);
                try requireSelectionAdvance(previous, selection);
            }
        }
        return value;
    }
};

pub const CohortSelection = struct {
    cut: checkpoint_wire.CohortCut,
    manifest_sha256: [32]u8,
    rotation: ?Rotation = null,

    pub const Rotation = struct {
        sequence: u64,
        wrapping_sha256: [32]u8,
    };

    pub fn matchesCheckpoint(self: CohortSelection, other: CohortSelection) bool {
        return std.meta.eql(self.cut, other.cut) and std.crypto.timing_safe.eql([32]u8, self.manifest_sha256, other.manifest_sha256);
    }
};

pub const CohortRotationFence = struct {
    previous: ?CohortSelection = null,
    recipient_state: raft.HardState,
};

pub const CohortSelectionRecord = struct {
    cut: checkpoint_wire.CohortCut,
    manifest_sha256: [32]u8,
    rotation: ?CohortSelection.Rotation = null,
    rotation_fence: ?CohortRotationFence = null,

    pub fn init(value: CohortSelection, fence: ?CohortRotationFence) CohortSelectionRecord {
        return .{ .cut = value.cut, .manifest_sha256 = value.manifest_sha256, .rotation = value.rotation, .rotation_fence = fence };
    }

    pub fn selection(self: CohortSelectionRecord) CohortSelection {
        return .{ .cut = self.cut, .manifest_sha256 = self.manifest_sha256, .rotation = self.rotation };
    }
};

pub fn validateRotationFence(selection: CohortSelection, recipient_state: raft.HardState) !void {
    if (selection.rotation == null or recipient_state.commit_index != selection.cut.index or recipient_state.current_term < selection.cut.term)
        return error.InvalidManagedApplyIdentity;
}

pub fn validateSelection(group: u64, cohort: ?[32]u8, selection: CohortSelection) !void {
    const cut = selection.cut;
    if (cut.group != group or cut.index == 0 or cut.term == 0 or cut.donor == 0 or
        !std.meta.eql(cohort, @as(?[32]u8, cut.cohort)) or std.mem.allEqual(u8, &selection.manifest_sha256, 0))
        return error.InvalidManagedApplyIdentity;
    if (selection.rotation) |rotation| {
        if (rotation.sequence == 0 or std.mem.allEqual(u8, &rotation.wrapping_sha256, 0)) return error.InvalidManagedApplyIdentity;
    }
}

pub fn requireSelectionAdvance(previous: CohortSelection, selection: CohortSelection) !void {
    if (selection.cut.index < previous.cut.index or selection.cut.term < previous.cut.term) return error.InvalidManagedApplyIdentity;
    if (previous.rotation) |old| {
        const next = selection.rotation orelse return error.InvalidManagedApplyIdentity;
        if (next.sequence < old.sequence or
            (next.sequence == old.sequence and !std.crypto.timing_safe.eql([32]u8, next.wrapping_sha256, old.wrapping_sha256)))
            return error.InvalidManagedApplyIdentity;
    }
    if (selection.cut.index == previous.cut.index) {
        const next = selection.rotation orelse return error.InvalidManagedApplyIdentity;
        const prior_sequence = if (previous.rotation) |old| old.sequence else 0;
        if (next.sequence <= prior_sequence or !selection.matchesCheckpoint(previous)) return error.InvalidManagedApplyIdentity;
    }
}
