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

//! Capture the provisional image and receipts for a return to Raft.
const std = @import("std");
const SnapshotSource = @import("raft_engine").runtime.storage_iface.SnapshotSource;
const handoff = @import("handoff.zig");
const request_identity = @import("request_identity.zig");
const return_image = @import("return_image.zig");

pub const Destination = struct {
    migration: u128,
    group: u64,
    incarnation: [32]u8,
    voters: []const u64,
    image_source: ?u64 = null,
    identified_rows: bool = false,
};

pub const Limits = struct {
    entries: u64,
    snapshot_bytes: usize,
};

/// The controller must authorize this plan and commit the terminal decision
/// before collecting independent voter attestations.
pub const Draft = struct {
    arena: std.heap.ArenaAllocator,
    plan: handoff.ReturnPlan,
    snapshot: []const u8 = &.{},
    application_manifest: []const u8 = &.{},
    receipts: []const handoff.ReplayReceipt,

    pub fn image(self: *const Draft) return_image.Image {
        return .{ .bytes = self.snapshot, .manifest = self.application_manifest };
    }

    pub fn deinit(self: *Draft) void {
        self.arena.deinit();
        self.* = undefined;
    }
};

pub const Capture = struct {
    draft: Draft,
    source: SnapshotSource,

    /// Consume the capture. Materialize the immutable snapshot outside the
    /// peer's apply lock. A later command invalidates the plan at seal time.
    pub fn materialize(self: Capture, snapshot_limit: usize) !Draft {
        var draft = self.draft;
        errdefer draft.deinit();
        defer self.source.deinit();
        const alloc = draft.arena.allocator();
        var image = try self.source.materialize(alloc);
        defer image.deinit(alloc);
        if (image.len() == 0) return error.HandoffSnapshotUnavailable;
        if (image.len() > snapshot_limit) return error.HandoffSnapshotTooLarge;
        switch (image) {
            .bytes => |bytes| {
                draft.snapshot = bytes;
                image = .{ .bytes = &.{} };
            },
            .artifact => |artifact| {
                const manifest = artifact.applicationManifest();
                if (manifest.len > return_image.max_manifest_bytes or manifest.len > snapshot_limit - artifact.len())
                    return error.HandoffSnapshotTooLarge;
                draft.application_manifest = try alloc.dupe(u8, manifest);
                draft.snapshot = try artifact.readAll(alloc);
                if (draft.snapshot.len != artifact.len()) return error.ConflictingHandoff;
            },
        }
        if (draft.plan.identified_rows and !@import("native_snapshot_delegate.zig").isNative(draft.snapshot))
            return error.WrongHandoffApplication;
        draft.plan.snapshot_sha256 = try draft.image().digest();
        return draft;
    }
};

/// Caller holds the log and application serialization lock.
pub fn pin(alloc: std.mem.Allocator, log: anytype, application: anytype, destination: Destination, entry_limit: u64) !Capture {
    if (!log.config.ordered_membership) return error.FixedConfiguration;
    const incarnation = log.config.incarnation orelse return error.ConflictingHandoff;
    if (log.sealed != null) return error.ConfigurationSealed;
    if (destination.image_source) |source| {
        if (source != log.config.node) return error.InvalidHandoffPlan;
    }
    const group = log.config.group;
    const index = log.committed;
    const prefix = try log.prefixHash(index);
    const applied = try application.raftReturnAppliedCut(group, log.config.application);
    if (applied.index != index or !std.mem.eql(u8, &applied.hash, &prefix)) return error.ConflictingHandoff;
    var offset: u64 = if (log.config.snapshot_base) |base| base.index else 0;
    if (index - offset > entry_limit) return error.HandoffEntryLimitExceeded;
    var plan: handoff.ReturnPlan = .{
        .migration = destination.migration,
        .source_group = group,
        .source_epoch = log.config.epoch,
        .source_application = log.config.application,
        .source_incarnation = incarnation,
        .cut = try std.math.add(u64, index, 1),
        .prefix_hash = prefix,
        .target_group = destination.group,
        .target_incarnation = destination.incarnation,
        .source_voters = &log.config.members,
        .target_voters = destination.voters,
        .image_source = destination.image_source,
        .identified_rows = destination.identified_rows,
        .snapshot_sha256 = @splat(0),
        .receipts_sha256 = @splat(0),
    };
    _ = try plan.digest();

    var arena = std.heap.ArenaAllocator.init(alloc);
    errdefer arena.deinit();
    const owned = arena.allocator();
    plan.source_voters = try owned.dupe(u64, plan.source_voters);
    plan.target_voters = try owned.dupe(u64, plan.target_voters);
    var rows: std.ArrayList(handoff.ReplayReceipt) = .empty;
    var hash = try log.prefixHash(offset);
    while (offset < index) {
        const entry = (try log.next(alloc, offset)) orelse return error.IncompleteHandoff;
        defer entry.content.deinit(alloc);
        offset = entry.slot.index;
        hash = entry.extendPrefix(hash);
        if (entry.disposition != .execute) continue;
        const outcome = try application.raftReturnOutcome(group, offset, entry.value, hash);
        try rows.append(owned, .{
            .index = offset,
            .request = entry.content.request,
            .value = entry.value,
            .outcome = try owned.dupe(u8, &outcome),
            .request_digest = try request_identity.fromAdmitted(entry.content.bytes()),
        });
    }
    plan.receipts_sha256 = try handoff.replayReceiptHash(rows.items, plan.cut);
    const source = try application.prepareRaftReturnSnapshot(group, index);
    return .{ .draft = .{ .arena = arena, .plan = plan, .receipts = rows.items }, .source = source };
}
