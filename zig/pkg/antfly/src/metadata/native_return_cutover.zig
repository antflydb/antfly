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

//! Wire command for the atomic catalog transition from QuePaxa to Raft.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const handoff = @import("../replication/handoff.zig");
const Genesis = @import("initial_placement.zig").Genesis;
const Serving = @import("quepaxa_successor_plan.zig").Serving;
const ReadyCut = @import("quepaxa_successor_plan.zig").ReadyCut;
pub const readiness = @import("../replication/return_readiness.zig");
const group_ids = @import("antfly_local_sources").common_group_ids;

// Up to 255 destination voters, each with a base64 ML-DSA-87 proof.
pub const max_bytes = 3 * 1024 * 1024;

fn supportsSource(epoch: u64, protected: bool) bool {
    return epoch == 1 or (epoch == 2 and protected);
}

/// Resolve the approved source identically before sealing, while staging,
/// at publication and on catalog recovery. Only a draft may omit the cut.
pub const Source = struct {
    metadata_group: u64,
    metadata_incarnation: [32]u8,
    table_id: u64,
    group: u64,
    epoch: u64,
    application: u64,
    voters: []const u64,
    protected_native: bool,

    pub fn assignment(self: Source, original: Genesis, active: ?Serving, targets: []const u64, boundary: ?ReadyCut.Cut) !Genesis {
        try original.validate();
        if (!supportsSource(self.epoch, self.protected_native) or original.group_id != self.group or
            original.table_id != self.table_id or original.fk_reservation != null)
            return error.InvalidNativeReturnCutover;
        const source = if (active) |serving| current: {
            try serving.validate();
            const repair = serving.plan;
            if (self.epoch != 2 or original.restore_reservation != null or original.split_reservation != null or
                !repair.matchesGenesis(original) or repair.metadata_group != self.metadata_group or
                !std.meta.eql(repair.metadata_incarnation, self.metadata_incarnation) or
                repair.application != self.application or repair.successor.len != original.members.len)
                return error.InvalidNativeReturnCutover;
            if (boundary) |cut| {
                const parent = serving.ready.cut;
                if (parent.index > cut.index or (parent.index == cut.index and !std.meta.eql(parent.hash, cut.hash)))
                    return error.InvalidNativeReturnCutover;
            }

            // The ordinary repair planner changes one physical voter in
            // place. The retired member still owns predecessor history.
            var changed = false;
            for (original.members, repair.successor) |prior, next| {
                if (std.mem.indexOfScalar(u64, targets, prior.node_id) != null) return error.InvalidNativeReturnCutover;
                if (std.meta.eql(prior, next)) continue;
                if (changed) return error.InvalidNativeReturnCutover;
                for (original.members) |member| {
                    if (member.node_id == next.node_id or member.store_id == next.store_id)
                        return error.InvalidNativeReturnCutover;
                }
                changed = true;
            }
            if (!changed) return error.InvalidNativeReturnCutover;
            break :current serving.genesis();
        } else original_only: {
            if (self.epoch != 1) return error.InvalidNativeReturnCutover;
            break :original_only original;
        };
        if (source.members.len != self.voters.len) return error.InvalidNativeReturnCutover;
        for (source.members, self.voters) |member, node| {
            if (member.node_id != node or std.mem.indexOfScalar(u64, targets, node) != null)
                return error.InvalidNativeReturnCutover;
        }
        return source;
    }
};

/// A write racing the draft can advance the prefix. Keep the same reservation
/// across a fresh capture for this migration and these two ordered rosters.
/// The terminal decision and every target receipt still bind the exact plan.
pub fn reservationDigest(plan: handoff.ReturnPlan, table_id: u64, metadata_group: u64) ![32]u8 {
    if (!plan.protected_native or table_id == 0 or !group_ids.isSystemGroupId(metadata_group) or
        !group_ids.isDataGroupId(plan.source_group) or plan.source_group != plan.target_group or
        !supportsSource(plan.source_epoch, true)) return error.InvalidNativeReturnCutover;
    _ = try plan.digest();
    var hash = std.crypto.hash.sha2.Sha256.init(.{});
    hash.update("Antfly protected native return reservation v1");
    var migration: [16]u8 = undefined;
    std.mem.writeInt(u128, &migration, plan.migration, .big);
    hash.update(&migration);
    hash.update(&plan.source_incarnation);
    hash.update(&plan.target_incarnation);
    var encoded: [8]u8 = undefined;
    for ([_]u64{ metadata_group, table_id, plan.source_group, plan.source_epoch, plan.source_application, plan.target_group }) |field| {
        std.mem.writeInt(u64, &encoded, field, .big);
        hash.update(&encoded);
    }
    for ([_][]const u64{ plan.source_voters, plan.target_voters }) |members| {
        std.mem.writeInt(u64, &encoded, members.len, .big);
        hash.update(&encoded);
        for (members) |node| {
            std.mem.writeInt(u64, &encoded, node, .big);
            hash.update(&encoded);
        }
    }
    return hash.finalResult();
}

pub const Command = struct {
    action: enum { publish, reserve } = .publish,
    plan: handoff.ReturnPlan,
    scope: readiness.Scope,
    ready: []const readiness.Receipt = &.{},

    pub fn jsonStringify(self: Command, writer: anytype) !void {
        if (self.action == .reserve) return writer.write(.{ .action = self.action, .plan = self.plan, .scope = self.scope, .ready = self.ready });
        return writer.write(.{ .plan = self.plan, .scope = self.scope, .ready = self.ready });
    }

    pub fn validate(self: Command) !void {
        try group_ids.requireDataGroupId(self.plan.target_group);
        if (self.plan.source_group != self.plan.target_group or
            !supportsSource(self.plan.source_epoch, self.plan.protected_native) or
            self.scope.metadata_group == 0 or self.scope.table_id == 0 or
            self.scope.target_group != self.plan.target_group or
            !std.mem.eql(u8, &self.scope.metadata_incarnation, &self.plan.source_incarnation) or
            !std.mem.eql(u8, &self.scope.plan_digest, &try self.plan.digest()))
            return error.InvalidNativeReturnCutover;
        switch (self.action) {
            .publish => if (self.ready.len != self.plan.target_voters.len) return error.InvalidNativeReturnCutover,
            .reserve => if (!self.plan.protected_native or self.ready.len != 0 or
                !group_ids.isSystemGroupId(self.scope.metadata_group)) return error.InvalidNativeReturnCutover,
        }
        for (self.plan.target_voters) |node| {
            if (std.mem.indexOfScalar(u64, self.plan.source_voters, node) != null) return error.InvalidNativeReturnCutover;
        }
    }

    pub fn completesReservation(self: Command, a: std.mem.Allocator, stored: []const u8) !bool {
        if (self.action != .publish or !self.plan.protected_native) return false;
        const pending = try Command.decode(a, stored);
        defer pending.deinit();
        const prior = pending.value;
        if (prior.action != .reserve or prior.scope.metadata_group != self.scope.metadata_group) return false;
        const expected = try reservationDigest(prior.plan, prior.scope.table_id, prior.scope.metadata_group);
        return std.meta.eql(expected, try reservationDigest(self.plan, self.scope.table_id, self.scope.metadata_group));
    }

    pub fn sourceAssignment(self: Command, original: Genesis, active: ?Serving) !Genesis {
        if (self.plan.cut == 0) return error.InvalidNativeReturnCutover;
        const source: Source = .{
            .metadata_group = self.scope.metadata_group,
            .metadata_incarnation = self.scope.metadata_incarnation,
            .table_id = self.scope.table_id,
            .group = self.plan.source_group,
            .epoch = self.plan.source_epoch,
            .application = self.plan.source_application,
            .voters = self.plan.source_voters,
            .protected_native = self.plan.protected_native,
        };
        return source.assignment(original, active, self.plan.target_voters, .{ .index = self.plan.cut - 1, .hash = self.plan.prefix_hash });
    }

    /// A removed voter still owns its retained journal. A new enrollment
    /// must not reintroduce that physical root under a different node name.
    pub fn requireFreshDestinations(self: Command, original: Genesis, source: Genesis, enrolled: []const readiness.Destination) !void {
        if (self.plan.source_epoch == 2) {
            for (enrolled) |target| {
                for ([_]Genesis{ original, source }) |assignment| {
                    for (assignment.members) |member| {
                        if (target.node_id == member.node_id or target.store_id == member.store_id or
                            target.root_incarnation == member.root_incarnation or std.meta.eql(target.public_key, member.root_public_key))
                            return error.InvalidNativeReturnCutover;
                    }
                }
            }
        }
    }

    pub fn destination(self: Command, node: u64) ?*const readiness.Receipt {
        for (self.ready) |*item| if (item.node_id == node) return item;
        return null;
    }

    pub fn decode(a: std.mem.Allocator, bytes: []const u8) !std.json.Parsed(Command) {
        if (bytes.len > max_bytes) return error.InvalidNativeReturnCutover;
        var parsed = try record_reader.parseFromSlice(Command, a, bytes, .{ .allocate = .alloc_always });
        errdefer parsed.deinit();
        try parsed.value.validate();
        return parsed;
    }
};
