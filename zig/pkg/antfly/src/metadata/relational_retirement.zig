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

//! Internal metadata retirement barrier. Jobs are immutable except for their
//! monotonic phase and verified-owner continuation; the exact source and
//! replacement schema remain pinned.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const native = @import("antfly_local_sources").storage_db_relational_integrity_retirement_contract;
const topology = @import("antfly_local_sources").common_topology_records;
pub const Phase = enum { fencing, foreign_keys, unique, ready, published };
pub const Job = struct {
    id: [16]u8,
    source_schema_digest: [32]u8,
    target_schema_digest: [32]u8,
    generation_set: [32]u8,
    generations: []const [16]u8,
    target_schema_json: []const u8,
    drop: bool = false,
    phase: Phase = .fencing,
    failure: []const u8 = "",
    /// An administrative retry preserves the native owner proofs but must
    /// invalidate every outstanding catalog compare from the failed attempt.
    retry_generation: u64 = 0,
    /// Prefix of the immutable owner list whose linearizable phase proof was
    /// durably observed. Native fences cannot regress while this job pins the
    /// topology, so a successor need not rescan already-verified owners.
    verified_owners: u32 = 0,
    /// Exact source routing topology; all-owner proofs are never transferable
    /// across split/merge, restore or a newly allocated range identity.
    owners: []const Owner,
    pub const Owner = struct { group_id: u64, range_id: u64, start: []const u8, end: []const u8 };

    pub fn jsonStringify(self: @This(), jw: anytype) @TypeOf(jw.*).Error!void {
        try jw.beginObject();
        inline for (.{ "id", "source_schema_digest", "target_schema_digest", "generation_set", "generations", "owners" }) |field| {
            try jw.objectField(field);
            try @import("antfly_local_sources").storage_db_relational_integrity_json.write(@field(self, field), jw);
        }
        // JSON is already valid UTF-8; byte-array encoding would amplify the
        // pinned schema severalfold on every metadata phase checkpoint.
        try jw.objectField("target_schema_json");
        try jw.write(self.target_schema_json);
        try jw.objectField("drop");
        try jw.write(self.drop);
        try jw.objectField("phase");
        try jw.write(@tagName(self.phase));
        try jw.objectField("failure");
        try jw.write(self.failure);
        if (self.retry_generation != 0) {
            try jw.objectField("retry_generation");
            try jw.write(self.retry_generation);
        }
        try jw.objectField("verified_owners");
        try jw.write(self.verified_owners);
        try jw.endObject();
    }

    pub fn validate(self: Job) !void {
        if (self.failure.len > 4096 or std.mem.allEqual(u8, &self.id, 0) or self.generations.len == 0 or self.generations.len > 1024 or
            self.owners.len == 0 or self.owners.len > 4096 or self.target_schema_json.len == 0 or self.target_schema_json.len > 1024 * 1024) return error.InvalidConstraintRetirement;
        if (self.verified_owners >= self.owners.len or
            ((self.phase == .ready or self.phase == .published) and self.verified_owners != 0)) return error.InvalidConstraintRetirement;
        for (self.generations, 0..) |generation, index| {
            if (std.mem.allEqual(u8, &generation, 0)) return error.InvalidConstraintRetirement;
            for (self.generations[0..index]) |previous| if (std.mem.eql(u8, &generation, &previous)) return error.InvalidConstraintRetirement;
        }
        for (self.owners, 0..) |owner, index| {
            if (owner.group_id == 0 or owner.range_id == 0) return error.InvalidConstraintRetirement;
            if (index == 0 and owner.start.len != 0) return error.InvalidConstraintRetirement;
            if (index > 0 and !std.mem.eql(u8, self.owners[index - 1].end, owner.start)) return error.InvalidConstraintRetirement;
            if (owner.end.len != 0 and std.mem.order(u8, owner.start, owner.end) != .lt) return error.InvalidConstraintRetirement;
            if ((owner.end.len == 0) != (index + 1 == self.owners.len)) return error.InvalidConstraintRetirement;
        }
    }
};

pub fn digest(bytes: []const u8) [32]u8 {
    var result: [32]u8 = undefined;
    std.crypto.hash.Blake3.hash(bytes, &result, .{});
    return result;
}

pub const jobIdentity = native.jobIdentity;

pub fn parse(alloc: std.mem.Allocator, bytes: []const u8) !std.json.Parsed(Job) {
    if (bytes.len == 0 or bytes.len > 2 * 1024 * 1024) return error.InvalidConstraintRetirement;
    var result = try record_reader.parseFromSlice(Job, alloc, bytes, .{ .allocate = .alloc_always });
    errdefer result.deinit();
    try result.value.validate();
    return result;
}

/// TEMP retirement begins in the issuing command's SQL catalog journal.
/// Once admitted, the durable job can advance and retry after disconnect.
pub fn requiresTemporaryCommand(before: topology.TableRecord, after: topology.TableRecord) bool {
    if (before.relational_retirement_json.len != 0 or after.relational_retirement_json.len == 0) return false;
    return (before.sql_persistence != null and before.sql_persistence.?.kind == .temporary) or
        (after.sql_persistence != null and after.sql_persistence.?.kind == .temporary);
}

/// Reject an unjournaled reservation or stale retry before a generic
/// compare-and-replace can consume a proposal slot.
pub fn validateProposal(alloc: std.mem.Allocator, before: topology.TableRecord, after: topology.TableRecord) !void {
    if (requiresTemporaryCommand(before, after)) return error.InvalidTableDefinitionReplacement;
    if (before.relational_retirement_json.len == 0 or after.relational_retirement_json.len == 0 or
        std.mem.eql(u8, before.relational_retirement_json, after.relational_retirement_json)) return;
    if (!try transitionAllowed(alloc, before, after)) return error.InvalidTableDefinitionReplacement;
}

pub fn transitionAllowed(alloc: std.mem.Allocator, before: topology.TableRecord, after: topology.TableRecord) !bool {
    return transitionAllowedForApply(alloc, before, after, .current);
}

pub const RetryFormat = enum {
    historical,
    retry_generation,
    current,

    pub fn activated(version: u16) RetryFormat {
        const protocol = @import("topology_protocol.zig");
        if (version >= protocol.index_command_fence_version) return .current;
        if (version >= protocol.relational_retirement_retry_version) return .retry_generation;
        return .historical;
    }
};

/// Replay depends on the protocol activation in this transaction, never on
/// which binary happens to be applying the log or which voters are online.
pub fn transitionAllowedForApply(alloc: std.mem.Allocator, before: topology.TableRecord, after: topology.TableRecord, format: RetryFormat) !bool {
    if (std.mem.eql(u8, before.relational_retirement_json, after.relational_retirement_json)) {
        return before.relational_retirement_json.len == 0 or
            (std.mem.eql(u8, before.schema_json, after.schema_json) and std.mem.eql(u8, before.read_schema_json, after.read_schema_json));
    }
    if (before.relational_retirement_json.len == 0) {
        if (after.relational_retirement_json.len == 0) return true;
        var job = try parse(alloc, after.relational_retirement_json);
        defer job.deinit();
        return job.value.phase == .fencing and job.value.retry_generation == 0 and job.value.failure.len == 0 and job.value.verified_owners == 0 and std.mem.eql(u8, &job.value.source_schema_digest, &digest(before.schema_json)) and
            std.mem.eql(u8, before.schema_json, after.schema_json) and std.mem.eql(u8, before.read_schema_json, after.read_schema_json);
    }
    var old = try parse(alloc, before.relational_retirement_json);
    defer old.deinit();
    if (after.relational_retirement_json.len == 0) return !old.value.drop and old.value.phase == .published and before.read_schema_json.len == 0 and
        std.mem.eql(u8, before.schema_json, after.schema_json) and std.mem.eql(u8, after.schema_json, old.value.target_schema_json);
    var next = try parse(alloc, after.relational_retirement_json);
    defer next.deinit();
    const phase = next.value.phase;
    const verified_owners = next.value.verified_owners;
    const failure_changed = !std.mem.eql(u8, next.value.failure, old.value.failure);
    const retry = old.value.failure.len != 0 and next.value.failure.len == 0;
    if (retry) {
        // Replay pre-generation commands only for an unversioned job.
        if (format != .historical or next.value.retry_generation != 0 or old.value.retry_generation != 0) {
            const successor = std.math.add(u64, old.value.retry_generation, 1) catch return false;
            if (next.value.retry_generation != successor) return false;
            next.value.retry_generation = old.value.retry_generation;
        }
    }
    next.value.phase = old.value.phase;
    next.value.failure = old.value.failure;
    next.value.verified_owners = old.value.verified_owners;
    const old_bytes = try std.json.Stringify.valueAlloc(alloc, old.value, .{});
    defer alloc.free(old_bytes);
    const next_bytes = try std.json.Stringify.valueAlloc(alloc, next.value, .{});
    defer alloc.free(next_bytes);
    const diagnostic = failure_changed and phase == old.value.phase and verified_owners == old.value.verified_owners;
    const continuation = !failure_changed and old.value.failure.len == 0 and phase == old.value.phase and
        verified_owners == old.value.verified_owners + 1;
    const phase_advance = !failure_changed and old.value.failure.len == 0 and @backingInt(phase) == @backingInt(old.value.phase) + 1 and
        verified_owners == 0 and (old.value.phase == .ready or old.value.verified_owners + 1 == old.value.owners.len);
    // At ready a whole-table DROP waits for its own topology operation.
    // A constraint-only job must publish the exact prepared replacement.
    // The old decoder also allowed an unchanged schema on this transition.
    if (format == .current and phase_advance and phase == .published and
        (old.value.drop or !std.mem.eql(u8, after.schema_json, old.value.target_schema_json))) return false;
    return std.mem.eql(u8, old_bytes, next_bytes) and
        (diagnostic or continuation or phase_advance) and
        ((old.value.phase == .ready and phase == .published and !old.value.drop and std.mem.eql(u8, after.schema_json, old.value.target_schema_json)) or
            (std.mem.eql(u8, before.schema_json, after.schema_json) and std.mem.eql(u8, before.read_schema_json, after.read_schema_json)));
}

pub fn permitsSchema(alloc: std.mem.Allocator, before: topology.TableRecord, after: topology.TableRecord) !bool {
    if (before.relational_retirement_json.len == 0) return false;
    var job = try parse(alloc, before.relational_retirement_json);
    defer job.deinit();
    if (job.value.phase != .ready or job.value.drop or job.value.failure.len != 0 or !std.mem.eql(u8, job.value.target_schema_json, after.schema_json) or after.relational_retirement_json.len == 0) return false;
    var next = try parse(alloc, after.relational_retirement_json);
    defer next.deinit();
    return next.value.phase == .published and std.mem.eql(u8, &next.value.id, &job.value.id) and try transitionAllowed(alloc, before, after);
}

pub fn permitsMigrationCleanup(alloc: std.mem.Allocator, before: topology.TableRecord, after: topology.TableRecord) !bool {
    if (before.relational_retirement_json.len == 0 or !std.mem.eql(u8, before.relational_retirement_json, after.relational_retirement_json) or
        !std.mem.eql(u8, before.schema_json, after.schema_json) or after.read_schema_json.len != 0 or before.table_id != after.table_id or !std.mem.eql(u8, before.name, after.name)) return false;
    var job = try parse(alloc, before.relational_retirement_json);
    defer job.deinit();
    return job.value.phase == .published and !job.value.drop and std.mem.eql(u8, job.value.target_schema_json, before.schema_json);
}

pub fn permitsDrop(alloc: std.mem.Allocator, table: topology.TableRecord) !bool {
    return permitsDropForApply(alloc, table, .current);
}

pub fn permitsDropForApply(alloc: std.mem.Allocator, table: topology.TableRecord, format: RetryFormat) !bool {
    if (table.relational_retirement_json.len == 0) return false;
    var job = try parse(alloc, table.relational_retirement_json);
    defer job.deinit();
    return job.value.phase == .ready and job.value.drop and (format != .current or job.value.failure.len == 0);
}

/// Run again in the authoritative metadata transaction that installs the
/// barrier: an incoming FK may have been published after API preflight.
pub fn incomingAllowed(alloc: std.mem.Allocator, parent_name: []const u8, source_json: []const u8, job: Job, child_json: []const u8, external: bool) !bool {
    if (child_json.len == 0) return true;
    const Declaration = struct {
        unique_constraints: ?[]const struct { name: []const u8, columns: []const []const u8 } = null,
        foreign_keys: ?[]const struct { parent_table: []const u8, parent_columns: []const []const u8 } = null,
    };
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const owned = arena.allocator();
    const child = try record_reader.parseFromSlice(Declaration, owned, child_json, .{ .ignore_unknown_fields = true });
    const source = try record_reader.parseFromSlice(Declaration, owned, source_json, .{ .ignore_unknown_fields = true });
    const target = try record_reader.parseFromSlice(Declaration, owned, job.target_schema_json, .{ .ignore_unknown_fields = true });
    for (child.value.foreign_keys orelse &.{}) |fk| {
        if (!std.mem.eql(u8, fk.parent_table, parent_name)) continue;
        if (external and job.drop) return false;
        for (source.value.unique_constraints orelse &.{}) |unique| {
            const retained = for (target.value.unique_constraints orelse &.{}) |next| {
                if (std.mem.eql(u8, unique.name, next.name)) break true;
            } else false;
            if (retained or unique.columns.len != fk.parent_columns.len) continue;
            const matching_tuple = for (unique.columns, fk.parent_columns) |left, right| {
                if (!std.mem.eql(u8, left, right)) break false;
            } else true;
            // Equivalent UNIQUE definitions do not retarget existing references
            // from the concrete immutable generation being retired.
            if (matching_tuple) return false;
        }
    }
    return true;
}

pub fn phaseForOwner(phase: Phase) native.Phase {
    return switch (phase) {
        .fencing => .fenced,
        .foreign_keys => .foreign_keys,
        .unique => .unique,
        .ready => .ready,
        .published => .ready,
    };
}

test "relational index publication terminal drop respects failure retry and historical activation" {
    const protocol = @import("topology_protocol.zig");
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const owned = arena.allocator();
    const old = RetryFormat.activated(protocol.index_command_fence_version - 1);
    try std.testing.expectEqual(RetryFormat.retry_generation, old);
    try std.testing.expectEqual(RetryFormat.historical, RetryFormat.activated(protocol.relational_retirement_retry_version - 1));
    try std.testing.expectEqual(RetryFormat.current, RetryFormat.activated(protocol.index_command_fence_version));
    var job: Job = .{
        .id = @splat(1),
        .source_schema_digest = digest("{}"),
        .target_schema_digest = @splat(2),
        .generation_set = @splat(3),
        .generations = &.{@splat(4)},
        .target_schema_json = "{\"version\":2}",
        .owners = &.{.{ .group_id = 1, .range_id = 1, .start = "", .end = "" }},
        .phase = .ready,
        .drop = true,
        .failure = "Unavailable",
    };
    var table: topology.TableRecord = .{ .table_id = 1, .name = "rows", .schema_json = "{}" };
    table.relational_retirement_json = try std.json.Stringify.valueAlloc(owned, job, .{});
    try std.testing.expect(!try permitsDrop(a, table));
    try std.testing.expect(try permitsDropForApply(a, table, old));
    var next = table;
    job.failure = "";
    next.relational_retirement_json = try std.json.Stringify.valueAlloc(owned, job, .{});
    try std.testing.expect(!try transitionAllowedForApply(a, table, next, old));
    try std.testing.expect(!try transitionAllowed(a, table, next));
    job.retry_generation = 1;
    next.relational_retirement_json = try std.json.Stringify.valueAlloc(owned, job, .{});
    try std.testing.expect(try transitionAllowed(a, table, next));
    try std.testing.expect(try permitsDrop(a, next));
    for ([_]bool{ true, false }) |drop| {
        job.drop = drop;
        job.phase = .ready;
        table.relational_retirement_json = try std.json.Stringify.valueAlloc(owned, job, .{});
        job.phase = .published;
        next = table;
        next.relational_retirement_json = try std.json.Stringify.valueAlloc(owned, job, .{});
        try std.testing.expect(try transitionAllowedForApply(a, table, next, old));
        try std.testing.expectError(error.InvalidTableDefinitionReplacement, validateProposal(a, table, next));
        next.schema_json = job.target_schema_json;
        try std.testing.expectEqual(!drop, try transitionAllowed(a, table, next));
    }
}

test "distributed txn retirement barrier cursor is monotonic and preserved by failure retry" {
    const alloc = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const owned = arena.allocator();
    var job: Job = .{
        .id = @splat(1),
        .source_schema_digest = digest("{}"),
        .target_schema_digest = @splat(2),
        .generation_set = @splat(3),
        .generations = &.{@splat(4)},
        .target_schema_json = "{\"version\":2}",
        .owners = &.{
            .{ .group_id = 1, .range_id = 1, .start = "", .end = "a" },
            .{ .group_id = 2, .range_id = 2, .start = "a", .end = "b" },
            .{ .group_id = 3, .range_id = 3, .start = "b", .end = "" },
        },
    };
    var before: topology.TableRecord = .{ .table_id = 1, .name = "rows", .schema_json = "{}", .relational_retirement_json = try std.json.Stringify.valueAlloc(owned, job, .{}) };
    var after = before;
    job.verified_owners = 2;
    after.relational_retirement_json = try std.json.Stringify.valueAlloc(owned, job, .{});
    try std.testing.expect(!try transitionAllowed(alloc, before, after));
    job.verified_owners = 1;
    after.relational_retirement_json = try std.json.Stringify.valueAlloc(owned, job, .{});
    try std.testing.expect(try transitionAllowed(alloc, before, after));
    before = after;
    job.failure = "TransactionTooLarge";
    after.relational_retirement_json = try std.json.Stringify.valueAlloc(owned, job, .{});
    try std.testing.expect(try transitionAllowed(alloc, before, after));
    before = after;
    const failed = before;
    job.failure = "";
    after.relational_retirement_json = try std.json.Stringify.valueAlloc(owned, job, .{});
    try std.testing.expect(try transitionAllowedForApply(alloc, failed, after, .historical));
    try std.testing.expectError(error.InvalidTableDefinitionReplacement, validateProposal(alloc, failed, after));
    try std.testing.expect(!try transitionAllowed(alloc, failed, after));
    job.retry_generation = 2;
    after.relational_retirement_json = try std.json.Stringify.valueAlloc(owned, job, .{});
    try std.testing.expect(!try transitionAllowed(alloc, before, after));
    job.retry_generation = 1;
    job.verified_owners = 0;
    after.relational_retirement_json = try std.json.Stringify.valueAlloc(owned, job, .{});
    try std.testing.expect(!try transitionAllowed(alloc, before, after));
    job.verified_owners = 1;
    after.relational_retirement_json = try std.json.Stringify.valueAlloc(owned, job, .{});
    try std.testing.expect(try transitionAllowed(alloc, before, after));
    // A failure from generation zero cannot be applied after retry.
    try std.testing.expect(!try transitionAllowed(alloc, after, failed));
    const resumed = after;
    job.failure = "TransactionTooLarge";
    after.relational_retirement_json = try std.json.Stringify.valueAlloc(owned, job, .{});
    try std.testing.expect(try transitionAllowed(alloc, resumed, after));
    try std.testing.expect(!try transitionAllowed(alloc, after, resumed));
    job.failure = "";
    after = resumed;
    before = after;
    job.phase = .foreign_keys;
    job.verified_owners = 0;
    after.relational_retirement_json = try std.json.Stringify.valueAlloc(owned, job, .{});
    try std.testing.expect(!try transitionAllowed(alloc, before, after));
    job.phase = .fencing;
    job.verified_owners = 2;
    after.relational_retirement_json = try std.json.Stringify.valueAlloc(owned, job, .{});
    try std.testing.expect(try transitionAllowed(alloc, before, after));
    before = after;
    job.phase = .foreign_keys;
    job.verified_owners = 0;
    after.relational_retirement_json = try std.json.Stringify.valueAlloc(owned, job, .{});
    try std.testing.expect(try transitionAllowed(alloc, before, after));
    job.verified_owners = 3;
    try std.testing.expectError(error.InvalidConstraintRetirement, job.validate());
}
