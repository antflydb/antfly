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

//! Admission of a committed managed checkpoint replacement at the metadata
//! boundary. The signer, range owner and grant revision come from the
//! authenticated prior cut. A replacement never authorizes another table.
const std = @import("std");
const archive = @import("managed_successor_archive.zig");
const pending_change = @import("managed_checkpoint_change.zig");
const pending_work = @import("managed_checkpoint_pending.zig");
const birth = @import("managed_table_birth.zig");
const cohort = @import("managed_replica_cohort.zig");
const file = @import("managed_table_file.zig");
const policy = @import("managed_checkpoint_policy.zig");
const enrollment = @import("store_root_enrollment.zig");
const A = std.mem.Allocator;
const Digest = [32]u8;
const Values = std.StringHashMapUnmanaged([]const u8);

fn optional(reader: anytype, key: []const u8) !?[]const u8 {
    return reader.get(key) catch |err| switch (err) {
        error.NotFound => null,
        else => return err,
    };
}

pub const Replay = struct {
    verified: archive.Verified,

    pub fn deinit(self: *Replay, a: A) void {
        self.verified.deinit(a);
    }

    /// Work keys are local projections. Rebuild only the affected range
    /// after validating the entire authoritative effect.
    pub fn rebuild(self: *const Replay, a: A, txn: anytype) !void {
        return rebuildFiles(a, txn, self.verified.archive.anchors.previous, self.verified.plan);
    }

    pub fn rebuildFiles(a: A, txn: anytype, old: @import("managed_replica_cohort.zig").Cohort, plan: @import("managed_successor_files.zig").Plan) !void {
        const group = old.scope.range.metadata_group_id;
        const departed = old.replicas[@intCast(plan.replacement_slot - 1)].identity;
        var buf: [160]u8 = undefined;
        const key = try file.workKey(&buf, group, departed.store_id, departed.root_incarnation, old.scope.range.group_id);
        txn.delete(key) catch |err| switch (err) {
            error.NotFound => {},
            else => return err,
        };
        for (plan.slots) |slot| try file.indexWork(txn, try file.validateStored(a, group, slot.next.key, slot.next.value));
    }
};

fn requireMutation(txn: anytype, journal: anytype, key: []const u8, previous: ?[]const u8, next: ?[]const u8) !void {
    const old = journal.originals.get(key) orelse return error.InvalidCatalogRecord;
    if (previous) |expected| {
        if (!std.mem.eql(u8, old orelse return error.InvalidCatalogRecord, expected)) return error.InvalidCatalogRecord;
    } else if (old != null) return error.InvalidCatalogRecord;
    const actual = try optional(txn, key);
    if (next) |expected| {
        if (!std.mem.eql(u8, actual orelse return error.InvalidCatalogRecord, expected)) return error.InvalidCatalogRecord;
    } else if (actual != null) return error.InvalidCatalogRecord;
}

/// One standalone publication is one authenticated transition. An HA stream
/// sequence is not a metadata commit index. The signed history carries its
/// own exact committed revision, checked against the independently applied
/// floor. Prior rows are the journal's first-touch images.
pub fn replay(comptime Owner: type, a: A, txn: anytype, group: u64, journal: anytype) !?Replay {
    var floor_buf: [96]u8 = undefined;
    const floors = try policy.keyPrefix(&floor_buf, group);
    var archive_buf: [archive.max_key_bytes]u8 = undefined;
    const records = try archive.prefix(&archive_buf, group);
    var header: ?policy.Activation = null;
    var appended: usize = 0;
    var changes = journal.originals.iterator();
    while (changes.next()) |change| {
        const key = change.key_ptr.*;
        if (std.mem.startsWith(u8, key, records)) {
            if (change.value_ptr.* != null) return error.InvalidCatalogRecord;
            appended += 1;
        } else if (std.mem.startsWith(u8, key, floors)) {
            const bytes = (try optional(txn, key)) orelse return error.InvalidCatalogRecord;
            const prior = change.value_ptr.* orelse continue;
            if (std.mem.eql(u8, bytes, prior)) continue;
            if (header != null) return error.InvalidCatalogRecord;
            const next = try policy.decodeSnapshotRow(floors, key, bytes);
            try policy.requireRetained(next.scope, prior, bytes, next.revision);
            header = next;
        }
    }
    if (appended == 0 and header == null) return null;
    const published = header orelse return error.InvalidCatalogRecord;
    if (appended == 0 or appended > 1 + archive.max_rows_per_transition) return error.InvalidCatalogRecord;
    var buf: [192]u8 = undefined;
    const data = published.scope.data_group;
    const roster = try txn.get(try cohort.key(&buf, group, data));
    var verified = try archive.read(a, txn, .{
        .metadata_group = group,
        .published = published,
        .roster = roster,
        .snapshot_index = published.revision,
    });
    errdefer verified.deinit(a);
    const anchors = verified.archive.anchors;
    if (appended != verified.row_count + @as(usize, @intFromBool(verified.previous() == null))) return error.InvalidCatalogRecord;
    try requireMutation(txn, journal, try policy.key(&buf, group, data), &try anchors.predecessor.encode(), &try published.encode());

    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    var before = journal.beforeReader();
    const expected = try Owner.planManagedSuccessorPublication(arena.allocator(), &before, verified.decision, verified.current(), verified.plan, null);
    inline for (.{ expected.cohort, expected.pending, expected.publication }) |row|
        try requireMutation(txn, journal, row.key, row.previous, row.next);
    for (verified.plan.slots) |slot| {
        if (std.mem.eql(u8, slot.previous.key, slot.next.key)) {
            try requireMutation(txn, journal, slot.next.key, slot.previous.value, slot.next.value);
        } else {
            try requireMutation(txn, journal, slot.previous.key, slot.previous.value, null);
            try requireMutation(txn, journal, slot.next.key, null, slot.next.value);
        }
    }
    // All required addresses were independently checked above. Exclude
    // additional reservations, changed sibling installations, registrations
    // and unrelated grants smuggled inside this one exact publication.
    var file_buf: [128]u8 = undefined;
    const file_prefix = try file.prefix(&file_buf, group);
    var roster_buf: [128]u8 = undefined;
    const roster_prefix = try cohort.prefix(&roster_buf, group);
    var root_buf: [128]u8 = undefined;
    const roots = try enrollment.prefix(&root_buf, group);
    var managed: usize = 0;
    var keys = journal.originals.keyIterator();
    while (keys.next()) |key| {
        if (try archive.decodeKey(group, key.*)) |address| {
            if (!verified.ownsAddress(address)) return error.InvalidCatalogRecord;
        } else if (std.mem.startsWith(u8, key.*, floors)) {
            if (!std.mem.eql(u8, key.*, try policy.key(&buf, group, data))) return error.InvalidCatalogRecord;
        } else if (try birth.rangeFromKey(key.*, group) != null or std.mem.startsWith(u8, key.*, roots)) {
            return error.InvalidCatalogRecord;
        } else if (std.mem.startsWith(u8, key.*, file_prefix) or std.mem.startsWith(u8, key.*, roster_prefix) or
            try birth.tableFromKey(key.*, group) != null or try birth.Publication.tableFromKey(key.*, group) != null)
        {
            managed += 1;
        }
    }
    if (managed != 4 + verified.plan.slots.len) return error.InvalidCatalogRecord;
    return .{ .verified = verified };
}

/// A serving installation may change after an authenticated replacement.
/// The original range reservation, field policy, namespace owner, catalog
/// epoch and command fence cannot change with it. Grants can advance in
/// intervening commands, but a snapshot cannot resurrect an earlier grant.
fn retainPublication(a: A, before: []const u8, after: []const u8, moved: bool) !void {
    var old = try birth.Publication.decode(a, before);
    const next = try birth.Publication.decode(a, after);
    if (moved) old.installation = next.installation;
    if (!old.sameInstallation(next) or next.grant_revision < old.grant_revision) return error.InvalidMetadataSnapshot;
}

fn retainAuthority(a: A, before: []const u8, after: []const u8, moved: bool) !void {
    if (std.mem.eql(u8, before, after)) return;
    const old = try birth.checked(a, before);
    defer old.deinit();
    const proposed = try birth.checked(a, after);
    defer proposed.deinit();
    var next = proposed.value;
    if (old.value.serving_installation != null and
        (next.serving_installation == null or (!moved and !std.meta.eql(old.value.serving_installation, next.serving_installation))))
        return error.InvalidMetadataSnapshot;
    next.serving_installation = old.value.serving_installation;
    const original = try std.json.Stringify.valueAlloc(a, old.value, .{});
    defer a.free(original);
    const expected = try std.json.Stringify.valueAlloc(a, next, .{});
    defer a.free(expected);
    if (!std.mem.eql(u8, original, expected)) return error.InvalidMetadataSnapshot;
}

pub const Retention = struct {
    /// Only prior keys with authenticated equivalents in the incoming
    /// history can leave their old addresses. All other pin checks stand.
    archived: std.StringHashMapUnmanaged(void) = .empty,

    pub fn deinit(self: *Retention, a: A) void {
        self.archived.deinit(a);
    }

    /// Call after validating the complete incoming snapshot. Index just the
    /// managed rows, borrowing the buffers of the two pinned catalog images.
    pub fn check(a: A, group: u64, existing: anytype, incoming: anytype) !Retention {
        var result: Retention = .{};
        errdefer result.deinit(a);
        if (existing.len == 0) return result;
        var history_buf: [archive.max_key_bytes]u8 = undefined;
        const records = try archive.prefix(&history_buf, group);
        var floor_buf: [96]u8 = undefined;
        const floors = try policy.keyPrefix(&floor_buf, group);
        var range_buf: [128]u8 = undefined;
        const ranges = try birth.rangePrefix(&range_buf, group);
        var pending_buf: [128]u8 = undefined;
        const pending = try birth.prefix(&pending_buf, group);
        var publication_buf: [128]u8 = undefined;
        const publications = try birth.Publication.prefix(&publication_buf, group);
        var progress_buf: [pending_change.max_key_bytes]u8 = undefined;
        const progress = try pending_change.prefix(&progress_buf, group);
        const relevant = [_][]const u8{ records, floors, ranges, pending, publications, progress };
        const present = outer: for (existing) |row| {
            for (relevant) |prefix| if (std.mem.startsWith(u8, row.key, prefix)) break :outer true;
        } else false;
        if (!present) return result;
        var values: Values = .empty;
        defer values.deinit(a);
        for (incoming) |row| {
            for (relevant) |prefix| if (std.mem.startsWith(u8, row.key, prefix)) {
                const entry = try values.getOrPut(a, row.key);
                if (entry.found_existing) return error.InvalidMetadataSnapshot;
                entry.value_ptr.* = row.value;
                break;
            };
        }
        try archive.requireSnapshotRetains(group, existing, &values);
        try pending_work.requireRetained(a, group, existing, &values);
        var changed: std.AutoHashMapUnmanaged(u64, policy.Activation) = .empty;
        defer changed.deinit(a);
        var buf: [archive.max_key_bytes]u8 = undefined;
        for (existing) |row| {
            if (std.mem.startsWith(u8, row.key, ranges)) {
                if (!std.mem.eql(u8, values.get(row.key) orelse return error.InvalidMetadataSnapshot, row.value))
                    return error.InvalidMetadataSnapshot;
                continue;
            }
            const data = (try policy.dataGroupForKey(floors, row.key)) orelse continue;
            const old = try policy.decodeSnapshotRow(floors, row.key, row.value);
            const next_raw = values.get(row.key) orelse return error.InvalidMetadataSnapshot;
            const next = try policy.decodeSnapshotRow(floors, row.key, next_raw);
            if (!std.meta.eql(old.scope, next.scope) or next.revision < old.revision) return error.InvalidMetadataSnapshot;
            if (old.revision == next.revision) {
                if (!std.meta.eql(old, next)) return error.InvalidMetadataSnapshot;
                continue;
            }
            const origin: archive.Address = .{ .data = data, .revision = 0, .part = 0 };
            if (!std.meta.eql(next.cohort, old.cohort) or values.contains(try origin.key(&buf, group)))
                try changed.put(a, data, old);
        }
        var resealed: std.AutoHashMapUnmanaged(u64, void) = .empty;
        defer resealed.deinit(a);
        if (changed.count() != 0) {
            // An archived predecessor may have renewed its receipt before
            // handoff. Borrow the original owner's enrollment and verifier
            // from this same snapshot, including for a departed voter.
            var root_buf: [128]u8 = undefined;
            const roots = try enrollment.prefix(&root_buf, group);
            for (incoming) |row| {
                if (!std.mem.startsWith(u8, row.key, roots)) continue;
                const entry = try values.getOrPut(a, row.key);
                if (entry.found_existing) return error.InvalidMetadataSnapshot;
                entry.value_ptr.* = row.value;
            }
            var roster_buf: [128]u8 = undefined;
            const roster = try cohort.prefix(&roster_buf, group);
            var file_buf: [128]u8 = undefined;
            const files = try file.prefix(&file_buf, group);
            var found: usize = 0;
            for (existing) |row| {
                if (std.mem.startsWith(u8, row.key, roster)) {
                    const data = try std.fmt.parseInt(u64, row.key[roster.len..], 16);
                    const old = changed.get(data) orelse continue;
                    try archive.requireArchivedRoster(&values, group, old, row.value);
                    const members = try cohort.checked(a, row.value);
                    defer members.deinit();
                    const scope = members.value.scope.range;
                    if (scope.group_id != data or scope.metadata_group_id != group) return error.InvalidMetadataSnapshot;
                    try resealed.put(a, scope.namespace.table_id, {});
                    found += 1;
                } else if (std.mem.startsWith(u8, row.key, files)) {
                    const previous = try file.validateStored(a, group, row.key, row.value);
                    const old = changed.get(previous.plan.group.group_id) orelse continue;
                    try archive.requireArchivedFile(a, &values, group, old, row.key, row.value);
                } else continue;
                try result.archived.put(a, row.key, {});
            }
            if (found != changed.count()) return error.InvalidMetadataSnapshot;
        }
        for (existing) |row| {
            if (try birth.Publication.tableFromKey(row.key, group)) |id| {
                try retainPublication(a, row.value, values.get(row.key) orelse return error.InvalidMetadataSnapshot, resealed.contains(id));
            } else if (try birth.tableFromKey(row.key, group)) |id| {
                try retainAuthority(a, row.value, values.get(row.key) orelse return error.InvalidMetadataSnapshot, resealed.contains(id));
            }
        }
        return result;
    }
};

/// File and roster signatures alone do not establish a serving table. Require
/// its independent range claim and matching authorization seal on both Raft
/// imports and native standby checkpoints. The regular managed-table verifier
/// also checks the catalog definition, every sibling and installation digest.
pub fn requireOwner(a: A, reader: anytype, group: u64, cluster: Digest, data: u64) !void {
    _ = try ownerWrapping(a, reader, group, cluster, data);
}

pub fn ownerWrapping(a: A, reader: anytype, group: u64, cluster: Digest, data: u64) !?Digest {
    var buf: [192]u8 = undefined;
    const claim = try birth.RangeReservation.decode(try reader.get(try birth.rangeKey(&buf, group, data)));
    const parsed = try birth.checked(a, try reader.get(try birth.keyForTable(&buf, group, claim.table_id)));
    defer parsed.deinit();
    const pending = parsed.value;
    const selected = pending.serving_installation orelse return error.InvalidMetadataSnapshot;
    const publication = try birth.Publication.decode(a, try reader.get(try birth.Publication.key(&buf, group, claim.table_id)));
    const principal = pending.definition.policy;
    if (pending.group != group or !pending.reserve_ranges or !std.meta.eql(pending.cluster, cluster) or
        claim.table_id != principal.table_id or claim.shard >= publication.ranges or publication.table_id != principal.table_id or
        publication.catalog_epoch != principal.catalog_epoch or !std.meta.eql(publication.policy_id, principal.id) or
        !std.meta.eql(publication.installation, selected))
        return error.InvalidMetadataSnapshot;
    const pins = principal.initial_wrapping_keys orelse return null;
    return try @import("antfly_local_sources").common_config.primary_key_policy.managedReplicaWrappingDigest(pins.file, pins.field);
}

/// The native checkpoint cursor is unique and sorted by data group. Count
/// one range at a time and point-read its authenticated chain. No list of
/// ciphertexts, file rows or key names is retained for the whole checkpoint.
pub fn verifyCheckpoint(a: A, txn: anytype, cursor: anytype, group: u64, cluster: Digest) !void {
    var buf: [archive.max_key_bytes]u8 = undefined;
    const records = try archive.prefix(&buf, group);
    var entry = try cursor.seekAtOrAfter(records);
    var data: u64 = 0;
    var count: usize = 0;
    while (entry) |row| : (entry = try cursor.next()) {
        if (!std.mem.startsWith(u8, row.key, records)) break;
        const addr = (try archive.decodeKey(group, row.key)) orelse return error.InvalidMetadataSnapshot;
        if (row.value.len == 0 or row.value.len > archive.max_value_bytes) return error.InvalidMetadataSnapshot;
        if (addr.data != data) {
            if (data != 0) try archive.validateSnapshotRange(a, txn, group, cluster, std.math.maxInt(u64), data, count);
            try requireOwner(a, txn, group, cluster, addr.data);
            data = addr.data;
            count = 0;
        }
        count += 1;
    }
    if (data != 0) try archive.validateSnapshotRange(a, txn, group, cluster, std.math.maxInt(u64), data, count);
}
