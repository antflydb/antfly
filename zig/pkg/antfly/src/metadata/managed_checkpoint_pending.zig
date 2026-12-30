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

//! Verify recoverable, uncommitted checkpoint work independently of live
//! process identities. Only the publication path may decide whether the
//! original reporters are still current.
const std = @import("std");
const signing = @import("antfly_local_sources").storage_db_root_signing_identity;
const archive = @import("managed_successor_archive.zig");
const admission = @import("managed_successor_admission.zig");
const change = @import("managed_checkpoint_change.zig");
const successor = @import("managed_checkpoint_successor.zig");
const policy = @import("managed_checkpoint_policy.zig");
const cohort = @import("managed_replica_cohort.zig");
const files = @import("managed_successor_files.zig");
const table_file = @import("managed_table_file.zig");
const birth = @import("managed_table_birth.zig");
const hybrid = @import("hybrid_proof.zig");
const enrollment = @import("store_root_enrollment.zig");
const activation = @import("../raft/transport/managed_checkpoint_activation.zig");
const A = std.mem.Allocator;
const Digest = [32]u8;
const max_rows = 2 + 2 * cohort.max_replicas;

pub const Bounds = struct {
    group: u64,
    cluster: Digest,
    revision: u64,
    snapshot_index: u64 = std.math.maxInt(u64),
};

fn canonical(a: A, reader: anytype, group: u64, address: change.Address, value: anytype) !void {
    const bytes = try std.json.Stringify.valueAlloc(a, value, .{});
    defer a.free(bytes);
    const stored = (try address.read(reader, group)) orelse return error.IncompleteCheckpointActivation;
    if (!std.mem.eql(u8, stored, bytes)) return error.InvalidCheckpointActivation;
}

const State = struct {
    start: change.Start,
    authority: change.Authority,
    candidates: []const ?files.Installation,
    ballot: ?change.StoredBallot,
    ref: change.Reference,
    rows: usize,
};

/// Resolve only an already committed ballot. The repository of signed
/// installations and the original reporters must still reproduce its cut.
/// This historical read cannot issue a vote or authorize publication.
pub fn inspectCollected(a: A, reader: anytype, bounds: Bounds, ref: change.Reference, initial_wrapping: ?Digest, progress: *change.Progress) !void {
    const state = try load(a, a, reader, bounds, ref.data_group, initial_wrapping);
    if (!std.meta.eql(state.ref, ref)) return error.CheckpointActivationChanged;
    const saved = state.ballot orelse return error.IncompleteCheckpointActivation;
    const submitted: change.Command = .{ .collect = .{ .ref = ref, .ballot = saved.ballot } };
    const encoded = try std.json.Stringify.valueAlloc(a, submitted, .{});
    progress.collected_sha256 = change.Progress.commandDigest(encoded);
    progress.decision = saved.ballot.decision;
    progress.installed = @intCast(state.candidates.len);
}

/// Resolve the original floor and both retained enrollments before reading
/// a candidate as evidence. Missing candidates have no reporter authority.
/// After a restart a staged receipt and vote may still be historically valid,
/// even when no current process can act as their signer.
fn load(a: A, owner: A, reader: anytype, bounds: Bounds, data: u64, initial_wrapping: ?Digest) !State {
    const group = bounds.group;
    var buf: [192]u8 = undefined;
    const floor = try policy.Activation.decode(try reader.get(try policy.key(&buf, group, data)));
    if (!std.meta.eql(floor.scope.metadata_incarnation, bounds.cluster) or floor.scope.data_group != data or
        floor.revision > bounds.snapshot_index or bounds.revision > bounds.snapshot_index) return error.CheckpointActivationChanged;
    // The initial activation can follow a catalog-neutral metadata entry.
    const latest = @max(floor.revision, bounds.revision);
    const raw = try reader.get(try cohort.key(&buf, group, data));
    if (raw.len == 0 or raw.len > cohort.max_bytes or !std.meta.eql(cohort.durableDigest(raw), floor.cohort))
        return error.CheckpointActivationChanged;
    const parsed = try cohort.checked(a, raw);
    defer parsed.deinit();
    const previous: cohort.Cohort = .{
        .scope = parsed.value.scope,
        .replicas = try owner.dupe(cohort.Replica, parsed.value.replicas),
    };
    const start = (try change.readStart(owner, reader, group, data)) orelse return error.IncompleteCheckpointActivation;
    if (!std.meta.eql(start.predecessor, floor) or start.authorized_revision > latest or
        !std.meta.eql(start.next.scope, previous.scope) or start.next.replicas.len != previous.replicas.len)
        return error.CheckpointActivationChanged;
    try canonical(a, reader, group, .{ .data = data, .part = .start }, start);
    const n = previous.replicas.len;
    const candidates = try owner.alloc(?files.Installation, n);
    const voters = try owner.alloc(activation.Voter, n);
    const keys = try owner.alloc(signing.PqPublicKey, n);
    var installed: usize = 0;
    for (start.next.replicas, voters, keys, candidates, 1..) |*member, *voter, *key, *candidate, slot| {
        const id = member.identity;
        const retained = (try hybrid.retainedRootVerifier(a, reader, group, id, true)) orelse return error.InvalidCheckpointVerifier;
        key.* = retained.*;
        const addr: change.Address = .{ .data = data, .slot = slot, .part = .file };
        candidate.* = try change.readCandidate(owner, reader, group, addr);
        if (candidate.*) |*evidence| {
            try canonical(a, reader, group, addr, evidence.*);
            installed += 1;
        }
        voter.* = .{
            .node = id.node_id,
            .store = id.store_id,
            .physical_root = id.root_incarnation,
            .reporter = if (candidate.*) |*evidence| evidence.placement.reporter_incarnation else member.reporter_incarnation,
            .classical_key = id.public_key,
            .pq_key_id = member.activation_key_id,
        };
    }
    const saved = try change.readStoredBallot(owner, reader, group, start);
    const revision = if (saved) |*record| record.ballot.decision.cut.catalog_revision else start.authorized_revision;
    if (revision > latest) return error.CheckpointActivationChanged;
    const authority: change.Authority = .{
        .current = floor,
        .previous = previous,
        .catalog_revision = revision,
        .commit_index = 0,
        .voters = voters,
        .keys = keys,
    };
    var current = try change.resolve(group, start, authority);
    try archive.requireSuccessor(reader, group, floor, start.generation, start.sealed);
    const pins = try archive.inheritedWrapping(a, reader, group, floor, n, .{ .digest = initial_wrapping });
    defer a.free(pins);
    const operation = try files.pendingOperation(a, reader, current, candidates, pins);
    var count = 1 + installed;
    if (saved) |*record| {
        if (installed != n) return error.IncompleteCheckpointActivation;
        try canonical(a, reader, group, .{ .data = data, .part = .ballot }, record.*);
        count += 1;
        const decision = record.ballot.decision;
        const original = try owner.dupe(activation.Voter, voters);
        const recipients = try owner.alloc(successor.Recipient, n);
        var refreshing = false;
        for (original, record.reporters, candidates, recipients) |*voter, reporter, *candidate, *recipient| {
            refreshing = refreshing or voter.reporter != reporter;
            voter.reporter = reporter;
            recipient.* = candidate.*.?.recipient();
        }
        current.voters = original;
        current.membership = decision.membership;
        current.target = try successor.Target.init(decision.target.converted, original, recipients);
        try decision.validate(a, current);
        for (original, 1..) |voter, slot| {
            const addr: change.Address = .{ .data = data, .slot = slot, .part = .approval };
            const bytes = (try addr.read(reader, group)) orelse continue;
            // A reissued receipt cleared all approvals for the old voter
            // set. A mere change of the running process did not.
            if (refreshing) return error.CheckpointActivationChanged;
            const proof = try activation.Approval.decode(bytes);
            _ = try decision.verifyApproval(current, voter.node, &proof);
            count += 1;
        }
    } else {
        for (1..n + 1) |slot| {
            const addr: change.Address = .{ .data = data, .slot = slot, .part = .approval };
            if (try addr.read(reader, group) != null) return error.IncompleteCheckpointActivation;
        }
    }
    return .{
        .start = start,
        .authority = authority,
        .candidates = candidates,
        .ballot = saved,
        .ref = .{ .data_group = data, .operation = operation },
        .rows = count,
    };
}

fn requireRange(a: A, reader: anytype, bounds: Bounds, data: u64, rows: usize) !void {
    if (rows == 0 or rows > max_rows) return error.InvalidMetadataSnapshot;
    const initial_wrapping = try admission.ownerWrapping(a, reader, bounds.group, bounds.cluster, data);
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const state = try load(a, arena.allocator(), reader, bounds, data, initial_wrapping);
    if (state.rows != rows) return error.InvalidMetadataSnapshot;
}

/// The snapshot owner has already rejected duplicate addresses. Count each
/// range to reject additional slots, dangling ballots and unowned approvals.
pub fn validateSnapshot(a: A, reader: anytype, bounds: Bounds, rows: anytype) !void {
    var counts: std.AutoHashMapUnmanaged(u64, usize) = .empty;
    defer counts.deinit(a);
    for (rows) |row| {
        const address = (try change.decodeKey(bounds.group, row.key)) orelse continue;
        if (row.value.len == 0 or row.value.len > change.max_command_bytes) return error.InvalidMetadataSnapshot;
        const count = try counts.getOrPut(a, address.data);
        if (!count.found_existing) count.value_ptr.* = 0;
        count.value_ptr.* += 1;
        if (count.value_ptr.* > max_rows) return error.InvalidMetadataSnapshot;
    }
    var groups = counts.iterator();
    while (groups.next()) |entry| try requireRange(a, reader, bounds, entry.key_ptr.*, entry.value_ptr.*);
}

/// Sorted native checkpoints need memory for only one pending range.
pub fn verifyCheckpoint(a: A, txn: anytype, cursor: anytype, bounds: Bounds) !void {
    var buf: [change.max_key_bytes]u8 = undefined;
    const records = try change.prefix(&buf, bounds.group);
    var row = try cursor.seekAtOrAfter(records);
    var data: u64 = 0;
    var count: usize = 0;
    while (row) |entry| : (row = try cursor.next()) {
        if (!std.mem.startsWith(u8, entry.key, records)) break;
        const address = (try change.decodeKey(bounds.group, entry.key)) orelse return error.InvalidMetadataSnapshot;
        if (entry.value.len == 0 or entry.value.len > change.max_command_bytes) return error.InvalidMetadataSnapshot;
        if (data != address.data) {
            if (data != 0) try requireRange(a, txn, bounds, data, count);
            data = address.data;
            count = 0;
        }
        count += 1;
        if (count > max_rows) return error.InvalidMetadataSnapshot;
    }
    if (data != 0) try requireRange(a, txn, bounds, data, count);
}

fn requireChanges(txn: anytype, journal: anytype, count: usize, plan: *const change.Plan) !void {
    if (plan.changes.items.len != count) return error.InvalidCatalogRecord;
    for (plan.changes.items) |mutation| {
        if (!journal.originals.contains(mutation.key)) return error.InvalidCatalogRecord;
        const actual = txn.get(mutation.key) catch |err| switch (err) {
            error.NotFound => null,
            else => return err,
        };
        if (mutation.value) |required| {
            if (!std.mem.eql(u8, required, actual orelse return error.InvalidCatalogRecord)) return error.InvalidCatalogRecord;
        } else if (actual != null) return error.InvalidCatalogRecord;
    }
}

/// The independently authenticated final archive has already been checked
/// against the old table, new file projections and grant cut. Require the
/// exact prior work to be consumed and all of its rows to be removed.
fn finish(a: A, txn: anytype, journal: anytype, group: u64, data: u64, count: usize, verified: *const archive.Verified) !void {
    const current = verified.current();
    if (data != current.predecessor.scope.data_group or count != 2 + 2 * current.voters.len)
        return error.InvalidCatalogRecord;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const owner = arena.allocator();
    var before = journal.beforeReader();
    const start = (try change.readStart(owner, &before, group, data)) orelse return error.IncompleteCheckpointActivation;
    const saved = (try change.readStoredBallot(owner, &before, group, start)) orelse return error.IncompleteCheckpointActivation;
    if (saved.reporters.len != current.voters.len) return error.IncompleteCheckpointActivation;
    for (saved.reporters, current.voters) |reporter, voter| if (reporter != voter.reporter) return error.CheckpointActivationChanged;
    const authority: change.Authority = .{
        .current = current.predecessor,
        .previous = current.previous,
        .catalog_revision = current.catalog_revision,
        .commit_index = verified.archive.anchors.published.revision,
        .voters = current.voters,
        .keys = current.keys,
    };
    const command: change.Command = .{ .publish = .{
        .ref = .{ .data_group = data, .operation = (try current.replacement().prepare(a)).operation },
        .decision = verified.decision,
    } };
    const plan = try change.prepare(owner, &before, group, authority, start, &command);
    try requireChanges(txn, journal, count, &plan);
    const publication = plan.publication orelse return error.InvalidCatalogRecord;
    if (!std.mem.eql(u8, publication.source_manifest, verified.archive.source_manifest) or
        !std.mem.eql(u8, publication.converted_manifest, verified.archive.converted_manifest))
        return error.CheckpointActivationChanged;
    for (publication.installations) |*candidate|
        try archive.requireArchivedCandidate(a, txn, group, current.predecessor, candidate, true);
    const proof = try @import("managed_checkpoint_history.zig").encode(a, verified.decision, .{
        .current = current,
        .previous_keys = verified.archive.anchors.previous_keys,
        .published = publication.published,
    }, publication.approvals);
    defer a.free(proof);
    if (!std.mem.eql(u8, proof, verified.archive.record)) return error.CheckpointActivationChanged;
}

fn reconstruct(reader: anytype, group: u64, address: change.Address, state: *const State) !change.Command {
    if (address.slot > state.candidates.len) return error.InvalidCheckpointActivation;
    return switch (address.part) {
        .start => .{ .start = state.start },
        .file => .{ .install = .{
            .ref = state.ref,
            .candidate = state.candidates[@intCast(address.slot - 1)] orelse return error.InvalidCheckpointActivation,
        } },
        .ballot => .{ .collect = .{
            .ref = state.ref,
            .ballot = (state.ballot orelse return error.IncompleteCheckpointActivation).ballot,
        } },
        .approval => .{ .approve = .{
            .ref = state.ref,
            .cut = (state.ballot orelse return error.IncompleteCheckpointActivation).ballot.decision.cut,
            .node = state.authority.voters[@intCast(address.slot - 1)].node,
            .proof = try activation.Approval.decode((try address.read(reader, group)) orelse return error.IncompleteCheckpointActivation),
        } },
    };
}

pub fn touched(journal: anytype, group: u64) !bool {
    var buf: [change.max_key_bytes]u8 = undefined;
    const records = try change.prefix(&buf, group);
    var keys = journal.originals.keyIterator();
    while (keys.next()) |key| if (std.mem.startsWith(u8, key.*, records)) return true;
    return false;
}

/// A single pre-publication command writes one new value and may clear
/// earlier approvals. Re-run its planning against the first-touch reader
/// and compare the exact mutation set. Raw deletes alone never cancel work.
pub fn replay(a: A, txn: anytype, journal: anytype, bounds: Bounds, published: ?*const archive.Verified) !void {
    const group = bounds.group;
    var count: usize = 0;
    var data: u64 = 0;
    var added: ?change.Address = null;
    var buf: [192]u8 = undefined;
    var keys = journal.originals.keyIterator();
    while (keys.next()) |key| {
        const address = (try change.decodeKey(group, key.*)) orelse {
            if (published == null and (try birth.rangeFromKey(key.*, group) != null or
                try birth.tableFromKey(key.*, group) != null or try birth.Publication.tableFromKey(key.*, group) != null or
                table_file.isRecordKey(key.*) or enrollment.recordParent(key.*) != null or
                std.mem.startsWith(u8, key.*, try cohort.prefix(&buf, group)) or
                std.mem.startsWith(u8, key.*, try policy.keyPrefix(&buf, group)))) return error.InvalidCatalogRecord;
            continue;
        };
        if (data != 0 and address.data != data) return error.InvalidCatalogRecord;
        data = address.data;
        count += 1;
        if (count > max_rows) return error.InvalidCatalogRecord;
        if (try address.read(txn, group) != null) {
            if (added != null) return error.InvalidCatalogRecord;
            added = address;
        }
    }
    if (published) |verified| {
        if (added != null or verified.decision.cut.catalog_revision != @max(bounds.revision, verified.decision.predecessor.revision))
            return error.InvalidCatalogRecord;
        return finish(a, txn, journal, group, data, count, verified);
    }
    const address = added orelse return error.InvalidCatalogRecord;
    const initial_wrapping = try admission.ownerWrapping(a, txn, group, bounds.cluster, data);
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const owner = arena.allocator();
    const state = try load(a, owner, txn, bounds, data, initial_wrapping);
    const command = try reconstruct(txn, group, address, &state);
    var before = journal.beforeReader();
    const prior = try change.readStart(owner, &before, group, data);
    // A fresh HA command must meet the independent revision at replay.
    // A snapshot may contain older work still waiting to be refreshed.
    var authority = state.authority;
    authority.catalog_revision = @max(bounds.revision, authority.current.revision);
    const plan = try change.prepare(owner, &before, group, authority, prior, &command);
    try requireChanges(txn, journal, count, &plan);
}

/// A local intent can disappear only through its own already-verified
/// publication. Snapshot jumps across several replacements use the immediate
/// successor, not whichever cohort happens to be active at the terminal cut.
fn requirePublished(a: A, reader: anytype, group: u64, start: change.Start, prior: ?change.StoredBallot) !void {
    const decision = try archive.archivedDecision(reader, group, start.predecessor);
    const roster = try std.json.Stringify.valueAlloc(a, start.next, .{});
    defer a.free(roster);
    if (decision.authorized_revision != start.authorized_revision or decision.membership.generation != start.generation or
        !std.meta.eql(decision.sealed, start.sealed) or !std.meta.eql(decision.cut.cohort, cohort.durableDigest(roster)))
        return error.CheckpointActivationChanged;
    if (prior) |*saved| try change.requireRefresh(decision, saved.ballot.decision);
}

fn retainRange(a: A, before: anytype, after: anytype, group: u64, data: u64) !void {
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const owner = arena.allocator();
    const start = (try change.readStart(owner, before, group, data)) orelse return error.InvalidMetadataSnapshot;
    const previous = try change.readStoredBallot(owner, before, group, start);
    const addr: change.Address = .{ .data = data, .part = .start };
    const raw = (try addr.read(before, group)) orelse return error.InvalidMetadataSnapshot;
    const pending = if (try addr.read(after, group)) |bytes| std.mem.eql(u8, raw, bytes) else false;
    var cleared = false;
    if (!pending) {
        try requirePublished(a, after, group, start, previous);
    } else if (previous) |*saved| {
        const next = (try change.readStoredBallot(owner, after, group, start)) orelse return error.InvalidMetadataSnapshot;
        try change.requireRefresh(next.ballot.decision, saved.ballot.decision);
        cleared = !std.meta.eql(saved.ballot.decision, next.ballot.decision);
    }
    const n = start.next.replicas.len;
    for (1..n + 1) |slot| {
        const file_key: change.Address = .{ .data = data, .slot = slot, .part = .file };
        const old = (try change.readCandidate(owner, before, group, file_key)) orelse continue;
        if (!pending) {
            try archive.requireArchivedCandidate(a, after, group, start.predecessor, &old, false);
            continue;
        }
        const next = (try change.readCandidate(owner, after, group, file_key)) orelse return error.InvalidMetadataSnapshot;
        if (!std.meta.eql(old.offer.plan, next.offer.plan) or !std.meta.eql(old.recipient(), next.recipient()))
            return error.InvalidMetadataSnapshot;
        if (old.placement.reporter_incarnation != next.placement.reporter_incarnation) {
            cleared = true;
        } else if (!std.meta.eql(old, next)) return error.InvalidMetadataSnapshot;
    }
    if (!pending or cleared) return;
    for (1..n + 1) |slot| {
        const vote: change.Address = .{ .data = data, .slot = slot, .part = .approval };
        const old = (try vote.read(before, group)) orelse continue;
        const next = (try vote.read(after, group)) orelse return error.InvalidMetadataSnapshot;
        if (!std.mem.eql(u8, old, next)) return error.InvalidMetadataSnapshot;
    }
}

/// The incoming snapshot has already authenticated its complete archive,
/// current files and pending work. Index prior pending bytes by reference.
pub fn requireRetained(a: A, group: u64, existing: anytype, incoming: anytype) !void {
    var buf: [change.max_key_bytes]u8 = undefined;
    const records = try change.prefix(&buf, group);
    var prior: std.StringHashMapUnmanaged([]const u8) = .empty;
    defer prior.deinit(a);
    for (existing) |row| {
        if (!std.mem.startsWith(u8, row.key, records)) continue;
        const item = try prior.getOrPut(a, row.key);
        if (item.found_existing) return error.InvalidMetadataSnapshot;
        item.value_ptr.* = row.value;
    }
    var keys = prior.keyIterator();
    while (keys.next()) |key| {
        const address = (try change.decodeKey(group, key.*)) orelse return error.InvalidMetadataSnapshot;
        if (address.part == .start) {
            try retainRange(a, archive.indexed(&prior), archive.indexed(incoming), group, address.data);
        } else if (!prior.contains(try (change.Address{ .data = address.data, .part = .start }).key(&buf, group))) {
            return error.InvalidMetadataSnapshot;
        }
    }
}

pub const testing = if (@import("builtin").is_test) struct {
    /// Preserve the historical decision while the new process signs its
    /// unchanged receipt. Votes are cleared on a receipt refresh and may
    /// only resume once the ballot has bound the new reporter set.
    pub fn testRefresh(a: A, base: anytype, commit: archive.Commit, roots: []const signing.State, pq: []const signing.PqIdentity) !void {
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const owner = arena.allocator();
        const t = std.testing;
        const c = commit.current;
        const group = c.previous.scope.range.metadata_group_id;
        const data = c.predecessor.scope.data_group;
        const bounds: Bounds = .{ .group = group, .cluster = c.predecessor.scope.metadata_incarnation, .revision = c.catalog_revision };
        const prior = try load(a, owner, base, bounds, data, null);
        try t.expectEqual(2 + 2 * c.voters.len, prior.rows);
        var stale_bounds = bounds;
        stale_bounds.snapshot_index = c.catalog_revision - 1;
        try t.expectError(error.CheckpointActivationChanged, load(a, owner, base, stale_bounds, data, null));
        var mismatched: Digest = @splat(242);
        if (std.meta.eql(mismatched, prior.candidates[1].?.wrapping_sha256)) mismatched[0] ^= 1;
        try t.expectError(error.StoreRootEnrollmentChanged, load(a, owner, base, bounds, data, mismatched));
        var revised = base.*;
        revised.alloc = owner;
        revised.rows = .empty;
        revised.borrowed = .empty;
        var entries = base.rows.iterator();
        while (entries.next()) |entry| try revised.rows.put(owner, entry.key_ptr.*, entry.value_ptr.*);

        var buf: [change.max_key_bytes]u8 = undefined;
        const first: change.Address = .{ .data = data, .part = .approval, .slot = 1 };
        const key = try first.key(&buf, group);
        const stale = base.rows.get(key).?;
        try revised.delete(key);
        try t.expectError(error.InvalidMetadataSnapshot, retainRange(a, archive.indexed(&base.rows), archive.indexed(&revised.rows), group, data));
        const corrupted = try owner.dupe(u8, stale);
        corrupted[64] ^= 1;
        try revised.put(key, corrupted);
        if (load(a, owner, &revised, bounds, data, null)) |_| return error.TestUnexpectedResult else |err| if (err == error.OutOfMemory) return err;
        try revised.put(key, stale);

        const changed = try owner.dupe(activation.Voter, c.voters);
        changed[0].reporter += 1;
        var auth = prior.authority;
        auth.voters = changed;
        auth.commit_index = commit.published.revision;
        // A lost collect reply is still recoverable under the original
        // reporters. Even the unchanged second voter needs a new approval
        // before it can supply live evidence for the restarted cohort.
        const survivor: change.Command = .{ .inspect = .{ .ref = prior.ref, .slot = .{ .part = .approval, .index = 2 } } };
        {
            const historical = try change.prepare(owner, &revised, group, auth, prior.start, &.{
                .inspect = .{ .ref = prior.ref, .collected = true },
            });
            try t.expectEqual(commit.decision, historical.progress.decision.?);
            try t.expectEqual(changed[0].reporter, historical.progress.live.?.reporters[0]);
            try t.expectEqual(0, historical.changes.items.len);
            try t.expectError(error.CheckpointActivationChanged, change.prepare(owner, &revised, group, auth, prior.start, &survivor));
        }
        const signer: usize = @intCast(changed[0].node - 1);
        const fresh = try files.testing.install(a, c.successor.scope, commit.decision.cut.cohort, &c.successor.replicas[0], 1, changed[0].reporter, roots[signer], &pq[signer]);
        const update = try change.prepare(owner, &revised, group, auth, prior.start, &.{
            .install = .{ .ref = prior.ref, .candidate = fresh },
        });
        try update.applyRows(&revised);
        try retainRange(a, archive.indexed(&base.rows), archive.indexed(&revised.rows), group, data);
        const waiting = try load(a, owner, &revised, bounds, data, null);
        try t.expectEqual(2 + c.voters.len, waiting.rows);
        try revised.put(key, stale);
        try t.expectError(error.CheckpointActivationChanged, load(a, owner, &revised, bounds, data, null));
        try revised.delete(key);

        var refreshed = c;
        refreshed.voters = changed;
        const decision = try successor.plan(a, refreshed, commit.decision.cut.leader, commit.decision.cut.leader_term);
        const collect = try change.prepare(owner, &revised, group, auth, prior.start, &.{
            .collect = .{ .ref = prior.ref, .ballot = .{ .decision = decision, .converted_manifest = commit.converted_manifest } },
        });
        try collect.applyRows(&revised);
        // Resume from durable rows after each approval. A lost reply must
        // not duplicate a vote, and a restart must not let the refreshed
        // cohort publish before every voter has approved this cut.
        var recovered = try load(a, owner, &revised, bounds, data, null);
        var resumed = recovered.authority;
        resumed.commit_index = auth.commit_index;
        const publish: change.Command = .{ .publish = .{ .ref = recovered.ref, .decision = recovered.ballot.?.ballot.decision } };
        for (0..changed.len) |i| {
            try t.expectError(error.IncompleteCheckpointActivation, change.prepare(owner, &revised, group, resumed, recovered.start, &publish));
            const voter = resumed.voters[i];
            const node: usize = @intCast(voter.node - 1);
            const message = try voter.message(decision.cut);
            const proof: activation.Approval = .{
                .classical = try roots[node].sign(&message),
                .pq = try pq[node].sign(&message, activation.context),
            };
            const vote: change.Command = .{ .approve = .{ .ref = recovered.ref, .node = voter.node, .cut = decision.cut, .proof = proof } };
            const plan = try change.prepare(owner, &revised, group, resumed, recovered.start, &vote);
            try plan.applyRows(&revised);
            recovered = try load(a, owner, &revised, bounds, data, null);
            try t.expectEqual(3 + c.voters.len + i, recovered.rows);
            resumed = recovered.authority;
            resumed.commit_index = auth.commit_index;
            const retry = try change.prepare(owner, &revised, group, resumed, recovered.start, &vote);
            try t.expectEqual(0, retry.changes.items.len);
        }
        {
            // Pair the survivor's valid new classical vote with its genuine
            // pre-restart ML-DSA-87 vote. Neither retry nor cold recovery
            // may accept this as the current proof, even with all rows present.
            const address: change.Address = .{ .data = data, .part = .approval, .slot = 2 };
            const row = try address.key(&buf, group);
            const proof = try activation.Approval.decode(revised.rows.get(row).?);
            const valid: change.Command = .{ .approve = .{
                .ref = recovered.ref,
                .cut = decision.cut,
                .node = resumed.voters[1].node,
                .proof = proof,
            } };
            var mixed = valid;
            mixed.approve.proof.pq = commit.approvals[1].pq;
            try t.expectError(error.SignatureVerificationFailed, change.prepare(owner, &revised, group, resumed, recovered.start, &mixed));
            try revised.put(row, &mixed.approve.proof.encode());
            try t.expectError(error.SignatureVerificationFailed, load(a, owner, &revised, bounds, data, null));
            try t.expectError(error.SignatureVerificationFailed, change.prepare(owner, &revised, group, resumed, recovered.start, &survivor));
            try t.expectError(error.SignatureVerificationFailed, change.prepare(owner, &revised, group, resumed, recovered.start, &publish));
            try revised.put(row, &proof.encode());
            const inspected = try change.prepare(owner, &revised, group, resumed, recovered.start, &survivor);
            const encoded = try std.json.Stringify.valueAlloc(owner, valid, .{});
            try t.expectEqual(change.Progress.commandDigest(encoded), inspected.progress.receipt.?.evidence_sha256);
        }
        const ready = try change.prepare(owner, &revised, group, resumed, recovered.start, &publish);
        const publication = ready.publication.?;
        try t.expectEqual(resumed.voters.len, publication.approvals.len);
        try t.expectEqualDeep(@as([]const activation.Voter, changed), publication.current.voters);
        try t.expectEqual(decision.cut.cohort, publication.published.cohort);
        try t.expectEqual(resumed.commit_index, publication.published.revision);
        try ready.applyRows(&revised);
        try t.expectEqual(0, revised.rows.count());
    }
} else struct {};
