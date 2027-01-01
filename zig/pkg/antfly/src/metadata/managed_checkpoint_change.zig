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

//! A checkpoint successor has one durable intent per data group. Candidate
//! slots and approval signatures have bounded, separate records. The live
//! table, file keys, roster and activation remain unchanged until publish.
//! All reads use the same metadata transaction. The caller supplies an arena
//! and must abort the transaction on any write failure.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const local = @import("antfly_local_sources");
const signing = local.storage_db_root_signing_identity;
const cohort = @import("managed_replica_cohort.zig");
const policy = @import("managed_checkpoint_policy.zig");
const successor = @import("managed_checkpoint_successor.zig");
const archive = @import("managed_successor_archive.zig");
const files = @import("managed_successor_files.zig");
const activation = @import("../raft/transport/managed_checkpoint_activation.zig");
const A = std.mem.Allocator;
const Digest = [32]u8;
pub const max_manifest = @import("raft_engine").runtime.storage_iface.SnapshotArtifact.max_application_manifest_bytes;
const max_installation = 64 * 1024;
pub const max_command_bytes = cohort.max_bytes + 4 * max_manifest + 32 * 1024;
pub const max_key_bytes = 112;
const kind = ":managed-checkpoint-change:";

pub const Reference = struct {
    data_group: u64,
    operation: Digest,

    pub fn validate(self: Reference) !void {
        if (!local.common_group_ids.isDataGroupId(self.data_group) or std.mem.allEqual(u8, &self.operation, 0))
            return error.InvalidCheckpointActivation;
    }
};

pub const Start = struct {
    predecessor: policy.Activation,
    authorized_revision: u64,
    generation: u64,
    sealed: successor.Seal,
    source_manifest: []const u8,
    next: cohort.Cohort,

    pub fn requireScope(self: Start, group: u64, data: u64) !void {
        const scope = self.predecessor.scope;
        const range = self.next.scope.range;
        if (self.authorized_revision < self.predecessor.revision or self.generation == 0 or
            range.metadata_group_id != group or range.group_id != data or data != scope.data_group or
            !std.meta.eql(range.metadata_incarnation, scope.metadata_incarnation) or
            self.sealed.cut.group != data or !std.meta.eql(self.sealed.cut.cohort, self.predecessor.cohort))
            return error.CheckpointActivationChanged;
        _ = try self.predecessor.encode();
        try archive.requireManifest(self.next.scope, self.sealed, self.source_manifest);
    }
};

pub const Ballot = struct {
    decision: successor.Decision,
    converted_manifest: []const u8,

    fn requireStart(self: Ballot, start: Start) !void {
        const d = self.decision;
        if (!std.meta.eql(d.predecessor, start.predecessor) or !std.meta.eql(d.sealed, start.sealed) or
            d.authorized_revision != start.authorized_revision or d.membership.generation != start.generation)
            return error.CheckpointActivationChanged;
        _ = try d.encode();
        try archive.requireManifest(start.next.scope, d.target.converted, self.converted_manifest);
    }
};

/// Rechecking completed work must never turn into a new publication
/// against a rolled-back catalog. Only a verified archive may answer.
pub const ObservedArchive = struct {
    revision: u64,
    checksum: Digest,
    /// An optional read selector within this pinned terminal's history.
    /// Never present on a publication proposal or retained in the journal.
    inventory: ?policy.Handoff = null,

    pub fn require(self: ObservedArchive, published: policy.Activation, checksum: Digest) !void {
        if (self.revision != published.revision or std.mem.allEqual(u8, &self.checksum, 0) or
            !std.meta.eql(self.checksum, checksum)) return error.CheckpointActivationChanged;
    }
};

/// Observe one durable voter result under the current authenticated
/// registration. The operator never needs the voter's signing key.
pub const Slot = struct {
    part: enum { file, approval },
    index: u16,

    pub fn validate(self: Slot, count: usize) !void {
        if (self.index == 0 or self.index > count or count > cohort.max_replicas)
            return error.InvalidCheckpointActivation;
    }
};

pub const Receipt = struct {
    slot: Slot,
    recipient: successor.Recipient,
    /// Commit the same verified material as the voter submission, not a
    /// counter or the digest of the read-only inspection.
    evidence_sha256: Digest,
};

pub const Command = union(enum) {
    start: Start,
    /// Consult an existing reservation without proposing a new command.
    inspect: struct { ref: Reference, slot: ?Slot = null, collected: bool = false },
    install: struct { ref: Reference, candidate: files.Installation },
    collect: struct { ref: Reference, ballot: Ballot },
    approve: struct { ref: Reference, cut: activation.Cut, node: u64, proof: activation.Approval },
    publish: struct { ref: Reference, decision: successor.Decision, observed_archive: ?ObservedArchive = null },

    pub fn dataGroup(self: *const Command) u64 {
        return switch (self.*) {
            .start => |*s| s.predecessor.scope.data_group,
            inline else => |*v| v.ref.data_group,
        };
    }

    pub fn reference(self: *const Command) ?Reference {
        return switch (self.*) {
            .start => null,
            inline else => |*v| v.ref,
        };
    }
};

pub fn prefix(buf: []u8, group: u64) ![]const u8 {
    if (group == 0) return error.InvalidCheckpointActivation;
    return std.fmt.bufPrint(buf, "metadata:{x:0>16}" ++ kind, .{group});
}

pub const Part = enum { start, ballot, file, approval };
pub const Address = struct {
    data: u64,
    part: Part,
    slot: u64 = 0,

    pub fn key(self: Address, buf: []u8, group: u64) ![]const u8 {
        if (!local.common_group_ids.isDataGroupId(self.data) or self.slot > cohort.max_replicas or
            (self.slot == 0) != (self.part == .start or self.part == .ballot))
            return error.InvalidCheckpointActivation;
        const pre = try prefix(buf, group);
        const tail = try std.fmt.bufPrint(buf[pre.len..], "{x:0>16}:{s}:{x:0>2}", .{ self.data, @tagName(self.part), self.slot });
        return buf[0 .. pre.len + tail.len];
    }

    fn owned(self: Address, a: A, group: u64) ![]const u8 {
        var buf: [max_key_bytes]u8 = undefined;
        return a.dupe(u8, try self.key(&buf, group));
    }

    pub fn read(self: Address, reader: anytype, group: u64) !?[]const u8 {
        var buf: [max_key_bytes]u8 = undefined;
        return reader.get(try self.key(&buf, group)) catch |err| switch (err) {
            error.NotFound => null,
            else => return err,
        };
    }

    fn required(self: Address, reader: anytype, group: u64) ![]const u8 {
        return (try self.read(reader, group)) orelse error.IncompleteCheckpointActivation;
    }
};

pub fn decodeKey(group: u64, key: []const u8) !?Address {
    var buf: [max_key_bytes]u8 = undefined;
    const base = try prefix(&buf, group);
    if (!std.mem.startsWith(u8, key, base)) return null;
    var fields = std.mem.splitScalar(u8, key[base.len..], ':');
    const addr: Address = .{
        .data = std.fmt.parseInt(u64, fields.next() orelse return error.InvalidCheckpointActivation, 16) catch return error.InvalidCheckpointActivation,
        .part = std.meta.stringToEnum(Part, fields.next() orelse return error.InvalidCheckpointActivation) orelse return error.InvalidCheckpointActivation,
        .slot = std.fmt.parseInt(u64, fields.next() orelse return error.InvalidCheckpointActivation, 16) catch return error.InvalidCheckpointActivation,
    };
    if (fields.next() != null or !std.mem.eql(u8, key, try addr.key(&buf, group))) return error.InvalidCheckpointActivation;
    return addr;
}

pub fn recordGroup(key: []const u8) !?u64 {
    if (key.len < 25 or !std.mem.startsWith(u8, key, "metadata:") or !std.mem.startsWith(u8, key[25..], kind))
        return null;
    if (key.len > max_key_bytes) return error.InvalidCheckpointActivation;
    const group = std.fmt.parseInt(u64, key[9..25], 16) catch return error.InvalidCheckpointActivation;
    if (try decodeKey(group, key) == null) return error.InvalidCheckpointActivation;
    return group;
}

pub fn isRecordKey(key: []const u8) bool {
    return (recordGroup(key) catch return false) != null;
}

fn parse(comptime T: type, a: A, raw: []const u8, limit: usize) !T {
    if (raw.len == 0 or raw.len > limit) return error.InvalidCheckpointActivation;
    // The next transaction read can invalidate both string and byte slices.
    return record_reader.parseFromSliceLeaky(T, a, raw, .{ .allocate = .alloc_always }) catch |err| switch (err) {
        error.OutOfMemory => error.OutOfMemory,
        else => error.InvalidCheckpointActivation,
    };
}

pub fn decode(a: A, bytes: []const u8) !Command {
    const command = try parse(Command, a, bytes, max_command_bytes);
    if (!local.common_group_ids.isDataGroupId(command.dataGroup())) return error.InvalidCheckpointActivation;
    if (command.reference()) |ref| try ref.validate();
    return command;
}

pub fn readStart(a: A, reader: anytype, group: u64, data: u64) !?Start {
    const raw = (try (Address{ .data = data, .part = .start }).read(reader, group)) orelse return null;
    const start = try parse(Start, a, raw, max_command_bytes);
    try start.requireScope(group, data);
    return start;
}

pub const Authority = struct {
    current: policy.Activation,
    previous: cohort.Cohort,
    initial_wrapping: ?Digest = null,
    catalog_revision: u64,
    commit_index: u64,
    voters: []const activation.Voter,
    keys: []const signing.PqPublicKey,
};

/// The operation already commits to the two authenticated rosters. Only
/// the live reporter incarnations and catalog revision may change while
/// the Raft configuration advances. Keep this reply bounded independently
/// of the checkpoint size and never return key material.
pub const Observation = struct {
    catalog_revision: u64,
    count: u16,
    reporters: [cohort.max_replicas]u64 = @splat(0),

    pub fn validate(self: *const Observation) !void {
        if (self.catalog_revision == 0 or self.count < 2 or self.count > self.reporters.len)
            return error.InvalidCheckpointActivation;
        for (self.reporters, 0..) |value, i| {
            if ((i < self.count) != (value != 0)) return error.InvalidCheckpointActivation;
        }
    }

    pub fn refresh(self: *const Observation, a: A, original: successor.Replacement) !successor.Replacement {
        try self.validate();
        if (self.catalog_revision < original.catalog_revision or original.voters.len != self.count)
            return error.CheckpointActivationChanged;
        const voters = try a.dupe(activation.Voter, original.voters);
        errdefer a.free(voters);
        // Reporter incarnations are random nonzero identities. A restart
        // can pick a smaller value. The catalog revision orders observations.
        for (voters, self.reporters[0..self.count]) |*voter, reporter| voter.reporter = reporter;
        var result = original;
        result.voters = voters;
        result.catalog_revision = self.catalog_revision;
        return result;
    }
};

pub const Progress = struct {
    ref: Reference,
    observed: bool = false,
    live: ?Observation = null,
    receipt: ?Receipt = null,
    /// Recomputed from the stored ballot, independently of command_sha256
    /// which correlates this response with the inspection request.
    collected_sha256: ?Digest = null,
    installed: u16 = 0,
    approvals: u16 = 0,
    decision: ?successor.Decision = null,
    published: ?policy.Activation = null,
    checksum: ?Digest = null,
    archive_page: ?archive.ManifestPage = null,
    /// Ephemeral request correlation on the authenticated control reply.
    /// Never use this digest as an installation receipt or archive proof.
    command_sha256: ?Digest = null,

    // Leave room for two maximally escaped AFSE names plus their signed cuts.
    pub const max_wire_bytes = 32 * 1024;

    pub fn commandDigest(bytes: []const u8) Digest {
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        hash.update("antfly/managed-checkpoint-control/v1");
        hash.update(bytes);
        return hash.finalResult();
    }

    pub fn bindObserved(self: Progress, bytes: []const u8) Progress {
        var result = self;
        if (result.observed) result.command_sha256 = commandDigest(bytes);
        return result;
    }
};

/// The same envelope also carries installations, approvals and read-only
/// probes. Only a new publication may move past an unrelated catalog slot.
pub fn decodePublication(arena: A, bytes: []const u8) !@FieldType(Command, "publish") {
    const command = try decode(arena, bytes);
    if (command != .publish or command.publish.observed_archive != null) return error.CheckpointActivationChanged;
    return command.publish;
}

/// Bind the preflight result to the exact publication before allowing the
/// state machine to do the compare at a later position. The predicted
/// revision and archive hash are not receipts for that later position.
pub fn requirePublication(a: A, bytes: []const u8, progress: *const Progress) !void {
    if (progress.observed or progress.live != null or progress.checksum == null) return error.InvalidCheckpointActivation;
    const published = progress.published orelse return error.InvalidCheckpointActivation;
    const decision = progress.decision orelse return error.InvalidCheckpointActivation;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const publication = try decodePublication(arena.allocator(), bytes);
    if (!std.meta.eql(progress.ref, publication.ref) or
        !std.meta.eql(published.scope, decision.predecessor.scope) or
        !std.meta.eql(published.cohort, decision.cut.cohort)) return error.CheckpointActivationChanged;
    try decision.requireRetry(publication.decision);
}

/// A lost publication reply must resolve through the signed terminal
/// archive. A matching cohort alone does not identify a particular change.
pub fn publishedProgress(a: A, reader: anytype, terminal: archive.Terminal, command: *const Command) !Progress {
    if (command.* != .publish) return error.CheckpointActivationChanged;
    var verified = try archive.read(a, reader, terminal);
    defer verified.deinit(a);
    try verified.requireCurrentFiles(a, reader);
    const decision = verified.decision;
    try decision.requireRetry(command.publish.decision);
    if (command.publish.observed_archive) |expected| try expected.require(terminal.published, verified.checksum);
    const ref = command.publish.ref;
    const op = try successor.operationFor(decision.predecessor, decision.authorized_revision, decision.sealed, decision.membership.generation, decision.cut.cohort);
    if (ref.data_group != terminal.published.scope.data_group or !std.meta.eql(op, ref.operation))
        return error.CheckpointActivationChanged;
    return .{
        .ref = ref,
        .observed = true,
        .decision = decision,
        .approvals = @intCast(verified.plan.slots.len),
        .installed = @intCast(verified.plan.slots.len),
        .published = terminal.published,
        .checksum = verified.checksum,
        .archive_page = if (command.publish.observed_archive) |pin|
            if (pin.inventory) |selected| try verified.inventory(a, reader, selected) else null
        else
            null,
    };
}

/// A plan owns copies of the keys and values. All checks run before the
/// first mutation, including the checks on the table-wide publication.
pub const Mutation = struct { key: []const u8, value: ?[]const u8 };
pub const Plan = struct {
    progress: Progress,
    changes: std.ArrayList(Mutation) = .empty,
    publication: ?archive.Commit = null,

    fn set(self: *Plan, a: A, group: u64, addr: Address, value: ?[]const u8) !void {
        try self.changes.append(a, .{ .key = try addr.owned(a, group), .value = value });
    }

    pub fn applyRows(self: *const Plan, writer: anytype) !void {
        for (self.changes.items) |change| {
            if (change.value) |v| try writer.put(change.key, v) else try writer.delete(change.key);
        }
    }
};

pub fn readCandidate(a: A, reader: anytype, group: u64, addr: Address) !?files.Installation {
    const raw = (try addr.read(reader, group)) orelse return null;
    const candidate = try parse(files.Installation, a, raw, max_installation);
    if (candidate.placement.replica_id != addr.slot or candidate.placement.group.group_id != addr.data or
        candidate.placement.group.metadata_group_id != group) return error.InvalidCheckpointActivation;
    return candidate;
}

/// This is local evidence, never a command field. A restarted recipient may
/// replace its signed file receipt before a new ballot is collected. Retain
/// the original reporters so that the old transcript remains verifiable
/// during that interval. They never authorize a new vote or publication.
pub const StoredBallot = struct {
    ballot: Ballot,
    reporters: []const u64,

    const max_bytes = 4 * max_manifest + 32 * 1024;

    fn encode(a: A, ballot: Ballot, voters: []const activation.Voter) ![]const u8 {
        const reporters = try a.alloc(u64, voters.len);
        for (voters, reporters) |voter, *reporter| reporter.* = voter.reporter;
        const raw = try std.json.Stringify.valueAlloc(a, StoredBallot{ .ballot = ballot, .reporters = reporters }, .{});
        if (raw.len > max_bytes) return error.CatalogCommandTooLarge;
        return raw;
    }
};

pub fn readStoredBallot(a: A, reader: anytype, group: u64, start: Start) !?StoredBallot {
    const addr: Address = .{ .data = start.predecessor.scope.data_group, .part = .ballot };
    const raw = (try addr.read(reader, group)) orelse return null;
    const saved = try parse(StoredBallot, a, raw, StoredBallot.max_bytes);
    try saved.ballot.requireStart(start);
    if (saved.reporters.len != start.next.replicas.len) return error.IncompleteCheckpointActivation;
    for (saved.reporters) |reporter| if (reporter == 0) return error.InvalidCheckpointActivation;
    return saved;
}

fn readBallot(a: A, reader: anytype, group: u64, start: Start) !?Ballot {
    const saved = (try readStoredBallot(a, reader, group, start)) orelse return null;
    return saved.ballot;
}

/// The roster and floor are read from authenticated metadata. The calling
/// service must independently resolve every live voter, including the
/// incoming one, from its exact root registration and current report.
pub fn resolve(group: u64, start: Start, authority: Authority) !successor.Current {
    try start.requireScope(group, authority.current.scope.data_group);
    if (!std.meta.eql(start.predecessor, authority.current)) return error.CheckpointActivationChanged;
    return .{
        .predecessor = authority.current,
        .previous = authority.previous,
        .successor = start.next,
        .authorized_revision = start.authorized_revision,
        .sealed = start.sealed,
        .catalog_revision = authority.catalog_revision,
        .membership = .{ .generation = start.generation, .joint_term = 0, .joint_index = 0, .exit_term = 0, .exit_index = 0 },
        .voters = authority.voters,
        .keys = authority.keys,
    };
}

fn slotOf(voters: []const activation.Voter, node: u64) !u64 {
    for (voters, 1..) |voter, slot| if (voter.node == node) return slot;
    return error.InvalidCheckpointActivation;
}

fn clearApprovals(a: A, reader: anytype, group: u64, data: u64, count: usize, plan: *Plan) !void {
    for (1..count + 1) |slot| {
        const addr: Address = .{ .data = data, .part = .approval, .slot = slot };
        if (try addr.read(reader, group) != null) try plan.set(a, group, addr, null);
    }
}

/// An election can invalidate a vote. A fresh ballot may update the
/// reporter set or elect a newer term, never change a committed cut.
pub fn requireRefresh(new: successor.Decision, old: successor.Decision) !void {
    if (!std.meta.eql(new.membership, old.membership) or !std.meta.eql(new.target, old.target) or
        new.cut.catalog_revision < old.cut.catalog_revision or new.cut.leader_term < old.cut.leader_term or
        (new.cut.leader_term == old.cut.leader_term and new.cut.leader != old.cut.leader))
        return error.CheckpointActivationChanged;
}

/// Produce the exact writes for preflight, Raft apply, and observation.
/// The signature for a given slot is checked both on receipt and when
/// assembling the final publication. No receipt count is trusted.
pub fn prepare(a: A, reader: anytype, group: u64, authority: Authority, prior: ?Start, command: *const Command) !Plan {
    if (command.* == .publish and command.publish.observed_archive != null) return error.CheckpointActivationChanged;
    const data = command.dataGroup();
    const start = prior orelse if (command.* == .start) command.start else return error.IncompleteCheckpointActivation;
    if (prior == null and start.authorized_revision != authority.catalog_revision)
        return error.CheckpointActivationChanged;
    var current = try resolve(group, start, authority);
    const prepared = try current.replacement().prepare(a);
    const ref: Reference = .{ .data_group = data, .operation = prepared.operation };
    try ref.validate();
    if (command.reference()) |requested| if (!std.meta.eql(requested, ref)) return error.CheckpointActivationChanged;
    const begin: Address = .{ .data = data, .part = .start };
    const ballot_key: Address = .{ .data = data, .part = .ballot };
    var result = Plan{ .progress = .{ .ref = ref } };
    if (command.* == .inspect) {
        if (prior == null or prepared.count > cohort.max_replicas) return error.IncompleteCheckpointActivation;
        var live: Observation = .{ .catalog_revision = prepared.catalog_revision, .count = @intCast(prepared.count) };
        for (prepared.voters, 0..) |voter, i| live.reporters[i] = voter.reporter;
        try live.validate();
        result.progress.live = live;
        if (command.inspect.collected) {
            if (command.inspect.slot != null) return error.InvalidCheckpointActivation;
            try @import("managed_checkpoint_pending.zig").inspectCollected(a, reader, .{
                .group = group,
                .cluster = current.predecessor.scope.metadata_incarnation,
                .revision = authority.catalog_revision,
                .snapshot_index = authority.commit_index,
            }, ref, authority.initial_wrapping, &result.progress);
        } else if (command.inspect.slot) |slot| {
            try slot.validate(prepared.count);
            const address: Address = .{ .data = data, .part = .file, .slot = slot.index };
            const installed = (try readCandidate(a, reader, group, address)) orelse return error.IncompleteCheckpointActivation;
            try files.requireCandidate(a, reader, current, &installed);
            const voter = current.voters[slot.index - 1];
            if (installed.placement.reporter_incarnation != voter.reporter) return error.StoreRootEnrollmentChanged;
            const prior_ballot = try readBallot(a, reader, group, start);
            if (prior_ballot) |saved| result.progress.decision = saved.decision;
            const evidence: Command = switch (slot.part) {
                .file => .{ .install = .{ .ref = ref, .candidate = installed } },
                .approval => approved: {
                    const decision = result.progress.decision orelse return error.IncompleteCheckpointActivation;
                    current.membership = decision.membership;
                    current.target = decision.target;
                    try decision.validate(a, current);
                    const at: Address = .{ .data = data, .part = .approval, .slot = slot.index };
                    const proof = try activation.Approval.decode(try at.required(reader, group));
                    _ = try decision.verifyApproval(current, voter.node, &proof);
                    break :approved .{ .approve = .{ .ref = ref, .cut = decision.cut, .node = voter.node, .proof = proof } };
                },
            };
            const encoded = try std.json.Stringify.valueAlloc(a, evidence, .{});
            defer a.free(encoded);
            result.progress.receipt = .{
                .slot = slot,
                .recipient = installed.recipient(),
                .evidence_sha256 = Progress.commandDigest(encoded),
            };
        }
        result.progress.observed = true;
        return result;
    }
    if (command.* == .start) {
        const encoded = try std.json.Stringify.valueAlloc(a, command.start, .{});
        if (encoded.len > max_command_bytes) return error.CatalogCommandTooLarge;
        if (prior != null) {
            const stored = try begin.required(reader, group);
            if (!std.mem.eql(u8, stored, encoded)) return error.CheckpointActivationChanged;
        } else {
            if (try begin.read(reader, group) != null or try ballot_key.read(reader, group) != null)
                return error.CheckpointActivationChanged;
            for (1..prepared.count + 1) |slot| {
                inline for (.{ Part.file, Part.approval }) |part| {
                    const addr: Address = .{ .data = data, .slot = slot, .part = part };
                    if (try addr.read(reader, group) != null) return error.CheckpointActivationChanged;
                }
            }
            try result.set(a, group, begin, encoded);
        }
        return result;
    }
    const pending = try readBallot(a, reader, group, start);
    if (pending) |old| result.progress.decision = old.decision;
    if (command.* == .install) {
        const candidate = &command.install.candidate;
        try files.requireCandidate(a, reader, current, candidate);
        const slot = candidate.placement.replica_id;
        const addr: Address = .{ .data = data, .part = .file, .slot = slot };
        const bytes = try std.json.Stringify.valueAlloc(a, candidate.*, .{});
        if (bytes.len > max_installation) return error.CatalogCommandTooLarge;
        if (try readCandidate(a, reader, group, addr)) |old| {
            if (!std.meta.eql(old.recipient(), candidate.recipient()) or
                !std.meta.eql(old.offer.plan, candidate.offer.plan)) return error.CheckpointActivationChanged;
            if (old.placement.reporter_incarnation == candidate.placement.reporter_incarnation) {
                // A no-op acknowledges the submitted command digest. A later
                // slot inspection must reconstruct that digest from storage.
                if (!std.mem.eql(u8, try addr.required(reader, group), bytes)) return error.CheckpointActivationChanged;
                return result;
            }
            // A new reporter must re-establish the exact same file. Votes
            // over the previous reporter set cannot be carried forward.
            if (pending != null) try clearApprovals(a, reader, group, data, prepared.count, &result);
        } else if (pending != null) return error.CheckpointActivationChanged;
        try result.set(a, group, addr, bytes);
        return result;
    }
    const ballot = if (command.* == .collect) command.collect.ballot else pending orelse return error.IncompleteCheckpointActivation;
    try ballot.requireStart(start);
    const decision = ballot.decision;
    current.membership = decision.membership;
    current.target = decision.target;
    try decision.validate(a, current);
    if (command.* == .approve) {
        const incoming = &command.approve;
        if (!std.meta.eql(incoming.cut, decision.cut)) return error.CheckpointActivationChanged;
        const slot = try slotOf(current.voters, incoming.node);
        const addr: Address = .{ .data = data, .slot = slot, .part = .approval };
        _ = try decision.verifyApproval(current, incoming.node, &incoming.proof);
        const encoded = incoming.proof.encode();
        if (try addr.read(reader, group)) |existing| {
            // The exact bytes above have already passed both verifiers.
            if (!std.mem.eql(u8, existing, &encoded)) return error.CheckpointActivationChanged;
        } else try result.set(a, group, addr, try a.dupe(u8, &encoded));
        return result;
    }
    const candidates = try a.alloc(files.Installation, prepared.count);
    for (candidates, 1..) |*candidate, slot| {
        candidate.* = (try readCandidate(a, reader, group, .{ .data = data, .part = .file, .slot = slot })) orelse return error.IncompleteCheckpointActivation;
    }
    result.progress.installed = @intCast(candidates.len);
    if (command.* == .collect) {
        const target = try files.resolveTarget(a, reader, current, candidates, decision.target.converted);
        if (!std.meta.eql(target, decision.target)) return error.CheckpointActivationChanged;
        const raw = try StoredBallot.encode(a, ballot, current.voters);
        if (pending) |old| {
            if (std.meta.eql(old.decision, decision)) {
                if (!std.mem.eql(u8, try ballot_key.required(reader, group), raw)) return error.CheckpointActivationChanged;
                return result;
            }
            try requireRefresh(decision, old.decision);
            try clearApprovals(a, reader, group, data, candidates.len, &result);
        }
        try result.set(a, group, ballot_key, raw);
        result.progress.decision = decision;
        return result;
    }
    if (command.* != .publish) return error.InvalidCheckpointActivation;
    try decision.requireRetry(command.publish.decision);
    const approvals = try a.alloc(activation.Approval, prepared.count);
    const verified = try a.alloc(activation.Verified, prepared.count);
    for (approvals, verified, current.voters, 1..) |*proof, *receipt, voter, slot| {
        const addr: Address = .{ .data = data, .slot = slot, .part = .approval };
        proof.* = try activation.Approval.decode(try addr.required(reader, group));
        receipt.* = try decision.verifyApproval(current, voter.node, proof);
        try result.set(a, group, addr, null);
        try result.set(a, group, .{ .data = data, .slot = slot, .part = .file }, null);
    }
    try result.set(a, group, ballot_key, null);
    try result.set(a, group, begin, null);
    const published = try decision.publish(a, current, verified, authority.commit_index);
    result.progress.approvals = @intCast(approvals.len);
    result.progress.published = published;
    result.publication = .{
        .decision = decision,
        .current = current,
        .published = published,
        .approvals = approvals,
        .installations = candidates,
        .source_manifest = start.source_manifest,
        .converted_manifest = ballot.converted_manifest,
    };
    return result;
}

test "managed checkpoint activation pending keys require canonical slot addresses" {
    const t = std.testing;
    var buf: [max_key_bytes]u8 = undefined;
    const address: Address = .{ .data = 37, .slot = 255, .part = .approval };
    const key = try address.key(&buf, 1);
    try t.expect(isRecordKey(key));
    try t.expect(try decodeKey(2, key) == null);
    try t.expectEqual(address, (try decodeKey(1, key)).?);
    buf[key.len - 1] = 'F';
    try t.expect(!isRecordKey(key));
    try t.expectError(error.InvalidCheckpointActivation, (Address{ .data = 37, .part = .file }).key(&buf, 1));
    try t.expectError(error.InvalidCheckpointActivation, (Address{ .data = 37, .part = .start, .slot = 1 }).key(&buf, 1));
}

pub const testing = if (@import("builtin").is_test) struct {
    /// Use the real replacement fixture. Each proposal is serialized,
    /// decoded and rebuilt from durable rows, as on a leader restart.
    pub fn exercise(a: A, base: anytype, commit: archive.Commit, roots: []const signing.State, pq: []const signing.PqIdentity) !void {
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const scratch = arena.allocator();
        const t = std.testing;
        const Overlay = struct {
            source: @TypeOf(base),
            alloc: A,
            group: u64,
            rows: std.StringHashMapUnmanaged([]const u8) = .empty,
            borrowed: std.ArrayList(u8) = .empty,

            pub fn get(self: *@This(), key: []const u8) anyerror![]const u8 {
                self.borrowed.clearRetainingCapacity();
                const bytes = self.rows.get(key) orelse try self.source.get(key);
                try self.borrowed.appendSlice(self.alloc, bytes);
                return self.borrowed.items;
            }

            pub fn put(self: *@This(), key: []const u8, value: []const u8) !void {
                try t.expect(isRecordKey(key));
                try self.rows.put(self.alloc, try self.alloc.dupe(u8, key), try self.alloc.dupe(u8, value));
            }

            pub fn delete(self: *@This(), key: []const u8) !void {
                try t.expect(self.rows.remove(key));
            }

            fn propose(self: *@This(), auth: Authority, input: Command) !Plan {
                const encoded = try std.json.Stringify.valueAlloc(self.alloc, input, .{});
                const cmd = try decode(self.alloc, encoded);
                const saved = try readStart(self.alloc, self, self.group, cmd.dataGroup());
                return prepare(self.alloc, self, self.group, auth, saved, &cmd);
            }
        };
        const c = commit.current;
        const group = c.previous.scope.range.metadata_group_id;
        var txn = Overlay{ .source = base, .alloc = scratch, .group = group };
        var auth = Authority{
            .previous = c.previous,
            .current = c.predecessor,
            .catalog_revision = c.authorized_revision,
            .commit_index = commit.published.revision,
            .voters = c.voters,
            .keys = c.keys,
        };
        const start = Command{ .start = .{
            .predecessor = c.predecessor,
            .authorized_revision = c.authorized_revision,
            .generation = c.membership.generation,
            .next = c.successor,
            .sealed = c.sealed,
            .source_manifest = commit.source_manifest,
        } };
        var stale = start;
        stale.start.source_manifest = commit.converted_manifest;
        try t.expectError(error.CheckpointActivationChanged, txn.propose(auth, stale));
        const opening = try txn.propose(auth, start);
        try t.expectEqual(@as(usize, 0), txn.rows.count());
        const inspection: Command = .{ .inspect = .{ .ref = opening.progress.ref } };
        try t.expectError(error.IncompleteCheckpointActivation, txn.propose(auth, inspection));
        try opening.applyRows(&txn);
        const ref = opening.progress.ref;
        auth.catalog_revision = c.catalog_revision;
        {
            const read = try txn.propose(auth, inspection);
            try t.expect(read.progress.observed);
            try t.expectEqual(@as(usize, 0), read.changes.items.len);
            var observation = read.progress.live.?;
            try t.expectEqualDeep(c.voters, (try observation.refresh(scratch, c.replacement())).voters);
            observation.catalog_revision -= 1;
            try t.expectError(error.CheckpointActivationChanged, observation.refresh(scratch, c.replacement()));
            observation.catalog_revision += 2;
            observation.reporters[0] = 1;
            const restarted = try observation.refresh(scratch, c.replacement());
            try t.expectEqual(@as(u64, 1), restarted.voters[0].reporter);
            observation.reporters[0] = 0;
            try t.expectError(error.InvalidCheckpointActivation, observation.refresh(scratch, c.replacement()));
            var wrong = inspection;
            wrong.inspect.ref.operation[0] ^= 1;
            try t.expectError(error.CheckpointActivationChanged, txn.propose(auth, wrong));
        }
        try t.expectEqual(@as(usize, 0), (try txn.propose(auth, start)).changes.items.len);
        stale = start;
        stale.start.generation += 1;
        try t.expectError(error.CheckpointActivationChanged, txn.propose(auth, stale));
        const collect = Command{ .collect = .{ .ref = ref, .ballot = .{ .decision = commit.decision, .converted_manifest = commit.converted_manifest } } };
        try t.expectError(error.IncompleteCheckpointActivation, txn.propose(auth, collect));
        for (commit.installations) |*file| {
            var install = Command{ .install = .{ .ref = ref, .candidate = file.* } };
            const probe: Command = .{ .inspect = .{ .ref = ref, .slot = .{ .part = .file, .index = @intCast(file.placement.replica_id) } } };
            try t.expectError(error.IncompleteCheckpointActivation, txn.propose(auth, probe));
            install.install.ref.operation[0] ^= 1;
            try t.expectError(error.CheckpointActivationChanged, txn.propose(auth, install));
            install.install.ref = ref;
            try (try txn.propose(auth, install)).applyRows(&txn);
            const inspected = try txn.propose(auth, probe);
            try t.expectEqual(@as(usize, 0), inspected.changes.items.len);
            try t.expectEqual(file.recipient(), inspected.progress.receipt.?.recipient);
            try t.expectEqual(Progress.commandDigest(try std.json.Stringify.valueAlloc(scratch, install, .{})), inspected.progress.receipt.?.evidence_sha256);
            try t.expectEqual(@as(usize, 0), (try txn.propose(auth, install)).changes.items.len);
            // A changed stored proof still has the same placement, recipient
            // and plan. It must never yield a receipt for the submitted proof.
            const address = Address{ .data = ref.data_group, .part = .file, .slot = file.placement.replica_id };
            var buf: [max_key_bytes]u8 = undefined;
            const row = txn.rows.getPtr(try address.key(&buf, group)).?;
            const original = row.*;
            var other = file.*;
            other.offer.signature[0] ^= 1;
            row.* = try std.json.Stringify.valueAlloc(scratch, other, .{});
            try t.expectError(error.CheckpointActivationChanged, txn.propose(auth, install));
            row.* = original;
            install.install.candidate.wrapping_sha256[0] ^= 1;
            try t.expectError(error.CheckpointActivationChanged, txn.propose(auth, install));
        }
        try (try txn.propose(auth, collect)).applyRows(&txn);
        {
            const query = Command{ .inspect = .{ .ref = ref, .collected = true } };
            const expected = Progress.commandDigest(try std.json.Stringify.valueAlloc(scratch, collect, .{}));
            try t.expectEqual(expected, (try txn.propose(auth, query)).progress.collected_sha256.?);
            var behind = auth;
            behind.commit_index = auth.catalog_revision - 1;
            try t.expectError(error.CheckpointActivationChanged, txn.propose(behind, query));
            var foreign = auth;
            foreign.initial_wrapping = commit.installations[0].wrapping_sha256;
            foreign.initial_wrapping.?[0] ^= 1;
            try t.expectError(error.StoreRootEnrollmentChanged, txn.propose(foreign, query));
            const address = Address{ .data = ref.data_group, .part = .ballot };
            var buf: [max_key_bytes]u8 = undefined;
            const row = txn.rows.getPtr(try address.key(&buf, group)).?;
            const original = row.*;
            const reporters = try scratch.dupe(activation.Voter, auth.voters);
            reporters[0].reporter += 1;
            row.* = try StoredBallot.encode(scratch, collect.collect.ballot, reporters);
            try t.expectError(error.CheckpointActivationChanged, txn.propose(auth, collect));
            try t.expectError(error.CheckpointActivationChanged, txn.propose(auth, query));
            row.* = original;
            try t.expectEqual(@as(usize, 0), (try txn.propose(auth, collect)).changes.items.len);
        }
        const publish = Command{ .publish = .{ .ref = ref, .decision = commit.decision } };
        for (commit.approvals, c.voters, 0..) |*proof, voter, i| {
            const probe: Command = .{ .inspect = .{ .ref = ref, .slot = .{ .part = .approval, .index = @intCast(i + 1) } } };
            try t.expectError(error.IncompleteCheckpointActivation, txn.propose(auth, probe));
            try t.expectError(error.IncompleteCheckpointActivation, txn.propose(auth, publish));
            var approval = Command{ .approve = .{ .ref = ref, .cut = commit.decision.cut, .node = voter.node, .proof = proof.* } };
            approval.approve.cut.leader_term += 1;
            try t.expectError(error.CheckpointActivationChanged, txn.propose(auth, approval));
            approval.approve.cut = commit.decision.cut;
            if (i == 0) {
                approval.approve.proof.pq[0] ^= 1;
                if (txn.propose(auth, approval)) |_| return error.TestUnexpectedResult else |err| if (err == error.OutOfMemory) return err;
                approval.approve.proof = proof.*;
            }
            try (try txn.propose(auth, approval)).applyRows(&txn);
            const inspected = try txn.propose(auth, probe);
            try t.expectEqual(@as(usize, 0), inspected.changes.items.len);
            try t.expectEqual(Progress.commandDigest(try std.json.Stringify.valueAlloc(scratch, approval, .{})), inspected.progress.receipt.?.evidence_sha256);
            try t.expectEqual(@as(usize, 0), (try txn.propose(auth, approval)).changes.items.len);
            const address = Address{ .data = ref.data_group, .part = .approval, .slot = i + 1 };
            var buf: [max_key_bytes]u8 = undefined;
            const row = txn.rows.getPtr(try address.key(&buf, group)).?;
            const original = row.*;
            var other = proof.encode();
            other[other.len - 1] ^= 1;
            row.* = &other;
            try t.expectError(error.CheckpointActivationChanged, txn.propose(auth, approval));
            row.* = original;
        }
        const ready = try txn.propose(auth, publish);
        try t.expectEqual(commit.published, ready.progress.published.?);
        const encoded_publication = try std.json.Stringify.valueAlloc(scratch, publish, .{});
        var verified = ready.progress;
        try t.expectError(error.InvalidCheckpointActivation, requirePublication(a, encoded_publication, &verified));
        verified.checksum = @splat(1);
        try requirePublication(a, encoded_publication, &verified);
        try t.expectError(error.CheckpointActivationChanged, requirePublication(a, try std.json.Stringify.valueAlloc(scratch, collect, .{}), &verified));
        verified.decision.?.cut.leader_term += 1;
        try t.expectError(error.CheckpointActivationChanged, requirePublication(a, encoded_publication, &verified));
        verified.decision = ready.progress.decision;
        verified.ref.operation[0] ^= 1;
        try t.expectError(error.CheckpointActivationChanged, requirePublication(a, encoded_publication, &verified));
        try t.expectEqualSlices(u8, commit.source_manifest, ready.publication.?.source_manifest);
        try t.expectEqualSlices(u8, commit.converted_manifest, ready.publication.?.converted_manifest);
        try t.expectEqualSlices(activation.Approval, commit.approvals, ready.publication.?.approvals);
        const changed = try scratch.dupe(activation.Voter, c.voters);
        auth.voters = changed;
        changed[0].reporter += 1;
        try t.expectError(error.CheckpointActivationChanged, txn.propose(auth, publish));
        try @import("managed_checkpoint_pending.zig").testing.testRefresh(a, &txn, commit, roots, pq);
        try @import("managed_checkpoint_client.zig").testing.checkPhases(a, commit);
        try @import("managed_checkpoint_plan.zig").testing.exercise(a, base, commit);
        try ready.applyRows(&txn);
        try t.expectEqual(@as(usize, 0), txn.rows.count());
    }
} else struct {};
