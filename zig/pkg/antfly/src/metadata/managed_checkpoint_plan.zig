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

//! Bounded administrative progress for a single managed voter replacement.
//! One invocation submits at most one command, including its one exact retry.
//! The operator persists a fixed-size authenticated cursor. The catalog and
//! its verified archive remain the authority for installations and votes.
const std = @import("std");
const A = std.mem.Allocator;
const Context = @import("antfly_local_sources").api_operation.RequestContext;
const client = @import("managed_checkpoint_client.zig");
const change = @import("managed_checkpoint_change.zig");
const successor = @import("managed_checkpoint_successor.zig");
const files = @import("managed_successor_files.zig");
const activation = @import("../raft/transport/managed_checkpoint_activation.zig");
const Digest = [32]u8;
const zero: Digest = @splat(0);

pub const Phase = enum { start, install, collect, approve, publish, verify };

/// Material is borrowed only for this invocation. In particular, starting
/// the intent does not require a future membership cut, file or signature.
pub const Step = union(enum) {
    start: []const u8,
    install: *const files.Installation,
    collect: change.Ballot,
    approve: *const activation.Approval,
    /// Reconcile the next independently committed voter receipt without
    /// delivering an installation or a signature through the operator.
    confirm_slot,
    publish,
    verify,
    pause,
    @"resume",
    /// Reconfirm every recipient and recollect signatures after a reporter
    /// restart or election. No persisted material is discarded.
    refresh,
};

pub const Preview = struct {
    ref: change.Reference,
    /// Persist this high water mark independently of a recoverable journal.
    generation: u64,
    phase: Phase,
    slot: ?u16,
    paused: bool,
    pending_command: ?Digest,
    receipts_sha256: Digest,
};

pub const Result = struct {
    next: Preview,
    /// Absent for pause, resume and refresh. Only a confirmed publish or verify can
    /// return an archive receipt. It never authorizes key retirement.
    confirmed: ?change.Progress = null,
};

const magic = "AFCPADM1";
const decision_at = 8 + 8 + 32 + 1 + 2 + 8 + 1 + 32 + 32;
const receipt_at = decision_at + successor.Decision.encoded_size;
const tag_at = receipt_at + 8 + 32;
pub const Record = [tag_at + 32]u8;

/// Supply a dedicated operator authentication key, kept outside the record.
/// The store must compare and replace the cursor and its pending command
/// atomically. Only a pin supplies command bytes, borrowed until replace
/// returns. A missing cursor is valid only on first use.
pub const Journal = struct {
    ptr: *anyopaque,
    key: *const Digest,
    read: *const fn (*anyopaque) anyerror!?Record,
    replace: *const fn (*anyopaque, ?Record, Record, ?[]const u8) anyerror!void,

    fn tag(self: Journal, bytes: []const u8) Digest {
        var mac = std.crypto.auth.hmac.sha2.HmacSha256.init(self.key);
        defer std.crypto.secureZero(u8, std.mem.asBytes(&mac));
        mac.update("antfly/managed-checkpoint-administration/v1");
        mac.update(bytes);
        var result: Digest = undefined;
        mac.final(&result);
        return result;
    }
};

const Cursor = struct {
    ref: change.Reference,
    count: u8,
    completed: u16 = 0,
    generation: u64 = 0,
    paused: bool = false,
    pending: Digest = zero,
    receipts: Digest = zero,
    ballot: ?successor.Decision = null,
    published: ?change.ObservedArchive = null,

    fn preview(self: *const Cursor) Preview {
        const n: u16 = self.count;
        const i = self.completed;
        const phase: Phase = if (i == 0) .start else if (i <= n) .install else if (i == n + 1) .collect else if (i <= 2 * n + 1) .approve else if (i == 2 * n + 2) .publish else .verify;
        return .{
            .ref = self.ref,
            .generation = self.generation,
            .phase = phase,
            .slot = switch (phase) {
                .install => i,
                .approve => i - n - 1,
                else => null,
            },
            .paused = self.paused,
            .pending_command = if (std.meta.eql(self.pending, zero)) null else self.pending,
            .receipts_sha256 = self.receipts,
        };
    }

    fn validate(self: *const Cursor) !void {
        const n: u16 = self.count;
        if (n < 2 or self.completed > 2 * n + 3 or self.generation < self.completed or
            (self.completed == 0) != std.meta.eql(self.receipts, zero) or
            (self.completed > n + 1 and self.ballot == null) or
            (self.completed == 0 and self.ballot != null) or
            (self.completed == 2 * n + 3) != (self.published != null) or
            (self.paused and self.published != null) or
            ((self.paused or self.published != null) and !std.meta.eql(self.pending, zero)))
            return error.InvalidCheckpointActivation;
        if (self.ballot) |decision| try client.requireDecision(self.ref, decision);
        if (self.published) |receipt| {
            const decision = self.ballot.?;
            if (receipt.revision <= decision.cut.catalog_revision or receipt.revision <= decision.predecessor.revision or
                std.meta.eql(receipt.checksum, zero)) return error.InvalidCheckpointActivation;
        }
    }

    fn encode(self: *const Cursor, journal: Journal) !Record {
        try self.validate();
        var row: Record = @splat(0);
        row[0..8].* = magic.*;
        std.mem.writeInt(u64, row[8..16], self.ref.data_group, .big);
        row[16..48].* = self.ref.operation;
        row[48] = self.count;
        std.mem.writeInt(u16, row[49..51], self.completed, .big);
        std.mem.writeInt(u64, row[51..59], self.generation, .big);
        row[59] = @intFromBool(self.paused);
        row[60..92].* = self.pending;
        row[92..decision_at].* = self.receipts;
        if (self.ballot) |decision| row[decision_at..receipt_at].* = try decision.encode();
        if (self.published) |receipt| {
            std.mem.writeInt(u64, row[receipt_at..][0..8], receipt.revision, .big);
            row[receipt_at + 8 .. tag_at].* = receipt.checksum;
        }
        row[tag_at..].* = journal.tag(row[0..tag_at]);
        return row;
    }

    fn open(row: *const Record, journal: Journal) !Cursor {
        if (!std.mem.eql(u8, row[0..8], magic) or !std.crypto.timing_safe.eql(Digest, journal.tag(row[0..tag_at]), row[tag_at..].*) or
            row[59] > 1) return error.InvalidCheckpointActivation;
        const ballot = row[decision_at..receipt_at];
        const state: Cursor = .{
            .ref = .{ .data_group = std.mem.readInt(u64, row[8..16], .big), .operation = row[16..48].* },
            .count = row[48],
            .completed = std.mem.readInt(u16, row[49..51], .big),
            .generation = std.mem.readInt(u64, row[51..59], .big),
            .paused = row[59] != 0,
            .pending = row[60..92].*,
            .receipts = row[92..decision_at].*,
            .ballot = if (std.mem.allEqual(u8, ballot, 0)) null else try successor.Decision.decode(ballot),
            .published = if (std.mem.allEqual(u8, row[receipt_at..tag_at], 0)) null else .{
                .revision = std.mem.readInt(u64, row[receipt_at..][0..8], .big),
                .checksum = row[receipt_at + 8 .. tag_at].*,
            },
        };
        if (state.generation == 0) return error.InvalidCheckpointActivation;
        try state.ref.validate();
        try state.validate();
        return state;
    }

    fn publication(self: *const Cursor) change.Command {
        return .{ .publish = .{ .ref = self.ref, .decision = self.ballot.?, .observed_archive = self.published } };
    }

    fn confirm(self: *Cursor, reply: change.Progress) !void {
        if (!reply.observed or !std.meta.eql(self.ref, reply.ref) or
            !std.meta.eql(self.pending, reply.command_sha256 orelse return error.InvalidResponse)) return error.InvalidResponse;
        try self.recordReceipt(reply, self.pending);
    }

    fn recordReceipt(self: *Cursor, reply: change.Progress, digest: Digest) !void {
        switch (self.preview().phase) {
            .install => if (self.ballot) |prior| {
                try change.requireRefresh(reply.decision orelse return error.CheckpointActivationChanged, prior);
            },
            .collect => {
                if (reply.installed != self.count) return error.IncompleteCheckpointActivation;
                self.ballot = reply.decision orelse return error.IncompleteCheckpointActivation;
            },
            .approve => try self.ballot.?.requireRetry(reply.decision orelse return error.IncompleteCheckpointActivation),
            .publish => {
                if (reply.approvals != self.count or reply.installed != self.count) return error.IncompleteCheckpointActivation;
                self.published = .{ .revision = (reply.published orelse return error.IncompleteCheckpointActivation).revision, .checksum = reply.checksum orelse return error.IncompleteCheckpointActivation };
            },
            .verify => return error.InvalidCheckpointActivation,
            else => {},
        }
        self.appendReceipt(digest);
        self.pending = zero;
        self.completed += 1;
    }

    fn appendReceipt(self: *Cursor, digest: Digest) void {
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        hash.update("antfly/managed-checkpoint-receipts/v1");
        hash.update(&self.receipts);
        hash.update(&digest);
        if (self.published) |receipt| {
            var revision: [8]u8 = undefined;
            std.mem.writeInt(u64, &revision, receipt.revision, .big);
            hash.update(&revision);
            hash.update(&receipt.checksum);
        }
        self.receipts = hash.finalResult();
    }
};

/// A journal can outlive the mounted roster. Its authenticated cursor
/// commits to the exact pending command until an observation resolves it.
pub const Binding = struct {
    ref: change.Reference,
    voters: u8,

    pub fn initial(self: Binding, journal: Journal) !Record {
        try self.ref.validate();
        if (std.meta.eql(journal.key.*, zero)) return error.InvalidCheckpointVerifier;
        const state: Cursor = .{ .ref = self.ref, .count = self.voters, .generation = 1 };
        return state.encode(journal);
    }

    fn open(self: Binding, journal: Journal, row: *const Record) !Cursor {
        if (std.meta.eql(journal.key.*, zero)) return error.InvalidCheckpointVerifier;
        const state = try Cursor.open(row, journal);
        if (!std.meta.eql(state.ref, self.ref) or state.count != self.voters) return error.CheckpointActivationChanged;
        return state;
    }

    fn load(self: Binding, journal: Journal) !Session {
        if (std.meta.eql(journal.key.*, zero)) return error.InvalidCheckpointVerifier;
        const previous = try journal.read(journal.ptr);
        const state: Cursor = if (previous) |*row| try self.open(journal, row) else .{ .ref = self.ref, .count = self.voters };
        return .{ .prior = previous, .journal = journal, .state = state };
    }

    pub fn generation(self: Binding, journal: Journal, row: *const Record) !u64 {
        return (try self.inspect(journal, row)).generation;
    }

    pub fn inspect(self: Binding, journal: Journal, row: *const Record) !Preview {
        const state = try self.open(journal, row);
        return state.preview();
    }

    /// Replay a command decoded from the same protected snapshot as row.
    /// The existing adapter recomputes the canonical bytes and operation.
    /// Session.pin checks the original digest and the backend CAS compares
    /// every byte against the outbox before the first request can be sent.
    pub fn retry(self: Binding, source: anytype, a: A, context: Context, journal: Journal, row: *const Record, command: *const change.Command) !Result {
        if (!context.setting_admin) return error.Forbidden;
        try context.ensureActive();
        var session: Session = .{ .prior = row.*, .journal = journal, .state = try self.open(journal, row) };
        const next = session.state.preview();
        if (next.pending_command == null) return error.IncompleteCheckpointActivation;
        switch (command.*) {
            .start => |*input| {
                if (next.phase != .start or input.next.replicas.len != self.voters) return error.CheckpointActivationChanged;
            },
            .install => |*input| {
                if (next.phase != .install or input.candidate.placement.replica_id != next.slot.?) return error.CheckpointActivationChanged;
            },
            .collect => |*input| {
                if (next.phase != .collect) return error.CheckpointActivationChanged;
                if (session.state.ballot) |prior| try change.requireRefresh(input.ballot.decision, prior);
            },
            .approve => |*input| {
                if (next.phase != .approve or !std.meta.eql(input.cut, session.state.ballot.?.cut)) return error.CheckpointActivationChanged;
            },
            .publish => |*input| {
                if (next.phase != .publish or input.observed_archive != null) return error.CheckpointActivationChanged;
                try session.state.ballot.?.requireRetry(input.decision);
            },
            .inspect => return error.InvalidCheckpointActivation,
        }
        return Controller.submit(&session, source, a, context, command);
    }

    pub fn preview(self: Binding, journal: Journal) !Preview {
        const session = try self.load(journal);
        return session.state.preview();
    }

    /// After publication the predecessor may no longer be mounted. The
    /// operation and voter count come from independent operator inventory.
    /// A cold caller can only replay an exact pending publication or query
    /// its committed archive. A ready but unpinned ballot is insufficient.
    pub fn recoverPublication(self: Binding, source: anytype, a: A, context: Context, journal: Journal) !Result {
        if (!context.setting_admin) return error.Forbidden;
        try context.ensureActive();
        var session = try self.load(journal);
        const next = session.state.preview();
        if (next.paused) return error.Canceled;
        if (next.phase != .verify and (next.phase != .publish or next.pending_command == null))
            return if (next.pending_command != null) error.MetadataMutationOutcomeUnknown else error.IncompleteCheckpointActivation;
        const input = session.state.publication();
        return Controller.submit(&session, source, a, context, &input);
    }
};

const Session = struct {
    journal: Journal,
    prior: ?Record,
    state: Cursor,
    pinned: bool = false,
    dispatched: bool = false,

    fn save(self: *Session) !void {
        return self.savePinned(null);
    }

    fn savePinned(self: *Session, encoded: ?[]const u8) !void {
        self.state.generation = std.math.add(u64, self.state.generation, 1) catch return error.InvalidCheckpointActivation;
        const next = try self.state.encode(self.journal);
        try self.journal.replace(self.journal.ptr, self.prior, next, encoded);
        self.prior = next;
    }

    fn check(self: *const Session) !void {
        if (!std.meta.eql(self.prior, try self.journal.read(self.journal.ptr))) return error.CheckpointActivationChanged;
    }

    fn pin(raw: *anyopaque, ref: change.Reference, digest: Digest, encoded: []const u8) !void {
        const self: *@This() = @ptrCast(@alignCast(raw));
        if (!std.meta.eql(self.state.ref, ref) or std.meta.eql(digest, zero)) return error.CheckpointActivationChanged;
        if (self.state.published != null) return self.check();
        if (self.state.preview().pending_command) |old| {
            if (!std.meta.eql(old, digest)) return error.CheckpointActivationChanged;
        }
        self.state.pending = digest;
        try self.savePinned(encoded);
        self.pinned = true;
    }
};

/// Open once per authenticated roster snapshot. Keep the borrowed voter
/// keys and rosters immutable. Reopen after the membership round to supply
/// the actual exit, converted manifest and recipient commitment.
pub const Controller = struct {
    current: successor.Current,
    ref: change.Reference,
    next_cohort: Digest,
    voters: u8,

    pub fn init(a: A, current: successor.Current) !Controller {
        const prepared = try current.replacement().prepare(a);
        if (prepared.count < 2) return error.IncompleteCheckpointActivation;
        return .{
            .current = current,
            .ref = .{ .data_group = current.predecessor.scope.data_group, .operation = prepared.operation },
            .next_cohort = prepared.successor,
            .voters = @intCast(prepared.count),
        };
    }

    pub fn binding(self: *const Controller) Binding {
        return .{ .ref = self.ref, .voters = self.voters };
    }

    /// Dry run. Even at the last step this exposes no publication proof.
    pub fn preview(self: *const Controller, journal: Journal) !Preview {
        return self.binding().preview(journal);
    }

    /// An election can permanently fence a pinned collection or publication.
    /// Keep its original outbox intact while the operator presents the new
    /// leader's ballot. The catalog serializes collect against publication.
    /// A winning publication removes the reservation. A winning higher term
    /// replaces the ballot and clears the votes, fencing delayed proposals
    /// even if a stale store report is later observed.
    pub fn supersede(self: *const Controller, source: anytype, a: A, context: Context, journal: Journal, row: *const Record, original: *const change.Command, ballot: change.Ballot) !Result {
        if (!context.setting_admin) return error.Forbidden;
        try context.ensureActive();
        var session: Session = .{ .prior = row.*, .journal = journal, .state = try self.binding().open(journal, row) };
        const state = &session.state;
        const previous = state.preview();
        if (previous.pending_command == null or !std.meta.eql(original.reference() orelse return error.InvalidCheckpointActivation, self.ref))
            return error.CheckpointActivationChanged;
        const old = switch (original.*) {
            .collect => |*input| blk: {
                if (previous.phase != .collect or !std.mem.eql(u8, input.ballot.converted_manifest, ballot.converted_manifest))
                    return error.CheckpointActivationChanged;
                break :blk input.ballot.decision;
            },
            .publish => |*input| blk: {
                if (previous.phase != .publish or input.observed_archive != null) return error.CheckpointActivationChanged;
                try state.ballot.?.requireRetry(input.decision);
                break :blk input.decision;
            },
            else => return error.InvalidCheckpointActivation,
        };
        try client.requireDecision(self.ref, old);
        if (ballot.decision.cut.leader_term <= old.cut.leader_term) return error.CheckpointActivationChanged;
        try change.requireRefresh(ballot.decision, old);
        const replacement = try self.collection(a, state, ballot);

        // CAS the authenticated cursor and the original canonical bytes
        // before dispatch. A failed or interrupted reconciliation can always
        // retry the old command, including reading its terminal archive.
        {
            const encoded = try std.json.Stringify.valueAlloc(a, original.*, .{});
            defer a.free(encoded);
            try Session.pin(&session, self.ref, change.Progress.commandDigest(encoded), encoded);
        }
        const collected = try client.submit(source, a, context, &replacement);
        try session.check();
        const observed = try client.submit(source, a, context, &.{ .inspect = .{ .ref = self.ref, .collected = true } });
        const digest = observed.collected_sha256 orelse return error.InvalidResponse;
        if (observed.installed != state.count or collected.installed != state.count or
            !std.meta.eql(digest, collected.command_sha256 orelse return error.InvalidResponse))
            return error.CheckpointActivationChanged;
        try ballot.decision.requireRetry(observed.decision orelse return error.InvalidResponse);
        try context.ensureActive();
        state.appendReceipt(digest);
        state.pending = zero;
        state.ballot = ballot.decision;
        state.completed = 1;
        try session.save();
        return .{ .next = state.preview(), .confirmed = observed };
    }

    fn collection(self: *const Controller, a: A, state: *const Cursor, ballot: change.Ballot) !change.Command {
        try ballot.decision.validate(a, self.current);
        if (state.ballot) |prior| try change.requireRefresh(ballot.decision, prior);
        try @import("managed_successor_archive.zig").requireManifest(self.current.successor.scope, ballot.decision.target.converted, ballot.converted_manifest);
        return .{ .collect = .{ .ref = self.ref, .ballot = ballot } };
    }

    fn command(self: *const Controller, a: A, state: *const Cursor, step: Step) !change.Command {
        const next = state.preview();
        const current = self.current;
        const ref = self.ref;
        switch (step) {
            .start => |manifest| {
                if (next.phase != .start) return error.IncompleteCheckpointActivation;
                return .{ .start = .{
                    .predecessor = current.predecessor,
                    .authorized_revision = current.authorized_revision,
                    .generation = current.membership.generation,
                    .sealed = current.sealed,
                    .source_manifest = manifest,
                    .next = current.successor,
                } };
            },
            .install => |candidate| {
                if (next.phase != .install) return error.IncompleteCheckpointActivation;
                const slot = next.slot.?;
                const placement = candidate.placement;
                if (placement.replica_id != slot or placement.reporter_incarnation != current.voters[slot - 1].reporter or
                    !std.meta.eql(placement.group, current.successor.scope.range) or
                    !std.meta.eql(placement.identity, current.successor.replicas[slot - 1].identity) or
                    !std.meta.eql(candidate.offer.plan.cohort_digest orelse return error.InvalidCheckpointActivation, self.next_cohort))
                    return error.CheckpointActivationChanged;
                return .{ .install = .{ .ref = ref, .candidate = candidate.* } };
            },
            .collect => |ballot| {
                if (next.phase != .collect) return error.IncompleteCheckpointActivation;
                return self.collection(a, state, ballot);
            },
            .approve => |proof| {
                if (next.phase != .approve) return error.IncompleteCheckpointActivation;
                const decision = state.ballot.?;
                const voter = current.voters[next.slot.? - 1];
                try decision.validate(a, current);
                _ = try decision.verifyApproval(current, voter.node, proof);
                return .{ .approve = .{ .ref = ref, .cut = decision.cut, .node = voter.node, .proof = proof.* } };
            },
            .publish, .verify => {
                if (next.phase != (if (step == .verify) Phase.verify else Phase.publish))
                    return error.IncompleteCheckpointActivation;
                // A fresh publish must still match the observed reporters.
                // An exact retry may already be in the historical archive.
                if (step == .publish and next.pending_command == null) try state.ballot.?.validate(a, current);
                return state.publication();
            },
            .pause, .@"resume", .refresh, .confirm_slot => return error.InvalidCheckpointActivation,
        }
    }

    /// The pin is durable before submission. Ordinary retries must observe
    /// that same command. Only supersede can reconcile a later election.
    /// Cancellation pauses at a confirmed boundary without deleting work.
    pub fn advance(self: *const Controller, source: anytype, a: A, context: Context, journal: Journal, step: Step) !Result {
        return self.advanceAt(source, a, context, journal, null, step);
    }

    /// A driver may fetch signatures or prepare a file between observing the
    /// reservation and submitting the selected step. Pin against that exact
    /// local generation, even if a concurrent pause and resume kept the slot.
    pub fn advanceAt(self: *const Controller, source: anytype, a: A, context: Context, journal: Journal, expected: ?Preview, step: Step) !Result {
        if (!context.setting_admin) return error.Forbidden;
        try context.ensureActive();
        var session = try self.binding().load(journal);
        const state = &session.state;
        const previous = state.preview();
        if (expected) |cut| if (!std.meta.eql(cut, previous)) return error.CheckpointActivationChanged;
        try context.ensureActive();
        if (step == .pause or step == .@"resume") {
            if (previous.pending_command != null) return error.MetadataMutationOutcomeUnknown;
            if (previous.phase == .verify) return error.CheckpointActivationChanged;
            const paused = step == .pause;
            if (state.paused != paused) {
                state.paused = paused;
                try session.save();
            } else try session.check();
            return .{ .next = state.preview() };
        }
        if (previous.paused) return error.Canceled;
        if (step == .confirm_slot) return self.confirmSlot(&session, source, a, context);
        if (step == .refresh) {
            if (previous.pending_command != null) return error.MetadataMutationOutcomeUnknown;
            if (previous.phase == .start or previous.phase == .verify) return error.CheckpointActivationChanged;
            // Keep the preceding decision and transcript as floors. Recheck
            // every recipient with the metadata owner before recollecting.
            if (state.completed != 1) {
                state.completed = 1;
                try session.save();
            } else try session.check();
            return .{ .next = state.preview() };
        }
        const input = try self.command(a, state, step);
        return Controller.submit(&session, source, a, context, &input);
    }

    /// The voter submitted directly to metadata. Revalidate the exact
    /// slot in a linearizable read and advance only this journal generation.
    /// A lost read needs no durable intent or command replay.
    fn confirmSlot(self: *const Controller, session: *Session, source: anytype, a: A, context: Context) !Result {
        const state = &session.state;
        const previous = state.preview();
        if (previous.pending_command != null) return error.MetadataMutationOutcomeUnknown;
        const slot: change.Slot = .{
            .index = previous.slot orelse return error.IncompleteCheckpointActivation,
            .part = switch (previous.phase) {
                .install => .file,
                .approve => .approval,
                else => return error.IncompleteCheckpointActivation,
            },
        };
        const observed = try client.submit(source, a, context, &.{ .inspect = .{ .ref = self.ref, .slot = slot } });
        const receipt = observed.receipt orelse return error.IncompleteCheckpointActivation;
        const live = observed.live orelse return error.InvalidResponse;
        const current = self.current;
        if (live.count != current.voters.len or live.catalog_revision != current.catalog_revision or
            receipt.recipient.node != current.voters[slot.index - 1].node) return error.CheckpointActivationChanged;
        for (current.voters, live.reporters[0..live.count]) |voter, reporter| {
            if (reporter != voter.reporter) return error.StoreRootEnrollmentChanged;
        }
        if (slot.part == .approval) try state.ballot.?.validate(a, current);
        try context.ensureActive();
        try state.recordReceipt(observed, receipt.evidence_sha256);
        try session.save();
        return .{ .next = state.preview(), .confirmed = observed };
    }

    /// A caller can lose both replies after the ballot becomes durable. A
    /// reporter restart can then make the exact replay stale. Inspect the old
    /// ballot with its original reporters, leaving all new votes and publication
    /// subject to the live roster. The inspection itself is a different command.
    fn confirmCollected(session: *Session, source: anytype, a: A, context: Context, input: *const change.Command) !Result {
        const state = &session.state;
        const pending = state.preview().pending_command orelse return error.IncompleteCheckpointActivation;
        try context.ensureActive();
        try session.check();
        const observed = try client.submit(source, a, context, &.{ .inspect = .{ .ref = state.ref, .collected = true } });
        const digest = observed.collected_sha256 orelse return error.InvalidResponse;
        if (!std.meta.eql(digest, pending)) return error.CheckpointActivationChanged;
        try input.collect.ballot.decision.requireRetry(observed.decision orelse return error.InvalidResponse);
        try state.recordReceipt(observed, digest);
        try session.save();
        return .{ .next = state.preview(), .confirmed = observed };
    }

    // Live turns and binding-only cold recovery share the same pin,
    // response verification and compare-and-replace boundary.
    fn submit(session: *Session, source: anytype, a: A, context: Context, input: *const change.Command) !Result {
        const state = &session.state;
        const previous = state.preview();
        const observed = client.submitPinned(source, a, context, input, .{ .ptr = session, .pin = Session.pin, .dispatched = &session.dispatched }) catch |err| {
            if (!session.pinned) return err;
            if (previous.pending_command != null) {
                if (session.dispatched and input.* == .collect) switch (err) {
                    error.CheckpointActivationChanged,
                    error.CheckpointLeaderUnavailable,
                    error.StoreRootEnrollmentChanged,
                    error.MetadataMutationNotApplied,
                    error.MetadataMutationOutcomeUnknown,
                    => return confirmCollected(session, source, a, context, input) catch error.MetadataMutationOutcomeUnknown,
                    else => {},
                };
                return error.MetadataMutationOutcomeUnknown;
            }
            if (!session.dispatched) {
                state.pending = zero;
                try session.save();
                return err;
            }
            // Only a definite initial refusal releases a fresh pin. The
            // adapter never reports such a refusal after an ambiguous try.
            switch (err) {
                error.Forbidden,
                error.InvalidCheckpointActivation,
                error.InvalidCheckpointVerifier,
                error.CheckpointActivationChanged,
                error.IncompleteCheckpointActivation,
                error.StoreRootEnrollmentChanged,
                error.RaftMutationRequestNotSent,
                error.MetadataMutationNotApplied,
                error.TableTopologyProtocolUpgradeRequired,
                => {
                    state.pending = zero;
                    try session.save();
                },
                else => return error.MetadataMutationOutcomeUnknown,
            }
            return err;
        };
        if (observed.published != null and (observed.installed != state.count or observed.approvals != state.count))
            return error.MetadataMutationOutcomeUnknown;
        if (previous.phase == .verify) {
            try session.check();
        } else {
            // Persist an authenticated response even if cancellation arrived
            // during I/O. A failed CAS never returns terminal authority.
            state.confirm(observed) catch return error.MetadataMutationOutcomeUnknown;
            session.save() catch return error.MetadataMutationOutcomeUnknown;
        }
        return .{ .next = state.preview(), .confirmed = observed };
    }
};

pub const testing = if (@import("builtin").is_test) struct {
    const archive = @import("managed_successor_archive.zig");
    const cohort = @import("managed_replica_cohort.zig");
    const policy = @import("managed_checkpoint_policy.zig");
    const t = std.testing;

    const Memory = struct {
        row: ?Record = null,
        writes: usize = 0,
        reject_at: ?usize = null,
        cancel_on_write: ?*std.atomic.Value(bool) = null,

        fn read(raw: *anyopaque) !?Record {
            const self: *@This() = @ptrCast(@alignCast(raw));
            return self.row;
        }

        fn replace(raw: *anyopaque, old: ?Record, next: Record, _: ?[]const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (!std.meta.eql(self.row, old) or self.reject_at == self.writes) return error.CheckpointActivationChanged;
            self.row = next;
            self.writes += 1;
            if (self.cancel_on_write) |cancel| {
                cancel.store(true, .release);
                self.cancel_on_write = null;
            }
        }

        fn journal(self: *@This(), key: *const Digest) Journal {
            return .{ .ptr = self, .key = key, .read = read, .replace = replace };
        }
    };

    /// Model an authenticated owner with the real metadata planner, file
    /// evidence and archive verifier. A lost response occurs after apply.
    pub fn Owner(comptime Reader: type) type {
        return struct {
            a: A,
            base: Reader,
            current: successor.Current,
            revision: u64,
            rows: std.StringHashMapUnmanaged([]const u8) = .empty,
            removed: ?[]const u8 = null,
            calls: usize = 0,
            publications: usize = 0,
            lose: usize = 0,
            before_apply: ?anyerror = null,
            hide_terminal: bool = false,
            collection_reply: enum { valid, wrong_digest, stale_revision } = .valid,

            pub fn get(self: *@This(), key: []const u8) anyerror![]const u8 {
                if (self.removed) |missing| if (std.mem.eql(u8, missing, key)) return error.NotFound;
                return self.rows.get(key) orelse try self.base.get(key);
            }

            pub fn put(self: *@This(), key: []const u8, value: []const u8) !void {
                try self.rows.put(self.a, try self.a.dupe(u8, key), try self.a.dupe(u8, value));
            }

            pub fn delete(self: *@This(), key: []const u8) !void {
                try t.expect(change.isRecordKey(key) and self.rows.remove(key));
            }

            fn terminal(self: *@This(), scratch: A, group: u64, input: *const change.Command) !change.Progress {
                var buf: [192]u8 = undefined;
                const data = input.dataGroup();
                const floor = try policy.Activation.decode(try self.get(try policy.key(&buf, group, data)));
                return change.publishedProgress(scratch, self, .{
                    .metadata_group = group,
                    .published = floor,
                    .roster = try self.get(try cohort.key(&buf, group, data)),
                    .snapshot_index = self.revision,
                }, input);
            }

            fn apply(self: *@This(), scratch: A, input: *const change.Command) !change.Progress {
                const c = self.current;
                const group = c.previous.scope.range.metadata_group_id;
                const data = input.dataGroup();
                if (self.publications != 0 and !self.hide_terminal) return self.terminal(scratch, group, input);
                const auth: change.Authority = .{
                    .current = c.predecessor,
                    .previous = c.previous,
                    .catalog_revision = if (input.* == .start) c.authorized_revision else c.catalog_revision,
                    .commit_index = self.revision,
                    .voters = c.voters,
                    .keys = c.keys,
                };
                const previous = try change.readStart(scratch, self, group, data);
                const proposal = try change.prepare(scratch, self, group, auth, previous, input);
                if (proposal.publication) |selection| {
                    const publication = try archive.append(scratch, self, selection);
                    defer publication.deinit(scratch);
                    try proposal.applyRows(self);
                    var buf: [192]u8 = undefined;
                    for (publication.plan.slots) |slot| {
                        if (!std.mem.eql(u8, slot.previous.key, slot.next.key))
                            self.removed = try self.a.dupe(u8, slot.previous.key);
                        try self.put(slot.next.key, slot.next.value);
                    }
                    try self.put(try policy.key(&buf, group, data), &try selection.published.encode());
                    try self.put(try cohort.key(&buf, group, data), publication.roster);
                    self.publications += 1;
                    return self.terminal(scratch, group, input);
                }
                try proposal.applyRows(self);
                const after = try change.readStart(scratch, self, group, data);
                const check = try change.prepare(scratch, self, group, auth, after, input);
                if (check.changes.items.len != 0) return error.MetadataMutationOutcomeUnknown;
                var progress = check.progress;
                progress.observed = true;
                return progress;
            }

            pub fn systemCatalog(self: *@This(), a: A, context: Context, call: @import("../system_catalog/server_call.zig").Call) anyerror![]u8 {
                try t.expect(context.setting_admin and call == .change_managed_checkpoint);
                self.calls += 1;
                const bytes = call.change_managed_checkpoint;
                var request_arena = std.heap.ArenaAllocator.init(a);
                defer request_arena.deinit();
                const scratch = request_arena.allocator();
                const input = try change.decode(scratch, bytes);
                if (self.before_apply) |err| return err;
                var progress = try self.apply(scratch, &input);
                if (progress.collected_sha256 != null) switch (self.collection_reply) {
                    .valid => {},
                    .wrong_digest => progress.collected_sha256.?[0] ^= 1,
                    .stale_revision => progress.live.?.catalog_revision = progress.decision.?.cut.catalog_revision - 1,
                };
                if (self.lose != 0) {
                    self.lose -= 1;
                    return error.MetadataMutationOutcomeUnknown;
                }
                return std.json.Stringify.valueAlloc(a, progress.bindObserved(bytes), .{});
            }
        };
    }

    pub fn exercise(a: A, base: anytype, commit: archive.Commit) !void {
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const scratch = arena.allocator();
        const context: Context = .{ .setting_admin = true };
        var owner: Owner(@TypeOf(base)) = .{
            .a = scratch,
            .base = base,
            .current = commit.current,
            .revision = commit.published.revision,
        };
        const key: Digest = @splat(21);
        var storage: Memory = .{};
        const journal = storage.journal(&key);
        var initial = commit.current;
        initial.target = null;
        initial.catalog_revision = initial.authorized_revision;
        initial.membership = .{ .generation = initial.membership.generation, .joint_index = 0, .joint_term = 0, .exit_index = 0, .exit_term = 0 };
        const begin = try Controller.init(a, initial);
        const start: Step = .{ .start = commit.source_manifest };
        try t.expectEqual(Phase.start, (try begin.preview(journal)).phase);
        try t.expect(storage.row == null);
        try t.expectError(error.Forbidden, begin.advance(&owner, a, .{}, journal, start));
        storage.reject_at = 0;
        try t.expectError(error.CheckpointActivationChanged, begin.advance(&owner, a, context, journal, start));
        try t.expectEqual(0, owner.calls);
        storage.reject_at = null;
        var cancel = std.atomic.Value(bool).init(false);
        var bounded = context;
        bounded.cancellation = .fromAtomic(&cancel);
        storage.cancel_on_write = &cancel;
        try t.expectError(error.Canceled, begin.advance(&owner, a, bounded, journal, start));
        try t.expect((try begin.preview(journal)).pending_command == null);
        try t.expectEqual(0, owner.calls);
        try t.expectError(error.CheckpointActivationChanged, begin.advance(&owner, a, context, journal, .refresh));
        _ = try begin.advance(&owner, a, context, journal, .pause);
        try t.expectError(error.Canceled, begin.advance(&owner, a, context, journal, start));
        _ = try begin.advance(&owner, a, context, journal, .@"resume");
        try t.expectEqual(0, owner.calls);
        const other_key: Digest = @splat(22);
        try t.expectError(error.InvalidCheckpointActivation, begin.preview(storage.journal(&other_key)));
        storage.row.?[50] ^= 1;
        try t.expectError(error.InvalidCheckpointActivation, begin.preview(journal));
        storage.row.?[50] ^= 1;

        owner.lose = 2;
        try t.expectError(error.MetadataMutationOutcomeUnknown, begin.advance(&owner, a, context, journal, start));
        try t.expect((try begin.preview(journal)).pending_command != null);
        try t.expectError(error.MetadataMutationOutcomeUnknown, begin.advance(&owner, a, context, journal, .pause));
        try t.expectError(error.MetadataMutationOutcomeUnknown, begin.advance(&owner, a, context, journal, .refresh));
        try t.expectEqual(2, owner.calls);
        const restarted = try Controller.init(a, initial);
        const started = try restarted.advance(&owner, a, context, journal, start);
        try t.expectEqual(Phase.install, started.next.phase);
        try t.expectEqual(@as(?u16, 1), started.next.slot);
        try t.expect(started.next.pending_command == null);

        // Rebuild after actual membership and conversion material exists.
        const controller = try Controller.init(a, commit.current);
        try t.expectError(error.IncompleteCheckpointActivation, controller.advance(&owner, a, context, journal, .confirm_slot));
        try t.expectEqual(started.next, try controller.preview(journal));
        try t.expectError(error.CheckpointActivationChanged, controller.advance(&owner, a, context, journal, .{ .install = &commit.installations[1] }));
        storage.reject_at = storage.writes + 1;
        try t.expectError(error.MetadataMutationOutcomeUnknown, controller.advance(&owner, a, context, journal, .{ .install = &commit.installations[0] }));
        storage.reject_at = null;
        const installed_calls = owner.calls;
        try t.expectError(error.MetadataMutationOutcomeUnknown, controller.advance(&owner, a, context, journal, .confirm_slot));
        var different = commit.installations[0];
        different.wrapping_sha256[0] ^= 1;
        try t.expectError(error.CheckpointActivationChanged, controller.advance(&owner, a, context, journal, .{ .install = &different }));
        try t.expectEqual(installed_calls, owner.calls);
        for (commit.installations, 1..) |*candidate, slot| {
            const pending = try controller.preview(journal);
            try t.expectEqual(Phase.install, pending.phase);
            try t.expectEqual(@as(u16, @intCast(slot)), pending.slot.?);
            _ = try controller.advance(&owner, a, context, journal, .{ .install = candidate });
        }
        const ballot: Step = .{ .collect = .{ .decision = commit.decision, .converted_manifest = commit.converted_manifest } };
        owner.lose = 2;
        try t.expectError(error.MetadataMutationOutcomeUnknown, controller.advance(&owner, a, context, journal, ballot));
        const lost = try controller.preview(journal);
        try t.expectEqual(Phase.collect, lost.phase);
        try t.expect(lost.pending_command != null);
        const restarted_voters = try scratch.dupe(activation.Voter, commit.current.voters);
        restarted_voters[0].reporter += 1;
        owner.current.voters = restarted_voters;
        // A different receipt, stale catalog or missing file cannot clear the pin.
        inline for (.{ .wrong_digest, .stale_revision }) |fault| {
            owner.collection_reply = fault;
            try t.expectError(error.MetadataMutationOutcomeUnknown, controller.advance(&owner, a, context, journal, ballot));
        }
        owner.collection_reply = .valid;
        var missing_buf: [change.max_key_bytes]u8 = undefined;
        const missing = change.Address{ .data = lost.ref.data_group, .part = .file, .slot = 1 };
        owner.removed = try missing.key(&missing_buf, commit.current.previous.scope.range.metadata_group_id);
        try t.expectError(error.MetadataMutationOutcomeUnknown, controller.advance(&owner, a, context, journal, ballot));
        owner.removed = null;
        try t.expectEqual(lost.pending_command, (try controller.preview(journal)).pending_command);
        const collected = try controller.advance(&owner, a, context, journal, ballot);
        try t.expectEqual(lost.pending_command, collected.confirmed.?.collected_sha256);
        try t.expect(!std.meta.eql(lost.pending_command, collected.confirmed.?.command_sha256));
        try t.expectEqual(Phase.approve, collected.next.phase);
        try t.expect(collected.next.pending_command == null);
        try t.expectError(error.CheckpointActivationChanged, controller.advance(&owner, a, context, journal, .{ .approve = &commit.approvals[0] }));
        owner.current.voters = commit.current.voters;
        _ = try controller.advance(&owner, a, context, journal, .{ .approve = &commit.approvals[0] });
        const before_refresh = owner.calls;
        const refresh = try controller.advance(&owner, a, context, journal, .refresh);
        try t.expectEqual(Phase.install, refresh.next.phase);
        try t.expectEqual(before_refresh, owner.calls);
        try t.expectError(error.IncompleteCheckpointActivation, controller.advance(&owner, a, context, journal, ballot));
        for (commit.installations) |*candidate| {
            const confirmed = try controller.advance(&owner, a, context, journal, .confirm_slot);
            try t.expectEqual(candidate.recipient(), confirmed.confirmed.?.receipt.?.recipient);
        }
        _ = try controller.advance(&owner, a, context, journal, ballot);
        const votes = owner.calls;
        var forged = commit.approvals[0];
        forged.pq[0] ^= 1;
        if (controller.advance(&owner, a, context, journal, .{ .approve = &forged })) |_| return error.TestUnexpectedResult else |err| if (err == error.OutOfMemory) return err;
        try t.expectEqual(votes, owner.calls);
        for (commit.approvals, 1..) |*approval, slot| {
            const pending = try controller.preview(journal);
            try t.expectEqual(Phase.approve, pending.phase);
            try t.expectEqual(@as(u16, @intCast(slot)), pending.slot.?);
            try t.expectError(error.IncompleteCheckpointActivation, controller.advance(&owner, a, context, journal, .publish));
            // A separate voter sent its signature to metadata directly.
            // Observe the stored vote without ever handing it to the journal.
            const voter = commit.current.voters[slot - 1];
            _ = try client.submit(&owner, a, context, &.{ .approve = .{
                .ref = pending.ref,
                .cut = commit.decision.cut,
                .node = voter.node,
                .proof = approval.*,
            } });
            const confirmed = try controller.advance(&owner, a, context, journal, .confirm_slot);
            try t.expectEqual(voter.node, confirmed.confirmed.?.receipt.?.recipient.node);
        }
        try t.expectEqual(0, owner.publications);
        // Both publish replies are lost. The next worker has different
        // process incarnations and can recover only the archived decision.
        owner.lose = 2;
        try t.expectError(error.MetadataMutationOutcomeUnknown, controller.advance(&owner, a, context, journal, .publish));
        try t.expectEqual(1, owner.publications);
        const changed = try scratch.dupe(activation.Voter, commit.current.voters);
        changed[0].reporter += 1;
        var newer = commit.current;
        newer.voters = changed;
        const recovered = try Controller.init(a, newer);
        try t.expectError(error.MetadataMutationOutcomeUnknown, recovered.advance(&owner, a, context, journal, .pause));
        const done = try recovered.advance(&owner, a, context, journal, .publish);
        try t.expectEqual(Phase.verify, done.next.phase);
        try t.expectEqual(commit.published, done.confirmed.?.published.?);
        const terminal = storage.row.?;
        const confirmed = try recovered.advance(&owner, a, context, journal, .verify);
        try t.expectEqual(done.confirmed.?.checksum, confirmed.confirmed.?.checksum);
        try t.expectEqual(terminal, storage.row.?);
        try t.expectError(error.CheckpointActivationChanged, recovered.advance(&owner, a, context, journal, .pause));
        try t.expectError(error.CheckpointActivationChanged, recovered.advance(&owner, a, context, journal, .refresh));
        var wrong = try Cursor.open(&terminal, journal);
        wrong.published.?.checksum[0] ^= 1;
        storage.row = try wrong.encode(journal);
        try t.expectError(error.CheckpointActivationChanged, recovered.advance(&owner, a, context, journal, .verify));
        storage.row = terminal;
        owner.hide_terminal = true;
        try t.expectError(error.CheckpointActivationChanged, recovered.advance(&owner, a, context, journal, .verify));
        try t.expectEqual(1, owner.publications);
        try t.expectEqual(terminal, storage.row.?);
    }
} else struct {};
