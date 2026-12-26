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

//! Immutable accepted root epochs. Decoding/cryptographic consistency is not
//! live authority: only the metadata writer may accept a new epoch after its
//! independent enrollment/report checks and exact owner/head predecessor CAS.
const std = @import("std");
const local = @import("antfly_local_sources");
const barriers = @import("publication.zig");
const parent = @import("parent.zig");
const evidence = @import("attestation.zig");
const contract = local.storage_db_relational_schema_owner_contract;
const bootstrap = @import("bootstrap.zig");
const Digest = [32]u8;
const WorkToken = @import("../../replication/shard_work_routing.zig").Token;
const RootIdentity = local.storage_db_root_signing_identity;
const ConsensusProof = @import("../detached_proof.zig").ConsensusProof;
pub const Lineage = union(enum) {
    retained_parent: Digest,
    /// The serving replica has independently audited its native state and
    /// quorum-certified the SHARED native/raw Raft apply prefix. This also
    /// covers promoted followers that never installed a snapshot artifact.
    raft_replay: void,
    /// Binds the destination evidence and predecessor CAS to the committed
    /// shard assignment observed by the enrolled voter.
    quepaxa_replay: struct {
        work: WorkToken.Encoded,
        proof: ConsensusProof,
    },
    /// Current standalone-primary binding and the actual durable native
    /// namespace clock. Native sequences never stand in for Raft positions.
    native_recovery: void,
};
pub const Cut = local.storage_db_receipt_position.Position;
pub const Request = struct {
    lookup: @import("read.zig").Lookup,
    ordinal: u16,
    revision: u64,
    owner_digest: Digest,
    expected_epoch: u64,
    lineage: Lineage,
    proposal: union(enum) {
        audited: struct {
            destination: local.storage_db_relational_schema_root_contract.Evidence,
            observation: evidence.SignedRaftObservation,
        },
        bootstrap: bootstrap.CertifiedPreparation,
        audited_native: struct {
            destination: local.storage_db_relational_schema_root_contract.Evidence,
            observation: evidence.SignedNativeObservation,
        },
        native_bootstrap: evidence.SignedPreparation,
    },

    pub fn binding(self: @This()) contract.Binding {
        return switch (self.proposal) {
            .audited => |value| value.destination.value.rows.header.binding,
            .bootstrap => |value| value.preparation.value.binding,
            .audited_native => |value| value.destination.value.rows.header.binding,
            .native_bootstrap => |value| value.value.binding,
        };
    }
    pub fn physicalRoot(self: @This()) u128 {
        return switch (self.proposal) {
            .audited => |value| value.destination.value.physical_root,
            .bootstrap => |value| value.preparation.value.physical_root_incarnation,
            .audited_native => |value| value.destination.value.physical_root,
            .native_bootstrap => |value| value.value.physical_root_incarnation,
        };
    }
    pub fn completed(self: @This()) ?local.storage_read_consistency.ReadSafetyBarrier.FrozenProof {
        return switch (self.proposal) {
            .audited => |value| value.observation.rooted.completed,
            .bootstrap => |value| value.completed,
            .audited_native, .native_bootstrap => null,
        };
    }
    pub fn sourceCut(self: @This()) !?Cut {
        switch (self.proposal) {
            .audited => |value| {
                if (value.destination.value.rows.snapshot_cut != .raft) return error.InvalidControlReceiptPosition;
                return value.destination.value.rows.snapshot_cut;
            },
            .bootstrap => |value| {
                if (value.preparation.value.position) |position| {
                    if (position != .raft) return error.InvalidControlReceiptPosition;
                    return position;
                }
                return null;
            },
            .audited_native => |value| {
                if (value.destination.value.rows.snapshot_cut != .native) return error.InvalidControlReceiptPosition;
                return value.destination.value.rows.snapshot_cut;
            },
            .native_bootstrap => |value| {
                if (value.value.position) |position| if (position != .native) return error.InvalidControlReceiptPosition;
                return value.value.position;
            },
        }
    }

    pub fn validateShape(self: @This()) !void {
        try (@import("read.zig").OwnerReadRequest{ .lookup = self.lookup, .ordinal = self.ordinal }).validate();
        if (self.revision == 0 or self.revision == std.math.maxInt(u64) or self.expected_epoch == std.math.maxInt(u64) or
            std.mem.allEqual(u8, &self.owner_digest, 0)) return error.InvalidGenerationPublication;
        if (self.lineage == .retained_parent and std.mem.allEqual(u8, &self.lineage.retained_parent, 0)) return error.InvalidGenerationPublication;
        if ((self.lineage == .raft_replay or self.lineage == .quepaxa_replay) and self.completed() == null) return error.InvalidControlReceiptPosition;
        if ((self.lineage == .quepaxa_replay) != (if (self.completed()) |cut| cut.quepaxa != null else false)) return error.InvalidControlReceiptPosition;
        const incarnation = switch (self.proposal) {
            .audited => |value| blk: {
                try value.destination.value.validate();
                break :blk value.observation.proof.identity.metadata_incarnation;
            },
            .bootstrap => |value| blk: {
                if (self.lineage != .raft_replay and self.lineage != .quepaxa_replay) return error.InvalidGenerationPublication;
                try value.preparation.value.validate();
                break :blk value.proof.identity.metadata_incarnation;
            },
            .audited_native => |value| blk: {
                if (self.lineage != .native_recovery) return error.InvalidGenerationPublication;
                try value.destination.value.validate();
                break :blk value.observation.proof.identity.metadata_incarnation;
            },
            .native_bootstrap => |value| blk: {
                if (self.lineage != .native_recovery) return error.InvalidGenerationPublication;
                try value.value.validate();
                break :blk value.proof.identity.metadata_incarnation;
            },
        };
        const bound = self.binding();
        if (!std.mem.eql(u8, &bound.id, &self.lookup.id) or !std.mem.eql(u8, &bound.plan_digest, &self.lookup.plan_digest) or
            bound.fence.namespace.table_id != self.lookup.table or
            ((bound.authority == .native) != (self.lineage == .native_recovery)) or
            !std.mem.eql(u8, &incarnation, &self.lookup.metadata_incarnation)) return error.SchemaValidationJobChanged;
    }
    /// Reuse immutable physical evidence while unrelated owners advance the
    /// head. This changes only the next exact CAS intent, never signatures,
    /// epoch lineage or an uncertain physical operation.
    pub fn rebaseForReplay(self: @This(), head: barriers.Head, owner: barriers.Owner) !@This() {
        if (self.lineage == .retained_parent or self.lineage == .quepaxa_replay or self.expected_epoch != owner.root_epoch or
            head.phase == .succeeded or head.phase == .canceled) return error.GenerationPublicationChanged;
        var result = self;
        result.revision = head.revision;
        result.owner_digest = try parent.ownerDigest(owner, head);
        try result.requireDestination(head, owner, null);
        return result;
    }

    pub fn digest(self: @This()) !Digest {
        try self.validateShape();
        var state = std.crypto.hash.Blake3.init(.{});
        state.update("antfly/schema-validation-root-adoption/v1");
        var writer = std.Io.Writer.Hashing(std.crypto.hash.Blake3).initHasher(state, &.{});
        try std.json.Stringify.value(self, .{}, &writer.writer);
        var result: Digest = undefined;
        writer.hasher.final(&result);
        return result;
    }
    fn quepaxaReplayDigest(self: @This()) !Digest {
        var request = self;
        request.lineage.quepaxa_replay.proof = std.mem.zeroes(ConsensusProof);
        var state = std.crypto.hash.Blake3.init(.{});
        state.update("antfly/schema-validation-quepaxa-replay-assignment/v1");
        var writer = std.Io.Writer.Hashing(std.crypto.hash.Blake3).initHasher(state, &.{});
        try std.json.Stringify.value(request, .{}, &writer.writer);
        var result: Digest = undefined;
        writer.hasher.final(&result);
        return result;
    }

    pub fn signQuePaxaReplay(self: *@This(), root: RootIdentity.State, pq: *const RootIdentity.PqIdentity) !void {
        try self.validateShape();
        if (self.lineage != .quepaxa_replay) return error.InvalidGenerationPublication;
        const identity = try self.quepaxaSigner(self.binding());
        if (identity.root_incarnation != root.root_incarnation or !std.mem.eql(u8, &identity.public_key, &root.public_key))
            return error.SchemaValidationJobChanged;
        self.lineage.quepaxa_replay.proof = try ConsensusProof.sign(.quepaxa_schema_replay, root, pq, try self.quepaxaReplayDigest());
    }

    pub fn verifyReplayEnrollment(self: *const @This(), reader: anytype, group: u64) !void {
        if (self.lineage != .quepaxa_replay) return;
        const signer = try self.quepaxaSigner(self.binding());
        var scratch: [16 * 1024]u8 = undefined;
        var fixed = std.heap.FixedBufferAllocator.init(&scratch);
        const public = try @import("../hybrid_proof.zig").retainedRootVerifier(fixed.allocator(), reader, group, signer, true) orelse return error.InvalidGenerationPublication;
        if (!self.lineage.quepaxa_replay.proof.matchesEnrollment(public)) return error.InvalidGenerationPublication;
    }

    fn quepaxaSigner(self: @This(), expected: contract.Binding) !@import("../store_root_enrollment.zig").Identity {
        const identity = switch (self.proposal) {
            .audited => |value| blk: {
                const observation = value.observation;
                if (observation.proof.authority != .raft or observation.rooted.root_generation != observation.proof.root_generation or
                    !std.meta.eql(observation.rooted.observation.binding, expected)) return error.SchemaValidationJobChanged;
                try observation.proof.verify(try observation.evidenceDigest());
                break :blk observation.proof.identity;
            },
            .bootstrap => |value| blk: {
                try value.verifyQuePaxa(expected, self.lookup.metadata_incarnation);
                break :blk value.proof.identity;
            },
            else => return error.InvalidGenerationPublication,
        };
        const completed_prefix = self.completed() orelse return error.InvalidControlReceiptPosition;
        const cut = completed_prefix.quepaxa orelse return error.InvalidControlReceiptPosition;
        const work = WorkToken.decode(self.lineage.quepaxa_replay.work);
        if (work.group != expected.fence.owner_group_id or work.node != identity.node_id or
            work.application == 0 or work.configuration != cut.configuration or
            work.generation == 0 or work.generation > completed_prefix.applied_index or work.decision == 0 or
            !std.mem.eql(u8, &work.incarnation, &cut.incarnation) or
            !std.mem.eql(u8, &cut.incarnation, &self.lookup.metadata_incarnation))
            return error.InvalidControlReceiptPosition;
        return identity;
    }

    pub fn requireLaterQuePaxaWork(self: @This(), previous: @This()) !void {
        if (self.lineage != .quepaxa_replay and previous.lineage != .quepaxa_replay) return;
        if (self.lineage != .quepaxa_replay or previous.lineage != .quepaxa_replay) return error.InvalidGenerationPublication;
        const work = WorkToken.decode(self.lineage.quepaxa_replay.work);
        const old = WorkToken.decode(previous.lineage.quepaxa_replay.work);
        // A successor configuration carries forward the same application
        // history. Generation numbers are comparable only within that history.
        if (work.group != old.group or work.application != old.application or
            !std.mem.eql(u8, &work.incarnation, &old.incarnation) or
            work.configuration < old.configuration or work.generation <= old.generation)
            return error.GenerationPublicationChanged;
    }

    /// Attested lower bounds, NOT metadata report authority. The accepting
    /// context independently verifies this observation in its current writer.
    pub fn attestedScope(self: @This()) !evidence.RaftScope {
        if (self.proposal == .bootstrap) return self.proposal.bootstrap.attestedScope(self.binding(), self.lookup.metadata_incarnation);
        if (self.proposal != .audited) return error.InvalidControlReceiptPosition;
        const audited = self.proposal.audited;
        const observed = audited.observation.rooted.observation;
        const cut = observed.applied orelse return error.InvalidControlReceiptPosition;
        const proof = audited.observation.proof;
        if (proof.authority != .raft) return error.InvalidGenerationPublication;
        const scope: evidence.RaftScope = .{
            .metadata_incarnation = self.lookup.metadata_incarnation,
            .binding_digest = try evidence.bindingDigest(observed.binding),
            .identity = proof.identity,
            .reporter_incarnation = proof.reporter_incarnation,
            .replica_id = proof.authority.raft,
            .group_id = observed.binding.fence.owner_group_id,
            .root_generation = proof.root_generation,
            .physical_root_incarnation = observed.physical_root_incarnation,
            .reported_term = @max(cut.term, if (audited.observation.rooted.completed) |prefix| prefix.term else 0),
            .reported_applied_index = @max(cut.index, if (audited.observation.rooted.completed) |prefix| prefix.applied_index else 0),
        };
        try audited.observation.verify(scope);
        return scope;
    }
    pub fn nativeAttestedScope(self: @This()) !evidence.NativeScope {
        const Signer = struct { view: @import("../store_root_attestation.zig").NativeView, generation: u64 };
        const signer: Signer = switch (self.proposal) {
            inline .audited_native, .native_bootstrap => |value, tag| blk: {
                const proof = if (comptime tag == .audited_native) value.observation.proof else value.proof;
                if (proof.authority != .native) return error.InvalidControlReceiptPosition;
                break :blk .{ .view = .{ .identity = proof.identity, .reporter_incarnation = proof.reporter_incarnation, .binding_digest = proof.authority.native, .native_pin = proof.native_pin }, .generation = proof.root_generation };
            },
            else => return error.InvalidControlReceiptPosition,
        };
        _ = try self.sourceCut();
        const scope: evidence.NativeScope = .{
            .metadata_incarnation = self.lookup.metadata_incarnation,
            .binding_digest = try evidence.bindingDigest(self.binding()),
            .signing = signer.view,
            .root_generation = signer.generation,
            .physical_root_incarnation = self.physicalRoot(),
        };
        try scope.requireBinding(self.binding());
        switch (self.proposal) {
            .audited_native => |value| try value.observation.verify(scope),
            .native_bootstrap => |value| try value.verifyFor(self.binding(), self.physicalRoot()),
            else => unreachable,
        }
        return scope;
    }

    fn requireZeroProgress(self: @This(), head: barriers.Head, owner: barriers.Owner) !void {
        if ((head.install_revision != 0 and head.install_revision <= self.revision) or
            (head.publication_revision != 0 and head.publication_revision <= self.revision)) return error.GenerationPublicationChanged;
        for (std.meta.tags(barriers.Stage)) |stage| if (owner.has(stage)) return error.SchemaValidationRuntimeRecoveryRequired;
    }
    pub fn requireDestination(self: @This(), head: barriers.Head, owner: barriers.Owner, retained: ?parent.Request) !void {
        try self.validateShape();
        try self.lookup.require(head);
        if (self.ordinal != owner.ordinal or self.expected_epoch != owner.root_epoch or
            !std.mem.eql(u8, &self.owner_digest, &try parent.ownerDigest(owner, head))) return error.GenerationPublicationChanged;
        if (self.lineage == .native_recovery) {
            const scope = try self.nativeAttestedScope();
            try scope.requireBinding(owner.binding);
            if (retained != null or self.physicalRoot() == owner.physical_root_incarnation or
                !std.meta.eql(self.binding(), owner.binding)) return error.SchemaValidationRuntimeRecoveryRequired;
            if (self.proposal == .native_bootstrap) {
                try self.requireZeroProgress(head, owner);
                return;
            }
            const audited = self.proposal.audited_native;
            const observed = audited.observation.rooted.observation;
            if (observed.header == null or !std.meta.eql(observed.header.?, audited.destination.value.rows.header) or
                audited.destination.value.rows.snapshot_cut != .native or
                audited.destination.value.rows.snapshot_cut.native.sequence > observed.sequence or
                audited.destination.value.signing_root != scope.signing.identity.root_incarnation or
                audited.destination.value.physical_root != observed.physical_root_incarnation) return error.SchemaValidationRuntimeRecoveryRequired;
            try audited.destination.verify(scope.signing.identity.public_key);
            try parent.requireHeaderDecisions(head, audited.destination.value.rows.header);
            try requireReplayPhase(head, owner, audited.destination.value.rows.header);
            return;
        }
        const scope = if (self.lineage == .quepaxa_replay) null else try self.attestedScope();
        const identity = if (scope) |raft| raft.identity else quepaxa: {
            const signer = try self.quepaxaSigner(owner.binding);
            self.lineage.quepaxa_replay.proof.verify(.quepaxa_schema_replay, signer.public_key, try self.quepaxaReplayDigest()) catch return error.InvalidGenerationPublication;
            break :quepaxa signer;
        };
        if (self.proposal == .bootstrap) {
            if (retained != null or self.physicalRoot() == owner.physical_root_incarnation or
                !std.meta.eql(self.binding(), owner.binding)) return error.SchemaValidationRuntimeRecoveryRequired;
            // Historical epochs use the decisions that existed at adoption.
            try self.requireZeroProgress(head, owner);
            if (scope) |raft| try raft.requireBinding(owner.binding);
            return;
        }
        const audited = self.proposal.audited;
        const observed = audited.observation.rooted.observation;
        if (!std.meta.eql(observed.binding, owner.binding) or observed.header == null or
            !std.mem.eql(u8, &try observed.header.?.digest(), &try audited.destination.value.rows.header.digest()) or
            audited.destination.value.rows.snapshot_cut != .raft or
            audited.destination.value.rows.snapshot_cut.raft.index > observed.applied.?.index or
            audited.destination.value.rows.snapshot_cut.raft.term > observed.applied.?.term) return error.SchemaValidationRuntimeRecoveryRequired;
        switch (self.lineage) {
            .retained_parent => |grant| {
                const source = retained orelse return error.GenerationPublicationChanged;
                if (!std.mem.eql(u8, &grant, &try source.id()) or source.ordinal != self.ordinal or
                    !std.meta.eql(source.lookup, self.lookup)) return error.GenerationPublicationChanged;
                try source.requireDestination(head, owner, audited.destination, scope.?);
            },
            .raft_replay, .quepaxa_replay => {
                if (retained != null or audited.destination.value.physical_root == owner.physical_root_incarnation or
                    audited.destination.value.physical_root != observed.physical_root_incarnation or
                    audited.destination.value.signing_root != identity.root_incarnation) return error.SchemaValidationRuntimeRecoveryRequired;
                if (scope) |raft| try raft.requireBinding(owner.binding);
                try audited.destination.verify(identity.public_key);
                try parent.requireHeaderDecisions(head, audited.destination.value.rows.header);
                try requireReplayPhase(head, owner, audited.destination.value.rows.header);
            },
            .native_recovery => unreachable,
        }
    }
};

pub fn requireReplayPhase(head: barriers.Head, owner: barriers.Owner, header: contract.Header) !void {
    const canceling = head.phase == .canceling or head.phase == .canceled;
    if ((header.phase == .canceling or header.phase == .canceled) and !canceling) return error.SchemaValidationRuntimeRecoveryRequired;
    const digest = try header.digest();
    for ([_]barriers.Stage{ .released, .canceled, .installed, .failed, .ready }) |stage| {
        if (!owner.has(stage)) continue;
        const accepted = owner.headers[@backingInt(stage)];
        if (std.mem.eql(u8, &digest, &accepted)) return;
        if (header.release) |release| if (std.mem.eql(u8, &release.installed_digest, &accepted)) return;
        if (header.installation) |installed| if (std.mem.eql(u8, &installed.ready_digest, &accepted)) return;
        // Cancellation cannot publish a candidate. Its metadata decision and
        // certified replay coverage of ALL prior ACK cuts are mandatory; this
        // is not a phase-order shortcut for installation/publication.
        if ((stage == .failed or stage == .ready) and (header.phase == .canceling or header.phase == .canceled) and
            canceling and head.install_revision == 0) return;
        return error.SchemaValidationRuntimeRecoveryRequired;
    }
    if (header.phase == .installed or header.phase == .released) return error.SchemaValidationRuntimeRecoveryRequired;
}

pub fn includeCut(previous: ?Cut, value: Cut) !Cut {
    try value.validate();
    const before = previous orelse return value;
    try before.validate();
    if (std.meta.eql(value, before) or before.strictlyAfter(value)) return before;
    if (value.strictlyAfter(before)) return value;
    return error.InvalidControlReceiptPosition;
}

pub const Epoch = struct {
    request: Request,
    source_owner: barriers.Owner,
    /// Recomputed from immutable original preparation and archived signed ACKs
    /// by the accepting writer/reverse audit, never accepted from the caller.
    required_cut: ?Cut = null,

    pub fn number(self: @This()) u64 {
        return self.request.expected_epoch + 1;
    }
    pub fn digest(self: @This()) !Digest {
        var state = std.crypto.hash.Blake3.init(.{});
        state.update("antfly/schema-validation-accepted-root-epoch/v1");
        var writer = std.Io.Writer.Hashing(std.crypto.hash.Blake3).initHasher(state, &.{});
        try std.json.Stringify.value(self, .{}, &writer.writer);
        var result: Digest = undefined;
        writer.hasher.final(&result);
        return result;
    }
    pub fn validate(self: @This(), head: barriers.Head, retained: ?parent.Request) !void {
        if (self.request.revision >= head.revision) return error.InvalidGenerationPublication;
        try self.source_owner.validate(head);
        for (self.source_owner.accepted_revisions) |revision| if (revision > self.request.revision) return error.InvalidGenerationPublication;
        try self.request.requireDestination(head, self.source_owner, retained);
        if (self.request.lineage != .retained_parent and self.required_cut == null) {
            for (std.meta.tags(barriers.Stage)) |stage| if (self.source_owner.has(stage)) return error.InvalidGenerationPublication;
        }
        if (self.request.lineage == .retained_parent) {
            if (self.required_cut != null) return error.InvalidGenerationPublication;
        } else if (self.required_cut) |required| {
            const audited = (try self.request.sourceCut()) orelse return error.InvalidControlReceiptPosition;
            try required.requireNamespace(self.source_owner.binding.fence.namespace);
            if (!std.meta.eql(audited, required) and !audited.strictlyAfter(required)) return error.InvalidControlReceiptPosition;
            if (self.request.lineage == .raft_replay or self.request.lineage == .quepaxa_replay) {
                if (required != .raft) return error.InvalidControlReceiptPosition;
                const completed_prefix = self.request.completed() orelse return error.InvalidControlReceiptPosition;
                const configuration = if (completed_prefix.quepaxa) |cut| cut.configuration else completed_prefix.term;
                if (completed_prefix.applied_index < required.raft.index or configuration < required.raft.term) return error.InvalidControlReceiptPosition;
            } else if (required != .native) return error.InvalidControlReceiptPosition;
        }
    }
    pub fn successor(self: @This(), head: barriers.Head) !barriers.Owner {
        var result = self.source_owner;
        result.root_origin = result.initialRoot();
        result.root_epoch = self.number();
        result.root_digest = try self.digest();
        result.physical_root_incarnation = self.request.physicalRoot();
        try result.validate(head);
        return result;
    }
};
pub const EpochRecord = barriers.Record(Epoch, "SVRE", 64 * 1024);
pub const HistoricalProof = struct { epoch: u64, first_saved_epoch: u64, signed: evidence.SignedObservation };
pub const HistoricalProofRecord = barriers.Record(HistoricalProof, "SVRH", 48 * 1024);
