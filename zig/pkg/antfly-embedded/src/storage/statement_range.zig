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

//! Per-range visibility state for the versioned apply protocol. The caller
//! owns the primary write transaction, its ordered receipt and idempotence.
//! A failed stage must abort that entire transaction. No background writes
//! or independently retained views are needed to read this state.
const std = @import("std");
const keys = @import("internal_keys.zig");
const timeline = @import("statement_timeline.zig");
const Time = timeline.Time;

const prefix = keys.globalReplayPrefix(.statement_timeline);
const state_key = prefix ++ [_]u8{0};
const intent_prefix = prefix ++ [_]u8{1};
const debt_prefix = prefix ++ [_]u8{2};
const decision_prefix = prefix ++ [_]u8{3};

// Replay must reproduce the original rejection even if the catalog or
// primary has changed since the ordered receipt was written.
// One slot per range suffices because apply publishes receipts in order.
pub const rejection_key = prefix ++ [_]u8{4};
pub const merge_copy_key = prefix ++ [_]u8{5};

pub const Rejection = enum(u8) {
    intent_conflict = 0,
    version_conflict = 1,
    catalog_epoch_changed = 2,
    catalog_scope_changed = 3,
    invalid_catalog_command = 4,
    dag_cycle = 5,
    dag_capacity = 6,
    dag_not_ready = 7,
    dag_owner_changed = 8,
    dag_revision_changed = 9,
    dag_busy = 10,
    dag_attempt_conflict = 11,
    dag_invalid_mutation = 12,
    topology_busy = 13,
    topology_changed = 14,
    topology_missing = 15,
    topology_completed = 16,
    topology_catalog_changed = 17,
    handoff_sealed = 18,
    cutover_required = 19,
    row_policy_denied = 20,
    row_policy_authentication_required = 21,
    row_policy_catalog_changed = 22,
    row_policy_forbidden = 23,
    row_policy_mutation_unsupported = 24,
    row_policy_unsupported = 25,
    // These values are durable. A lock refusal consumes one metadata
    // position without creating a row version or advancing the read clock.
    sql_invalid_lock_class = 26,
    sql_invalid_lock_effect = 27,
    sql_invalid_lock_owner = 28,
    sql_invalid_lock_resource = 29,
    sql_invalid_lock_scope = 30,
    sql_lock_effect_changed = 31,
    sql_lock_effect_expired = 32,
    sql_lock_effect_out_of_order = 33,
    sql_lock_limit_exceeded = 34,
    sql_lock_owner_busy = 35,
    sql_lock_owner_changed = 36,
    sql_lock_owner_not_registered = 37,
    sql_lock_plan_limit_exceeded = 38,

    unique_constraint_violation = 39,
    // The ordinary row failed history admission in the primary write.
    history_full = 40,

    const LockFailure = @import("pessimistic_lock/control.zig").Rejection;
    const LockMapping = struct { tag: Rejection, cause: LockFailure };
    const lock_failures = [_]LockMapping{
        .{ .tag = .sql_invalid_lock_class, .cause = error.InvalidLockClass },
        .{ .tag = .sql_invalid_lock_effect, .cause = error.InvalidLockEffect },
        .{ .tag = .sql_invalid_lock_owner, .cause = error.InvalidLockOwner },
        .{ .tag = .sql_invalid_lock_resource, .cause = error.InvalidLockResource },
        .{ .tag = .sql_invalid_lock_scope, .cause = error.InvalidLockScope },
        .{ .tag = .sql_lock_effect_changed, .cause = error.LockEffectChanged },
        .{ .tag = .sql_lock_effect_expired, .cause = error.LockEffectExpired },
        .{ .tag = .sql_lock_effect_out_of_order, .cause = error.LockEffectOutOfOrder },
        .{ .tag = .sql_lock_limit_exceeded, .cause = error.LockLimitExceeded },
        .{ .tag = .sql_lock_owner_busy, .cause = error.LockOwnerBusy },
        .{ .tag = .sql_lock_owner_changed, .cause = error.LockOwnerChanged },
        .{ .tag = .sql_lock_owner_not_registered, .cause = error.LockOwnerNotRegistered },
        .{ .tag = .sql_lock_plan_limit_exceeded, .cause = error.LockPlanLimitExceeded },
    };

    pub fn lockDecision(err: anyerror) ?Rejection {
        inline for (lock_failures) |row| if (err == row.cause) return row.tag;
        return null;
    }

    pub fn lockFailure(self: Rejection) ?LockFailure {
        inline for (lock_failures) |row| if (self == row.tag) return row.cause;
        return null;
    }

    const authority = @import("../usermgr/row_policy_authority.zig");
    pub const PolicyRejection = authority.MutationRejection;

    pub fn policyDecision(err: anyerror) ?Rejection {
        return switch (authority.mutationRejection(err) orelse return null) {
            error.RowPolicyDenied => .row_policy_denied,
            error.RowPolicyAuthenticationRequired => .row_policy_authentication_required,
            error.RowPolicyCatalogChanged => .row_policy_catalog_changed,
            error.Forbidden => .row_policy_forbidden,
            error.RowPolicyMutationUnsupported => .row_policy_mutation_unsupported,
            error.RowPolicyUnsupported => .row_policy_unsupported,
        };
    }

    /// These errors attest to an ordered no-effect receipt. A raw denial
    /// before receipt publication must never advance the applied prefix.
    pub fn policyFailure(self: Rejection) anyerror {
        return switch (self) {
            .row_policy_denied => error.TimelineRowPolicyDenied,
            .row_policy_authentication_required => error.TimelineRowPolicyAuthenticationRequired,
            .row_policy_catalog_changed => error.TimelineRowPolicyCatalogChanged,
            .row_policy_forbidden => error.TimelineRowPolicyForbidden,
            .row_policy_mutation_unsupported => error.TimelineRowPolicyMutationUnsupported,
            .row_policy_unsupported => error.TimelineRowPolicyUnsupported,
            else => error.InvalidTimelineRecord,
        };
    }

    pub fn recordedPolicyFailure(err: anyerror) ?PolicyRejection {
        return switch (err) {
            error.TimelineRowPolicyDenied => error.RowPolicyDenied,
            error.TimelineRowPolicyAuthenticationRequired => error.RowPolicyAuthenticationRequired,
            error.TimelineRowPolicyCatalogChanged => error.RowPolicyCatalogChanged,
            error.TimelineRowPolicyForbidden => error.Forbidden,
            error.TimelineRowPolicyMutationUnsupported => error.RowPolicyMutationUnsupported,
            error.TimelineRowPolicyUnsupported => error.RowPolicyUnsupported,
            else => null,
        };
    }

    pub fn topologyDecision(err: anyerror) ?Rejection {
        return switch (err) {
            error.IntegrityTopologyBusy => .topology_busy,
            error.IntegrityTopologyChanged => .topology_changed,
            error.IntegrityTopologyFenceMissing => .topology_missing,
            error.IntegrityTopologyCompleted => .topology_completed,
            error.IntegrityCatalogChanged => .topology_catalog_changed,
            error.GenerationHandoffSealed => .handoff_sealed,
            error.IntegrityTopologyCutoverRequired => .cutover_required,
            else => null,
        };
    }

    pub fn topologyFailure(self: Rejection) anyerror {
        return switch (self) {
            .topology_busy => error.IntegrityTopologyBusy,
            .topology_changed => error.IntegrityTopologyChanged,
            .topology_missing => error.IntegrityTopologyFenceMissing,
            .topology_completed => error.IntegrityTopologyCompleted,
            .topology_catalog_changed => error.IntegrityCatalogChanged,
            .handoff_sealed => error.GenerationHandoffSealed,
            .cutover_required => error.IntegrityTopologyCutoverRequired,
            else => error.InvalidTimelineRecord,
        };
    }

    /// Only classify decisions from staging the validated fence against
    /// the ordered state. Preflight and local storage errors must retry.
    pub fn dagDecision(err: anyerror) ?Rejection {
        return switch (err) {
            error.GraphCycle => .dag_cycle,
            error.GraphConstraintCapacity => .dag_capacity,
            error.GraphConstraintNotReady => .dag_not_ready,
            error.GraphConstraintOwnerChanged => .dag_owner_changed,
            error.GraphConstraintRevisionChanged => .dag_revision_changed,
            error.IntegrityTopologyBusy, error.GraphConstraintBusy => .dag_busy,
            error.GraphConstraintAttemptConflict => .dag_attempt_conflict,
            error.InvalidDagMutation => .dag_invalid_mutation,
            else => null,
        };
    }

    pub fn dagFailure(self: Rejection) anyerror {
        return switch (self) {
            .dag_cycle => error.TimelineDagCycle,
            .dag_capacity => error.TimelineDagCapacity,
            .dag_not_ready => error.TimelineDagNotReady,
            .dag_owner_changed => error.TimelineDagOwnerChanged,
            .dag_revision_changed => error.TimelineDagRevisionChanged,
            .dag_busy => error.TimelineDagBusy,
            .dag_attempt_conflict => error.TimelineDagAttemptConflict,
            .dag_invalid_mutation => error.TimelineDagInvalidMutation,
            else => error.InvalidTimelineRecord,
        };
    }

    /// Only deterministic catalog decisions may advance the applied
    /// position. A missing local catalog or a worker stall must retry.
    pub fn catalogFailure(self: Rejection) anyerror {
        return switch (self) {
            .catalog_epoch_changed => error.TimelineArtifactEpochChanged,
            .catalog_scope_changed => error.TimelineArtifactScopeChanged,
            .invalid_catalog_command => error.TimelineArtifactInvalidCommand,
            .dag_busy, .dag_revision_changed => self.dagFailure(),
            else => error.InvalidTimelineRecord,
        };
    }

    pub fn encode(self: Rejection, position: ReceiptPosition, bytes: *[17]u8) []const u8 {
        std.mem.writeInt(u64, bytes[0..8], position.term, .big);
        std.mem.writeInt(u64, bytes[8..16], position.index, .big);
        // Keep the original 16-byte intent-conflict encoding canonical.
        if (self == .intent_conflict) return bytes[0..16];
        bytes[16] = @backingInt(self);
        return bytes;
    }

    fn decode(bytes: []const u8) !Rejection {
        if (bytes.len != 16 and bytes.len != 17) return error.InvalidTimelineRecord;
        if (std.mem.readInt(u64, bytes[0..8], .big) == 0 or std.mem.readInt(u64, bytes[8..16], .big) == 0)
            return error.InvalidTimelineRecord;
        if (bytes.len == 16) return .intent_conflict;
        return switch (bytes[16]) {
            1 => .version_conflict,
            2 => .catalog_epoch_changed,
            3 => .catalog_scope_changed,
            4 => .invalid_catalog_command,
            5 => .dag_cycle,
            6 => .dag_capacity,
            7 => .dag_not_ready,
            8 => .dag_owner_changed,
            9 => .dag_revision_changed,
            10 => .dag_busy,
            11 => .dag_attempt_conflict,
            12 => .dag_invalid_mutation,
            13 => .topology_busy,
            14 => .topology_changed,
            15 => .topology_missing,
            16 => .topology_completed,
            17 => .topology_catalog_changed,
            18 => .handoff_sealed,
            19 => .cutover_required,
            20 => .row_policy_denied,
            21 => .row_policy_authentication_required,
            22 => .row_policy_catalog_changed,
            23 => .row_policy_forbidden,
            24 => .row_policy_mutation_unsupported,
            25 => .row_policy_unsupported,
            39 => .unique_constraint_violation,
            40 => .history_full,
            else => {
                inline for (lock_failures) |row| if (@backingInt(row.tag) == bytes[16]) return row.tag;
                return error.InvalidTimelineRecord;
            },
        };
    }
};

test "statement lock denials preserve the exact outcome through receipt replay" {
    const Failure = @import("pessimistic_lock/control.zig").Rejection;
    const entry: ReceiptPosition = .{ .term = 7, .index = 13 };
    inline for (@typeInfo(Failure).error_set.error_names.?) |name| {
        const err = @field(Failure, name);
        var bytes: [17]u8 = undefined;
        const reason = Rejection.lockDecision(err) orelse return error.MissingLockRejection;
        const restored = try Rejection.decode(reason.encode(entry, &bytes));
        try std.testing.expectEqual(err, restored.lockFailure().?);
    }
    try std.testing.expect(Rejection.lockDecision(error.RaftApplyWriterUnavailable) == null);
    try std.testing.expect(Rejection.lockDecision(error.InvalidLockRecord) == null);
    try std.testing.expect(Rejection.dag_busy.lockFailure() == null);
    var bytes: [17]u8 = undefined;
    const unique = try Rejection.decode(Rejection.unique_constraint_violation.encode(entry, &bytes));
    try std.testing.expectEqual(Rejection.unique_constraint_violation, unique);
    try std.testing.expect(unique.lockFailure() == null);
    const pressure = try Rejection.decode(Rejection.history_full.encode(entry, &bytes));
    try std.testing.expectEqual(@as(u8, 40), bytes[16]);
    try std.testing.expectEqual(Rejection.history_full, pressure);
    try std.testing.expect(pressure.lockFailure() == null);
    bytes[16] = 41;
    try std.testing.expectError(error.InvalidTimelineRecord, Rejection.decode(&bytes));
}

pub fn rejection(txn: anytype, position: ReceiptPosition) !?Rejection {
    const bytes = try raw(txn, &rejection_key) orelse return null;
    const reason = try Rejection.decode(bytes);
    if (std.mem.readInt(u64, bytes[8..16], .big) != position.index) return null;
    if (std.mem.readInt(u64, bytes[0..8], .big) != position.term) return error.InvalidTimelinePosition;
    return reason;
}

/// Literal row writers only admit an intent conflict.
pub fn rejected(txn: anytype, position: ReceiptPosition) !bool {
    const reason = try rejection(txn, position) orelse return false;
    if (reason != .intent_conflict) return error.InvalidTimelineRecord;
    return true;
}

const Id = [16]u8;

pub fn decisionKey(id: Id) [decision_prefix.len + 16]u8 {
    return decision_prefix ++ id;
}

// Retained only for the transaction metadata lifetime. A terminal abort
// must remain distinguishable from a missing or legacy decision.
pub const Outcome = struct {
    commit: ?Time,

    // Retain the local participant even when the reservation is removed.
    // Old 24-byte outcomes have no such evidence.
    ordinal: ?u32 = null,

    /// Set only by the coordinator after observing all terminal owners.
    certified: bool = false,

    pub fn encode(self: Outcome, id: Id, bytes: *[29]u8) []const u8 {
        std.mem.writeInt(u128, bytes[0..16], if (self.commit) |t| @backingInt(t) else 0, .big);
        if (self.ordinal) |index| {
            std.mem.writeInt(u32, bytes[16..20], index, .big);
            std.mem.writeInt(u64, bytes[20..28], std.hash.XxHash64.hash(0, &(id ++ bytes[0..20].*)), .big);
            if (self.certified) {
                bytes[20] = 1;
                std.mem.writeInt(u64, bytes[21..29], std.hash.XxHash64.hash(0, &(id ++ bytes[0..21].*)), .big);
                return bytes;
            }
            return bytes[0..28];
        }
        std.mem.writeInt(u64, bytes[16..24], std.hash.XxHash64.hash(0, &(id ++ bytes[0..16].*)), .big);
        return bytes[0..24];
    }
};

pub fn outcome(txn: anytype, id: Id) !?Outcome {
    const bytes = (try raw(txn, &decisionKey(id))) orelse return null;
    if (bytes.len != 24 and bytes.len != 28 and bytes.len != 29) return error.InvalidTimelineRecord;
    const t = try decodeTime(bytes[0..16]);
    const value = Outcome{
        .commit = if (@backingInt(t) == 0) null else t,
        .certified = bytes.len == 29,
        .ordinal = if (bytes.len >= 28) std.mem.readInt(u32, bytes[16..20], .big) else null,
    };
    if (value.certified and value.ordinal != 0) return error.InvalidTimelineRecord;
    var buffer: [29]u8 = undefined;
    if (!std.mem.eql(u8, bytes, value.encode(id, &buffer))) return error.InvalidTimelineRecord;
    return value;
}

pub fn reserved(key: []const u8) bool {
    return std.mem.startsWith(u8, key, &prefix) or std.mem.eql(u8, key, &keys.ordered_document_applied_entry_key);
}

pub const Owner = struct {
    lineage: Id,
    incarnation: Id,

    pub fn validate(owner: Owner) !void {
        const zero: Id = @splat(0);
        if (std.meta.eql(owner.lineage, zero) or std.meta.eql(owner.incarnation, zero))
            return error.InvalidTimelineOwner;
    }
};

pub const Entry = struct {
    owner: Owner,
    term: u64,
    index: u64,
    /// Previous ordered primary receipt in this range incarnation.
    predecessor: u64,
};

/// Input supplied by the ordered owner. The document timestamp retains
/// its TTL/version semantics. It cannot advance the statement timeline.
pub const RowClock = struct {
    lineage: Id,
    physical: u64,
    dependency: Time = Time.tick(0),
    history_commit_ns: ?i64 = null,
};

/// Immutable, private part of a prepared participant. The original
/// writes/deletes share the earlier PREPARE fields. A producer packet
/// authenticates its original input. A literal version guard has no
/// producer output. Its predicates belong to the ordered participant body.
/// No fields here are accepted on a public write or an idle close.
pub const PreparedVoteV1 = struct {
    const types = @import("db/types.zig");

    document_version_scheme: types.DocumentVersionScheme,
    commit_requires: ?types.CommitRequires = null,
    prepared_enrichments_json: ?[]const u8 = null,
    transforms: @FieldType(types.BatchRequest, "transforms"),
    predicates: @FieldType(types.BatchRequest, "predicates"),
    guarded: ?Guarded = null,

    // Range reads and explicit edges must be replayed with the same vote as
    // the document writes. Never infer these from a newer graph or routing
    // snapshot. Only the participant path may populate this envelope.
    pub const Guarded = struct {
        graph_writes: @FieldType(types.BatchRequest, "graph_writes"),
        graph_deletes: @FieldType(types.BatchRequest, "graph_deletes"),
        range_guards: @FieldType(types.BatchRequest, "range_guards"),
        graph_preparation: @FieldType(types.BatchRequest, "graph_preparation"),
        trigger_receipts: @FieldType(types.BatchRequest, "trigger_receipts"),
        trigger_preparation_proof: []const u8,
        trigger_preparation_group_id: u64,
        trigger_preparation_command_digest: ?[32]u8,
        trigger_preparation_admitted_at_seconds: i64,
        normalized_graph_rows: bool,
        schema_version: ?u32 = null,
        row_policy_principal_proof: []const u8,
        row_policy_database: []const u8,
        row_policy_admitted_at_seconds: i64,

        pub fn required(input: types.BatchRequest) bool {
            return input.graph_writes.len != 0 or input.graph_deletes.len != 0 or
                input.range_guards.len != 0 or input.normalized_graph_rows or input.graph_preparation != null or
                input.trigger_receipts.len != 0 or input.schema_version != null or input.row_policy_principal_proof.len != 0;
        }

        fn take(input: *types.BatchRequest) Guarded {
            var result: Guarded = undefined;
            const defaults: types.BatchRequest = .{};
            inline for (@typeInfo(Guarded).@"struct".field_names) |name| {
                @field(result, name) = @field(input, name);
                @field(input, name) = @field(defaults, name);
            }
            return result;
        }

        pub fn restore(self: Guarded, into: anytype) void {
            inline for (@typeInfo(Guarded).@"struct".field_names) |name| @field(into.*, name) = @field(self, name);
        }

        pub fn validate(self: Guarded) !void {
            const range = @import("range_protection.zig");
            if (self.range_guards.len > range.max_proofs) return error.TransactionTooLarge;
            for (self.range_guards) |proof| try range.validateProof(proof);
            if (self.trigger_receipts.len != 0) {
                if (self.trigger_preparation_group_id == 0 or self.trigger_preparation_admitted_at_seconds <= 0 or
                    self.trigger_preparation_proof.len == 0 or
                    self.trigger_preparation_proof.len > @import("../common/trigger_preparation_authority.zig").maximum_token_bytes)
                    return error.InvalidTimelineVote;
                // Only SQL commands carrying a command fence have this digest.
                // Its absence on a native graph prepare is part of the signed scope.
                if (self.trigger_preparation_command_digest) |digest|
                    if (std.mem.allEqual(u8, &digest, 0)) return error.InvalidTimelineVote;
                if (self.graph_preparation) |proof| try proof.validate();
            } else if (self.graph_preparation != null or self.trigger_preparation_group_id != 0 or
                self.trigger_preparation_admitted_at_seconds != 0 or self.trigger_preparation_proof.len != 0 or
                self.trigger_preparation_command_digest != null) return error.InvalidTimelineVote;
            if (self.row_policy_principal_proof.len == 0) {
                if (self.row_policy_database.len != 0 or self.row_policy_admitted_at_seconds != 0) return error.InvalidTimelineVote;
            } else {
                const authority = @import("../usermgr/row_policy_authority.zig");
                if (self.row_policy_principal_proof.len > authority.maximum_token_bytes or
                    self.row_policy_database.len == 0 or self.row_policy_database.len > authority.maximum_name_bytes or
                    self.row_policy_admitted_at_seconds <= 0) return error.InvalidTimelineVote;
            }
            inline for (.{ self.graph_writes, self.graph_deletes }) |edges| {
                for (edges) |edge| {
                    if (edge.index_name.len == 0 or edge.source.len == 0 or edge.target.len == 0 or edge.edge_type.len == 0)
                        return error.InvalidGraphEdges;
                    try @import("../graph/mutation_identity.zig").validate(edge.edge_id, edge.owner_document, edge.owner);
                }
            }
            for (self.graph_writes) |edge| if (!std.math.isFinite(edge.weight)) return error.InvalidGraphEdges;
        }
    };

    pub fn requiresUniqueAbsence(self: *const PreparedVoteV1) bool {
        for (self.predicates) |predicate| if (predicate.unique_absence) return true;
        return false;
    }

    pub fn hasPolicy(self: *const PreparedVoteV1) bool {
        const proof = self.guarded orelse return false;
        return proof.row_policy_principal_proof.len != 0;
    }

    /// SQL describes the operation to apply even on a table with policies
    /// disabled. A column binding is not evidence of an authenticated user.
    pub fn hasSqlBinding(self: *const PreparedVoteV1) bool {
        const binding = self.guarded orelse return false;
        return binding.schema_version != null or self.hasPolicy();
    }

    /// Predicates are durable PREPARE inputs even on a shard with no
    /// postimages. They never authorize a standalone row or an empty vote.
    pub fn hasInput(writes: usize, deletes: usize, prepared: ?PreparedVoteV1) bool {
        const vote = prepared orelse return writes != 0 or deletes != 0;
        if (vote.guarded) |guarded| {
            const rows = writes != 0 or deletes != 0 or vote.transforms.len != 0;
            const edges = guarded.graph_writes.len != 0 or guarded.graph_deletes.len != 0;
            const fenced = vote.hasSqlBinding() and (rows or vote.predicates.len != 0);
            if (!edges and guarded.range_guards.len == 0 and !fenced and
                !(rows and (guarded.normalized_graph_rows or guarded.trigger_receipts.len != 0))) return false;
            if (vote.document_version_scheme != .revision_v1 and (rows or vote.document_version_scheme != .legacy)) return false;
            if (vote.prepared_enrichments_json) |packet| return packet.len != 0 and rows;
            return vote.transforms.len == 0 and vote.commit_requires != .direct_enrichments;
        }
        if (vote.document_version_scheme != .revision_v1) return false;
        if (vote.prepared_enrichments_json) |packet|
            return packet.len != 0 and (writes != 0 or vote.transforms.len != 0 or deletes != 0);
        // A predicate may accompany literal deletes. No row, transform
        // or direct enrichment may evade frozen postimage validation.
        return vote.predicates.len != 0 and
            writes == 0 and vote.transforms.len == 0 and vote.commit_requires != .direct_enrichments;
    }

    pub fn capture(input: types.BatchRequest, origin: MetadataReceipt.Input) !PreparedVoteV1 {
        var literal = input;
        literal.prepared_enrichments_json = null;
        literal.commit_requires = null;
        const guarded = if (origin == .participant and Guarded.required(input)) Guarded.take(&literal) else null;
        if (guarded) |evidence| {
            if (literal.timestamp_ns == 0) return error.MissingTimelineClock;
            try evidence.validate();
            try MetadataReceipt.requireEnvelope(&literal);
        } else try MetadataReceipt.requireLiteralInput(&literal, origin);
        // Only a participant PREPARE can bind a schema or policy. Guarded.take
        // moves the complete binding, including a zero schema version.
        if (literal.source_producer != .ordinary or literal.schema_version != null or
            literal.row_policy_principal_proof.len != 0 or literal.row_policy_database.len != 0 or
            literal.row_policy_admitted_at_seconds != 0) return error.UnsupportedTimelineEffect;
        const vote: PreparedVoteV1 = .{
            .document_version_scheme = input.document_version_scheme,
            .commit_requires = input.commit_requires,
            .prepared_enrichments_json = input.prepared_enrichments_json,
            .transforms = input.transforms,
            .predicates = input.predicates,
            .guarded = guarded,
        };
        if (!hasInput(input.writes.len, input.deletes.len, vote)) return error.InvalidTimelineVote;
        return vote;
    }

    /// A staged attempt borrows immutable slices, not the caller's report
    /// callback. Never digest a large packet under proposal serialization.
    pub fn sameInput(self: PreparedVoteV1, other: PreparedVoteV1) bool {
        const left = self.prepared_enrichments_json orelse "";
        const right = other.prepared_enrichments_json orelse "";
        return self.document_version_scheme == other.document_version_scheme and self.commit_requires == other.commit_requires and
            std.meta.eql(self.guarded, other.guarded) and
            left.ptr == right.ptr and left.len == right.len and
            self.transforms.ptr == other.transforms.ptr and self.transforms.len == other.transforms.len and
            self.predicates.ptr == other.predicates.ptr and self.predicates.len == other.predicates.len;
    }

    pub fn restore(self: PreparedVoteV1, req: *types.TransactionIntentRequest) !void {
        if (!hasInput(req.writes.len, req.deletes.len, self)) return error.InvalidTimelineVote;
        req.document_version_scheme = self.document_version_scheme;
        req.commit_requires = self.commit_requires;
        req.prepared_enrichments_json = self.prepared_enrichments_json;
        req.transforms = self.transforms;
        req.predicates = self.predicates;
        if (self.guarded) |guarded| {
            try guarded.validate();
            guarded.restore(req);
        }
    }
};

/// Owned maintenance messages have their own isolated batch format.
/// Their timestamp belongs to the consensus stamp. A real publication
/// installs a new row version, while staging and rejection consume only
/// an ordered position. Never treat these as ordinary user mutations.
pub const ArtifactEffect = struct {
    const Request = @import("db/types.zig").BatchRequest;

    /// Range activation, dependencies, policy installs and LEANN records
    /// belong to the stamped range even without an artifact namespace.
    /// None can carry a document.
    pub fn isControl(req: Request) bool {
        return req.context_dependency != null or req.leann_record != null or req.graph_endpoint_cleanup or
            req.activate_range_tracking or req.row_policy_publication != null or req.row_policy_install_bundle.len != 0 or namespace(req) != null;
    }

    pub fn namespace(req: Request) ?[24]u8 {
        if (req.dag_source_fence) |command| return command.namespace;
        if (req.group_source) |command| return command.namespace;
        if (req.resolver_review) |command| return command.namespace;
        if (req.artifact_catalog) |command| return command.namespace;
        if (req.artifact_publication) |command| return command.namespace;
        if (req.artifact_publication_transport) |command| return command.namespace;
        return null;
    }

    /// Distributed workers send the captured artifact catalog separately.
    /// Acknowledgement and finish compare the receiver's own replay sequence.
    pub fn requireOrderedGroupSource(req: Request) !void {
        const contract = @import("db/group_source_contract.zig");
        const command = req.group_source orelse return error.InvalidGroupedSourceCommand;
        if (req.sync_level != .write or req.timestamp_ns != 0) return error.InvalidGroupedSourceCommand;
        try contract.validateRequest(req);
        if (command.definition.table_incarnation != std.mem.readInt(u64, command.namespace[0..8], .big))
            return error.IdentityNamespaceMismatch;
        switch (command.action) {
            .activate, .activate_catalog, .acknowledge => return error.UnsupportedTimelineEffect,
            .finish => if (command.finish.?.through_sequence != contract.Finish.receiver_local_sequence)
                return error.UnsupportedTimelineEffect,
            .invalidate => if (!std.mem.eql(u8, command.invalidate.?.owner.namespace[0..8], command.namespace[0..8]))
                return error.IdentityNamespaceMismatch,
            .publish => for (command.publish.?.sources) |cut| {
                if (!std.mem.eql(u8, cut.owner.namespace[0..8], command.namespace[0..8]))
                    return error.IdentityNamespaceMismatch;
            },
            .backfill, .retire, .claim, .heartbeat, .acknowledge_at_local_cut => {},
        }
    }

    pub fn requireGraphCleanup(req: Request) !void {
        // Local scans can produce different work on different voters. The
        // replicated effect must be the owner's bounded, guarded plan.
        if (!req.graph_endpoint_cleanup or !req.graph_endpoint_cleanup_planned) return error.InvalidBatchRequest;
        return @import("db/types.zig").validateGraphEndpointCleanupCommand(req);
    }

    pub fn requireIsolated(alloc: std.mem.Allocator, req: Request, clock: RowClock) !void {
        if (clock.history_commit_ns != null or req.sync_level != .write or req.timestamp_ns != 0 or
            req.source_producer != .unlabelled or req.transaction != null or req.online_source != null or
            req.merge_replication != null or req.merge_checkpoint != null)
            return error.UnsupportedTimelineEffect;
        if (req.activate_range_tracking) {
            if (clock.physical == 0) return error.MissingTimelineClock;
            return @import("range_protection.zig").requireStatementActivation(req);
        }
        if (req.row_policy_publication != null or req.row_policy_install_bundle.len != 0) {
            if (clock.physical == 0) return error.MissingTimelineClock;
            return @import("db/types.zig").validateRowPolicyPublicationRequest(req);
        }
        if (req.group_source != null) {
            if (clock.physical == 0) return error.MissingTimelineClock;
            return requireOrderedGroupSource(req);
        }
        if (req.dag_source_fence) |command| {
            // Online handoffs require their own topology admission.
            if (command.handoff_import != null or command.authority_handoff != null) return error.UnsupportedTimelineEffect;
            return @TypeOf(command).validateRequest(req);
        }
        if (req.context_dependency) |command| {
            try @import("db/types.zig").validateContextDependencyCommand(req);
            return command.validateStampedEffects(alloc);
        }
        if (req.graph_endpoint_cleanup) return requireGraphCleanup(req);
        if (req.activate_range_tracking) return @import("range_protection.zig").validateRequest(req);
        if (req.row_policy_publication != null or req.row_policy_install_bundle.len != 0)
            return @import("../api/batch_internal.zig").validateRowPolicyPublicationRequest(req);
        if (req.resolver_review != null) return @import("db/types.zig").validateResolverReviewCommand(req);
        if (req.leann_record != null) return @import("db/types.zig").validateLeannRecordCommand(req);
        try @import("db/types.zig").validateContextArtifactOutputBinding(req);
        if (req.artifact_catalog != null) return @import("db/artifact_inventory.zig").validateRequest(req);
        if (req.artifact_publication != null) return @import("db/artifact_publication.zig").validateRequest(alloc, req);
        if (req.artifact_publication_transport != null) return @import("db/artifact_publication_transport.zig").validateBatchRequest(req);
        return error.UnsupportedTimelineEffect;
    }
};

/// Constructed by the ordered owner after verifying the mounted range
/// and predecessor. No caller supplies this through the batch API.
pub const RegistryApply = struct {
    entry: Entry,
    vote: ?Assignment,
    independent_worker: bool = false,
};

pub const Assignment = struct {
    physical: u64,
    dependency: Time,
    proposed: Time,
};

pub const Command = union(enum) {
    /// Only after a drained, fenced baseline with no unresolved legacy work.
    baseline: Time,
    commit: Assignment,
    prepare: struct { id: Id, vote: Assignment, ordinal: ?u32 = null },
    resolve: struct { id: Id, commit: ?Time, ordinal: ?u32 = null },
    /// The participant has a durable BEGIN but never voted. An abort
    /// records the decision without releasing another transaction's debt.
    abort_unprepared: struct { id: Id, ordinal: ?u32 = null },
    confirm: struct { id: Id, commit: ?Time, ordinal: ?u32 = null },
    close: Time,
};

/// The data owner supplies the committed transition digest and the
/// validated source delta. Never infer either from local clocks or copy
/// notifications. All participants in a cover change share one plan.
pub const SourceSeal = struct {
    plan: [32]u8,
    bounds: [32]u8,
    copy: [32]u8 = @splat(0),
    // A draining donor has an immutable row image but cannot attest to a
    // successor yet. Only history acknowledgements may advance its position.
    drain: ?Drain = null,

    pub const Drain = struct {
        transition: u64,
        receiver: u64,

        pub fn encode(self: Drain, out: *[16]u8) void {
            std.mem.writeInt(u64, out[0..8], self.transition, .big);
            std.mem.writeInt(u64, out[8..16], self.receiver, .big);
        }

        pub fn decode(bytes: *const [16]u8) Drain {
            return .{
                .transition = std.mem.readInt(u64, bytes[0..8], .big),
                .receiver = std.mem.readInt(u64, bytes[8..16], .big),
            };
        }
    };

    pub fn finishesDrain(self: SourceSeal, prior: SourceSeal) bool {
        if (self.drain != null or prior.drain == null) return false;
        var completed = prior;
        completed.drain = null;
        return std.meta.eql(self, completed);
    }

    pub fn validate(self: SourceSeal) !void {
        if (self.drain) |cut| {
            if (cut.transition == 0 or cut.receiver == 0 or std.mem.allEqual(u8, &self.copy, 0)) return error.InvalidTimelineOwner;
        }
        if (std.mem.allEqual(u8, &self.plan, 0) or std.mem.allEqual(u8, &self.bounds, 0))
            return error.InvalidTimelineOwner;
    }

    /// Bind the receiver to exactly one ordered donor cut, including its
    /// contents. Either retained slot has the same role-ordered encoding.
    pub fn mergeCopy(transition: u64, attempt: u64, source: u64, destination: u64, donor_bounds: [32]u8, receiver_bounds: [32]u8, destination_bounds: [32]u8, sequence: u64, donor_copy: [32]u8) ![32]u8 {
        if (transition == 0 or attempt == 0 or source == 0 or destination == 0 or
            source == destination or sequence == 0) return error.InvalidTimelineOwner;
        var hash = std.crypto.hash.Blake3.init(.{});
        hash.update("antfly/merge-copy/v1");
        for ([_]u64{ transition, attempt, source, destination, sequence }) |number| {
            var bytes: [8]u8 = undefined;
            std.mem.writeInt(u64, &bytes, number, .big);
            hash.update(&bytes);
        }
        for ([_][32]u8{ donor_bounds, receiver_bounds, destination_bounds, donor_copy }) |digest| {
            if (std.mem.allEqual(u8, &digest, 0)) return error.InvalidTimelineOwner;
            hash.update(&digest);
        }
        var result: [32]u8 = undefined;
        hash.final(&result);
        return result;
    }

    pub fn splitCopy(bounds: [32]u8, progress: split_state.SplitImportProgress) ![32]u8 {
        const m = progress.marker;
        if (!m.bootstrap_complete or m.transition_id == 0 or m.attempt_epoch == 0 or
            m.source_group_id == 0 or m.destination_group_id == 0 or m.source_group_id == m.destination_group_id)
            return error.InvalidTimelineOwner;
        var hash = std.crypto.hash.Blake3.init(.{});
        hash.update("antfly/split-copy/v1");
        hash.update(&bounds);
        var marker: [33]u8 = undefined;
        var seq: [8]u8 = undefined;
        hash.update(split_state.encodeSplitBootstrapMarker(m, &marker));
        hash.update(split_state.encodeSplitDeltaFinalSeq(progress.sequence, &seq));
        var digest: [32]u8 = undefined;
        hash.final(&digest);
        return digest;
    }
};

pub const SealAction = enum { freeze, release };

const State = struct {
    entry: Entry,
    last: Time,
    closed: Time,
    close_position: u64,
    debts: u64,

    oldest: Time = Time.tick(0),

    // Changed by every row-bearing effect, including a resolved vote
    // whose commit instant equals the prepare instant.
    row_position: u64,
    // The assignment high-water mark includes votes. A vote alone never
    // advances the lower bound of the visible row image.
    row_since: Time,
    seal: ?SourceSeal = null,
    const seal_size = size + 112;
    const drain_size = seal_size + 16;
    const size = 148;
    const successor_size = size + @sizeOf(SuccessorRecord);
    fn recognizable(b: []const u8) bool {
        return (b.len == seal_size and (std.mem.eql(u8, b[0..4], "STF1") or std.mem.eql(u8, b[0..4], "STR1"))) or
            (b.len == drain_size and (std.mem.eql(u8, b[0..4], "STH1") or std.mem.eql(u8, b[0..4], "STX1"))) or
            (b.len == successor_size and std.mem.eql(u8, b[0..4], "STL4")) or
            (b.len == size and std.mem.eql(u8, b[0..4], "STL3"));
    }

    fn encode(s: State) [size]u8 {
        var b: [size]u8 = undefined;
        @memcpy(b[0..4], "STL3");
        @memcpy(b[4..20], &s.entry.owner.lineage);
        @memcpy(b[20..36], &s.entry.owner.incarnation);
        std.mem.writeInt(u64, b[36..44], s.entry.term, .big);
        std.mem.writeInt(u64, b[44..52], s.entry.index, .big);
        std.mem.writeInt(u128, b[52..68], @backingInt(s.last), .big);
        std.mem.writeInt(u128, b[68..84], @backingInt(s.closed), .big);
        std.mem.writeInt(u64, b[84..92], s.close_position, .big);
        std.mem.writeInt(u64, b[92..100], s.debts, .big);
        std.mem.writeInt(u128, b[100..116], @backingInt(s.oldest), .big);
        std.mem.writeInt(u64, b[116..124], s.row_position, .big);
        std.mem.writeInt(u128, b[124..140], @backingInt(s.row_since), .big);
        std.mem.writeInt(u64, b[140..148], std.hash.XxHash64.hash(0, b[0..140]), .big);
        return b;
    }

    // Only the exact installation can be acknowledged. The next ordered
    // effect emits an ordinary head, reclaiming this extension immediately.
    fn encodeSuccessor(s: State, record: *const SuccessorRecord) [successor_size]u8 {
        var bytes: [successor_size]u8 = undefined;
        bytes[0 .. size - 8].* = s.encode()[0 .. size - 8].*;
        bytes[0..4].* = "STL4".*;
        bytes[size - 8 .. successor_size - 8].* = record.*;
        std.mem.writeInt(u64, bytes[successor_size - 8 ..], std.hash.XxHash64.hash(0, bytes[0 .. successor_size - 8]), .big);
        return bytes;
    }

    fn encodeSeal(s: State, prior_term: u64, action: SealAction, seal: SourceSeal, bytes: *[drain_size]u8) []const u8 {
        bytes[0 .. size - 8].* = s.encode()[0 .. size - 8].*;
        bytes[0..4].* = if (action == .freeze) "STF1".* else "STR1".*;
        std.mem.writeInt(u64, bytes[140..148], s.entry.predecessor, .big);
        bytes[148..180].* = seal.plan;
        bytes[180..212].* = seal.bounds;
        bytes[212..244].* = seal.copy;
        std.mem.writeInt(u64, bytes[244..252], prior_term, .big);
        const end: usize = if (seal.drain) |cut| blk: {
            bytes[0..4].* = if (action == .freeze) "STH1".* else "STX1".*;
            cut.encode(bytes[252..268]);
            break :blk drain_size - 8;
        } else seal_size - 8;
        std.mem.writeInt(u64, bytes[end..][0..8], std.hash.XxHash64.hash(0, bytes[0..end]), .big);
        return bytes[0 .. end + 8];
    }

    fn decode(b: []const u8, owner: Owner) !State {
        if (!recognizable(b)) return error.InvalidTimelineRecord;
        const body = b[0 .. b.len - 8];
        if (std.mem.readInt(u64, b[body.len..][0..8], .big) != std.hash.XxHash64.hash(0, body))
            return error.InvalidTimelineRecord;
        if (!std.mem.eql(u8, b[4..20], &owner.lineage) or !std.mem.eql(u8, b[20..36], &owner.incarnation))
            return error.IncompatibleTimeline;
        const encoded_seal: ?SourceSeal = if (b.len == seal_size or b.len == drain_size) .{
            .plan = b[148..180].*,
            .bounds = b[180..212].*,
            .copy = b[212..244].*,
            .drain = if (b.len == drain_size) .decode(b[252..268]) else null,
        } else null;
        const s = State{
            .entry = .{
                .owner = owner,
                .term = std.mem.readInt(u64, b[36..44], .big),
                .index = std.mem.readInt(u64, b[44..52], .big),
                .predecessor = 0,
            },
            .seal = if (b[2] == 'F' or b[2] == 'H') encoded_seal else null,
            .row_position = std.mem.readInt(u64, b[116..124], .big),
            .last = try decodeTime(b[52..68]),
            .row_since = try decodeTime(b[124..140]),
            .closed = try decodeTime(b[68..84]),
            .close_position = std.mem.readInt(u64, b[84..92], .big),
            .debts = std.mem.readInt(u64, b[92..100], .big),
            .oldest = try decodeTime(b[100..116]),
        };
        if (encoded_seal) |frozen| {
            const prior = std.mem.readInt(u64, b[140..148], .big);
            if (prior == 0 or prior >= s.entry.index or s.debts != 0) return error.InvalidTimelineRecord;
            const term = std.mem.readInt(u64, b[244..252], .big);
            if (term == 0 or term > s.entry.term) return error.InvalidTimelineRecord;
            try frozen.validate();
        }
        if ((s.debts == 0) != (@backingInt(s.oldest) == 0) or @backingInt(s.oldest) > @backingInt(s.last))
            return error.InvalidTimelineRecord;
        if (!valid(s.row_since) or @backingInt(s.row_since) > @backingInt(s.last)) return error.InvalidTimelineRecord;
        if (s.row_position == 0 or s.row_position > s.entry.index or s.entry.term == 0 or s.close_position == 0 or s.close_position > s.entry.index)
            return error.InvalidTimelineRecord;
        return s;
    }

    // The row image, its lower bound and the proof of closure are one
    // ordered write. Future assignments exceed last. Earlier unresolved
    // votes still cap the readable interval in inspect(). A delayed decision
    // must preserve a newer row floor and the original proof of a later close.
    fn publishCommit(s: *State, at: Time) void {
        s.last = s.last.later(at);
        s.row_since = s.row_since.later(at);
        s.row_position = s.entry.index;
        if (@backingInt(at) > @backingInt(s.closed)) {
            s.closed = at;
            s.close_position = s.entry.index;
        }
    }

    fn assign(s: *State, a: Assignment) !void {
        const floor = try timeline.earliest(a.physical, a.dependency, s.last, s.closed);
        if (@backingInt(a.proposed) < @backingInt(floor) or !valid(a.proposed))
            return error.StaleTimelineAssignment;
        s.last = a.proposed;
    }
};

fn valid(t: Time) bool {
    return @backingInt(t) != std.math.maxInt(u128);
}

fn decodeTime(bytes: []const u8) !Time {
    if (bytes.len != 16) return error.InvalidTimelineRecord;
    const t: Time = @fromBackingInt(std.mem.readInt(u128, bytes[0..16], .big));
    if (!valid(t)) return error.InvalidTimelineRecord;
    return t;
}

fn raw(txn: anytype, key: []const u8) !?[]const u8 {
    return txn.get(key) catch |err| switch (err) {
        error.NotFound => null,
        else => return err,
    };
}

pub fn intentKey(id: Id) [intent_prefix.len + 16]u8 {
    return intent_prefix ++ id;
}

/// Scope probe for a document outside the durable serving interval. It
/// confers no read authority and must not suppress a corrupt timeline.
pub fn hasInstalledTimeline(txn: anytype) !bool {
    const bytes = try raw(txn, &state_key) orelse return false;
    _ = try decodeHead(bytes, null);
    return true;
}

pub fn requireLegacyMutation(txn: anytype) !void {
    if (try raw(txn, &state_key) != null) return error.MissingTimelineClock;
}

pub fn requireUnreserved(txn: anytype, id: Id) !void {
    // This guard runs for ordinary transactions too. Probe the batch overlay
    // without materializing a bound LSM snapshot just to test membership.
    var present: [2]bool = undefined;
    try txn.containsManySorted(&.{ &state_key, &intentKey(id) }, &present);
    if (present[0] or present[1]) return error.TimelineDecisionRequired;
}

// Prepared while the storage owner holds ordered apply admission. Only
// metadata transitions may advance the position without assigning time.
// Both returned writes must join the same commit as the ACK or cleanup.
/// Shared with the read path. Verify the physical history at replay, even
/// if a newer receipt would otherwise make the operation a no-op.
pub const Binding = struct {
    root: u128,
    namespace: @import("db/doc_identity.zig").Namespace,

    pub fn domain(binding: Binding) ?Id {
        const root = rootDomain(binding.root) orelse return null;
        var namespace: [24]u8 = undefined;
        @import("db/doc_identity.zig").encodeNamespace(&namespace, binding.namespace);
        var hash = std.crypto.hash.Blake3.init(.{});
        hash.update("antfly.statement.owner.v1");
        hash.update(&root);
        hash.update(&namespace);
        var digest: [32]u8 = undefined;
        hash.final(&digest);
        return digest[0..16].*;
    }
};

/// A same-group native checkpoint keeps its logical timeline and installs a
/// fresh local root. The receiver derives source from the verified primary
/// origin and cut independently from the ordered projection.
pub const NativeMount = struct {
    source: Binding,
    cut: Cut,
    cancellation: @import("antfly_cancellation").CancellationToken = .none,

    pub const Cut = struct {
        lineage: Id,
        position: ReceiptPosition,
        seal: ?SourceSeal,
        bounds: [32]u8,
    };

    /// Only the private receiver generation may make this transition. The
    /// donor must still own the exact installed effect, including its seal.
    pub fn stageHead(self: NativeMount, txn: *@import("docstore.zig").DocStore.Txn, mounted: Binding) !void {
        if (!self.source.namespace.eql(mounted.namespace) or self.source.root == mounted.root)
            return error.InvalidTimelineOwner;
        if (self.cut.seal) |seal| if (!std.meta.eql(self.cut.bounds, seal.bounds)) return error.InvalidTimelineOwner;
        const donor = self.source.domain() orelse return error.InvalidTimelineOwner;
        const destination = mounted.domain() orelse return error.InvalidTimelineOwner;
        const receipt = try @import("db/apply_receipts.zig").readOrderedApplyReceiptTxn(txn) orelse return error.InvalidTimelinePosition;
        if (!std.meta.eql(receipt, self.cut.position)) return error.InvalidTimelinePosition;
        const bytes = (try raw(txn, &state_key)) orelse return error.MissingTimelineBaseline;
        const held = try checkReceipt(try decodeHead(bytes, null), receipt);
        if (!std.meta.eql(held.entry.owner.lineage, self.cut.lineage) or
            !std.meta.eql(held.entry.owner.incarnation, donor) or
            !std.meta.eql(held.seal, self.cut.seal)) return error.InvalidTimelineOwner;

        // Keep all visibility clocks, debts and the original authenticated
        // seal or successor extension. Only the current physical domain moves.
        var storage: [State.successor_size]u8 = undefined;
        const rebound = storage[0..bytes.len];
        @memcpy(rebound, bytes);
        rebound[20..36].* = destination;
        const body = rebound[0 .. rebound.len - 8];
        std.mem.writeInt(u64, rebound[body.len..][0..8], std.hash.XxHash64.hash(0, body), .big);
        try txn.put(&state_key, rebound);
    }
};

pub fn rootDomain(root: u128) ?Id {
    if (root == 0) return null;
    var input: [16]u8 = undefined;
    std.mem.writeInt(u128, &input, root, .big);
    var hash = std.crypto.hash.Blake3.init(.{});
    hash.update("antfly/local-statement-root/v1");
    hash.update(&input);
    var digest: [32]u8 = undefined;
    hash.final(&digest);
    return digest[0..16].*;
}

const ReceiptPosition = @import("db/types.zig").OrderedApplyReceipt;

fn appliedHead(txn: anytype, prior: ?ReceiptPosition, binding: ?Binding) !?State {
    const bytes = (try raw(txn, &state_key)) orelse return null;
    return try checkReceipt(try decodeHead(bytes, binding), prior);
}

fn decodeHead(bytes: []const u8, binding: ?Binding) !State {
    if (!State.recognizable(bytes)) return error.InvalidTimelineRecord;
    const owner = Owner{ .lineage = bytes[4..20].*, .incarnation = if (binding) |b| b.domain() orelse return error.InvalidTimelineOwner else bytes[20..36].* };
    try owner.validate();
    return State.decode(bytes, owner);
}

fn checkReceipt(head: State, prior: ?ReceiptPosition) !State {
    const marker = prior orelse return error.InvalidTimelinePosition;
    if (head.entry.term != marker.term or head.entry.index != marker.index) return error.InvalidTimelinePosition;
    return head;
}

/// Lower bound of the current committed rows. A later reservation (even
/// after ABORT) can advance last without changing these rows. This sample
/// is only a scheduling hint and conveys no right to serve a read.
pub fn rowSince(txn: anytype, binding: Binding, lineage: Id) !Time {
    const receipt = try @import("db/apply_receipts.zig").readOrderedApplyReceiptTxn(txn);
    const head = try appliedHead(txn, receipt, binding) orelse return error.MissingTimelineBaseline;
    if (!std.meta.eql(head.entry.owner.lineage, lineage)) return error.IncompatibleTimeline;
    if (head.seal != null) return error.TimelineSealed;
    return head.row_since;
}

/// Called once per recovery page before opening the record cursor. An
/// incomplete restore must never be mistaken for a legacy store.
pub fn recoveryOwner(txn: anytype) !?Owner {
    const head = try recoveryHead(txn) orelse return null;
    return head.entry.owner;
}

fn recoveryHead(txn: anytype) !?State {
    const bytes = try raw(txn, &state_key) orelse {
        var cursor = try txn.openCursor();
        defer cursor.close();
        if (try cursor.seekAtOrAfter(&prefix)) |row| {
            if (std.mem.startsWith(u8, row.key, &prefix)) return error.MissingTimelineBaseline;
        }
        return null;
    };
    // Copy before the next get invalidates the transaction's scratch slice.
    const head = try decodeHead(bytes, null);
    return try checkReceipt(head, try @import("db/apply_receipts.zig").readOrderedApplyReceiptTxn(txn));
}

/// The pre-capture probe has no bound owner yet. Check the same receipt and
/// oldest unresolved vote as primary() without reopening either record.
pub fn checkRankedBaseline(txn: anytype) !bool {
    const head = try recoveryHead(txn) orelse return false;
    _ = try windowFromHead(txn, head);
    return true;
}

pub fn alreadyApplied(store: *@import("docstore.zig").DocStore, binding: Binding, incoming: ReceiptPosition) !bool {
    const receipts = @import("db/apply_receipts.zig");
    var read = try store.beginProbeTxn();
    defer read.abort();
    const prior = try receipts.readOrderedApplyReceiptTxn(&read);
    if (try receipts.orderedApplyDisposition(prior, incoming) != .already_applied) return false;
    _ = try appliedHead(&read, prior, binding);
    return true;
}

pub const AssignmentAt = struct {
    entry: Entry,
    assignment: Assignment,
};

pub const MetadataReceipt = struct {
    // Provisional until the caller commits these writes. A duplicate
    // receipt must not report the current head as its own assignment.
    row_time: ?Time = null,
    state: [State.drain_size]u8 = undefined,
    receipt: [16]u8 = undefined,
    writes: [2]@import("docstore.zig").KVPair = undefined,

    pub fn prepare(self: *MetadataReceipt, store: *@import("docstore.zig").DocStore, incoming: @import("db/types.zig").OrderedApplyReceipt) !?[]const @import("docstore.zig").KVPair {
        return self.prepareAt(store, incoming, .metadata, null);
    }

    // Only classify commands on activated roots. New controls must
    // participate explicitly before they can advance a visibility floor.
    pub fn requireRowEffect(batch: *const @import("db/types.zig").BatchRequest) !void {
        // A frozen row has the same effect contract as a prepared vote.
        // Controls and unprepared mutations keep the narrower envelope.
        if (batch.prepared_enrichments_json != null) {
            _ = try captureFrozenRow(batch.*);
            return;
        }
        try requireLiteralInput(batch, .row);
    }

    pub fn captureFrozenRow(batch: @import("db/types.zig").BatchRequest) !PreparedVoteV1 {
        return PreparedVoteV1.capture(batch, .row);
    }

    const Input = enum { row, participant };
    fn requireLiteralInput(batch: *const @import("db/types.zig").BatchRequest, kind: Input) !void {
        // Only PREPARE stores and resolves predicate outcomes, even when
        // the guarded mutation is just a literal delete.
        if (kind == .row and batch.predicates.len != 0) return error.UnsupportedTimelineEffect;
        if (batch.writes.len == 0 and batch.deletes.len == 0 and batch.transforms.len == 0 and
            batch.predicates.len == 0) return error.UnsupportedTimelineEffect;
        if (batch.timestamp_ns == 0) return error.MissingTimelineClock;
        try requireEnvelope(batch);
    }

    pub fn requireEnvelope(batch: *const @import("db/types.zig").BatchRequest) !void {
        @setEvalBranchQuota(10000);
        inline for (@typeInfo(@TypeOf(batch.*)).@"struct".field_names) |name| {
            if (comptime allowedField(name)) continue;
            const value = @field(batch.*, name);
            switch (@typeInfo(@TypeOf(value))) {
                .optional => if (value != null) return error.UnsupportedTimelineEffect,
                .pointer => |info| {
                    if (comptime info.size != .slice) @compileError("classify timeline field " ++ name);
                    if (value.len != 0) return error.UnsupportedTimelineEffect;
                },
                .bool => if (value) return error.UnsupportedTimelineEffect,
                .int => if (value != 0) return error.UnsupportedTimelineEffect,
                else => @compileError("classify timeline field " ++ name),
            }
        }
    }

    fn allowedField(comptime name: []const u8) bool {
        for ([_][]const u8{ "writes", "deletes", "transforms", "timestamp_ns", "document_version_scheme", "sync_level", "predicates", "schema_version", "source_producer", "row_policy_principal_proof", "row_policy_database", "row_policy_admitted_at_seconds", "reject_graph_transform_projections" }) |field| {
            if (std.mem.eql(u8, name, field)) return true;
        }
        return false;
    }

    pub const Effect = union(enum) {
        metadata,
        // Ordered owner controls advance the durable apply position but
        // carry no rows. Legacy and installed routes must never cross.
        control: ?Id,
        explicit: AssignmentAt,
        // Physical input carried by an already-ordered Raft command.
        rows: struct { batch: *const @import("db/types.zig").BatchRequest, clock: ?RowClock },
        close: struct { owner: Owner, through: Time },
        // Legacy resolutions cannot infer the timestamp of a 2PC decision.
        legacy_resolution,

        // Both the pre-schema replay probe and durable apply must retain the
        // lineage of a copy or cleanup without assigning it a new row time.
        pub fn mutation(batch: *const @import("db/types.zig").BatchRequest, clock: ?RowClock) Effect {
            if (clock) |stamp| {
                if (batch.merge_replication != null or batch.graph_endpoint_cleanup or batch.activate_range_tracking or batch.row_policy_publication != null)
                    return .{ .control = stamp.lineage };
            }
            return .{ .rows = .{ .batch = batch, .clock = clock } };
        }
    };

    pub fn prepareAt(self: *MetadataReceipt, store: *@import("docstore.zig").DocStore, incoming: @import("db/types.zig").OrderedApplyReceipt, effect: Effect, binding: ?Binding) !?[]const @import("docstore.zig").KVPair {
        self.row_time = null;
        var read = try store.beginProbeTxn();
        defer read.abort();
        return self.prepareTxn(&read, incoming, effect, binding);
    }

    pub fn prepareBoundControl(self: *MetadataReceipt, txn: anytype, incoming: ReceiptPosition, binding: Binding, lineage: ?Id) !?[]const @import("docstore.zig").KVPair {
        return self.prepareTxn(txn, incoming, .{ .control = lineage }, binding);
    }

    pub fn prepareHistoryControl(self: *MetadataReceipt, store: *@import("docstore.zig").DocStore, incoming: ReceiptPosition, binding: Binding, lineage: ?Id, command: @import("history_consumer.zig").Command) !?[]const @import("docstore.zig").KVPair {
        self.row_time = null;
        var read = try store.beginProbeTxn();
        defer read.abort();
        return self.prepareOrdered(&read, incoming, .{ .control = lineage }, binding, command.permitsMergeDrain());
    }

    fn prepareTxn(self: *MetadataReceipt, txn: anytype, incoming: ReceiptPosition, effect: Effect, binding: ?Binding) !?[]const @import("docstore.zig").KVPair {
        return self.prepareOrdered(txn, incoming, effect, binding, false);
    }

    fn prepareOrdered(self: *MetadataReceipt, txn: anytype, incoming: ReceiptPosition, effect: Effect, binding: ?Binding, history_drain: bool) !?[]const @import("docstore.zig").KVPair {
        const receipts = @import("db/apply_receipts.zig");
        const prior = try receipts.readOrderedApplyReceiptTxn(txn);
        const disposition = try receipts.orderedApplyDisposition(prior, incoming);
        const current = try appliedHead(txn, prior, binding);
        if (effect == .control) {
            if (effect.control) |lineage| {
                const migrated = current orelse return error.MissingTimelineBaseline;
                if (!std.meta.eql(migrated.entry.owner.lineage, lineage)) return error.IncompatibleTimeline;
            } else if (current != null) return error.MissingTimelineStamp;
        }
        if (effect == .rows) {
            if (effect.rows.clock) |clock| {
                const migrated = current orelse return error.MissingTimelineBaseline;
                if (!std.meta.eql(migrated.entry.owner.lineage, clock.lineage)) return error.IncompatibleTimeline;
                if (clock.physical == 0) return error.MissingTimelineClock;
            } else if (current != null) return error.MissingTimelineClock;
        }
        if (effect == .explicit) {
            const migrated = current orelse return error.MissingTimelineBaseline;
            if (!std.meta.eql(migrated.entry.owner, effect.explicit.entry.owner)) return error.IncompatibleTimeline;
        }
        if (effect == .close) {
            const migrated = current orelse return error.MissingTimelineBaseline;
            if (!std.meta.eql(migrated.entry.owner, effect.close.owner)) return error.IncompatibleTimeline;
            if (!valid(effect.close.through)) return error.StaleTimelineClose;
        }
        if (disposition == .already_applied) return null;
        self.writes[0] = receipts.orderedApplyReceiptWrite(incoming, &self.receipt);
        var head = current orelse return self.writes[0..1];
        if (head.seal) |seal| {
            if (!history_drain or seal.drain == null or effect != .control) return error.TimelineSealed;
        }
        if (incoming.term < head.entry.term) return error.InvalidTimelinePosition;
        head.entry = .{ .owner = head.entry.owner, .term = incoming.term, .index = incoming.index, .predecessor = prior.?.index };
        switch (effect) {
            .metadata, .control => {},
            .legacy_resolution => return error.TimelineDecisionRequired,
            .explicit => |at| {
                if (!std.meta.eql(at.entry, head.entry)) return error.InvalidTimelinePosition;
                try head.assign(at.assignment);
                head.publishCommit(head.last);
            },
            .close => |proposal| {
                // Rows can overtake a queued idle close. Consume the position
                // once, preserving a stronger floor and its actual proof.
                if (@backingInt(proposal.through) > @backingInt(head.closed)) {
                    head.closed = proposal.through;
                    head.close_position = incoming.index;
                }
            },
            .rows => |rows| {
                try requireRowEffect(rows.batch);
                const clock = rows.clock orelse return error.MissingTimelineClock;
                const assigned = try timeline.earliest(clock.physical, clock.dependency, head.last, head.closed);
                if (!valid(assigned)) return error.ClockExhausted;
                head.publishCommit(assigned);
                self.row_time = assigned;
            },
        }
        const encoded = if (head.seal) |seal| head.encodeSeal(prior.?.term, .freeze, seal, &self.state) else blk: {
            self.state[0..State.size].* = head.encode();
            break :blk self.state[0..State.size];
        };
        self.writes[1] = .{ .key = &state_key, .value = encoded };
        return self.writes[0..];
    }
};

/// Only minted after the baseline transaction has committed or its
/// exact durable receipt has been verified. A read probe cannot sign.
pub const InstalledBaseline = struct {
    binding: Binding,
    progress: Progress,
};

/// Read-only observations cannot attest installation of a migration cut.
pub const TimelineProbe = struct {
    binding: Binding,
    client_history: @import("db/mutation_admission.zig").History = .pending,
    progress: Progress,

    /// A nonblocking probe returns null only for apply contention.
    /// Missing durable state is a distinct error from Progress.load.
    /// Propagate that error without retrying or installing a baseline.
    pub fn require(owner: anytype, lineage: [16]u8) !TimelineProbe {
        return try owner.probeTimeline(lineage) orelse error.RaftApplyWriterUnavailable;
    }
};

/// Recover proposal bounds from the same applied root as its receipt.
/// Apply revalidates the predecessor and assignment.
pub const Progress = struct {
    owner: Owner,
    position: @import("db/types.zig").OrderedApplyReceipt,
    last: Time,
    closed: Time,

    seal: ?SourceSeal = null,

    pub fn load(txn: anytype, owner: Owner) !Progress {
        try owner.validate();
        const s = try State.decode((try raw(txn, &state_key)) orelse return error.MissingTimelineBaseline, owner);
        const receipt = (try @import("db/apply_receipts.zig").readOrderedApplyReceiptTxn(txn)) orelse return error.InvalidTimelinePosition;
        if (receipt.index != s.entry.index or receipt.term != s.entry.term) return error.InvalidTimelinePosition;
        return .{ .owner = owner, .position = receipt, .last = s.last, .closed = s.closed, .seal = s.seal };
    }

    pub fn propose(self: Progress, physical: u64, dependency: Time) !Assignment {
        if (self.seal != null) return error.TimelineSealed;
        const instant = try timeline.earliest(physical, dependency, self.last, self.closed);
        if (!valid(instant)) return error.ClockExhausted;
        return .{ .physical = physical, .dependency = dependency, .proposed = instant };
    }

    /// Heartbeats can close through outstanding reservations. Readers
    /// remain capped by their unresolved votes until resolution. Repeated
    /// or backward clock samples require no new log entry.
    pub fn idleClose(self: Progress, physical: u64) ?Time {
        if (self.seal != null) return null;
        const tick = Time.tick(physical);
        const through = if (@backingInt(self.last) > @backingInt(tick)) self.last else tick;
        return if (@backingInt(through) > @backingInt(self.closed)) through else null;
    }
};

/// A later applied receipt proves ordering, but it cannot attest that
/// the requested baseline was installed. Only acknowledge the exact cut.
pub fn verifyInstall(txn: anytype, entry: Entry, instant: Time, expected: ?*const SuccessorRecord) !void {
    const bytes = (try raw(txn, &state_key)) orelse return error.MissingTimelineBaseline;
    const state = try State.decode(bytes, entry.owner);
    if (expected) |record| {
        if (bytes.len != State.successor_size or !std.mem.eql(u8, bytes[State.size - 8 .. bytes.len - 8], record))
            return error.InvalidTimelineBaseline;
    } else if (bytes.len == State.successor_size) return error.InvalidTimelineBaseline;
    if (state.entry.term != entry.term or state.entry.index != entry.index or
        state.row_position != entry.index or state.close_position != entry.index or
        state.debts != 0 or state.closed != instant or state.last != instant or state.row_since != instant)
        return error.InvalidTimelineBaseline;
}

pub fn verifyHead(txn: anytype, owner: Owner, marker: @import("db/types.zig").OrderedApplyReceipt) !void {
    try owner.validate();
    const state = try State.decode((try raw(txn, &state_key)) orelse return error.MissingTimelineBaseline, owner);
    if (marker.term != state.entry.term or marker.index != state.entry.index) return error.InvalidTimelinePosition;
}

pub fn reservation(txn: anytype, id: Id) !Time {
    return (try readReservation(txn, id)).at;
}

// Legacy reservations remain resolvable but cannot be reissued as
// authenticated participant replies without the local BEGIN ordinal.
pub fn readReservation(txn: anytype, id: Id) !struct { at: Time, ordinal: ?u32 } {
    const bytes = (try raw(txn, &intentKey(id))) orelse return error.MissingTimelineVote;
    if (bytes.len != 16 and bytes.len != 20) return error.InvalidTimelineRecord;
    const ordinal = if (bytes.len == 20) std.mem.readInt(u32, bytes[16..20], .big) else null;
    const t = try decodeTime(bytes[0..16]);
    if (@backingInt(t) == 0) return error.InvalidTimelineRecord;
    const member = (try raw(txn, &orderedKey(t, id))) orelse return error.MissingTimelineVote;
    if (!std.mem.eql(u8, member, &id)) return error.InvalidTimelineRecord;
    return .{ .at = t, .ordinal = ordinal };
}

fn debtFloor(t: Time) [debt_prefix.len + 16]u8 {
    var buf: [16]u8 = undefined;
    std.mem.writeInt(u128, &buf, @backingInt(t), .big);
    return debt_prefix ++ buf;
}

fn orderedKey(t: Time, id: Id) [debt_prefix.len + 32]u8 {
    return debtFloor(t) ++ id;
}

// The checksummed head and the ordered votes change in one transaction.
// Votes increase strictly. Start at the persisted lower bound so LSM
// readers need not merge tombstones for every previously resolved vote.
// Require an exact timestamp and key/value match before using a successor.
fn seekOldestDebt(cursor: anytype, oldest: Time) !Id {
    const floor = debtFloor(oldest);
    cursor.setUpperBound(&decision_prefix);
    const row = (try cursor.seekAtOrAfter(&floor)) orelse return error.MissingTimelineVote;
    if (row.key.len != floor.len + 16 or !std.mem.startsWith(u8, row.key, &floor) or
        !std.mem.eql(u8, row.key[floor.len..], row.value)) return error.InvalidTimelineRecord;
    return row.key[floor.len..][0..16].*;
}

fn requireDrained(txn: anytype) !void {
    const alloc = if (comptime @hasField(@TypeOf(txn.*), "allocator")) txn.allocator else txn.alloc;
    if (try @import("transactions.zig").TxnManager.hasRelationLifetimeDebtInView(alloc, txn))
        return error.TimelineDrainRequired;
}

fn installDrained(txn: anytype, entry: Entry, instant: Time, successor: ?*const SuccessorRecord) !void {
    const initial = State{
        .entry = entry,
        .closed = instant,
        .row_position = entry.index,
        .last = instant,
        .row_since = instant,
        .close_position = entry.index,
        .debts = 0,
    };
    if (successor) |record| return txn.put(&state_key, &initial.encodeSuccessor(record));
    try txn.put(&state_key, &initial.encode());
}

fn pendingDrain(comptime reason: []const u8) error{TimelineDrainRequired} {
    std.log.debug("statement parent drain pending: " ++ reason, .{});
    return error.TimelineDrainRequired;
}

/// Capture a parent only inside a fenced transition. Validate both the
/// owner receipt and the durable vote/decision journals in this same view.
/// Metadata must keep this parent fenced until cutover or rollback.
pub fn drainedParent(txn: anytype, owner: Owner) !Progress {
    const progress = try Progress.load(txn, owner);
    const state = try State.decode((try raw(txn, &state_key)) orelse return error.MissingTimelineBaseline, owner);
    if (state.debts != 0) return pendingDrain("outstanding votes");
    {
        var cursor = try txn.openCursor();
        defer cursor.close();
        inline for (.{ intent_prefix, debt_prefix }) |key| {
            if (try cursor.seekAtOrAfter(&key)) |row| {
                if (std.mem.startsWith(u8, row.key, &key)) return pendingDrain("unresolved intents");
            }
        }
        // Full terminal journals and compact retry receipts must have
        // identical admission semantics. Neither GC timing nor retention
        // duration is evidence that a transaction has finished.
        const alloc = if (comptime @hasField(@TypeOf(txn.*), "allocator")) txn.allocator else txn.alloc;
        var item = try cursor.seekAtOrAfter(&decision_prefix);
        while (item) |row| : (item = try cursor.next()) {
            if (!std.mem.startsWith(u8, row.key, &decision_prefix)) break;
            if (row.key.len != decision_prefix.len + 16) return error.InvalidTimelineRecord;
            const id = row.key[decision_prefix.len..][0..16].*;
            if (!try @import("transactions.zig").retiredForHandoff(alloc, txn, owner, id)) return pendingDrain("unretired decision");
        }
    }
    requireDrained(txn) catch |err| switch (err) {
        error.TimelineDrainRequired => return pendingDrain("transaction or source work"),
        else => return err,
    };
    return progress;
}

/// A replicated snapshot preserves its lineage, receipts and pending
/// transactions. Only the physical owner changes. Call exclusively on a
/// verified private stage. On failure the caller discards the whole stage.
pub fn bindReplicaSnapshot(
    alloc: std.mem.Allocator,
    store: *@import("docstore.zig").DocStore,
    source_root: ?u128,
    destination: Binding,
) !void {
    var bytes: [@max(State.size, State.successor_size, State.drain_size)]u8 = undefined;
    var size: usize = undefined;
    var previous: Owner = undefined;
    var next: Owner = undefined;
    {
        var read = try store.beginReadTxn();
        defer read.abort();
        const head = try recoveryHead(&read) orelse return;
        const source: Binding = .{ .root = source_root orelse return error.InvalidTimelineOwner, .namespace = destination.namespace };
        previous = head.entry.owner;
        if (!std.meta.eql(previous.incarnation, source.domain() orelse return error.InvalidTimelineOwner))
            return error.InvalidTimelineOwner;
        next = .{ .lineage = previous.lineage, .incarnation = destination.domain() orelse return error.InvalidTimelineOwner };
        if (std.meta.eql(previous, next)) return;

        // recoveryHead verified the record format, checksum and matching
        // ordered receipt. Keep the entire historical parent or seal proof.
        const original = try read.get(&state_key);
        size = original.len;
        @memcpy(bytes[0..size], original);
        bytes[20..36].* = next.incarnation;
        const body = bytes[0 .. size - 8];
        std.mem.writeInt(u64, bytes[body.len..][0..8], std.hash.XxHash64.hash(0, body), .big);
        _ = try State.decode(bytes[0..size], next);
    }
    try @import("transactions.zig").bindReplicaRetirements(alloc, store, previous, next);
    try store.putBatch(&.{.{ .key = &state_key, .value = bytes[0..size] }}, &.{});
}

/// Detach a drained source history from an unpublished historical copy.
/// Use the source identity here. The newly allocated root cannot own this
/// head, and identity-preserving recovery must keep the entire image.
pub fn stageHistoricalReset(txn: *@import("docstore.zig").DocStore.Txn, source: ?Binding) !bool {
    const owner = try recoveryOwner(txn) orelse return false;
    if (source) |binding| {
        const domain = binding.domain() orelse return error.InvalidTimelineOwner;
        if (!std.meta.eql(owner.incarnation, domain)) return error.InvalidTimelineOwner;
    }
    const progress = try drainedParent(txn, owner);
    if (progress.seal != null) return error.TimelineSealed;
    if (try raw(txn, &merge_copy_key) != null) return error.MergeCopyFenced;

    // Never mutate beneath the cursor or discard an unknown journal family.
    // The drain above checked each outcome against its delivery journal.
    var decisions: std.ArrayList(Id) = .empty;
    defer decisions.deinit(txn.alloc);
    var has_rejection = false;
    {
        var cursor = try txn.openCursor();
        defer cursor.close();
        var next = try cursor.seekAtOrAfter(&prefix);
        while (next) |row| : (next = try cursor.next()) {
            if (!std.mem.startsWith(u8, row.key, &prefix)) break;
            if (std.mem.eql(u8, row.key, &state_key)) continue;
            if (std.mem.eql(u8, row.key, &rejection_key)) {
                _ = try Rejection.decode(row.value);
                has_rejection = true;
                continue;
            }
            if (row.key.len != decision_prefix.len + 16 or !std.mem.startsWith(u8, row.key, &decision_prefix))
                return error.InvalidTimelineRecord;
            const id = row.key[decision_prefix.len..][0..16].*;
            // Acknowledged registry decisions may survive a same-owner split.
            // A historical reset would orphan their retained external records
            // by removing the outcome required for recovery and redelivery.
            const terminal = (try outcome(txn, id)) orelse return error.MissingTimelineDecision;
            if (terminal.ordinal == null) return error.TimelineDrainRequired;
            try decisions.append(txn.alloc, id);
        }
    }
    for (decisions.items) |id| try txn.delete(&decisionKey(id));
    if (has_rejection) try txn.delete(&rejection_key);
    try txn.delete(&state_key);
    try txn.delete(&keys.ordered_document_applied_entry_key);
    return true;
}

/// A seal advances the applied cursor only. Existing readers and their
/// row/close intervals are unaffected. Release is a separate ordered
/// decision for an unchanged owner, including a cancelled handoff.
pub fn stageSeal(txn: anytype, entry: Entry, prior_term: u64, action: SealAction, seal: SourceSeal, duplicate: bool) !void {
    try seal.validate();
    if (entry.predecessor == 0 or entry.index <= entry.predecessor) return error.InvalidTimelinePosition;
    const parent = try drainedParent(txn, entry.owner);
    const bytes = (try raw(txn, &state_key)) orelse return error.MissingTimelineBaseline;
    var state = try State.decode(bytes, entry.owner);
    state.entry = entry;
    var scratch: [State.drain_size]u8 = undefined;
    const encoded = state.encodeSeal(prior_term, action, seal, &scratch);
    if (duplicate) {
        if (!std.mem.eql(u8, bytes, encoded)) return error.InvalidTimelinePosition;
        return;
    }
    if (parent.position.index != entry.predecessor or parent.position.term != prior_term or prior_term > entry.term)
        return error.InvalidTimelinePosition;
    switch (action) {
        .freeze => if (parent.seal) |prior| {
            if (!seal.finishesDrain(prior)) return error.TimelineSealed;
        },
        .release => if (!std.meta.eql(parent.seal orelse return error.InvalidTimelineOwner, seal)) return error.InvalidTimelineOwner,
    }
    try txn.put(&state_key, encoded);
}

// A floor is not a handoff identity. Keep only the current installation
// alongside the ordered receipt. All other entry fields are checked by
// verifyInstall and State.decode. Encode without native struct padding.
const split_state = @import("db/range_state.zig");
pub const Receiver = union(enum) {
    retained: usize,
    // An unchanged range keeps its one parent. Its ordered producer
    // bindings can still refer to the donor of this exact merge.
    merge_producer: @import("db/merge_contract.zig").TimelineMergeScope,
    split_destination: split_state.SplitImportProgress,
    split_source: struct { cut: split_state.SplitImportProgress, key: []const u8, end: []const u8 },
};

pub const SuccessorRecord = [43 + 2 * 80 + 32]u8;

pub fn successorRecord(entry: Entry, bounds: [32]u8, parents: []const Progress, receiver: Receiver) !SuccessorRecord {
    if (parents.len == 0 or parents.len > 2) return error.InvalidTimelineOwner;
    var bytes: SuccessorRecord = @splat(0);
    bytes[0] = 3;
    bytes[1] = @intCast(parents.len);
    switch (receiver) {
        .retained, .merge_producer => {
            const slot = if (receiver == .retained) receiver.retained else 0;
            if (receiver == .merge_producer) {
                const scope = receiver.merge_producer;
                if (parents.len != 1) return error.InvalidTimelineOwner;
                try scope.validate();
            }
            if (slot >= parents.len) return error.InvalidTimelineOwner;
            if (parents.len == 1) {
                const seal = parents[slot].seal orelse return error.InvalidTimelineOwner;
                if (!std.mem.allEqual(u8, &seal.copy, 0) or !std.meta.eql(bounds, seal.bounds))
                    return error.InvalidTimelineOwner;
            }
            bytes[2] = @intCast(slot + 1);
        },
        .split_source => |source| {
            if (parents.len != 1 or source.key.len == 0 or
                (source.end.len != 0 and !std.mem.lessThan(u8, source.key, source.end))) return error.InvalidTimelineOwner;
            const seal = parents[0].seal orelse return error.InvalidTimelineOwner;
            const right = @import("statement_read_fence.zig").RankedRead.rangeDigest(source.key, source.end);
            if (!std.meta.eql(seal.copy, try SourceSeal.splitCopy(right, source.cut))) return error.InvalidTimelineBaseline;
            // The retained slot and its signed copy already bind this
            // exact range change in the durable successor record.
            bytes[2] = 1;
        },
        .split_destination => |cut| {
            if (parents.len != 1) return error.InvalidTimelineOwner;
            const seal = parents[0].seal orelse return error.InvalidTimelineOwner;
            if (!std.meta.eql(seal.copy, try SourceSeal.splitCopy(bounds, cut))) return error.InvalidTimelineBaseline;
        },
    }
    var proof = std.crypto.hash.Blake3.init(.{});
    proof.update("antfly/parent-seals/v1");
    if (receiver == .merge_producer) {
        const scope = receiver.merge_producer;
        const canonical = @import("db/online_source_contract.zig").namespaceBytes;
        proof.update("antfly/statement-merge/producer/v2");
        var groups: [24]u8 = undefined;
        std.mem.writeInt(u64, groups[0..8], scope.transition, .big);
        std.mem.writeInt(u64, groups[8..16], scope.donor_group, .big);
        std.mem.writeInt(u64, groups[16..24], scope.receiver_group, .big);
        proof.update(&groups);
        proof.update(&canonical(scope.donor));
        proof.update(&canonical(scope.receiver));
    }
    for (parents) |parent| {
        const seal = parent.seal orelse return error.InvalidTimelineOwner;
        proof.update(&seal.plan);
        proof.update(&seal.bounds);
        proof.update(&seal.copy);
    }
    proof.final(bytes[203..235]);
    bytes[3..35].* = bounds;
    std.mem.writeInt(u64, bytes[35..43], entry.predecessor, .big);
    for (parents, 0..) |parent, i| {
        const row = bytes[43 + i * 80 ..][0..80];
        row[0..16].* = parent.owner.lineage;
        row[16..32].* = parent.owner.incarnation;
        std.mem.writeInt(u64, row[32..40], parent.position.term, .big);
        std.mem.writeInt(u64, row[40..48], parent.position.index, .big);
        std.mem.writeInt(u128, row[48..64], @backingInt(parent.last), .big);
        std.mem.writeInt(u128, row[64..80], @backingInt(parent.closed), .big);
    }
    return bytes;
}

test "db ordered timeline merge distinguishes sibling groups sharing a namespace" {
    const Scope = @FieldType(Receiver, "merge_producer");
    var scope = Scope{
        .transition = 8,
        .donor_group = 41,
        .receiver_group = 42,
        .donor = .{ .table_id = 7, .shard_id = 41, .range_id = 6 },
        .receiver = .{ .table_id = 7, .shard_id = 41, .range_id = 6 },
    };
    const shared = scope.donor;
    try std.testing.expectEqual(Scope.Side.donor, try scope.side(41, shared));
    try std.testing.expectEqual(Scope.Side.receiver, try scope.side(42, shared));
    try std.testing.expectError(error.InvalidTimelineOwner, scope.side(43, shared));
    try scope.requireProducer(43, shared);
    try std.testing.expectError(error.InvalidTimelineOwner, scope.requireProducer(41, shared));
    try std.testing.expectError(error.InvalidTimelineOwner, scope.requireProducer(42, shared));

    const bounds: [32]u8 = @splat(4);
    const parent: Progress = .{
        .owner = .{ .lineage = @splat(1), .incarnation = @splat(2) },
        .position = .{ .term = 3, .index = 7 },
        .last = Time.tick(5),
        .closed = Time.tick(5),
        .seal = .{ .plan = @splat(3), .bounds = bounds },
    };
    const entry: Entry = .{ .owner = parent.owner, .term = 3, .index = 8, .predecessor = 7 };
    const record = try successorRecord(entry, bounds, &.{parent}, .{ .merge_producer = scope });
    std.mem.swap(u64, &scope.donor_group, &scope.receiver_group);
    const reversed = try successorRecord(entry, bounds, &.{parent}, .{ .merge_producer = scope });
    try std.testing.expect(!std.meta.eql(record, reversed));

    scope.receiver_group = scope.donor_group;
    try std.testing.expectError(error.InvalidTimelineOwner, successorRecord(entry, bounds, &.{parent}, .{ .merge_producer = scope }));
    scope.receiver_group = 0;
    try std.testing.expectError(error.InvalidTimelineOwner, scope.validate());
    scope.receiver_group = 41;
    scope.receiver.range_id += 1;
    try std.testing.expectError(error.InvalidTimelineOwner, scope.validate());
    scope.receiver.shard_id = 51;
    try std.testing.expectError(error.InvalidTimelineOwner, scope.side(41, shared));
    try std.testing.expectEqual(Scope.Side.receiver, try scope.side(41, scope.receiver));
}

/// Input is the complete authenticated parent cover from the transition.
/// A split has one source and a merge has two. Only logical clocks cross
/// ranges. Raft terms, indices and physical identities remain local.
pub fn successorFloor(owner: Owner, parents: []const Progress) !Time {
    try owner.validate();
    if (parents.len != 1 and parents.len != 2) return error.InvalidTimelineOwner;
    var floor = Time.tick(0);
    for (parents, 0..) |parent, i| {
        const seal = parent.seal orelse return error.InvalidTimelineOwner;
        if (seal.drain != null) return error.InvalidTimelineOwner;
        try seal.validate();
        if (i != 0 and !std.meta.eql(seal.plan, parents[0].seal.?.plan)) return error.InvalidTimelineOwner;
        try parent.owner.validate();
        if (!std.meta.eql(owner.lineage, parent.owner.lineage) or
            (i != 0 and std.meta.eql(parent.owner, parents[0].owner))) return error.InvalidTimelineOwner;
        if (parent.position.index == 0 or parent.position.term == 0) return error.InvalidTimelinePosition;
        if (!valid(parent.last) or !valid(parent.closed)) return error.InvalidTimelineRecord;
        if (@backingInt(parent.last) > @backingInt(floor)) floor = parent.last;
        if (@backingInt(parent.closed) > @backingInt(floor)) floor = parent.closed;
    }
    return floor;
}

/// Reuse a drained parent database only at its exact certified receipt.
/// A new destination uses ordinary baseline installation instead.
pub fn rebindParent(txn: anytype, entry: Entry, parent: Progress, floor: Time, record: *const SuccessorRecord) !void {
    try entry.owner.validate();
    if (!std.meta.eql(parent.owner.lineage, entry.owner.lineage)) return error.InvalidTimelineOwner;
    if (entry.predecessor != parent.position.index or entry.index <= entry.predecessor or entry.term < parent.position.term)
        return error.InvalidTimelinePosition;
    if (!valid(floor) or @backingInt(floor) < @backingInt(parent.last) or @backingInt(floor) < @backingInt(parent.closed))
        return error.InvalidTimelineBaseline;
    if (!std.meta.eql(parent, try drainedParent(txn, parent.owner))) return error.InvalidTimelinePosition;
    // Receipts name the old incarnation. A retained split parent keeps
    // that identity, but changing owners requires ordered purge first.
    if (!std.meta.eql(parent.owner, entry.owner)) {
        var cursor = try txn.openCursor();
        defer cursor.close();
        inline for (.{ @as([]const u8, &decision_prefix), @as([]const u8, @import("transactions.zig").retirement_prefix) }) |key| {
            if (try cursor.seekAtOrAfter(key)) |row| {
                if (std.mem.startsWith(u8, row.key, key)) return error.TimelineDrainRequired;
            }
        }
    }
    try installDrained(txn, entry, floor, record);
}

pub fn stage(txn: anytype, entry: Entry, command: Command, successor: ?*const SuccessorRecord) !void {
    try entry.owner.validate();
    if (entry.term == 0 or entry.index <= entry.predecessor) return error.InvalidTimelinePosition;
    const bytes = try raw(txn, &state_key);
    var s = if (bytes) |prior| try State.decode(prior, entry.owner) else {
        if (command != .baseline or !valid(command.baseline))
            return error.MissingTimelineBaseline;
        // Missing state with surviving votes or outcomes indicates an
        // incomplete restore. Never overwrite the gap with a clean floor.
        {
            var cursor = try txn.openCursor();
            defer cursor.close();
            if (try cursor.seekAtOrAfter(&prefix)) |row| {
                if (std.mem.startsWith(u8, row.key, &prefix)) return error.InvalidTimelineRecord;
            }
        }
        // Recheck the drain inside the baseline write transaction. An
        // earlier control-plane sample cannot exclude a racing BEGIN or
        // an unresolved participant whose rows are not yet visible.
        try requireDrained(txn);
        try installDrained(txn, entry, command.baseline, successor);
        return;
    };
    if (s.seal != null) return error.TimelineSealed;
    if (s.entry.index != entry.predecessor or s.entry.term > entry.term) return error.InvalidTimelinePosition;
    s.entry = entry;
    switch (command) {
        .baseline => return error.DuplicateTimelineBaseline,
        .commit => |a| {
            try s.assign(a);
            s.publishCommit(s.last);
        },
        .prepare => |p| {
            // Backpressure must precede a positive prepare vote. Never
            // evict an unresolved reservation to admit another transaction.
            if (s.debts >= 65536) return error.TimelineCapacityExceeded;
            try s.assign(p.vote);
            const key = intent_prefix ++ p.id;
            if (try raw(txn, &key) != null or try outcome(txn, p.id) != null) return error.DuplicateTimelineVote;
            const ordered = orderedKey(s.last, p.id);
            if (s.debts == 0) s.oldest = s.last;
            s.debts = try std.math.add(u64, s.debts, 1);
            var reservation_bytes: [20]u8 = undefined;
            @memcpy(reservation_bytes[0..16], ordered[debt_prefix.len..][0..16]);
            if (p.ordinal) |ordinal| std.mem.writeInt(u32, reservation_bytes[16..20], ordinal, .big);
            try txn.put(&key, reservation_bytes[0..if (p.ordinal == null) @as(usize, 16) else 20]);
            try txn.put(&ordered, &p.id);
        },
        .resolve => |r| {
            if (try outcome(txn, r.id) != null) return error.InvalidTimelineDecision;
            const vote = try readReservation(txn, r.id);
            if (vote.ordinal != r.ordinal) return error.InvalidTimelineDecision;
            const t = vote.at;
            const key = orderedKey(t, r.id);
            if (s.debts == 0) return error.InvalidTimelineRecord;
            if (r.commit) |commit| {
                // A reserved commit may precede a later close. Its vote
                // has prevented that close from exposing a partial batch.
                if (@backingInt(commit) < @backingInt(t) or !valid(commit)) return error.InvalidTimelineDecision;
                s.publishCommit(commit);
            }
            if (@backingInt(t) < @backingInt(s.oldest)) return error.InvalidTimelineRecord;
            if (t == s.oldest) {
                // Check the immediate successor before deleting. A missing
                // oldest entry must never make a later vote look safe.
                var cursor = try txn.openCursor();
                defer cursor.close();
                if (!std.meta.eql(try seekOldestDebt(&cursor, t), r.id)) return error.InvalidTimelineRecord;
                s.oldest = Time.tick(0);
                if (try cursor.next()) |next| {
                    if (std.mem.startsWith(u8, next.key, &debt_prefix)) {
                        if (next.key.len != key.len) return error.InvalidTimelineRecord;
                        s.oldest = try decodeTime(next.key[debt_prefix.len..][0..16]);
                        if (@backingInt(s.oldest) <= @backingInt(t) or @backingInt(s.oldest) > @backingInt(s.last))
                            return error.InvalidTimelineRecord;
                    }
                }
                if ((s.debts == 1) != (@backingInt(s.oldest) == 0)) return error.InvalidTimelineRecord;
            } else if (s.debts == 1) return error.InvalidTimelineRecord;
            s.debts -= 1;
            try txn.delete(&key);
            try txn.delete(&(intent_prefix ++ r.id));
            const terminal = Outcome{ .commit = r.commit, .ordinal = vote.ordinal };
            var buffer: [29]u8 = undefined;
            try txn.put(&decisionKey(r.id), terminal.encode(r.id, &buffer));
        },
        .abort_unprepared => |aborted| {
            const id = aborted.id;
            if (try raw(txn, &intentKey(id)) != null or try outcome(txn, id) != null)
                return error.InvalidTimelineDecision;
            const terminal = Outcome{ .commit = null, .ordinal = aborted.ordinal };
            var buffer: [29]u8 = undefined;
            try txn.put(&decisionKey(id), terminal.encode(id, &buffer));
        },
        .confirm => |r| {
            // A new log position can repeat a lost phase-two response.
            // Advance the receipt without touching documents or voting again.
            const prior = (try outcome(txn, r.id)) orelse return error.MissingTimelineDecision;
            if (prior.ordinal != r.ordinal or prior.commit != r.commit or try raw(txn, &intentKey(r.id)) != null)
                return error.InvalidTimelineDecision;
        },
        .close => |through| {
            if (!valid(through) or @backingInt(through) < @backingInt(s.closed)) return error.StaleTimelineClose;
            s.closed = through;
            s.close_position = entry.index;
        },
    }
    try txn.put(&state_key, &s.encode());
}

/// Read from the same pinned transaction as the primary and coverage
/// evidence. A replaying replica may not serve a newer debt disposition.
pub fn component(txn: anytype, owner: Owner, applied: @import("db/types.zig").OrderedApplyReceipt, history: []const timeline.Interval) !timeline.Component {
    return inspect(txn, owner, applied, history, null);
}

/// A primary transaction opened under the statement fence is itself the
/// current head. Validate its binding, receipt and unresolved vote once.
pub fn currentWindow(txn: anytype, binding: Binding) !?timeline.Window {
    const readReceipt = @import("db/apply_receipts.zig").readOrderedApplyReceiptTxn;
    const head = try appliedHead(txn, try readReceipt(txn), binding) orelse return null;
    return try windowFromHead(txn, head);
}

/// Validate that a later receipt can certify a cached row generation.
/// Callers must separately establish identical journal sequence, identity
/// and schema. A later close can advance without any new document writes.
pub fn admissionWindow(cached: anytype, current: anytype, binding: Binding, same_generation: bool) !?timeline.Window {
    const readReceipt = @import("db/apply_receipts.zig").readOrderedApplyReceiptTxn;
    const prior = try appliedHead(cached, try readReceipt(cached), binding);
    const head = try appliedHead(current, try readReceipt(current), binding);
    if (prior == null and head == null) return null;
    const old = prior orelse return error.IncompatibleTimeline;
    const now = head orelse return error.IncompatibleTimeline;
    if (!std.meta.eql(old.entry.owner, now.entry.owner) or now.entry.index < old.entry.index or now.entry.term < old.entry.term or now.close_position < old.close_position or
        @backingInt(now.closed) < @backingInt(old.closed)) return error.IncompatibleTimeline;
    if (now.entry.index == old.entry.index and !std.meta.eql(old, now)) return error.InvalidTimelinePosition;
    // A prepare followed by abort can change the logical clock alone.
    // A resolution can change rows without moving either replay or clock.
    if (@backingInt(now.last) < @backingInt(old.last) or now.row_position < old.row_position or @backingInt(now.row_since) < @backingInt(old.row_since))
        return error.InvalidTimelinePosition;
    if (!same_generation or old.row_position != now.row_position) return try windowFromHead(cached, old);
    const fresh = try windowFromHead(current, now);
    // Preparing a vote need not destroy a previously usable interval.
    // The future decision is above the cached close by construction.
    if (try fresh.interval(now.entry.owner.incarnation) == null) {
        const previous = try windowFromHead(cached, old);
        if (try previous.interval(old.entry.owner.incarnation) != null) return previous;
    }
    return fresh;
}

// The pinned primary includes every committed mutation through row_since.
// The earliest unresolved vote is an exclusive upper bound, even after
// a later close. A subsequent visible row can make the interval empty.
// Storage with historical versions may supply additional proven spans.
pub fn pinnedWindow(txn: anytype, incarnation: ?Id) !?timeline.Window {
    const bytes = (try raw(txn, &state_key)) orelse return null;
    if (!State.recognizable(bytes)) return error.InvalidTimelineRecord;
    const owner = Owner{ .lineage = bytes[4..20].*, .incarnation = incarnation orelse return error.IncompatibleTimeline };
    try owner.validate();
    const head = try State.decode(bytes, owner);
    const receipt = (try @import("db/apply_receipts.zig").readOrderedApplyReceiptTxn(txn)) orelse return error.CloseNotApplied;
    if (head.entry.term != receipt.term or head.entry.index != receipt.index) return error.CloseNotApplied;
    return try windowFromHead(txn, head);
}

// Only call with a receipt-checked head decoded from this transaction.
fn windowFromHead(txn: anytype, head: State) !timeline.Window {
    const owner = head.entry.owner;
    var spans: [1]timeline.Interval = undefined;
    const evidence = try inspectHead(txn, head, &.{}, &spans);
    // Distinguish a migrated owner with no closed suffix from a legacy owner.
    if (evidence.history.len == 0) spans[0] = .{ .since = timeline.Time.tick(0), .upper = timeline.Time.tick(0) };
    return timeline.Window.init(owner.lineage, owner.incarnation, spans[0], evidence.close_position, evidence.applied_position);
}

pub fn primary(txn: anytype, owner: Owner, span: *[1]timeline.Interval) !timeline.Component {
    return inspect(txn, owner, null, &.{}, span);
}

fn inspect(txn: anytype, owner: Owner, expected: ?ReceiptPosition, history: []const timeline.Interval, primary_span: ?*[1]timeline.Interval) !timeline.Component {
    try owner.validate();
    const s = try State.decode((try raw(txn, &state_key)) orelse return error.MissingTimelineBaseline, owner);
    const stored = (try @import("db/apply_receipts.zig").readOrderedApplyReceiptTxn(txn)) orelse return error.CloseNotApplied;
    if (expected) |proof| if (!std.meta.eql(stored, proof)) return error.CloseNotApplied;
    if (stored.index != s.entry.index or stored.term != s.entry.term) return error.CloseNotApplied;
    return inspectHead(txn, s, history, primary_span);
}

fn inspectHead(txn: anytype, s: State, history: []const timeline.Interval, primary_span: ?*[1]timeline.Interval) !timeline.Component {
    var first: ?Time = null;
    if (s.debts != 0) {
        const id = blk: {
            var cursor = try txn.openCursor();
            defer cursor.close();
            break :blk try seekOldestDebt(&cursor, s.oldest);
        };
        if (try reservation(txn, id) != s.oldest) return error.InvalidTimelineRecord;
        first = s.oldest;
    }
    var spans = history;
    if (primary_span) |span| {
        var upper = (try timeline.Interval.point(s.closed)).upper;
        if (first) |vote| {
            if (@backingInt(vote) < @backingInt(upper)) upper = vote;
        }
        if (@backingInt(s.row_since) < @backingInt(upper)) {
            span[0] = .{ .since = s.row_since, .upper = upper };
            spans = span[0..];
        }
    }
    return .{
        .lineage = s.entry.owner.lineage,
        .closed = s.closed,
        .close_position = s.close_position,
        .applied_position = s.entry.index,
        .unresolved_min = first,
        .history = spans,
    };
}

test "docstore statement timeline current primary verifies receipt once and rejects a stale cut" {
    const receipts = @import("db/apply_receipts.zig");
    const Read = struct {
        head: [State.size]u8,
        receipt: [receipts.ordered_apply_receipt_value_len]u8 = undefined,
        lookups: usize = 0,
        marker: ReceiptPosition = .{ .term = 4, .index = 11 },

        pub fn get(self: *@This(), key: []const u8) anyerror![]const u8 {
            self.lookups += 1;
            if (std.mem.eql(u8, key, &state_key)) return &self.head;
            const kv = receipts.orderedApplyReceiptWrite(self.marker, &self.receipt);
            if (std.mem.eql(u8, key, kv.key)) return kv.value;
            return error.NotFound;
        }
        pub fn openCursor(_: *@This()) !@import("docstore.zig").DocStore.Txn.CursorAdapter {
            return error.UnexpectedScan;
        }
    };
    const binding = Binding{ .root = 71, .namespace = @import("db/doc_identity.zig").default_namespace };
    const owner = Owner{ .lineage = @splat(1), .incarnation = binding.domain().? };
    const state: State = .{
        .entry = .{ .owner = owner, .term = 4, .index = 11, .predecessor = 0 },
        .last = Time.tick(4),
        .closed = Time.tick(7),
        .close_position = 9,
        .row_position = 5,
        .row_since = Time.tick(2),
        .debts = 0,
    };
    var snapshot = Read{ .head = state.encode() };
    // Simulate a reopened head after a later prepare and abort. Neither
    // the last assignment nor a subsequent close represents a row.
    var prior = snapshot;
    try std.testing.expectEqual(Time.tick(2), try rowSince(&prior, binding, owner.lineage));
    try std.testing.expectEqual(2, prior.lookups);
    try std.testing.expectError(error.IncompatibleTimeline, rowSince(&prior, binding, @splat(2)));
    prior.marker.index -= 1;
    try std.testing.expectError(error.InvalidTimelinePosition, rowSince(&prior, binding, owner.lineage));
    const fresh = (try currentWindow(&snapshot, binding)).?;
    try std.testing.expectEqual(2, snapshot.lookups);
    try std.testing.expectEqual(11, fresh.applied_position);
    try std.testing.expectEqual(9, fresh.close_position);
    snapshot.lookups = 0;
    try std.testing.expect(try checkRankedBaseline(&snapshot));
    try std.testing.expectEqual(2, snapshot.lookups);
    var cached = Read{ .head = snapshot.head };
    snapshot.lookups = 0;
    try std.testing.expectEqualDeep(fresh, (try admissionWindow(&cached, &snapshot, binding, true)).?);
    try std.testing.expectEqual(2, snapshot.lookups);
    try std.testing.expectEqual(2, cached.lookups);
    var replaced = binding;
    replaced.root += 1;
    try std.testing.expectError(error.IncompatibleTimeline, currentWindow(&snapshot, replaced));
    snapshot.marker.index += 1;
    try std.testing.expectError(error.InvalidTimelinePosition, currentWindow(&snapshot, binding));
    try std.testing.expectError(error.InvalidTimelinePosition, checkRankedBaseline(&snapshot));
    try std.testing.expectError(error.InvalidTimelinePosition, admissionWindow(&cached, &snapshot, binding, true));
    try std.testing.expectError(error.CloseNotApplied, component(&snapshot, owner, cached.marker, &.{}));
}

test "docstore statement timeline rejects heads missing explicit row visibility even with a valid checksum" {
    const owner = Owner{ .lineage = @splat(1), .incarnation = @splat(2) };
    const state: State = .{
        .entry = .{ .owner = owner, .term = 4, .index = 11, .predecessor = 0 },
        .last = Time.tick(4),
        .closed = Time.tick(7),
        .close_position = 9,
        .row_position = 5,
        .row_since = Time.tick(2),
        .debts = 0,
    };
    const encoded = state.encode();
    try std.testing.expectEqualDeep(state, try State.decode(&encoded, owner));
    var installed = state.encodeSuccessor(&@as(SuccessorRecord, @splat(1)));
    try std.testing.expectEqualDeep(state, try State.decode(&installed, owner));
    try std.testing.expectError(error.InvalidTimelineRecord, State.decode(installed[0..State.size], owner));
    installed[State.size] ^= 1;
    try std.testing.expectError(error.InvalidTimelineRecord, State.decode(&installed, owner));
    var previous: [132]u8 = undefined;
    @memcpy(previous[0..124], encoded[0..124]);
    @memcpy(previous[0..4], "STL2");
    std.mem.writeInt(u64, previous[124..132], std.hash.XxHash64.hash(0, previous[0..124]), .big);
    try std.testing.expectError(error.InvalidTimelineRecord, State.decode(&previous, owner));
    var future = state;
    future.row_since = Time.tick(5);
    try std.testing.expectError(error.InvalidTimelineRecord, State.decode(&future.encode(), owner));
    var legacy: [124]u8 = undefined;
    @memcpy(legacy[0..116], encoded[0..116]);
    @memcpy(legacy[0..4], "STL1");
    std.mem.writeInt(u64, legacy[116..124], std.hash.XxHash64.hash(0, legacy[0..116]), .big);
    try std.testing.expectError(error.InvalidTimelineRecord, State.decode(&legacy, owner));
    var impossible = state;
    impossible.row_position += state.entry.index;
    try std.testing.expectError(error.InvalidTimelineRecord, State.decode(&impossible.encode(), owner));
    var tampered = encoded;
    tampered[123] ^= 1;
    try std.testing.expectError(error.InvalidTimelineRecord, State.decode(&tampered, owner));
    try std.testing.expectError(error.InvalidTimelineRecord, State.decode(tampered[0..legacy.len], owner));
}

test "docstore statement timeline skips retired votes and rejects a missing head" {
    const Cursor = struct {
        const Row = struct { key: []const u8, value: []const u8 };
        upper: ?[]const u8 = null,
        row: ?Row,
        fn setUpperBound(self: *@This(), bound: ?[]const u8) void {
            self.upper = bound;
        }
        fn seekAtOrAfter(self: *@This(), start: []const u8) !?Row {
            try std.testing.expectEqualSlices(u8, &decision_prefix, self.upper orelse return error.UnboundedScan);
            // The previous 65,536 timestamps may all still be tombstones.
            try std.testing.expectEqual(debt_prefix.len + 16, start.len);
            try std.testing.expectEqual(@backingInt(Time.tick(65537)), std.mem.readInt(u128, start[debt_prefix.len..][0..16], .big));
            return self.row;
        }
    };
    const id: Id = @splat(7);
    const oldest = Time.tick(65537);
    var cursor = Cursor{ .row = null };
    try std.testing.expectError(error.MissingTimelineVote, seekOldestDebt(&cursor, oldest));
    const later = orderedKey(Time.tick(65538), id);
    cursor.row = .{ .key = &later, .value = &id };
    try std.testing.expectError(error.InvalidTimelineRecord, seekOldestDebt(&cursor, oldest));
    const head = orderedKey(oldest, id);
    cursor.row = .{ .key = &head, .value = "wrong" };
    try std.testing.expectError(error.InvalidTimelineRecord, seekOldestDebt(&cursor, oldest));
    cursor.row = .{ .key = &head, .value = &id };
    try std.testing.expectEqual(id, try seekOldestDebt(&cursor, oldest));
}
