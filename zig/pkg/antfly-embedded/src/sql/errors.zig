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

//! Transport-independent, allocation-free diagnostics. Static descriptions and
//! bounded request-owned identifiers cross this boundary; errors must not
//! disclose row values, SQL text, credentials, physical catalog names, or
//! internal Zig implementation identifiers.
const std = @import("std");

pub const Diagnostic = struct {
    code: []const u8,
    message: []const u8,
    hint: ?[]const u8 = null,
    column_name: ?[]const u8 = null,
    parameter_index: ?usize = null,
    retryable: ?bool = null,

    pub fn httpStatus(self: Diagnostic) u16 {
        if (std.mem.eql(u8, self.code, "38000")) return 502;
        if (std.mem.eql(u8, self.code, "0A000")) return 501;
        if (std.mem.eql(u8, self.code, "42501")) return 403;
        if (std.mem.eql(u8, self.code, "53300") or std.mem.eql(u8, self.code, "55P03")) return 503;
        if (std.mem.startsWith(u8, self.code, "40")) return 409;
        if (std.mem.eql(u8, self.code, "XX000") or std.mem.eql(u8, self.code, "53200") or std.mem.eql(u8, self.code, "58000")) return 500;
        if (std.mem.eql(u8, self.code, "53100")) return 507;
        // Native owner recovery is temporary unavailability. Other object
        // state failures, including unresolved outcomes, remain conflicts.
        if (std.mem.eql(u8, self.code, "55000")) return if (self.retryable orelse false) 503 else 409;
        // Committed; derived visibility still pending. Not a client error.
        if (std.mem.eql(u8, self.code, "AF001")) return 202;
        return 400;
    }
};

/// Own diagnostic identifiers independently of temporary binding/result arenas.
/// A context belongs to one request; it must never be shared between sessions.
pub const Context = struct {
    column: [1024]u8 = undefined,
    column_len: ?usize = null,
    parameter_index: ?usize = null,
    message: [256]u8 = undefined,
    message_len: usize = 0,

    pub fn untranslatableParameter(self: *Context, index: usize) void {
        self.parameter_index = index;
        const formatted = std.fmt.bufPrint(&self.message, "parameter ${d}: SQL TEXT and JSONB strings and object keys cannot contain NUL (U+0000).", .{index}) catch unreachable;
        self.message_len = formatted.len;
    }

    pub fn notNull(self: *Context, name: []const u8) anyerror {
        if (name.len <= self.column.len) {
            @memcpy(self.column[0..name.len], name);
            self.column_len = name.len;
        }
        return error.SqlNotNullViolation;
    }

    pub fn diagnostic(self: *const Context, err: anyerror) Diagnostic {
        var result = describe(err);
        if (err == error.SqlUntranslatableCharacter) {
            result.parameter_index = self.parameter_index;
            if (self.message_len != 0) result.message = self.message[0..self.message_len];
        }
        if (err == error.SqlNotNullViolation) if (self.column_len) |length| {
            result.column_name = self.column[0..length];
        };
        return result;
    }
};

pub fn notNull(context: ?*Context, name: []const u8) anyerror {
    if (context) |value| return value.notNull(name);
    return error.SqlNotNullViolation;
}

test "SQL native recovery is unavailable while owner fencing and unresolved outcomes remain conflicts" {
    for ([_]anyerror{ error.SqlRelationRecoveryIncomplete, error.SqlRelationOwnerUnavailable }) |err| {
        const recovery = describe(err);
        try std.testing.expectEqualStrings("55000", recovery.code);
        try std.testing.expectEqual(@as(?bool, true), recovery.retryable);
        try std.testing.expectEqual(@as(u16, 503), recovery.httpStatus());
    }
    // These are exact ownership or retained-decision failures, not evidence
    // that a background native Boot recovery is still progressing.
    for ([_]anyerror{ error.SqlRelationOwnerChanged, error.SqlConnectionWrongOwner, error.SqlPreparedWrongOwner, error.OutcomeReconciliationRequired, error.SqlReconciliationRequired, error.SqlMutationOutcomeUnknown, error.SqlPreparationAuthorityNotConfigured, error.ConstraintActivationInvalid }) |err| {
        try std.testing.expectEqual(@as(u16, 409), describe(err).httpStatus());
    }
    try std.testing.expectEqual(@as(u16, 403), describe(error.SqlTemporaryRelationNotOwned).httpStatus());
}

test "SQL relation persistence diagnostics retain PostgreSQL classes" {
    try std.testing.expectEqualStrings("42P16", describe(error.InvalidSqlTemporaryNamespace).code);
    try std.testing.expectEqualStrings("42P16", describe(error.SqlRelationPersistenceForeignKeyMismatch).code);
    try std.testing.expectEqualStrings("42501", describe(error.SqlTemporaryRelationNotOwned).code);
    try std.testing.expectEqualStrings("40001", describe(error.SqlRelationOwnerChanged).code);
    try std.testing.expectEqualStrings("55000", describe(error.SqlRelationRecoveryIncomplete).code);
}

/// Data/cardinality failures belong to their logical row. Speculative batch
/// evaluation must replay its scalar prefix; resource and control errors abort.
pub fn isRowEvaluationError(err: anyerror) bool {
    const code = describe(err).code;
    return std.mem.startsWith(u8, code, "22") or std.mem.startsWith(u8, code, "21") or err == error.SqlTypeMismatch;
}

/// Errors whose identity already means "the outcome is unknown".
pub fn isUnknownOutcome(err: anyerror) bool {
    return switch (err) {
        error.SqlTransactionOutcomeUnknown,
        error.SqlMutationOutcomeUnknown,
        error.SessionWriteOutcomeUnknown,
        error.MetadataMutationOutcomeUnknown,
        error.OutcomeUnknown,
        error.WriteOutcomeUnknown,
        error.CommitDecisionUnknown,
        error.DurabilityOutcomeUnknown,
        error.RaftBatchWriteOutcomeUnknown,
        => true,
        else => false,
    };
}

/// Classifies a failure that a commit boundary has proved happened before its
/// decision, so the statement was not applied. Call it only with that proof:
/// the boundary's state (for example, the primary write not committed and no
/// checkpoint publication uncertain), never on an error name alone.
/// Errors that already have a specific diagnostic keep it; their messages
/// describe a refused statement. An unknown-outcome identity reaching a
/// proven pre-decision step can only be a refusal caused by an earlier
/// unresolved commit (sticky publication uncertainty), never this statement's.
pub fn notApplied(err: anyerror) anyerror {
    if (isUnknownOutcome(err)) return error.SqlReconciliationRequired;
    if (!std.mem.eql(u8, describe(err).code, "XX000")) return err;
    return switch (err) {
        error.Busy, error.StorageBusy, error.WriterLocked, error.ConcurrencyUnavailable, error.CapacityUnavailable, error.CapacityObservationStale, error.LiteRetirementBacklogExceeded, error.TextMergeBackpressureTimeout, error.SourceFileChanged, error.GenerationTransitionActive, error.IndexArtifactCleanupPending, error.EmbeddingProbeUnavailable, error.InferenceProviderCallCapacityExhausted, error.IntegrityCatalogUnavailable, error.ResourceTemporarilyUnavailable, error.StorageReadTemporarilyUnavailable => error.SqlMutationNotAppliedBusy,
        error.LiteStorageBudgetExceeded, error.LiteInsufficientDiskSpace, error.NoSpaceLeft, error.DiskQuota => error.SqlMutationNotAppliedNoSpace,
        else => error.SqlMutationNotApplied,
    };
}

/// Use only while establishing the native connection or taking its command
/// lease, before dispatching the SQL statement.
pub fn commandAdmissionError(err: anyerror) anyerror {
    return switch (err) {
        error.MetadataSnapshotUnavailable, error.MetadataSnapshotHeadMismatch => error.SqlStatementReadUnavailable,
        error.SessionWriteUnavailableBeforeProposal, error.SessionWriteNotLeaderBeforeProposal => error.SqlCommandAdmissionUnavailable,
        error.SessionWriteOutcomeUnknown, error.MetadataMutationOutcomeUnknown => error.SqlMutationOutcomeUnknown,
        else => err,
    };
}

/// A failed catalog read can be repeated without changing its input
/// generation. This alone is never evidence that a write was not submitted.
pub fn catalogReadUnavailable(err: anyerror) bool {
    return switch (err) {
        error.ReadUnavailable,
        error.StorageReadTemporarilyUnavailable,
        error.StorageKernelOwnerUnavailable,
        error.NotLeader,
        error.GroupLeaderUnavailable,
        error.LeaderUnavailable,
        error.UnknownGroup,
        error.ReadIndexTimeout,
        error.MetadataSnapshotUnavailable,
        error.CatalogRoutingSnapshotTimeout,
        => true,
        else => false,
    };
}

/// Use only for a read or a proved refusal during admission. Preserve an
/// unknown outcome even if the action was preceded by successful reads.
pub fn catalogReadError(err: anyerror) anyerror {
    const classified = commandAdmissionError(err);
    if (classified == error.SqlCommandAdmissionUnavailable or classified == error.QuorumUnavailable or
        catalogReadUnavailable(classified)) return error.SqlStatementReadUnavailable;
    return classified;
}

pub fn describe(err: anyerror) Diagnostic {
    // The session save, connection bind and transaction completion can also
    // lose their replies after admission. Preserve that evidence even when a
    // caller reaches the SQL boundary without commandAdmissionError.
    if (isUnknownOutcome(err)) return .{ .code = "40003", .message = "The mutation outcome is unknown; it may already have committed.", .hint = "Do not replay the statement. Use its transaction receipt to reconcile the outcome.", .retryable = false };
    if (comptime @import("builtin").mode == .debug) {
        const Once = struct {
            var seen: std.atomic.Value(bool) = .init(false);
        };
        if ((err == error.CatalogGenerationChanged or err == error.PreparedGenerationChanged or err == error.GenerationRetired or err == error.IntegrityCatalogChanged) and !Once.seen.swap(true, .monotonic))
            std.debug.print("SQL catalog conflict cause={s}\n", .{@errorName(err)});
    }
    return switch (err) {
        error.InvalidPgcryptoRounds => .{ .code = "42601", .message = "Could not parse salt options." },
        error.InvalidPgcryptoSalt => .{ .code = "22023", .message = "Invalid or unsupported salt or work factor." },
        error.InvalidPgcryptoCipher => .{ .code = "22023", .message = "Unsupported cipher, mode, or padding." },
        error.PgcryptoCipherFailure => .{ .code = "39000", .message = "Raw cipher operation failed." },
        error.InvalidPgcryptoHash => .{ .code = "22023", .message = "Unsupported digest algorithm." },
        error.PgcryptoRandomByteCount => .{ .code = "39000", .message = "Random byte count must be between 1 and 1024." },
        error.InvalidPgpArmor => .{ .code = "39000", .message = "Corrupt OpenPGP ASCII armor." },
        error.InvalidPgpArmorHeader => .{ .code = "22023", .message = "OpenPGP armor headers require ASCII without NUL or line feeds. Keys cannot contain a colon followed by a space." },
        error.InvalidPgpMessage, error.UnsupportedPgpProfile => .{ .code = "39000", .message = "Wrong key, corrupt data, or unsupported OpenPGP message." },
        error.PgpUnsupportedDigest => .{ .code = "39000", .message = "Unsupported digest algorithm" },
        error.PgpUnsupportedCipher => .{ .code = "39000", .message = "Unsupported cipher algorithm" },
        error.PgpInvalidOption, error.PgpEmptyPassphrase => .{ .code = "39000", .message = "Illegal argument to function" },
        error.PgpBinaryData, error.InvalidPgpText => .{ .code = "39000", .message = "The encrypted value cannot be returned as text." },
        error.PgpValueTooLarge => .{ .code = "54000", .message = "The encrypted value exceeds the SQL value limit." },
        error.InvalidSqlRelationPersistence => .{ .code = "22023", .message = "The relation persistence binding is invalid.", .retryable = false },
        error.SqlRelationOwnerChanged => .{ .code = "40001", .message = "The native relation owner changed during this operation.", .hint = "Refresh the table binding and check the previous request outcome before retrying.", .retryable = true },
        error.SqlTemporaryRelationNotOwned => .{ .code = "42501", .message = "The temporary relation requires its owning SQL connection.", .hint = "Open or use the connection that owns this temporary relation.", .retryable = false },
        error.InvalidSqlTemporaryNamespace => .{ .code = "42P16", .message = "Cannot create a temporary relation in a non-temporary schema.", .retryable = false },
        error.SqlRelationPersistenceForeignKeyMismatch => .{ .code = "42P16", .message = "The foreign key crosses incompatible relation persistence classes.", .hint = "Temporary foreign keys must stay within their SQL connection; permanent tables cannot reference unlogged tables.", .retryable = false },
        error.SqlRelationRecoveryIncomplete, error.SqlRelationOwnerUnavailable => .{ .code = "55000", .message = "The native relation owner is not ready.", .hint = "Wait for owner recovery or use an available primary.", .retryable = true },
        error.InvalidReadRequirements, error.ReadReceiptGenerationMismatch => .{ .code = "22023", .message = "The read requirements or write receipt do not match this table generation.", .retryable = false },
        error.UnsupportedReadVisibility => .{ .code = "0A000", .message = "This execution path does not support the requested read visibility.", .retryable = false },
        error.ReadRequirementNotReady => .{ .code = "53300", .message = "The requested write is not yet visible within the readiness budget.", .retryable = true },
        error.ReadSnapshotTooOld => .{ .code = "40001", .message = "The transaction snapshot cannot include the requested write.", .hint = "Start a new transaction with the write receipt before its first read.", .retryable = false },
        error.InvalidDecisionSpecification, error.InvalidDeciderConfig => .{ .code = "22023", .message = "The decision specification is invalid.", .retryable = false },
        error.InvalidInferenceMedia => .{ .code = "22023", .message = "The inference image evidence is malformed or does not match its declared format.", .retryable = false },
        error.UnknownDecider => .{ .code = "42704", .message = "The configured decider does not exist.", .retryable = false },
        error.DecisionLimitExceeded => .{ .code = "54000", .message = "The decision evaluation budget was exceeded.", .retryable = false },
        error.ConstrainedInputTooLarge => .{ .code = "54000", .message = "The inference input exceeds the model or batch limit.", .retryable = false },
        error.DecisionRateLimited, error.DecisionProviderUnavailable, error.MissingDecisionApiKey => .{ .code = "53300", .message = "The decision provider is unavailable or rate limited.", .retryable = false },
        error.InvalidDecisionOutput, error.DecisionUpstreamFailure, error.DecisionUnauthorized => .{ .code = "38000", .message = "The decision provider failed.", .retryable = false },
        error.InvalidPreparedTransactionId => .{ .code = "22023", .message = "Prepared transaction identifiers must contain fewer than 200 UTF-8 bytes and no NUL." },
        error.SqlPreparedInsideTransaction => .{ .code = "25001", .message = "COMMIT PREPARED and ROLLBACK PREPARED cannot run inside a transaction." },
        error.SqlPreparedTransactionAlreadyExists => .{ .code = "42710", .message = "The prepared transaction identifier already exists." },
        error.SqlPreparedTransactionNotFound => .{ .code = "42704", .message = "The prepared transaction does not exist." },
        error.SqlPreparedTransactionWrongDatabase => .{ .code = "0A000", .message = "The prepared transaction belongs to a different database." },
        error.SqlPreparedTransactionCapacityExceeded => .{ .code = "53200", .message = "The prepared transaction or durable delivery capacity is exhausted.", .hint = "Resolve existing prepared transactions or restore their API receipt owners." },
        error.InvalidPreparedTransactionPhase, error.ExternalTransactionDecisionChanged => .{ .code = "40003", .message = "The prepared transaction decision must be reconciled.", .hint = "Do not replay the original mutations or reuse this GID while reconciling its recorded decision." },
        error.SqlPreparedNotFound => .{ .code = "26000", .message = "The prepared resource is unknown, expired or inaccessible.", .retryable = false },
        error.SqlBackendPidInUse => .{ .code = "55006", .message = "The SQL backend notification identity is already reserved.", .hint = "Reconnect before using notifications.", .retryable = false },
        error.SqlConnectionRequired => .{ .code = "08003", .message = "This operation requires a SQL connection. Open a connection and include its connection_id in the request.", .retryable = false },
        error.SqlConnectionNotFound => .{ .code = "08003", .message = "The SQL connection is unknown, expired or inaccessible.", .retryable = false },
        error.SqlConnectionWrongOwner => .{ .code = "55000", .message = "The SQL connection belongs to another API node.", .hint = "Send the request to the owner_node_id returned when the connection was opened.", .retryable = false },
        error.SqlConnectionExecutionBusy => .{ .code = "55006", .message = "This SQL connection is already executing a request.", .hint = "Wait for the current request to finish before submitting another command on this connection.", .retryable = true },
        error.SqlConnectionBusy, error.ActiveSqlTransaction => .{ .code = "25001", .message = "DISCARD or connection close requires an idle SQL connection with no active or uncertain transaction.", .hint = "Finish or reconcile the active transaction first.", .retryable = false },
        error.SqlMaintenanceInTransaction => .{ .code = "25001", .message = "Maintenance cannot run inside a transaction block.", .hint = "Run this statement on an idle connection.", .retryable = false },
        error.SqlConcurrentDdlInTransaction => .{ .code = "25001", .message = "Concurrent index DDL cannot run inside a transaction block.", .hint = "Run this statement on an idle connection.", .retryable = false },
        error.NoActiveSqlTransaction => .{ .code = "25P01", .message = "SET LOCAL requires an active SQL transaction.", .retryable = false },
        error.SqlConnectionChanged => .{ .code = "40001", .message = "The SQL connection scope or setting overlay changed during this request.", .hint = "Refresh the connection and retry only after checking the prior request outcome.", .retryable = false },
        error.SqlConnectionUnavailable => .{ .code = "53300", .message = "Durable SQL connection storage is unavailable.", .retryable = false },
        error.InvalidSqlConnection => .{ .code = "22023", .message = "The SQL connection record or request is invalid.", .retryable = false },
        error.SqlConnectionAlreadyExists => .{ .code = "42P04", .message = "The SQL connection identifier already exists.", .retryable = false },
        error.InvalidSqlPreparedDirectory => .{ .code = "XX000", .message = "The durable prepared resource directory is inconsistent.", .retryable = false },
        error.SqlPreparedWrongOwner => .{ .code = "55000", .message = "The prepared resource belongs to another API node.", .hint = "Send this request to the owner_node_id returned by preparation; resources are not adopted by another owner.", .retryable = false },
        error.SqlPreparedDurabilityUnavailable => .{ .code = "0A000", .message = "Durable SQL preparation requires a configured native session store.", .retryable = false },
        error.SqlPreparedAlreadyExists => .{ .code = "42P05", .message = "The prepared resource identifier already exists.", .retryable = false },
        error.UnpublishedReplicaIdentity => .{ .code = "42P10", .message = "Replica identity includes an unpublished generated column.", .hint = "Publish generated identity columns before UPDATE or DELETE.", .retryable = false },
        error.ReplicationSlotAlreadyExists => .{ .code = "42710", .message = "A replication slot with this name already exists.", .retryable = false },
        error.ReplicationSlotNotFound => .{ .code = "42704", .message = "The replication slot does not exist.", .retryable = false },
        error.PublicationNotFound => .{ .code = "42704", .message = "The requested publication does not exist.", .retryable = false },
        error.ReplicationSlotActive => .{ .code = "55006", .message = "The replication slot is active in another operation.", .retryable = false },
        error.ReplicationSlotCapacityExceeded => .{ .code = "53400", .message = "The replication slot limit has been reached.", .retryable = false },
        error.InvalidReplicationSlotName => .{ .code = "42602", .message = "The replication slot name is invalid.", .retryable = false },
        error.InvalidReplicationAcknowledgement => .{ .code = "22023", .message = "Acknowledge a complete journal boundary offered by this lease.", .retryable = false },
        error.ReplicationSlotLeaseChanged, error.ReplicationSlotHistoryLost => .{ .code = "55000", .message = "The replication slot or its retained journal changed.", .retryable = false },
        error.ConflictArbiterNotFound => .{ .code = "42P10", .message = "No native unique constraint matches the conflict target.", .hint = "Use the complete column set of an active unique constraint.", .retryable = false },
        error.WrongConflictConstraintKind => .{ .code = "42809", .message = "The named constraint is not a unique or primary-key conflict arbiter.", .retryable = false },
        error.InvalidLateralReference => .{ .code = "42P10", .message = "Invalid lateral reference in an outer join.", .hint = "Use an INNER, CROSS, or LEFT join for a correlated lateral query." },
        error.DeferrableConflictArbiter => .{ .code = "55000", .message = "ON CONFLICT does not support deferrable unique constraints as arbiters.", .retryable = false },
        error.RetainedReadRestartRequired, error.RetainedReadExpired, error.RetainedReadNotFound, error.RetainedReadScopeChanged, error.RetainedReadSequenceMismatch => .{ .code = "40001", .message = "The retained read snapshot is no longer available.", .hint = "Restart the transaction; for an autocommit read, restart the complete statement. Never replay individual pages.", .retryable = true },
        error.SqlIndexAlreadyExists => .{ .code = "42P07", .message = "The index already exists.", .hint = "Inspect the existing index definition or choose a distinct index name.", .retryable = false },
        error.SqlSearchUncommittedWrites => .{ .code = "0A000", .message = "Search indexes cannot rank uncommitted writes to the searched table.", .hint = "Commit those writes before searching their indexes.", .retryable = false },
        error.SqlAmbiguousIndex => .{ .code = "42725", .message = "The index name matches more than one table. Specify ON table.", .retryable = false },
        error.IndexNotFound, error.EmbeddingIndexNotFound, error.SqlIndexNotFound => .{ .code = "42704", .message = "The index does not exist.", .retryable = false },
        error.MaterializedViewReadOnly => .{ .code = "42809", .message = "Materialized views are read-only.", .hint = "Use REFRESH MATERIALIZED VIEW to replace their contents.", .retryable = false },
        error.SqlConcurrentRefreshUnpopulated => .{ .code = "0A000", .message = "CONCURRENTLY cannot refresh an unpopulated materialized view.", .retryable = false },
        error.SqlRefreshOptionsConflict => .{ .code = "42601", .message = "CONCURRENTLY and WITH NO DATA cannot be used together.", .retryable = false },
        error.SqlConcurrentRefreshIndexRequired => .{ .code = "55000", .message = "Concurrent refresh requires a ready unique index covering all rows.", .retryable = false },
        error.SqlMaterializedViewNotPopulated => .{ .code = "55000", .message = "Materialized view has not been populated.", .hint = "Use REFRESH MATERIALIZED VIEW to populate it.", .retryable = false },
        error.SqlTriggerDeclaredArguments => .{ .code = "42P13", .message = "Trigger functions cannot have declared arguments." },
        error.InvalidSqlTriggerManifest => .{ .code = "22023", .message = "Invalid trigger execution manifest." },
        error.InvalidPreparedGraphEffects => .{ .code = "22023", .message = "Invalid prepared graph effects." },
        error.SqlPreparationAuthorityNotConfigured => .{ .code = "55000", .message = "SQL preparation authority is not configured.", .hint = "Configure antfly.sql_preparation.secret and antfly.sql_preparation.issuer on API and native receivers, or the existing explicit trusted-principal pair. Node transport credentials cannot authorize SQL execution.", .retryable = false },
        error.SqlTriggerCoordinationRequired => .{ .code = "0A000", .message = "Table triggers require coordinated mutation preparation.", .hint = "Use the coordinated table or SQL mutation API." },
        error.InvalidSqlTriggerDefinition => .{ .code = "42P17", .message = "Invalid trigger definition." },
        error.SqlTriggerSqlLanguage => .{ .code = "42P13", .message = "SQL functions cannot return type trigger." },
        error.SqlTriggerReturnValueRequired => .{ .code = "42P13", .message = "RETURN in a trigger function requires a row value or NULL." },
        error.SqlInvalidTableDefinition => .{ .code = "42P16", .message = "A stored column cannot have pseudo-type void." },
        error.SqlArrayTypeNotFound => .{ .code = "42704", .message = "There is no SQL array type for the requested element type." },
        error.SqlDeadlockDetected => .{ .code = "40P01", .message = "Deadlock detected while waiting for a SQL lock.", .hint = "Roll back the transaction and retry its complete operation." },
        error.AdvisoryProviderUnavailable => .{ .code = "55000", .message = "Advisory functions require a connection with native SQL lock ownership.", .hint = "Use a PostgreSQL connection or an HTTP SQL connection handle." },
        error.SqlTriggerContextRequired => .{ .code = "0A000", .message = "Trigger functions can only be called in a trigger context." },
        error.SqlTriggerReturnedNoValue => .{ .code = "2F005", .message = "Control reached the end of a trigger function without RETURN." },
        error.SqlWrongObjectType => .{ .code = "42809", .message = "The named relation has an incompatible object type.", .retryable = false },
        error.SqlWindowingError => .{ .code = "42P20", .message = "A RANGE frame with offset PRECEDING or FOLLOWING requires exactly one ORDER BY column.", .retryable = false },
        error.SqlViewColumnRename, error.SqlViewColumnTypeChanged, error.SqlViewColumnDropped => .{ .code = "42P16", .message = "The replacement view must preserve existing output column names, order, and types.", .hint = "Keep the existing output prefix unchanged; new columns may be appended.", .retryable = false },
        error.SqlIdentitySequenceOwnership => .{ .code = "0A000", .message = "Cannot change ownership of an identity sequence.", .hint = "Manage the identity through its owning table column.", .retryable = false },
        error.SqlDependentObjectsExist => .{ .code = "2BP01", .message = "Other objects depend on this object.", .hint = "Remove the dependent views or column defaults before retiring their referenced objects.", .retryable = false },
        error.InvalidSqlViewRecord => .{ .code = "XX001", .message = "The stored view catalog or its dependency records are inconsistent.", .retryable = false },
        error.SqlViewCycle => .{ .code = "42P17", .message = "Infinite recursion detected while expanding a stored view.", .hint = "Remove the dependency cycle or use a recursive query within the view.", .retryable = false },
        error.SqlConstraintAlreadyExists => .{ .code = "42710", .message = "The constraint already exists.", .hint = "Inspect the existing table constraint or choose a distinct constraint name.", .retryable = false },
        error.SqlConstraintNotFound => .{ .code = "42704", .message = "The constraint does not exist.", .retryable = false },
        error.ConstraintNotDeferrable => .{ .code = "55000", .message = "The constraint is not deferrable.", .retryable = false },
        error.ConstraintRetirementRequired => .{ .code = "2BP01", .message = "The table cannot be dropped while its constraints or protected operations are active.", .hint = "Complete constraint retirement and any active maintenance before dropping the table.", .retryable = false },
        error.SqlDependentConstraint => .{ .code = "2BP01", .message = "A foreign key depends on this constraint or table.", .hint = "Drop dependent foreign keys explicitly before removing their target.", .retryable = false },
        error.SqlConstraintOwnedIndex => .{ .code = "2BP01", .message = "The index backs a table constraint and cannot be dropped directly.", .hint = "Use ALTER TABLE DROP CONSTRAINT to remove the owning constraint.", .retryable = false },
        error.MixedAdvisoryPrepareUnsupported => .{ .code = "0A000", .message = "cannot prepare a transaction with session and transaction advisory locks on the same key" },
        error.SqlDdlInsideTransaction => .{ .code = "25001", .message = "DROP DATABASE cannot run inside a transaction block." },
        error.SqlDropCurrentDatabase => .{ .code = "55006", .message = "Cannot drop the currently open database." },
        error.SqlDatabaseInUse => .{ .code = "55006", .message = "The database has active SQL connection owners.", .hint = "Close its SQL connections and wait for transaction and lock cleanup before renaming or dropping the database.", .retryable = false },
        error.SqlDdlPending, error.SchemaInUse, error.ConstraintActivationPending, error.ConstraintActivationUnavailable, error.ConstraintRetirementInProgress, error.TableTransitionActive => .{ .code = "55006", .message = "The table already has an active schema lifecycle operation.", .hint = "Inspect the table schema and constraint status before submitting another change.", .retryable = false },
        error.ConstraintActivationInvalid => .{ .code = "55000", .message = "The constraint generation failed validation.", .hint = "Inspect the native constraint status and repair the existing rows before retrying validation.", .retryable = false },
        error.InvalidConstraintRetirement => .{ .code = "0A000", .message = "This combined schema change cannot use constraint retirement.", .hint = "Separate constraint removal from unrelated schema changes.", .retryable = false },
        error.ForeignKeyTargetNotUnique, error.ForeignKeyTypeMismatch, error.InvalidSchemaUpdateRequest, error.InvalidCreateTableRequest => .{ .code = "22023", .message = "The proposed SQL schema is invalid for the native storage types or constraints.", .retryable = false },
        error.SchemaVersionChanged, error.TableGenerationChanged => .{ .code = "40001", .message = "The schema changed before this DDL could commit.", .retryable = true },
        error.SchemaReaderUpgradeRequired => .{ .code = "53300", .message = "A serving store cannot read the required table schema version.", .hint = "Upgrade the serving stores and retry the complete DDL.", .retryable = true },
        error.TableTopologyProtocolUpgradeRequired, error.TableTopologyUpgradeRequired => .{ .code = "53300", .message = "The metadata cluster is not yet ready for coordinated catalog publication.", .hint = "No schema change was admitted. Upgrade all metadata voters and learners, then retry the complete DDL.", .retryable = true },
        error.StoreRootEnrollmentChanged => .{ .code = "55000", .message = "A participating physical store root is not enrolled.", .hint = "Ask a cluster administrator to enroll the current store root, then retry the DDL.", .retryable = false },
        error.CatalogPublicationProofPending, error.CatalogOccupancyNotReady => .{ .code = "53300", .message = "The relation catalog publication is not ready to authorize this DDL.", .hint = "No schema change was admitted. Wait for catalog publication, then retry the complete DDL.", .retryable = true },
        error.SettingAuthorityUnavailable => .{ .code = "53300", .message = "The metadata setting authority is not configured for this SQL operation.", .hint = "Ask an operator to configure trusted setting authority, then inspect schema state before resubmitting DDL. Do not automatically replay a mutation.", .retryable = false },
        error.SqlNumericOutOfRange => .{ .code = "22003", .message = "A numeric expression exceeds its supported range.", .retryable = false },
        error.SqlNonFiniteScalarStorage => .{ .code = "0A000", .message = "Scalar floating-point storage currently requires finite values.", .hint = "Use NUMERIC for stored NaN or Infinity values." },
        error.NoSecurityLabelProviders => .{ .code = "22023", .message = "No security label providers have been loaded.", .retryable = false },
        error.SecurityLabelProviderNotLoaded => .{ .code = "22023", .message = "The specified security label provider is not loaded.", .retryable = false },
        error.SecurityLabelProviderRequired => .{ .code = "22023", .message = "Specify a provider when multiple security label providers are loaded.", .retryable = false },
        error.SqlInvalidParameterValue => .{ .code = "22023", .message = "An SQL option or type modifier has an invalid value.", .hint = "Check option values and format compatibility. NUMERIC precision must be 1..1000 and scale -1000..1000.", .retryable = false },
        error.SqlSnapshotLsnUnavailable => .{ .code = "0A000", .message = "A WAL position is available only in a transaction with an imported replication snapshot.", .retryable = false },
        error.SqlZeroSeriesStep => .{ .code = "22023", .message = "Step size cannot equal zero.", .retryable = false },
        error.SqlSubstringError => .{ .code = "22011", .message = "The substring start or length is invalid.", .retryable = false },
        error.SqlInvalidNtileArgument => .{ .code = "22014", .message = "The argument of ntile must be greater than zero.", .retryable = false },
        error.InvalidSqlCharacterCode => .{ .code = "54000", .message = "The character code is not a nonzero Unicode scalar value.", .retryable = false },
        error.InvalidSqlDateTime => .{ .code = "22007", .message = "The datetime is invalid or outside the supported UTC nanosecond range.", .hint = "Use a valid ISO date or RFC3339 timestamp representable as unsigned epoch nanoseconds.", .retryable = false },
        error.SqlGroupingError => .{ .code = "42803", .message = "A grouped expression references an ungrouped column or invalid aggregate.", .hint = "Group every non-aggregate column and avoid nested aggregate functions.", .retryable = false },
        error.SqlWrongAggregateKind => .{ .code = "42809", .message = "The aggregate requires a different WITHIN GROUP form.", .hint = "Use WITHIN GROUP for ordered-set aggregates, not ordinary aggregates.", .retryable = false },
        error.UndefinedSqlFunction => .{ .code = "42883", .message = "No function matches the supplied name and argument types.", .hint = "Check the function signature and use explicit casts for compatible argument types.", .retryable = false },
        error.SqlDivisionByZero => .{ .code = "22012", .message = "A numeric expression divides by zero.", .retryable = false },
        error.SqlInvalidPowerArgument => .{ .code = "2201F", .message = "The numeric function argument is outside its real-valued domain.", .retryable = false },
        error.UnknownSqlParameterType => .{ .code = "42P18", .message = "A parameter type cannot be inferred.", .hint = "Add an explicit cast or provide a parameter type." },
        error.UnknownSqlArrayType => .{ .code = "42P18", .message = "The array element type cannot be inferred.", .hint = "Provide an explicit array element type." },
        error.SqlCannotCoerce => .{ .code = "42846", .message = "The source type cannot be cast to the requested type.", .hint = "Use compatible builtin types or an explicit intermediate conversion." },
        error.SqlUndefinedOperator => .{ .code = "42883", .message = "No operator matches the operand types.", .hint = "Use explicit casts to compatible operand types." },
        error.SqlCommonTypeMismatch => .{ .code = "42804", .message = "The expression types cannot be matched.", .hint = "Use explicit casts to compatible types." },
        error.SqlSetTypeMismatch => .{ .code = "42804", .message = "Set operation columns have incompatible types.", .hint = "Use explicit casts to compatible types in corresponding output columns.", .retryable = false },
        error.SqlSetColumnCountMismatch => .{ .code = "42601", .message = "Each branch of a set operation must have the same number of output columns.", .hint = "Select matching column counts in every UNION, INTERSECT or EXCEPT branch.", .retryable = false },
        error.SqlUndefinedProcedure => .{ .code = "42883", .message = "The procedure or its input-type overload does not exist.", .hint = "Check the procedure name, argument types and active search path." },
        error.SqlUndefinedFunction => .{ .code = "42883", .message = "No function matches the argument types.", .hint = "Use explicit casts to compatible argument types." },
        error.SqlAggregateDistinctOrderMismatch => .{ .code = "42P10", .message = "In an aggregate with DISTINCT, ORDER BY expressions must appear in its argument list.", .retryable = false },
        error.SqlDistinctOrderMismatch => .{ .code = "42P10", .message = "For SELECT DISTINCT, ORDER BY expressions must appear in the select list." },
        error.SqlDistinctOnOrderMismatch => .{ .code = "42P10", .message = "SELECT DISTINCT ON expressions must match initial ORDER BY expressions." },
        error.SqlDateBinCalendarStride => .{ .code = "0A000", .message = "Timestamp bins cannot contain months or years." },
        error.TemporalOutOfRange => .{ .code = "22008", .message = "The temporal value is outside the supported range." },
        error.InvalidTemporalBinary => .{ .code = "22P03", .message = "The temporal binary representation is invalid." },
        error.InvalidTemporalText => .{ .code = "22007", .message = "The temporal input is invalid." },
        error.SqlEntropyUnavailable => .{ .code = "55000", .message = "Secure entropy is unavailable for this execution.", .hint = "Execute this function through an I/O-capable invocation." },
        error.SqlArrayAggregateNull => .{ .code = "22004", .message = "Cannot accumulate null arrays." },
        error.SqlArrayAggregateEmpty => .{ .code = "2202E", .message = "Cannot accumulate empty arrays." },
        error.SqlArrayAggregateDimensions => .{ .code = "2202E", .message = "Cannot accumulate arrays of different dimensionality." },
        error.InvalidRange => .{ .code = "22000", .message = "The lower range bound must not exceed the upper bound." },
        error.SqlArrayAppendDimensions => .{ .code = "22000", .message = "Appending or prepending requires an empty or one-dimensional array.", .hint = "Use array_cat for compatible multidimensional slices." },
        error.SqlArrayConcatenationDimensions => .{ .code = "2202E", .message = "Array dimensions are incompatible for concatenation.", .hint = "Match the element dimensions and lower bounds of the concatenated slices." },
        error.SqlInvalidEscapeSequence => .{ .code = "22025", .message = "A pattern ends with an escape character.", .hint = "Escape the final backslash or supply a complete pattern." },
        error.SqlInvalidEscapeString => .{ .code = "22025", .message = "Escape string must be empty or one character." },
        error.SqlInvalidUnicodeEscape => .{ .code = "22025", .message = "Unicode escape requires four or eight hexadecimal digits." },
        error.SqlArraySubscriptError => .{ .code = "2202E", .message = "An index is out of bounds or array dimensions do not match.", .hint = "Check the index range and use rectangular subarrays with matching dimensions." },
        error.SqlArrayConstructorTypeMismatch => .{ .code = "42804", .message = "Array constructor element types cannot be matched.", .hint = "Use compatible scalar elements or compatible subarrays." },
        error.SqlAssignmentTypeMismatch => .{ .code = "42804", .message = "The expression type cannot be assigned to this column.", .hint = "Use a compatible value or an explicit cast to the column type." },
        error.SqlRecursiveTypeMismatch => .{ .code = "42804", .message = "The recursive term changes a column's builtin type or type modifier.", .hint = "Cast the nonrecursive term to the desired final type and use compatible recursive expressions." },
        error.SqlInvalidGenerationExpression => .{ .code = "42P17", .message = "A generated column cannot reference itself or another generated column.", .hint = "Use base columns in the generation expression." },
        error.SqlMutableGenerationExpression => .{ .code = "42P17", .message = "A generation expression must be immutable.", .hint = "Use immutable operations on base columns; transaction/session values cannot define stored generated values." },
        error.SqlIndexOperatorClassTypeMismatch => .{ .code = "42804", .message = "The GIN operator class does not accept this column type.", .hint = "Use jsonb_path_ops for JSONB or array_ops for SQL array columns.", .retryable = false },
        error.SqlMutableIndexExpression => .{ .code = "42P17", .message = "Functions in an index expression must be immutable.", .hint = "Use immutable operations; transaction/session values cannot define stored index keys." },
        error.SqlMutableIndexPredicate => .{ .code = "42P17", .message = "Functions in an index predicate must be immutable.", .hint = "Use immutable operations; transaction/session values cannot define index membership." },
        error.SqlInvalidTextRepresentation, error.InvalidSqlArrayShape => .{ .code = "22P02", .message = "A value has invalid input syntax for the requested type.", .hint = "Check the value and the target type." },
        error.SqlNullValueNotAllowed => .{ .code = "22004", .message = "A required SQL argument or JSON path element is null.", .hint = "Supply non-null values for required arguments and path elements." },
        error.SqlTransactionAlreadyActive => .{ .code = "25001", .message = "A transaction is already active in this session.", .retryable = false },
        error.SqlSnapshotCaptureChanged => .{ .code = "40001", .message = "The publisher frontier changed while capturing the export snapshot.", .retryable = true },
        error.SqlSnapshotNotFound => .{ .code = "42704", .message = "The exported snapshot does not exist or its exporting connection has released it.", .retryable = false },
        error.SqlInvalidSnapshotIdentifier => .{ .code = "22023", .message = "Invalid snapshot identifier.", .retryable = false },
        error.SqlSnapshotDatabaseMismatch => .{ .code = "0A000", .message = "Cannot import a snapshot from a different database incarnation.", .retryable = false },
        error.SqlSnapshotIsolationMismatch => .{ .code = "0A000", .message = "A decoding snapshot requires a REPEATABLE READ transaction.", .retryable = false },
        error.SqlTransactionCharacteristicsLocked => .{ .code = "25001", .message = "Transaction characteristics cannot change after the first query or within a subtransaction.", .hint = "Set isolation and read-write mode before executing queries.", .retryable = false },
        error.SqlTransactionNotActive => .{ .code = "25P01", .message = "This command requires an active transaction.", .retryable = false },
        error.SessionLeaseLost => .{ .code = "40003", .message = "SQL session ownership changed; reconcile the original transaction before continuing.", .hint = "Reconnect through the active session owner; do not replay staged mutations.", .retryable = false },
        error.SqlTransactionAborted => .{ .code = "25P02", .message = "The transaction is aborted; roll back before continuing.", .retryable = false },
        error.UnknownSetting => .{ .code = "42704", .message = "The SQL setting does not exist in the current catalog scope.", .retryable = false },
        error.SqlRoleNotFound => .{ .code = "42704", .message = "The requested SQL role does not exist.", .retryable = false },
        error.SqlDuplicateRole => .{ .code = "42710", .message = "The SQL role already exists.", .retryable = false },
        error.SqlReservedRoleName => .{ .code = "42939", .message = "The SQL role name is reserved.", .retryable = false },
        error.SqlDependentRole => .{ .code = "2BP01", .message = "The SQL role still owns objects or has dependent grants.", .hint = "Transfer ownership and revoke dependent grants before dropping the role.", .retryable = false },
        error.SqlDependentGrant => .{ .code = "2BP01", .message = "Dependent privileges still exist.", .hint = "Revoke dependent grants first or use CASCADE.", .retryable = false },
        error.SqlRoleMembershipCycle => .{ .code = "0LP01", .message = "The role membership would create a cycle.", .retryable = false },
        error.InvalidSqlGrant => .{ .code = "0LP01", .message = "The SQL grant is invalid.", .retryable = false },
        error.SettingWriteForbidden => .{ .code = "42501", .message = "The SQL setting cannot be changed by this session.", .retryable = false },
        error.InvalidSettingValue => .{ .code = "22023", .message = "The SQL setting value does not match its catalog type or limit.", .retryable = false },
        error.SettingCatalogChanged => .{ .code = "40001", .message = "The SQL setting definition changed before this statement completed.", .retryable = true },
        error.InvalidSettingCatalogSnapshot, error.InvalidSettingOverlay => .{ .code = "XX000", .message = "The SQL setting view could not be validated.", .retryable = false },
        error.SqlReadOnlyTransaction => .{ .code = "25006", .message = "A read-only transaction cannot modify data.", .retryable = false },
        error.InvalidSavepointName, error.SqlSavepointNotFound => .{ .code = "3B001", .message = "The requested savepoint does not exist or its name is invalid.", .retryable = false },
        error.SavepointLimitExceeded => .{ .code = "54000", .message = "The transaction savepoint limit was exceeded.", .hint = "Release earlier savepoints before creating more.", .retryable = false },
        error.ExternalLakeReadOnly => .{ .code = "25006", .message = "External lake tables are read-only.", .retryable = false },
        error.ExternalLakeSnapshotMismatch => .{ .code = "40001", .message = "The pinned external lake snapshot changed.", .retryable = true },
        error.StandaloneLiteCatalogRequiresApi => .{ .code = "0A000", .message = "This Lite catalog is owned by standalone.", .hint = "Use antfly standalone and the /db/v1 API for catalog changes.", .retryable = false },
        error.ForeignKeyValidationRequired => .{ .code = "0A000", .message = "Historical foreign key validity requires a coordinated validation proof.", .hint = "The constraint remains NOT VALID. Validation cannot be certified by replacing the table schema.", .retryable = false },
        error.SqlEstimateRequiresReadOnly => .{ .code = "0A000", .message = "Cost estimates support read-only SELECT statements.", .hint = "Use ordinary EXPLAIN for a mutation plan.", .retryable = false },
        error.SqlAnalyzeRequiresReadOnly => .{ .code = "0A000", .message = "EXPLAIN ANALYZE supports read-only SELECT statements.", .hint = "Use ordinary EXPLAIN to inspect a mutation without executing it.", .retryable = false },
        error.SqlInvalidRecursion => .{ .code = "42P19", .message = "A recursive reference cannot occur inside a data-modifying WITH statement.", .retryable = false },
        error.SqlCteReturningRequired => .{ .code = "0A000", .message = "A referenced data-modifying WITH query requires RETURNING.", .retryable = false },
        error.SqlDuplicateCte => .{ .code = "42712", .message = "A WITH query name was specified more than once.", .retryable = false },
        error.SqlDdlInTransaction => .{ .code = "25001", .message = "DDL cannot run inside a transaction block.", .hint = "Commit or roll back the transaction, then submit DDL separately.", .retryable = false },
        error.SqlSearchUnavailable => .{ .code = "0A000", .message = "antfly_search is not supported by this SQL endpoint.", .hint = "Use the table query REST API for search or an embedded Lite SQL connection.", .retryable = false },
        error.SqlPartitionBoundViolation => .{ .code = "23514", .message = "row violates partition constraint" },
        error.SqlNoPartitionForRow => .{ .code = "23514", .message = "no partition found for row" },
        error.SqlPartitionOverlap, error.SqlEmptyPartitionBound => .{ .code = "42P17", .message = "invalid or overlapping partition bounds" },
        error.SqlAlreadyPartition, error.SqlNotPartition, error.SqlPartitionCycle => .{ .code = "42809", .message = "The table does not have the partition relationship required by this command." },
        error.SqlPartitionFamilyDdlRequired => .{ .code = "0A000", .message = "This schema change must coordinate the partition family." },
        error.PartitionCatalogChanged => .{ .code = "40001", .message = "Partition membership changed before the statement completed.", .retryable = true },
        error.SqlPartitionRoutingRequired => .{ .code = "0A000", .message = "partitioned table writes require a routing plan" },
        error.SqlPartitionUniqueKeyMissing => .{ .code = "0A000", .message = "unique constraint on partitioned table must include all partitioning columns" },
        error.UnsupportedSqlExecution, error.UnsupportedSqlShape => .{ .code = "0A000", .message = "This SQL statement or expression is not supported.", .hint = "Use a supported relational SELECT, INSERT, UPDATE, or DELETE statement." },
        error.UnsupportedNativeIndexOwner => .{ .code = "0A000", .message = "This table's owners cannot execute atomic index publication.", .hint = "Use owners with the required index publication capabilities; no index build was admitted.", .retryable = false },
        error.SqlSchemaRewriteRequiresMetadataOwner => .{ .code = "0A000", .message = "This schema rewrite requires the metadata-owned SQL endpoint.", .hint = "Submit the DDL to the metadata API; no rewrite job was admitted on this data node.", .retryable = false },
        error.RowPolicyUnsupported, error.RowPolicyTopologyUnsupported => .{ .code = "0A000", .message = "Row policy publication is not supported for this table shape.", .hint = "Remove unsupported indexes or topology features before enabling the policy; no publication was started.", .retryable = false },
        error.RowPolicyMutationUnsupported => .{ .code = "0A000", .message = "Row security does not support this mutation shape.", .hint = "Use a supported typed relational mutation; the policy has not been bypassed.", .retryable = false },
        error.RowPolicyDenied, error.RowPolicyAuthenticationRequired => .{ .code = "42501", .message = "The row security policy does not authorize this operation.", .hint = "Use an authenticated role permitted by the row security policy.", .retryable = false },
        error.RowPolicyCatalogChanged => .{ .code = "40001", .message = "The row security policy changed before this statement completed.", .hint = "Retry the complete statement after the policy generation has finished publishing.", .retryable = true },
        error.ForeignKeyGenerationPublicationRequired => .{ .code = "0A000", .message = "This foreign-key definition requires parent-owner generation publication.", .hint = "Use a deployment with coordinated foreign-key publication; no schema change was admitted.", .retryable = false },
        error.SchemaValidationPublicationRequired => .{ .code = "0A000", .message = "This schema change requires coordinated historical-row validation.", .hint = "Use the metadata-owned ALTER TABLE or staged schema rewrite path; no schema change was admitted.", .retryable = false },
        error.ForeignKeyPartialSupportIndexRequired => .{ .code = "0A000", .message = "MATCH PARTIAL requires a usable parent witness index for every referenced column.", .hint = "Check the parent schema and the status of its witness-index publication.", .retryable = false },
        error.SqlRowIdentityRequired => .{ .code = "0A000", .message = "This mutation requires an explicit row identity.", .hint = "Provide a non-null _id for each inserted row." },
        error.SqlStatementSnapshotRequired => .{ .code = "0A000", .message = "This query requires a consistent statement snapshot that is not available.", .hint = "Narrow the query to one bounded page or use a runtime with statement snapshots." },
        error.SqlRangeTrackingRequired => .{ .code = "0A000", .message = "This transaction requires activated, owner-fenced range protection.", .hint = "Use a runtime that supports the requested isolation level; isolation was not downgraded.", .retryable = false },
        error.InvalidSqlSyntax => .{ .code = "42601", .message = "The SQL statement has invalid syntax.", .hint = "Check the reported position and submit one supported statement." },
        error.SqlInvalidFunctionDefinition => .{ .code = "42P13", .message = "No function body was specified.", .hint = "Supply a routine body in the definition." },
        error.UndefinedTable, error.TableNotFound, error.SequenceNotFound, error.NotFound, error.CatalogNotFound => .{ .code = "42P01", .message = "The requested catalog object does not exist.", .hint = "Check the database, namespace, and object name.", .retryable = false },
        error.SqlSequenceOutcomeUnknown => .{ .code = "40003", .message = "The sequence effect could not be confirmed.", .hint = "Do not automatically replay the statement; allocated values are never rolled back.", .retryable = false },
        error.SqlSequenceContention => .{ .code = "55P03", .message = "The sequence allocator remained busy within the statement budget.", .retryable = false },
        error.SequenceGeneratorLimitExceeded => .{ .code = "2200H", .message = "The sequence has reached its configured limit.", .retryable = false },
        error.SequenceValueOutOfRange => .{ .code = "22003", .message = "The sequence value is outside its configured bounds.", .retryable = false },
        error.InvalidSelinuxContext => .{ .code = "42602", .message = "The SELinux security context is invalid.", .retryable = false },
        error.SqlInvalidName => .{ .code = "42602", .message = "The catalog-reference name is invalid.", .retryable = false },
        error.SqlSequenceValueNotDefined => .{ .code = "55000", .message = "No sequence value is defined in this session.", .retryable = false },
        error.SequenceProviderUnavailable => .{ .code = "0A000", .message = "This execution owner does not support sequence effects.", .retryable = false },
        error.InvalidSequenceDefinition => .{ .code = "22023", .message = "The sequence options or integer type are invalid.", .retryable = false },
        error.InvalidSqlRecoveryToken => .{ .code = "22023", .message = "The catalog recovery token is invalid or unsupported.", .retryable = false },
        error.SqlTypeNotFound => .{ .code = "42704", .message = "The requested SQL type does not exist.", .retryable = false },
        error.SqlSequenceOwnershipScope => .{ .code = "55000", .message = "A sequence and its owning table must belong to the same database and schema.", .retryable = false },
        error.CatalogAlreadyExists, error.TableAlreadyExists => .{ .code = "42P07", .message = "The requested catalog object already exists.", .retryable = false },
        error.SqlDuplicateDatabase => .{ .code = "42P04", .message = "The requested database already exists.", .retryable = false },
        error.SqlDuplicateNamespace => .{ .code = "42P06", .message = "The requested schema already exists.", .retryable = false },
        error.SqlDuplicateTablespace => .{ .code = "42710", .message = "The requested tablespace already exists.", .retryable = false },
        error.DatabaseNotFound => .{ .code = "3D000", .message = "The requested database does not exist.", .retryable = false },
        error.NamespaceNotFound => .{ .code = "3F000", .message = "The requested schema does not exist.", .retryable = false },
        error.TablespaceNotFound => .{ .code = "42704", .message = "The requested tablespace does not exist.", .retryable = false },
        error.TablespaceInUse => .{ .code = "55000", .message = "The tablespace is not empty.", .hint = "Move or remove its dependent relations before dropping the tablespace.", .retryable = false },
        error.DatabaseNotEmpty, error.NamespaceNotEmpty, error.ProtectedCatalogResource, error.ExtensionOwnedObject => .{ .code = "2BP01", .message = "The catalog object cannot be removed while protected or in use.", .retryable = false },
        error.SqlUndefinedParameter => .{ .code = "42P02", .message = "A function body references a nonexistent parameter." },
        error.SqlInvalidCastDefinition => .{ .code = "42P17", .message = "The cast function signature does not match the source and target types." },
        error.SqlNamedTypeNotFound => .{ .code = "42704", .message = "The requested SQL type does not exist." },
        error.SqlDuplicateCollation => .{ .code = "42710", .message = "The collation already exists." },
        error.SqlDuplicatePublication => .{ .code = "42710", .message = "The publication already exists." },
        error.SqlDuplicateSubscription => .{ .code = "42710", .message = "The subscription already exists." },
        error.SqlCollationNotFound => .{ .code = "42704", .message = "The collation does not exist." },
        error.SqlDependentCollation => .{ .code = "2BP01", .message = "Other objects depend on the collation." },
        error.SqlIcuProviderUnavailable, error.SqlIcuProviderAbiMismatch, error.SqlCollationVersionMismatch => .{ .code = "55000", .message = "The required ICU collation provider is unavailable." },
        error.SqlInvalidCollationLocale => .{ .code = "22023", .message = "The ICU collation locale is invalid." },
        error.UnsupportedSqlCollation => .{ .code = "0A000", .message = "This collation is unsupported." },
        error.SqlDuplicateType => .{ .code = "42710", .message = "A SQL type with this name already exists." },
        error.SqlDuplicateEnumLabel => .{ .code = "42710", .message = "This enum label already exists." },
        error.SqlInvalidEnumLabel => .{ .code = "42602", .message = "Enum labels must contain at most 63 bytes." },
        error.SqlEnumLabelNotFound => .{ .code = "22023", .message = "The enum placement label does not exist." },
        error.SqlDuplicateTypeOrigin => .{ .code = "40001", .message = "This logical type origin is already registered.", .retryable = true },
        error.SqlDependentType => .{ .code = "2BP01", .message = "One or more columns depend on this type.", .hint = "Remove dependent columns or request CASCADE." },
        error.SqlTypeActivationRequired => .{ .code = "0A000", .message = "This type change requires coordinated dependent-schema activation." },
        error.SqlCastNotFound => .{ .code = "42704", .message = "The requested cast does not exist." },
        error.SqlDuplicateCast => .{ .code = "42710", .message = "A cast already exists for this source and target type." },
        error.SqlOperatorNotFound => .{ .code = "42704", .message = "The requested operator does not exist." },
        error.SqlDuplicateOperator => .{ .code = "42723", .message = "An operator with the same input types already exists." },
        error.SqlDependentCallable => .{ .code = "2BP01", .message = "A native callable depends on this function.", .hint = "Drop the dependent callable or explicitly request CASCADE." },
        error.WasmtimeTrap, error.WasmtimeCallFailed, error.WasmtimeInvalidMemoryAccess => .{ .code = "38000", .message = "The extension function failed during execution." },
        error.InvalidPackageDigest => .{ .code = "XX001", .message = "The extension artifact does not match its immutable package digest." },
        error.WasmtimeUnsupportedArtifact, error.WasmtimeCompileFailed, error.WasmtimeInstantiateFailed, error.WasmtimeMissingExport, error.InvalidSqlExtensionControl, error.InvalidSqlExtensionRuntime, error.InvalidSqlExtensionArtifact, error.UnsupportedSqlExtensionObject => .{ .code = "0A000", .message = "The extension package does not provide a supported typed SQL WASM interface." },
        error.WasmtimePackageStoreUnavailable, error.WasmtimeUnavailable, error.WasmtimeArtifactNotFound, error.WasmtimeSymbolMissing => .{ .code = "0A000", .message = "The SQL extension runtime or package artifact is unavailable on this server." },
        error.SqlDuplicateExtension => .{ .code = "42710", .message = "The extension is already installed in this database." },
        error.SqlUndefinedExtension => .{ .code = "42704", .message = "The extension is not installed in this database." },
        error.SqlExtensionUnavailable => .{ .code = "0A000", .message = "The extension package is not available.", .hint = "Register an immutable Antfly WASM extension package with SQL control metadata." },
        error.SqlExtensionVersionUnavailable, error.SqlExtensionUpdatePathUnavailable => .{ .code = "22023", .message = "The requested extension version or update path is not available." },
        error.SqlRequiredExtensionNotInstalled, error.SqlDependentExtensionObject, error.SqlExtensionOwnedObject => .{ .code = "2BP01", .message = "An extension dependency prevents this operation.", .hint = "Use the owning extension lifecycle to manage its member objects." },
        error.SqlExtensionSchemaMismatch => .{ .code = "0A000", .message = "The extension requires its configured installation schema." },
        error.SqlExtensionDependencyCycle => .{ .code = "42P17", .message = "The extension packages have a circular dependency." },
        error.SqlDuplicateFunction => .{ .code = "42723", .message = "A function with the same input argument types already exists." },
        error.SqlFunctionReturnTypeChanged => .{ .code = "42P13", .message = "A replacement cannot change the existing function result or parameter names." },
        error.RelationalIndexColumnNotFound, error.UndefinedColumn, error.UnknownColumn => .{ .code = "42703", .message = "A referenced column does not exist.", .hint = "Check column names against the current table schema." },
        error.DuplicateColumn, error.DuplicateSqlColumn => .{ .code = "42701", .message = "A column was specified more than once.", .hint = "Remove the duplicate column reference." },
        error.DuplicateSqlAssignment => .{ .code = "42601", .message = "A column was assigned more than once.", .hint = "Assign each target column only once per statement.", .retryable = false },
        error.AmbiguousSqlColumn => .{ .code = "42702", .message = "A column reference is ambiguous.", .hint = "Use an unambiguous column name or alias." },
        error.DuplicateSqlAlias => .{ .code = "42712", .message = "A relation alias was specified more than once.", .hint = "Use a distinct alias for the merged USING columns." },
        error.SqlAmbiguousFunction => .{ .code = "42725", .message = "The function argument type is ambiguous.", .hint = "Cast the argument to an explicit SQL type." },
        error.InvalidSqlParameter => .{ .code = "42P02", .message = "A SQL parameter reference is invalid.", .hint = "Use positional parameters starting at $1 and supply every referenced position." },
        error.ConflictingSqlParameterTypes => .{ .code = "42P08", .message = "A parameter is used with incompatible types.", .hint = "Use separate parameters for incompatible column types." },
        error.SqlSystemColumnWrite => .{ .code = "428C9", .message = "Engine-owned identity and version columns cannot be updated.", .hint = "Set the document key when inserting; update user fields or the document body." },
        error.SqlCopyGeneratedReference => .{ .code = "42P10", .message = "Generated columns are not supported in COPY FROM WHERE conditions.", .hint = "Use base columns in the COPY predicate." },
        error.SqlCopyFreezeGenerationRequired => .{ .code = "55000", .message = "COPY FREEZE requires a table created or truncated in the current subtransaction." },
        error.SqlCopyFreezeActiveCursor => .{ .code = "25000", .message = "COPY FREEZE is unavailable while the transaction retains an open cursor." },
        error.SqlUndefinedCopyParameter => .{ .code = "42P02", .message = "A COPY predicate parameter has no bound value." },
        error.SqlGeneratedColumnWrite => .{ .code = "428C9", .message = "A generated column cannot be assigned directly.", .hint = "Omit the generated column and let the server compute its value." },
        error.InvalidSqlNumber, error.RelationalExpressionOverflow => .{ .code = "22003", .message = "A numeric value is outside the supported range.", .hint = "Use a value representable by the target column type." },
        error.RelationalExpressionDivisionByZero => .{ .code = "22012", .message = "An expression attempted division by zero.", .hint = "Check divisors in the mutation and computed expressions." },
        error.SqlFeatureNotSupported => .{ .code = "0A000", .message = "The requested value conversion is not supported.", .hint = "Check nonfinite numeric values and the target type.", .retryable = false },
        error.TemporalOverlapViolation => .{ .code = "23P01", .message = "The range overlaps an existing temporal key.", .hint = "Use disjoint nonempty ranges within each equality-key group.", .retryable = false },
        error.TemporalEmptyRange => .{ .code = "23514", .message = "A temporal key cannot contain an empty range.", .retryable = false },
        error.DuplicateSqlRow, error.UniqueConstraintViolation => .{ .code = "23505", .message = "The mutation violates a unique constraint.", .hint = "Use distinct row identities and unique column values.", .retryable = false },
        error.ForeignKeyViolation, error.ForeignKeyParentMissing, error.ForeignKeyReferenced, error.ForeignKeyMatchFullViolation => .{ .code = "23503", .message = "The mutation violates a foreign key constraint.", .hint = "Ensure referenced rows exist and dependent rows satisfy the configured foreign key action.", .retryable = false },
        error.SqlNotNullViolation => .{ .code = "23502", .message = "A required column cannot be null.", .hint = "Provide a non-null value for every required column.", .retryable = false },
        error.SqlPrimaryKeyNotNull => .{ .code = "42P16", .message = "A primary-key column cannot drop its NOT NULL constraint.", .hint = "Drop the primary-key constraint before relaxing nullability.", .retryable = false },
        error.SqlCardinalityViolation => .{ .code = "21000", .message = "A scalar subquery returned more than one row.", .hint = "Use a unique predicate or an aggregate to produce at most one value.", .retryable = false },
        error.SqlConflictCardinalityViolation => .{ .code = "21000", .message = "ON CONFLICT DO UPDATE cannot affect the same row more than once.", .hint = "Use distinct arbiter keys within the proposed rows.", .retryable = false },
        error.SqlMutationCardinalityViolation => .{ .code = "21000", .message = "A target row matched more than one mutation source row.", .hint = "Make the source unique per target row; no changes were committed.", .retryable = false },
        error.SqlTruncateReferenced => .{ .code = "2BP01", .message = "TRUNCATE has referencing tables outside the requested set.", .hint = "List every referencing table or explicitly request CASCADE.", .retryable = false },
        error.SqlTruncateCoordinatorRequired => .{ .code = "0A000", .message = "TRUNCATE requires a durable generation coordinator.", .hint = "Submit the statement to the metadata coordinator's SQL API. No TRUNCATE job was admitted.", .retryable = false },
        error.UnsupportedEmptyGenerationAuthority => .{ .code = "0A000", .message = "TRUNCATE requires owners with durable generation-handoff receipt authority.", .hint = "Native-only owners do not yet support this barrier. No TRUNCATE job was admitted; use DELETE instead.", .retryable = false },
        error.SqlTruncateExternalForeignKey => .{ .code = "0A000", .message = "TRUNCATE cannot yet retire inverse foreign-key witnesses on an untouched parent.", .hint = "Use DELETE, or explicitly truncate a complete dependency cohort. No barrier was admitted.", .retryable = false },
        error.RelationalCheckViolation => .{ .code = "23514", .message = "The mutation violates a check constraint.", .hint = "Change the row values to satisfy the table's check constraints.", .retryable = false },
        error.StoredDestinationAuthorizationRevoked => .{ .code = "42501", .message = "The durable credential no longer authorizes this SQL operation.", .hint = "Use a current Basic or API-key credential with whole-table admin permission before retrying DDL.", .retryable = false },
        error.InvalidCopyData => .{ .code = "22P04", .message = "COPY input data has an invalid row or field layout." },
        error.SqlCopyFileNotFound => .{ .code = "58P01", .message = "COPY server file does not exist." },
        error.SqlCopyIoFailure => .{ .code = "58030", .message = "COPY server I/O failed." },
        error.SqlCopyExternalFailure => .{ .code = "58000", .message = "COPY failed after external I/O began.", .hint = "Inspect the program or destination before retrying; external effects cannot be rolled back.", .retryable = false },
        error.SqlCopyProgramFailed => .{ .code = "38000", .message = "COPY program did not complete successfully.", .retryable = false },
        error.Forbidden, error.Unauthorized, error.AccessDenied => .{ .code = "42501", .message = "Permission denied for this SQL operation.", .hint = "Check the current credential and permissions for every affected table.", .retryable = false },
        error.SqlProtocolViolation => .{ .code = "08P01", .message = "A binary SQL value is missing required protocol bytes." },
        error.SqlJsonbUnsupportedVersion => .{ .code = "XX000", .message = "The JSONB binary format version is not supported." },
        error.SqlJsonUnicodeEscape => .{ .code = "22P05", .message = "The JSONB value contains an unsupported Unicode escape.", .hint = "JSONB cannot contain a Unicode zero character." },
        error.InvalidSqlBinaryRepresentation => .{ .code = "22P03", .message = "A binary SQL value has invalid framing or payload.", .hint = "Use the declared PostgreSQL type and a complete binary value." },
        error.SqlBinaryTypeMismatch => .{ .code = "42804", .message = "The binary value's element type differs from the declared SQL type.", .hint = "Encode the parameter using its declared element type." },
        error.SqlInvalidCharacterEncoding => .{ .code = "22021", .message = "Invalid byte sequence for the selected character encoding.", .retryable = false },
        error.SqlCharsetUntranslatableCharacter => .{ .code = "22P05", .message = "Character has no equivalent in the selected encoding.", .retryable = false },
        error.SqlUntranslatableCharacter => .{ .code = "22P05", .message = "SQL TEXT and JSONB strings and object keys cannot contain NUL (U+0000).", .hint = "Remove NUL characters or replace them with U+FFFD before binding.", .retryable = false },
        error.SqlInvalidTextEncoding => .{ .code = "22021", .message = "The SQL text value contains invalid UTF-8 or a zero byte.", .hint = "Use valid UTF-8 text without embedded zero bytes." },
        error.SqlInvalidRegularExpression => .{ .code = "2201B", .message = "The regular expression is invalid.", .hint = "Use PostgreSQL-compatible regular expression syntax." },
        error.SqlTypeMismatch, error.InvalidSqlParameters, error.InvalidBatchRequest, error.InvalidRelationalExpressionInput, error.InvalidRelationalGeneratedValue => .{ .code = "22023", .message = "A parameter or row value does not match the required type.", .hint = "Check parameter count, nullability, and the current column types." },
        error.InvalidCatalogName => .{ .code = "22023", .message = "The database, namespace, or table name is invalid.", .hint = "Use a valid catalog name without empty components." },
        error.CatalogGenerationExhausted, error.CatalogIdExhausted => .{ .code = "54000", .message = "The catalog identity or generation capacity was exhausted.", .retryable = false },
        error.CypherMemoryBudgetExceeded, error.CypherAnchorBudgetExceeded, error.CypherEdgeBudgetExceeded, error.CypherStateBudgetExceeded, error.CypherValueDepthExceeded, error.CypherPathBudgetExceeded, error.CypherRecursionBudgetExceeded => .{ .code = "54000", .message = "The graph query exceeds an operator execution limit.", .hint = "Narrow the graph anchors, bound traversal, or reduce retained and intermediate results.", .retryable = false },
        error.SqlWorkingMemoryLimitExceeded => .{ .code = "54000", .message = "The statement exceeds its working-memory limit (default: 256 MiB, 268435456 bytes).", .hint = "Reduce the number and size of simultaneously retained rows or increase the runtime retained-byte limit.", .retryable = false },
        error.SqlRequestTooLarge => .{ .code = "54000", .message = "The SQL JSON request exceeds the 64 MiB (67108864 byte) limit.", .hint = "Reduce the statement and parameter payload size.", .retryable = false },
        error.RowPolicyLimitExceeded => .{ .code = "54000", .message = "The row policy catalog is at capacity.", .hint = "Drop an unused policy before creating another." },
        error.CatalogCommandTooLarge, error.RelationPopulationPageTooLarge, error.QueryCandidateBudgetExceeded, error.SqlProgramLimitExceeded, error.ProgramLimitExceeded, error.SqlLimitExceeded, error.SqlResultTooLarge, error.RelationalRowResultTooLarge, error.RelationalExpressionBudgetExceeded, error.TransactionTooLarge, error.IntegrityRecordTooLarge, error.RelationalIndexKeyTooLarge, error.SettingLimitExceeded => .{ .code = "54000", .message = "The statement exceeds the supported work, result, or mutation limit.", .hint = "Narrow the predicate or reduce the number and size of rows." },
        error.SqlNegativeLimit => .{ .code = "2201W", .message = "LIMIT must not be negative." },
        error.SqlNegativeOffset => .{ .code = "2201X", .message = "OFFSET must not be negative." },
        error.InvalidSqlLimit => .{ .code = "54000", .message = "The SQL execution limit is invalid.", .hint = "Choose execution limits within the configured capacity." },
        error.Canceled, error.Cancelled, error.QueryCanceled, error.DeadlineExceeded, error.Timeout => .{ .code = "57014", .message = "The SQL operation was canceled or its deadline expired.", .hint = "Reduce the operation's work or choose a suitable deadline." },
        error.SequenceCatalogChanged, error.SequenceCounterChanged => .{ .code = "40001", .message = "The sequence definition or counter changed before the operation could commit.", .hint = "Prepare the complete operation again against the current sequence state.", .retryable = true },
        error.ScopeRetirementChanged => .{ .code = "40001", .message = "The database or schema retirement changed before this operation could complete.", .hint = "Observe the existing operation receipt before issuing another DROP.", .retryable = false },
        error.SequenceAdmissionConflict => .{ .code = "22023", .message = "The operation identity was already used with a different command.", .retryable = false },
        error.SqlSerializationFailure => .{ .code = "40001", .message = "Could not serialize access due to concurrent update.", .retryable = false },
        error.CatalogGenerationChanged, error.PreparedGenerationChanged, error.GenerationRetired, error.IntegrityCatalogChanged => .{ .code = "40001", .message = "The table or policy definition changed before the statement could complete.", .hint = "Prepare the statement again against the current schema and policies.", .retryable = true },
        error.SqlWriteConflict, error.PreparedReadSetChanged, error.VersionConflict, error.IntentConflict => .{ .code = "40001", .message = "The mutation conflicted with a concurrent change and was not committed.", .hint = "Read the current rows before retrying the complete statement.", .retryable = true },
        error.ManagedOperationIdConflict => .{ .code = "22023", .message = "The operation ID belongs to a different write.", .retryable = false },
        error.ManagedOperationIdExpired => .{ .code = "22023", .message = "The operation ID is outside the retained Raft window.", .retryable = false },
        error.SqlLockNotAvailable => .{ .code = "55P03", .message = "The requested SQL lock is held by another transaction.", .hint = "Wait for the competing transaction or use SKIP LOCKED where appropriate.", .retryable = false },
        error.FileBusy, error.WouldBlock => .{ .code = "55P03", .message = "The database resource is temporarily locked.", .hint = "Retry the complete statement after the competing operation finishes.", .retryable = true },
        // These identities are assigned only at a commit boundary that has
        // proved the statement was not applied (see `notApplied`).
        error.SqlMutationNotAppliedBusy, error.MetadataMutationNotApplied => .{ .code = "55P03", .message = "The database was busy with competing work; the statement was not applied.", .hint = "Retry the complete statement after a bounded delay.", .retryable = true },
        error.SqlMutationNotAppliedNoSpace => .{ .code = "53100", .message = "The database has no storage capacity left for this statement; it was not applied.", .hint = "Free disk space or raise the storage budget, then retry.", .retryable = false },
        error.SqlMutationNotApplied => .{ .code = "58000", .message = "The statement failed before it committed; it was not applied.", .hint = "It is safe to retry; if the failure repeats, contact the operator.", .retryable = true },
        error.PreDecisionDeadlineExceeded => .{ .code = "57014", .message = "The statement's deadline expired before it committed; nothing was applied.", .hint = "Retry with a longer deadline.", .retryable = true },
        error.OutcomeReconciliationRequired, error.SqlReconciliationRequired => .{ .code = "55000", .message = "An earlier commit's outcome is unresolved; this statement was not applied.", .hint = "Reconcile the earlier receipt. Lite connections recover on their next call; other handles must reopen the database.", .retryable = false },
        error.CommitVisibilityNotSatisfied, error.CommitPropagationIncomplete => .{ .code = "AF001", .message = "The mutation committed, but its derived visibility is still pending.", .hint = "Do not replay the statement.", .retryable = false },
        error.SqlCommandAdmissionUnavailable => .{ .code = "53300", .message = "The metadata group could not admit the SQL command.", .hint = "No SQL statement was executed. Retry after a bounded delay.", .retryable = true },
        error.SqlWriteCapacityUnavailable, error.SqlPlanCacheBusy, error.Backpressured, error.DenseRepairBackpressure => .{ .code = "53300", .message = "SQL execution capacity is temporarily exhausted.", .hint = "Retry after a bounded delay; reduce concurrent requests.", .retryable = true },
        error.StorageOwnerAdmissionPending, error.SqlStatementReadUnavailable, error.CatalogRoutingSnapshotTimeout, error.MetadataLinearizableReadTimeout, error.TopologyChanged, error.DocIdentityNamespaceMismatch, error.StorageReadTemporarilyUnavailable, error.ReadUnavailable, error.NotLeader, error.LeaderUnavailable, error.GroupLeaderUnavailable, error.ReadIndexTimeout, error.EnrichmentRetryInProgress, error.CypherSnapshotNotReady, error.CypherSnapshotRequired, error.PrivacyPending, error.PrivacyStale, error.PrivacyPublicationPending, error.PrivacyInspectionFailed, error.EnrichmentSourceChanged, error.ArtifactPublicationPending, error.ArtifactCatalogDrift, error.IndexRebuilding, error.CatalogRoutingUnavailable => .{ .code = "53300", .message = "A consistent SQL statement read is temporarily unavailable.", .hint = "Retry the complete statement after a bounded delay.", .retryable = true },
        error.RestoreValidationPending => .{ .code = "53300", .message = "The source owner is not ready to admit a schema rewrite.", .hint = "No rewrite job was admitted; wait for the table owner to become ready before retrying the DDL.", .retryable = true },
        error.HAReadOnlyStandby, error.HAPromotedStandbyRequiresPrimaryOpen, error.HAFencedPrimary => .{ .code = "25006", .message = "This server is not accepting writes in its current standby or fencing state.", .hint = "Send the mutation to an active writable primary.", .retryable = false },
        error.OutOfMemory => .{ .code = "53200", .message = "The server could not reserve enough memory for this SQL operation.", .hint = "Reduce result size or concurrent load." },
        else => .{ .code = "XX000", .message = "The SQL operation could not be completed because of an internal error.", .hint = "Contact the operator with the request or transaction receipt; do not assume a failed mutation was rolled back." },
    };
}

/// Existing HTTP/pgwire schemas carry one message field. Fold safe guidance
/// into that field without adding a wire property or allocating on error paths.
pub fn message(err: anyerror, buffer: []u8) []const u8 {
    const value = describe(err);
    const hint = value.hint orelse return value.message;
    return std.fmt.bufPrint(buffer, "{s} {s}", .{ value.message, hint }) catch value.message;
}

test "SQL sequence diagnostics retain PostgreSQL identities and distinguish conflicts from uncertain outcomes" {
    for ([_]struct { err: anyerror, code: []const u8, retryable: bool = false }{
        .{ .err = error.SequenceNotFound, .code = "42P01" },
        .{ .err = error.InvalidSequenceDefinition, .code = "22023" },
        .{ .err = error.SqlTypeNotFound, .code = "42704" },
        .{ .err = error.SqlSequenceOwnershipScope, .code = "55000" },
        .{ .err = error.SequenceCatalogChanged, .code = "40001", .retryable = true },
        .{ .err = error.SequenceCounterChanged, .code = "40001", .retryable = true },
        .{ .err = error.MetadataMutationNotApplied, .code = "55P03", .retryable = true },
        .{ .err = error.SqlMutationOutcomeUnknown, .code = "40003" },
    }) |example| {
        const diagnostic = describe(example.err);
        try std.testing.expectEqualStrings(example.code, diagnostic.code);
        try std.testing.expectEqual(example.retryable, diagnostic.retryable);
    }
}

test "SQL view catalog diagnostics distinguish invalid replacement dependencies and corrupt metadata" {
    for ([_]anyerror{ error.SqlViewColumnRename, error.SqlViewColumnTypeChanged, error.SqlViewColumnDropped }) |err| {
        const diagnostic = describe(err);
        try std.testing.expectEqualStrings("42P16", diagnostic.code);
        try std.testing.expectEqual(false, diagnostic.retryable.?);
    }
    try std.testing.expectEqualStrings("2BP01", describe(error.SqlDependentObjectsExist).code);
    try std.testing.expectEqualStrings("XX001", describe(error.InvalidSqlViewRecord).code);
}

test "SQL graph readiness failures preserve retryable statement diagnostics" {
    for ([_]anyerror{ error.StorageOwnerAdmissionPending, error.CatalogRoutingSnapshotTimeout, error.MetadataLinearizableReadTimeout, error.TopologyChanged, error.DocIdentityNamespaceMismatch, error.StorageReadTemporarilyUnavailable, error.EnrichmentRetryInProgress, error.CypherSnapshotNotReady, error.CypherSnapshotRequired }) |err| {
        const result = describe(err);
        try std.testing.expectEqualStrings("53300", result.code);
        try std.testing.expectEqual(@as(u16, 503), result.httpStatus());
        try std.testing.expectEqual(@as(?bool, true), result.retryable);
    }
}

test "SQL diagnostics retain definite constraints conflicts and unknown outcomes" {
    try std.testing.expectEqual(@as(u16, 503), describe(error.SqlStatementReadUnavailable).httpStatus());
    try std.testing.expectEqual(@as(u16, 503), describe(error.FileBusy).httpStatus());
    for ([_]struct { err: anyerror, code: []const u8, retryable: ?bool }{
        .{ .err = error.UniqueConstraintViolation, .code = "23505", .retryable = false },
        .{ .err = error.ForeignKeyParentMissing, .code = "23503", .retryable = false },
        .{ .err = error.RelationalCheckViolation, .code = "23514", .retryable = false },
        .{ .err = error.SqlNotNullViolation, .code = "23502", .retryable = false },
        .{ .err = error.SqlPrimaryKeyNotNull, .code = "42P16", .retryable = false },
        .{ .err = error.PreparedReadSetChanged, .code = "40001", .retryable = true },
        .{ .err = error.RowPolicyCatalogChanged, .code = "40001", .retryable = true },
        .{ .err = error.RowPolicyDenied, .code = "42501", .retryable = false },
        .{ .err = error.RowPolicyAuthenticationRequired, .code = "42501", .retryable = false },
        .{ .err = error.FileBusy, .code = "55P03", .retryable = true },
        .{ .err = error.WouldBlock, .code = "55P03", .retryable = true },
        .{ .err = error.SqlStatementReadUnavailable, .code = "53300", .retryable = true },
        .{ .err = error.PrivacyStale, .code = "53300", .retryable = true },
        .{ .err = error.EnrichmentSourceChanged, .code = "53300", .retryable = true },
        .{ .err = error.ArtifactPublicationPending, .code = "53300", .retryable = true },
        .{ .err = error.ArtifactCatalogDrift, .code = "53300", .retryable = true },
        .{ .err = error.PrivacyPublicationPending, .code = "53300", .retryable = true },
        .{ .err = error.TableTopologyProtocolUpgradeRequired, .code = "53300", .retryable = true },
        .{ .err = error.CatalogOccupancyNotReady, .code = "53300", .retryable = true },
        .{ .err = error.ProgramLimitExceeded, .code = "54000", .retryable = null },
        .{ .err = error.SqlIndexAlreadyExists, .code = "42P07", .retryable = false },
        .{ .err = error.SqlConstraintAlreadyExists, .code = "42710", .retryable = false },
        .{ .err = error.SettingAuthorityUnavailable, .code = "53300", .retryable = false },
        .{ .err = error.SqlMutationOutcomeUnknown, .code = "40003", .retryable = false },
        .{ .err = error.RaftBatchWriteOutcomeUnknown, .code = "40003", .retryable = false },
        .{ .err = error.SqlConstraintOwnedIndex, .code = "2BP01", .retryable = false },
        .{ .err = error.QueryCanceled, .code = "57014", .retryable = null },
        .{ .err = error.RowPolicyUnsupported, .code = "0A000", .retryable = false },
        .{ .err = error.UnsupportedNativeIndexOwner, .code = "0A000", .retryable = false },
        .{ .err = error.SqlFeatureNotSupported, .code = "0A000", .retryable = false },
        .{ .err = error.SqlWrongAggregateKind, .code = "42809", .retryable = false },
        .{ .err = error.UndefinedSqlFunction, .code = "42883", .retryable = false },
    }) |case| {
        const value = describe(case.err);
        try std.testing.expectEqualStrings(case.code, value.code);
        try std.testing.expectEqual(case.retryable, value.retryable);
        try std.testing.expect(value.hint != null);
        try std.testing.expect(std.mem.indexOf(u8, value.message, @errorName(case.err)) == null);
    }
}

test "SQL graph owner admission failures retain retryable read diagnostics" {
    for ([_]anyerror{ error.ReadUnavailable, error.NotLeader, error.LeaderUnavailable, error.GroupLeaderUnavailable, error.ReadIndexTimeout }) |failure| {
        const diagnostic = describe(failure);
        try std.testing.expectEqualStrings("53300", diagnostic.code);
        try std.testing.expectEqual(@as(u16, 503), diagnostic.httpStatus());
        try std.testing.expectEqual(@as(?bool, true), diagnostic.retryable);
    }
    try std.testing.expectEqualStrings("42501", describe(error.Forbidden).code);
    try std.testing.expectEqualStrings("57014", describe(error.DeadlineExceeded).code);
    try std.testing.expectEqual(@as(?bool, false), describe(error.SqlMutationOutcomeUnknown).retryable);
}

test "SQL command admission preserves the session publication boundary" {
    for ([_]anyerror{ error.SessionWriteUnavailableBeforeProposal, error.SessionWriteNotLeaderBeforeProposal }) |failure| {
        const value = describe(commandAdmissionError(failure));
        try std.testing.expectEqualStrings("53300", value.code);
        try std.testing.expectEqual(@as(?bool, true), value.retryable);
    }
    for ([_]anyerror{ error.MetadataSnapshotUnavailable, error.MetadataSnapshotHeadMismatch }) |failure| {
        try std.testing.expectEqual(error.SqlStatementReadUnavailable, commandAdmissionError(failure));
        const value = describe(commandAdmissionError(failure));
        try std.testing.expectEqualStrings("53300", value.code);
        try std.testing.expectEqual(@as(?bool, true), value.retryable);
    }
    for ([_]anyerror{ error.SessionWriteOutcomeUnknown, error.MetadataMutationOutcomeUnknown }) |failure| {
        const uncertain = describe(commandAdmissionError(failure));
        try std.testing.expectEqualDeep(uncertain, describe(failure));
        try std.testing.expectEqual(error.SqlReconciliationRequired, notApplied(failure));
        try std.testing.expectEqualStrings("40003", uncertain.code);
        try std.testing.expectEqual(@as(?bool, false), uncertain.retryable);
    }
    try std.testing.expectEqual(error.Forbidden, commandAdmissionError(error.Forbidden));
}

test "SQL FK decoder upgrade is definite nonadmission not an ambiguous DDL outcome" {
    const upgrade = describe(error.TableTopologyProtocolUpgradeRequired);
    try std.testing.expectEqual(@as(u16, 503), upgrade.httpStatus());
    try std.testing.expect(std.mem.indexOf(u8, upgrade.hint.?, "No schema change was admitted") != null);
    const unknown = describe(error.SqlMutationOutcomeUnknown);
    try std.testing.expectEqual(@as(u16, 409), unknown.httpStatus());
    try std.testing.expectEqual(@as(?bool, false), unknown.retryable);
}

test "SQL typed parameter syntax errors are actionable client diagnostics" {
    try std.testing.expectEqualStrings("22P02", describe(error.InvalidSqlArrayShape).code);
    try std.testing.expectEqual(@as(u16, 400), describe(error.InvalidSqlArrayShape).httpStatus());
    try std.testing.expectEqualStrings("22P03", describe(error.InvalidSqlBinaryRepresentation).code);
}

test "SQL policy diagnostics distinguish denial epoch changes and unsupported mutations" {
    for ([_]anyerror{ error.RowPolicyDenied, error.RowPolicyAuthenticationRequired }) |err| {
        const value = describe(err);
        try std.testing.expectEqualStrings("42501", value.code);
        try std.testing.expectEqual(@as(?bool, false), value.retryable);
    }
    try std.testing.expectEqualStrings("40001", describe(error.RowPolicyCatalogChanged).code);
    try std.testing.expectEqual(@as(?bool, true), describe(error.RowPolicyCatalogChanged).retryable);
    try std.testing.expectEqualStrings("0A000", describe(error.RowPolicyMutationUnsupported).code);
    try std.testing.expectEqual(@as(?bool, false), describe(error.RowPolicyMutationUnsupported).retryable);
}

test "SQL diagnostics hide unrecognized implementation errors" {
    const value = describe(error.SecretStoragePathOrParameter);
    try std.testing.expectEqualStrings("XX000", value.code);
    try std.testing.expect(std.mem.indexOf(u8, value.message, "Secret") == null);
    try std.testing.expectEqual(@as(u16, 500), value.httpStatus());
    try std.testing.expectEqual(@as(u16, 409), describe(error.SqlMutationOutcomeUnknown).httpStatus());
}

test "durable SQL destination credential rejection is forbidden, not internal" {
    const value = describe(error.StoredDestinationAuthorizationRevoked);
    try std.testing.expectEqualStrings("42501", value.code);
    try std.testing.expectEqual(@as(u16, 403), value.httpStatus());
    try std.testing.expectEqual(@as(?bool, false), value.retryable);
    try std.testing.expect(std.mem.indexOf(u8, value.message, "StoredDestinationAuthorizationRevoked") == null);
}

test "SQL row evaluation classification preserves resource and control failures" {
    for ([_]anyerror{ error.SqlInvalidTextRepresentation, error.SqlDivisionByZero, error.SqlNumericOutOfRange, error.SqlTypeMismatch, error.SqlCardinalityViolation, error.SqlArraySubscriptError, error.SqlInvalidPowerArgument }) |err| try std.testing.expect(isRowEvaluationError(err));
    for ([_]anyerror{ error.OutOfMemory, error.QueryCanceled, error.DeadlineExceeded, error.SqlProgramLimitExceeded, error.ArtifactIntegrityMismatch, error.InvalidSqlBackendResponse }) |err| try std.testing.expect(!isRowEvaluationError(err));
}

test "SQL context-specific assignment window and conflict diagnostics preserve PostgreSQL identities" {
    try std.testing.expectEqualStrings("42601", describe(error.DuplicateSqlAssignment).code);
    try std.testing.expectEqualStrings("42701", describe(error.DuplicateSqlColumn).code);
    try std.testing.expectEqualStrings("42P20", describe(error.SqlWindowingError).code);
    try std.testing.expectEqualStrings("42804", describe(error.SqlSetTypeMismatch).code);
    try std.testing.expectEqualStrings("42846", describe(error.SqlCannotCoerce).code);
    try std.testing.expectEqualStrings("42601", describe(error.SqlSetColumnCountMismatch).code);
    const conflict = describe(error.SqlConflictCardinalityViolation);
    try std.testing.expectEqualStrings("21000", conflict.code);
    try std.testing.expect(std.mem.indexOf(u8, conflict.message, "ON CONFLICT") != null);
    try std.testing.expectEqual(@as(?bool, false), conflict.retryable);
    try std.testing.expect(!isRowEvaluationError(error.SqlWindowingError));
    try std.testing.expect(isRowEvaluationError(error.SqlConflictCardinalityViolation));
}

test "SQL decision evidence failures are nonretryable client diagnostics" {
    const cases = [_]struct { err: anyerror, code: []const u8 }{
        .{ .err = error.InvalidInferenceMedia, .code = "22023" },
        .{ .err = error.ConstrainedInputTooLarge, .code = "54000" },
    };
    for (cases) |case| {
        const diagnostic = describe(case.err);
        try std.testing.expectEqualStrings(case.code, diagnostic.code);
        try std.testing.expectEqual(@as(u16, 400), diagnostic.httpStatus());
        try std.testing.expectEqual(@as(?bool, false), diagnostic.retryable);
        try std.testing.expect(std.mem.indexOf(u8, diagnostic.message, @errorName(case.err)) == null);
    }
    try std.testing.expectEqualStrings("38000", describe(error.InvalidDecisionOutput).code);
    try std.testing.expectEqual(@as(u16, 502), describe(error.InvalidDecisionOutput).httpStatus());
}

test "SQL FK validity guard is explicit unsupported work without replay permission" {
    const diagnostic = describe(error.ForeignKeyValidationRequired);
    try std.testing.expectEqualStrings("0A000", diagnostic.code);
    try std.testing.expectEqual(@as(u16, 501), diagnostic.httpStatus());
    try std.testing.expectEqual(@as(?bool, false), diagnostic.retryable);
}

test "SQL relation population delivery limits retain a controlled PostgreSQL work-limit diagnostic" {
    try std.testing.expectEqualStrings("54000", describe(error.RelationPopulationPageTooLarge).code);
    try std.testing.expect(!isRowEvaluationError(error.RelationPopulationPageTooLarge));
}

test "SQL privileges diagnostics preserve PostgreSQL authorization SQLSTATEs" {
    for ([_]struct { failure: anyerror, code: []const u8 }{
        .{ .failure = error.SqlRoleNotFound, .code = "42704" },
        .{ .failure = error.SqlDuplicateRole, .code = "42710" },
        .{ .failure = error.SqlReservedRoleName, .code = "42939" },
        .{ .failure = error.SqlDependentRole, .code = "2BP01" },
        .{ .failure = error.SqlDependentGrant, .code = "2BP01" },
        .{ .failure = error.SqlRoleMembershipCycle, .code = "0LP01" },
    }) |example| {
        const diagnostic = describe(example.failure);
        try std.testing.expectEqualStrings(example.code, diagnostic.code);
        try std.testing.expect(!diagnostic.retryable.?);
    }
}

test "SQL routing publication lag is a bounded retryable read diagnostic" {
    for ([_]anyerror{ error.CatalogRoutingUnavailable, error.CatalogRoutingSnapshotTimeout }) |err| {
        const diagnostic = describe(err);
        try std.testing.expectEqualStrings("53300", diagnostic.code);
        try std.testing.expectEqual(@as(?bool, true), diagnostic.retryable);
    }
}
