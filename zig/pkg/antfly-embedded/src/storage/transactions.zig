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

//! MVCC transaction manager with optimistic concurrency control.
//!
//! Matches Go antfly's db.go transaction system:
//!   - Write intents stored at `\x00\x00__txn_intents__:<txnID>:<key>`
//!   - Transaction records at `\x00\x00__txn_records__:<txnID>`
//!   - Version predicates for conflict detection
//!   - Commit resolves intents → real keys; abort deletes intents

const std = @import("std");
const Allocator = std.mem.Allocator;
const backend_erased = @import("backend_erased.zig");
const backend_scan = @import("backend_scan.zig");
const docstore = @import("docstore.zig");
const DocStore = docstore.DocStore;
const internal_keys = @import("internal_keys.zig");
const range_protection = @import("range_protection.zig");
const lsm_backend = @import("lsm_backend.zig");
const mem_backend = @import("mem_backend.zig");
const platform_time = @import("antfly_platform").time;
const build_options = @import("build_options");
const tracing = @import("../tracing/antfly_trace_writer.zig");
const stderr_writer = @import("../tracing/stderr_writer.zig");
const ttl = @import("ttl.zig");
const retained_effects = @import("retained_effects.zig");

// ============================================================================
// Key prefixes
// ============================================================================

const intents_prefix = "\x00\x00__txn_intents__:";
// Key-oriented companion index for O(1) conflict checks on ordinary writes.
// The value is the owning transaction ID. It is installed and removed in the
// same backend batch as the corresponding intent, so the DB apply mutex makes
// lock acquisition and ordinary batch admission linearizable.
const intent_locks_prefix = "\x00\x00__txn_intent_locks__:";
// Pending transactions retain their exact user keys so collection and
// resolution use point probes instead of cloning the whole mutable memtable.
// Resolution deletes this sidecar atomically with the intents; terminal
// history uses TxnRecord.intents_resolved instead.
const intent_keys_prefix = "\x00\x00__txn_intent_keys__:";
const intent_members_prefix = "\x00\x00__txn_intent_members__:";
const intent_admission_prefix = "\x00\x00__txn_intent_admission__:";
const IntentAdmission = struct {
    count: u64 = 0,
    bytes: u64 = 0,
    retained_bytes: u64 = 0,
    retained_keys: u64 = 0,
    retention_tracked: bool = true,

    fn reservation(self: @This()) u64 {
        if (!self.retention_tracked or self.retained_keys == 0) return 0;
        if (self.retained_keys > retained_effects.max_keys) return @max(self.retained_bytes +| 48, retained_effects.max_frame_bytes + 1);
        return self.retained_bytes +| 48;
    }
};
const IntentCost = struct { bytes: u64, retained: u64, retained_keys: u64 = 0 };
// Read dependencies that are not also writes need durable shared guards.
// A predicate check alone is not a prepare vote: another transaction could
// delete its parent row after the check but before the coordinator commits.
// Readers share key-oriented entries, while the transaction-oriented members
// make resolution proportional to its own read set (never all readers).
const read_guards_prefix = "\x00\x00__txn_read_guards__:";
const read_members_prefix = "\x00\x00__txn_read_members__:";
const read_admission_prefix = "\x00\x00__txn_read_admission__:";
const read_guard_count_key = "\x00\x00__txn_read_guard_count";
pub const max_read_guards_per_transaction = 65_536;
// Durable epoch leases. A prepare vote and its schema identity are one atomic
// mutation; resolution retires both. Historical immutable schemas remain
// usable after a new active epoch is published and after participant restart.
const schema_leases_prefix = "\x00\x00__txn_schema_leases__:";
const records_prefix = "\x00\x00__txn_records__:";
const participants_prefix = "\x00\x00__txn_participants__:";
const participant_index_prefix = "\x00\x00__txn_participant_index_v1__:";
const resolved_index_prefix = "\x00\x00__txn_resolved_index_v1__:";
const resolved_participants_prefix = "\x00\x00__txn_resolved_participants__:";
const hot_standby_batch_outbox_prefix = "\x00\x00__txn_ha_batch_outbox__:";
const hot_standby_replay_outbox_prefix = "\x00\x00__txn_ha_replay_outbox__:";

// ============================================================================
// Types
// ============================================================================

pub const TxnId = [16]u8;

pub const TxnStatus = enum(u8) {
    pending = 0,
    committed = 1,
    aborted = 2,
};

pub const WriteIntent = struct {
    key: []const u8,
    value: ?[]const u8, // null for deletes
    /// Borrowed logical typing metadata; must be consumed by canonical AROW
    /// preparation before the journal boundary, never silently discarded.
    json_null_fields: []const []const u8 = &.{},
    /// Schema-bound canonical AROW produced before voting prepared. The API
    /// sidecar retains only API-only special fields needed by commit effects.
    prepared_row: ?[]const u8 = null,
    /// Native preparation overwrites these bounds from the pinned vector
    /// catalog; public caller estimates are never used as admission authority.
    retained_artifact_bytes: u64 = 0,
    retained_artifact_keys: u64 = 0,
};

pub const IntentValue = struct {
    value: ?[]const u8,
    prepared_row: ?[]const u8 = null,

    pub fn decode(bytes: []const u8) !IntentValue {
        if (bytes.len == 0) return error.InvalidTxnRecord;
        return switch (bytes[0]) {
            0 => .{ .value = bytes[1..] },
            1 => if (bytes.len == 1) .{ .value = null } else error.InvalidTxnRecord,
            2 => blk: {
                if (bytes.len < 5) return error.InvalidTxnRecord;
                const length = std.mem.readInt(u32, bytes[1..5], .little);
                if (length > bytes.len - 5 or length == bytes.len - 5) return error.InvalidTxnRecord;
                break :blk .{ .value = bytes[5..][0..length], .prepared_row = bytes[5 + length ..] };
            },
            else => error.InvalidTxnRecord,
        };
    }
};

/// Admission counts retained input/AROW bytes and per-row commit metadata.
/// Transient parsing and preparation allocations are independently charged by
/// the preparation allocator, rather than multiplying payload bytes by a DOM
/// worst case. Limits apply across prepares; replacing a key releases credits.
pub fn intentAdmissionBytes(intent: WriteIntent) !u64 {
    var payload: u64 = (if (intent.value) |value| value.len else 0) +
        (if (intent.prepared_row) |row| row.len else 0);
    for (intent.json_null_fields) |field| payload = std.math.add(u64, payload, field.len + @sizeOf([]const u8)) catch return error.TransactionTooLarge;
    const bytes = payload;
    const keys = std.math.mul(u64, intent.key.len, 16) catch return error.TransactionTooLarge;
    return std.math.add(u64, bytes, std.math.add(u64, keys, 4096) catch return error.TransactionTooLarge) catch error.TransactionTooLarge;
}

/// REF3 contains final primary effects/timestamps and integrity records, not
/// derived index/vector writes. AROW metadata replacement preserves length.
/// Document numbers retain their exact source spelling. Only special-field
/// stripping serializes JSON; count its exact output with a bounded writer.
fn isRawMetadataIntentKey(key: []const u8) bool {
    return range_protection.counterBucket(key) != null or
        range_protection.indexCounterDigest(key) != null or
        std.mem.startsWith(u8, key, "\x00\x00__metadata__:relational_integrity:") or
        std.mem.eql(u8, key, "\x00\x00__metadata__:relational_integrity_activation") or
        std.mem.eql(u8, key, "\x00\x00__metadata__:relational_integrity_retirement") or
        std.mem.eql(u8, key, "\x00\x00__metadata__:relational_integrity_generation_retirement") or
        std.mem.eql(u8, key, "\x00\x00__metadata__:restore_staging_owner") or
        @import("db/relational_index_maintenance_contract.zig").isControlKey(key);
}

fn isRawMetadataPredicateKey(key: []const u8) bool {
    return isRawMetadataIntentKey(key) or
        std.mem.eql(u8, key, @import("db/relational_index_catalog.zig").head_key) or
        (key.len == @import("db/relational_index_jobs.zig").progress_prefix.len + range_protection.index_id_bytes and
            std.mem.startsWith(u8, key, @import("db/relational_index_jobs.zig").progress_prefix));
}

fn retainedIntentBytes(alloc: Allocator, intent: WriteIntent) !u64 {
    if (@import("db/relational_integrity_contract.zig").isKey(intent.key)) {
        _ = try @import("db/relational_integrity_contract.zig").parseKey(intent.key);
        return std.math.add(u64, 16 + intent.key.len, if (intent.value) |value| value.len else 0) catch error.TransactionTooLarge;
    }
    if (isRawMetadataIntentKey(intent.key)) return 0;
    var payload: u64 = if (intent.prepared_row) |row| row.len else if (intent.value) |value| value.len else 0;
    if (intent.prepared_row == null) if (intent.value) |value| {
        // No escaped property name and no special spelling means the mapper
        // borrows original bytes; do not parse or allocate on that common path.
        if (std.mem.indexOf(u8, value, "_edges") != null or std.mem.indexOf(u8, value, "_embeddings") != null or std.mem.indexOfScalar(u8, value, '\\') != null) {
            var parsed = std.json.parseFromSlice(std.json.Value, alloc, value, .{ .parse_numbers = false }) catch |err| switch (err) {
                error.OutOfMemory => return err,
                else => return error.InvalidTxnRecord,
            };
            defer parsed.deinit();
            if (parsed.value == .object) {
                var buffer: [1024]u8 = undefined;
                var counter = std.Io.Writer.Discarding.init(&buffer);
                try std.json.Stringify.value(parsed.value, .{}, &counter.writer);
                // Native DB removes special/vector fields, while the generic
                // transaction manager can preserve raw document bytes. Cover
                // both authorities; removing fields never grows this encoding.
                payload = @max(payload, counter.fullCount());
            }
        }
    };
    const primary = std.math.add(u64, 16 + 2 + internal_keys.encodedComponentLen(intent.key), payload) catch return error.TransactionTooLarge;
    return std.math.add(u64, primary, intent.retained_artifact_bytes) catch error.TransactionTooLarge;
}

fn retainedIntentBytesForLanguage(alloc: Allocator, intent: WriteIntent, sources: bool) !u64 {
    const bytes = try retainedIntentBytes(alloc, intent);
    // A live document may acquire a signed TTL source at resolution. Reserve
    // the full source slot before voting yes; deletes and relational rows do
    // not encode this slot. The retained language cannot change with intents.
    if (sources and bytes != 0 and intent.value != null and intent.prepared_row == null and
        !@import("db/relational_integrity_contract.zig").isKey(intent.key))
        return std.math.add(u64, bytes, 16) catch error.TransactionTooLarge;
    return bytes;
}

fn retainedIntentKeys(intent: WriteIntent, retained: u64) !u64 {
    if (retained == 0) return 0;
    return std.math.add(u64, 1, intent.retained_artifact_keys) catch error.TransactionTooLarge;
}

fn appendOwnedBytes(alloc: Allocator, list: *std.ArrayListUnmanaged([]u8), bytes: []u8) !void {
    errdefer alloc.free(bytes);
    try list.append(alloc, bytes);
}

pub const OwnedIntentMutation = struct {
    key: []u8,
    value: ?[]u8,

    pub fn deinit(self: *@This(), alloc: Allocator) void {
        alloc.free(self.key);
        if (self.value) |value| alloc.free(value);
        self.* = undefined;
    }
};

pub const VersionPredicate = struct {
    key: []const u8,
    expected_version: u64 = 0, // 0 = key must not exist
    expected_content_digest: ?[32]u8 = null,
    /// A server-authored INSERT identity constraint, rather than an observed read.
    unique_absence: bool = false,
    /// Internal integrity records are raw metadata, not timestamped primary
    /// rows. Their CAS compares complete bytes and retains the same shared
    /// dependency guard as a document predicate. NULL means absent, not empty.
    comparison: enum { document_version, exact_value } = .document_version,
    expected_value: ?[]const u8 = null,
    // Successful prepare retains this dependency through terminal resolution.
    // A predicate on a write key uses that write's exclusive intent instead.
};

fn validReadMember(bytes: []const u8) bool {
    return bytes.len == 8 or (bytes.len == 33 and (bytes[0] == 2 or bytes[0] == 3 or bytes[0] == 4));
}

fn readPredicateIdentity(predicate: VersionPredicate, out: *[33]u8) []const u8 {
    switch (predicate.comparison) {
        .document_version => {
            if (predicate.expected_content_digest) |digest| {
                var version: [8]u8 = undefined;
                std.mem.writeInt(u64, &version, predicate.expected_version, .little);
                var hash = std.crypto.hash.sha2.Sha256.init(.{});
                hash.update(&version);
                hash.update(&digest);
                out[0] = 4;
                hash.final(out[1..33]);
                return out;
            }
            std.mem.writeInt(u64, out[0..8], predicate.expected_version, .little);
            return out[0..8];
        },
        .exact_value => {
            out[0] = if (predicate.expected_value != null) 3 else 2;
            std.crypto.hash.Blake3.hash(predicate.expected_value orelse "", out[1..33], .{});
            return out;
        },
    }
}

pub const TxnError = error{
    VersionConflict,
    IntentConflict,
    DecisionConflict,
    TxnNotFound,
    InvalidTxnRecord,
};

pub const RecoveryStats = struct {
    scanned_records: u64 = 0,
    auto_aborted: u64 = 0,
    resolved_finalized: u64 = 0,
    cleaned_records: u64 = 0,
    kept_recent_pending: u64 = 0,
    deferred_unresolved: u64 = 0,
};

pub const RecoveryOptions = struct {
    /// Distributed decisions must be replicated by their coordinator. DB-local
    /// maintenance disables this and asks the coordinator callback to propose
    /// the decision through data Raft instead.
    presume_abort_distributed: bool = true,
    /// Retained terminal decisions (transaction sessions/idempotency keys)
    /// use this older cutoff instead of the ordinary recovery cutoff.
    retained_cutoff_timestamp: ?u64 = null,
};

pub const RecoveryOwner = range_visibility.Owner;

/// Fixed-size scan evidence. A null logical timestamp inside a decision
/// means a terminal abort. Only the legacy tag permits version-only RPCs.
pub const TimelineRecovery = union(enum) {
    legacy,
    pending: ?struct { owner: RecoveryOwner, roster: [32]u8 },
    participant,
    invalid,
    decision: struct {
        owner: RecoveryOwner,
        logical: ?VisibilityTime,
        roster: [32]u8,
    },

    fn rosterHash(txn: anytype, id: TxnId) ![32]u8 {
        var digest: [32]u8 = undefined;
        std.crypto.hash.Blake3.hash(try txn.get(&makeSidecarKey(participants_prefix, id)), &digest, .{});
        return digest;
    }

    fn capture(txn: anytype, owner: RecoveryOwner, id: TxnId, record: TxnRecord) !TimelineRecovery {
        const outcome = try range_visibility.outcome(txn, id);
        if (record.status == .pending) {
            if (outcome != null) return .invalid;
            if (!record.coordinator_known or !record.coordinator or !record.prepared_known)
                return .{ .pending = null };
            return .{ .pending = .{ .owner = owner, .roster = try rosterHash(txn, id) } };
        }
        const evidence = outcome orelse return .invalid;
        if ((record.status == .committed) != (evidence.commit != null) or !record.coordinator_known or
            !record.intents_resolved_known or !record.intents_resolved) return .invalid;
        if (!record.coordinator) return .participant;
        return .{ .decision = .{ .owner = owner, .logical = evidence.commit, .roster = try rosterHash(txn, id) } };
    }
};

pub const TxnSummary = struct {
    timeline_recovery: TimelineRecovery = .legacy,
    txn_id: TxnId,
    status: TxnStatus,
    begin_timestamp: u64,
    commit_version: u64,
    created_at: u64,
    finalized_at: u64,
    prepared: bool,
    prepared_known: bool,
    coordinator: bool,
    coordinator_known: bool,
    retain_terminal: bool = false,
    intents_resolved: bool = false,
    intents_resolved_known: bool = false,
};

pub const TxnSummaryPage = struct {
    items: []TxnSummary,
    next_after: ?TxnId,
};

const visibility_receipts = @import("db/apply_receipts.zig");
const range_visibility = visibility_receipts.visibility;
const VisibilityTime = @import("statement_timeline.zig").Time;
pub const TimelineVote = struct {
    id: TxnId,
    participant: []const u8,
    at: VisibilityTime,
};

// Coordinator is participant zero. Bind every vote to the durable BEGIN
// roster, checking uniqueness without sorting or changing its identity.
fn coordinatorTime(alloc: Allocator, id: TxnId, roster: []const []const u8, votes: []const TimelineVote) !VisibilityTime {
    if (roster.len == 0 or votes.len != roster.len) return error.IncompletePrepare;
    var seen: std.StringHashMapUnmanaged(void) = .empty;
    defer seen.deinit(alloc);
    const times = try alloc.alloc(VisibilityTime, votes.len);
    defer alloc.free(times);
    for (roster, votes, times) |participant, vote, *at| {
        if (participant.len == 0 or !std.meta.eql(id, vote.id) or !std.mem.eql(u8, participant, vote.participant) or
            (try seen.getOrPut(alloc, participant)).found_existing) return error.InvalidVote;
        at.* = vote.at;
    }
    return @import("statement_timeline.zig").decision(roster.len, times);
}

// A follower can finish COMPLETE and be collected before the coordinator
// reads the reply. Keep a compact, transaction-addressed receipt outside
// the mutable records and ACK indexes. It never authorizes a new decision.
const retirement_prefix = "\x00\x00__txn_timeline_retired_v1__:";

const Retirement = struct {
    fn digest(id: TxnId, bytes: []const u8) [32]u8 {
        var h = std.crypto.hash.Blake3.init(.{});
        h.update(&id);
        h.update(bytes);
        var out: [32]u8 = undefined;
        h.final(&out);
        return out;
    }

    fn encode(alloc: Allocator, read: anytype, id: TxnId) !?[]u8 {
        const outcome = try range_visibility.outcome(read, id) orelse return null;
        const ordinal = outcome.ordinal orelse return null;
        if (ordinal == 0) return null;
        const owner = try range_visibility.recoveryOwner(read) orelse return error.MissingTimelineBaseline;
        const names = try decodeParticipantList(alloc, try read.get(&makeSidecarKey(participants_prefix, id)));
        defer freeParticipantList(alloc, names);
        if (ordinal >= names.len) return error.InvalidTimelineDecision;
        const state = try ParticipantState.read(alloc, read, owner, id, names[ordinal]);
        defer state.deinit(alloc);
        if (!state.retired) return error.IncompleteDelivery;
        const roster = try encodeParticipantList(alloc, state.members);
        defer alloc.free(roster);
        const buf = try alloc.alloc(u8, 92 + roster.len);
        @memcpy(buf[32..48], &owner.lineage);
        @memcpy(buf[48..64], &owner.incarnation);
        std.mem.writeInt(u64, buf[64..72], state.timestamp, .big);
        std.mem.writeInt(u128, buf[72..88], if (state.logical) |at| @backingInt(at) else 0, .big);
        std.mem.writeInt(u32, buf[88..92], ordinal, .big);
        @memcpy(buf[92..], roster);
        buf[0..32].* = digest(id, buf[32..]);
        return buf;
    }

    fn readback(alloc: Allocator, read: anytype, owner: RecoveryOwner, id: TxnId, destination: []const u8) !ParticipantState {
        const buf = read.get(&makeSidecarKey(retirement_prefix, id)) catch |err| switch (err) {
            error.NotFound => return error.TxnNotFound,
            else => return err,
        };
        if (buf.len < 96 or !std.meta.eql(buf[0..32].*, digest(id, buf[32..])) or
            std.mem.readInt(u32, buf[92..96], .little) > 64) return error.InvalidTimelineRecord;
        if (!std.meta.eql(buf[32..48].*, owner.lineage) or !std.meta.eql(buf[48..64].*, owner.incarnation))
            return error.InvalidTimelineOwner;
        const timestamp = std.mem.readInt(u64, buf[64..72], .big);
        const logical = std.mem.readInt(u128, buf[72..88], .big);
        const ordinal = std.mem.readInt(u32, buf[88..92], .big);
        if (timestamp == 0 or logical == std.math.maxInt(u128) or ordinal == 0) return error.InvalidTimelineRecord;
        const names = try decodeParticipantList(alloc, buf[92..]);
        errdefer freeParticipantList(alloc, names);
        if (ordinal >= names.len or !std.mem.eql(u8, names[ordinal], destination)) return error.InvalidTimelineOwner;
        return .{
            .phase = if (logical == 0) .aborted else .committed,
            .ordinal = ordinal,
            .members = names,
            .logical = if (logical == 0) null else @fromBackingInt(logical),
            .timestamp = timestamp,
            .certified = false,
            .retired = true,
        };
    }
};

/// The ordered owner holds its apply fence. Only a re-read of the
/// authenticated, fully retired coordinator can authorize forgetting a
/// follower receipt. This command runs after the retry admission cut.
/// Neither a missing coordinator nor the initial delivery seal suffices.
pub fn reclaimTimelineRetirement(store: *DocStore, entry: range_visibility.Entry, destination: []const u8, authority: RecoveryOwner, decision: CoordinatorDecision, retry_cut: u64) !void {
    if (!decision.certified or !decision.retired or decision.resolutionTimestamp() >= retry_cut) return error.IncompleteDelivery;
    const ordinal = try decision.recipientOrdinal(authority, destination, entry.owner.lineage);
    var metadata: range_visibility.MetadataReceipt = .{};
    const writes = try metadata.prepare(store, .{ .term = entry.term, .index = entry.index }) orelse return;
    {
        var txn = try store.beginReadTxn();
        defer txn.abort();
        const owner = try range_visibility.recoveryOwner(&txn) orelse return error.MissingTimelineBaseline;
        if (!std.meta.eql(owner, entry.owner)) return error.InvalidTimelineOwner;
        const marker = try visibility_receipts.readOrderedApplyReceiptTxn(&txn) orelse return error.InvalidTimelinePosition;
        if (marker.index != entry.predecessor) return error.InvalidTimelinePosition;
        const state = try Retirement.readback(store.alloc, &txn, owner, decision.id, destination);
        defer state.deinit(store.alloc);
        if (state.ordinal != ordinal or !participantListsEqual(state.members, decision.participants) or
            state.logical != decision.logical or state.timestamp != decision.resolutionTimestamp())
            return error.InvalidTimelineDecision;
    }
    try store.putBatch(writes, &.{&makeSidecarKey(retirement_prefix, decision.id)});
}

/// A single primary read supplies identity, enlistment and either the
/// reservation or the terminal decision. No probe followed by a second
/// read of the now potentially different transaction.
pub const ParticipantState = struct {
    phase: enum { begun, prepared, committed, aborted },
    ordinal: u32,
    members: [][]u8,
    logical: ?VisibilityTime,
    timestamp: u64,
    created_at: u64 = 0,
    certified: bool,
    retired: bool = false,

    pub fn deinit(self: ParticipantState, alloc: Allocator) void {
        freeParticipantList(alloc, self.members);
    }

    pub fn read(alloc: Allocator, txn: anytype, owner: RecoveryOwner, id: TxnId, destination: []const u8) !ParticipantState {
        const held = try range_visibility.recoveryOwner(txn) orelse return error.MissingTimelineBaseline;
        if (!std.meta.eql(held, owner)) return error.InvalidTimelineOwner;
        const record = try decodeRecord(txn.get(&makeRecordKey(id)) catch |err| switch (err) {
            error.NotFound => return Retirement.readback(alloc, txn, owner, id, destination),
            else => return err,
        });
        if (!record.coordinator_known or !record.prepared_known) return error.InvalidTimelineDecision;
        const members = try decodeParticipantList(alloc, try txn.get(&makeSidecarKey(participants_prefix, id)));
        errdefer freeParticipantList(alloc, members);
        if (members.len == 0 or members.len > 64) return error.InvalidTimelineDecision;
        var ordinal: ?u32 = null;
        for (members, 0..) |member, i| {
            if (member.len == 0) return error.InvalidTimelineDecision;
            for (members[0..i]) |prior| if (std.mem.eql(u8, prior, member)) return error.InvalidTimelineDecision;
            if (std.mem.eql(u8, member, destination)) ordinal = @intCast(i);
        }
        const index = ordinal orelse return error.InvalidTimelineVote;
        if (record.coordinator != (index == 0)) return error.InvalidTimelineVote;
        var result = ParticipantState{ .phase = .begun, .ordinal = index, .members = members, .logical = null, .timestamp = record.begin_timestamp, .certified = false };
        const evidence = try range_visibility.outcome(txn, id);
        if (record.status == .pending) {
            if (evidence != null) return error.InvalidTimelineDecision;
            result.created_at = record.created_at;
            if (record.prepared) {
                const vote = try range_visibility.readReservation(txn, id);
                if (vote.ordinal != index) return error.InvalidTimelineVote;
                result.phase = .prepared;
                result.logical = vote.at;
            } else if (txn.get(&range_visibility.intentKey(id))) |_| return error.InvalidTimelineVote else |err| if (err != error.NotFound) return err;
        } else {
            const decision = evidence orelse return error.MissingTimelineDecision;
            if (decision.ordinal != index or !record.intents_resolved_known or !record.intents_resolved or
                (record.status == .committed) != (decision.commit != null) or record.finalized_at == 0 or
                (record.status == .committed and record.commit_version != record.finalized_at)) return error.InvalidTimelineDecision;
            result.phase = if (record.status == .committed) .committed else .aborted;
            result.logical = decision.commit;
            result.timestamp = record.finalized_at;
            result.certified = decision.certified;
            // Read the resolution index in the very same primary view. A
            // terminal decision alone does not authorize coordinator GC.
            const resolved = try resolvedParticipantsInRead(alloc, txn, id);
            defer freeParticipantList(alloc, resolved);
            for (resolved) |name| {
                for (members) |member| {
                    if (std.mem.eql(u8, name, member)) break;
                } else return error.InvalidTimelineDecision;
            }
            result.retired = resolved.len == members.len;
            if (result.retired and index == 0 and !result.certified) return error.InvalidTimelineDecision;
        }
        return result;
    }
};

pub const CoordinatorDecision = struct {
    certified: bool = false,
    retired: bool = false,
    owner: RecoveryOwner,
    id: TxnId,
    status: TxnStatus,
    version: u64,
    finalized_at: u64,
    logical: ?VisibilityTime,
    participants: [][]u8,

    // Aborts have no commit version. Reuse the durable finalization
    // timestamp on every delivery, including after coordinator restart.
    pub fn resolutionTimestamp(self: CoordinatorDecision) u64 {
        return if (self.status == .committed) self.version else self.finalized_at;
    }

    /// Construct a borrowed delivery only from a reread coordinator
    /// outcome. The destination comes from the receiving owner's route.
    /// Transport still authenticates the coordinator and the range.
    pub fn recipientOrdinal(self: CoordinatorDecision, authority: RecoveryOwner, destination: []const u8, lineage: @FieldType(RecoveryOwner, "lineage")) !u32 {
        if (!std.meta.eql(self.owner, authority) or !std.meta.eql(authority.lineage, lineage))
            return error.InvalidTimelineOwner;
        if (destination.len == 0 or self.participants.len < 2 or self.participants.len > 64 or
            self.resolutionTimestamp() == 0 or self.status == .pending or (self.status == .committed) != (self.logical != null))
            return error.InvalidTimelineDecision;
        var ordinal: ?u32 = null;
        for (self.participants, 0..) |member, i| {
            if (member.len == 0) return error.InvalidTimelineDecision;
            for (self.participants[0..i]) |previous| if (std.mem.eql(u8, previous, member))
                return error.InvalidTimelineDecision;
            if (std.mem.eql(u8, member, destination)) ordinal = @intCast(i);
        }
        const index = ordinal orelse return error.InvalidTimelineDecision;
        if (index == 0) return error.InvalidTimelineDecision;
        return index;
    }

    pub fn delivery(self: CoordinatorDecision, authority: RecoveryOwner, destination: []const u8, entry: range_visibility.Entry) !TimelineDecision {
        const index = try self.recipientOrdinal(authority, destination, entry.owner.lineage);
        return .{
            .entry = entry,
            .commit = self.logical,
            .route = .{ .roster = self.participants, .ordinal = index },
        };
    }

    pub fn deinit(self: CoordinatorDecision, alloc: Allocator) void {
        freeParticipantList(alloc, self.participants);
    }

    // Recovery consumes one authority root, including the exact BEGIN
    // order. No cached votes or coordinator memory are necessary.
    pub fn read(alloc: Allocator, txn: anytype, id: TxnId) !CoordinatorDecision {
        const record = try decodeRecord(try txn.get(&makeRecordKey(id)));
        if (!record.coordinator_known or !record.coordinator or record.status == .pending or
            !record.intents_resolved_known or !record.intents_resolved) return error.InvalidTimelineDecision;
        const evidence = (try range_visibility.outcome(txn, id)) orelse return error.MissingTimelineDecision;
        if ((record.status == .committed) != (evidence.commit != null)) return error.InvalidTimelineDecision;
        const members = try decodeParticipantList(alloc, try txn.get(&makeSidecarKey(participants_prefix, id)));
        errdefer freeParticipantList(alloc, members);
        if (members.len == 0) return error.IncompletePrepare;
        const authority = try range_visibility.recoveryOwner(txn) orelse return error.MissingTimelineBaseline;
        const retired = if (evidence.certified) blk: {
            const local = try ParticipantState.read(alloc, txn, authority, id, members[0]);
            defer local.deinit(alloc);
            break :blk local.retired;
        } else false;
        return .{ .retired = retired, .certified = evidence.certified, .owner = authority, .id = id, .status = record.status, .version = record.commit_version, .finalized_at = record.finalized_at, .logical = evidence.commit, .participants = members };
    }
};

const TimelineEffect = struct {
    unstarted: bool = false,
    decision_route: ?DecisionRoute = null,
    prepare_roster: ?[]const []const u8 = null,
    votes: []const TimelineVote = &.{},
    entry: range_visibility.Entry,
    command: range_visibility.Command,

    fn stage(self: TimelineEffect, alloc: Allocator, batch: anytype, writes: []const docstore.KVPair, deletes: []const []const u8) !void {
        // Never allow an independently supplied receipt to overwrite this
        // decision. Duplicate entries are handled before entering phase two.
        for (writes) |pair| if (range_visibility.reserved(pair.key)) return error.InvalidTimelineRecord;
        for (deletes) |key| if (range_visibility.reserved(key)) return error.InvalidTimelineRecord;
        const id = switch (self.command) {
            .prepare => |v| v.id,
            .resolve => |v| v.id,
            .abort_unprepared => |aborted| aborted.id,
            .confirm => |v| v.id,
            else => return error.InvalidTimelineRecord,
        };
        const roster_key = makeSidecarKey(participants_prefix, id);
        for (writes) |pair| if (std.mem.eql(u8, pair.key, &roster_key)) return error.InvalidTimelineRecord;
        for (deletes) |key| if (std.mem.eql(u8, key, &roster_key)) return error.InvalidTimelineRecord;
        if (self.unstarted) {
            const route = self.decision_route orelse return error.InvalidTimelineDecision;
            if (self.command != .abort_unprepared or route.ordinal == 0 or route.ordinal >= route.roster.len or
                route.roster.len > 64 or self.command.abort_unprepared.ordinal != route.ordinal)
                return error.InvalidTimelineDecision;
            for (route.roster, 0..) |member, i| {
                if (member.len == 0) return error.InvalidTimelineDecision;
                for (route.roster[0..i]) |prior| if (std.mem.eql(u8, prior, member)) return error.InvalidTimelineDecision;
            }
            inline for (.{ records_prefix, participants_prefix, resolved_participants_prefix, participant_index_prefix, resolved_index_prefix, schema_leases_prefix, intent_keys_prefix, intent_admission_prefix, read_admission_prefix }) |prefix| {
                if (batch.get(&makeSidecarKey(prefix, id))) |_| return error.InvalidTimelineDecision else |err| if (err != error.NotFound) return err;
            }
            const members = try encodeParticipantList(alloc, route.roster);
            defer alloc.free(members);
            try batch.put(&roster_key, members);
        } else if (self.decision_route) |route| try route.verify(alloc, batch, id, self.command == .resolve);
        if (self.command == .prepare) {
            if (self.command.prepare.ordinal) |index| {
                const record = try decodeRecord(try batch.get(&makeRecordKey(id)));
                const roster = try decodeParticipantList(alloc, try batch.get(&roster_key));
                defer freeParticipantList(alloc, roster);
                if (self.prepare_roster) |expected| {
                    if (!participantListsEqual(roster, expected)) return error.InvalidTimelineVote;
                }
                if (index >= roster.len or roster[index].len == 0 or !record.coordinator_known or
                    record.coordinator != (index == 0)) return error.InvalidTimelineVote;
            }
        }
        if (self.command == .resolve and self.command.resolve.commit != null) {
            const record = try decodeRecord(try batch.get(&makeRecordKey(id)));
            if (!record.coordinator_known) return error.InvalidTimelineRecord;
            if (record.coordinator) {
                const roster = try decodeParticipantList(alloc, try batch.get(&roster_key));
                defer freeParticipantList(alloc, roster);
                const chosen = try coordinatorTime(alloc, id, roster, self.votes);
                if (chosen != self.command.resolve.commit.? or self.votes[0].at != try range_visibility.reservation(batch, id))
                    return error.InvalidTimelineDecision;
            } else if (self.votes.len != 0) return error.InvalidVote;
        } else if (self.votes.len != 0) return error.InvalidVote;
        if (try visibility_receipts.stageVisibility(batch, self.entry, self.command) != .apply)
            return error.InvalidTimelinePosition;
    }
};

/// Validate terminal evidence even when the ordered marker already
/// covers this position. Reclaimed evidence cannot authorize a new ack.
pub fn verifyDecisionReplay(store: *DocStore, id: TxnId, version: u64, decision: TimelineDecision) !void {
    var read = try store.beginProbeTxn();
    defer read.abort();
    return verifyDecisionInRead(store.alloc, &read, id, version, decision);
}

fn verifyDecisionInRead(alloc: Allocator, read: anytype, id: TxnId, version: u64, decision: TimelineDecision) !void {
    const marker = try visibility_receipts.readOrderedApplyReceiptTxn(read) orelse return error.InvalidTimelinePosition;
    try range_visibility.verifyHead(read, decision.entry.owner, marker);
    const evidence = try range_visibility.outcome(read, id) orelse return error.MissingTimelineDecision;
    if (decision.route) |route| try route.verify(alloc, read, id, false);
    if (evidence.ordinal != decision.ordinal() or !std.meta.eql(evidence.commit, decision.commit)) return error.InvalidTimelineDecision;
    const record = try decodeRecord(try read.get(&makeRecordKey(id)));
    if (version == 0 or record.finalized_at != version or !record.intents_resolved_known or !record.intents_resolved or
        (if (decision.commit != null) record.status != .committed or record.commit_version != version else record.status != .aborted))
        return error.InvalidTimelineDecision;
}

/// The route derives the local ordinal from the authenticated destination,
/// never from a caller-supplied participant name. Match the complete BEGIN
/// list even on abort, confirmation, and a covered Raft receipt.
pub const DecisionRoute = struct {
    roster: []const []const u8,
    ordinal: u32,

    fn verify(self: DecisionRoute, alloc: Allocator, txn: anytype, id: TxnId, prepared: bool) !void {
        if (self.ordinal >= self.roster.len or self.roster[self.ordinal].len == 0)
            return error.InvalidTimelineDecision;
        const record = try decodeRecord(try txn.get(&makeRecordKey(id)));
        if (!record.coordinator_known or record.coordinator != (self.ordinal == 0))
            return error.InvalidTimelineDecision;
        const expected = try encodeParticipantList(alloc, self.roster);
        defer alloc.free(expected);
        if (!std.mem.eql(u8, expected, try txn.get(&makeSidecarKey(participants_prefix, id))))
            return error.InvalidTimelineDecision;
        if (prepared) {
            const vote = try range_visibility.readReservation(txn, id);
            if (vote.ordinal != self.ordinal) return error.InvalidTimelineDecision;
        } else if (try range_visibility.outcome(txn, id)) |terminal| {
            if (terminal.ordinal != self.ordinal) return error.InvalidTimelineDecision;
        }
    }
};

pub const TimelineDecision = struct {
    /// Only an authenticated participant delivery may fence an absent BEGIN.
    fence_unstarted: bool = false,
    route: ?DecisionRoute = null,
    entry: range_visibility.Entry,
    commit: ?VisibilityTime,
    votes: []const TimelineVote = &.{},

    fn ordinal(self: TimelineDecision) ?u32 {
        return if (self.route) |route| route.ordinal else null;
    }
};

pub const ResolutionExtraBatch = struct {
    /// Only an authenticated durable phase-two decision may supply this.
    timeline_decision: ?TimelineDecision = null,
    /// Borrowed through this resolution attempt. Terminal-decision retries do
    /// not attach it: they must never re-certify already applied row effects.
    commit_participant: ?@import("commit_participant.zig").Participant = null,
    /// Recovery owns one budgeted snapshot through atomic resolution.
    captured_intents: ?[]backend_scan.OwnedKVPair = null,
    cleanup_context: ?*anyopaque = null,
    writes: []const docstore.KVPair = &.{},
    deletes: []const []const u8 = &.{},
    /// The caller has already materialized every intent into `writes` and
    /// `deletes`. Intent records and locks are still retired atomically, but
    /// their legacy primary-key mutations must not be applied a second time.
    /// This is the allocation-free common path for relational commits.
    skip_all_intent_application: bool = false,
    /// Selective counterpart used by recovery batches that materialize only a
    /// subset of intents. Resolution indexes these borrowed keys once, keeping
    /// filtering linear instead of scanning this list for every intent.
    skip_intent_keys: []const []const u8 = &.{},
    /// Completion writes are safe and required even when the transaction
    /// decision was already durable. Raft entry markers belong here; replay and
    /// derived mutations remain in `writes` so terminal retries cannot reapply
    /// them over newer document state.
    completion_writes: []const docstore.KVPair = &.{},
    completion_deletes: []const []const u8 = &.{},
    resolved_participant: ?[]const u8 = null,
    replay: ?ReplayAppend = null,
    expected_intent_revision: ?u64 = null,
    /// Exact user keys captured from a validated intent snapshot. Ordinary
    /// commits can point-read these keys instead of prefix-scanning (and
    /// cloning) the whole mutable memtable. Recovery leaves this null.
    known_intent_keys: ?[]const []const u8 = null,
};

/// Additional primary-store mutations that must commit atomically with a
/// transaction metadata transition. Raft apply uses this to fence the exact log
/// entry without a crash window between the transaction and its replay marker.
const prepared_enrichments_prefix = "\x00\x00__txn_prepared_enrichments__:";

pub const TimelinePrepare = struct {
    roster: ?[]const []const u8 = null,
    ordinal: ?u32 = null,
    entry: range_visibility.Entry,
    assignment: range_visibility.Assignment,
};

pub const MutationExtraBatch = struct {
    /// Only the ordered COMPLETE handler supplies the verified terminal
    /// route. Ordinary ACKs must never authorize timeline retirement.
    timeline_completion: ?struct { decision: TimelineDecision, version: u64 } = null,
    timeline_vote: ?TimelinePrepare = null,
    prepared_enrichments_json: ?[]const u8 = null,
    document_revisions: ?bool = null,
    writes: []const docstore.KVPair = &.{},
    deletes: []const []const u8 = &.{},
    /// DB preparation supplies a binding (including explicit schemaless).
    /// Generic transaction-manager callers cannot infer a table's schema.
    schema_binding: ?SchemaBinding = null,
    /// Zero disables admission only for low-level transaction-manager users.
    /// DB callers supply the replicated catalog policy, never local capacity.
    max_intent_admission_bytes: u64 = 0,
    preparation_allocator: ?Allocator = null,
    /// Exact old/new index tuple spans derived under the pinned index plan.
    /// Each prepared primary writer reserves its spans before publication.
    index_span_digests: []const [range_protection.index_span_digest_bytes]u8 = &.{},
    /// Logical sources changed by graph-only intents. Reserve their document
    /// ranges just like primary writes, without replacing primary row bytes.
    graph_sources: []const WriteIntent = &.{},
};

pub const SchemaBinding = struct {
    // null explicitly binds a schemaless document table, not the future tip.
    version: ?u32 = null,
};

pub const ResolutionOutcome = struct {
    applied: bool,
    replay_sequence: u64,
};

pub const IntentSnapshotValidation = struct {
    status: TxnStatus,
    has_intents: bool,
    replay_sequence: u64,
};

pub const ReplicationOutbox = struct {
    batch_payload: ?[]u8 = null,
    replay_payload: ?[]u8 = null,

    pub fn deinit(self: *ReplicationOutbox, alloc: Allocator) void {
        if (self.batch_payload) |payload| alloc.free(payload);
        if (self.replay_payload) |payload| alloc.free(payload);
        self.* = undefined;
    }
};

pub const ReplicationOutboxKind = enum { batch, replay };

pub const ReplayAppend = struct {
    sequence: u64,
    payload: []const u8,
};

pub const IntentBatch = struct {
    prepared_enrichments_json: ?[]u8 = null,
    document_revisions: bool = false,
    writes: []docstore.KVPair = &.{},
    deletes: [][]const u8 = &.{},
    revision: u64 = 0,
    schema_binding: ?SchemaBinding = null,
    prepared_rows: []?[]const u8 = &.{},
    // Primary slices borrow this owned snapshot. Do not duplicate every
    // payload merely to strip the one-byte intent envelope.
    owned_entries: ?[]backend_scan.OwnedKVPair = null,

    pub fn deinit(self: *IntentBatch, alloc: Allocator) void {
        if (self.prepared_enrichments_json) |bytes| alloc.free(bytes);
        if (self.prepared_rows.len != 0) alloc.free(self.prepared_rows);
        if (self.owned_entries) |entries| {
            backend_scan.freeResults(alloc, entries);
            alloc.free(self.writes);
            alloc.free(self.deletes);
            self.* = undefined;
            return;
        }
        for (self.writes) |write| {
            alloc.free(@constCast(write.key));
            alloc.free(@constCast(write.value));
        }
        if (self.writes.len > 0) alloc.free(self.writes);
        for (self.deletes) |key| alloc.free(@constCast(key));
        if (self.deletes.len > 0) alloc.free(self.deletes);
        self.* = undefined;
    }
};

const TxnRecord = struct {
    document_revisions: bool = false,
    status: TxnStatus,
    begin_timestamp: u64,
    commit_version: u64,
    created_at: u64,
    finalized_at: u64,
    intent_revision: u64 = 0,
    replay_sequence: u64 = 0,
    /// True once this participant has durably accepted its write set.  This is
    /// deliberately separate from `status`: the public protocol continues to
    /// report a prepared participant as pending until a terminal decision is
    /// learned, but recovery must never presume-abort a participant that has
    /// already voted to commit.
    prepared: bool = false,
    /// Older encodings did not persist the prepare vote. Recovery treats
    /// distributed records from those versions conservatively rather than
    /// risking an incorrect abort during a rolling upgrade.
    prepared_known: bool = true,
    /// Only this participant may recover a missing terminal decision by
    /// choosing abort. Other prepared participants must wait for that decision.
    coordinator: bool = false,
    /// Old records predate explicit coordinator ownership and therefore use
    /// conservative recovery semantics during rolling upgrades.
    coordinator_known: bool = true,
    /// Keep the terminal decision for the externally addressable retry window.
    retain_terminal: bool = false,
    /// Old records predate explicit retry retention and may learn it from an
    /// idempotent begin during a rolling upgrade.
    retain_terminal_known: bool = true,
    /// Set atomically with the terminal record and intent deletion. Recovery
    /// can then distinguish a completed local resolution from an older or
    /// externally decided terminal record whose intents still need replay.
    intents_resolved: bool = false,
    intents_resolved_known: bool = false,

    fn visibleVersion(self: TxnRecord) u64 {
        if (self.commit_version > 0) return self.commit_version;
        return self.begin_timestamp;
    }
};

const txn_record_v0_size = 17;
const txn_record_v1_size = 33;
const txn_record_v2_size = 49;
const txn_record_v3_size = 50;
const txn_record_v4_size = 51;
const txn_record_v5_size = 52;
const txn_record_v6_size = 53;
const txn_record_v7_size = 54;

// ============================================================================
// TxnManager
// ============================================================================

/// Apply-fenced semantic reads must not interpret physical bytes protected
/// by another transaction's unresolved exclusive intent. Shared read guards
/// remain compatible. Reuse one lock-key buffer and the caller's point probe;
/// no transaction-record scan or mutable-store snapshot is needed.
pub const IntentReadGuard = struct {
    alloc: Allocator,
    exclude_txn: ?TxnId,
    lock_key: std.ArrayList(u8) = .empty,

    pub fn init(alloc: Allocator, exclude_txn: ?TxnId) IntentReadGuard {
        return .{ .alloc = alloc, .exclude_txn = exclude_txn };
    }

    pub fn deinit(self: *IntentReadGuard) void {
        self.lock_key.deinit(self.alloc);
        self.* = undefined;
    }

    pub fn check(self: *IntentReadGuard, view: anytype, user_key: []const u8) !void {
        self.lock_key.clearRetainingCapacity();
        try self.lock_key.appendSlice(self.alloc, intent_locks_prefix);
        try self.lock_key.appendSlice(self.alloc, user_key);
        const owner = view.get(self.lock_key.items) catch |err| switch (err) {
            error.NotFound => return,
            else => return err,
        };
        if (owner.len != @sizeOf(TxnId)) return TxnError.InvalidTxnRecord;
        if (self.exclude_txn) |txn| if (std.mem.eql(u8, owner, &txn)) return;
        return TxnError.IntentConflict;
    }
};

pub const TxnManager = struct {
    store: backend_erased.Store,
    owns_store: bool,
    alloc: Allocator,
    trace_writer: ?tracing.AntflyTraceWriter = null,
    shard_id: []const u8 = "local",

    pub const RecoveryExtraBatchHooks = struct {
        ctx: ?*anyopaque = null,
        build: ?*const fn (
            ctx: ?*anyopaque,
            manager: *TxnManager,
            txn_id: TxnId,
            status: TxnStatus,
            timestamp: u64,
        ) anyerror!ResolutionExtraBatch = null,
        cleanup: ?*const fn (ctx: ?*anyopaque, batch: ResolutionExtraBatch) void = null,
    };

    pub fn init(alloc: Allocator, store: anytype) !TxnManager {
        const runtime_store = try initRuntimeStore(alloc, store);
        return .{
            .alloc = alloc,
            .store = runtime_store.store,
            .owns_store = runtime_store.owned,
            .trace_writer = if (comptime build_options.with_tla) stderr_writer.stderrAntflyTraceWriter() else null,
        };
    }

    pub fn deinit(self: *TxnManager) void {
        if (self.owns_store) self.store.deinit();
        self.* = undefined;
    }

    /// Create a new pending transaction record.
    pub fn initTransaction(self: *TxnManager, txn_id: TxnId, timestamp: u64) !void {
        try self.initTransactionWithParticipants(txn_id, timestamp, &.{});
    }

    pub fn initTransactionWithParticipants(self: *TxnManager, txn_id: TxnId, timestamp: u64, participants: []const []const u8) !void {
        try self.initTransactionWithParticipantsCreatedAt(txn_id, timestamp, timestamp, participants);
    }

    pub fn initTransactionWithParticipantsCreatedAt(
        self: *TxnManager,
        txn_id: TxnId,
        timestamp: u64,
        created_at: u64,
        participants: []const []const u8,
    ) !void {
        return try self.initTransactionWithParticipantsCreatedAtAndRole(txn_id, timestamp, created_at, participants, false);
    }

    pub fn initTransactionWithParticipantsCreatedAtAndRole(
        self: *TxnManager,
        txn_id: TxnId,
        timestamp: u64,
        created_at: u64,
        participants: []const []const u8,
        coordinator: bool,
    ) !void {
        return try self.initTransactionWithParticipantsCreatedAtRoleAndRetention(
            txn_id,
            timestamp,
            created_at,
            participants,
            coordinator,
            false,
        );
    }

    pub fn initTransactionWithParticipantsCreatedAtRoleAndRetention(
        self: *TxnManager,
        txn_id: TxnId,
        timestamp: u64,
        created_at: u64,
        participants: []const []const u8,
        coordinator: bool,
        retain_terminal: bool,
    ) !void {
        try self.initTransactionWithParticipantsCreatedAtRoleAndRetentionExtraBatch(
            txn_id,
            timestamp,
            created_at,
            participants,
            coordinator,
            retain_terminal,
            .{},
        );
    }

    pub fn initTransactionWithParticipantsCreatedAtRoleAndRetentionExtraBatch(
        self: *TxnManager,
        txn_id: TxnId,
        timestamp: u64,
        created_at: u64,
        participants: []const []const u8,
        coordinator: bool,
        retain_terminal: bool,
        extra_batch: MutationExtraBatch,
    ) !void {
        const key = makeRecordKey(txn_id);
        if (try self.keyExists(&makeSidecarKey(retirement_prefix, txn_id))) return error.DecisionConflict;
        const existing = self.loadTransactionRecord(txn_id) catch |err| switch (err) {
            TxnError.TxnNotFound => null,
            else => return err,
        };
        if (existing) |record| {
            if (record.status != .pending or record.begin_timestamp != timestamp) return TxnError.DecisionConflict;
            if (record.coordinator_known and record.coordinator != coordinator) return TxnError.DecisionConflict;
            if (record.retain_terminal_known and record.retain_terminal != retain_terminal) return TxnError.DecisionConflict;
            const persisted = try self.getParticipants(self.alloc, txn_id);
            defer freeParticipantList(self.alloc, persisted);
            if (!participantListsEqual(persisted, participants)) return TxnError.DecisionConflict;
            // An idempotent begin from a new binary is the authoritative point
            // where a legacy record can safely learn its coordinator role.
            // Persist the upgrade before prepare can rewrite the record as v4.
            if (!record.coordinator_known or !record.retain_terminal_known) {
                var upgraded = record;
                upgraded.coordinator = coordinator;
                upgraded.coordinator_known = true;
                upgraded.retain_terminal = retain_terminal;
                upgraded.retain_terminal_known = true;
                const upgraded_value = try self.encodeRecord(upgraded);
                defer self.alloc.free(upgraded_value);
                var writes = std.ArrayListUnmanaged(docstore.KVPair).empty;
                defer writes.deinit(self.alloc);
                try writes.append(self.alloc, .{ .key = &key, .value = upgraded_value });
                try writes.appendSlice(self.alloc, extra_batch.writes);
                try self.applyBatch(writes.items, extra_batch.deletes, null);
            } else {
                try self.applyMutationExtraBatch(extra_batch);
            }
            return;
        }
        const record = TxnRecord{
            .status = .pending,
            .begin_timestamp = timestamp,
            .commit_version = 0,
            .created_at = created_at,
            .finalized_at = 0,
            .coordinator = coordinator,
            .retain_terminal = retain_terminal,
        };
        const record_value = try self.encodeRecord(record);
        defer self.alloc.free(record_value);
        const participant_key = makeSidecarKey(participants_prefix, txn_id);
        const resolved_key = makeSidecarKey(resolved_participants_prefix, txn_id);
        const participant_value = if (participants.len > 0) try encodeParticipantList(self.alloc, participants) else null;
        defer if (participant_value) |value| self.alloc.free(value);
        var writes = std.ArrayListUnmanaged(docstore.KVPair).empty;
        defer writes.deinit(self.alloc);
        try writes.append(self.alloc, .{ .key = &key, .value = record_value });
        if (participant_value) |value| {
            try writes.append(self.alloc, .{ .key = &participant_key, .value = value });
        }
        try writes.appendSlice(self.alloc, extra_batch.writes);
        var deletes = std.ArrayListUnmanaged([]const u8).empty;
        defer deletes.deinit(self.alloc);
        if (participants.len > 0) {
            try deletes.append(self.alloc, &resolved_key);
        } else {
            try deletes.appendSlice(self.alloc, &.{ &participant_key, &resolved_key });
        }
        try deletes.appendSlice(self.alloc, extra_batch.deletes);
        try self.applyBatch(writes.items, deletes.items, null);
        if (self.trace_writer) |tw| {
            tw.traceEvent(&.{
                .name = "InitTransaction",
                .txn_id = txn_id,
                .shard_id = self.shard_id,
                .timestamp = timestamp,
            });
        }
    }

    /// Write intents for a transaction, checking version predicates first.
    pub fn writeIntents(
        self: *TxnManager,
        txn_id: TxnId,
        intents: []const WriteIntent,
        predicates: []const VersionPredicate,
    ) !void {
        try self.writeIntentsExtraBatch(txn_id, intents, predicates, .{});
    }

    pub fn writeIntentsExtraBatch(
        self: *TxnManager,
        txn_id: TxnId,
        intents: []const WriteIntent,
        predicates: []const VersionPredicate,
        extra_batch: MutationExtraBatch,
    ) !void {
        if (extra_batch.index_span_digests.len > max_read_guards_per_transaction) return error.TransactionTooLarge;
        for (intents) |intent| if (intent.json_null_fields.len != 0 and intent.prepared_row == null) return error.PreparedIntentRequiresMaterialization;
        var record = try self.loadTransactionRecord(txn_id);
        if (record.status != .pending) return TxnError.DecisionConflict;
        const first_prepare = record.prepared_known and !record.prepared and record.intent_revision == 0;
        if (!first_prepare and try self.keyExists(&range_visibility.intentKey(txn_id))) return error.TimelineDecisionRequired;
        if (extra_batch.timeline_vote != null and (!first_prepare or intents.len == 0)) return error.InvalidTimelineVote;
        if (extra_batch.timeline_vote != null and record.coordinator) {
            const resolved = try self.getResolvedParticipants(self.alloc, txn_id);
            defer freeParticipantList(self.alloc, resolved);
            if (resolved.len != 0) return error.InvalidTimelineVote;
        }
        const timeline_effect: ?TimelineEffect = if (extra_batch.timeline_vote) |vote|
            .{ .entry = vote.entry, .prepare_roster = vote.roster, .command = .{ .prepare = .{ .id = txn_id, .vote = vote.assignment, .ordinal = vote.ordinal } } }
        else
            null;
        if (!first_prepare and extra_batch.prepared_enrichments_json == null) {
            if (try self.loadPreparedEnrichments(self.alloc, txn_id)) |packet| {
                self.alloc.free(packet);
                return error.VersionConflict;
            }
        }

        const schema_lease_key = makeSidecarKey(schema_leases_prefix, txn_id);
        var schema_lease_value: [5]u8 = @splat(0);
        const binding = extra_batch.schema_binding orelse SchemaBinding{};
        schema_lease_value[0] = @intFromBool(binding.version != null);
        if (binding.version) |version|
            std.mem.writeInt(u32, schema_lease_value[1..5], version, .little);
        const previous_lease = self.getAlloc(self.alloc, &schema_lease_key) catch |err| switch (err) {
            error.NotFound => null,
            else => return err,
        };
        defer if (previous_lease) |value| self.alloc.free(value);
        if (previous_lease) |value| if (extra_batch.schema_binding != null and !std.mem.eql(u8, value, &schema_lease_value))
            return error.SchemaInUse;

        // Emit CheckPredicates before checks: TLA+ spec models this as an
        // always-succeeding snapshot step; WriteIntentFails detects conflicts.
        if (self.trace_writer) |tw| {
            tw.traceEvent(&.{
                .name = "CheckPredicates",
                .txn_id = txn_id,
                .shard_id = self.shard_id,
            });
        }

        self.checkVersionPredicates(predicates, txn_id) catch |err| {
            self.traceWriteIntentFails(txn_id, intents, "VersionConflict");
            return err;
        };
        self.checkIntentConflicts(intents, txn_id) catch |err| {
            self.traceWriteIntentFails(txn_id, intents, "IntentConflict");
            return err;
        };
        try self.checkIntentConflicts(extra_batch.graph_sources, txn_id);
        try self.checkIndexSpanGuardConflicts(extra_batch.index_span_digests, txn_id);

        const source_language = blk: {
            var probe = try self.store.beginProbe();
            defer probe.abort();
            break :blk if (try retained_effects.load(&probe)) |state| state.ttl_sources else false;
        };
        const previous_admission = try self.loadIntentAdmission(self.alloc, txn_id);
        var admission = previous_admission orelse IntentAdmission{};
        if (first_prepare) if (extra_batch.prepared_enrichments_json) |packet| {
            admission.bytes = std.math.add(u64, admission.bytes, packet.len + prepared_enrichments_prefix.len + 16) catch return error.TransactionTooLarge;
        };
        var pending_costs = std.StringHashMapUnmanaged(IntentCost).empty;
        defer pending_costs.deinit(self.alloc);
        var last_intents = std.StringHashMapUnmanaged(usize).empty;
        defer last_intents.deinit(self.alloc);

        // Write all intents — collect keys and values, free after putBatch
        var write_keys = std.ArrayListUnmanaged([]u8).empty;
        defer {
            for (write_keys.items) |k| self.alloc.free(k);
            write_keys.deinit(self.alloc);
        }
        var write_vals = std.ArrayListUnmanaged([]u8).empty;
        defer {
            for (write_vals.items) |v| self.alloc.free(v);
            write_vals.deinit(self.alloc);
        }
        var writes = std.ArrayListUnmanaged(docstore.KVPair).empty;
        defer writes.deinit(self.alloc);

        // Only transactions from released document-storage versions need this
        // one-time conversion. New prepares never reread their prior payloads
        // or rewrite a growing list of keys.
        if ((previous_admission == null or !previous_admission.?.retention_tracked) and record.intent_revision != 0) {
            admission = .{};
            var previous = try self.collectIntentBatch(self.alloc, txn_id);
            defer previous.deinit(self.alloc);
            for (previous.owned_entries.?) |entry| {
                const key = entry.key[intents_prefix.len + 17 ..];
                const decoded = try IntentValue.decode(entry.value);
                const previous_intent: WriteIntent = .{ .key = key, .value = decoded.value, .prepared_row = decoded.prepared_row };
                const cost = try intentAdmissionBytes(previous_intent);
                const retained = try retainedIntentBytesForLanguage(self.alloc, previous_intent, source_language);
                admission.count += 1;
                admission.bytes = std.math.add(u64, admission.bytes, cost) catch return error.TransactionTooLarge;
                admission.retained_bytes = std.math.add(u64, admission.retained_bytes, retained) catch return error.TransactionTooLarge;
                admission.retained_keys += @intFromBool(retained != 0);
                try pending_costs.put(self.alloc, key, .{ .bytes = cost, .retained = retained, .retained_keys = @intFromBool(retained != 0) });
                const member_key = try makeIntentMemberKey(self.alloc, txn_id, key);
                try appendOwnedBytes(self.alloc, &write_keys, member_key);
                const member_value = try self.alloc.alloc(u8, 16);
                try appendOwnedBytes(self.alloc, &write_vals, member_value);
                std.mem.writeInt(u64, member_value[0..8], cost, .little);
                std.mem.writeInt(u64, member_value[8..16], retained, .little);
                try writes.append(self.alloc, .{ .key = member_key, .value = member_value });
            }
            // Hash-map keys must outlive the snapshot.
            pending_costs.clearRetainingCapacity();
            for (writes.items) |write| try pending_costs.put(self.alloc, write.key[intent_members_prefix.len + 17 ..], .{ .bytes = std.mem.readInt(u64, write.value[0..8], .little), .retained = std.mem.readInt(u64, write.value[8..16], .little), .retained_keys = @intFromBool(std.mem.readInt(u64, write.value[8..16], .little) != 0) });
        }

        // Compute the final replacement-aware ledger before allocating any
        // payload envelopes. Repeated keys retain only their final mutation.
        for (intents, 0..) |intent, index| {
            const member_key = try makeIntentMemberKey(self.alloc, txn_id, intent.key);
            defer self.alloc.free(member_key);
            const prior = if (pending_costs.get(intent.key)) |cost| cost else blk: {
                const raw = self.getAlloc(self.alloc, member_key) catch |err| switch (err) {
                    error.NotFound => break :blk null,
                    else => return err,
                };
                defer self.alloc.free(raw);
                if (raw.len != 16 and raw.len != 24) return error.InvalidTxnRecord;
                break :blk IntentCost{ .bytes = std.mem.readInt(u64, raw[0..8], .little), .retained = std.mem.readInt(u64, raw[8..16], .little), .retained_keys = if (raw.len == 24) std.mem.readInt(u64, raw[16..24], .little) else @intFromBool(std.mem.readInt(u64, raw[8..16], .little) != 0) };
            };
            const cost = try intentAdmissionBytes(intent);
            const retained = try retainedIntentBytesForLanguage(self.alloc, intent, source_language);
            const retained_keys = try retainedIntentKeys(intent, retained);
            if (prior) |old| {
                admission.bytes = std.math.sub(u64, admission.bytes, old.bytes) catch return error.InvalidTxnRecord;
                admission.retained_bytes = std.math.sub(u64, admission.retained_bytes, old.retained) catch return error.InvalidTxnRecord;
                admission.retained_keys = std.math.sub(u64, admission.retained_keys, old.retained_keys) catch return error.InvalidTxnRecord;
            } else {
                admission.count = std.math.add(u64, admission.count, 1) catch return error.TransactionTooLarge;
            }
            admission.bytes = std.math.add(u64, admission.bytes, cost) catch return error.TransactionTooLarge;
            admission.retained_bytes = std.math.add(u64, admission.retained_bytes, retained) catch return error.TransactionTooLarge;
            admission.retained_keys = std.math.add(u64, admission.retained_keys, retained_keys) catch return error.TransactionTooLarge;
            try pending_costs.put(self.alloc, intent.key, .{ .bytes = cost, .retained = retained, .retained_keys = retained_keys });
            try last_intents.put(self.alloc, intent.key, index);
        }
        var range_reservations = std.ArrayListUnmanaged(VersionPredicate).empty;
        defer range_reservations.deinit(self.alloc);
        try range_reservations.appendSlice(self.alloc, predicates);
        var writer_keys: [range_protection.bucket_count][range_protection.writer_prefix.len + 2]u8 = undefined;
        var writer_buckets: std.StaticBitSet(range_protection.bucket_count) = .empty;
        const index_writer_keys = try self.alloc.alloc([range_protection.index_writer_prefix.len + range_protection.index_span_digest_bytes]u8, extra_batch.index_span_digests.len);
        defer self.alloc.free(index_writer_keys);
        {
            var probe = try self.store.beginProbe();
            defer probe.abort();
            const tracking_active = try range_protection.isActive(&probe);
            if (!tracking_active and extra_batch.index_span_digests.len != 0) return error.SqlRangeTrackingRequired;
            if (tracking_active) {
                for ([_][]const WriteIntent{ intents, extra_batch.graph_sources }) |sources| for (sources) |intent| {
                    if (std.mem.startsWith(u8, intent.key, "\x00\x00")) continue;
                    const id = range_protection.bucket(intent.key);
                    if (writer_buckets.isSet(id)) continue;
                    writer_buckets.set(id);
                    writer_keys[id] = range_protection.writerKey(id);
                    try range_reservations.append(self.alloc, .{ .key = &writer_keys[id], .expected_version = 0, .comparison = .exact_value, .expected_value = null });
                };
                for (extra_batch.index_span_digests, 0..) |digest, i| {
                    index_writer_keys[i] = range_protection.indexWriterKey(digest);
                    try range_reservations.append(self.alloc, .{ .key = &index_writer_keys[i], .expected_version = 0, .comparison = .exact_value, .expected_value = null });
                }
            }
        }
        const read_admission = try self.stageReadGuards(txn_id, range_reservations.items, &last_intents, &write_keys, &write_vals, &writes);
        const total_bytes = std.math.add(u64, admission.bytes, read_admission.next.bytes) catch return error.TransactionTooLarge;
        const previous_bytes = std.math.add(u64, if (previous_admission) |previous| previous.bytes else 0, read_admission.previous.bytes) catch return error.InvalidTxnRecord;
        if (extra_batch.max_intent_admission_bytes != 0 and total_bytes > extra_batch.max_intent_admission_bytes and
            total_bytes > previous_bytes)
            return error.TransactionTooLarge;

        for (intents, 0..) |intent, index| {
            if (last_intents.get(intent.key).? != index) continue;
            const member_key = try makeIntentMemberKey(self.alloc, txn_id, intent.key);
            try appendOwnedBytes(self.alloc, &write_keys, member_key);
            const member_value = try self.alloc.alloc(u8, 24);
            std.mem.writeInt(u64, member_value[0..8], pending_costs.get(intent.key).?.bytes, .little);
            std.mem.writeInt(u64, member_value[8..16], pending_costs.get(intent.key).?.retained, .little);
            std.mem.writeInt(u64, member_value[16..24], pending_costs.get(intent.key).?.retained_keys, .little);
            try appendOwnedBytes(self.alloc, &write_vals, member_value);
            try writes.append(self.alloc, .{ .key = member_key, .value = member_value });
            const intent_key = try self.makeIntentKey(txn_id, intent.key);
            try appendOwnedBytes(self.alloc, &write_keys, intent_key);

            // Intent value: [is_delete:u8][value_bytes]
            var val: []u8 = undefined;
            if (intent.value) |v| {
                if (intent.prepared_row) |row| {
                    const json_len = std.math.cast(u32, v.len) orelse return error.TransactionTooLarge;
                    val = try self.alloc.alloc(u8, 5 + v.len + row.len);
                    val[0] = 2;
                    std.mem.writeInt(u32, val[1..5], json_len, .little);
                    @memcpy(val[5..][0..v.len], v);
                    @memcpy(val[5 + v.len ..], row);
                } else {
                    val = try self.alloc.alloc(u8, 1 + v.len);
                    val[0] = 0;
                    @memcpy(val[1..], v);
                }
            } else {
                val = try self.alloc.alloc(u8, 1);
                val[0] = 1; // is a delete
            }
            try appendOwnedBytes(self.alloc, &write_vals, val);

            try writes.append(self.alloc, .{ .key = intent_key, .value = val });

            const lock_key = try self.makeIntentLockKey(intent.key);
            try appendOwnedBytes(self.alloc, &write_keys, lock_key);
            const owner = try self.alloc.dupe(u8, &txn_id);
            try appendOwnedBytes(self.alloc, &write_vals, owner);
            try writes.append(self.alloc, .{ .key = lock_key, .value = owner });
        }
        record.intent_revision = std.math.add(u64, record.intent_revision, 1) catch return error.TransactionRevisionOverflow;
        // Publish the prepare vote in the same backend batch as the intents.
        // Recovery can therefore never observe intents without the durable
        // fencing bit that prevents presumed abort.
        record.prepared = true;
        // Pin the scheme with the first vote. A transaction may span a
        // rolling activation; later prepares preserve its durable contract.
        // Records predating the prepare bit remain conservatively legacy.
        if (first_prepare) if (extra_batch.document_revisions) |enabled| {
            record.document_revisions = enabled;
        };
        const record_key = makeRecordKey(txn_id);
        const record_value = try self.encodeRecord(record);
        try appendOwnedBytes(self.alloc, &write_vals, record_value);
        try writes.append(self.alloc, .{ .key = &record_key, .value = record_value });

        const intent_keys_key = makeSidecarKey(intent_admission_prefix, txn_id);
        const intent_keys_value = try self.alloc.alloc(u8, 32);
        std.mem.writeInt(u64, intent_keys_value[0..8], admission.count, .little);
        std.mem.writeInt(u64, intent_keys_value[8..16], admission.bytes, .little);
        std.mem.writeInt(u64, intent_keys_value[16..24], admission.retained_bytes, .little);
        std.mem.writeInt(u64, intent_keys_value[24..32], admission.retained_keys, .little);
        try appendOwnedBytes(self.alloc, &write_vals, intent_keys_value);
        try writes.append(self.alloc, .{ .key = &intent_keys_key, .value = intent_keys_value });
        if (extra_batch.schema_binding != null)
            try writes.append(self.alloc, .{ .key = &schema_lease_key, .value = &schema_lease_value });

        const prepared_key = makeSidecarKey(prepared_enrichments_prefix, txn_id);
        if (extra_batch.prepared_enrichments_json) |packet| {
            const previous = self.getAlloc(self.alloc, &prepared_key) catch |err| if (err == error.NotFound) null else return err;
            defer if (previous) |bytes| self.alloc.free(bytes);
            if (previous) |bytes| {
                if (!std.mem.eql(u8, bytes, packet)) return error.VersionConflict;
            } else {
                if (!first_prepare) return error.InvalidTxnRecord;
                try writes.append(self.alloc, .{ .key = &prepared_key, .value = packet });
            }
        }
        try writes.appendSlice(self.alloc, extra_batch.writes);

        try self.applyBatchWithReservation(writes.items, extra_batch.deletes, null, .{ .previous = if (previous_admission) |old| old.reservation() else 0, .next = admission.reservation(), .timeline_id = txn_id, .timeline = timeline_effect });

        self.traceWriteIntentSuccess(txn_id, intents, predicates);
    }

    /// Resolve intents: commit applies them to real keys, abort deletes them.
    /// Conflicting terminal decisions return `TxnError.DecisionConflict`; callers
    /// should treat that as a protocol inconsistency / torn-state signal rather
    /// than a retryable OCC conflict.
    pub fn resolveIntents(self: *TxnManager, txn_id: TxnId, status: TxnStatus, timestamp: u64) !void {
        _ = try self.resolveIntentsWithExtraBatch(txn_id, status, timestamp, .{});
    }

    pub fn resolveIntentsWithExtraBatch(
        self: *TxnManager,
        txn_id: TxnId,
        status: TxnStatus,
        timestamp: u64,
        extra_batch: ResolutionExtraBatch,
    ) !ResolutionOutcome {
        const rec_key = makeRecordKey(txn_id);
        const schema_lease_key = makeSidecarKey(schema_leases_prefix, txn_id);
        var record = self.loadTransactionRecord(txn_id) catch |err| {
            if (err == error.TxnNotFound and status == .aborted and extra_batch.timeline_decision != null and extra_batch.timeline_decision.?.fence_unstarted)
                return self.fenceUnstarted(txn_id, timestamp, extra_batch.timeline_decision.?);
            return err;
        };
        var resolved_participant_key: [resolved_participants_prefix.len + 16]u8 = undefined;
        var resolved_participant_value: ?[]u8 = null;
        defer if (resolved_participant_value) |value| self.alloc.free(value);
        if (extra_batch.resolved_participant) |participant| {
            const participants = try self.getParticipants(self.alloc, txn_id);
            defer freeParticipantList(self.alloc, participants);
            var enlisted = false;
            for (participants) |existing| {
                if (std.mem.eql(u8, existing, participant)) {
                    enlisted = true;
                    break;
                }
            }
            if (!enlisted) return error.InvalidParticipant;

            const resolved = try self.getResolvedParticipants(self.alloc, txn_id);
            defer freeParticipantList(self.alloc, resolved);
            var already_resolved = false;
            for (resolved) |existing| {
                if (std.mem.eql(u8, existing, participant)) {
                    already_resolved = true;
                    break;
                }
            }
            if (!already_resolved) {
                const next = try self.alloc.alloc([]const u8, resolved.len + 1);
                defer self.alloc.free(next);
                for (resolved, 0..) |existing, i| next[i] = existing;
                next[resolved.len] = participant;
                resolved_participant_key = makeSidecarKey(resolved_participants_prefix, txn_id);
                resolved_participant_value = try encodeParticipantList(self.alloc, next);
            }
        }
        if (extra_batch.expected_intent_revision) |expected| {
            if (record.intent_revision != expected) return error.IntentSnapshotChanged;
        }
        const was_terminal = record.status != .pending;
        const timeline_effect: ?TimelineEffect = if (extra_batch.timeline_decision) |decision| blk: {
            if (timestamp == 0 or status == .pending or (status == .committed) != (decision.commit != null)) return error.InvalidTimelineDecision;
            if (was_terminal and record.intents_resolved_known and record.intents_resolved) {
                if (record.status != status or record.finalized_at != timestamp or
                    (status == .committed and record.commit_version != timestamp))
                    return error.InvalidTimelineDecision;
                break :blk .{ .entry = decision.entry, .decision_route = decision.route, .command = .{ .confirm = .{ .id = txn_id, .commit = decision.commit, .ordinal = decision.ordinal() } } };
            }
            // A failed prepare can leave a durable BEGIN on the
            // coordinator or a participant. Missing evidence on a prepared
            // record must still fail through the ordinary reservation check.
            if (status == .aborted and !was_terminal and record.prepared_known and !record.prepared and record.intent_revision == 0) {
                if (decision.votes.len != 0) return error.InvalidVote;
                break :blk .{ .entry = decision.entry, .decision_route = decision.route, .command = .{ .abort_unprepared = .{ .id = txn_id, .ordinal = decision.ordinal() } } };
            }
            break :blk .{ .entry = decision.entry, .decision_route = decision.route, .votes = decision.votes, .command = .{ .resolve = .{ .id = txn_id, .commit = decision.commit, .ordinal = decision.ordinal() } } };
        } else null;
        applyResolveDecision(&record, status, timestamp) catch |err| {
            if (err == TxnError.DecisionConflict) {
                if (self.trace_writer) |tw| {
                    tw.traceEvent(&.{
                        .name = "ResolveDecisionConflict",
                        .txn_id = txn_id,
                        .shard_id = self.shard_id,
                        .timestamp = timestamp,
                        .reason = resolveDecisionConflictReason(record.status, status),
                    });
                }
            }
            return err;
        };
        if (was_terminal and record.intents_resolved_known and record.intents_resolved) {
            const confirmation: ?ReservationChange = if (timeline_effect) |effect|
                .{ .previous = 0, .next = 0, .timeline = effect }
            else if (try self.keyExists(&range_visibility.decisionKey(txn_id)))
                return error.TimelineDecisionRequired
            else
                null;
            var completion_writes = std.ArrayListUnmanaged(docstore.KVPair).empty;
            defer completion_writes.deinit(self.alloc);
            try completion_writes.appendSlice(self.alloc, extra_batch.completion_writes);
            if (resolved_participant_value) |value| {
                try completion_writes.append(self.alloc, .{ .key = &resolved_participant_key, .value = value });
            }
            if (confirmation != null or completion_writes.items.len != 0 or extra_batch.completion_deletes.len != 0) {
                try self.applyBatchWithReservation(completion_writes.items, extra_batch.completion_deletes, null, confirmation);
            }
            return .{
                .applied = false,
                .replay_sequence = record.replay_sequence,
            };
        }

        // Scan all intents for this txn
        var intent_prefix_buf: [intents_prefix.len + 17]u8 = undefined;
        @memcpy(intent_prefix_buf[0..intents_prefix.len], intents_prefix);
        @memcpy(intent_prefix_buf[intents_prefix.len..][0..16], &txn_id);
        intent_prefix_buf[intents_prefix.len + 16] = ':';
        const scan_prefix = intent_prefix_buf[0 .. intents_prefix.len + 17];

        if (extra_batch.captured_intents != null and extra_batch.expected_intent_revision == null) return error.InvalidArgument;
        const intent_entries = if (extra_batch.captured_intents) |entries| entries else if (extra_batch.known_intent_keys) |keys|
            if (extra_batch.skip_all_intent_application and extra_batch.expected_intent_revision != null)
                try intentRetirementEntries(self.alloc, scan_prefix, keys)
            else
                try self.loadIntentEntriesByKeys(self.alloc, scan_prefix, keys)
        else if (status == .aborted)
            try self.loadIntentRetirementEntries(self.alloc, txn_id, scan_prefix)
        else
            try self.loadIntentEntries(self.alloc, txn_id, scan_prefix);
        defer if (extra_batch.captured_intents == null) backend_scan.freeResults(self.alloc, intent_entries);

        const prepared_key = makeSidecarKey(prepared_enrichments_prefix, txn_id);
        const read_prefix = makeSidecarKey(read_members_prefix, txn_id);
        const read_admission = try self.loadReadAdmission(txn_id);
        const read_entries: []backend_scan.OwnedKVPair = if (read_admission.count != 0) try self.scanPrefix(self.alloc, &read_prefix) else &.{};
        defer backend_scan.freeResults(self.alloc, read_entries);
        if (read_entries.len != read_admission.count) return error.InvalidTxnRecord;

        // A resolve retry after the terminal record and all intents are already
        // durable must not apply the caller's derived batch again. In
        // particular, doing so could overwrite a newer user write with the
        // transaction's old value.
        if (was_terminal and intent_entries.len == 0 and read_entries.len == 0) {
            record.intents_resolved = true;
            record.intents_resolved_known = true;
            const marker_value = try self.encodeRecord(record);
            defer self.alloc.free(marker_value);
            const stale_manifest_key = makeSidecarKey(intent_keys_prefix, txn_id);
            const stale_admission_key = makeSidecarKey(intent_admission_prefix, txn_id);
            var completion_writes = std.ArrayListUnmanaged(docstore.KVPair).empty;
            defer completion_writes.deinit(self.alloc);
            try completion_writes.append(self.alloc, .{ .key = &rec_key, .value = marker_value });
            try completion_writes.appendSlice(self.alloc, extra_batch.completion_writes);
            if (resolved_participant_value) |value| {
                try completion_writes.append(self.alloc, .{ .key = &resolved_participant_key, .value = value });
            }
            var completion_deletes = std.ArrayListUnmanaged([]const u8).empty;
            defer completion_deletes.deinit(self.alloc);
            try completion_deletes.append(self.alloc, &stale_manifest_key);
            try completion_deletes.append(self.alloc, &stale_admission_key);
            try completion_deletes.append(self.alloc, &schema_lease_key);
            try completion_deletes.append(self.alloc, &prepared_key);
            try completion_deletes.appendSlice(self.alloc, extra_batch.completion_deletes);
            const admission = try self.loadIntentAdmission(self.alloc, txn_id);
            try self.applyBatchWithReservation(completion_writes.items, completion_deletes.items, null, .{ .previous = if (admission) |value| value.reservation() else 0, .timeline_id = txn_id, .timeline = timeline_effect, .next = 0 });
            return .{
                .applied = false,
                .replay_sequence = record.replay_sequence,
            };
        }

        if (extra_batch.skip_all_intent_application and extra_batch.skip_intent_keys.len != 0) {
            return error.InvalidArgument;
        }
        var skipped_intent_keys = std.StringHashMapUnmanaged(void).empty;
        defer skipped_intent_keys.deinit(self.alloc);
        if (extra_batch.skip_intent_keys.len != 0) {
            try skipped_intent_keys.ensureTotalCapacity(self.alloc, @intCast(extra_batch.skip_intent_keys.len));
            for (extra_batch.skip_intent_keys) |key| skipped_intent_keys.putAssumeCapacity(key, {});
        }

        var writes = std.ArrayListUnmanaged(docstore.KVPair).empty;
        defer writes.deinit(self.alloc);
        var deletes = std.ArrayListUnmanaged([]const u8).empty;
        defer deletes.deinit(self.alloc);
        try deletes.append(self.alloc, &prepared_key);
        var owned_apply_keys = std.ArrayListUnmanaged([]u8).empty;
        defer {
            for (owned_apply_keys.items) |key| self.alloc.free(key);
            owned_apply_keys.deinit(self.alloc);
        }

        var read_count_value: [8]u8 = undefined;
        if (read_entries.len != 0) {
            const remaining = std.math.sub(u64, try self.readGuardCount(), read_entries.len) catch return error.InvalidTxnRecord;
            for (read_entries) |entry| {
                if (!validReadMember(entry.value)) return error.InvalidTxnRecord;
                const user_key = entry.key[read_prefix.len..];
                const guard_key = try makeReadGuardKey(self.alloc, user_key, txn_id);
                try appendOwnedBytes(self.alloc, &owned_apply_keys, guard_key);
                try deletes.append(self.alloc, guard_key);
                try deletes.append(self.alloc, entry.key);
            }
            if (remaining == 0) {
                try deletes.append(self.alloc, read_guard_count_key);
            } else {
                std.mem.writeInt(u64, &read_count_value, remaining, .little);
                try writes.append(self.alloc, .{ .key = read_guard_count_key, .value = &read_count_value });
            }
        }
        const read_admission_key = makeSidecarKey(read_admission_prefix, txn_id);
        try deletes.append(self.alloc, &read_admission_key);

        // Always delete the intent keys
        for (intent_entries) |entry| {
            try deletes.append(self.alloc, entry.key);
            const user_key = entry.key[intents_prefix.len + 17 ..];
            const member_key = try makeIntentMemberKey(self.alloc, txn_id, user_key);
            try owned_apply_keys.append(self.alloc, member_key);
            try deletes.append(self.alloc, member_key);
            const lock_key = try self.makeIntentLockKey(user_key);
            try owned_apply_keys.append(self.alloc, lock_key);
            try deletes.append(self.alloc, lock_key);
        }
        const intent_keys_key = makeSidecarKey(intent_keys_prefix, txn_id);
        const admission_key = makeSidecarKey(intent_admission_prefix, txn_id);
        try deletes.append(self.alloc, &admission_key);
        try deletes.append(self.alloc, &intent_keys_key);
        try deletes.append(self.alloc, &schema_lease_key);
        var revision_arena = std.heap.ArenaAllocator.init(self.alloc);
        defer revision_arena.deinit();
        const revision_alloc = revision_arena.allocator();
        var resolved_version = timestamp;
        if (status == .committed and record.document_revisions and !extra_batch.skip_all_intent_application) {
            var revision_writes = std.ArrayList(docstore.KVPair).empty;
            var revision_deletes = std.ArrayList([]const u8).empty;
            for (intent_entries) |entry| {
                const key = entry.key[intents_prefix.len + 17 ..];
                if (isRawMetadataIntentKey(key) or skipped_intent_keys.contains(key)) continue;
                const intent = try IntentValue.decode(entry.value);
                if (intent.value) |value| try revision_writes.append(revision_alloc, .{ .key = key, .value = value }) else try revision_deletes.append(revision_alloc, key);
            }
            if (try ttl.nextDocumentVersion(self.store, revision_alloc, timestamp, revision_writes.items, revision_deletes.items)) |version| {
                resolved_version = version;
                const bytes = try revision_alloc.alloc(u8, 8);
                std.mem.writeInt(u64, bytes[0..8], version, .little);
                try writes.append(self.alloc, .{ .key = ttl.document_version_watermark_key, .value = bytes });
            }
        }
        if (status == .committed) {
            // Apply intents to real keys
            for (intent_entries) |entry| {
                // Extract user key from intent key:
                // intents_prefix(20) + txn_id(16) + ':'(1) + user_key
                const user_key = entry.key[intents_prefix.len + 17 ..];
                if (extra_batch.skip_all_intent_application or skipped_intent_keys.contains(user_key)) continue;

                const intent = try IntentValue.decode(entry.value);
                if (intent.prepared_row != null) return error.PreparedIntentRequiresMaterialization;
                // Integrity participants store private physical records, not
                // primary JSON rows. Recovery without a DB materialization
                // hook must preserve exactly the same physical namespace.
                if (isRawMetadataIntentKey(user_key)) {
                    if (intent.value) |value| {
                        try writes.append(self.alloc, .{ .key = user_key, .value = value });
                    } else try deletes.append(self.alloc, user_key);
                    continue;
                }
                if (intent.value == null) {
                    // Delete — also remove the timestamp entry
                    const store_key = try internal_keys.documentKeyAlloc(self.alloc, user_key);
                    try owned_apply_keys.append(self.alloc, store_key);
                    try deletes.append(self.alloc, store_key);

                    const ts_key = try internal_keys.ttlKeyAlloc(self.alloc, user_key);
                    try owned_apply_keys.append(self.alloc, ts_key);
                    try deletes.append(self.alloc, ts_key);
                } else {
                    // Put
                    const val = intent.value.?;
                    const store_key = try internal_keys.documentKeyAlloc(self.alloc, user_key);
                    try owned_apply_keys.append(self.alloc, store_key);
                    try writes.append(self.alloc, .{ .key = store_key, .value = val });

                    // Write timestamp for the key
                    const ts_key = try internal_keys.ttlKeyAlloc(self.alloc, user_key);
                    try owned_apply_keys.append(self.alloc, ts_key);
                    const ts_val = try ttl.encodeTimestampAlloc(revision_alloc, resolved_version, @as(i128, timestamp));
                    try writes.append(self.alloc, .{ .key = ts_key, .value = ts_val });
                }
            }
        }

        if (status == .committed) {
            if (extra_batch.replay) |replay| record.replay_sequence = replay.sequence;
        }
        record.intents_resolved = true;
        record.intents_resolved_known = true;
        const rec_val = try self.encodeRecord(record);
        defer self.alloc.free(rec_val);
        try writes.append(self.alloc, .{ .key = &rec_key, .value = rec_val });
        try writes.appendSlice(self.alloc, extra_batch.writes);
        try writes.appendSlice(self.alloc, extra_batch.completion_writes);
        if (resolved_participant_value) |value| {
            try writes.append(self.alloc, .{ .key = &resolved_participant_key, .value = value });
        }
        try deletes.appendSlice(self.alloc, extra_batch.deletes);
        try deletes.appendSlice(self.alloc, extra_batch.completion_deletes);

        const admission = try self.loadIntentAdmission(self.alloc, txn_id);
        try self.applyBatchWithParticipant(writes.items, deletes.items, extra_batch.replay, .{ .previous = if (admission) |value| value.reservation() else 0, .timeline_id = txn_id, .timeline = timeline_effect, .next = 0 }, if (status == .committed) extra_batch.commit_participant else null);

        if (self.trace_writer) |tw| {
            tw.traceEvent(&.{
                .name = if (status == .committed) "CommitTransaction" else "AbortTransaction",
                .txn_id = txn_id,
                .shard_id = self.shard_id,
            });
            tw.traceEvent(&.{
                .name = "ResolveIntentsOnShard",
                .txn_id = txn_id,
                .shard_id = self.shard_id,
                .timestamp = timestamp,
                .reason = if (status == .committed) "committed" else "aborted",
            });
        }
        return .{
            .applied = true,
            .replay_sequence = record.replay_sequence,
        };
    }

    pub fn collectIntentBatch(self: *TxnManager, alloc: Allocator, txn_id: TxnId) !IntentBatch {
        return self.collectIntentBatchAt(alloc, txn_id, null);
    }

    // Recovery and normal commit can resolve the same prepare concurrently.
    // Bind the record, sidecars, member manifest and values to one primary
    // version. The apply path must still validate the revision before use.
    fn collectIntentBatchAt(self: *TxnManager, alloc: Allocator, txn_id: TxnId, borrowed: ?*backend_erased.ReadTxn) !IntentBatch {
        // Release the native pin before decoding the owned intent payloads.
        const record, const schema_binding, const prepared_json, const intent_entries = capture: {
            var local: backend_erased.ReadTxn = undefined;
            const read = borrowed orelse blk: {
                local = try self.store.beginRead();
                break :blk &local;
            };
            defer if (borrowed == null) local.abort();
            const raw = read.get(&makeRecordKey(txn_id)) catch |err| return if (err == error.NotFound) TxnError.TxnNotFound else err;
            const header = try decodeOwnedRecord(raw);
            const binding = if (read.get(&makeSidecarKey(schema_leases_prefix, txn_id))) |bytes|
                try decodeSchemaBinding(bytes)
            else |err| if (err == error.NotFound) null else return err;
            const enrichments = if (read.get(&makeSidecarKey(prepared_enrichments_prefix, txn_id))) |bytes|
                try alloc.dupe(u8, bytes)
            else |err| if (err == error.NotFound) null else return err;
            errdefer if (enrichments) |bytes| alloc.free(bytes);
            var intent_prefix_buf: [intents_prefix.len + 17]u8 = undefined;
            @memcpy(intent_prefix_buf[0..intents_prefix.len], intents_prefix);
            @memcpy(intent_prefix_buf[intents_prefix.len..][0..16], &txn_id);
            intent_prefix_buf[intents_prefix.len + 16] = ':';
            const scan_prefix = intent_prefix_buf[0 .. intents_prefix.len + 17];

            const entries = try self.loadIntentEntriesAt(alloc, txn_id, scan_prefix, read);
            break :capture .{ header, binding, enrichments, entries };
        };
        errdefer if (prepared_json) |bytes| alloc.free(bytes);
        errdefer backend_scan.freeResults(alloc, intent_entries);

        var write_count: usize = 0;
        for (intent_entries) |entry| {
            if ((try IntentValue.decode(entry.value)).value != null) write_count += 1;
        }
        const writes = try alloc.alloc(docstore.KVPair, write_count);
        errdefer alloc.free(writes);
        const prepared_rows = try alloc.alloc(?[]const u8, write_count);
        errdefer alloc.free(prepared_rows);
        const deletes = try alloc.alloc([]const u8, intent_entries.len - write_count);
        errdefer alloc.free(deletes);
        var writes_initialized: usize = 0;
        var deletes_initialized: usize = 0;

        for (intent_entries) |entry| {
            const user_key = entry.key[intents_prefix.len + 17 ..];
            const intent = try IntentValue.decode(entry.value);
            if (intent.value == null) {
                deletes[deletes_initialized] = user_key;
                deletes_initialized += 1;
            } else {
                writes[writes_initialized] = .{ .key = user_key, .value = intent.value.? };
                prepared_rows[writes_initialized] = intent.prepared_row;
                writes_initialized += 1;
            }
        }
        return .{ .prepared_enrichments_json = prepared_json, .writes = writes, .deletes = deletes, .prepared_rows = prepared_rows, .revision = record.intent_revision, .schema_binding = schema_binding, .owned_entries = intent_entries, .document_revisions = record.document_revisions };
    }

    pub fn loadPreparedEnrichments(self: *TxnManager, alloc: Allocator, txn_id: TxnId) !?[]u8 {
        const selected = makeSidecarKey(prepared_enrichments_prefix, txn_id);
        return self.getAlloc(alloc, &selected) catch |err| if (err == error.NotFound) null else err;
    }

    pub fn loadSchemaBinding(self: *TxnManager, alloc: Allocator, txn_id: TxnId) !?SchemaBinding {
        const key = makeSidecarKey(schema_leases_prefix, txn_id);
        const raw = self.getAlloc(alloc, &key) catch |err| switch (err) {
            error.NotFound => return null,
            else => return err,
        };
        defer alloc.free(raw);
        return decodeSchemaBinding(raw);
    }

    fn decodeSchemaBinding(raw: []const u8) !?SchemaBinding {
        if (raw.len != 5 or raw[0] > 1) return error.InvalidTxnRecord;
        if (raw[0] == 0 and std.mem.readInt(u32, raw[1..5], .little) != 0) return error.InvalidTxnRecord;
        return .{ .version = if (raw[0] == 1) std.mem.readInt(u32, raw[1..5], .little) else null };
    }

    /// Called under the same apply fence as schema publication. A current
    /// cursor holds a short read lease, without cloning the mutable memtable.
    pub fn hasSchemaLeases(self: *TxnManager) !bool {
        var scan = try self.store.beginCurrentScan();
        defer scan.abort();
        var cursor = try scan.openCursor();
        defer cursor.close();
        if (try cursor.seekAtOrAfter(schema_leases_prefix)) |entry|
            if (std.mem.startsWith(u8, entry.key, schema_leases_prefix)) return true;
        // Existing document databases may have unresolved intents predating
        // relational epoch binding. They also fence a storage-mode switch.
        const entry = (try cursor.seekAtOrAfter(intents_prefix)) orelse return false;
        return std.mem.startsWith(u8, entry.key, intents_prefix);
    }

    // ABORT may outrun BEGIN. Write the negative decision, full roster,
    // receipt and ordinal together so a delayed prepare cannot resurrect it.
    fn fenceUnstarted(self: *TxnManager, id: TxnId, timestamp: u64, decision: TimelineDecision) !ResolutionOutcome {
        if (try self.keyExists(&makeSidecarKey(retirement_prefix, id))) return error.DecisionConflict;
        if (timestamp == 0 or decision.commit != null or decision.votes.len != 0 or !decision.fence_unstarted)
            return error.InvalidTimelineDecision;
        const route = decision.route orelse return error.InvalidTimelineDecision;
        inline for (.{ intents_prefix, intent_members_prefix, read_members_prefix, participant_index_prefix, resolved_index_prefix }) |family| {
            const prefix = makeSidecarKey(family, id);
            const leftovers = try backend_scan.scanPrefix(self.alloc, &self.store, &prefix);
            defer backend_scan.freeResults(self.alloc, leftovers);
            if (leftovers.len != 0) return error.InvalidTimelineDecision;
        }
        const key = makeRecordKey(id);
        const value = try self.encodeRecord(.{
            .status = .aborted,
            .begin_timestamp = timestamp,
            .commit_version = 0,
            .created_at = timestamp,
            .finalized_at = timestamp,
            .retain_terminal = true,
            .intents_resolved = true,
            .intents_resolved_known = true,
        });
        defer self.alloc.free(value);
        const change = ReservationChange{ .previous = 0, .next = 0, .timeline_id = id, .timeline = .{
            .unstarted = true,
            .entry = decision.entry,
            .decision_route = route,
            .command = .{ .abort_unprepared = .{ .id = id, .ordinal = route.ordinal } },
        } };
        const writes = [_]docstore.KVPair{.{ .key = &key, .value = value }};
        try self.applyBatchWithReservation(&writes, &.{}, null, change);
        return .{ .applied = false, .replay_sequence = 0 };
    }

    pub fn hasIntents(self: *TxnManager, txn_id: TxnId) !bool {
        const record = try self.loadTransactionRecord(txn_id);
        if (record.intents_resolved_known and record.intents_resolved) return false;
        if ((try self.loadReadAdmission(txn_id)).count != 0) return true;
        if (try self.loadIntentAdmission(self.alloc, txn_id)) |admission| return admission.count != 0;
        var intent_prefix_buf: [intents_prefix.len + 17]u8 = undefined;
        @memcpy(intent_prefix_buf[0..intents_prefix.len], intents_prefix);
        @memcpy(intent_prefix_buf[intents_prefix.len..][0..16], &txn_id);
        intent_prefix_buf[intents_prefix.len + 16] = ':';
        const prefix = intent_prefix_buf[0 .. intents_prefix.len + 17];

        if (try self.loadIntentKeysOptional(self.alloc, txn_id)) |intent_keys| {
            defer freeParticipantList(self.alloc, intent_keys);
            return intent_keys.len > 0;
        }
        // Compatibility for a pending transaction written before manifests.
        const entries = try backend_scan.scanPrefix(self.alloc, &self.store, prefix);
        defer backend_scan.freeResults(self.alloc, entries);
        return entries.len > 0;
    }

    pub fn validateIntentSnapshot(self: *TxnManager, txn_id: TxnId, expected_revision: u64) !IntentSnapshotValidation {
        const record = try self.loadTransactionRecord(txn_id);
        if (record.intent_revision != expected_revision) return error.IntentSnapshotChanged;
        return .{
            .status = record.status,
            .has_intents = try self.hasIntents(txn_id),
            .replay_sequence = record.replay_sequence,
        };
    }

    pub fn loadReplicationOutbox(self: *TxnManager, alloc: Allocator, txn_id: TxnId) !ReplicationOutbox {
        const batch_key = makeTransactionReplicationBatchOutboxKey(txn_id);
        const replay_key = makeTransactionReplicationReplayOutboxKey(txn_id);
        var out: ReplicationOutbox = .{};
        errdefer out.deinit(alloc);
        out.batch_payload = self.getAlloc(alloc, &batch_key) catch |err| switch (err) {
            error.NotFound => null,
            else => return err,
        };
        out.replay_payload = self.getAlloc(alloc, &replay_key) catch |err| switch (err) {
            error.NotFound => null,
            else => return err,
        };
        return out;
    }

    pub fn hasReplicationOutbox(self: *TxnManager, txn_id: TxnId) !bool {
        const batch_key = makeTransactionReplicationBatchOutboxKey(txn_id);
        const replay_key = makeTransactionReplicationReplayOutboxKey(txn_id);
        return try self.keyExists(&batch_key) or try self.keyExists(&replay_key);
    }

    pub fn clearReplicationOutbox(self: *TxnManager, txn_id: TxnId, kind: ReplicationOutboxKind) !void {
        switch (kind) {
            .batch => {
                const key = makeTransactionReplicationBatchOutboxKey(txn_id);
                try self.applyBatch(&.{}, &.{&key}, null);
            },
            .replay => {
                const key = makeTransactionReplicationReplayOutboxKey(txn_id);
                try self.applyBatch(&.{}, &.{&key}, null);
            },
        }
    }

    pub fn collectIntentDocumentKeys(
        self: *TxnManager,
        alloc: Allocator,
        txn_id: TxnId,
        upserts: *std.ArrayListUnmanaged([]const u8),
        deletes: *std.ArrayListUnmanaged([]const u8),
    ) !void {
        var intent_prefix_buf: [intents_prefix.len + 17]u8 = undefined;
        @memcpy(intent_prefix_buf[0..intents_prefix.len], intents_prefix);
        @memcpy(intent_prefix_buf[intents_prefix.len..][0..16], &txn_id);
        intent_prefix_buf[intents_prefix.len + 16] = ':';
        const scan_prefix = intent_prefix_buf[0 .. intents_prefix.len + 17];

        const intent_entries = try self.loadIntentEntries(alloc, txn_id, scan_prefix);
        defer backend_scan.freeResults(alloc, intent_entries);

        for (intent_entries) |entry| {
            const user_key = entry.key[intents_prefix.len + 17 ..];
            const owned_key = try alloc.dupe(u8, user_key);
            if ((try IntentValue.decode(entry.value)).value == null) {
                try deletes.append(alloc, owned_key);
            } else {
                try upserts.append(alloc, owned_key);
            }
        }
    }

    pub fn collectIntentMutations(self: *TxnManager, alloc: Allocator, txn_id: TxnId) ![]OwnedIntentMutation {
        var intent_prefix_buf: [intents_prefix.len + 17]u8 = undefined;
        @memcpy(intent_prefix_buf[0..intents_prefix.len], intents_prefix);
        @memcpy(intent_prefix_buf[intents_prefix.len..][0..16], &txn_id);
        intent_prefix_buf[intents_prefix.len + 16] = ':';
        const scan_prefix = intent_prefix_buf[0 .. intents_prefix.len + 17];

        const intent_entries = try self.loadIntentEntries(alloc, txn_id, scan_prefix);
        defer backend_scan.freeResults(alloc, intent_entries);

        var out = std.ArrayListUnmanaged(OwnedIntentMutation).empty;
        errdefer {
            for (out.items) |*item| item.deinit(alloc);
            out.deinit(alloc);
        }
        for (intent_entries) |entry| {
            const user_key = entry.key[intents_prefix.len + 17 ..];
            var owned_key: ?[]u8 = try alloc.dupe(u8, user_key);
            errdefer if (owned_key) |key| alloc.free(key);
            const intent = try IntentValue.decode(entry.value);
            var owned_value: ?[]u8 = if (intent.value) |value| try alloc.dupe(u8, value) else null;
            errdefer if (owned_value) |value| alloc.free(value);
            // A typed intent's value is a special-field sidecar, not a logical
            // document. Callers must use the schema-aware IntentBatch path.
            if (intent.prepared_row != null) return error.PreparedIntentRequiresMaterialization;
            try out.append(alloc, .{ .key = owned_key.?, .value = owned_value });
            owned_key = null;
            owned_value = null;
        }
        return try out.toOwnedSlice(alloc);
    }

    /// Get the status of a transaction.
    pub fn getTransactionStatus(self: *TxnManager, txn_id: TxnId) !TxnStatus {
        return (try self.loadTransactionRecord(txn_id)).status;
    }

    pub fn getCommitVersion(self: *TxnManager, txn_id: TxnId) !u64 {
        return (try self.loadTransactionRecord(txn_id)).visibleVersion();
    }

    /// Stable API sessions keep the coordinator's self-acknowledgement pending
    /// until their terminal response is durable in the session registry.
    pub fn defersCoordinatorAcknowledgement(self: *TxnManager, txn_id: TxnId) !bool {
        const record = try self.loadTransactionRecord(txn_id);
        return record.coordinator and record.retain_terminal and record.status == .committed;
    }

    pub fn retainsCoordinatorAcknowledgement(self: *TxnManager, txn_id: TxnId) !bool {
        const record = try self.loadTransactionRecord(txn_id);
        return record.coordinator and record.retain_terminal;
    }

    pub fn listTransactions(self: *TxnManager, alloc: Allocator) ![]TxnSummary {
        return (try self.listTransactionsPage(alloc, null, std.math.maxInt(usize))).items;
    }

    /// Index READY publication needs to drain outstanding row intents, not
    /// idle/read-only sessions or already resolved HA outboxes. Admission and
    /// publication are serialized by the DB apply fence.
    pub fn hasPendingIntents(self: *TxnManager) !bool {
        var read = try self.store.beginRead();
        defer read.abort();
        return readHasPrefix(&read, intents_prefix);
    }

    /// Returns whether a topology transition would strand transaction state.
    /// This stays allocation-free and uses a single backend read snapshot:
    /// transitions are cold-path operations, but retained terminal decisions
    /// can make the transaction history large.
    pub fn hasTopologySensitiveTransactions(self: *TxnManager) !bool {
        var read = try self.store.beginRead();
        defer read.abort();

        return hasTopologySensitiveTransactionsInView(self.alloc, &read);
    }

    pub fn hasTopologySensitiveTransactionsInView(alloc: Allocator, read: anytype) !bool {
        // Resolution normally removes intents and HA outboxes atomically before
        // a transaction becomes quiescent. Check the global prefixes once rather
        // than opening an intent cursor for every retained terminal record.
        if (try readHasPrefix(read, intents_prefix) or
            try readHasPrefix(read, intent_locks_prefix) or
            try readHasPrefix(read, read_guards_prefix) or
            try readHasPrefix(read, read_members_prefix) or
            try readHasPrefix(read, hot_standby_batch_outbox_prefix) or
            try readHasPrefix(read, hot_standby_replay_outbox_prefix))
        {
            return true;
        }

        var cursor = try read.openCursor();
        defer cursor.close();
        var entry = try cursor.seekAtOrAfter(records_prefix);
        while (entry) |record_entry| {
            if (!std.mem.startsWith(u8, record_entry.key, records_prefix)) break;
            if (record_entry.key.len == records_prefix.len + 16) {
                const record = try decodeRecord(record_entry.value);
                if (record.status == .pending) return true;

                const txn_id = record_entry.key[records_prefix.len..][0..16].*;
                const participant_key = makeSidecarKey(participants_prefix, txn_id);
                const resolved_key = makeSidecarKey(resolved_participants_prefix, txn_id);
                const index_key = makeSidecarKey(participant_index_prefix, txn_id);
                if (read.get(&index_key)) |raw_index| {
                    const indexed = try ParticipantIndex.decode(raw_index);
                    const legacy = read.get(&resolved_key) catch |err| switch (err) {
                        error.NotFound => null,
                        else => return err,
                    };
                    if (legacy != null) {
                        const members = try resolvedParticipantsInRead(alloc, read, txn_id);
                        defer freeParticipantList(alloc, members);
                        if (members.len > indexed.enlisted) return error.InvalidTxnRecord;
                        if (members.len != indexed.enlisted) return true;
                    } else if (indexed.resolved != indexed.enlisted) return true;
                    entry = try cursor.next();
                    continue;
                } else |err| if (err != error.NotFound) return err;
                const participant_count = try participantListCountInRead(read, &participant_key);
                const resolved_count = try participantListCountInRead(read, &resolved_key);
                if (resolved_count > participant_count) return TxnError.InvalidTxnRecord;
                // markParticipantResolved only appends unique, enlisted members,
                // so equal validated counts prove that the participant set is
                // fully acknowledged without allocating or comparing strings.
                if (resolved_count != participant_count) return true;
            }
            entry = try cursor.next();
        }
        return false;
    }

    /// Constant-work uncertainty check for coordinated statement snapshots.
    /// The caller must hold primary AND replay mutation admission while using
    /// this result. A prepared participant may otherwise resolve immediately
    /// after the check, yielding different sides of one distributed commit.
    pub fn hasReadDebtForFence(self: *TxnManager, ranked: bool) !bool {
        var read = try self.store.beginRead();
        defer read.abort();
        // Installation drains all legacy intents. After installation,
        // requireUnreserved rejects every unstamped prepare in the same
        // atomic batch. Validate the ordered debt head once regardless
        // of how many participants are awaiting phase two.
        if (ranked) {
            if (try range_visibility.recoveryOwner(&read)) |owner| {
                var span: [1]@import("statement_timeline.zig").Interval = undefined;
                _ = try range_visibility.primary(&read, owner, &span);
                return false;
            }
        }
        return readHasPrefix(&read, intents_prefix);
    }

    pub fn hasUnresolvedWriteIntents(self: *TxnManager) !bool {
        var read = try self.store.beginRead();
        defer read.abort();
        return readHasPrefix(&read, intents_prefix);
    }

    /// Recover a lost prepare reply without issuing another vote. The
    /// routed owner supplies its own participant name and incarnation.
    /// The returned name borrows that argument, never the read transaction.
    pub fn readTimelineVote(self: *TxnManager, id: TxnId, owner: RecoveryOwner, roster: []const []const u8, participant: []const u8) !TimelineVote {
        if (participant.len == 0 or roster.len == 0) return error.InvalidTimelineVote;
        var read = try self.store.beginRead();
        defer read.abort();
        const observed = try ParticipantState.read(self.alloc, &read, owner, id, participant);
        defer observed.deinit(self.alloc);
        if (observed.phase != .prepared or !participantListsEqual(observed.members, roster)) return error.InvalidTimelineVote;
        return .{ .id = id, .participant = participant, .at = observed.logical orelse return error.InvalidTimelineVote };
    }

    /// An expired coordinator is a proposal candidate only. Recheck the
    /// entire scan identity and prepare vote in a single read before enqueue.
    pub fn readRecoveryPending(self: *TxnManager, alloc: Allocator, item: TxnSummary) !ParticipantState {
        const expected = switch (item.timeline_recovery) {
            .pending => |proof| proof orelse return error.InvalidTimelineDecision,
            else => return error.InvalidTimelineDecision,
        };
        if (item.status != .pending or !item.coordinator_known or !item.coordinator or !item.prepared_known or
            item.begin_timestamp == 0 or item.created_at == 0 or item.commit_version != 0 or item.finalized_at != 0 or
            item.intents_resolved) return error.InvalidTimelineDecision;
        var read = try self.store.beginRead();
        defer read.abort();
        const record = try decodeRecord(try read.get(&makeRecordKey(item.txn_id)));
        if (record.status != item.status or record.begin_timestamp != item.begin_timestamp or record.created_at != item.created_at or
            record.commit_version != item.commit_version or record.finalized_at != item.finalized_at or record.prepared != item.prepared or
            record.retain_terminal != item.retain_terminal or record.intents_resolved != item.intents_resolved or
            record.intents_resolved_known != item.intents_resolved_known or
            !std.meta.eql(try TimelineRecovery.rosterHash(&read, item.txn_id), expected.roster)) return error.InvalidTimelineDecision;
        const names = try decodeParticipantList(alloc, try read.get(&makeSidecarKey(participants_prefix, item.txn_id)));
        defer freeParticipantList(alloc, names);
        if (names.len == 0 or names.len > 64) return error.InvalidTimelineDecision;
        const state = try ParticipantState.read(alloc, &read, expected.owner, item.txn_id, names[0]);
        errdefer state.deinit(alloc);
        if (state.ordinal != 0 or state.created_at != item.created_at or state.timestamp != item.begin_timestamp or
            (if (item.prepared) state.phase != .prepared else state.phase != .begun)) return error.InvalidTimelineDecision;
        return state;
    }

    /// Rehydrate the roster one coordinator at a time. All authority must
    /// still match the page before handing out the owned decision.
    pub fn readRecoveryDecision(self: *TxnManager, alloc: Allocator, item: TxnSummary) !CoordinatorDecision {
        const expected = switch (item.timeline_recovery) {
            .decision => |proof| proof,
            else => return error.InvalidTimelineDecision,
        };
        var read = try self.store.beginRead();
        defer read.abort();
        const owner = try range_visibility.recoveryOwner(&read) orelse return error.MissingTimelineBaseline;
        if (!std.meta.eql(owner, expected.owner) or
            !std.meta.eql(try TimelineRecovery.rosterHash(&read, item.txn_id), expected.roster))
            return error.InvalidTimelineDecision;
        const decision = try CoordinatorDecision.read(alloc, &read, item.txn_id);
        errdefer decision.deinit(alloc);
        if (decision.status != item.status or decision.version != item.commit_version or
            decision.finalized_at != item.finalized_at or decision.resolutionTimestamp() == 0 or
            decision.logical != expected.logical or decision.participants[0].len == 0) return error.InvalidTimelineDecision;
        return decision;
    }

    pub fn listTransactionsPage(
        self: *TxnManager,
        alloc: Allocator,
        after: ?TxnId,
        limit: usize,
    ) !TxnSummaryPage {
        if (limit == 0) return .{ .items = try alloc.alloc(TxnSummary, 0), .next_after = after };
        var items = std.ArrayListUnmanaged(TxnSummary).empty;
        errdefer items.deinit(alloc);
        var read = try self.store.beginRead();
        defer read.abort();
        const owner = try range_visibility.recoveryOwner(&read);
        var cursor = try read.openCursor();
        defer cursor.close();
        var entry = if (after) |txn_id| blk: {
            const key = makeRecordKey(txn_id);
            const found = (try cursor.seekAtOrAfter(&key)) orelse break :blk null;
            break :blk if (std.mem.eql(u8, found.key, &key)) try cursor.next() else found;
        } else try cursor.seekAtOrAfter(records_prefix);
        var last: ?TxnId = null;
        while (entry) |record_entry| {
            if (!std.mem.startsWith(u8, record_entry.key, records_prefix)) break;
            if (record_entry.key.len != records_prefix.len + 16) {
                entry = try cursor.next();
                continue;
            }
            const record = try decodeRecord(record_entry.value);
            const txn_id = record_entry.key[records_prefix.len..][0..16].*;
            // Copy cursor data before any point lookup on the same read.
            const recovery: TimelineRecovery = if (owner) |bound|
                TimelineRecovery.capture(&read, bound, txn_id, record) catch |err| switch (err) {
                    error.InvalidTimelineRecord, error.NotFound => .invalid,
                    else => return err,
                }
            else
                .legacy;
            try items.append(alloc, .{
                .timeline_recovery = recovery,
                .txn_id = txn_id,
                .status = record.status,
                .begin_timestamp = record.begin_timestamp,
                .commit_version = record.commit_version,
                .created_at = record.created_at,
                .finalized_at = record.finalized_at,
                .prepared = record.prepared,
                .prepared_known = record.prepared_known,
                .coordinator = record.coordinator,
                .coordinator_known = record.coordinator_known,
                .retain_terminal = record.retain_terminal,
                .intents_resolved = record.intents_resolved,
                .intents_resolved_known = record.intents_resolved_known,
            });
            last = txn_id;
            entry = try cursor.next();
            if (items.items.len >= limit) break;
        }
        const has_more = if (entry) |next| std.mem.startsWith(u8, next.key, records_prefix) else false;
        return .{
            .items = try items.toOwnedSlice(alloc),
            .next_after = if (has_more) last else null,
        };
    }

    pub fn markParticipantResolved(self: *TxnManager, txn_id: TxnId, participant: []const u8) !void {
        try self.markParticipantResolvedExtraBatch(txn_id, participant, .{});
    }

    fn requireTimelineCompletion(self: *TxnManager, txn_id: TxnId, members: []const []const u8, extra: MutationExtraBatch) !void {
        if (try self.keyExists(&range_visibility.intentKey(txn_id))) return error.TimelineDecisionRequired;
        if (extra.timeline_completion) |ack| {
            const route = ack.decision.route orelse return error.InvalidTimelineDecision;
            if (extra.writes.len != 2 or !participantListsEqual(route.roster, members)) return error.InvalidTimelineDecision;
            var read = try self.store.beginRead();
            defer read.abort();
            try verifyDecisionInRead(self.alloc, &read, txn_id, ack.version, ack.decision);
            if (route.ordinal == 0) {
                const held = try range_visibility.outcome(&read, txn_id) orelse return error.MissingTimelineDecision;
                if (!held.certified) return error.IncompleteDelivery;
            }
        } else if (try self.keyExists(&range_visibility.decisionKey(txn_id))) {
            var read = try self.store.beginRead();
            defer read.abort();
            const held = try range_visibility.outcome(&read, txn_id) orelse return error.MissingTimelineDecision;
            if (held.ordinal != null) return error.TimelineDecisionRequired;
        }
    }

    pub fn markParticipantResolvedExtraBatch(
        self: *TxnManager,
        txn_id: TxnId,
        participant: []const u8,
        extra_batch: MutationExtraBatch,
    ) !void {
        const index_key = makeSidecarKey(participant_index_prefix, txn_id);
        if (try self.keyExists(&index_key)) return self.markParticipantsResolvedExtraBatch(txn_id, &.{participant}, extra_batch);
        // No participant can have installed this still-unresolved decision.
        try self.requireTimelineCompletion(txn_id, &.{participant}, extra_batch);
        // A replicated acknowledgement can be retried after the coordinator
        // has already cleaned the transaction. Do not recreate an orphaned
        // resolved-participants sidecar in that case, and reject corrupt
        // acknowledgements for participants that were never enlisted.
        _ = try self.loadTransactionRecord(txn_id);
        const participants = try self.getParticipants(self.alloc, txn_id);
        defer freeParticipantList(self.alloc, participants);
        var enlisted = false;
        for (participants) |existing| {
            if (std.mem.eql(u8, existing, participant)) {
                enlisted = true;
                break;
            }
        }
        if (!enlisted) return error.InvalidParticipant;

        const resolved = try self.getResolvedParticipants(self.alloc, txn_id);
        defer freeParticipantList(self.alloc, resolved);

        for (resolved) |existing| {
            if (std.mem.eql(u8, existing, participant)) {
                try self.applyMutationExtraBatch(extra_batch);
                return;
            }
        }

        var next = try self.alloc.alloc([]u8, resolved.len + 1);
        var initialized: usize = 0;
        defer {
            for (next[0..initialized]) |entry| self.alloc.free(entry);
            self.alloc.free(next);
        }
        for (resolved, 0..) |existing, i| {
            next[i] = try self.alloc.dupe(u8, existing);
            initialized += 1;
        }
        next[resolved.len] = try self.alloc.dupe(u8, participant);
        initialized += 1;
        const key = makeSidecarKey(resolved_participants_prefix, txn_id);
        const encoded = try encodeParticipantList(self.alloc, next);
        defer self.alloc.free(encoded);
        var writes = std.ArrayListUnmanaged(docstore.KVPair).empty;
        defer writes.deinit(self.alloc);
        try writes.append(self.alloc, .{ .key = &key, .value = encoded });
        try writes.appendSlice(self.alloc, extra_batch.writes);
        try self.applyBatch(writes.items, extra_batch.deletes, null);
    }

    pub fn markParticipantsResolvedExtraBatch(self: *TxnManager, txn_id: TxnId, acknowledgements: []const []const u8, extra_batch: MutationExtraBatch) !void {
        // No participant can have installed this still-unresolved decision.
        try self.requireTimelineCompletion(txn_id, acknowledgements, extra_batch);
        if (acknowledgements.len == 0 or acknowledgements.len > 64) return error.InvalidParticipant;
        _ = try self.loadTransactionRecord(txn_id);
        var arena = std.heap.ArenaAllocator.init(self.alloc);
        defer arena.deinit();
        const scratch = arena.allocator();
        const index_key = makeSidecarKey(participant_index_prefix, txn_id);
        const raw = self.getAlloc(scratch, &index_key) catch |err| switch (err) {
            error.NotFound => null,
            else => return err,
        };
        var indexed = if (raw) |bytes| try ParticipantIndex.decode(bytes) else ParticipantIndex{};
        var writes: std.ArrayListUnmanaged(docstore.KVPair) = .empty;
        var deletes: std.ArrayListUnmanaged([]const u8) = .empty;
        var enlisted: std.StringHashMapUnmanaged(void) = .empty;
        if (raw == null) {
            const participants = try self.getParticipants(scratch, txn_id);
            for (participants) |participant| {
                const member = try enlisted.getOrPut(scratch, participant);
                if (member.found_existing) continue;
                indexed.enlisted += 1;
                const key = try scratch.dupe(u8, &makeParticipantIndexKey(participant_index_prefix, txn_id, participant));
                try writes.append(scratch, .{ .key = key, .value = participant });
            }
        }
        // Validate every member before any mutation. The immutable membership
        // index replaces repeated cohort-sized decode and membership scans.
        for (acknowledgements) |participant| {
            if (raw == null) {
                if (!enlisted.contains(participant)) return error.InvalidParticipant;
            } else {
                const key = makeParticipantIndexKey(participant_index_prefix, txn_id, participant);
                const member = self.getAlloc(scratch, &key) catch |err| switch (err) {
                    error.NotFound => return error.InvalidParticipant,
                    else => return err,
                };
                if (!std.mem.eql(u8, member, participant)) return error.InvalidTxnRecord;
            }
        }
        var resolved: std.StringHashMapUnmanaged(void) = .empty;
        // A local resolution may atomically have used the legacy sidecar.
        // Absorb it once, preserving all independently durable evidence.
        const legacy_key = makeSidecarKey(resolved_participants_prefix, txn_id);
        const legacy_members = try self.loadParticipantSet(scratch, resolved_participants_prefix, txn_id);
        for (legacy_members) |participant| {
            if (raw == null) {
                if (!enlisted.contains(participant)) return error.InvalidTxnRecord;
            } else {
                const member_key = makeParticipantIndexKey(participant_index_prefix, txn_id, participant);
                const member = self.getAlloc(scratch, &member_key) catch |err| switch (err) {
                    error.NotFound => return error.InvalidTxnRecord,
                    else => return err,
                };
                if (!std.mem.eql(u8, member, participant)) return error.InvalidTxnRecord;
            }
            try resolved.put(scratch, participant, {});
        }
        for (acknowledgements) |participant| try resolved.put(scratch, participant, {});
        var members = resolved.keyIterator();
        while (members.next()) |participant| {
            const key = makeParticipantIndexKey(resolved_index_prefix, txn_id, participant.*);
            const existing = self.getAlloc(scratch, &key) catch |err| switch (err) {
                error.NotFound => null,
                else => return err,
            };
            if (existing) |value| {
                if (!std.mem.eql(u8, value, participant.*)) return error.InvalidTxnRecord;
            } else {
                indexed.resolved += 1;
                try writes.append(scratch, .{ .key = try scratch.dupe(u8, &key), .value = participant.* });
            }
        }
        if (indexed.resolved > indexed.enlisted) return error.InvalidTxnRecord;
        var encoded: [17]u8 = undefined;
        indexed.encode(&encoded);
        try writes.append(scratch, .{ .key = &index_key, .value = &encoded });
        try writes.appendSlice(scratch, extra_batch.writes);
        try deletes.append(scratch, &legacy_key);
        try deletes.appendSlice(scratch, extra_batch.deletes);
        // Membership migration, resolution entries, count proof and the Raft
        // replay marker publish in one storage batch. No growing list rewrite.
        try self.applyBatch(writes.items, deletes.items, null);
    }

    pub fn getParticipants(self: *TxnManager, alloc: Allocator, txn_id: TxnId) ![][]u8 {
        return try self.loadParticipantSet(alloc, participants_prefix, txn_id);
    }

    pub fn getResolvedParticipants(self: *TxnManager, alloc: Allocator, txn_id: TxnId) ![][]u8 {
        const index_key = makeSidecarKey(participant_index_prefix, txn_id);
        if (!(try self.keyExists(&index_key))) return self.loadParticipantSet(alloc, resolved_participants_prefix, txn_id);
        var read = try self.store.beginRead();
        defer read.abort();
        return resolvedParticipantsInRead(alloc, &read, txn_id);
    }

    pub fn getUnresolvedParticipants(self: *TxnManager, alloc: Allocator, txn_id: TxnId) ![][]u8 {
        const participants = try self.getParticipants(alloc, txn_id);
        defer freeParticipantList(alloc, participants);
        const resolved = try self.getResolvedParticipants(alloc, txn_id);
        defer freeParticipantList(alloc, resolved);

        var resolved_set: std.StringHashMapUnmanaged(void) = .empty;
        defer resolved_set.deinit(alloc);
        for (resolved) |participant| try resolved_set.put(alloc, participant, {});
        var unresolved = std.ArrayListUnmanaged([]u8).empty;
        errdefer {
            for (unresolved.items) |entry| alloc.free(entry);
            unresolved.deinit(alloc);
        }

        try unresolved.ensureTotalCapacity(alloc, participants.len);
        for (participants) |participant| {
            if (resolved_set.contains(participant)) {
                continue;
            }
            unresolved.appendAssumeCapacity(try alloc.dupe(u8, participant));
        }

        return try unresolved.toOwnedSlice(alloc);
    }

    pub fn recoverTransactions(self: *TxnManager, cutoff_timestamp: u64, resolution_timestamp: u64) !RecoveryStats {
        return try self.recoverTransactionsWithExtraBatchHooks(cutoff_timestamp, resolution_timestamp, .{});
    }

    pub fn recoverTransactionsWithExtraBatchHooks(
        self: *TxnManager,
        cutoff_timestamp: u64,
        resolution_timestamp: u64,
        extra_hooks: RecoveryExtraBatchHooks,
    ) !RecoveryStats {
        return try self.recoverTransactionsWithExtraBatchHooksAndOptions(
            cutoff_timestamp,
            resolution_timestamp,
            extra_hooks,
            .{},
        );
    }

    pub fn recoverTransactionsWithExtraBatchHooksAndOptions(
        self: *TxnManager,
        cutoff_timestamp: u64,
        resolution_timestamp: u64,
        extra_hooks: RecoveryExtraBatchHooks,
        options: RecoveryOptions,
    ) !RecoveryStats {
        const summaries = try self.listTransactions(self.alloc);
        defer self.alloc.free(summaries);
        return try self.recoverTransactionSummariesWithExtraBatchHooksAndOptions(
            summaries,
            cutoff_timestamp,
            resolution_timestamp,
            extra_hooks,
            options,
        );
    }

    pub fn recoverTransactionSummariesWithExtraBatchHooksAndOptions(
        self: *TxnManager,
        summaries: []const TxnSummary,
        cutoff_timestamp: u64,
        resolution_timestamp: u64,
        extra_hooks: RecoveryExtraBatchHooks,
        options: RecoveryOptions,
    ) !RecoveryStats {
        var stats: RecoveryStats = .{};
        for (summaries) |summary| {
            const txn_id = summary.txn_id;
            stats.scanned_records += 1;
            if (summary.timeline_recovery != .legacy) {
                stats.deferred_unresolved += 1;
                continue;
            }

            if (summary.status == .pending) {
                if (summary.created_at > 0 and summary.created_at < cutoff_timestamp) {
                    if (!options.presume_abort_distributed) {
                        const participants = try self.getParticipants(self.alloc, txn_id);
                        defer freeParticipantList(self.alloc, participants);
                        if (participants.len > 0) {
                            stats.kept_recent_pending += 1;
                            continue;
                        }
                    }
                    if ((summary.prepared or !summary.prepared_known) and (!summary.coordinator or !summary.coordinator_known)) {
                        const participants = try self.getParticipants(self.alloc, txn_id);
                        defer freeParticipantList(self.alloc, participants);
                        if (participants.len > 0) {
                            // A distributed participant that has voted yes is
                            // blocked on the durable coordinator decision. It
                            // is unsafe to infer abort from elapsed time.
                            stats.kept_recent_pending += 1;
                            continue;
                        }
                    }
                    try self.resolveIntents(txn_id, .aborted, resolution_timestamp);
                    stats.auto_aborted += 1;
                    if (self.trace_writer) |tw| {
                        tw.traceEvent(&.{
                            .name = "RecoveryResolve",
                            .txn_id = txn_id,
                            .shard_id = self.shard_id,
                            .reason = "auto-abort-stale",
                        });
                    }
                } else {
                    stats.kept_recent_pending += 1;
                }
                continue;
            }

            if (!(summary.intents_resolved_known and summary.intents_resolved) and try self.hasAnyIntents(txn_id)) {
                const resolve_ts = switch (summary.status) {
                    .committed => if (summary.commit_version > 0) summary.commit_version else summary.begin_timestamp,
                    .aborted => if (summary.finalized_at > 0) summary.finalized_at else resolution_timestamp,
                    .pending => unreachable,
                };
                var extra_batch: ResolutionExtraBatch = .{};
                var extra_batch_initialized = false;
                defer if (extra_batch_initialized) {
                    if (extra_hooks.cleanup) |cleanup| cleanup(extra_hooks.ctx, extra_batch);
                };
                if (extra_hooks.build) |build| {
                    extra_batch = try build(extra_hooks.ctx, self, txn_id, summary.status, resolve_ts);
                    extra_batch_initialized = true;
                }
                _ = try self.resolveIntentsWithExtraBatch(txn_id, summary.status, resolve_ts, extra_batch);
                stats.resolved_finalized += 1;
            } else if (!(summary.intents_resolved_known and summary.intents_resolved)) {
                // A pre-v6 terminal record without intents is already locally
                // resolved. Persist the marker once so retained transaction
                // history does not repeat a broad compatibility scan.
                var upgraded = try self.loadTransactionRecord(txn_id);
                upgraded.intents_resolved = true;
                upgraded.intents_resolved_known = true;
                const upgraded_key = makeRecordKey(txn_id);
                const upgraded_value = try self.encodeRecord(upgraded);
                defer self.alloc.free(upgraded_value);
                const stale_manifest_key = makeSidecarKey(intent_keys_prefix, txn_id);
                const stale_lease_key = makeSidecarKey(schema_leases_prefix, txn_id);
                const stale_admission_key = makeSidecarKey(intent_admission_prefix, txn_id);
                const admission = try self.loadIntentAdmission(self.alloc, txn_id);
                try self.applyBatchWithReservation(&.{.{ .key = &upgraded_key, .value = upgraded_value }}, &.{ &stale_manifest_key, &stale_lease_key, &stale_admission_key }, null, .{ .previous = if (admission) |value| value.reservation() else 0, .next = 0 });
            }

            const unresolved = try self.getUnresolvedParticipants(self.alloc, txn_id);
            defer freeParticipantList(self.alloc, unresolved);
            if (unresolved.len > 0) {
                stats.deferred_unresolved += 1;
                continue;
            }

            const refreshed = try self.loadTransactionRecord(txn_id);
            const cleanup_cutoff = if (refreshed.retain_terminal)
                options.retained_cutoff_timestamp orelse cutoff_timestamp
            else
                cutoff_timestamp;
            const no_intents = if (refreshed.intents_resolved_known and refreshed.intents_resolved)
                true
            else
                !try self.hasAnyIntents(txn_id);
            if (refreshed.status != .pending and refreshed.finalized_at < cleanup_cutoff and
                no_intents and !try self.hasReplicationOutbox(txn_id))
            {
                if (try self.retainsTimelineAuthority(txn_id)) {
                    stats.deferred_unresolved += 1;
                    continue;
                }
                try self.deleteTransactionMetadata(txn_id);
                stats.cleaned_records += 1;
                if (self.trace_writer) |tw| {
                    tw.traceEvent(&.{
                        .name = "CleanupTxnRecord",
                        .txn_id = txn_id,
                        .shard_id = self.shard_id,
                    });
                }
            }
        }

        return stats;
    }

    pub fn checkVersionPredicates(
        self: *TxnManager,
        predicates: []const VersionPredicate,
        exclude_txn: ?TxnId,
    ) !void {
        var relational_primary: ?bool = null;
        for (predicates) |pred| {
            if (pred.unique_absence and (pred.comparison != .document_version or pred.expected_version != 0)) return error.InvalidArgument;
            switch (pred.comparison) {
                .document_version => {
                    const current_ts = try self.readTimestamp(pred.key);
                    if (pred.expected_version == 0) {
                        if (current_ts != null) return if (pred.unique_absence) error.UniqueConstraintViolation else TxnError.VersionConflict;
                    } else {
                        const ts = current_ts orelse return TxnError.VersionConflict;
                        if (ts != pred.expected_version) return TxnError.VersionConflict;
                    }
                    if (pred.expected_content_digest) |expected| {
                        if (pred.expected_version == 0) return error.InvalidArgument;
                        if (relational_primary == null) {
                            const table_catalog = @import("db/table_catalog.zig");
                            const catalog_bytes = self.getAlloc(self.alloc, table_catalog.key) catch |err| switch (err) {
                                error.NotFound => null,
                                else => return err,
                            };
                            defer if (catalog_bytes) |bytes| self.alloc.free(bytes);
                            if (catalog_bytes) |bytes| {
                                const catalog = try table_catalog.Catalog.decode(bytes);
                                relational_primary = catalog.mode_initialized and catalog.storage_mode == .relational;
                            } else {
                                // Legacy document stores predate the fixed catalog.
                                const schema = try @import("schema.zig").loadSchema(self.store, self.alloc);
                                defer if (schema) |value| @import("schema.zig").freeSchema(self.alloc, value);
                                relational_primary = schema != null and schema.?.storage_mode == .relational;
                            }
                        }
                        const primary_key = if (relational_primary.?)
                            try internal_keys.relationalRowKeyAlloc(self.alloc, pred.key)
                        else
                            try internal_keys.documentKeyAlloc(self.alloc, pred.key);
                        defer self.alloc.free(primary_key);
                        const current = self.getAlloc(self.alloc, primary_key) catch |err| switch (err) {
                            error.NotFound => return TxnError.VersionConflict,
                            else => return err,
                        };
                        defer self.alloc.free(current);
                        var digest: [32]u8 = undefined;
                        std.crypto.hash.sha2.Sha256.hash(current, &digest, .{});
                        if (!std.mem.eql(u8, &digest, &expected)) return TxnError.VersionConflict;
                    }
                },
                .exact_value => {
                    if (!isRawMetadataPredicateKey(pred.key)) return error.InvalidArgument;
                    if (range_protection.counterBucket(pred.key)) |id| {
                        var probe = try self.store.beginProbe();
                        defer probe.abort();
                        if (!try range_protection.isActive(&probe)) return error.SqlRangeTrackingRequired;
                        var read = try self.store.beginCurrentScan();
                        defer read.abort();
                        var cursor = try read.openCursor();
                        defer cursor.close();
                        const writer_key = range_protection.writerKey(id);
                        try self.checkReadGuardCursor(&cursor, &writer_key, exclude_txn);
                    }
                    if (range_protection.indexCounterDigest(pred.key)) |digest| {
                        var probe = try self.store.beginProbe();
                        defer probe.abort();
                        if (!try range_protection.isActive(&probe)) return error.SqlRangeTrackingRequired;
                        var read = try self.store.beginCurrentScan();
                        defer read.abort();
                        var cursor = try read.openCursor();
                        defer cursor.close();
                        const writer_key = range_protection.indexWriterKey(digest);
                        try self.checkReadGuardCursor(&cursor, &writer_key, exclude_txn);
                    }
                    const current = self.getAlloc(self.alloc, pred.key) catch |err| switch (err) {
                        error.NotFound => null,
                        else => return err,
                    };
                    defer if (current) |bytes| self.alloc.free(bytes);
                    if (pred.expected_value) |expected| {
                        if (!std.mem.eql(u8, current orelse return TxnError.VersionConflict, expected)) return TxnError.VersionConflict;
                    } else if (current != null) return TxnError.VersionConflict;
                },
            }

            if (try self.hasPendingIntentForKey(pred.key, exclude_txn)) {
                return TxnError.IntentConflict;
            }
        }
    }

    pub fn checkIntentConflicts(
        self: *TxnManager,
        intents: []const WriteIntent,
        exclude_txn: ?TxnId,
    ) !void {
        for (intents) |intent| {
            if (try self.hasPendingIntentForKey(intent.key, exclude_txn)) {
                return TxnError.IntentConflict;
            }
        }
        if (try self.readGuardCount() != 0) {
            var scan = try self.store.beginCurrentScan();
            defer scan.abort();
            var cursor = try scan.openCursor();
            defer cursor.close();
            var buckets: std.StaticBitSet(range_protection.bucket_count) = .empty;
            for (intents) |intent| {
                try self.checkReadGuardCursor(&cursor, intent.key, exclude_txn);
                if (std.mem.startsWith(u8, intent.key, "\x00\x00")) continue;
                const id = range_protection.bucket(intent.key);
                if (buckets.isSet(id)) continue;
                buckets.set(id);
                const counter = range_protection.counterKey(id);
                try self.checkReadGuardCursor(&cursor, &counter, exclude_txn);
            }
        }
    }

    /// Check if any other pending transaction has an intent on this key.
    fn hasPendingIntentForKey(self: *TxnManager, user_key: []const u8, exclude_txn: ?TxnId) !bool {
        const lock_key = try self.makeIntentLockKey(user_key);
        defer self.alloc.free(lock_key);
        const owner = self.getAlloc(self.alloc, lock_key) catch |err| switch (err) {
            error.NotFound => return false,
            else => return err,
        };
        defer self.alloc.free(owner);
        if (owner.len != @sizeOf(TxnId)) return TxnError.InvalidTxnRecord;
        if (exclude_txn) |txn_id| if (std.mem.eql(u8, owner, &txn_id)) return false;
        return true;
    }

    pub fn checkOrdinaryWriteConflict(self: *TxnManager, key: []const u8) !void {
        try self.checkIntentConflicts(&.{.{ .key = key, .value = null }}, null);
    }

    /// Check a complete ordinary write batch with one sorted point probe.
    /// Intent locks are independent keys, so opening a read transaction per
    /// user key only multiplies snapshot/layout work without strengthening the
    /// conflict guarantee. The DB apply mutex keeps this batch check
    /// linearizable with concurrent intent admission.
    pub fn checkOrdinaryWriteConflicts(self: *TxnManager, user_keys: []const []const u8) !void {
        if (user_keys.len == 0) return;

        const lock_keys = try self.alloc.alloc([]u8, user_keys.len);
        var initialized: usize = 0;
        defer {
            for (lock_keys[0..initialized]) |key| self.alloc.free(key);
            self.alloc.free(lock_keys);
        }
        for (user_keys, 0..) |user_key, i| {
            lock_keys[i] = try self.makeIntentLockKey(user_key);
            initialized += 1;
        }
        std.mem.sort([]u8, lock_keys, {}, struct {
            fn lessThan(_: void, left: []u8, right: []u8) bool {
                return std.mem.order(u8, left, right) == .lt;
            }
        }.lessThan);

        const key_refs = try self.alloc.alloc([]const u8, lock_keys.len);
        defer self.alloc.free(key_refs);
        for (lock_keys, 0..) |key, i| key_refs[i] = key;
        const owners = try self.alloc.alloc(?[]const u8, key_refs.len);
        defer self.alloc.free(owners);
        @memset(owners, null);

        const have_readers = blk: {
            var probe = try self.store.beginProbe();
            defer probe.abort();
            try probe.getManySorted(key_refs, owners);
            for (owners) |maybe_owner| {
                const owner = maybe_owner orelse continue;
                if (owner.len != @sizeOf(TxnId)) return TxnError.InvalidTxnRecord;
                return TxnError.IntentConflict;
            }
            const raw = probe.get(read_guard_count_key) catch |err| switch (err) {
                error.NotFound => break :blk false,
                else => return err,
            };
            if (raw.len != 8 or std.mem.readInt(u64, raw[0..8], .little) == 0) return error.InvalidTxnRecord;
            break :blk true;
        };
        if (have_readers) {
            var scan = try self.store.beginCurrentScan();
            defer scan.abort();
            var cursor = try scan.openCursor();
            defer cursor.close();
            var buckets: std.StaticBitSet(range_protection.bucket_count) = .empty;
            for (user_keys) |key| {
                try self.checkReadGuardCursor(&cursor, key, null);
                if (std.mem.startsWith(u8, key, "\x00\x00")) continue;
                const id = range_protection.bucket(key);
                if (buckets.isSet(id)) continue;
                buckets.set(id);
                const counter = range_protection.counterKey(id);
                try self.checkReadGuardCursor(&cursor, &counter, null);
            }
        }
    }

    /// Forward-index effects are computed under the DB apply fence after the
    /// final row image is known. Check their exact tuple spans before the same
    /// atomic batch publishes the primary and index records.
    pub fn checkIndexForwardWriteConflicts(self: *TxnManager, physical_keys: []const []const u8) !void {
        if (physical_keys.len == 0 or try self.readGuardCount() == 0) return;
        var scan = try self.store.beginCurrentScan();
        defer scan.abort();
        var cursor = try scan.openCursor();
        defer cursor.close();
        var seen = std.AutoHashMapUnmanaged([range_protection.index_span_digest_bytes]u8, void).empty;
        defer seen.deinit(self.alloc);
        for (physical_keys) |key| {
            const digest = (try range_protection.indexSpanDigest(key)) orelse continue;
            if ((try seen.getOrPut(self.alloc, digest)).found_existing) continue;
            const counter = range_protection.indexCounterKey(digest);
            try self.checkReadGuardCursor(&cursor, &counter, null);
        }
    }

    fn checkIndexSpanGuardConflicts(
        self: *TxnManager,
        digests: []const [range_protection.index_span_digest_bytes]u8,
        exclude_txn: ?TxnId,
    ) !void {
        if (digests.len == 0 or try self.readGuardCount() == 0) return;
        var scan = try self.store.beginCurrentScan();
        defer scan.abort();
        var cursor = try scan.openCursor();
        defer cursor.close();
        for (digests) |digest| {
            const counter = range_protection.indexCounterKey(digest);
            try self.checkReadGuardCursor(&cursor, &counter, exclude_txn);
        }
    }

    fn readGuardCount(self: *TxnManager) !u64 {
        const raw = self.getAlloc(self.alloc, read_guard_count_key) catch |err| switch (err) {
            error.NotFound => return 0,
            else => return err,
        };
        defer self.alloc.free(raw);
        if (raw.len != 8) return error.InvalidTxnRecord;
        const count = std.mem.readInt(u64, raw[0..8], .little);
        if (count == 0) return error.InvalidTxnRecord;
        return count;
    }

    fn loadReadAdmission(self: *TxnManager, txn_id: TxnId) !IntentAdmission {
        const key = makeSidecarKey(read_admission_prefix, txn_id);
        const raw = self.getAlloc(self.alloc, &key) catch |err| switch (err) {
            error.NotFound => return .{},
            else => return err,
        };
        defer self.alloc.free(raw);
        if (raw.len != 16) return error.InvalidTxnRecord;
        const result = IntentAdmission{ .count = std.mem.readInt(u64, raw[0..8], .little), .bytes = std.mem.readInt(u64, raw[8..16], .little) };
        if (result.count == 0 or result.count > max_read_guards_per_transaction or result.bytes < result.count * 4096) return error.InvalidTxnRecord;
        return result;
    }

    fn makeReadGuardKey(alloc: Allocator, user_key: []const u8, txn_id: ?TxnId) ![]u8 {
        const length = std.math.cast(u32, user_key.len) orelse return error.TransactionTooLarge;
        const prefix_length = read_guards_prefix.len + 4 + user_key.len;
        const key = try alloc.alloc(u8, prefix_length + @as(usize, if (txn_id != null) 16 else 0));
        @memcpy(key[0..read_guards_prefix.len], read_guards_prefix);
        std.mem.writeInt(u32, key[read_guards_prefix.len..][0..4], length, .big);
        @memcpy(key[read_guards_prefix.len + 4 ..][0..user_key.len], user_key);
        if (txn_id) |id| @memcpy(key[prefix_length..], &id);
        return key;
    }

    /// At most two entries: our own shared guard and the first other reader.
    /// Exact length framing prevents a guard for "a" locking "a\x00" or "ab".
    fn checkReadGuardCursor(self: *TxnManager, cursor: anytype, key: []const u8, exclude_txn: ?TxnId) !void {
        const prefix = try makeReadGuardKey(self.alloc, key, null);
        defer self.alloc.free(prefix);
        var entry = try cursor.seekAtOrAfter(prefix);
        while (entry) |item| : (entry = try cursor.next()) {
            if (!std.mem.startsWith(u8, item.key, prefix)) break;
            if (item.key.len != prefix.len + 16 or item.value.len != 0) return error.InvalidTxnRecord;
            if (exclude_txn) |id| if (std.mem.eql(u8, item.key[prefix.len..], &id)) continue;
            return error.IntentConflict;
        }
    }

    const ReadAdmissionChange = struct { previous: IntentAdmission, next: IntentAdmission };

    /// An implicit dependency may reuse a stronger caller-owned read guard.
    /// Do not replace its persisted version/digest identity on a later prepare.
    pub fn hasSharedReadDependency(self: *TxnManager, txn_id: TxnId, user_key: []const u8) !bool {
        const prefix = makeSidecarKey(read_members_prefix, txn_id);
        const key = try std.mem.concat(self.alloc, u8, &.{ &prefix, user_key });
        defer self.alloc.free(key);
        const member = self.getAlloc(self.alloc, key) catch |err| switch (err) {
            error.NotFound => return false,
            else => return err,
        };
        defer self.alloc.free(member);
        if (!validReadMember(member)) return error.InvalidTxnRecord;
        return true;
    }

    fn stageReadGuards(
        self: *TxnManager,
        txn_id: TxnId,
        predicates: []const VersionPredicate,
        write_set: *const std.StringHashMapUnmanaged(usize),
        owned_keys: *std.ArrayListUnmanaged([]u8),
        owned_values: *std.ArrayListUnmanaged([]u8),
        writes: *std.ArrayListUnmanaged(docstore.KVPair),
    ) !ReadAdmissionChange {
        if (predicates.len > max_read_guards_per_transaction) return error.TransactionTooLarge;
        const previous = try self.loadReadAdmission(txn_id);
        var next = previous;
        var seen = std.StringHashMapUnmanaged(void).empty;
        defer seen.deinit(self.alloc);
        const member_prefix = makeSidecarKey(read_members_prefix, txn_id);
        for (predicates) |predicate| {
            if (write_set.contains(predicate.key) or (try seen.getOrPut(self.alloc, predicate.key)).found_existing) continue;
            const member = try std.mem.concat(self.alloc, u8, &.{ &member_prefix, predicate.key });
            try appendOwnedBytes(self.alloc, owned_keys, member);
            const old = self.getAlloc(self.alloc, member) catch |err| switch (err) {
                error.NotFound => null,
                else => return err,
            };
            defer if (old) |bytes| self.alloc.free(bytes);
            var identity_buf: [33]u8 = undefined;
            const identity = readPredicateIdentity(predicate, &identity_buf);
            if (old) |bytes| {
                if (!validReadMember(bytes)) return error.InvalidTxnRecord;
                if (!std.mem.eql(u8, bytes, identity)) return error.VersionConflict;
                continue;
            }
            next.count = std.math.add(u64, next.count, 1) catch return error.TransactionTooLarge;
            if (next.count > max_read_guards_per_transaction) return error.TransactionTooLarge;
            next.bytes = std.math.add(u64, next.bytes, try intentAdmissionBytes(.{ .key = predicate.key, .value = null })) catch return error.TransactionTooLarge;
            const version = try self.alloc.dupe(u8, identity);
            try appendOwnedBytes(self.alloc, owned_values, version);
            try writes.append(self.alloc, .{ .key = member, .value = version });
            const guard = try makeReadGuardKey(self.alloc, predicate.key, txn_id);
            try appendOwnedBytes(self.alloc, owned_keys, guard);
            try writes.append(self.alloc, .{ .key = guard, .value = "" });
        }
        if (next.count != previous.count) {
            const admission_key = try self.alloc.dupe(u8, &makeSidecarKey(read_admission_prefix, txn_id));
            try appendOwnedBytes(self.alloc, owned_keys, admission_key);
            const admission_value = try self.alloc.alloc(u8, 16);
            try appendOwnedBytes(self.alloc, owned_values, admission_value);
            std.mem.writeInt(u64, admission_value[0..8], next.count, .little);
            std.mem.writeInt(u64, admission_value[8..16], next.bytes, .little);
            try writes.append(self.alloc, .{ .key = admission_key, .value = admission_value });
            const count = std.math.add(u64, try self.readGuardCount(), next.count - previous.count) catch return error.TransactionTooLarge;
            const count_value = try self.alloc.alloc(u8, 8);
            try appendOwnedBytes(self.alloc, owned_values, count_value);
            std.mem.writeInt(u64, count_value[0..8], count, .little);
            try writes.append(self.alloc, .{ .key = read_guard_count_key, .value = count_value });
        }
        return .{ .previous = previous, .next = next };
    }

    /// Build an intent key: intents_prefix + txn_id + ':' + user_key
    fn makeIntentKey(self: *TxnManager, txn_id: TxnId, user_key: []const u8) ![]u8 {
        const total = intents_prefix.len + 16 + 1 + user_key.len;
        const key = try self.alloc.alloc(u8, total);
        @memcpy(key[0..intents_prefix.len], intents_prefix);
        @memcpy(key[intents_prefix.len..][0..16], &txn_id);
        key[intents_prefix.len + 16] = ':';
        @memcpy(key[intents_prefix.len + 17 ..], user_key);
        return key;
    }

    fn makeIntentLockKey(self: *TxnManager, user_key: []const u8) ![]u8 {
        const key = try self.alloc.alloc(u8, intent_locks_prefix.len + user_key.len);
        @memcpy(key[0..intent_locks_prefix.len], intent_locks_prefix);
        @memcpy(key[intent_locks_prefix.len..], user_key);
        return key;
    }

    fn loadTransactionRecord(self: *TxnManager, txn_id: TxnId) !TxnRecord {
        const key = makeRecordKey(txn_id);
        const val = self.getAlloc(self.alloc, &key) catch |err| switch (err) {
            error.NotFound => return TxnError.TxnNotFound,
            else => return err,
        };
        defer self.alloc.free(val);
        return decodeOwnedRecord(val);
    }

    fn decodeOwnedRecord(val: []const u8) !TxnRecord {
        return try decodeRecord(val);
    }

    fn saveTransactionRecord(self: *TxnManager, key: [records_prefix.len + 16]u8, record: TxnRecord) !void {
        const encoded = try self.encodeRecord(record);
        defer self.alloc.free(encoded);
        try self.putValue(&key, encoded);
    }

    fn encodeRecord(self: *TxnManager, record: TxnRecord) ![]u8 {
        const buf = try self.alloc.alloc(u8, if (record.document_revisions) txn_record_v7_size else txn_record_v6_size);
        buf[0] = @backingInt(record.status);
        std.mem.writeInt(u64, buf[1..9], record.begin_timestamp, .little);
        std.mem.writeInt(u64, buf[9..17], record.commit_version, .little);
        std.mem.writeInt(u64, buf[17..25], record.created_at, .little);
        std.mem.writeInt(u64, buf[25..33], record.finalized_at, .little);
        std.mem.writeInt(u64, buf[33..41], record.intent_revision, .little);
        std.mem.writeInt(u64, buf[41..49], record.replay_sequence, .little);
        buf[49] = @intFromBool(record.prepared);
        buf[50] = @intFromBool(record.coordinator);
        buf[51] = @intFromBool(record.retain_terminal);
        buf[52] = @intFromBool(record.intents_resolved);
        if (record.document_revisions) buf[53] = 1;
        return buf;
    }

    // A retired coordinator is still the sole durable authority for
    // reclaiming follower receipts. Only ordered PURGE may release it.
    fn retainsTimelineAuthority(self: *TxnManager, id: TxnId) !bool {
        var read = try self.store.beginRead();
        defer read.abort();
        const outcome = try range_visibility.outcome(&read, id) orelse return false;
        return outcome.ordinal == 0;
    }

    /// Caller holds ordered apply exclusion and supplies the receipt writes
    /// for this command. A replica may have run local GC at a different time.
    /// Both representations must therefore admit the same ordered purge.
    pub fn purgeTimelineRetirement(self: *TxnManager, id: TxnId, version: u64, retry_cut: u64, decision: TimelineDecision, markers: []const docstore.KVPair) !void {
        const route = decision.route orelse return error.InvalidTimelineDecision;
        if (version == 0 or version >= retry_cut or route.ordinal >= route.roster.len or markers.len != 2)
            return error.InvalidTimelineDecision;
        const compact = blk: {
            var read = try self.store.beginRead();
            defer read.abort();
            const head = try visibility_receipts.readOrderedApplyReceiptTxn(&read) orelse return error.InvalidTimelinePosition;
            if (head.index != decision.entry.predecessor) return error.InvalidTimelinePosition;
            const state = try ParticipantState.read(self.alloc, &read, decision.entry.owner, id, route.roster[route.ordinal]);
            defer state.deinit(self.alloc);
            if (!state.retired or (route.ordinal == 0 and !state.certified)) return error.IncompleteDelivery;
            if (state.ordinal != route.ordinal or !participantListsEqual(state.members, route.roster) or
                state.logical != decision.commit or state.timestamp != version) return error.InvalidTimelineDecision;
            const saved = if (read.get(&makeSidecarKey(retirement_prefix, id))) |_| true else |err| if (err == error.NotFound) false else return err;
            const full = if (read.get(&makeRecordKey(id))) |_| true else |err| if (err == error.NotFound) false else return err;
            if (saved == full) return error.InvalidTimelineRecord;
            break :blk saved;
        };
        if (compact) return self.applyBatch(markers, &.{&makeSidecarKey(retirement_prefix, id)}, null);
        const record = try self.loadTransactionRecord(id);
        if (record.status == .pending or record.finalized_at >= retry_cut or try self.hasAnyIntents(id) or
            try self.hasReplicationOutbox(id)) return error.IncompleteDelivery;
        try self.deleteMetadataOrdered(id, .{ .writes = markers }, true);
    }

    /// Apply the same cleanup predicate on every replicated state-machine
    /// copy. A missing record is already clean and is therefore idempotent.
    pub fn cleanupTransactionMetadataIfEligible(
        self: *TxnManager,
        txn_id: TxnId,
        cutoff_timestamp: u64,
        retained_cutoff_timestamp: u64,
    ) !bool {
        return try self.cleanupTransactionMetadataIfEligibleExtraBatch(
            txn_id,
            cutoff_timestamp,
            retained_cutoff_timestamp,
            .{},
        );
    }

    pub fn cleanupTransactionMetadataIfEligibleExtraBatch(
        self: *TxnManager,
        txn_id: TxnId,
        cutoff_timestamp: u64,
        retained_cutoff_timestamp: u64,
        extra_batch: MutationExtraBatch,
    ) !bool {
        const record = self.loadTransactionRecord(txn_id) catch |err| switch (err) {
            TxnError.TxnNotFound => {
                try self.applyMutationExtraBatch(extra_batch);
                return false;
            },
            else => return err,
        };
        if (try self.retainsTimelineAuthority(txn_id)) {
            try self.applyMutationExtraBatch(extra_batch);
            return false;
        }
        const has_intents = if (record.intents_resolved_known and record.intents_resolved)
            false
        else
            try self.hasAnyIntents(txn_id);
        if (record.status == .pending or has_intents or try self.hasReplicationOutbox(txn_id)) {
            try self.applyMutationExtraBatch(extra_batch);
            return false;
        }
        const cutoff = if (record.retain_terminal) retained_cutoff_timestamp else cutoff_timestamp;
        if (record.finalized_at >= cutoff) {
            try self.applyMutationExtraBatch(extra_batch);
            return false;
        }
        const unresolved = try self.getUnresolvedParticipants(self.alloc, txn_id);
        defer freeParticipantList(self.alloc, unresolved);
        if (unresolved.len != 0) {
            try self.applyMutationExtraBatch(extra_batch);
            return false;
        }
        try self.deleteTransactionMetadataExtraBatch(txn_id, extra_batch);
        return true;
    }

    fn hasAnyIntents(self: *TxnManager, txn_id: TxnId) !bool {
        return try self.hasIntents(txn_id);
    }

    fn loadIntentKeysOptional(self: *TxnManager, alloc: Allocator, txn_id: TxnId) !?[][]u8 {
        var read = try self.store.beginRead();
        defer read.abort();
        return loadIntentKeysAt(alloc, txn_id, &read);
    }

    fn loadIntentKeysAt(alloc: Allocator, txn_id: TxnId, read: *backend_erased.ReadTxn) !?[][]u8 {
        const manifest = if (read.get(&makeSidecarKey(intent_admission_prefix, txn_id))) |raw|
            try decodeIntentAdmission(raw)
        else |err| if (err == error.NotFound) null else return err;
        if (manifest) |admission| {
            const prefix = try makeIntentMemberKey(alloc, txn_id, "");
            defer alloc.free(prefix);
            var keys = std.ArrayListUnmanaged([]u8).empty;
            errdefer {
                for (keys.items) |key| alloc.free(key);
                keys.deinit(alloc);
            }
            var cursor = try read.openCursor();
            defer cursor.close();
            var entry = try cursor.seekAtOrAfter(prefix);
            while (entry) |item| {
                if (!std.mem.startsWith(u8, item.key, prefix)) break;
                const key = try alloc.dupe(u8, item.key[prefix.len..]);
                errdefer alloc.free(key);
                try keys.append(alloc, key);
                entry = try cursor.next();
            }
            if (keys.items.len != admission.count) return error.Corrupted;
            return try keys.toOwnedSlice(alloc);
        }
        const key = makeSidecarKey(intent_keys_prefix, txn_id);
        const raw = read.get(&key) catch |err| switch (err) {
            error.NotFound => return null,
            else => return err,
        };
        return try decodeParticipantList(alloc, raw);
    }

    fn loadIntentAdmission(self: *TxnManager, alloc: Allocator, txn_id: TxnId) !?IntentAdmission {
        const key = makeSidecarKey(intent_admission_prefix, txn_id);
        const raw = self.getAlloc(alloc, &key) catch |err| switch (err) {
            error.NotFound => return null,
            else => return err,
        };
        defer alloc.free(raw);
        return decodeIntentAdmission(raw);
    }

    fn decodeIntentAdmission(raw: []const u8) !?IntentAdmission {
        if (raw.len != 16 and raw.len != 32) return error.InvalidTxnRecord;
        return .{ .count = std.mem.readInt(u64, raw[0..8], .little), .bytes = std.mem.readInt(u64, raw[8..16], .little), .retained_bytes = if (raw.len == 32) std.mem.readInt(u64, raw[16..24], .little) else 0, .retained_keys = if (raw.len == 32) std.mem.readInt(u64, raw[24..32], .little) else 0, .retention_tracked = raw.len == 32 };
    }

    fn makeIntentMemberKey(alloc: Allocator, txn_id: TxnId, key: []const u8) ![]u8 {
        return try std.mem.concat(alloc, u8, &.{ intent_members_prefix, &txn_id, ":", key });
    }

    fn loadIntentEntries(
        self: *TxnManager,
        alloc: Allocator,
        txn_id: TxnId,
        scan_prefix: []const u8,
    ) ![]backend_scan.OwnedKVPair {
        var read = try self.store.beginRead();
        defer read.abort();
        return self.loadIntentEntriesAt(alloc, txn_id, scan_prefix, &read);
    }

    fn loadIntentEntriesAt(_: *TxnManager, alloc: Allocator, txn_id: TxnId, scan_prefix: []const u8, read: *backend_erased.ReadTxn) ![]backend_scan.OwnedKVPair {
        const intent_keys = (try loadIntentKeysAt(alloc, txn_id, read)) orelse {
            var cursor = try read.openCursor();
            defer cursor.close();
            return backend_scan.scanPrefixCursor(alloc, &cursor, scan_prefix);
        };
        defer freeParticipantList(alloc, intent_keys);
        return loadIntentValues(read, alloc, scan_prefix, intent_keys);
    }

    fn loadIntentRetirementEntries(self: *TxnManager, alloc: Allocator, txn_id: TxnId, prefix: []const u8) ![]backend_scan.OwnedKVPair {
        if (try self.loadIntentKeysOptional(alloc, txn_id)) |keys| {
            defer freeParticipantList(alloc, keys);
            return try intentRetirementEntries(alloc, prefix, keys);
        }
        return try self.scanPrefix(alloc, prefix);
    }

    fn loadIntentEntriesByKeys(
        self: *TxnManager,
        alloc: Allocator,
        scan_prefix: []const u8,
        user_keys: []const []const u8,
    ) ![]backend_scan.OwnedKVPair {
        var probe = try self.store.beginProbe();
        defer probe.abort();
        return loadIntentValues(&probe, alloc, scan_prefix, user_keys);
    }

    fn loadIntentValues(probe: anytype, alloc: Allocator, scan_prefix: []const u8, user_keys: []const []const u8) ![]backend_scan.OwnedKVPair {
        if (user_keys.len == 0) return try alloc.alloc(backend_scan.OwnedKVPair, 0);

        const full_keys = try alloc.alloc([]u8, user_keys.len);
        var full_keys_initialized: usize = 0;
        defer {
            for (full_keys[0..full_keys_initialized]) |key| alloc.free(key);
            alloc.free(full_keys);
        }
        for (user_keys, 0..) |user_key, i| {
            full_keys[i] = try std.mem.concat(alloc, u8, &.{ scan_prefix, user_key });
            full_keys_initialized += 1;
        }
        std.mem.sort([]u8, full_keys, {}, struct {
            fn lessThan(_: void, left: []u8, right: []u8) bool {
                return std.mem.order(u8, left, right) == .lt;
            }
        }.lessThan);

        const key_refs = try alloc.alloc([]const u8, full_keys.len);
        defer alloc.free(key_refs);
        for (full_keys, 0..) |key, i| key_refs[i] = key;
        const values = try alloc.alloc(?[]const u8, full_keys.len);
        defer alloc.free(values);
        @memset(values, null);
        try probe.getManySorted(key_refs, values);

        const entries = try alloc.alloc(backend_scan.OwnedKVPair, full_keys.len);
        var initialized: usize = 0;
        errdefer {
            for (entries[0..initialized]) |entry| {
                alloc.free(entry.key);
                alloc.free(entry.value);
            }
            alloc.free(entries);
        }
        for (values, 0..) |maybe_value, i| {
            // Only externally supplied keys can be stale. A member
            // missing from its own immutable view is inconsistent storage.
            const value = maybe_value orelse return if (@TypeOf(probe) == *backend_erased.ReadTxn)
                error.Corrupted
            else
                error.IntentSnapshotChanged;
            const owned_key = try alloc.dupe(u8, key_refs[i]);
            errdefer alloc.free(owned_key);
            const owned_value = try alloc.dupe(u8, value);
            entries[i] = .{
                .key = owned_key,
                .value = owned_value,
            };
            initialized += 1;
        }
        return entries;
    }

    /// A revision-fenced caller has already materialized these intents. Only
    /// their keys are needed to atomically retire intent rows and locks.
    fn intentRetirementEntries(alloc: Allocator, prefix: []const u8, keys: []const []const u8) ![]backend_scan.OwnedKVPair {
        const entries = try alloc.alloc(backend_scan.OwnedKVPair, keys.len);
        var initialized: usize = 0;
        errdefer {
            for (entries[0..initialized]) |entry| alloc.free(entry.key);
            alloc.free(entries);
        }
        for (keys, 0..) |key, i| {
            entries[i] = .{ .key = try std.mem.concat(alloc, u8, &.{ prefix, key }), .value = &.{} };
            initialized += 1;
        }
        return entries;
    }

    fn scanPrefix(self: *TxnManager, alloc: Allocator, prefix: []const u8) ![]backend_scan.OwnedKVPair {
        return try backend_scan.scanPrefix(alloc, &self.store, prefix);
    }

    fn deleteTransactionMetadata(self: *TxnManager, txn_id: TxnId) !void {
        try self.deleteTransactionMetadataExtraBatch(txn_id, .{});
    }

    fn deleteTransactionMetadataExtraBatch(
        self: *TxnManager,
        txn_id: TxnId,
        extra_batch: MutationExtraBatch,
    ) !void {
        return self.deleteMetadataOrdered(txn_id, extra_batch, false);
    }

    fn deleteMetadataOrdered(self: *TxnManager, txn_id: TxnId, extra_batch: MutationExtraBatch, purge: bool) !void {
        const record_key = makeRecordKey(txn_id);
        const participant_key = makeSidecarKey(participants_prefix, txn_id);
        const resolved_key = makeSidecarKey(resolved_participants_prefix, txn_id);
        const hot_standby_batch_key = makeTransactionReplicationBatchOutboxKey(txn_id);
        const hot_standby_replay_key = makeTransactionReplicationReplayOutboxKey(txn_id);
        const intent_keys_key = makeSidecarKey(intent_keys_prefix, txn_id);
        const schema_lease_key = makeSidecarKey(schema_leases_prefix, txn_id);
        var deletes = std.ArrayListUnmanaged([]const u8).empty;
        defer deletes.deinit(self.alloc);
        const admission_key = makeSidecarKey(intent_admission_prefix, txn_id);
        try deletes.append(self.alloc, &admission_key);
        const decision_key = range_visibility.decisionKey(txn_id);
        const retirement = if (try self.keyExists(&decision_key)) blk: {
            try deletes.append(self.alloc, &decision_key);
            var view = try self.store.beginRead();
            defer view.abort();
            if (purge) break :blk null;
            if (try range_visibility.outcome(&view, txn_id)) |outcome| {
                if (outcome.ordinal == 0) return error.IncompleteDelivery;
            }
            break :blk try Retirement.encode(self.alloc, &view, txn_id);
        } else null;
        defer if (retirement) |bytes| self.alloc.free(bytes);
        const retirement_key = makeSidecarKey(retirement_prefix, txn_id);
        try deletes.appendSlice(self.alloc, &.{ &record_key, &participant_key, &resolved_key, &hot_standby_batch_key, &hot_standby_replay_key, &intent_keys_key, &schema_lease_key });
        try deletes.appendSlice(self.alloc, extra_batch.deletes);
        const member_prefix = makeSidecarKey(participant_index_prefix, txn_id);
        const resolution_prefix = makeSidecarKey(resolved_index_prefix, txn_id);
        const members = try self.scanPrefix(self.alloc, &member_prefix);
        defer backend_scan.freeResults(self.alloc, members);
        const resolutions = try self.scanPrefix(self.alloc, &resolution_prefix);
        defer backend_scan.freeResults(self.alloc, resolutions);
        for (members) |member| try deletes.append(self.alloc, member.key);
        for (resolutions) |resolution| try deletes.append(self.alloc, resolution.key);
        var writes: std.ArrayListUnmanaged(docstore.KVPair) = .empty;
        defer writes.deinit(self.alloc);
        if (retirement) |bytes| try writes.append(self.alloc, .{ .key = &retirement_key, .value = bytes });
        try writes.appendSlice(self.alloc, extra_batch.writes);
        try self.applyBatch(writes.items, deletes.items, null);
    }

    fn saveParticipantSet(self: *TxnManager, comptime prefix: []const u8, txn_id: TxnId, participants: []const []const u8) !void {
        var owned = try self.alloc.alloc([]u8, participants.len);
        defer {
            for (owned) |entry| self.alloc.free(entry);
            self.alloc.free(owned);
        }
        for (participants, 0..) |participant, i| {
            owned[i] = try self.alloc.dupe(u8, participant);
        }
        try self.saveOwnedParticipantSet(prefix, txn_id, owned);
    }

    fn saveOwnedParticipantSet(self: *TxnManager, comptime prefix: []const u8, txn_id: TxnId, participants: []const []u8) !void {
        const key = makeSidecarKey(prefix, txn_id);
        if (participants.len == 0) {
            try self.applyBatch(&.{}, &.{&key}, null);
            return;
        }
        const encoded = try encodeParticipantList(self.alloc, participants);
        defer self.alloc.free(encoded);
        try self.putValue(&key, encoded);
    }

    fn loadParticipantSet(self: *TxnManager, alloc: Allocator, comptime prefix: []const u8, txn_id: TxnId) ![][]u8 {
        const key = makeSidecarKey(prefix, txn_id);
        const raw = self.getAlloc(alloc, &key) catch |err| switch (err) {
            error.NotFound => return alloc.alloc([]u8, 0),
            else => return err,
        };
        defer alloc.free(raw);
        return try decodeParticipantList(alloc, raw);
    }

    pub fn getAlloc(self: *TxnManager, alloc: Allocator, key: []const u8) ![]u8 {
        // These helpers copy one value and release it immediately; none of
        // their callers retain a multi-operation snapshot. On the runtime LSM
        // a bound read clones the mutable memtable, while a probe reads the
        // current tip under the backend lock. In particular, ordinary batch
        // admission calls this for every transaction-intent lock key.
        var txn = try self.store.beginProbe();
        defer txn.abort();
        const value = try txn.get(key);
        return try alloc.dupe(u8, value);
    }

    fn keyExists(self: *TxnManager, key: []const u8) !bool {
        var txn = try self.store.beginProbe();
        defer txn.abort();
        _ = txn.get(key) catch |err| switch (err) {
            error.NotFound => return false,
            else => return err,
        };
        return true;
    }

    fn putValue(self: *TxnManager, key: []const u8, value: []const u8) !void {
        var txn = try self.store.beginWrite();
        errdefer txn.abort();
        try txn.put(key, value);
        try txn.commit();
    }

    fn applyMutationExtraBatch(self: *TxnManager, extra_batch: MutationExtraBatch) !void {
        if (extra_batch.writes.len == 0 and extra_batch.deletes.len == 0) return;
        try self.applyBatch(extra_batch.writes, extra_batch.deletes, null);
    }

    fn applyBatch(self: *TxnManager, writes: []const docstore.KVPair, deletes: []const []const u8, replay: ?ReplayAppend) !void {
        return self.applyBatchWithReservation(writes, deletes, replay, null);
    }

    const ReservationChange = struct { timeline_id: ?TxnId = null, timeline: ?TimelineEffect = null, previous: u64, next: u64 };
    fn applyBatchWithReservation(self: *TxnManager, writes: []const docstore.KVPair, deletes: []const []const u8, replay: ?ReplayAppend, reservation: ?ReservationChange) !void {
        return self.applyBatchWithParticipant(writes, deletes, replay, reservation, null);
    }

    fn applyBatchWithParticipant(self: *TxnManager, writes: []const docstore.KVPair, deletes: []const []const u8, replay: ?ReplayAppend, reservation: ?ReservationChange, participant: ?@import("commit_participant.zig").Participant) !void {
        var batch = try self.store.beginBatch();
        errdefer batch.abort();
        if (participant) |observer| try batch.setCommitParticipant(observer);
        if (reservation) |change| if (change.timeline == null) {
            if (change.timeline_id) |id| try range_visibility.requireUnreserved(&batch, id);
        };
        if (reservation) |change| if (change.timeline) |effect| try effect.stage(self.alloc, &batch, writes, deletes);
        if (reservation) |change| if (change.timeline == null or change.timeline.?.command != .confirm) try retained_effects.replaceReservation(&batch, change.previous, change.next);
        for (deletes) |key| {
            batch.delete(key) catch |err| switch (err) {
                error.NotFound => {},
                else => return err,
            };
        }
        for (writes) |kv| {
            try batch.put(kv.key, kv.value);
        }
        if (replay) |entry| try batch.setReplayOpaque(entry.sequence, entry.payload);
        try batch.commit();
    }

    fn traceWriteIntentSuccess(self: *TxnManager, txn_id: TxnId, intents: []const WriteIntent, predicates: []const VersionPredicate) void {
        const tw = self.trace_writer orelse return;
        emitWriteIntentTrace(self.alloc, tw, txn_id, self.shard_id, "WriteIntentOnShard", intents, predicates, null);
    }

    fn traceWriteIntentFails(self: *TxnManager, txn_id: TxnId, intents: []const WriteIntent, reason: []const u8) void {
        const tw = self.trace_writer orelse return;
        emitWriteIntentTrace(self.alloc, tw, txn_id, self.shard_id, "WriteIntentFails", intents, &.{}, reason);
    }

    fn readTimestamp(self: *TxnManager, key: []const u8) !?u64 {
        const ts_key = try internal_keys.ttlKeyAlloc(self.alloc, key);
        defer self.alloc.free(ts_key);
        const val = self.getAlloc(self.alloc, ts_key) catch |err| switch (err) {
            error.NotFound => return null,
            else => return err,
        };
        defer self.alloc.free(val);
        return @import("ttl.zig").writeVersion(val);
    }
};

fn emitWriteIntentTrace(
    alloc: std.mem.Allocator,
    tw: tracing.AntflyTraceWriter,
    txn_id: TxnId,
    shard_id: []const u8,
    name: []const u8,
    intents: []const WriteIntent,
    predicates: []const VersionPredicate,
    reason: ?[]const u8,
) void {
    // Trace evidence must be complete. Failing the trace-enabled run is safer
    // than silently validating a transaction with omitted keys.
    var write_count: usize = 0;
    for (intents) |intent| {
        if (intent.value != null) write_count += 1;
    }
    const predicate_count = std.math.add(usize, intents.len, predicates.len) catch @panic("transaction trace key count overflow");
    const total = std.math.add(usize, intents.len, predicate_count) catch @panic("transaction trace key count overflow");
    const keys = alloc.alloc([]const u8, total) catch @panic("out of memory collecting transaction trace keys");
    defer alloc.free(keys);
    const write_keys = keys[0..write_count];
    const delete_keys = keys[write_count..intents.len];
    const predicate_keys = keys[intents.len..];
    var wk: usize = 0;
    var dk: usize = 0;
    for (intents) |intent| {
        if (intent.value != null) {
            write_keys[wk] = intent.key;
            wk += 1;
        } else {
            delete_keys[dk] = intent.key;
            dk += 1;
        }
    }
    // TLA+ TxnReadSet also includes write keys because admission checks them
    // for conflicting intents. Keep every explicit predicate and intent key.
    var pk: usize = 0;
    for (predicates) |predicate| {
        predicate_keys[pk] = predicate.key;
        pk += 1;
    }
    for (intents) |intent| {
        predicate_keys[pk] = intent.key;
        pk += 1;
    }
    tw.traceEvent(&.{
        .name = name,
        .txn_id = txn_id,
        .shard_id = shard_id,
        .write_keys = write_keys,
        .delete_keys = delete_keys,
        .predicate_keys = predicate_keys,
        .reason = reason,
    });
}

test "transaction trace retains every key beyond the former 32-key limit" {
    const Capture = struct {
        write_count: usize = 0,
        delete_count: usize = 0,
        predicate_count: usize = 0,
        last_predicate: []const u8 = "",

        fn onTrace(ptr: *anyopaque, event: *const tracing.AntflyTracingEvent) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.write_count = event.write_keys.len;
            self.delete_count = event.delete_keys.len;
            self.predicate_count = event.predicate_keys.len;
            self.last_predicate = event.predicate_keys[event.predicate_keys.len - 1];
        }
    };
    var capture = Capture{};
    const writer = tracing.AntflyTraceWriter{
        .ptr = &capture,
        .vtable = &.{ .trace_event = Capture.onTrace },
    };
    var key_buffers: [65][16]u8 = undefined;
    var intents: [65]WriteIntent = undefined;
    for (&intents, 0..) |*intent, index| {
        const key = try std.fmt.bufPrint(&key_buffers[index], "key-{d}", .{index});
        intent.* = .{ .key = key, .value = if (index % 2 == 0) "value" else null };
    }
    var predicates: [5]VersionPredicate = undefined;
    for (&predicates, 0..) |*predicate, index| predicate.* = .{ .key = intents[index].key };

    emitWriteIntentTrace(std.testing.allocator, writer, @splat(0x42), "local", "WriteIntentOnShard", &intents, &predicates, null);
    try std.testing.expectEqual(@as(usize, 33), capture.write_count);
    try std.testing.expectEqual(@as(usize, 32), capture.delete_count);
    try std.testing.expectEqual(@as(usize, 70), capture.predicate_count);
    try std.testing.expectEqualStrings("key-64", capture.last_predicate);

    emitWriteIntentTrace(std.testing.allocator, writer, @splat(0x42), "local", "WriteIntentFails", &intents, &.{}, "IntentConflict");
    try std.testing.expectEqual(@as(usize, 65), capture.predicate_count);
    try std.testing.expectEqualStrings("key-64", capture.last_predicate);
}

const RuntimeStoreHandle = struct {
    store: backend_erased.Store,
    owned: bool,
};

fn initRuntimeStore(alloc: Allocator, store: anytype) !RuntimeStoreHandle {
    const T = @TypeOf(store);
    if (T == backend_erased.Store) return .{ .store = store, .owned = true };
    if (T == *backend_erased.Store) return .{ .store = store.*, .owned = false };

    switch (@typeInfo(T)) {
        .pointer => |ptr| {
            if (@hasDecl(ptr.child, "backendStore")) {
                return .{
                    .store = try backend_erased.storeFrom(alloc, store.backendStore()),
                    .owned = true,
                };
            }
        },
        else => {
            if (@hasDecl(T, "backendStore")) {
                return .{
                    .store = try backend_erased.storeFrom(alloc, store.backendStore()),
                    .owned = true,
                };
            }
        },
    }
    return .{
        .store = try backend_erased.storeFrom(alloc, store),
        .owned = true,
    };
}

fn makeRecordKey(txn_id: TxnId) [records_prefix.len + 16]u8 {
    var key_buf: [records_prefix.len + 16]u8 = undefined;
    @memcpy(key_buf[0..records_prefix.len], records_prefix);
    @memcpy(key_buf[records_prefix.len..], &txn_id);
    return key_buf;
}

fn makeSidecarKey(comptime prefix: []const u8, txn_id: TxnId) [prefix.len + 16]u8 {
    var key_buf: [prefix.len + 16]u8 = undefined;
    @memcpy(key_buf[0..prefix.len], prefix);
    @memcpy(key_buf[prefix.len..], &txn_id);
    return key_buf;
}

const ParticipantIndex = struct {
    enlisted: u64 = 0,
    resolved: u64 = 0,
    fn decode(bytes: []const u8) !ParticipantIndex {
        if (bytes.len != 17 or bytes[0] != 1) return error.InvalidTxnRecord;
        const result: ParticipantIndex = .{ .enlisted = std.mem.readInt(u64, bytes[1..9], .little), .resolved = std.mem.readInt(u64, bytes[9..17], .little) };
        if (result.resolved > result.enlisted) return error.InvalidTxnRecord;
        return result;
    }
    fn encode(self: ParticipantIndex, bytes: *[17]u8) void {
        bytes[0] = 1;
        std.mem.writeInt(u64, bytes[1..9], self.enlisted, .little);
        std.mem.writeInt(u64, bytes[9..17], self.resolved, .little);
    }
};

fn makeParticipantIndexKey(comptime prefix: []const u8, txn_id: TxnId, participant: []const u8) [prefix.len + 16 + 32]u8 {
    var key: [prefix.len + 16 + 32]u8 = undefined;
    @memcpy(key[0..prefix.len], prefix);
    @memcpy(key[prefix.len..][0..16], &txn_id);
    std.crypto.hash.sha2.Sha256.hash(participant, key[prefix.len + 16 ..][0..32], .{});
    return key;
}

fn resolvedParticipantsInRead(alloc: Allocator, read: anytype, txn_id: TxnId) ![][]u8 {
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const scratch = arena.allocator();
    var names: std.StringHashMapUnmanaged(void) = .empty;
    const legacy_key = makeSidecarKey(resolved_participants_prefix, txn_id);
    const legacy = read.get(&legacy_key) catch |err| switch (err) {
        error.NotFound => null,
        else => return err,
    };
    if (legacy) |bytes| for (try decodeParticipantList(scratch, bytes)) |name| try names.put(scratch, name, {});
    const prefix = makeSidecarKey(resolved_index_prefix, txn_id);
    var cursor = try read.openCursor();
    defer cursor.close();
    var entry = try cursor.seekAtOrAfter(&prefix);
    var count: u64 = 0;
    while (entry) |row| {
        if (!std.mem.startsWith(u8, row.key, &prefix)) break;
        const expected = makeParticipantIndexKey(resolved_index_prefix, txn_id, row.value);
        if (row.value.len == 0 or !std.mem.eql(u8, row.key, &expected)) return error.InvalidTxnRecord;
        try names.put(scratch, try scratch.dupe(u8, row.value), {});
        count += 1;
        entry = try cursor.next();
    }
    const marker_key = makeSidecarKey(participant_index_prefix, txn_id);
    if (read.get(&marker_key)) |bytes| {
        const indexed = try ParticipantIndex.decode(bytes);
        if (count != indexed.resolved or names.count() > indexed.enlisted) return error.InvalidTxnRecord;
    } else |err| {
        // A BEGIN with no indexed acknowledgments can have only a legacy
        // resolution sidecar, or no acknowledgments yet.
        if (err != error.NotFound) return err;
        if (count != 0) return error.InvalidTxnRecord;
    }
    const result = try alloc.alloc([]u8, names.count());
    var initialized: usize = 0;
    errdefer {
        for (result[0..initialized]) |name| alloc.free(name);
        alloc.free(result);
    }
    var it = names.keyIterator();
    for (result) |*name| {
        name.* = try alloc.dupe(u8, it.next().?.*);
        initialized += 1;
    }
    std.mem.sort([]u8, result, {}, struct {
        fn less(_: void, a: []u8, b: []u8) bool {
            return std.mem.order(u8, a, b) == .lt;
        }
    }.less);
    return result;
}

fn readHasPrefix(read: anytype, prefix: []const u8) !bool {
    var cursor = try read.openCursor();
    defer cursor.close();
    const entry = (try cursor.seekAtOrAfter(prefix)) orelse return false;
    return std.mem.startsWith(u8, entry.key, prefix);
}

fn participantListCountInRead(
    read: anytype,
    key: []const u8,
) !usize {
    const raw = read.get(key) catch |err| switch (err) {
        error.NotFound => return 0,
        else => return err,
    };
    if (raw.len < 4) return TxnError.InvalidTxnRecord;
    var count_buf: [4]u8 = undefined;
    @memcpy(&count_buf, raw[0..4]);
    const count: usize = std.mem.readInt(u32, &count_buf, .little);
    var offset: usize = 4;
    for (0..count) |_| {
        if (raw.len - offset < 4) return TxnError.InvalidTxnRecord;
        var len_buf: [4]u8 = undefined;
        @memcpy(&len_buf, raw[offset .. offset + 4]);
        const len: usize = std.mem.readInt(u32, &len_buf, .little);
        offset += 4;
        if (len > raw.len - offset) return TxnError.InvalidTxnRecord;
        offset += len;
    }
    if (offset != raw.len) return TxnError.InvalidTxnRecord;
    return count;
}

pub fn makeTransactionReplicationBatchOutboxKey(txn_id: TxnId) [hot_standby_batch_outbox_prefix.len + 16]u8 {
    return makeSidecarKey(hot_standby_batch_outbox_prefix, txn_id);
}

pub fn makeTransactionReplicationReplayOutboxKey(txn_id: TxnId) [hot_standby_replay_outbox_prefix.len + 16]u8 {
    return makeSidecarKey(hot_standby_replay_outbox_prefix, txn_id);
}

fn applyResolveDecision(record: *TxnRecord, status: TxnStatus, timestamp: u64) TxnError!void {
    switch (record.status) {
        .pending => switch (status) {
            .pending => return TxnError.DecisionConflict,
            .committed => {
                record.status = .committed;
                record.commit_version = timestamp;
                record.finalized_at = timestamp;
            },
            .aborted => {
                record.status = .aborted;
                record.finalized_at = timestamp;
            },
        },
        .committed => switch (status) {
            .pending, .aborted => return TxnError.DecisionConflict,
            .committed => {
                if (record.commit_version == 0) record.commit_version = timestamp;
                if (record.finalized_at == 0) record.finalized_at = record.commit_version;
            },
        },
        .aborted => switch (status) {
            .pending, .committed => return TxnError.DecisionConflict,
            .aborted => {
                if (record.finalized_at == 0) record.finalized_at = timestamp;
            },
        },
    }
}

fn resolveDecisionConflictReason(current: TxnStatus, requested: TxnStatus) []const u8 {
    return switch (current) {
        .pending => switch (requested) {
            .pending => "pending->pending",
            .committed => unreachable,
            .aborted => unreachable,
        },
        .committed => switch (requested) {
            .pending => "committed->pending",
            .committed => unreachable,
            .aborted => "committed->aborted",
        },
        .aborted => switch (requested) {
            .pending => "aborted->pending",
            .committed => "aborted->committed",
            .aborted => unreachable,
        },
    };
}

fn decodeRecord(raw: []const u8) !TxnRecord {
    if (raw.len == txn_record_v7_size) {
        if (raw[53] != 1) return error.InvalidTxnRecord;
        var record = try decodeRecord(raw[0..txn_record_v6_size]);
        record.document_revisions = true;
        return record;
    }
    if (raw.len == txn_record_v6_size) {
        if (raw[49] > 1 or raw[50] > 1 or raw[51] > 1 or raw[52] > 1) return TxnError.InvalidTxnRecord;
        return .{
            .status = @fromBackingInt(@intCast(raw[0])),
            .begin_timestamp = std.mem.readInt(u64, raw[1..9], .little),
            .commit_version = std.mem.readInt(u64, raw[9..17], .little),
            .created_at = std.mem.readInt(u64, raw[17..25], .little),
            .finalized_at = std.mem.readInt(u64, raw[25..33], .little),
            .intent_revision = std.mem.readInt(u64, raw[33..41], .little),
            .replay_sequence = std.mem.readInt(u64, raw[41..49], .little),
            .prepared = raw[49] == 1,
            .coordinator = raw[50] == 1,
            .retain_terminal = raw[51] == 1,
            .intents_resolved = raw[52] == 1,
            .intents_resolved_known = true,
        };
    }
    if (raw.len == txn_record_v5_size) {
        if (raw[49] > 1 or raw[50] > 1 or raw[51] > 1) return TxnError.InvalidTxnRecord;
        return .{
            .status = @fromBackingInt(@intCast(raw[0])),
            .begin_timestamp = std.mem.readInt(u64, raw[1..9], .little),
            .commit_version = std.mem.readInt(u64, raw[9..17], .little),
            .created_at = std.mem.readInt(u64, raw[17..25], .little),
            .finalized_at = std.mem.readInt(u64, raw[25..33], .little),
            .intent_revision = std.mem.readInt(u64, raw[33..41], .little),
            .replay_sequence = std.mem.readInt(u64, raw[41..49], .little),
            .prepared = raw[49] == 1,
            .coordinator = raw[50] == 1,
            .retain_terminal = raw[51] == 1,
        };
    }
    if (raw.len == txn_record_v4_size) {
        if (raw[49] > 1 or raw[50] > 1) return TxnError.InvalidTxnRecord;
        return .{
            .status = @fromBackingInt(@intCast(raw[0])),
            .begin_timestamp = std.mem.readInt(u64, raw[1..9], .little),
            .commit_version = std.mem.readInt(u64, raw[9..17], .little),
            .created_at = std.mem.readInt(u64, raw[17..25], .little),
            .finalized_at = std.mem.readInt(u64, raw[25..33], .little),
            .intent_revision = std.mem.readInt(u64, raw[33..41], .little),
            .replay_sequence = std.mem.readInt(u64, raw[41..49], .little),
            .prepared = raw[49] == 1,
            .coordinator = raw[50] == 1,
            .retain_terminal_known = false,
        };
    }
    if (raw.len == txn_record_v3_size) {
        if (raw[49] > 1) return TxnError.InvalidTxnRecord;
        return .{
            .status = @fromBackingInt(@intCast(raw[0])),
            .begin_timestamp = std.mem.readInt(u64, raw[1..9], .little),
            .commit_version = std.mem.readInt(u64, raw[9..17], .little),
            .created_at = std.mem.readInt(u64, raw[17..25], .little),
            .finalized_at = std.mem.readInt(u64, raw[25..33], .little),
            .intent_revision = std.mem.readInt(u64, raw[33..41], .little),
            .replay_sequence = std.mem.readInt(u64, raw[41..49], .little),
            .prepared = raw[49] == 1,
            .coordinator_known = false,
            .retain_terminal_known = false,
        };
    }
    if (raw.len == txn_record_v2_size) {
        return .{
            .status = @fromBackingInt(@intCast(raw[0])),
            .begin_timestamp = std.mem.readInt(u64, raw[1..9], .little),
            .commit_version = std.mem.readInt(u64, raw[9..17], .little),
            .created_at = std.mem.readInt(u64, raw[17..25], .little),
            .finalized_at = std.mem.readInt(u64, raw[25..33], .little),
            .intent_revision = std.mem.readInt(u64, raw[33..41], .little),
            .replay_sequence = std.mem.readInt(u64, raw[41..49], .little),
            .prepared_known = false,
            .coordinator_known = false,
            .retain_terminal_known = false,
        };
    }
    if (raw.len == txn_record_v1_size) {
        return .{
            .status = @fromBackingInt(@intCast(raw[0])),
            .begin_timestamp = std.mem.readInt(u64, raw[1..9], .little),
            .commit_version = std.mem.readInt(u64, raw[9..17], .little),
            .created_at = std.mem.readInt(u64, raw[17..25], .little),
            .finalized_at = std.mem.readInt(u64, raw[25..33], .little),
            .prepared_known = false,
            .coordinator_known = false,
            .retain_terminal_known = false,
        };
    }
    if (raw.len == txn_record_v0_size) {
        const status: TxnStatus = @fromBackingInt(@intCast(raw[0]));
        const ts = std.mem.readInt(u64, raw[1..9], .little);
        return .{
            .status = status,
            .begin_timestamp = ts,
            .commit_version = if (status == .committed) ts else 0,
            .created_at = std.mem.readInt(u64, raw[9..17], .little),
            .finalized_at = 0,
            .prepared_known = false,
            .coordinator_known = false,
            .retain_terminal_known = false,
        };
    }
    return TxnError.InvalidTxnRecord;
}

fn participantListsEqual(a: []const []const u8, b: []const []const u8) bool {
    if (a.len != b.len) return false;
    for (a, b) |left, right| {
        if (!std.mem.eql(u8, left, right)) return false;
    }
    return true;
}

fn encodeParticipantList(alloc: Allocator, participants: []const []const u8) ![]u8 {
    var total: usize = 4;
    for (participants) |participant| total += 4 + participant.len;
    const buf = try alloc.alloc(u8, total);
    var count_buf: [4]u8 = undefined;
    std.mem.writeInt(u32, &count_buf, @intCast(participants.len), .little);
    @memcpy(buf[0..4], &count_buf);
    var offset: usize = 4;
    for (participants) |participant| {
        var len_buf: [4]u8 = undefined;
        std.mem.writeInt(u32, &len_buf, @intCast(participant.len), .little);
        @memcpy(buf[offset .. offset + 4], &len_buf);
        offset += 4;
        @memcpy(buf[offset .. offset + participant.len], participant);
        offset += participant.len;
    }
    return buf;
}

fn decodeParticipantList(alloc: Allocator, raw: []const u8) ![][]u8 {
    if (raw.len < 4) return TxnError.InvalidTxnRecord;
    var count_buf: [4]u8 = undefined;
    @memcpy(&count_buf, raw[0..4]);
    const count = std.mem.readInt(u32, &count_buf, .little);
    var result = try alloc.alloc([]u8, count);
    var initialized: usize = 0;
    errdefer {
        for (result[0..initialized]) |entry| alloc.free(entry);
        alloc.free(result);
    }

    var offset: usize = 4;
    var i: usize = 0;
    while (i < count) : (i += 1) {
        if (offset + 4 > raw.len) return TxnError.InvalidTxnRecord;
        var len_buf: [4]u8 = undefined;
        @memcpy(&len_buf, raw[offset .. offset + 4]);
        const len = std.mem.readInt(u32, &len_buf, .little);
        offset += 4;
        if (offset + len > raw.len) return TxnError.InvalidTxnRecord;
        result[i] = try alloc.dupe(u8, raw[offset .. offset + len]);
        initialized += 1;
        offset += len;
    }
    return result;
}

pub fn freeParticipantList(alloc: Allocator, items: [][]u8) void {
    for (items) |entry| alloc.free(entry);
    alloc.free(items);
}

fn putVisibleDoc(store: *DocStore, alloc: Allocator, key: []const u8, value: []const u8) !void {
    const store_key = try internal_keys.documentKeyAlloc(alloc, key);
    defer alloc.free(store_key);
    try store.put(store_key, value);
}

fn getVisibleDoc(store: *DocStore, alloc: Allocator, key: []const u8) ![]u8 {
    const store_key = try internal_keys.documentKeyAlloc(alloc, key);
    defer alloc.free(store_key);
    return try store.get(alloc, store_key);
}

fn getVisibleDocRuntime(store: *backend_erased.Store, alloc: Allocator, key: []const u8) ![]u8 {
    const store_key = try internal_keys.documentKeyAlloc(alloc, key);
    defer alloc.free(store_key);
    var txn = try store.beginRead();
    defer txn.abort();
    return try alloc.dupe(u8, try txn.get(store_key));
}

fn readTimestampRuntime(store: *backend_erased.Store, alloc: Allocator, key: []const u8) !?u64 {
    const ts_key = try internal_keys.ttlKeyAlloc(alloc, key);
    defer alloc.free(ts_key);
    var txn = try store.beginRead();
    defer txn.abort();
    const value = txn.get(ts_key) catch |err| switch (err) {
        error.NotFound => return null,
        else => return err,
    };
    if (value.len < 8) return null;
    return std.mem.readInt(u64, value[0..8], .little);
}

fn cleanupTestDir(path: []const u8) void {
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    std.Io.Dir.cwd().deleteTree(io_impl.io(), path) catch {};
}

var temp_test_path_nonce: u64 = 0;

fn tempTestPath(alloc: Allocator, label: []const u8) ![:0]u8 {
    const nonce = @atomicRmw(u64, &temp_test_path_nonce, .Add, 1, .monotonic);
    const path = try std.fmt.allocPrint(alloc, "/tmp/antfly-{s}-{d}-{d}", .{
        label,
        platform_time.monotonicNs(),
        nonce,
    });
    defer alloc.free(path);
    return try alloc.dupeSentinel(u8, path, 0);
}

// ============================================================================
// Tests
// ============================================================================

test "retained transaction reservations survive LSM reopen and guarantee committed resolution at quota" {
    const alloc = std.testing.allocator;
    const path = try tempTestPath(alloc, "txn-retained-reserved");
    defer alloc.free(path);
    defer cleanupTestDir(path);
    const id: TxnId = @splat(73);
    const ns: retained_effects.Namespace = @splat(1);
    // A near-frame-limit transaction remains admissible: reserving a blanket
    // six-times JSON allowance would wrongly reject this before preparation.
    const payload = try alloc.alloc(u8, retained_effects.max_frame_bytes - 1024);
    defer alloc.free(payload);
    @memset(payload, 'x');
    const physical = try internal_keys.documentKeyAlloc(alloc, "reserved");
    defer alloc.free(physical);
    const filler_key = try internal_keys.documentKeyAlloc(alloc, "filler");
    defer alloc.free(filler_key);
    const integrity = @import("db/relational_integrity_contract.zig");
    const address = try integrity.Address.init(@splat(3), "parent");
    const claim_key = address.claimKey();
    const claim_value = try (integrity.Claim{ .tuple = "parent", .parent_table = "parents", .parent_key = "reserved", .schema_version = 1 }).encode(alloc, address);
    defer alloc.free(claim_value);
    const claim_intent: WriteIntent = .{ .key = &claim_key, .value = claim_value };
    var expected_reserved: u64 = 0;
    {
        var backend = try lsm_backend.Backend.open(alloc, path, .{ .flush_threshold_bytes = 1024 * 1024 });
        defer backend.close();
        var store = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
        defer store.close();
        try store.put(&internal_keys.identity_namespace_key, &ns);
        {
            var txn = try store.beginWriteTxn();
            errdefer txn.abort();
            _ = try retained_effects.admit(&txn, ns, 1, @splat(1), retained_effects.max_frame_bytes);
            try txn.commit();
        }
        var manager = try TxnManager.init(alloc, &store);
        defer manager.deinit();
        try manager.initTransaction(id, 1);
        const intent: WriteIntent = .{ .key = "reserved", .value = payload };
        try manager.writeIntents(id, &.{ intent, claim_intent }, &.{});
        expected_reserved = (try manager.loadIntentAdmission(alloc, id)).?.reservation();
        try std.testing.expectEqual(@as(u64, payload.len + physical.len + 16 + 48 + claim_key.len + claim_value.len + 16), expected_reserved);
        // Repeated/duplicate-key prepares replace their credits, not add them.
        try manager.writeIntents(id, &.{ intent, claim_intent, .{ .key = "reserved", .value = "smaller" }, intent }, &.{});
        {
            var read = try store.beginReadTxn();
            defer read.abort();
            try std.testing.expectEqual(expected_reserved, (try retained_effects.loadReservations(&read)).?.bytes);
        }
        const filler = try alloc.alloc(u8, @intCast(retained_effects.max_frame_bytes - expected_reserved - 48 - 16 - filler_key.len));
        defer alloc.free(filler);
        @memset(filler, 'f');
        try store.put(filler_key, filler);
        try std.testing.expectError(error.RetainedEffectsFull, store.put(filler_key, "cannot steal committed credits"));
        const rejected: TxnId = @splat(74);
        try manager.initTransaction(rejected, 2);
        try std.testing.expectError(error.RetainedEffectsFull, manager.writeIntents(rejected, &.{.{ .key = "another", .value = "x" }}, &.{}));
        try manager.checkOrdinaryWriteConflict("another");
        try std.testing.expect(!(try manager.loadTransactionRecord(rejected)).prepared);
    }
    {
        var backend = try lsm_backend.Backend.open(alloc, path, .{ .flush_threshold_bytes = 1024 * 1024 });
        defer backend.close();
        var store = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
        defer store.close();
        var manager = try TxnManager.init(alloc, &store);
        defer manager.deinit();
        try manager.resolveIntents(id, .committed, 1234);
        try manager.resolveIntents(id, .committed, 1234);
        var read = try store.beginReadTxn();
        defer read.abort();
        try std.testing.expectEqualSlices(u8, payload, try read.get(physical));
        try std.testing.expectEqualSlices(u8, claim_value, try read.get(&claim_key));
        try std.testing.expectEqual(@as(u64, 0), (try retained_effects.loadReservations(&read)).?.bytes);
        const state = (try retained_effects.load(&read)).?;
        try std.testing.expectEqual(@as(u64, 2), state.latest);
        try std.testing.expectEqual(@as(u64, retained_effects.max_frame_bytes), state.retained_bytes);
        var reader = (try retained_effects.read(&read, ns, 1, @splat(1), 1)).?;
        const claim_effect = (try reader.next()).?;
        try std.testing.expect(claim_effect.isIntegrity());
        try std.testing.expectEqualSlices(u8, claim_value, claim_effect.value.?);
        try std.testing.expectEqual(@as(u64, 0), claim_effect.timestamp);
        const effect = (try reader.next()).?;
        try std.testing.expectEqual(@as(u64, 1234), effect.timestamp);
        try std.testing.expect(try reader.next() == null);
    }
}

test "retained transaction reservations admit existing prepares release abort and fence untracked roots" {
    const alloc = std.testing.allocator;
    var backend = mem_backend.Backend.init(alloc, .{});
    defer backend.close();
    var store = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
    defer store.close();
    var manager = try TxnManager.init(alloc, &store);
    defer manager.deinit();
    const ns: retained_effects.Namespace = @splat(2);
    try store.put(&internal_keys.identity_namespace_key, &ns);
    const id: TxnId = @splat(5);
    try manager.initTransaction(id, 1);
    try manager.writeIntents(id, &.{.{ .key = "existing", .value = "before admission" }}, &.{});
    {
        var txn = try store.beginWriteTxn();
        errdefer txn.abort();
        _ = try retained_effects.admit(&txn, ns, 1, @splat(1), retained_effects.default_limit);
        try txn.commit();
    }
    try manager.resolveIntents(id, .aborted, 2);
    {
        var txn = try store.beginReadTxn();
        defer txn.abort();
        try std.testing.expectEqual(@as(u64, 0), (try retained_effects.loadReservations(&txn)).?.bytes);
        try std.testing.expectEqual(@as(u64, 0), (try retained_effects.load(&txn)).?.latest);
    }
    // Simulate a released pre-accounting prepared root. One prefix probe must
    // deny source admission, never scan or silently evict the prepared vote.
    {
        var txn = try store.beginWriteTxn();
        errdefer txn.abort();
        try retained_effects.release(&txn, ns, 1, @splat(1));
        try txn.delete(retained_effects.reservation_key);
        try txn.put(intents_prefix ++ "old", "untracked");
        try txn.commit();
    }
    {
        var txn = try store.beginWriteTxn();
        defer txn.abort();
        try std.testing.expectError(error.RetainedEffectsFull, retained_effects.admit(&txn, ns, 2, @splat(2), retained_effects.default_limit));
    }
    try store.delete(intents_prefix ++ "old");
    {
        var txn = try store.beginWriteTxn();
        errdefer txn.abort();
        _ = try retained_effects.admit(&txn, ns, 2, @splat(2), retained_effects.default_limit);
        try txn.commit();
    }
}

test "retained transaction vector credits replace exactly and survive reopen before abort" {
    const alloc = std.testing.allocator;
    const path = try tempTestPath(alloc, "txn-vector-reserved");
    defer alloc.free(path);
    defer cleanupTestDir(path);
    const id: TxnId = @splat(76);
    const intent: WriteIntent = .{ .key = "row", .value = "{}", .retained_artifact_bytes = 256, .retained_artifact_keys = 2 };
    const expected = 48 + try retainedIntentBytes(alloc, intent);
    {
        var backend = try lsm_backend.Backend.open(alloc, path, .{});
        defer backend.close();
        var store = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
        defer store.close();
        try store.put(&internal_keys.identity_namespace_key, &@as(retained_effects.Namespace, @splat(1)));
        var manager = try TxnManager.init(alloc, &store);
        defer manager.deinit();
        try manager.initTransaction(id, 1);
        try manager.writeIntents(id, &.{intent}, &.{});
        var smaller = intent;
        smaller.retained_artifact_bytes = 64;
        smaller.retained_artifact_keys = 1;
        try manager.writeIntents(id, &.{ smaller, intent, intent }, &.{});
        const admission = (try manager.loadIntentAdmission(alloc, id)).?;
        try std.testing.expectEqual(expected, admission.reservation());
        try std.testing.expectEqual(@as(u64, 3), admission.retained_keys);
    }
    {
        var backend = try lsm_backend.Backend.open(alloc, path, .{});
        defer backend.close();
        var store = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
        defer store.close();
        var manager = try TxnManager.init(alloc, &store);
        defer manager.deinit();
        try std.testing.expectEqual(expected, (try manager.loadIntentAdmission(alloc, id)).?.reservation());
        try manager.resolveIntents(id, .aborted, 2);
        var read = try store.beginReadTxn();
        defer read.abort();
        try std.testing.expectEqual(@as(u64, 0), (try retained_effects.loadReservations(&read)).?.bytes);
    }
}

test "retained transaction byte bounds count exact physical rows without parsing ordinary values" {
    var tiny: [1]u8 = undefined;
    var fixed = std.heap.FixedBufferAllocator.init(&tiny);
    const raw: WriteIntent = .{ .key = "binary\x00key", .value = "{\"number\":9007199254740993}" };
    try std.testing.expectEqual(@as(u64, raw.value.?.len + 16 + 2 + internal_keys.encodedComponentLen(raw.key)), try retainedIntentBytes(fixed.allocator(), raw));
    const typed: WriteIntent = .{ .key = "row", .value = "sidecar", .prepared_row = "already encoded defaults and generated values" };
    try std.testing.expectEqual(@as(u64, typed.prepared_row.?.len + 23), try retainedIntentBytes(fixed.allocator(), typed));
    const address = try @import("db/relational_integrity_contract.zig").Address.init(@splat(1), "parent");
    const claim_key = address.claimKey();
    // Physical integrity keys are already encoded; neither JSON parsing nor
    // primary-key escaping belongs in their exact prepared reservation.
    const claim: WriteIntent = .{ .key = &claim_key, .value = "binary\x00\\_edges" };
    try std.testing.expectEqual(@as(u64, 16 + claim_key.len + claim.value.?.len), try retainedIntentBytes(fixed.allocator(), claim));
    try std.testing.expectEqual(@as(u64, 16 + claim_key.len), try retainedIntentBytes(fixed.allocator(), .{ .key = &claim_key, .value = null }));
    const special: WriteIntent = .{ .key = "row", .value = "{\"_edges\":[],\"literal\":\"\\u000b\\u2028\\\\\"}" };
    try std.testing.expect((try retainedIntentBytes(std.testing.allocator, special)) >= special.value.?.len + 23);
    for ([_][]const u8{
        "\x00\x00__metadata__:relational_integrity_activation",
        "\x00\x00__metadata__:relational_integrity_retirement",
        "\x00\x00__metadata__:relational_integrity_generation_retirement",
        "\x00\x00__metadata__:restore_staging_owner",
    }) |key| try std.testing.expectEqual(@as(u64, 0), try retainedIntentBytes(fixed.allocator(), .{ .key = key, .value = "binary\x00\\_edges" }));
}

test "transaction cumulative admission is atomic and membership metadata is incremental" {
    const alloc = std.testing.allocator;
    const path = try tempTestPath(alloc, "txn-admission");
    defer alloc.free(path);
    defer cleanupTestDir(path);
    var store = try DocStore.open(alloc, path, .{});
    defer store.close();
    var mgr = try TxnManager.init(alloc, &store);
    defer mgr.deinit();
    const txn: TxnId = @splat(19);
    try mgr.initTransaction(txn, 100);
    const first: WriteIntent = .{ .key = "a", .value = "value" };
    const cost = try intentAdmissionBytes(first);
    const limit: MutationExtraBatch = .{ .max_intent_admission_bytes = cost * 2 };
    try mgr.writeIntentsExtraBatch(txn, &.{first}, &.{}, limit);
    try mgr.writeIntentsExtraBatch(txn, &.{.{ .key = "b", .value = "value" }}, &.{}, limit);
    const before = try mgr.loadIntentAdmission(alloc, txn);
    const revision = (try mgr.loadTransactionRecord(txn)).intent_revision;
    try std.testing.expectError(error.TransactionTooLarge, mgr.writeIntentsExtraBatch(txn, &.{.{ .key = "c", .value = "value" }}, &.{}, limit));
    try std.testing.expectEqualDeep(before, try mgr.loadIntentAdmission(alloc, txn));
    try std.testing.expectEqual(revision, (try mgr.loadTransactionRecord(txn)).intent_revision);
    try mgr.checkOrdinaryWriteConflict("c");
    // Retries do not double-charge, including after a configured limit drops.
    try mgr.writeIntentsExtraBatch(txn, &.{first}, &.{}, .{ .max_intent_admission_bytes = 1 });
    try std.testing.expectEqualDeep(before, try mgr.loadIntentAdmission(alloc, txn));
    try mgr.writeIntentsExtraBatch(txn, &.{.{ .key = "a", .value = null }}, &.{}, limit);
    const reduced = (try mgr.loadIntentAdmission(alloc, txn)).?;
    try std.testing.expectEqual(@as(u64, 2), reduced.count);
    try std.testing.expect(reduced.bytes < before.?.bytes);
    // There is no growing whole-key-list value for newly prepared transactions.
    const legacy_key = makeSidecarKey(intent_keys_prefix, txn);
    try std.testing.expectError(error.NotFound, mgr.getAlloc(alloc, &legacy_key));
    const header_key = makeSidecarKey(intent_admission_prefix, txn);
    const header = try mgr.getAlloc(alloc, &header_key);
    defer alloc.free(header);
    try std.testing.expectEqual(@as(usize, 32), header.len);
    try mgr.resolveIntents(txn, .aborted, 200);
    try std.testing.expectEqual(@as(?IntentAdmission, null), try mgr.loadIntentAdmission(alloc, txn));
    const member_key = try TxnManager.makeIntentMemberKey(alloc, txn, "a");
    defer alloc.free(member_key);
    try std.testing.expectError(error.NotFound, mgr.getAlloc(alloc, member_key));
}

test "transaction admission counts retained payload rather than a JSON expansion estimate" {
    const payload = try std.testing.allocator.alloc(u8, 3 * 1024 * 1024);
    defer std.testing.allocator.free(payload);
    const cost = try intentAdmissionBytes(.{ .key = "row", .value = payload, .prepared_row = payload });
    try std.testing.expect(cost >= 2 * payload.len);
    try std.testing.expect(cost < 2 * payload.len + 8192);
}

test "transaction admission rejects before copying payloads and coalesces duplicate keys" {
    const alloc = std.testing.allocator;
    var backend = mem_backend.Backend.init(alloc, .{});
    defer backend.close();
    var runtime = try backend.runtimeStore(alloc, .{});
    defer runtime.deinit();
    var manager = try TxnManager.init(alloc, &runtime);
    defer manager.deinit();
    const txn: TxnId = @splat(29);
    try manager.initTransaction(txn, 100);
    const payload = try alloc.alloc(u8, 1024 * 1024);
    defer alloc.free(payload);
    @memset(payload, 'x');
    var buffer: [64 * 1024]u8 = undefined;
    var fixed = std.heap.FixedBufferAllocator.init(&buffer);
    manager.alloc = fixed.allocator();
    defer manager.alloc = alloc;
    const limit: MutationExtraBatch = .{ .max_intent_admission_bytes = 8192 };
    try std.testing.expectError(error.TransactionTooLarge, manager.writeIntentsExtraBatch(txn, &.{.{ .key = "a", .value = payload }}, &.{}, limit));
    try manager.writeIntentsExtraBatch(txn, &.{ .{ .key = "a", .value = payload }, .{ .key = "a", .value = "small" } }, &.{}, limit);
    var snapshot = try manager.collectIntentBatch(alloc, txn);
    defer snapshot.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 1), snapshot.writes.len);
    try std.testing.expectEqualStrings("small", snapshot.writes[0].value);
}

test "transaction intent admission releases failed allocations before voting" {
    const Check = struct {
        fn run(failing: Allocator) !void {
            const alloc = std.testing.allocator;
            var backend = mem_backend.Backend.init(alloc, .{});
            defer backend.close();
            var runtime = try backend.runtimeStore(alloc, .{});
            defer runtime.deinit();
            var mgr = try TxnManager.init(alloc, &runtime);
            defer mgr.deinit();
            const txn: TxnId = @splat(31);
            try mgr.initTransaction(txn, 100);
            mgr.alloc = failing;
            defer mgr.alloc = alloc;
            try mgr.writeIntentsExtraBatch(txn, &.{.{ .key = "row", .value = "{}", .prepared_row = "physical" }}, &.{}, .{ .max_intent_admission_bytes = 8192 });
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Check.run, .{});
}

test "transaction journal refuses to lose unprepared JSON null typing" {
    const alloc = std.testing.allocator;
    var backend = mem_backend.Backend.init(alloc, .{});
    defer backend.close();
    var runtime = try backend.runtimeStore(alloc, .{});
    defer runtime.deinit();
    var mgr = try TxnManager.init(alloc, &runtime);
    defer mgr.deinit();
    const txn: TxnId = @splat(32);
    try mgr.initTransaction(txn, 100);
    try std.testing.expectError(error.PreparedIntentRequiresMaterialization, mgr.writeIntents(txn, &.{.{ .key = "row", .value = "{\"j\":null}", .json_null_fields = &.{"j"} }}, &.{}));
    // Once the native AROW exists, its bitmap is the durable authority.
    try mgr.writeIntents(txn, &.{.{ .key = "row", .value = "{}", .json_null_fields = &.{"j"}, .prepared_row = "physical" }}, &.{});
}

test "transaction abort retires large intents without loading their payloads" {
    const alloc = std.testing.allocator;
    var backend = mem_backend.Backend.init(alloc, .{});
    defer backend.close();
    var runtime = try backend.runtimeStore(alloc, .{});
    defer runtime.deinit();
    var mgr = try TxnManager.init(alloc, &runtime);
    defer mgr.deinit();
    const txn: TxnId = @splat(32);
    try mgr.initTransaction(txn, 100);
    const payload = try alloc.alloc(u8, 1024 * 1024);
    defer alloc.free(payload);
    @memset(payload, 'x');
    try mgr.writeIntents(txn, &.{.{ .key = "row", .value = payload }}, &.{});
    var buffer: [64 * 1024]u8 = undefined;
    var fixed = std.heap.FixedBufferAllocator.init(&buffer);
    mgr.alloc = fixed.allocator();
    defer mgr.alloc = alloc;
    try mgr.resolveIntents(txn, .aborted, 200);
    try std.testing.expect(!(try mgr.hasIntents(txn)));
}

test "transaction admission converts released document manifests once" {
    const alloc = std.testing.allocator;
    var backend = mem_backend.Backend.init(alloc, .{});
    defer backend.close();
    var runtime = try backend.runtimeStore(alloc, .{});
    defer runtime.deinit();
    var mgr = try TxnManager.init(alloc, &runtime);
    defer mgr.deinit();
    const txn: TxnId = @splat(33);
    try mgr.initTransaction(txn, 100);
    try mgr.writeIntents(txn, &.{.{ .key = "old", .value = "first" }}, &.{});
    const header_key = makeSidecarKey(intent_admission_prefix, txn);
    const member_key = try TxnManager.makeIntentMemberKey(alloc, txn, "old");
    defer alloc.free(member_key);
    const legacy_key = makeSidecarKey(intent_keys_prefix, txn);
    const legacy_value = try encodeParticipantList(alloc, &.{"old"});
    defer alloc.free(legacy_value);
    try mgr.applyBatch(&.{.{ .key = &legacy_key, .value = legacy_value }}, &.{ &header_key, member_key }, null);
    try mgr.writeIntents(txn, &.{.{ .key = "new", .value = "second" }}, &.{});
    try std.testing.expectEqual(@as(u64, 2), (try mgr.loadIntentAdmission(alloc, txn)).?.count);
    try mgr.writeIntents(txn, &.{.{ .key = "old", .value = "replacement" }}, &.{});
    var snapshot = try mgr.collectIntentBatch(alloc, txn);
    defer snapshot.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 2), snapshot.writes.len);
    try mgr.resolveIntents(txn, .committed, 200);
    const value = try getVisibleDocRuntime(&mgr.store, alloc, "old");
    defer alloc.free(value);
    try std.testing.expectEqualStrings("replacement", value);
}

test "transaction prepared envelope preserves borrowed logical and physical views" {
    const bytes = [_]u8{ 2, 2, 0, 0, 0, '{', '}', 'A', 'R', 'O', 'W' };
    const decoded = try IntentValue.decode(&bytes);
    try std.testing.expectEqualStrings("{}", decoded.value.?);
    try std.testing.expectEqualStrings("AROW", decoded.prepared_row.?);
    try std.testing.expect(decoded.value.?.ptr == bytes[5..].ptr);
    try std.testing.expectError(error.InvalidTxnRecord, IntentValue.decode(bytes[0..6]));
    try std.testing.expectError(error.InvalidTxnRecord, IntentValue.decode(&.{ 1, 0 }));
    try std.testing.expectError(error.InvalidTxnRecord, IntentValue.decode(&.{3}));
}

test "transaction init + commit" {
    const alloc = std.testing.allocator;
    const path = try tempTestPath(alloc, "txn-commit");
    defer alloc.free(path);
    cleanupTestDir(path);
    var store = try DocStore.open(alloc, path, .{});
    defer store.close();
    defer cleanupTestDir(path);

    var mgr = try TxnManager.init(alloc, &store);
    defer mgr.deinit();
    const txn_id: TxnId = .{ 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16 };
    const ts: u64 = 1000;

    try mgr.initTransaction(txn_id, ts);
    try std.testing.expectEqual(TxnStatus.pending, try mgr.getTransactionStatus(txn_id));

    // Write intent
    try mgr.writeIntents(txn_id, &.{
        .{ .key = "doc1", .value = "hello world" },
    }, &.{});

    // Value should NOT be visible at real key yet
    _ = getVisibleDoc(&store, alloc, "doc1") catch |err| {
        try std.testing.expect(err == error.NotFound);
    };

    // Commit
    try mgr.resolveIntents(txn_id, .committed, ts + 1);
    try std.testing.expectEqual(TxnStatus.committed, try mgr.getTransactionStatus(txn_id));
    try std.testing.expectEqual(ts + 1, try mgr.getCommitVersion(txn_id));

    // Now value should be visible
    const val = try getVisibleDoc(&store, alloc, "doc1");
    defer alloc.free(val);
    try std.testing.expectEqualStrings("hello world", val);

    // Timestamp should be written
    const doc_ts = try ttl.readTimestamp(&store, alloc, "doc1");
    try std.testing.expect(doc_ts != null);
    try std.testing.expectEqual(ts + 1, doc_ts.?);
}

test "transaction manager works with memory backend store" {
    const alloc = std.testing.allocator;
    var backend = mem_backend.Backend.init(alloc, .{});
    defer backend.close();

    var runtime = try backend.runtimeStore(alloc, .{ .name = "docs" });
    defer runtime.deinit();
    var mgr = try TxnManager.init(alloc, &runtime);
    defer mgr.deinit();

    const txn_id: TxnId = .{ 4, 3, 2, 1, 9, 8, 7, 6, 5, 4, 3, 2, 1, 0, 1, 2 };
    const ts: u64 = 42_000;

    try mgr.initTransaction(txn_id, ts);
    try mgr.writeIntents(txn_id, &.{
        .{ .key = "doc_mem", .value = "hello mem" },
    }, &.{});

    _ = getVisibleDocRuntime(&mgr.store, alloc, "doc_mem") catch |err| {
        try std.testing.expect(err == error.NotFound);
    };

    try mgr.resolveIntents(txn_id, .committed, ts + 1);

    const value = try getVisibleDocRuntime(&mgr.store, alloc, "doc_mem");
    defer alloc.free(value);
    try std.testing.expectEqualStrings("hello mem", value);
    try std.testing.expectEqual(@as(?u64, ts + 1), try readTimestampRuntime(&mgr.store, alloc, "doc_mem"));
}

test "transaction manager works with lsm backend store" {
    const alloc = std.testing.allocator;
    var backend = lsm_backend.Backend.init(alloc, .{ .flush_threshold = 2 });
    defer backend.close();

    var runtime = try backend.runtimeStore(alloc, .{ .name = "docs" });
    defer runtime.deinit();
    var mgr = try TxnManager.init(alloc, &runtime);
    defer mgr.deinit();

    const txn_id: TxnId = .{ 6, 5, 4, 3, 2, 1, 9, 8, 7, 6, 5, 4, 3, 2, 1, 0 };
    const ts: u64 = 52_000;

    try mgr.initTransaction(txn_id, ts);
    try mgr.writeIntents(txn_id, &.{
        .{ .key = "doc_lsm", .value = "hello lsm" },
    }, &.{});

    _ = getVisibleDocRuntime(&mgr.store, alloc, "doc_lsm") catch |err| {
        try std.testing.expect(err == error.NotFound);
    };

    try mgr.resolveIntents(txn_id, .committed, ts + 1);

    const value = try getVisibleDocRuntime(&mgr.store, alloc, "doc_lsm");
    defer alloc.free(value);
    try std.testing.expectEqualStrings("hello lsm", value);
    try std.testing.expectEqual(@as(?u64, ts + 1), try readTimestampRuntime(&mgr.store, alloc, "doc_lsm"));
}

test "transaction record preserves begin timestamp separately from commit version" {
    const alloc = std.testing.allocator;
    const path = try tempTestPath(alloc, "txn-record-versions");
    defer alloc.free(path);
    cleanupTestDir(path);
    var store = try DocStore.open(alloc, path, .{});
    defer store.close();
    defer cleanupTestDir(path);

    var mgr = try TxnManager.init(alloc, &store);
    defer mgr.deinit();
    const txn_id: TxnId = .{ 8, 7, 6, 5, 4, 3, 2, 1, 0, 9, 8, 7, 6, 5, 4, 3 };
    const begin_ts: u64 = 5_000;
    const commit_ts: u64 = 6_000;

    try mgr.initTransaction(txn_id, begin_ts);
    try mgr.writeIntents(txn_id, &.{
        .{ .key = "doc_versioned", .value = "value" },
    }, &.{});
    try mgr.resolveIntents(txn_id, .committed, commit_ts);

    const raw = try store.get(alloc, &makeRecordKey(txn_id));
    defer alloc.free(raw);
    const record = try decodeRecord(raw);
    try std.testing.expectEqual(begin_ts, record.begin_timestamp);
    try std.testing.expectEqual(commit_ts, record.commit_version);
    try std.testing.expectEqual(commit_ts, record.visibleVersion());
    try std.testing.expectEqual(commit_ts, record.finalized_at);
}

test "transaction intent snapshot owns one payload copy and retirement reads only keys" {
    const alloc = std.testing.allocator;
    const path = try tempTestPath(alloc, "txn-owned-snapshot");
    defer alloc.free(path);
    cleanupTestDir(path);
    var store = try DocStore.open(alloc, path, .{});
    defer store.close();
    defer cleanupTestDir(path);
    var mgr = try TxnManager.init(alloc, &store);
    defer mgr.deinit();
    const txn_id: TxnId = @splat(17);
    try mgr.initTransaction(txn_id, 100);
    const payload = try alloc.alloc(u8, 256 * 1024);
    defer alloc.free(payload);
    @memset(payload, 'x');
    try mgr.writeIntentsExtraBatch(txn_id, &.{.{ .key = "row", .value = payload }}, &.{}, .{ .schema_binding = .{ .version = 1 } });
    try std.testing.expect(try mgr.hasSchemaLeases());
    try std.testing.expectError(error.SchemaInUse, mgr.writeIntentsExtraBatch(txn_id, &.{}, &.{}, .{ .schema_binding = .{ .version = 2 } }));

    const scratch = try alloc.alloc(u8, payload.len + 32 * 1024);
    defer alloc.free(scratch);
    var fixed = std.heap.FixedBufferAllocator.init(scratch);
    var snapshot = try mgr.collectIntentBatch(fixed.allocator(), txn_id);
    try std.testing.expectEqualSlices(u8, payload, snapshot.writes[0].value);
    try std.testing.expectEqual(snapshot.owned_entries.?[0].value.ptr + 1, snapshot.writes[0].value.ptr);
    try std.testing.expectEqual(@as(?u32, 1), snapshot.schema_binding.?.version);
    const revision = snapshot.revision;
    snapshot.deinit(fixed.allocator());

    const Check = struct {
        fn run(failing: Allocator, manager: *TxnManager, id: TxnId) !void {
            var captured = try manager.collectIntentBatch(failing, id);
            defer captured.deinit(failing);
        }
    };
    try std.testing.checkAllAllocationFailures(alloc, Check.run, .{ &mgr, txn_id });

    // Even a 256 KiB intent can retire in a 32 KiB working set: no payload
    // reads/copies are permitted once the caller supplies a fenced snapshot.
    var retirement = std.heap.FixedBufferAllocator.init(scratch[0 .. 32 * 1024]);
    mgr.alloc = retirement.allocator();
    defer mgr.alloc = alloc;
    _ = try mgr.resolveIntentsWithExtraBatch(txn_id, .committed, 200, .{
        .expected_intent_revision = revision,
        .known_intent_keys = &.{"row"},
        .skip_all_intent_application = true,
        .writes = &.{.{ .key = "resolved", .value = "ok" }},
    });
    try std.testing.expect(!try mgr.hasSchemaLeases());
    try std.testing.expect(!try mgr.hasIntents(txn_id));
}

test "transaction protocol fences begin prepare snapshot and idempotent resolution" {
    const alloc = std.testing.allocator;
    const path = try tempTestPath(alloc, "txn-protocol-fencing");
    defer alloc.free(path);
    defer cleanupTestDir(path);
    var store = try DocStore.open(alloc, path, .{});
    defer store.close();
    var manager = try TxnManager.init(alloc, &store);
    defer manager.deinit();
    try verifyIntentRetirement(&manager);
}

test "transaction protocol fences begin prepare snapshot and idempotent resolution on Lite" {
    const alloc = std.testing.allocator;
    const path = try tempTestPath(alloc, "txn-protocol-lite");
    defer alloc.free(path);
    defer cleanupTestDir(path);
    var store = try @import("lite/docstore.zig").Store.create(alloc, path, true);
    defer store.close();
    var runtime = try store.runtimeStore(alloc);
    defer runtime.deinit();
    var manager = try TxnManager.init(alloc, &runtime);
    defer manager.deinit();
    try verifyIntentRetirement(&manager);
}

fn verifyIntentRetirement(mgr: *TxnManager) !void {
    const alloc = std.testing.allocator;
    const txn_id: TxnId = .{ 9, 8, 7, 6, 5, 4, 3, 2, 1, 0, 1, 2, 3, 4, 5, 6 };

    try mgr.initTransactionWithParticipants(txn_id, 10_000, &.{ "docs:1", "docs:2" });
    try mgr.initTransactionWithParticipants(txn_id, 10_000, &.{ "docs:1", "docs:2" });
    try std.testing.expectError(TxnError.DecisionConflict, mgr.initTransactionWithParticipants(txn_id, 10_000, &.{"docs:1"}));

    try mgr.writeIntents(txn_id, &.{.{ .key = "doc:a", .value = "a" }}, &.{});
    var initial = try mgr.store.beginRead();
    defer initial.abort();
    var first_snapshot = try mgr.collectIntentBatch(alloc, txn_id);
    defer first_snapshot.deinit(alloc);
    try mgr.writeIntents(txn_id, &.{.{ .key = "doc:b", .value = "b" }}, &.{});
    try std.testing.expectError(error.Corrupted, TxnManager.loadIntentValues(&initial, alloc, "missing:", &.{"absent"}));
    var earlier = try mgr.collectIntentBatchAt(alloc, txn_id, &initial);
    defer earlier.deinit(alloc);
    try std.testing.expectEqual(first_snapshot.revision, earlier.revision);
    try std.testing.expectEqual(1, earlier.writes.len);
    try std.testing.expectEqualStrings("doc:a", earlier.writes[0].key);
    try std.testing.expectError(error.IntentSnapshotChanged, mgr.validateIntentSnapshot(txn_id, first_snapshot.revision));
    try std.testing.expectError(error.IntentSnapshotChanged, mgr.resolveIntentsWithExtraBatch(
        txn_id,
        .committed,
        11_000,
        .{ .expected_intent_revision = first_snapshot.revision },
    ));

    var held = try mgr.store.beginRead();
    defer held.abort();
    var final_snapshot = try mgr.collectIntentBatch(alloc, txn_id);
    defer final_snapshot.deinit(alloc);
    const committed = try mgr.resolveIntentsWithExtraBatch(txn_id, .committed, 11_000, .{
        .expected_intent_revision = final_snapshot.revision,
        .replay = .{ .sequence = 7, .payload = "opaque" },
    });
    // A resolver that started before retirement must see all original
    // members even after a competing resolver has removed them.
    var prior = try mgr.collectIntentBatchAt(alloc, txn_id, &held);
    defer prior.deinit(alloc);
    try std.testing.expectEqual(final_snapshot.revision, prior.revision);
    try std.testing.expectEqual(2, prior.writes.len);
    for (final_snapshot.writes, prior.writes) |expected, actual| {
        try std.testing.expectEqualStrings(expected.key, actual.key);
        try std.testing.expectEqualStrings(expected.value, actual.value);
    }
    var current = try mgr.collectIntentBatch(alloc, txn_id);
    defer current.deinit(alloc);
    try std.testing.expectEqual(0, current.writes.len);
    try std.testing.expectEqual(0, current.deletes.len);
    try std.testing.expect(committed.applied);
    try std.testing.expectEqual(@as(u64, 7), committed.replay_sequence);

    try std.testing.expectError(TxnError.DecisionConflict, mgr.writeIntents(txn_id, &.{.{ .key = "doc:c", .value = "c" }}, &.{}));
    try std.testing.expectError(TxnError.DecisionConflict, mgr.initTransactionWithParticipants(txn_id, 10_000, &.{ "docs:1", "docs:2" }));
    const repeated = try mgr.resolveIntentsWithExtraBatch(txn_id, .committed, 11_000, .{
        .expected_intent_revision = final_snapshot.revision,
    });
    try std.testing.expect(!repeated.applied);
    try std.testing.expectEqual(@as(u64, 7), repeated.replay_sequence);
}

test "transaction resolution supports allocation-free and indexed intent filtering" {
    const alloc = std.testing.allocator;
    const path = try tempTestPath(alloc, "txn-resolution-filtering");
    defer alloc.free(path);
    cleanupTestDir(path);
    var store = try DocStore.open(alloc, path, .{});
    defer store.close();
    defer cleanupTestDir(path);

    var mgr = try TxnManager.init(alloc, &store);
    defer mgr.deinit();

    const skip_all_txn: TxnId = .{ 1, 1, 1, 1, 1, 1, 1, 1, 2, 2, 2, 2, 2, 2, 2, 2 };
    try mgr.initTransaction(skip_all_txn, 1_000);
    try mgr.writeIntents(skip_all_txn, &.{
        .{ .key = "doc:all-a", .value = "legacy-a" },
        .{ .key = "doc:all-b", .value = "legacy-b" },
    }, &.{});
    _ = try mgr.resolveIntentsWithExtraBatch(skip_all_txn, .committed, 2_000, .{
        .writes = &.{.{ .key = "materialized:all", .value = "packed" }},
        .skip_all_intent_application = true,
    });
    try std.testing.expectError(error.NotFound, getVisibleDoc(&store, alloc, "doc:all-a"));
    try std.testing.expectError(error.NotFound, getVisibleDoc(&store, alloc, "doc:all-b"));
    const materialized = try store.get(alloc, "materialized:all");
    defer alloc.free(materialized);
    try std.testing.expectEqualStrings("packed", materialized);
    try mgr.checkOrdinaryWriteConflict("doc:all-a");
    try mgr.checkOrdinaryWriteConflict("doc:all-b");

    const selective_txn: TxnId = .{ 3, 3, 3, 3, 3, 3, 3, 3, 4, 4, 4, 4, 4, 4, 4, 4 };
    try mgr.initTransaction(selective_txn, 3_000);
    try mgr.writeIntents(selective_txn, &.{
        .{ .key = "doc:select-a", .value = "a" },
        .{ .key = "doc:select-b", .value = "b" },
        .{ .key = "doc:select-c", .value = "c" },
    }, &.{});
    _ = try mgr.resolveIntentsWithExtraBatch(selective_txn, .committed, 4_000, .{
        .skip_intent_keys = &.{ "doc:select-a", "doc:select-c" },
    });
    try std.testing.expectError(error.NotFound, getVisibleDoc(&store, alloc, "doc:select-a"));
    const selected = try getVisibleDoc(&store, alloc, "doc:select-b");
    defer alloc.free(selected);
    try std.testing.expectEqualStrings("b", selected);
    try std.testing.expectError(error.NotFound, getVisibleDoc(&store, alloc, "doc:select-c"));
    try mgr.checkOrdinaryWriteConflict("doc:select-a");
    try mgr.checkOrdinaryWriteConflict("doc:select-b");
    try mgr.checkOrdinaryWriteConflict("doc:select-c");
}

test "idempotent begin upgrades a legacy transaction coordinator role" {
    const alloc = std.testing.allocator;
    const path = try tempTestPath(alloc, "txn-upgrade-legacy-coordinator-role");
    defer alloc.free(path);
    cleanupTestDir(path);
    var store = try DocStore.open(alloc, path, .{});
    defer store.close();
    defer cleanupTestDir(path);

    var mgr = try TxnManager.init(alloc, &store);
    defer mgr.deinit();
    const txn_id: TxnId = @splat(6);
    const participants = [_][]const u8{ "table2:4:docs:group:7", "table2:4:docs:group:8" };
    try mgr.initTransactionWithParticipantsCreatedAtAndRole(txn_id, 1_000, 900, &participants, false);

    var legacy: [txn_record_v3_size]u8 = @splat(0);
    legacy[0] = @backingInt(TxnStatus.pending);
    std.mem.writeInt(u64, legacy[1..9], 1_000, .little);
    std.mem.writeInt(u64, legacy[17..25], 900, .little);
    const record_key = makeRecordKey(txn_id);
    try mgr.putValue(&record_key, &legacy);

    try mgr.initTransactionWithParticipantsCreatedAtAndRole(txn_id, 1_000, 900, &participants, true);
    const txns = try mgr.listTransactions(alloc);
    defer alloc.free(txns);
    try std.testing.expectEqual(@as(usize, 1), txns.len);
    try std.testing.expect(txns[0].coordinator_known);
    try std.testing.expect(txns[0].coordinator);

    const txn_id_2: TxnId = @splat(7);
    const txn_id_3: TxnId = @splat(8);
    try mgr.initTransaction(txn_id_2, 1_001);
    try mgr.initTransaction(txn_id_3, 1_002);
    const first_page = try mgr.listTransactionsPage(alloc, null, 2);
    defer alloc.free(first_page.items);
    try std.testing.expectEqual(@as(usize, 2), first_page.items.len);
    try std.testing.expect(first_page.next_after != null);
    const second_page = try mgr.listTransactionsPage(alloc, first_page.next_after, 2);
    defer alloc.free(second_page.items);
    try std.testing.expectEqual(@as(usize, 1), second_page.items.len);
    try std.testing.expect(second_page.next_after == null);
}

test "transaction init + abort" {
    const alloc = std.testing.allocator;
    const path = try tempTestPath(alloc, "txn-abort");
    defer alloc.free(path);
    cleanupTestDir(path);
    var store = try DocStore.open(alloc, path, .{});
    defer store.close();
    defer cleanupTestDir(path);

    var mgr = try TxnManager.init(alloc, &store);
    defer mgr.deinit();
    const txn_id: TxnId = .{ 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1 };
    const ts: u64 = 2000;

    try mgr.initTransaction(txn_id, ts);
    try mgr.writeIntents(txn_id, &.{
        .{ .key = "doc_abort", .value = "should not appear" },
    }, &.{});

    // Abort
    try mgr.resolveIntents(txn_id, .aborted, ts + 1);
    try std.testing.expectEqual(TxnStatus.aborted, try mgr.getTransactionStatus(txn_id));

    // Value should NOT be visible
    _ = getVisibleDoc(&store, alloc, "doc_abort") catch |err| {
        try std.testing.expect(err == error.NotFound);
        return;
    };
    // If we got here, the key exists when it shouldn't
    return error.TestUnexpectedResult;
}

test "version predicate conflict" {
    const alloc = std.testing.allocator;
    const path = try tempTestPath(alloc, "txn-vp");
    defer alloc.free(path);
    cleanupTestDir(path);
    var store = try DocStore.open(alloc, path, .{});
    defer store.close();
    defer cleanupTestDir(path);

    var mgr = try TxnManager.init(alloc, &store);
    defer mgr.deinit();
    const txn_id: TxnId = .{ 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2 };

    // Write a key with a known timestamp
    try putVisibleDoc(&store, alloc, "existing_key", "value");
    try ttl.writeTimestamp(&store, "existing_key", 5000);

    try mgr.initTransaction(txn_id, 6000);

    // Predicate: key must not exist (expected_version=0) — should conflict
    const result1 = mgr.writeIntents(txn_id, &.{
        .{ .key = "existing_key", .value = "new_value" },
    }, &.{
        .{ .key = "existing_key", .expected_version = 0 },
    });
    try std.testing.expectError(TxnError.VersionConflict, result1);

    try std.testing.expectError(error.UniqueConstraintViolation, mgr.writeIntents(txn_id, &.{
        .{ .key = "existing_key", .value = "new_value" },
    }, &.{.{ .key = "existing_key", .expected_version = 0, .unique_absence = true }}));
    try std.testing.expectError(error.InvalidArgument, mgr.checkVersionPredicates(
        &.{.{ .key = "existing_key", .expected_version = 5000, .unique_absence = true }},
        null,
    ));

    // Predicate: wrong version — should conflict
    const result2 = mgr.writeIntents(txn_id, &.{
        .{ .key = "existing_key", .value = "new_value" },
    }, &.{
        .{ .key = "existing_key", .expected_version = 9999 },
    });
    try std.testing.expectError(TxnError.VersionConflict, result2);

    // Predicate: correct version — should succeed
    try mgr.writeIntents(txn_id, &.{
        .{ .key = "existing_key", .value = "new_value" },
    }, &.{
        .{ .key = "existing_key", .expected_version = 5000 },
    });
}

test "transaction shared read guards fence writes and survive restart until resolution" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const path = try std.fmt.bufPrint(&path_buf, ".zig-cache/tmp/{s}", .{tmp.sub_path});
    const first: TxnId = @splat(71);
    const second: TxnId = @splat(72);
    const writer: TxnId = @splat(73);
    {
        var backend = try lsm_backend.Backend.open(alloc, path, .{ .flush_threshold = 2 });
        defer backend.close();
        const runtime_store = try backend.runtimeStore(alloc, .{});
        var store = try DocStore.openRuntime(alloc, runtime_store);
        defer store.close();
        var manager = try TxnManager.init(alloc, &store);
        defer manager.deinit();
        try putVisibleDoc(&store, alloc, "parent", "parent row");
        try ttl.writeTimestamp(&store, "parent", 500);
        try manager.initTransaction(first, 600);
        try manager.initTransaction(second, 601);
        try manager.initTransaction(writer, 602);
        const parent = [_]VersionPredicate{.{ .key = "parent", .expected_version = 500 }};
        try manager.writeIntents(first, &.{}, &parent);
        // Shared readers do not serialize all inserts into the same parent.
        try manager.writeIntents(second, &.{}, &parent);
        try std.testing.expect(try manager.hasIntents(first));
        try std.testing.expect(try manager.hasTopologySensitiveTransactions());
        try std.testing.expectEqual(@as(u64, 2), try manager.readGuardCount());
        const before = backend.snapshotMaintenanceStats();
        try std.testing.expectError(error.IntentConflict, manager.checkOrdinaryWriteConflict("parent"));
        try std.testing.expectError(error.IntentConflict, manager.checkOrdinaryWriteConflicts(&.{ "free", "parent" }));
        try std.testing.expectError(error.IntentConflict, manager.writeIntents(writer, &.{.{ .key = "parent", .value = null }}, &.{}));
        try std.testing.expectError(error.IntentConflict, manager.writeIntents(first, &.{.{ .key = "parent", .value = "new" }}, &.{}));
        try manager.checkOrdinaryWriteConflicts(&.{ "parent\x00", "parents", "paren" });
        // This cold-key shared-lock probe must not clone the LSM memtable.
        const after = backend.snapshotMaintenanceStats();
        try std.testing.expectEqual(
            before.mutable_snapshot_clone_by_reason[@backingInt(lsm_backend.MutableSnapshotReason.bound_read_txn)].calls,
            after.mutable_snapshot_clone_by_reason[@backingInt(lsm_backend.MutableSnapshotReason.bound_read_txn)].calls,
        );
        try manager.writeIntents(first, &.{}, &parent);
        try std.testing.expectEqual(@as(u64, 2), try manager.readGuardCount());
    }
    {
        var backend = try lsm_backend.Backend.open(alloc, path, .{});
        defer backend.close();
        const runtime_store = try backend.runtimeStore(alloc, .{});
        var store = try DocStore.openRuntime(alloc, runtime_store);
        defer store.close();
        var manager = try TxnManager.init(alloc, &store);
        defer manager.deinit();
        try std.testing.expectError(error.IntentConflict, manager.checkOrdinaryWriteConflict("parent"));
        try manager.resolveIntents(second, .aborted, 700);
        try std.testing.expectEqual(@as(u64, 1), try manager.readGuardCount());
        // Sole reader can upgrade without releasing its dependency first.
        try manager.writeIntents(first, &.{.{ .key = "parent", .value = "updated" }}, &.{});
        try manager.resolveIntents(first, .committed, 701);
        try std.testing.expectEqual(@as(u64, 0), try manager.readGuardCount());
        try manager.checkOrdinaryWriteConflict("parent");
        try std.testing.expect(!try manager.hasIntents(first));
        const value = try getVisibleDocRuntime(&manager.store, alloc, "parent");
        defer alloc.free(value);
        try std.testing.expectEqualStrings("updated", value);
        try manager.resolveIntents(first, .committed, 701);
        try std.testing.expectEqual(@as(u64, 0), try manager.readGuardCount());
    }
}

test "transaction activated range guards fence pending writers without serializing disjoint writes" {
    const alloc = std.testing.allocator;
    var backend = mem_backend.Backend.init(alloc, .{});
    defer backend.close();
    var store = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
    defer store.close();
    var manager = try TxnManager.init(alloc, &store);
    defer manager.deinit();
    try store.put(range_protection.activation_key, range_protection.activation_value);
    const first: TxnId = @splat(91);
    const second: TxnId = @splat(92);
    const reader: TxnId = @splat(93);
    try manager.initTransaction(first, 1);
    try manager.initTransaction(second, 1);
    try manager.initTransaction(reader, 1);
    const key = range_protection.counterKey(range_protection.bucket("alpha"));
    const predicate: VersionPredicate = .{ .key = &key, .expected_version = 0, .comparison = .exact_value, .expected_value = null };
    try manager.writeIntents(first, &.{.{ .key = "alpha", .value = "1" }}, &.{});
    // Same bucket, different keys: both writers prepare concurrently.
    try manager.writeIntents(second, &.{.{ .key = "another", .value = "2" }}, &.{});
    try std.testing.expectError(error.IntentConflict, manager.writeIntents(reader, &.{}, &.{predicate}));
    try manager.resolveIntents(first, .aborted, 2);
    try std.testing.expectError(error.IntentConflict, manager.writeIntents(reader, &.{}, &.{predicate}));
    try manager.resolveIntents(second, .aborted, 2);
    try manager.writeIntents(reader, &.{}, &.{predicate});
    try std.testing.expectError(error.IntentConflict, manager.checkOrdinaryWriteConflict("absent-phantom"));
    try manager.checkOrdinaryWriteConflict("different-bucket");
    try manager.resolveIntents(reader, .aborted, 3);
    try manager.checkOrdinaryWriteConflict("absent-phantom");
    try std.testing.expectEqual(@as(u64, 0), try manager.readGuardCount());
}

test "transaction index span guards fence pending and later writers without blocking disjoint tuples" {
    const alloc = std.testing.allocator;
    var backend = mem_backend.Backend.init(alloc, .{});
    defer backend.close();
    var store = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
    defer store.close();
    var manager = try TxnManager.init(alloc, &store);
    defer manager.deinit();
    try store.put(range_protection.activation_key, range_protection.activation_value);
    const writer: TxnId = @splat(101);
    const reader: TxnId = @splat(102);
    const unrelated: TxnId = @splat(103);
    const later_writer: TxnId = @splat(104);
    try manager.initTransaction(writer, 1);
    try manager.initTransaction(reader, 1);
    try manager.initTransaction(unrelated, 1);
    try manager.initTransaction(later_writer, 1);
    var component: std.ArrayList(u8) = .empty;
    defer component.deinit(alloc);
    try internal_keys.appendDocumentPrefix(&component, alloc, "primary");
    var forward: std.ArrayList(u8) = .empty;
    defer forward.deinit(alloc);
    const forward_prefix = try @import("db/relational_index_records.zig").forwardPrefix(.{ .generation = 7, .slot = 2 });
    try forward.appendSlice(alloc, &forward_prefix);
    try forward.appendSlice(alloc, &.{ 0x80, 'x', 0, 0 });
    try forward.appendSlice(alloc, component.items[1..]);
    var footer: [4]u8 = undefined;
    std.mem.writeInt(u32, &footer, @intCast(component.items.len - 1), .big);
    try forward.appendSlice(alloc, &footer);
    const span = (try range_protection.indexSpanDigest(forward.items)).?;
    const other_span: [range_protection.index_span_digest_bytes]u8 = @splat(8);
    const counter = range_protection.indexCounterKey(span);
    const proof: VersionPredicate = .{ .key = &counter, .expected_version = 0, .comparison = .exact_value, .expected_value = null };
    try manager.writeIntentsExtraBatch(writer, &.{.{ .key = "primary", .value = "{}" }}, &.{}, .{ .index_span_digests = &.{span} });
    try std.testing.expectError(error.IntentConflict, manager.writeIntents(reader, &.{}, &.{proof}));
    try manager.resolveIntents(writer, .aborted, 2);
    try manager.writeIntents(reader, &.{}, &.{proof});
    try std.testing.expectError(error.IntentConflict, manager.checkIndexForwardWriteConflicts(&.{forward.items}));
    try std.testing.expectError(error.IntentConflict, manager.writeIntentsExtraBatch(later_writer, &.{.{ .key = "another", .value = "{}" }}, &.{}, .{ .index_span_digests = &.{span} }));
    try manager.writeIntentsExtraBatch(unrelated, &.{.{ .key = "another", .value = "{}" }}, &.{}, .{ .index_span_digests = &.{other_span} });
    try manager.resolveIntents(reader, .aborted, 3);
    try manager.checkIndexForwardWriteConflicts(&.{forward.items});
    try manager.resolveIntents(unrelated, .aborted, 3);
    try manager.resolveIntents(later_writer, .aborted, 3);
    try std.testing.expectEqual(@as(u64, 0), try manager.readGuardCount());
}

test "transaction activated range reader and writer reservations recover across LSM restart" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const path = try std.fmt.bufPrint(&path_buf, ".zig-cache/tmp/{s}", .{tmp.sub_path});
    const writer: TxnId = @splat(94);
    const reader: TxnId = @splat(95);
    const key = range_protection.counterKey(range_protection.bucket("alpha"));
    const predicate: VersionPredicate = .{ .key = &key, .expected_version = 0, .comparison = .exact_value, .expected_value = null };
    for (0..3) |phase| {
        var backend = try lsm_backend.Backend.open(alloc, path, .{});
        defer backend.close();
        var store = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
        defer store.close();
        var manager = try TxnManager.init(alloc, &store);
        defer manager.deinit();
        switch (phase) {
            0 => {
                try store.put(range_protection.activation_key, range_protection.activation_value);
                try manager.initTransaction(writer, 1);
                try manager.initTransaction(reader, 1);
                try manager.writeIntents(writer, &.{.{ .key = "alpha", .value = "pending" }}, &.{});
            },
            1 => {
                try std.testing.expectError(error.IntentConflict, manager.writeIntents(reader, &.{}, &.{predicate}));
                try manager.resolveIntents(writer, .aborted, 2);
                try manager.writeIntents(reader, &.{}, &.{predicate});
            },
            2 => {
                try std.testing.expectError(error.IntentConflict, manager.checkOrdinaryWriteConflict("another phantom"));
                try std.testing.expect(try manager.hasTopologySensitiveTransactions());
                try manager.resolveIntents(reader, .aborted, 3);
                try manager.checkOrdinaryWriteConflict("another phantom");
                try std.testing.expectEqual(@as(u64, 0), try manager.readGuardCount());
            },
            else => unreachable,
        }
    }
}

test "transaction range generations are atomic snapshot bound and coalesced per bucket" {
    const alloc = std.testing.allocator;
    var backend = mem_backend.Backend.init(alloc, .{});
    defer backend.close();
    var store = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
    defer store.close();
    const a = try internal_keys.documentKeyAlloc(alloc, "alpha");
    defer alloc.free(a);
    const b = try internal_keys.documentKeyAlloc(alloc, "another");
    defer alloc.free(b);
    const id = range_protection.bucket("alpha");
    try store.put(a, "1");
    {
        var read = try store.beginReadTxn();
        defer read.abort();
        try std.testing.expectEqual(null, try range_protection.generation(&read, id));
        try std.testing.expectError(error.SqlRangeTrackingRequired, range_protection.capture(alloc, &read, "", ""));
    }
    try store.put(range_protection.activation_key, range_protection.activation_value);
    {
        var batch = try store.beginWriteBatch();
        errdefer batch.abort();
        try batch.put(a, "2");
        try batch.put(b, "3");
        try batch.commit();
    }
    var pinned = try store.beginReadTxn();
    defer pinned.abort();
    try std.testing.expectEqual(@as(?u64, 1), try range_protection.generation(&pinned, id));
    {
        var batch = try store.beginWriteBatch();
        defer batch.abort();
        try batch.put(a, "aborted");
    }
    try store.delete(a);
    var current = try store.beginReadTxn();
    defer current.abort();
    try std.testing.expectEqual(@as(?u64, 1), try range_protection.generation(&pinned, id));
    try std.testing.expectEqual(@as(?u64, 2), try range_protection.generation(&current, id));
    const proofs = try range_protection.capture(alloc, &current, "alpha", "azure");
    defer alloc.free(proofs);
    try std.testing.expectEqual(@as(usize, 1), proofs.len);
    try std.testing.expectEqual(@as(?u64, 2), proofs[0].generation);
}

test "transaction read guards protect absence and reject write skew" {
    const alloc = std.testing.allocator;
    var backend = mem_backend.Backend.init(alloc, .{});
    defer backend.close();
    var runtime = try backend.runtimeStore(alloc, .{});
    defer runtime.deinit();
    var manager = try TxnManager.init(alloc, &runtime);
    defer manager.deinit();
    const a: TxnId = @splat(81);
    const b: TxnId = @splat(82);
    try manager.initTransaction(a, 100);
    try manager.initTransaction(b, 100);
    try manager.writeIntents(a, &.{.{ .key = "a", .value = "a" }}, &.{.{ .key = "b", .expected_version = 0 }});
    try std.testing.expectError(error.IntentConflict, manager.writeIntents(b, &.{.{ .key = "b", .value = "b" }}, &.{}));
    try manager.resolveIntents(a, .committed, 200);
    try manager.writeIntents(b, &.{.{ .key = "b", .value = "b" }}, &.{});
    try manager.resolveIntents(b, .aborted, 201);
    try std.testing.expectEqual(@as(u64, 0), try manager.readGuardCount());
}

test "transaction read guard admission is cumulative retry safe and atomic on allocation failure" {
    const Check = struct {
        fn run(failing: Allocator) !void {
            const alloc = std.testing.allocator;
            var backend = mem_backend.Backend.init(alloc, .{});
            defer backend.close();
            var runtime = try backend.runtimeStore(alloc, .{});
            defer runtime.deinit();
            var manager = try TxnManager.init(alloc, &runtime);
            defer manager.deinit();
            const id: TxnId = @splat(83);
            try manager.initTransaction(id, 100);
            manager.alloc = failing;
            defer manager.alloc = alloc;
            manager.writeIntentsExtraBatch(id, &.{}, &.{ .{ .key = "a", .expected_version = 0 }, .{ .key = "a", .expected_version = 0 } }, .{ .max_intent_admission_bytes = 8192 }) catch |err| {
                manager.alloc = alloc;
                try std.testing.expectEqual(@as(u64, 0), try manager.readGuardCount());
                try std.testing.expect(!(try manager.loadTransactionRecord(id)).prepared);
                try manager.checkOrdinaryWriteConflict("a");
                return err;
            };
            manager.alloc = alloc;
            try std.testing.expectEqual(@as(u64, 1), try manager.readGuardCount());
            try manager.writeIntentsExtraBatch(id, &.{}, &.{.{ .key = "a", .expected_version = 0 }}, .{ .max_intent_admission_bytes = 1 });
            try std.testing.expectError(error.TransactionTooLarge, manager.writeIntentsExtraBatch(id, &.{}, &.{.{ .key = "b", .expected_version = 0 }}, .{ .max_intent_admission_bytes = 8192 }));
            try std.testing.expectEqual(@as(u64, 1), try manager.readGuardCount());
            try manager.checkOrdinaryWriteConflict("b");
            try manager.resolveIntents(id, .aborted, 200);
            try std.testing.expectEqual(@as(u64, 0), try manager.readGuardCount());
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Check.run, .{});
}

test "concurrent intent conflict" {
    const alloc = std.testing.allocator;
    const path = try tempTestPath(alloc, "txn-conflict");
    defer alloc.free(path);
    cleanupTestDir(path);
    var store = try DocStore.open(alloc, path, .{});
    defer store.close();
    defer cleanupTestDir(path);

    var mgr = try TxnManager.init(alloc, &store);
    defer mgr.deinit();
    const txn1: TxnId = .{ 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0 };
    const txn2: TxnId = .{ 2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0 };

    try mgr.initTransaction(txn1, 1000);
    try mgr.initTransaction(txn2, 1001);

    // Txn1 writes intent on "shared_key"
    try mgr.writeIntents(txn1, &.{
        .{ .key = "shared_key", .value = "from_txn1" },
    }, &.{});

    // Txn2 tries to write intent on same key — should conflict
    const result = mgr.writeIntents(txn2, &.{
        .{ .key = "shared_key", .value = "from_txn2" },
    }, &.{});
    try std.testing.expectError(TxnError.IntentConflict, result);
}

test "transaction point reads do not clone runtime lsm mutable state" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const path = try std.fmt.bufPrint(&path_buf, ".zig-cache/tmp/{s}", .{tmp.sub_path});
    var backend = try lsm_backend.Backend.open(alloc, path, .{
        .flush_threshold_bytes = 64 * 1024 * 1024,
    });
    defer backend.close();

    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try DocStore.openRuntime(alloc, runtime_store);
    defer store.close();
    var mgr = try TxnManager.init(alloc, &store);
    defer mgr.deinit();

    const txn_id: TxnId = @splat(3);
    try mgr.initTransaction(txn_id, 1000);
    try mgr.writeIntents(txn_id, &.{.{ .key = "shared", .value = "pending" }}, &.{});
    const before = backend.snapshotMaintenanceStats();
    try std.testing.expectError(TxnError.IntentConflict, mgr.checkOrdinaryWriteConflict("shared"));
    try mgr.checkOrdinaryWriteConflict("unlocked");
    const before_batch_reads = backend.snapshotReadStats();
    try std.testing.expectError(
        TxnError.IntentConflict,
        mgr.checkOrdinaryWriteConflicts(&.{ "free:a", "shared", "free:b" }),
    );
    try mgr.checkOrdinaryWriteConflicts(&.{ "free:a", "free:b" });
    const after_batch_reads = backend.snapshotReadStats();
    try std.testing.expectEqual(
        before_batch_reads.get_many_sorted_calls + 2,
        after_batch_reads.get_many_sorted_calls,
    );
    try std.testing.expectEqual(TxnStatus.pending, try mgr.getTransactionStatus(txn_id));
    const after_point_reads = backend.snapshotMaintenanceStats();
    try std.testing.expectEqual(
        before.mutable_snapshot_clone_by_reason[@backingInt(lsm_backend.MutableSnapshotReason.bound_read_txn)].calls,
        after_point_reads.mutable_snapshot_clone_by_reason[@backingInt(lsm_backend.MutableSnapshotReason.bound_read_txn)].calls,
    );

    try std.testing.expect(try mgr.hasIntents(txn_id));
    var intent_batch = try mgr.collectIntentBatch(alloc, txn_id);
    defer intent_batch.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 1), intent_batch.writes.len);
    // The batch binds the header, membership and values to one immutable
    // root. The backend counts that retain as a snapshot call even when it
    // copies no entries. Point probes above must still take zero snapshots.
    const reason = @backingInt(lsm_backend.MutableSnapshotReason.bound_read_txn);
    const captured = backend.snapshotMaintenanceStats().mutable_snapshot_clone_by_reason[reason];
    try std.testing.expectEqual(before.mutable_snapshot_clone_by_reason[reason].calls + 1, captured.calls);
    try mgr.resolveIntents(txn_id, .aborted, 2000);
    try std.testing.expect(!try mgr.hasIntents(txn_id));
    const after_lifecycle = backend.snapshotMaintenanceStats();
    try std.testing.expectEqual(captured.calls, after_lifecycle.mutable_snapshot_clone_by_reason[reason].calls);
    try std.testing.expectEqual(before.mutable_snapshot_clone_by_reason[reason].bytes_total, after_lifecycle.mutable_snapshot_clone_by_reason[reason].bytes_total);
}

test "transaction intent manifest rolls forward legacy in-flight intents" {
    const alloc = std.testing.allocator;
    var backend = mem_backend.Backend.init(alloc, .{});
    defer backend.close();

    var runtime = try backend.runtimeStore(alloc, .{ .name = "docs" });
    defer runtime.deinit();
    var mgr = try TxnManager.init(alloc, &runtime);
    defer mgr.deinit();

    const txn_id: TxnId = @splat(5);
    try mgr.initTransaction(txn_id, 1000);
    try mgr.writeIntents(txn_id, &.{.{ .key = "doc:a", .value = "a" }}, &.{});

    // Simulate an in-flight transaction prepared by a pre-manifest binary.
    const manifest_key = makeSidecarKey(intent_keys_prefix, txn_id);
    try mgr.applyBatch(&.{}, &.{&manifest_key}, null);
    try mgr.writeIntents(txn_id, &.{.{ .key = "doc:b", .value = "b" }}, &.{});

    var snapshot = try mgr.collectIntentBatch(alloc, txn_id);
    defer snapshot.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 2), snapshot.writes.len);
    try std.testing.expectEqualStrings("doc:a", snapshot.writes[0].key);
    try std.testing.expectEqualStrings("doc:b", snapshot.writes[1].key);
}

test "transaction delete intent" {
    const alloc = std.testing.allocator;
    const path = try tempTestPath(alloc, "txn-delete");
    defer alloc.free(path);
    cleanupTestDir(path);
    var store = try DocStore.open(alloc, path, .{});
    defer store.close();
    defer cleanupTestDir(path);

    var mgr = try TxnManager.init(alloc, &store);
    defer mgr.deinit();

    // First, put a value directly
    try putVisibleDoc(&store, alloc, "to_delete", "original");

    const txn_id: TxnId = .{ 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 3 };
    try mgr.initTransaction(txn_id, 3000);

    // Write a delete intent (value = null)
    try mgr.writeIntents(txn_id, &.{
        .{ .key = "to_delete", .value = null },
    }, &.{});

    // Key should still exist before commit
    const before = try getVisibleDoc(&store, alloc, "to_delete");
    defer alloc.free(before);
    try std.testing.expectEqualStrings("original", before);

    // Commit
    try mgr.resolveIntents(txn_id, .committed, 3001);

    // Key should be deleted
    _ = getVisibleDoc(&store, alloc, "to_delete") catch |err| {
        try std.testing.expect(err == error.NotFound);
        return;
    };
    return error.TestUnexpectedResult;
}

test "getTransactionStatus not found" {
    const alloc = std.testing.allocator;
    const path = try tempTestPath(alloc, "txn-notfound");
    defer alloc.free(path);
    cleanupTestDir(path);
    var store = try DocStore.open(alloc, path, .{});
    defer store.close();
    defer cleanupTestDir(path);

    var mgr = try TxnManager.init(alloc, &store);
    defer mgr.deinit();
    const missing: TxnId = .{ 99, 99, 99, 99, 99, 99, 99, 99, 99, 99, 99, 99, 99, 99, 99, 99 };

    const result = mgr.getTransactionStatus(missing);
    try std.testing.expectError(TxnError.TxnNotFound, result);
}

test "getCommitVersion not found" {
    const alloc = std.testing.allocator;
    const path = try tempTestPath(alloc, "txn-commit-version-notfound");
    defer alloc.free(path);
    cleanupTestDir(path);
    var store = try DocStore.open(alloc, path, .{});
    defer store.close();
    defer cleanupTestDir(path);

    var mgr = try TxnManager.init(alloc, &store);
    defer mgr.deinit();
    const missing: TxnId = .{ 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1 };

    const result = mgr.getCommitVersion(missing);
    try std.testing.expectError(TxnError.TxnNotFound, result);
}

test "recoverTransactions auto-aborts stale pending transactions" {
    const alloc = std.testing.allocator;
    const path = try tempTestPath(alloc, "txn-recover-stale-pending");
    defer alloc.free(path);
    cleanupTestDir(path);
    var store = try DocStore.open(alloc, path, .{});
    defer store.close();
    defer cleanupTestDir(path);

    var mgr = try TxnManager.init(alloc, &store);
    defer mgr.deinit();
    const txn_id: TxnId = .{ 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4, 4 };
    try mgr.initTransaction(txn_id, 1_000);
    try mgr.writeIntents(txn_id, &.{
        .{ .key = "doc:stale_pending", .value = "pending" },
    }, &.{});

    const stats = try mgr.recoverTransactions(2_000, 3_000);
    try std.testing.expectEqual(@as(u64, 1), stats.scanned_records);
    try std.testing.expectEqual(@as(u64, 1), stats.auto_aborted);
    try std.testing.expectEqual(TxnStatus.aborted, try mgr.getTransactionStatus(txn_id));

    _ = getVisibleDoc(&store, alloc, "doc:stale_pending") catch |err| {
        try std.testing.expect(err == error.NotFound);
    };

    const intent_key = try mgr.makeIntentKey(txn_id, "doc:stale_pending");
    defer alloc.free(intent_key);
    _ = store.get(alloc, intent_key) catch |err| {
        try std.testing.expect(err == error.NotFound);
        return;
    };
    return error.TestUnexpectedResult;
}

test "recoverTransactions never presumes abort after a distributed prepare vote" {
    const alloc = std.testing.allocator;
    const path = try tempTestPath(alloc, "txn-recover-stale-prepared-participant");
    defer alloc.free(path);
    cleanupTestDir(path);
    var store = try DocStore.open(alloc, path, .{});
    defer store.close();
    defer cleanupTestDir(path);

    var mgr = try TxnManager.init(alloc, &store);
    defer mgr.deinit();
    const txn_id: TxnId = .{ 8, 4, 8, 4, 8, 4, 8, 4, 8, 4, 8, 4, 8, 4, 8, 4 };
    try mgr.initTransactionWithParticipantsCreatedAt(txn_id, 10_000, 1_000, &.{ "group:a", "group:b" });
    try mgr.writeIntents(txn_id, &.{.{ .key = "doc:prepared", .value = "prepared" }}, &.{});

    const stats = try mgr.recoverTransactions(2_000, 3_000);
    try std.testing.expectEqual(@as(u64, 0), stats.auto_aborted);
    try std.testing.expectEqual(@as(u64, 1), stats.kept_recent_pending);
    try std.testing.expectEqual(TxnStatus.pending, try mgr.getTransactionStatus(txn_id));

    const intent_key = try mgr.makeIntentKey(txn_id, "doc:prepared");
    defer alloc.free(intent_key);
    const intent = try store.get(alloc, intent_key);
    defer alloc.free(intent);
    try std.testing.expectEqualStrings("prepared", intent[1..]);
}

test "coordinator recovery durably aborts a stale prepared transaction" {
    const alloc = std.testing.allocator;
    const path = try tempTestPath(alloc, "txn-recover-stale-prepared-coordinator");
    defer alloc.free(path);
    cleanupTestDir(path);
    var store = try DocStore.open(alloc, path, .{});
    defer store.close();
    defer cleanupTestDir(path);

    var mgr = try TxnManager.init(alloc, &store);
    defer mgr.deinit();
    const txn_id: TxnId = @splat(9);
    try mgr.initTransactionWithParticipantsCreatedAtAndRole(
        txn_id,
        10_000,
        1_000,
        &.{ "group:a", "group:b" },
        true,
    );
    try mgr.writeIntents(txn_id, &.{.{ .key = "doc:prepared", .value = "prepared" }}, &.{});

    const stats = try mgr.recoverTransactions(2_000, 3_000);
    try std.testing.expectEqual(@as(u64, 1), stats.auto_aborted);
    try std.testing.expectEqual(TxnStatus.aborted, try mgr.getTransactionStatus(txn_id));
}

test "transaction recovery age is independent from logical begin timestamp" {
    const alloc = std.testing.allocator;
    const path = try tempTestPath(alloc, "txn-created-at-independent");
    defer alloc.free(path);
    cleanupTestDir(path);
    var store = try DocStore.open(alloc, path, .{});
    defer store.close();
    defer cleanupTestDir(path);

    var mgr = try TxnManager.init(alloc, &store);
    defer mgr.deinit();
    const txn_id: TxnId = .{ 7, 4, 7, 4, 7, 4, 7, 4, 7, 4, 7, 4, 7, 4, 7, 4 };
    try mgr.initTransactionWithParticipantsCreatedAt(txn_id, 1_000, 10_000, &.{"group:a"});

    const stats = try mgr.recoverTransactions(5_000, 12_000);
    try std.testing.expectEqual(@as(u64, 0), stats.auto_aborted);
    try std.testing.expectEqual(@as(u64, 1), stats.kept_recent_pending);
    try std.testing.expectEqual(TxnStatus.pending, try mgr.getTransactionStatus(txn_id));
}

test "recoverTransactions keeps recent pending transactions" {
    const alloc = std.testing.allocator;
    const path = try tempTestPath(alloc, "txn-recover-recent-pending");
    defer alloc.free(path);
    cleanupTestDir(path);
    var store = try DocStore.open(alloc, path, .{});
    defer store.close();
    defer cleanupTestDir(path);

    var mgr = try TxnManager.init(alloc, &store);
    defer mgr.deinit();
    const txn_id: TxnId = .{ 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5 };
    try mgr.initTransaction(txn_id, 2_500);
    try mgr.writeIntents(txn_id, &.{
        .{ .key = "doc:recent_pending", .value = "pending" },
    }, &.{});

    const stats = try mgr.recoverTransactions(2_000, 3_000);
    try std.testing.expectEqual(@as(u64, 1), stats.scanned_records);
    try std.testing.expectEqual(@as(u64, 1), stats.kept_recent_pending);
    try std.testing.expectEqual(TxnStatus.pending, try mgr.getTransactionStatus(txn_id));

    const intent_key = try mgr.makeIntentKey(txn_id, "doc:recent_pending");
    defer alloc.free(intent_key);
    const intent_val = try store.get(alloc, intent_key);
    defer alloc.free(intent_val);
    try std.testing.expect(intent_val.len > 0);
}

test "docstore statement timeline cold coordinator rejects a partial batch and recovers one instant" {
    const a = std.testing.allocator;
    const tl = @import("statement_timeline.zig");
    const id: TxnId = @splat(43);
    const roster = [_][]const u8{ "A", "B" };
    const votes = [_]TimelineVote{
        .{ .id = id, .participant = "A", .at = tl.Time.tick(3) },
        .{ .id = id, .participant = "B", .at = tl.Time.tick(6) },
    };
    const Harness = struct {
        fn owner(i: usize) range_visibility.Owner {
            return .{ .lineage = @splat(45), .incarnation = @splat(@intCast(i + 1)) };
        }
        fn entry(i: usize, n: u64) range_visibility.Entry {
            return .{ .owner = owner(i), .term = 7, .index = n, .predecessor = n - 1 };
        }
        fn admitted(left: *DocStore, right: *DocStore) !?tl.Time {
            var l = try left.beginReadTxn();
            defer l.abort();
            var r = try right.beginReadTxn();
            defer r.abort();
            var spans: [2][1]tl.Interval = undefined;
            var cursors: [2]usize = undefined;
            const selected = try tl.select(&.{
                try range_visibility.primary(&l, owner(0), &spans[0]),
                try range_visibility.primary(&r, owner(1), &spans[1]),
            }, tl.Time.tick(6), &cursors);
            const key = try internal_keys.documentKeyAlloc(a, "batch");
            defer a.free(key);
            try std.testing.expectEqualStrings("new", try l.get(key));
            if (selected == null) {
                try std.testing.expectError(error.NotFound, r.get(key));
            } else {
                try std.testing.expectEqualStrings("new", try r.get(key));
            }
            return selected;
        }
    };
    const left = try tempTestPath(a, "logical-left");
    defer a.free(left);
    defer cleanupTestDir(left);
    const right = try tempTestPath(a, "logical-right");
    defer a.free(right);
    defer cleanupTestDir(right);
    try std.testing.expectError(error.InvalidVote, coordinatorTime(a, id, &roster, &.{ votes[1], votes[0] }));
    try std.testing.expectError(error.InvalidVote, coordinatorTime(a, id, &.{ "A", "A" }, &.{ votes[0], votes[0] }));
    try std.testing.expectError(error.InvalidVote, coordinatorTime(a, @splat(9), &roster, &votes));
    for ([_][:0]const u8{ left, right }, 0..) |path, i| {
        var store = try DocStore.open(a, path, .{});
        defer store.close();
        var mgr = try TxnManager.init(a, &store);
        defer mgr.deinit();
        {
            var w = try store.beginWriteTxn();
            errdefer w.abort();
            _ = try visibility_receipts.stageVisibility(&w, Harness.entry(i, 1), .{ .baseline = tl.Time.tick(1) });
            try w.commit();
        }
        try mgr.initTransactionWithParticipantsCreatedAtAndRole(id, 100, 100, &roster, i == 0);
        try std.testing.expectError(error.TimelineDecisionRequired, mgr.writeIntentsExtraBatch(id, &.{.{ .key = "batch", .value = "invalid" }}, &.{}, .{}));
        try mgr.writeIntentsExtraBatch(id, &.{.{ .key = "batch", .value = "new" }}, &.{}, .{ .timeline_vote = .{
            .entry = Harness.entry(i, 2),
            .assignment = .{ .dependency = tl.Time.tick(1), .physical = 1, .proposed = votes[i].at },
        } });
        if (i == 0) {
            try std.testing.expectError(error.TimelineDecisionRequired, mgr.markParticipantResolved(id, "B"));
            try std.testing.expectError(error.TimelineDecisionRequired, mgr.markParticipantsResolvedExtraBatch(id, &roster, .{}));
        }
        {
            var w = try store.beginWriteTxn();
            errdefer w.abort();
            _ = try visibility_receipts.stageVisibility(&w, Harness.entry(i, 3), .{ .close = tl.Time.tick(10 - i) });
            try w.commit();
            var pinned = try store.beginReadTxn();
            defer pinned.abort();
            var spans: [1]tl.Interval = undefined;
            const component = try range_visibility.primary(&pinned, Harness.owner(i), &spans);
            try std.testing.expectEqual(1, component.history.len);
            try std.testing.expectEqual(tl.Time.tick(1), component.history[0].since);
            try std.testing.expectEqual(votes[i].at, component.history[0].upper);
        }
    }
    {
        var store = try DocStore.open(a, left, .{});
        defer store.close();
        var mgr = try TxnManager.init(a, &store);
        defer mgr.deinit();
        const chosen = try coordinatorTime(a, id, &roster, &votes);
        try std.testing.expectError(error.IncompletePrepare, mgr.resolveIntentsWithExtraBatch(id, .committed, 200, .{
            .timeline_decision = .{ .entry = Harness.entry(0, 4), .commit = chosen, .votes = votes[0..1] },
        }));
        _ = try mgr.resolveIntentsWithExtraBatch(id, .committed, 200, .{
            .timeline_decision = .{ .entry = Harness.entry(0, 4), .commit = chosen, .votes = &votes },
        });
    }
    var first = try DocStore.open(a, left, .{});
    defer first.close();
    var second = try DocStore.open(a, right, .{});
    defer second.close();
    try std.testing.expectEqual(@as(?tl.Time, null), try Harness.admitted(&first, &second));
    var coordinator = try TxnManager.init(a, &first);
    defer coordinator.deinit();
    var metadata: range_visibility.MetadataReceipt = .{};
    try std.testing.expect(!try coordinator.cleanupTransactionMetadataIfEligibleExtraBatch(id, 500, 500, .{
        .writes = (try metadata.prepare(&first, .{ .term = 7, .index = 5 })).?,
    }));
    try std.testing.expect(try metadata.prepare(&first, .{ .term = 7, .index = 5 }) == null);
    try std.testing.expectError(error.InvalidTimelinePosition, metadata.prepare(&first, .{ .term = 6, .index = 6 }));
    const page = try coordinator.listTransactionsPage(a, null, 64);
    defer a.free(page.items);
    try std.testing.expectEqual(1, page.items.len);
    const summary = page.items[0];
    try std.testing.expect(summary.timeline_recovery == .decision);
    try std.testing.expectEqualDeep(Harness.owner(0), summary.timeline_recovery.decision.owner);
    var changed = summary;
    changed.timeline_recovery.decision.owner.lineage[0] ^= 1;
    try std.testing.expectError(error.InvalidTimelineDecision, coordinator.readRecoveryDecision(a, changed));
    changed = summary;
    changed.timeline_recovery.decision.roster[0] ^= 1;
    try std.testing.expectError(error.InvalidTimelineDecision, coordinator.readRecoveryDecision(a, changed));
    changed = summary;
    changed.timeline_recovery.decision.logical = tl.Time.tick(9);
    try std.testing.expectError(error.InvalidTimelineDecision, coordinator.readRecoveryDecision(a, changed));
    const recovered = try coordinator.readRecoveryDecision(a, summary);
    defer recovered.deinit(a);
    try std.testing.expectEqual(tl.Time.tick(6), recovered.logical.?);
    try std.testing.expectEqual(2, recovered.participants.len);
    try std.testing.expectEqualStrings("B", recovered.participants[1]);
    var follower = try TxnManager.init(a, &second);
    defer follower.deinit();
    _ = try follower.resolveIntentsWithExtraBatch(recovered.id, recovered.status, recovered.version, .{
        .timeline_decision = .{ .entry = Harness.entry(1, 4), .commit = recovered.logical },
    });
    try std.testing.expectEqual(@as(?tl.Time, tl.Time.tick(9)), try Harness.admitted(&first, &second));
    try coordinator.markParticipantsResolvedExtraBatch(id, &roster, .{
        .writes = (try metadata.prepare(&first, .{ .term = 8, .index = 6 })).?,
    });
    try std.testing.expect(!try coordinator.cleanupTransactionMetadataIfEligible(id, 200, 200));
    try std.testing.expect(try coordinator.cleanupTransactionMetadataIfEligibleExtraBatch(id, 500, 500, .{
        .writes = (try metadata.prepare(&first, .{ .term = 8, .index = 7 })).?,
    }));
    try std.testing.expect(!try coordinator.keyExists(&range_visibility.decisionKey(id)));
    try std.testing.expectEqual(@as(?tl.Time, tl.Time.tick(9)), try Harness.admitted(&first, &second));
    {
        var w = try first.beginWriteTxn();
        errdefer w.abort();
        _ = try visibility_receipts.stageVisibility(&w, .{ .owner = Harness.owner(0), .term = 8, .index = 8, .predecessor = 7 }, .{ .close = tl.Time.tick(11) });
        try w.commit();
    }
}

test "docstore statement timeline abort recovers before prepare without consuming another vote" {
    const a = std.testing.allocator;
    const T = @import("statement_timeline.zig").Time;
    const path = try tempTestPath(a, "abort-before-prepare");
    defer a.free(path);
    cleanupTestDir(path);
    defer cleanupTestDir(path);
    const owner = range_visibility.Owner{ .lineage = @splat(21), .incarnation = @splat(22) };
    const entry = struct {
        fn at(index: u64) range_visibility.Entry {
            return .{ .owner = owner, .term = if (index <= 3) 1 else 2, .index = index, .predecessor = index - 1 };
        }
    }.at;
    const roster = [_][]const u8{ "A", "B" };
    const id: TxnId = @splat(43);
    const other: TxnId = @splat(44);
    {
        var store = try DocStore.open(a, path, .{});
        defer store.close();
        var mgr = try TxnManager.init(a, &store);
        defer mgr.deinit();
        {
            var txn = try store.beginWriteTxn();
            errdefer txn.abort();
            _ = try visibility_receipts.stageVisibility(&txn, entry(1), .{ .baseline = T.tick(1) });
            try txn.commit();
        }
        try mgr.initTransaction(other, 99);
        try mgr.writeIntentsExtraBatch(other, &.{.{ .key = "protected", .value = "held" }}, &.{}, .{ .timeline_vote = .{
            .entry = entry(2),
            .assignment = .{ .physical = 1, .dependency = T.tick(1), .proposed = T.tick(3) },
        } });
        try mgr.initTransactionWithParticipantsCreatedAtAndRole(id, 100, 100, &roster, true);
        _ = try mgr.resolveIntentsWithExtraBatch(id, .aborted, 200, .{
            .timeline_decision = .{ .entry = entry(3), .commit = null },
        });
    }
    var store = try DocStore.open(a, path, .{});
    defer store.close();
    var mgr = try TxnManager.init(a, &store);
    defer mgr.deinit();
    const delivery = TimelineDecision{ .entry = entry(3), .commit = null };
    try verifyDecisionReplay(&store, id, 200, delivery);
    try std.testing.expectError(error.InvalidTimelineDecision, verifyDecisionReplay(&store, id, 201, delivery));
    try std.testing.expectError(error.InvalidTimelineDecision, mgr.resolveIntentsWithExtraBatch(id, .aborted, 201, .{
        .timeline_decision = .{ .entry = entry(4), .commit = null },
    }));
    const retry = try mgr.resolveIntentsWithExtraBatch(id, .aborted, 200, .{
        .timeline_decision = .{ .entry = entry(4), .commit = null },
    });
    try std.testing.expect(!retry.applied);
    const page = try mgr.listTransactionsPage(a, null, 64);
    defer a.free(page.items);
    try std.testing.expectEqual(2, page.items.len);
    try std.testing.expect(page.items[0].timeline_recovery == .decision);
    try std.testing.expect(page.items[0].timeline_recovery.decision.logical == null);
    var stale = page.items[0];
    stale.finalized_at += 1;
    try std.testing.expectError(error.InvalidTimelineDecision, mgr.readRecoveryDecision(a, stale));
    const recovered = try mgr.readRecoveryDecision(a, page.items[0]);
    defer recovered.deinit(a);
    try std.testing.expectEqual(@as(u64, 0), recovered.version);
    try std.testing.expectEqual(@as(u64, 200), recovered.resolutionTimestamp());
    try std.testing.expect(page.items[1].timeline_recovery == .pending);
    try std.testing.expectError(error.InvalidTimelineDecision, mgr.readRecoveryDecision(a, page.items[1]));
    var read = try store.beginReadTxn();
    defer read.abort();
    const outcome = try CoordinatorDecision.read(a, &read, id);
    defer outcome.deinit(a);
    try std.testing.expectEqual(TxnStatus.aborted, outcome.status);
    try std.testing.expect(outcome.logical == null);
    try std.testing.expectEqual(T.tick(3), try range_visibility.reservation(&read, other));
    try std.testing.expectEqual(@as(u64, 4), (try visibility_receipts.readOrderedApplyReceiptTxn(&read)).?.index);
}

test "docstore statement timeline lost follower release survives GC and restart until coordinator retirement" {
    const a = std.testing.allocator;
    const T = @import("statement_timeline.zig").Time;
    const path = try tempTestPath(a, "timeline-lost-release");
    defer a.free(path);
    defer cleanupTestDir(path);
    const follower = RecoveryOwner{ .lineage = @splat(31), .incarnation = @splat(32) };
    const authority = RecoveryOwner{ .lineage = follower.lineage, .incarnation = @splat(33) };
    const entry = struct {
        fn at(index: u64) range_visibility.Entry {
            return .{ .owner = follower, .term = 7, .index = index, .predecessor = index - 1 };
        }
    }.at;
    const roster = [_][]const u8{ "A", "B" };
    const id: TxnId = @splat(47);
    const abort = TimelineDecision{
        .entry = entry(2),
        .route = .{ .ordinal = 1, .roster = &roster },
        .commit = null,
        .fence_unstarted = true,
    };
    {
        var store = try DocStore.open(a, path, .{});
        defer store.close();
        var mgr = try TxnManager.init(a, &store);
        defer mgr.deinit();
        {
            var txn = try store.beginWriteTxn();
            errdefer txn.abort();
            _ = try visibility_receipts.stageVisibility(&txn, entry(1), .{ .baseline = T.tick(1) });
            try txn.commit();
        }
        _ = try mgr.resolveIntentsWithExtraBatch(id, .aborted, 200, .{ .timeline_decision = abort });
        try std.testing.expect(!try mgr.cleanupTransactionMetadataIfEligible(id, 500, 500));
        var metadata: range_visibility.MetadataReceipt = .{};
        var release = abort;
        release.entry = entry(3);
        try mgr.markParticipantsResolvedExtraBatch(id, &roster, .{
            .timeline_completion = .{ .decision = release, .version = 200 },
            .writes = (try metadata.prepare(&store, .{ .term = 7, .index = 3 })).?,
        });
        // Lose the COMPLETE reply before any observer reads the resolved set.
        try std.testing.expect(try mgr.cleanupTransactionMetadataIfEligible(id, 500, 500));
        try std.testing.expect(!try mgr.keyExists(&range_visibility.decisionKey(id)));
    }
    var store = try DocStore.open(a, path, .{});
    defer store.close();
    var mgr = try TxnManager.init(a, &store);
    defer mgr.deinit();
    try std.testing.expectError(error.DecisionConflict, mgr.initTransactionWithParticipantsCreatedAtAndRole(id, 100, 100, &roster, false));
    try std.testing.expectError(error.DecisionConflict, mgr.resolveIntentsWithExtraBatch(id, .aborted, 201, .{ .timeline_decision = abort }));
    try std.testing.expectError(error.MissingTimelineDecision, verifyDecisionReplay(&store, id, 200, abort));
    const state = blk: {
        var read = try store.beginReadTxn();
        defer read.abort();
        try std.testing.expectError(error.InvalidTimelineOwner, ParticipantState.read(a, &read, follower, id, "A"));
        break :blk try ParticipantState.read(a, &read, follower, id, "B");
    };
    defer state.deinit(a);
    try std.testing.expect(state.phase == .aborted and state.retired and !state.certified);
    try std.testing.expectEqual(@as(u32, 1), state.ordinal);
    try std.testing.expectEqual(@as(u64, 200), state.timestamp);
    try std.testing.expect(participantListsEqual(state.members, &roster));
    var decision = CoordinatorDecision{
        .owner = authority,
        .id = id,
        .status = .aborted,
        .version = 0,
        .finalized_at = 200,
        .logical = null,
        .participants = state.members,
        .certified = true,
    };
    try std.testing.expectError(error.IncompleteDelivery, reclaimTimelineRetirement(&store, entry(4), "B", authority, decision, 500));
    decision.retired = true;
    try std.testing.expectError(error.IncompleteDelivery, reclaimTimelineRetirement(&store, entry(4), "B", authority, decision, 200));
    decision.finalized_at += 1;
    try std.testing.expectError(error.InvalidTimelineDecision, reclaimTimelineRetirement(&store, entry(4), "B", authority, decision, 500));
    decision.finalized_at -= 1;
    try std.testing.expect(try mgr.keyExists(&makeSidecarKey(retirement_prefix, id)));
    for (0..2) |_| try reclaimTimelineRetirement(&store, entry(4), "B", authority, decision, 500);
    var read = try store.beginReadTxn();
    defer read.abort();
    try std.testing.expectError(error.TxnNotFound, ParticipantState.read(a, &read, follower, id, "B"));
    try std.testing.expectEqual(@as(u64, 4), (try visibility_receipts.readOrderedApplyReceiptTxn(&read)).?.index);
}

test "docstore statement timeline baseline rejects legacy work before and after prepare" {
    const a = std.testing.allocator;
    const path = try tempTestPath(a, "ordered-drain");
    defer a.free(path);
    cleanupTestDir(path);
    defer cleanupTestDir(path);
    var store = try DocStore.open(a, path, .{});
    defer store.close();
    var mgr = try TxnManager.init(a, &store);
    defer mgr.deinit();
    const id: TxnId = @splat(7);
    const entry: range_visibility.Entry = .{ .owner = .{ .lineage = @splat(21), .incarnation = @splat(22) }, .term = 3, .index = 8, .predecessor = 0 };
    const baseline: range_visibility.Command = .{ .baseline = @import("statement_timeline.zig").Time.tick(9) };
    try mgr.initTransaction(id, 100);
    for (0..2) |phase| {
        if (phase == 1) try mgr.writeIntents(id, &.{.{ .key = "row", .value = "value" }}, &.{});
        var w = try store.beginWriteTxn();
        defer w.abort();
        try std.testing.expectError(error.TimelineDrainRequired, visibility_receipts.stageVisibility(&w, entry, baseline));
        try std.testing.expect(try visibility_receipts.readOrderedApplyReceiptTxn(&w) == null);
        try std.testing.expect(try range_visibility.recoveryOwner(&w) == null);
    }
    try mgr.resolveIntents(id, .aborted, 200);
    {
        var w = try store.beginWriteTxn();
        errdefer w.abort();
        try std.testing.expectEqual(visibility_receipts.OrderedApplyDisposition.apply, try visibility_receipts.stageVisibility(&w, entry, baseline));
        try w.commit();
    }
    var retry = try store.beginWriteTxn();
    defer retry.abort();
    try std.testing.expectEqual(visibility_receipts.OrderedApplyDisposition.already_applied, try visibility_receipts.stageVisibility(&retry, entry, baseline));
    try std.testing.expectError(error.InvalidTimelineBaseline, visibility_receipts.stageVisibility(&retry, entry, .{ .baseline = @import("statement_timeline.zig").Time.tick(10) }));
}

test "docstore statement timeline successors carry only drained logical time across physical roots" {
    const a = std.testing.allocator;
    const path = try tempTestPath(a, "statement-successor");
    defer a.free(path);
    cleanupTestDir(path);
    defer cleanupTestDir(path);
    const tl = @import("statement_timeline.zig");
    const T = tl.Time;
    const owner = range_visibility.Owner{ .lineage = @splat(21), .incarnation = @splat(22) };
    const successor = range_visibility.Owner{ .lineage = owner.lineage, .incarnation = @splat(23) };
    const original = range_visibility.Entry{ .owner = owner, .term = 3, .index = 8, .predecessor = 0 };
    const entry = range_visibility.Entry{ .owner = successor, .term = 4, .index = 12, .predecessor = 8 };
    var parents: [2]range_visibility.Progress = undefined;
    {
        var store = try DocStore.open(a, path, .{});
        defer store.close();
        {
            var w = try store.beginWriteTxn();
            errdefer w.abort();
            _ = try visibility_receipts.stageVisibility(&w, original, .{ .baseline = T.tick(9) });
            try w.commit();
        }
        var txn = try store.beginWriteTxn();
        errdefer txn.abort();
        parents[0] = try range_visibility.drainedParent(&txn, owner);
        parents[1] = parents[0];
        try std.testing.expectError(error.InvalidTimelineOwner, visibility_receipts.stageSuccessor(&txn, entry, &parents, 0));
        parents[1].owner.incarnation = @splat(24);
        parents[1].position = .{ .term = 99, .index = 8000 };
        parents[1].last = T.tick(11);
        parents[1].closed = T.tick(14);
        try std.testing.expectEqual(T.tick(14), try range_visibility.successorFloor(successor, &parents));
        parents[1].last = T.tick(17);
        try std.testing.expectError(error.InvalidTimelinePosition, visibility_receipts.stageSuccessor(&txn, entry, &parents, 1));
        parents[0].closed = T.tick(10);
        try std.testing.expectError(error.InvalidTimelinePosition, visibility_receipts.stageSuccessor(&txn, entry, &parents, 0));
        parents[0].closed = T.tick(9);
        try std.testing.expectEqual(visibility_receipts.OrderedApplyDisposition.apply, try visibility_receipts.stageSuccessor(&txn, entry, &parents, 0));
        try txn.commit();
    }
    var store = try DocStore.open(a, path, .{});
    defer store.close();
    var txn = try store.beginWriteTxn();
    defer txn.abort();
    try std.testing.expectEqual(visibility_receipts.OrderedApplyDisposition.already_applied, try visibility_receipts.stageSuccessor(&txn, entry, &parents, 0));
    try std.testing.expectError(error.IncompatibleTimeline, range_visibility.Progress.load(&txn, owner));
    const after = try range_visibility.Progress.load(&txn, successor);
    try std.testing.expectEqual(entry.index, after.position.index);
    try std.testing.expectEqual(T.tick(17), after.closed);
    try std.testing.expectEqual(try T.tick(17).next(), (try after.propose(1, T.tick(0))).proposed);
    var span: [1]tl.Interval = undefined;
    _ = try range_visibility.primary(&txn, successor, &span);
    try std.testing.expectEqual(after.closed, span[0].since);
    parents[1].last = T.tick(18);
    try std.testing.expectError(error.InvalidTimelineBaseline, visibility_receipts.stageSuccessor(&txn, entry, &parents, 0));
}

test "docstore statement timeline reserves and resolves with real transaction intents" {
    const a = std.testing.allocator;
    const path = try tempTestPath(a, "ordered-visibility");
    defer a.free(path);
    cleanupTestDir(path);
    defer cleanupTestDir(path);
    const owner = range_visibility.Owner{ .lineage = @splat(21), .incarnation = @splat(22) };
    const id: TxnId = @splat(7);
    const T = @import("statement_timeline.zig").Time;
    const entry = struct {
        fn at(index: u64) range_visibility.Entry {
            return .{ .owner = owner, .term = 5, .index = index, .predecessor = index - 1 };
        }
    }.at;
    const key = "timeline:prepared";
    const writes = [_]WriteIntent{.{ .key = key, .value = "installed" }};
    {
        var store = try DocStore.open(a, path, .{});
        defer store.close();
        {
            var txn = try store.beginWriteTxn();
            errdefer txn.abort();
            _ = try visibility_receipts.stageVisibility(&txn, entry(1), .{ .baseline = T.tick(1) });
            try txn.commit();
        }
        var mgr = try TxnManager.init(a, &store);
        defer mgr.deinit();
        try mgr.initTransaction(id, 100);
        var prepare = MutationExtraBatch{ .timeline_vote = .{
            .entry = entry(2),
            .assignment = .{ .physical = 1, .dependency = T.tick(1), .proposed = T.tick(1) },
        } };
        try std.testing.expectError(error.StaleTimelineAssignment, mgr.writeIntentsExtraBatch(id, &writes, &.{}, prepare));
        try std.testing.expect(!try mgr.hasIntents(id));
        prepare.timeline_vote.?.assignment.proposed = T.tick(3);
        try mgr.writeIntentsExtraBatch(id, &writes, &.{}, prepare);
        try std.testing.expect(try mgr.hasIntents(id));
        var txn = try store.beginWriteTxn();
        errdefer txn.abort();
        try std.testing.expectError(error.TimelineDrainRequired, range_visibility.drainedParent(&txn, owner));
        _ = try visibility_receipts.stageVisibility(&txn, entry(3), .{ .close = T.tick(9) });
        try txn.commit();
    }
    {
        var store = try DocStore.open(a, path, .{});
        defer store.close();
        var mgr = try TxnManager.init(a, &store);
        defer mgr.deinit();
        try std.testing.expectError(error.TimelineDecisionRequired, mgr.writeIntents(id, &writes, &.{}));
        try std.testing.expectError(error.TimelineDecisionRequired, mgr.resolveIntents(id, .committed, 200));
        try std.testing.expectError(error.TimelineDecisionRequired, mgr.resolveIntents(id, .aborted, 200));
        try std.testing.expectError(error.InvalidTimelineDecision, mgr.resolveIntentsWithExtraBatch(id, .committed, 200, .{
            .timeline_decision = .{ .entry = entry(4), .commit = T.tick(2) },
        }));
        try std.testing.expect(try mgr.hasIntents(id));
        {
            var read = try store.beginReadTxn();
            defer read.abort();
            const marker = (try visibility_receipts.readOrderedApplyReceiptTxn(&read)).?;
            try std.testing.expectEqual(3, marker.index);
            const observed = try range_visibility.component(&read, owner, marker, &.{});
            try std.testing.expectEqual(@as(?T, T.tick(3)), observed.unresolved_min);
        }
        _ = try mgr.resolveIntentsWithExtraBatch(id, .committed, 200, .{
            .timeline_decision = .{ .entry = entry(4), .commit = T.tick(5) },
        });
        try std.testing.expect(!try mgr.hasIntents(id));
    }
    var store = try DocStore.open(a, path, .{});
    defer store.close();
    const row = try getVisibleDoc(&store, a, key);
    defer a.free(row);
    try std.testing.expectEqualStrings("installed", row);
    var mgr = try TxnManager.init(a, &store);
    defer mgr.deinit();
    try std.testing.expectError(error.TimelineDecisionRequired, mgr.resolveIntents(id, .committed, 200));
    try std.testing.expectError(error.InvalidTimelineDecision, mgr.resolveIntentsWithExtraBatch(id, .committed, 200, .{
        .timeline_decision = .{ .entry = entry(5), .commit = T.tick(6) },
    }));
    const retry = try mgr.resolveIntentsWithExtraBatch(id, .committed, 200, .{
        .timeline_decision = .{ .entry = entry(5), .commit = T.tick(5) },
    });
    try std.testing.expect(!retry.applied);
    var read = try store.beginReadTxn();
    defer read.abort();
    try std.testing.expectEqual(@as(?T, T.tick(5)), (try range_visibility.outcome(&read, id)).?.commit);
    const marker = (try visibility_receipts.readOrderedApplyReceiptTxn(&read)).?;
    try std.testing.expectEqual(5, marker.index);
    const observed = try range_visibility.component(&read, owner, marker, &.{});
    try std.testing.expectEqual(@as(?T, null), observed.unresolved_min);
    try std.testing.expectEqual(T.tick(9), observed.closed);
}

test "recoverTransactions resolves committed orphaned intents and cleans old record" {
    const alloc = std.testing.allocator;
    const path = try tempTestPath(alloc, "txn-recover-committed-orphan");
    defer alloc.free(path);
    cleanupTestDir(path);
    var store = try DocStore.open(alloc, path, .{});
    defer store.close();
    defer cleanupTestDir(path);

    var mgr = try TxnManager.init(alloc, &store);
    defer mgr.deinit();
    const txn_id: TxnId = .{ 6, 6, 6, 6, 6, 6, 6, 6, 6, 6, 6, 6, 6, 6, 6, 6 };
    try mgr.initTransaction(txn_id, 1_000);
    try mgr.writeIntents(txn_id, &.{
        .{ .key = "doc:orphan_commit", .value = "committed" },
    }, &.{});

    const committed = TxnRecord{
        .status = .committed,
        .begin_timestamp = 1_000,
        .commit_version = 2_000,
        .created_at = 1_000,
        .finalized_at = 2_000,
    };
    try mgr.saveTransactionRecord(makeRecordKey(txn_id), committed);

    const stats = try mgr.recoverTransactions(3_000, 4_000);
    try std.testing.expectEqual(@as(u64, 1), stats.resolved_finalized);
    try std.testing.expectEqual(@as(u64, 1), stats.cleaned_records);

    const doc = try getVisibleDoc(&store, alloc, "doc:orphan_commit");
    defer alloc.free(doc);
    try std.testing.expectEqualStrings("committed", doc);
    try std.testing.expectEqual(@as(?u64, 2_000), try ttl.readTimestamp(&store, alloc, "doc:orphan_commit"));
    try std.testing.expectError(TxnError.TxnNotFound, mgr.getTransactionStatus(txn_id));
}

test "recoverTransactions appends extra resolution batch for committed orphaned intents" {
    const alloc = std.testing.allocator;
    const path = try tempTestPath(alloc, "txn-recover-committed-extra");
    defer alloc.free(path);
    cleanupTestDir(path);
    var store = try DocStore.open(alloc, path, .{});
    defer store.close();
    defer cleanupTestDir(path);

    var mgr = try TxnManager.init(alloc, &store);
    defer mgr.deinit();
    const txn_id: TxnId = .{ 16, 16, 16, 16, 16, 16, 16, 16, 16, 16, 16, 16, 16, 16, 16, 16 };
    try mgr.initTransaction(txn_id, 1_000);
    try mgr.writeIntents(txn_id, &.{
        .{ .key = "doc:orphan_extra", .value = "committed" },
    }, &.{});

    const committed = TxnRecord{
        .status = .committed,
        .begin_timestamp = 1_000,
        .commit_version = 2_000,
        .created_at = 1_000,
        .finalized_at = 2_000,
    };
    try mgr.saveTransactionRecord(makeRecordKey(txn_id), committed);

    const Hook = struct {
        const extra_key = "\x00\x00__metadata__:txn-extra";
        const extra_value = "seen";

        fn build(
            ctx: ?*anyopaque,
            manager: *TxnManager,
            hook_txn_id: TxnId,
            status: TxnStatus,
            timestamp: u64,
        ) anyerror!ResolutionExtraBatch {
            _ = manager;
            _ = hook_txn_id;
            _ = timestamp;
            try std.testing.expectEqual(TxnStatus.committed, status);
            const hook_alloc: *Allocator = @ptrCast(@alignCast(ctx.?));
            const writes = try hook_alloc.alloc(docstore.KVPair, 1);
            errdefer hook_alloc.free(writes);
            writes[0] = .{
                .key = try hook_alloc.dupe(u8, extra_key),
                .value = try hook_alloc.dupe(u8, extra_value),
            };
            return .{ .writes = writes };
        }

        fn cleanup(ctx: ?*anyopaque, batch: ResolutionExtraBatch) void {
            const hook_alloc: *Allocator = @ptrCast(@alignCast(ctx.?));
            for (batch.writes) |item| {
                hook_alloc.free(@constCast(item.key));
                hook_alloc.free(@constCast(item.value));
            }
            if (batch.writes.len > 0) hook_alloc.free(@constCast(batch.writes));
        }
    };

    var hook_alloc = alloc;
    const stats = try mgr.recoverTransactionsWithExtraBatchHooks(3_000, 4_000, .{
        .ctx = &hook_alloc,
        .build = Hook.build,
        .cleanup = Hook.cleanup,
    });
    try std.testing.expectEqual(@as(u64, 1), stats.resolved_finalized);
    try std.testing.expectEqual(@as(u64, 1), stats.cleaned_records);

    const extra = try store.get(alloc, Hook.extra_key);
    defer alloc.free(extra);
    try std.testing.expectEqualStrings(Hook.extra_value, extra);
}

test "recoverTransactions cleans aborted orphaned intents and old record" {
    const alloc = std.testing.allocator;
    const path = try tempTestPath(alloc, "txn-recover-aborted-orphan");
    defer alloc.free(path);
    cleanupTestDir(path);
    var store = try DocStore.open(alloc, path, .{});
    defer store.close();
    defer cleanupTestDir(path);

    var mgr = try TxnManager.init(alloc, &store);
    defer mgr.deinit();
    const txn_id: TxnId = .{ 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7 };
    try mgr.initTransaction(txn_id, 1_500);
    try mgr.writeIntents(txn_id, &.{
        .{ .key = "doc:orphan_abort", .value = "aborted" },
    }, &.{});

    const aborted = TxnRecord{
        .status = .aborted,
        .begin_timestamp = 1_500,
        .commit_version = 0,
        .created_at = 1_500,
        .finalized_at = 2_500,
    };
    try mgr.saveTransactionRecord(makeRecordKey(txn_id), aborted);

    const stats = try mgr.recoverTransactions(3_000, 4_000);
    try std.testing.expectEqual(@as(u64, 1), stats.resolved_finalized);
    try std.testing.expectEqual(@as(u64, 1), stats.cleaned_records);

    _ = getVisibleDoc(&store, alloc, "doc:orphan_abort") catch |err| {
        try std.testing.expect(err == error.NotFound);
    };
    try std.testing.expectError(TxnError.TxnNotFound, mgr.getTransactionStatus(txn_id));
}

test "transaction participant resolution releases allocations once on every failure" {
    const Check = struct {
        fn run(failing: Allocator) !void {
            const alloc = std.testing.allocator;
            var backend = mem_backend.Backend.init(alloc, .{});
            defer backend.close();
            var runtime = try backend.runtimeStore(alloc, .{});
            defer runtime.deinit();
            var mgr = try TxnManager.init(alloc, &runtime);
            defer mgr.deinit();
            const txn: TxnId = @splat(38);
            try mgr.initTransactionWithParticipants(txn, 100, &.{ "first", "second" });
            try mgr.markParticipantResolved(txn, "first");
            mgr.alloc = failing;
            defer mgr.alloc = alloc;
            try mgr.markParticipantResolved(txn, "second");
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Check.run, .{});
}

test "transaction participants track unresolved members" {
    const alloc = std.testing.allocator;
    const path = try tempTestPath(alloc, "txn-participants");
    defer alloc.free(path);
    cleanupTestDir(path);
    var store = try DocStore.open(alloc, path, .{});
    defer store.close();
    defer cleanupTestDir(path);

    var mgr = try TxnManager.init(alloc, &store);
    defer mgr.deinit();
    const txn_id: TxnId = .{ 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8 };
    try mgr.initTransactionWithParticipants(txn_id, 1_000, &.{ "shard-a", "shard-b" });

    const participants = try mgr.getParticipants(alloc, txn_id);
    defer freeParticipantList(alloc, participants);
    try std.testing.expectEqual(@as(usize, 2), participants.len);

    const unresolved_initial = try mgr.getUnresolvedParticipants(alloc, txn_id);
    defer freeParticipantList(alloc, unresolved_initial);
    try std.testing.expectEqual(@as(usize, 2), unresolved_initial.len);

    try mgr.markParticipantResolved(txn_id, "shard-a");

    const unresolved_after = try mgr.getUnresolvedParticipants(alloc, txn_id);
    defer freeParticipantList(alloc, unresolved_after);
    try std.testing.expectEqual(@as(usize, 1), unresolved_after.len);
    try std.testing.expectEqualStrings("shard-b", unresolved_after[0]);
}

test "topology fence retains committed coordinator recovery obligations" {
    const alloc = std.testing.allocator;
    const path = try tempTestPath(alloc, "txn-topology-recovery-fence");
    defer alloc.free(path);
    cleanupTestDir(path);
    var store = try DocStore.open(alloc, path, .{});
    defer store.close();
    defer cleanupTestDir(path);

    var mgr = try TxnManager.init(alloc, &store);
    defer mgr.deinit();
    const txn_id: TxnId = .{ 4, 2, 4, 2, 4, 2, 4, 2, 4, 2, 4, 2, 4, 2, 4, 2 };
    try mgr.initTransactionWithParticipantsCreatedAtRoleAndRetention(
        txn_id,
        1_000,
        900,
        &.{ "local", "remote" },
        true,
        true,
    );
    try mgr.resolveIntents(txn_id, .committed, 2_000);
    try std.testing.expect(try mgr.defersCoordinatorAcknowledgement(txn_id));

    // A retained stable coordinator keeps its own acknowledgement unresolved
    // until the API session result is durable. Even after remote propagation
    // completes, topology must remain fenced across that handoff window.
    try std.testing.expect(try mgr.hasTopologySensitiveTransactions());
    try mgr.markParticipantResolved(txn_id, "remote");
    try std.testing.expect(try mgr.hasTopologySensitiveTransactions());
    try mgr.markParticipantResolved(txn_id, "local");
    try std.testing.expect(!try mgr.hasTopologySensitiveTransactions());

    // HA delivery debt is equally topology-sensitive even after every 2PC
    // participant has acknowledged the decision.
    const outbox_key = makeTransactionReplicationBatchOutboxKey(txn_id);
    try mgr.putValue(&outbox_key, "pending-mirror-delivery");
    try std.testing.expect(try mgr.hasTopologySensitiveTransactions());
    try mgr.clearReplicationOutbox(txn_id, .batch);
    try std.testing.expect(!try mgr.hasTopologySensitiveTransactions());
}

test "recoverTransactions preserves finalized record while participants remain unresolved" {
    const alloc = std.testing.allocator;
    const path = try tempTestPath(alloc, "txn-recover-unresolved-participants");
    defer alloc.free(path);
    cleanupTestDir(path);
    var store = try DocStore.open(alloc, path, .{});
    defer store.close();
    defer cleanupTestDir(path);

    var mgr = try TxnManager.init(alloc, &store);
    defer mgr.deinit();
    const txn_id: TxnId = .{ 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9 };
    try mgr.initTransactionWithParticipants(txn_id, 1_000, &.{ "local", "remote" });
    try mgr.writeIntents(txn_id, &.{
        .{ .key = "doc:participant_defer", .value = "value" },
    }, &.{});
    try mgr.resolveIntents(txn_id, .committed, 2_000);
    try mgr.markParticipantResolved(txn_id, "local");

    const stats = try mgr.recoverTransactions(3_000, 4_000);
    try std.testing.expectEqual(@as(u64, 1), stats.deferred_unresolved);
    try std.testing.expectEqual(@as(u64, 0), stats.cleaned_records);
    try std.testing.expectEqual(TxnStatus.committed, try mgr.getTransactionStatus(txn_id));
}

test "late committed resolve after stale auto-abort does not silently lose write" {
    const alloc = std.testing.allocator;
    const path = try tempTestPath(alloc, "txn-late-commit-after-auto-abort");
    defer alloc.free(path);
    cleanupTestDir(path);
    var store = try DocStore.open(alloc, path, .{});
    defer store.close();
    defer cleanupTestDir(path);

    var mgr = try TxnManager.init(alloc, &store);
    defer mgr.deinit();
    const txn_id: TxnId = .{ 2, 4, 2, 4, 2, 4, 2, 4, 2, 4, 2, 4, 2, 4, 2, 4 };
    // Auto-abort is a coordinator decision. A prepared non-coordinator must
    // retain its intents until it learns the replicated decision instead.
    try mgr.initTransactionWithParticipantsCreatedAtAndRole(
        txn_id,
        1_000,
        1_000,
        &.{ "coordinator", "participant" },
        true,
    );
    try mgr.writeIntents(txn_id, &.{
        .{ .key = "doc:late_commit_after_abort", .value = "committed-value" },
    }, &.{});

    const recovered = try mgr.recoverTransactions(2_000, 3_000);
    try std.testing.expectEqual(@as(u64, 1), recovered.auto_aborted);
    try std.testing.expectEqual(TxnStatus.aborted, try mgr.getTransactionStatus(txn_id));

    try std.testing.expectError(TxnError.DecisionConflict, mgr.resolveIntents(txn_id, .committed, 4_000));
    try std.testing.expectEqual(TxnStatus.aborted, try mgr.getTransactionStatus(txn_id));

    const doc = getVisibleDoc(&store, alloc, "doc:late_commit_after_abort") catch |err| switch (err) {
        error.NotFound => null,
        else => return err,
    };
    defer if (doc) |value| alloc.free(value);

    const ts = try ttl.readTimestamp(&store, alloc, "doc:late_commit_after_abort");

    try std.testing.expect(doc == null);
    try std.testing.expect(ts == null);
}

test "recoverTransactions cleans finalized record after all participants resolve" {
    const alloc = std.testing.allocator;
    const path = try tempTestPath(alloc, "txn-recover-all-participants-resolved");
    defer alloc.free(path);
    cleanupTestDir(path);
    var store = try DocStore.open(alloc, path, .{});
    defer store.close();
    defer cleanupTestDir(path);

    var mgr = try TxnManager.init(alloc, &store);
    defer mgr.deinit();
    const txn_id: TxnId = .{ 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3 };
    try mgr.initTransactionWithParticipants(txn_id, 1_000, &.{ "local", "remote" });
    try mgr.writeIntents(txn_id, &.{
        .{ .key = "doc:participant_clean", .value = "value" },
    }, &.{});
    try mgr.resolveIntents(txn_id, .committed, 2_000);
    try mgr.markParticipantResolved(txn_id, "local");
    try mgr.markParticipantResolved(txn_id, "remote");

    const stats = try mgr.recoverTransactions(3_000, 4_000);
    try std.testing.expectEqual(@as(u64, 1), stats.cleaned_records);
    try std.testing.expectError(TxnError.TxnNotFound, mgr.getTransactionStatus(txn_id));
}

test "retained terminal transactions honor the extended retry cutoff" {
    const alloc = std.testing.allocator;
    var backend = mem_backend.Backend.init(alloc, .{});
    defer backend.close();
    var runtime_store = try backend.runtimeStore(alloc, .{ .name = "retained-terminal" });
    defer runtime_store.deinit();

    var mgr = try TxnManager.init(alloc, &runtime_store);
    defer mgr.deinit();
    const txn_id: TxnId = @splat(5);
    try mgr.initTransactionWithParticipantsCreatedAtRoleAndRetention(
        txn_id,
        1_000,
        1_000,
        &.{},
        true,
        true,
    );
    try mgr.resolveIntents(txn_id, .committed, 2_000);

    const retained = try mgr.recoverTransactionsWithExtraBatchHooksAndOptions(
        3_000,
        4_000,
        .{},
        .{ .retained_cutoff_timestamp = 1_500 },
    );
    try std.testing.expectEqual(@as(u64, 0), retained.cleaned_records);
    try std.testing.expectEqual(TxnStatus.committed, try mgr.getTransactionStatus(txn_id));

    const expired = try mgr.recoverTransactionsWithExtraBatchHooksAndOptions(
        3_000,
        4_000,
        .{},
        .{ .retained_cutoff_timestamp = 3_000 },
    );
    try std.testing.expectEqual(@as(u64, 1), expired.cleaned_records);
    try std.testing.expectError(TxnError.TxnNotFound, mgr.getTransactionStatus(txn_id));
    try std.testing.expectError(TxnError.TxnNotFound, mgr.markParticipantResolved(txn_id, "late"));
    const resolved = try mgr.getResolvedParticipants(alloc, txn_id);
    defer freeParticipantList(alloc, resolved);
    try std.testing.expectEqual(@as(usize, 0), resolved.len);
}

test "transaction participant batch migrates legacy evidence atomically and cleans indexed membership" {
    const alloc = std.testing.allocator;
    var backend = mem_backend.Backend.init(alloc, .{});
    defer backend.close();
    var runtime = try backend.runtimeStore(alloc, .{});
    defer runtime.deinit();
    var mgr = try TxnManager.init(alloc, &runtime);
    defer mgr.deinit();
    const txn: TxnId = @splat(41);
    try mgr.initTransactionWithParticipants(txn, 100, &.{ "a", "b", "c" });
    try mgr.markParticipantResolved(txn, "a");
    try std.testing.expectError(error.InvalidParticipant, mgr.markParticipantsResolvedExtraBatch(txn, &.{ "b", "absent" }, .{}));
    const index_key = makeSidecarKey(participant_index_prefix, txn);
    try std.testing.expect(!(try mgr.keyExists(&index_key)));
    try mgr.markParticipantsResolvedExtraBatch(txn, &.{ "b", "b" }, .{});
    const first = try mgr.getResolvedParticipants(alloc, txn);
    defer freeParticipantList(alloc, first);
    try std.testing.expectEqual(@as(usize, 2), first.len);
    try std.testing.expectEqualStrings("a", first[0]);
    try std.testing.expectEqualStrings("b", first[1]);
    try mgr.markParticipantsResolvedExtraBatch(txn, &.{ "b", "c" }, .{});
    try mgr.markParticipantResolved(txn, "c");
    const unresolved = try mgr.getUnresolvedParticipants(alloc, txn);
    defer freeParticipantList(alloc, unresolved);
    try std.testing.expectEqual(@as(usize, 0), unresolved.len);
    const bytes = try mgr.getAlloc(alloc, &index_key);
    defer alloc.free(bytes);
    const index = try ParticipantIndex.decode(bytes);
    try std.testing.expectEqual(@as(u64, 3), index.enlisted);
    try std.testing.expectEqual(@as(u64, 3), index.resolved);
    try mgr.deleteTransactionMetadata(txn);
    try std.testing.expect(!(try mgr.keyExists(&index_key)));
    const resolutions = try mgr.scanPrefix(alloc, &makeSidecarKey(resolved_index_prefix, txn));
    defer backend_scan.freeResults(alloc, resolutions);
    try std.testing.expectEqual(@as(usize, 0), resolutions.len);
    try std.testing.expectError(error.TxnNotFound, mgr.markParticipantsResolvedExtraBatch(txn, &.{"a"}, .{}));
}

test "transaction participant batch releases migration allocations on every failure" {
    const Check = struct {
        fn run(failing: Allocator) !void {
            const alloc = std.testing.allocator;
            var backend = mem_backend.Backend.init(alloc, .{});
            defer backend.close();
            var runtime = try backend.runtimeStore(alloc, .{});
            defer runtime.deinit();
            var mgr = try TxnManager.init(alloc, &runtime);
            defer mgr.deinit();
            const txn: TxnId = @splat(42);
            try mgr.initTransactionWithParticipants(txn, 100, &.{ "a", "b", "c" });
            try mgr.markParticipantResolved(txn, "a");
            mgr.alloc = failing;
            defer mgr.alloc = alloc;
            try mgr.markParticipantsResolvedExtraBatch(txn, &.{ "b", "c" }, .{});
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Check.run, .{});
}

test "time series prepared revision scheme survives reopening and generic recovery" {
    const a = std.testing.allocator;
    const path = try tempTestPath(a, "txn-revision-recovery");
    defer a.free(path);
    defer cleanupTestDir(path);
    for ([_]bool{ false, true }) |modern| {
        cleanupTestDir(path);
        const id: TxnId = @splat(7);
        {
            var store = try DocStore.open(a, path, .{});
            defer store.close();
            var manager = try TxnManager.init(a, &store);
            defer manager.deinit();
            try manager.initTransaction(id, 1);
            try manager.writeIntentsExtraBatch(id, &.{.{ .key = "row", .value = "{}" }}, &.{}, .{ .document_revisions = modern });
            try manager.writeIntentsExtraBatch(id, &.{.{ .key = "row", .value = "{\"corrected\":true}" }}, &.{}, .{ .document_revisions = !modern });
            const raw = try store.get(a, &makeRecordKey(id));
            defer a.free(raw);
            try std.testing.expectEqual(@as(usize, if (modern) txn_record_v7_size else txn_record_v6_size), raw.len);
            try std.testing.expectEqual(modern, (try decodeRecord(raw)).document_revisions);
        }
        var store = try DocStore.open(a, path, .{});
        defer store.close();
        var manager = try TxnManager.init(a, &store);
        defer manager.deinit();
        try manager.resolveIntents(id, .committed, 0);
        const key = try internal_keys.ttlKeyAlloc(a, "row");
        defer a.free(key);
        const raw = try store.get(a, key);
        defer a.free(raw);
        try std.testing.expectEqual(@as(u64, if (modern) 1 else 0), ttl.writeVersion(raw).?);
        try std.testing.expectEqual(@as(usize, if (modern) 24 else 8), raw.len);
        try std.testing.expectEqual(@as(?i128, 0), ttl.sourceTimestamp(raw));
    }
}

test "time series source language reserves signed source slots before voting" {
    const intent: WriteIntent = .{ .key = "row", .value = "{}" };
    const legacy = try retainedIntentBytes(std.testing.allocator, intent);
    try std.testing.expectEqual(legacy, try retainedIntentBytesForLanguage(std.testing.allocator, intent, false));
    try std.testing.expectEqual(legacy + 16, try retainedIntentBytesForLanguage(std.testing.allocator, intent, true));
    const deleted: WriteIntent = .{ .key = "row", .value = null };
    try std.testing.expectEqual(try retainedIntentBytes(std.testing.allocator, deleted), try retainedIntentBytesForLanguage(std.testing.allocator, deleted, true));
}
