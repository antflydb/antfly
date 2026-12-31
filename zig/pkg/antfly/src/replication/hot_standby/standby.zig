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

//! Standby-side HA receive/apply progress.
//!
//! A standby durably stores received replication records before applying them,
//! then persists applied and safe-read LSN progress separately. The concrete DB
//! apply implementation plugs in through an idempotent callback; this module owns
//! the ordering, identity validation, and restart/catch-up invariants.

const std = @import("std");
const Allocator = std.mem.Allocator;
const Crc32 = @import("antfly_hash").Crc32;
const promotion = @import("promotion.zig");
const replication_log = @import("../../storage/hot_standby/replication_log.zig");
const replication_record = @import("antfly_local_sources").storage_db_replication_record;
const wal_mod = @import("../../storage/wal_runtime.zig");
const fs_paths = @import("antfly_runtime_fs").fs_paths;
const platform_sync = @import("antfly_platform").sync;

const progress_magic = [8]u8{ 'A', 'F', 'H', 'A', 'P', 'R', 'G', '\n' };
const progress_version: u16 = 1;
const progress_header_len: usize = 80;

const version_offset: usize = 8;
const header_len_offset: usize = 10;
const cluster_id_offset: usize = 12;
const shard_id_offset: usize = 20;
const table_id_offset: usize = 28;
const timeline_id_offset: usize = 36;
const epoch_offset: usize = 44;
const received_lsn_offset: usize = 52;
const applied_lsn_offset: usize = 60;
const safe_read_lsn_offset: usize = 68;
const header_crc_offset: usize = 76;

var test_path_counter: u64 = 0;

comptime {
    std.debug.assert(header_crc_offset + 4 == progress_header_len);
}

pub const Identity = struct {
    cluster_id: u64,
    shard_id: u64 = 0,
    table_id: u64 = 0,
    timeline_id: u64,
    epoch: u64,
};

pub fn validateIdentity(identity: Identity) !void {
    if (identity.cluster_id == 0) return error.InvalidIdentity;
    if (identity.timeline_id == 0) return error.InvalidIdentity;
    if (identity.epoch == 0) return error.InvalidIdentity;
}

/// Returns the identity recorded by the newest durable progress record, or
/// `null` when the progress WAL holds no records yet. This lets a caller that
/// only knows the data directory (for example `antfly standby --data-dir`) recover
/// the identity a standby was opened with instead of typing it. It does not
/// validate progress monotonicity; `Standby.open` still does that.
pub fn readPersistedIdentity(alloc: Allocator, progress_wal_path: [*:0]const u8, options: OpenOptions) !?Identity {
    var progress_wal = try wal_mod.WAL.open(progress_wal_path, options.progress_wal_options);
    defer progress_wal.close();
    _ = alloc;
    return (try Standby.ProgressScan.run(&progress_wal, null)).identity;
}

pub const Progress = struct {
    received_lsn: u64 = 0,
    applied_lsn: u64 = 0,
    safe_read_lsn: u64 = 0,

    pub fn nextReceiveLsn(self: Progress) u64 {
        return self.received_lsn + 1;
    }

    pub fn nextApplyLsn(self: Progress) u64 {
        return self.applied_lsn + 1;
    }
};

pub const PromotionRequest = struct {
    new_timeline_id: u64,
    new_epoch: u64,
    required_lsn: ?u64 = null,
    fencing_confirmed: bool = false,
    force: bool = false,
};

pub const PromotionResult = struct {
    switch_lsn: u64,
    old_identity: Identity,
    new_identity: Identity,
    forced: bool,
    data_loss_possible: bool,
};

pub const PromotionHandoff = struct {
    identity: Identity,
    switch_lsn: u64,
    next_lsn: u64,
    /// Local adoption authority only. The API handoff exposes the logical
    /// timeline and LSNs. A wrapping key change preserves the store ID.
    receive_store_id: ?[16]u8 = null,

    pub fn validate(self: PromotionHandoff) !void {
        if (self.switch_lsn == 0 or self.switch_lsn == std.math.maxInt(u64) or
            self.next_lsn != self.switch_lsn + 1) return error.InvalidPromotionHandoff;
    }

    pub fn requireLog(self: PromotionHandoff, log: *const replication_log.ReplicationLog) !void {
        try self.validate();
        if (!std.meta.eql(self.receive_store_id, log.directory_store_id) or log.lastLsn() < self.switch_lsn)
            return error.PromotedLogMismatch;
    }
};

// Receiver progress ends permanently at a successful ownership transfer.
// The last record binds that exact switch to the local receive and slot
// stores. A key rewrap preserves their IDs. No primary append needs to
// update this WAL, and its suffix never becomes standby replay authority.
const Adoption = struct {
    receive_store_id: ?[16]u8,
    slot_store_id: ?[16]u8,
    switch_digest: [32]u8,

    const version: u16 = 2;
    const record_len = 148;
    const checksum_offset = record_len - 4;

    fn encode(self: Adoption, identity: Identity, progress: Progress) [record_len]u8 {
        var out: [record_len]u8 = @splat(0);
        const base = encodeProgress(identity, progress);
        out[0..header_crc_offset].* = base[0..header_crc_offset].*;
        std.mem.writeInt(u16, out[version_offset..][0..2], version, .little);
        std.mem.writeInt(u16, out[header_len_offset..][0..2], record_len, .little);
        if (self.receive_store_id) |receive| {
            std.mem.writeInt(u32, out[76..80], 1, .little);
            out[80..96].* = receive;
            out[96..112].* = self.slot_store_id.?;
        }
        out[112..144].* = self.switch_digest;
        std.mem.writeInt(u32, out[checksum_offset..], Crc32.hash(out[0..checksum_offset]), .little);
        return out;
    }

    fn decode(bytes: *const [record_len]u8) !Adoption {
        const protected = std.mem.readInt(u32, bytes[76..80], .little);
        if (protected > 1 or (protected == 0 and !std.mem.allEqual(u8, bytes[80..112], 0)))
            return error.InvalidPromotionHandoff;
        return .{
            .receive_store_id = if (protected != 0) bytes[80..96].* else null,
            .slot_store_id = if (protected != 0) bytes[96..112].* else null,
            .switch_digest = bytes[112..144].*,
        };
    }
};

const ProgressRecord = struct {
    identity: Identity,
    adoption: ?Adoption = null,
    progress: Progress,
};

const ProgressReplay = struct {
    identity: ?Identity = null,
    adoption: ?Adoption = null,
    progress: Progress = .{},
};

const TimelineSwitchRecovery = struct {
    identity: Identity,
    progress: Progress,
};

pub const OpenOptions = struct {
    receive_log_options: replication_log.OpenOptions = .{},
    progress_wal_options: wal_mod.WalOptions = .{},
};

/// Success means the complete record is durably applied. A callback may return
/// CatalogPublicationProofPending after bounded, restartable preparation only;
/// the caller yields without acknowledging that record or advancing safe reads.
/// Every other error remains fatal to this apply attempt.
pub const ApplyFn = *const fn (ctx: *anyopaque, record: replication_record.RecordView) anyerror!void;

pub const ApplyOptions = struct {
    /// Zero preserves the historical unbounded behavior. Runtime callers that
    /// share a control-plane lock must set a finite record limit.
    max_records: usize = 0,
    /// Absolute deadline in the progress WAL's monotonic clock domain. Zero
    /// disables the elapsed-time limit. The deadline is checked after each
    /// durable record so every successful call
    /// makes progress even when one record itself exceeds the target window.
    deadline_ns: u64 = 0,
};

fn applyWindowExhausted(applied_count: usize, now_ns: u64, options: ApplyOptions) bool {
    return (options.max_records != 0 and applied_count >= options.max_records) or
        (options.deadline_ns != 0 and now_ns >= options.deadline_ns);
}

pub const Snapshot = struct {
    identity: Identity,
    progress: Progress,
};

pub const PathMatchResult = enum {
    match,
    receive_log_mismatch,
    progress_wal_mismatch,
};

pub const Standby = struct {
    alloc: Allocator,
    /// The activated seed is bound to the configured receiver identity.
    /// Replaying a validated timeline switch advances only identity_state.
    open_identity: Identity,
    identity_state: Identity,
    receive_log_path: [:0]u8,
    progress_wal_path: [:0]u8,
    receive_log: replication_log.ReplicationLog,
    progress_wal: wal_mod.WAL,
    /// Borrowed durability dependencies must survive conversion to a primary.
    progress_wal_options: wal_mod.WalOptions,
    progress_state: Progress,
    operation_mutex: std.atomic.Mutex = .unlocked,
    state_mutex: std.atomic.Mutex = .unlocked,
    consumed: bool = false,
    adoption: ?Adoption = null,
    adoption_uncertain: bool = false,

    pub fn open(
        alloc: Allocator,
        receive_log_path: [*:0]const u8,
        progress_wal_path: [*:0]const u8,
        identity: Identity,
        options: OpenOptions,
    ) !Standby {
        try validateIdentity(identity);
        try options.receive_log_options.requireCompanion(options.progress_wal_options);

        const owned_receive_log_path = try alloc.dupeSentinel(u8, std.mem.span(receive_log_path), 0);
        var receive_path_owned_locally = true;
        errdefer if (receive_path_owned_locally) alloc.free(owned_receive_log_path);
        const owned_progress_wal_path = try alloc.dupeSentinel(u8, std.mem.span(progress_wal_path), 0);
        var progress_path_owned_locally = true;
        errdefer if (progress_path_owned_locally) alloc.free(owned_progress_wal_path);
        var receive_log = try replication_log.ReplicationLog.open(owned_receive_log_path.ptr, options.receive_log_options);
        const progress_wal = wal_mod.WAL.open(owned_progress_wal_path.ptr, options.progress_wal_options) catch |err| {
            receive_log.close();
            return err;
        };
        var standby = Standby{
            .alloc = alloc,
            .open_identity = identity,
            .identity_state = identity,
            .receive_log_path = owned_receive_log_path,
            .progress_wal_path = owned_progress_wal_path,
            .receive_log = receive_log,
            .progress_wal = progress_wal,
            .progress_wal_options = options.progress_wal_options,
            .progress_state = .{},
        };
        receive_path_owned_locally = false;
        progress_path_owned_locally = false;
        errdefer standby.close();

        if (options.progress_wal_options.directory_keyring != null and try standby.progress_wal.directoryStoreId() == null)
            return error.LsmDirectoryKeyRequired;
        const replayed = try ProgressScan.run(&standby.progress_wal, &standby);
        standby.progress_state = replayed.progress;
        standby.adoption = replayed.adoption;
        const history = try standby.validateReceivedLog();
        if (history.identity) |received| {
            standby.identity_state = try advanceOpenIdentityFromReceived(standby.identity_state, received);
        }

        const durable_received_lsn = standby.receive_log.lastLsn();
        const replayed_progress = standby.progress_state;
        if (replayed.adoption) |record| {
            // The old receiver's watermarks stop at the switch. The rest
            // of the receive log belongs to the primary and can include
            // locally committed rows, retained cuts and artifact journals.
            // Never infer that those are unapplied standby records.
            const identity_at_switch = replayed.identity orelse return error.InvalidPromotionHandoff;
            try validateIdentityMatches(identity_at_switch, standby.identity_state);
            if (durable_received_lsn < replayed_progress.safe_read_lsn or
                !std.meta.eql(record.receive_store_id, standby.receive_log.directory_store_id) or
                !std.meta.eql(record.switch_digest, try standby.switchDigest(identity_at_switch, replayed_progress.safe_read_lsn)))
                return error.PromotedLogMismatch;
            return standby;
        }
        // A v1 receiver persisted its progress after receiving each record.
        // A WAL-only suffix at a switch could instead be a released writer's
        // log. Refuse to turn it into authority for destructive truncation.
        if (durable_received_lsn > replayed_progress.received_lsn and
            replayed_progress.safe_read_lsn != 0 and replayed_progress.applied_lsn == replayed_progress.safe_read_lsn and
            try standby.progressRecordTargetsTimelineSwitch(.{
                .identity = replayed.identity orelse standby.identity_state,
                .progress = .{
                    .received_lsn = replayed_progress.safe_read_lsn,
                    .applied_lsn = replayed_progress.safe_read_lsn,
                    .safe_read_lsn = replayed_progress.safe_read_lsn,
                },
            })) return error.PromotionRecoveryRequired;
        if (standby.progress_state.received_lsn > durable_received_lsn) {
            const can_recover_truncated_promotion = try standby.progressRecordTargetsTimelineSwitch(.{
                .identity = replayed.identity orelse standby.identity_state,
                .progress = .{
                    .received_lsn = durable_received_lsn,
                    .applied_lsn = durable_received_lsn,
                    .safe_read_lsn = durable_received_lsn,
                },
            });
            if (!can_recover_truncated_promotion) return error.ProgressAheadOfReceivedWal;
        }
        standby.progress_state.received_lsn = durable_received_lsn;
        if (try standby.recoverTimelineSwitch(replayed_progress)) |timeline_recovery| {
            standby.identity_state = timeline_recovery.identity;
            standby.progress_state = timeline_recovery.progress;
        } else if (try standby.recoverBootstrapCheckpoint(replayed_progress, history.first_lsn)) |checkpoint_progress| {
            standby.progress_state = checkpoint_progress;
        }
        try validateOpenIdentities(replayed.identity, history.identity, standby.identity_state);
        if (standby.progress_state.applied_lsn > standby.progress_state.received_lsn) return error.AppliedAheadOfReceived;
        if (standby.progress_state.safe_read_lsn > standby.progress_state.applied_lsn) return error.SafeReadAheadOfApplied;

        if (standby.progress_state.received_lsn != replayed_progress.received_lsn or
            standby.progress_state.applied_lsn != replayed_progress.applied_lsn or
            standby.progress_state.safe_read_lsn != replayed_progress.safe_read_lsn)
        {
            try standby.persistProgressForIdentity(standby.identity_state, standby.progress_state);
        }

        return standby;
    }

    pub fn close(self: *Standby) void {
        platform_sync.lockYielding(&self.operation_mutex);
        defer self.operation_mutex.unlock();
        if (self.consumed) return;
        const alloc = self.alloc;
        self.progress_wal.close();
        self.receive_log.close();
        alloc.free(self.progress_wal_path);
        alloc.free(self.receive_log_path);
        self.consumed = true;
    }

    /// Returns identity and progress from one synchronization point. Observers
    /// use a short publication lock and never wait behind receive-log I/O,
    /// database apply, or promotion resource transfer.
    pub fn snapshot(self: *const Standby) Snapshot {
        const mutable: *Standby = @constCast(self);
        platform_sync.lockYielding(&mutable.state_mutex);
        defer mutable.state_mutex.unlock();
        return .{
            .identity = mutable.identity_state,
            .progress = mutable.progress_state,
        };
    }

    /// The caller holds the exclusive operation lease; state publication still
    /// uses its independent short lock so observers remain race-free.
    pub fn snapshotLocked(self: *const Standby) Snapshot {
        return self.snapshot();
    }

    fn publishState(self: *Standby, identity: Identity, progress: Progress) void {
        platform_sync.lockYielding(&self.state_mutex);
        defer self.state_mutex.unlock();
        self.identity_state = identity;
        self.progress_state = progress;
    }

    pub fn identitySnapshot(self: *const Standby) Identity {
        return self.snapshot().identity;
    }

    pub fn currentProgress(self: *const Standby) Progress {
        return self.snapshot().progress;
    }

    pub fn nextReceiveLsn(self: *const Standby) u64 {
        return self.snapshot().progress.nextReceiveLsn();
    }

    pub fn nextApplyLsn(self: *const Standby) u64 {
        return self.snapshot().progress.nextApplyLsn();
    }

    /// Compares configured paths while holding the lifetime lease that protects
    /// the owned path buffers from promotion adoption or close.
    pub fn pathsMatch(
        self: *Standby,
        alloc: Allocator,
        io: std.Io,
        receive_log_path: []const u8,
        progress_wal_path: []const u8,
    ) !PathMatchResult {
        try self.lockExclusive();
        defer self.unlockExclusive();
        if (!try fs_paths.pathsReferToSameExistingFile(alloc, io, receive_log_path, self.receive_log_path))
            return .receive_log_mismatch;
        if (!try fs_paths.pathsReferToSameExistingFile(alloc, io, progress_wal_path, self.progress_wal_path))
            return .progress_wal_mismatch;
        return .match;
    }

    pub fn receive(self: *Standby, record: replication_record.Record) !u64 {
        try self.lockExclusive();
        defer self.unlockExclusive();
        return try self.receiveLocked(record);
    }

    /// The caller must hold the exclusive standby operation lease.
    pub fn receiveLocked(self: *Standby, record: replication_record.Record) !u64 {
        try self.checkReceiver();
        if (record.kind == .timeline_switch) {
            return try self.receiveTimelineSwitch(record);
        }

        try self.validateRecord(record);
        if (record.lsn <= self.progress_state.received_lsn) return error.RecordAlreadyReceived;

        const durable_received_lsn = self.receive_log.lastLsn();
        if (record.lsn <= durable_received_lsn) {
            if (record.lsn != self.progress_state.received_lsn + 1) return error.UnexpectedRecordLsn;
            var existing = (try self.receive_log.entryAt(self.alloc, record.lsn)) orelse return error.MissingReceivedRecord;
            defer existing.deinit(self.alloc);
            try self.validateRecord(existing.record);
            if (!recordsEqual(existing.record, record)) return error.ConflictingReceivedRecord;

            var next = self.progress_state;
            next.received_lsn = record.lsn;
            try self.persistProgressForIdentity(self.identity_state, next);
            self.publishState(self.identity_state, next);
            return record.lsn;
        }

        if (record.lsn != self.progress_state.received_lsn + 1) return error.UnexpectedRecordLsn;
        if (record.previous_lsn != self.progress_state.received_lsn) return error.UnexpectedPreviousLsn;

        const lsn = try self.receive_log.append(self.alloc, record);
        var next = self.progress_state;
        next.received_lsn = lsn;
        try self.persistProgressForIdentity(self.identity_state, next);
        self.publishState(self.identity_state, next);
        return lsn;
    }

    fn receiveTimelineSwitch(self: *Standby, record: replication_record.Record) !u64 {
        if (record.cluster_id != self.identity_state.cluster_id) return error.WrongCluster;
        if (!scopeDimensionMatches(self.identity_state.shard_id, record.shard_id)) return error.WrongShard;
        if (!scopeDimensionMatches(self.identity_state.table_id, record.table_id)) return error.WrongTable;
        if (record.timeline_id <= self.identity_state.timeline_id) return error.InvalidTimelineSwitch;
        if (record.epoch <= self.identity_state.epoch) return error.InvalidTimelineSwitch;
        if (record.lsn != self.progress_state.received_lsn + 1) return error.UnexpectedRecordLsn;
        if (record.previous_lsn != self.progress_state.received_lsn) return error.UnexpectedPreviousLsn;
        if (self.progress_state.applied_lsn != self.progress_state.received_lsn or
            self.progress_state.safe_read_lsn != self.progress_state.applied_lsn) return error.TimelineSwitchRequiresAppliedProgress;

        const lsn = try self.receive_log.append(self.alloc, record);
        const next_identity = Identity{
            .cluster_id = record.cluster_id,
            .shard_id = self.identity_state.shard_id,
            .table_id = self.identity_state.table_id,
            .timeline_id = record.timeline_id,
            .epoch = record.epoch,
        };
        const next_progress = Progress{
            .received_lsn = lsn,
            .applied_lsn = lsn,
            .safe_read_lsn = lsn,
        };
        try self.publishSwitchProgress(next_identity, next_progress);
        return lsn;
    }

    pub fn bootstrapCheckpoint(self: *Standby, checkpoint_lsn: u64, payload: []const u8) !void {
        try self.lockExclusive();
        defer self.unlockExclusive();
        try self.checkReceiver();
        if (checkpoint_lsn == 0) return error.InvalidCheckpointLsn;
        if (self.progress_state.received_lsn != 0 or
            self.progress_state.applied_lsn != 0 or
            self.progress_state.safe_read_lsn != 0 or
            self.receive_log.lastLsn() != 0) return error.StandbyAlreadyBootstrapped;

        _ = try self.receive_log.bootstrapAt(self.alloc, .{
            .kind = .checkpoint,
            .payload_codec = .json,
            .cluster_id = self.identity_state.cluster_id,
            .shard_id = self.identity_state.shard_id,
            .table_id = self.identity_state.table_id,
            .timeline_id = self.identity_state.timeline_id,
            .epoch = self.identity_state.epoch,
            .lsn = checkpoint_lsn,
            .previous_lsn = checkpoint_lsn - 1,
            .payload = payload,
        });

        const next = Progress{
            .received_lsn = checkpoint_lsn,
            .applied_lsn = checkpoint_lsn,
            .safe_read_lsn = checkpoint_lsn,
        };
        self.persistProgressForIdentity(self.identity_state, next) catch |err| {
            // bootstrapAt has already established the durable checkpoint.
            self.publishState(self.identity_state, next);
            return err;
        };
        self.publishState(self.identity_state, next);
    }

    /// Proves that an already-open receive stream was bootstrapped from the
    /// exact same activated seed generation. LSN comparison alone is
    /// insufficient: progress from a different materialized snapshot can be
    /// numerically ahead while referring to data this runtime never opened.
    pub fn verifyBootstrapCheckpoint(self: *Standby, checkpoint_lsn: u64, payload: []const u8) !void {
        try self.lockExclusive();
        defer self.unlockExclusive();
        if (checkpoint_lsn == 0) return error.InvalidCheckpointLsn;
        const entry = (try self.receive_log.entryAt(self.alloc, checkpoint_lsn)) orelse
            return error.StandbyBootstrapCheckpointMissing;
        defer {
            var owned = entry;
            owned.deinit(self.alloc);
        }
        const record = entry.record;
        if (record.kind != .checkpoint or record.payload_codec != .json or
            record.cluster_id != self.open_identity.cluster_id or
            record.shard_id != self.open_identity.shard_id or
            record.table_id != self.open_identity.table_id or
            record.timeline_id != self.open_identity.timeline_id or
            record.epoch != self.open_identity.epoch or
            record.lsn != checkpoint_lsn or record.previous_lsn != checkpoint_lsn - 1 or
            !std.mem.eql(u8, record.payload, payload))
        {
            return error.StandbyBootstrapCheckpointMismatch;
        }
    }

    /// Construct an apply deadline using the same clock as durable progress.
    pub fn applyDeadlineAfter(self: *const Standby, duration_ns: u64) u64 {
        return self.progress_wal.clock.nowNs() +| duration_ns;
    }

    pub fn applyAvailable(self: *Standby, ctx: *anyopaque, apply_fn: ApplyFn) !usize {
        try self.lockExclusive();
        defer self.unlockExclusive();
        return try self.applyAvailableLocked(ctx, apply_fn);
    }

    /// The caller must hold the exclusive standby operation lease.
    pub fn applyAvailableLocked(self: *Standby, ctx: *anyopaque, apply_fn: ApplyFn) !usize {
        return try self.applyAvailableLockedWithOptions(ctx, apply_fn, .{});
    }

    /// The caller must hold the exclusive standby operation lease. A bounded
    /// caller can cooperatively release an outer role/control-plane lock
    /// without weakening per-record durability or promotion exclusion.
    pub fn applyAvailableLockedWithOptions(
        self: *Standby,
        ctx: *anyopaque,
        apply_fn: ApplyFn,
        options: ApplyOptions,
    ) !usize {
        try self.checkReceiver();
        const last_lsn = self.receive_log.lastLsn();
        if (self.progress_state.applied_lsn >= last_lsn) {
            if (self.progress_state.applied_lsn < self.progress_state.received_lsn) return error.MissingReceivedRecord;
            return 0;
        }

        // The operation lease fixes the receive-log tail. Own just the next
        // indexed record, not two complete copies of the remaining backlog.
        // A deferred proof or exhausted window never reads its successors.
        var applied_count: usize = 0;
        var expected_lsn = self.progress_state.applied_lsn + 1;
        while (expected_lsn <= last_lsn) {
            var entry = (try self.receive_log.entryAt(self.alloc, expected_lsn)) orelse return error.MissingReceivedRecord;
            defer entry.deinit(self.alloc);
            if (entry.record.lsn != expected_lsn) return error.MissingReceivedRecord;
            try self.validateRecord(entry.record);
            apply_fn(ctx, entry.record) catch |err| switch (err) {
                error.CatalogPublicationProofPending => break,
                else => return err,
            };

            var next = self.progress_state;
            next.applied_lsn = entry.record.lsn;
            next.safe_read_lsn = entry.record.lsn;
            try self.persistProgressForIdentity(self.identity_state, next);
            self.publishState(self.identity_state, next);

            applied_count += 1;
            if (expected_lsn == last_lsn or applyWindowExhausted(applied_count, self.progress_wal.clock.nowNs(), options)) break;
            expected_lsn += 1;
        }

        return applied_count;
    }

    pub fn promote(self: *Standby, request: PromotionRequest) !PromotionResult {
        try self.lockExclusive();
        defer self.unlockExclusive();
        try self.checkReceiver();
        if (request.new_timeline_id <= self.identity_state.timeline_id) return error.InvalidTimelineSwitch;
        if (request.new_epoch <= self.identity_state.epoch) return error.InvalidTimelineSwitch;
        const assessment = promotion.assessProgress(self.progress_state.received_lsn, self.progress_state.applied_lsn, .{
            .required_lsn = request.required_lsn,
            .fencing_confirmed = request.fencing_confirmed,
            .force = request.force,
        });
        if (assessment.requires_fencing) return error.FencingRequired;
        if (assessment.requires_force) return error.PromotionRequiresForce;
        if (request.force and self.progress_state.applied_lsn < self.progress_state.received_lsn)
            try self.receive_log.requireNoPendingArtifactJournal(self.alloc, self.progress_state.applied_lsn + 1, self.progress_state.received_lsn);

        const old_identity = self.identity_state;
        const new_identity = Identity{
            .cluster_id = self.identity_state.cluster_id,
            .shard_id = self.identity_state.shard_id,
            .table_id = self.identity_state.table_id,
            .timeline_id = request.new_timeline_id,
            .epoch = request.new_epoch,
        };
        const switch_lsn = self.progress_state.received_lsn + 1;
        const payload = try promotionPayload(self.alloc, old_identity, new_identity, assessment.required_lsn, request.force, assessment.data_loss_possible);
        defer self.alloc.free(payload);

        _ = try self.receive_log.append(self.alloc, .{
            .kind = .timeline_switch,
            .payload_codec = .json,
            .cluster_id = new_identity.cluster_id,
            .shard_id = new_identity.shard_id,
            .table_id = new_identity.table_id,
            .timeline_id = new_identity.timeline_id,
            .epoch = new_identity.epoch,
            .lsn = switch_lsn,
            .previous_lsn = switch_lsn - 1,
            .payload = payload,
        });

        const promoted_progress = Progress{
            .received_lsn = switch_lsn,
            .applied_lsn = switch_lsn,
            .safe_read_lsn = switch_lsn,
        };
        try self.publishSwitchProgress(new_identity, promoted_progress);

        return .{
            .switch_lsn = switch_lsn,
            .old_identity = old_identity,
            .new_identity = new_identity,
            .forced = request.force,
            .data_loss_possible = assessment.data_loss_possible,
        };
    }

    pub fn promotedPrimaryHandoff(self: *Standby) !PromotionHandoff {
        try self.lockExclusive();
        defer self.unlockExclusive();
        if (self.adoption_uncertain) return error.PromotionRecoveryRequired;
        if (self.progress_state.safe_read_lsn == 0) return error.StandbyNotPromoted;
        if (self.progress_state.applied_lsn != self.progress_state.safe_read_lsn) return error.PromotionNotApplied;

        const switch_lsn = self.progress_state.safe_read_lsn;
        var entry = (try self.receive_log.entryAt(self.alloc, switch_lsn)) orelse return error.MissingReceivedRecord;
        defer entry.deinit(self.alloc);
        if (entry.record.kind != .timeline_switch) return error.StandbyNotPromoted;
        try self.validateRecord(entry.record);
        if (switch_lsn == std.math.maxInt(u64)) return error.InvalidPromotionHandoff;

        if (self.progress_state.received_lsn > switch_lsn) {
            // A retry can observe a post-switch suffix received before
            // ownership moved to the new primary. Apply the same artifact
            // retention rule as the initial forced promotion.
            try self.receive_log.requireNoPendingArtifactJournal(self.alloc, switch_lsn + 1, self.progress_state.received_lsn);
            try self.receive_log.truncateAfter(switch_lsn);
            const truncated_progress = Progress{
                .received_lsn = switch_lsn,
                .applied_lsn = switch_lsn,
                .safe_read_lsn = switch_lsn,
            };
            try self.publishSwitchProgress(self.identity_state, truncated_progress);
        } else if (self.progress_state.received_lsn != switch_lsn) {
            return error.PromotionNotApplied;
        }

        return .{
            .identity = self.identity_state,
            .switch_lsn = switch_lsn,
            .next_lsn = switch_lsn + 1,
            .receive_store_id = self.receive_log.directory_store_id,
        };
    }

    pub fn lockExclusive(self: *Standby) !void {
        platform_sync.lockYielding(&self.operation_mutex);
        if (self.consumed) {
            self.operation_mutex.unlock();
            return error.StandbyConsumed;
        }
    }

    pub fn unlockExclusive(self: *Standby) void {
        self.operation_mutex.unlock();
    }

    fn checkReceiver(self: *const Standby) !void {
        if (self.adoption != null) return error.StandbyAlreadyPromoted;
        if (self.adoption_uncertain) return error.PromotionRecoveryRequired;
    }

    /// Only a sealed receiver can contain a primary suffix. Call under
    /// the operation lock before using the receive log as a writer.
    pub fn adoptedLocked(self: *const Standby) bool {
        return self.adoption != null;
    }

    fn switchDigest(self: *Standby, identity: Identity, lsn: u64) ![32]u8 {
        var entry = (try self.receive_log.entryAt(self.alloc, lsn)) orelse return error.MissingPromotionSwitch;
        defer entry.deinit(self.alloc);
        const record = entry.record;
        if (record.kind != .timeline_switch or record.cluster_id != identity.cluster_id or
            record.shard_id != identity.shard_id or record.table_id != identity.table_id or
            !recordMatchesTimeline(record, identity)) return error.PromotedLogMismatch;
        var digest: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(entry.encoded, &digest, .{});
        return digest;
    }

    /// Publish the final receiver record under the same lease that hands
    /// off the WAL. A failure after dispatch requires reopening the WAL to
    /// determine whether the record committed. Never append a second marker.
    pub fn sealAdoptionLocked(self: *Standby, handoff: PromotionHandoff, slot_store_id: ?[16]u8) !void {
        if (self.adoption_uncertain) return error.PromotionRecoveryRequired;
        try handoff.requireLog(&self.receive_log);
        const progress = self.progress_state;
        if (!std.meta.eql(handoff.identity, self.identity_state) or progress.received_lsn != handoff.switch_lsn or
            progress.applied_lsn != handoff.switch_lsn or progress.safe_read_lsn != handoff.switch_lsn or
            (handoff.receive_store_id == null) != (slot_store_id == null)) return error.InvalidPromotionHandoff;
        const record: Adoption = .{
            .receive_store_id = handoff.receive_store_id,
            .slot_store_id = slot_store_id,
            .switch_digest = try self.switchDigest(handoff.identity, handoff.switch_lsn),
        };
        if (self.adoption) |prior| {
            if (!std.meta.eql(record, prior)) return error.PromotedLogMismatch;
            return;
        }
        if (self.receive_log.lastLsn() != handoff.switch_lsn) return error.PromotedLogMismatch;
        const encoded = record.encode(self.identity_state, progress);
        // The switch must outlive the marker even when ordinary receiver
        // traffic uses asynchronous WAL commits.
        try self.receive_log.wal.sync(true);
        self.adoption_uncertain = true;
        _ = try self.progress_wal.appendSynced(&encoded);
        self.adoption = record;
        self.adoption_uncertain = false;
    }

    /// Transfers the receive log after the caller has acquired the exclusive
    /// standby operation lease. The standby remains a valid consumed tombstone
    /// so blocked operations can fail deterministically instead of observing
    /// poisoned memory.
    pub fn consumePromotedReceiveLogLocked(self: *Standby) replication_log.ReplicationLog {
        std.debug.assert(!self.consumed and self.adoption != null);
        const log = self.receive_log;
        self.progress_wal.close();
        self.alloc.free(self.progress_wal_path);
        self.alloc.free(self.receive_log_path);
        self.consumed = true;
        return log;
    }

    const ReceivedHistory = struct {
        owner: *Standby,
        first_lsn: u64 = 0,
        last_lsn: u64 = 0,
        identity: ?Identity = null,

        fn accept(history: *@This(), record: replication_record.RecordView) !void {
            const self = history.owner;
            if (history.last_lsn == 0) {
                history.first_lsn = record.lsn;
            } else if (record.previous_lsn != history.last_lsn) return error.MissingReceivedRecord;
            history.last_lsn = record.lsn;
            if (record.cluster_id != self.identity_state.cluster_id) return error.WrongCluster;
            if (!scopeDimensionMatches(self.identity_state.shard_id, record.shard_id)) return error.WrongShard;
            if (!scopeDimensionMatches(self.identity_state.table_id, record.table_id)) return error.WrongTable;
            if (self.adoption != null and record.lsn > self.progress_state.safe_read_lsn and
                record.kind == .timeline_switch) return error.InvalidPromotionHandoff;
            if (history.identity) |current| {
                if (recordMatchesTimeline(record, current)) return;
                if (record.kind != .timeline_switch) return error.WrongTimeline;
                if (record.timeline_id <= current.timeline_id) return error.InvalidTimelineSwitch;
                if (record.epoch <= current.epoch) return error.InvalidTimelineSwitch;
            }
            history.identity = .{
                .cluster_id = record.cluster_id,
                .shard_id = self.identity_state.shard_id,
                .table_id = self.identity_state.table_id,
                .timeline_id = record.timeline_id,
                .epoch = record.epoch,
            };
        }
    };

    fn validateReceivedLog(self: *Standby) !ReceivedHistory {
        var history = ReceivedHistory{ .owner = self };
        try self.receive_log.visitRecords(&history, ReceivedHistory.accept);
        // A cursor may omit an unreadable value. A missing terminal entry
        // must not turn a truncated view into a valid primary history.
        if (history.last_lsn != self.receive_log.lastLsn()) return error.MissingReceivedRecord;
        return history;
    }

    fn recoverBootstrapCheckpoint(self: *Standby, replayed_progress: Progress, first_lsn: u64) !?Progress {
        if (replayed_progress.received_lsn != 0 or
            replayed_progress.applied_lsn != 0 or
            replayed_progress.safe_read_lsn != 0) return null;

        const durable_received_lsn = self.receive_log.lastLsn();
        if (durable_received_lsn == 0) return null;

        if (first_lsn != durable_received_lsn) return null;
        var entry = (try self.receive_log.entryAt(self.alloc, first_lsn)) orelse return error.MissingReceivedRecord;
        defer entry.deinit(self.alloc);
        const checkpoint = entry.record;
        if (checkpoint.kind != .checkpoint) return null;
        try self.validateRecord(checkpoint);
        if (checkpoint.lsn != durable_received_lsn) return error.MissingReceivedRecord;
        return Progress{
            .received_lsn = checkpoint.lsn,
            .applied_lsn = checkpoint.lsn,
            .safe_read_lsn = checkpoint.lsn,
        };
    }

    fn recoverTimelineSwitch(self: *Standby, replayed_progress: Progress) !?TimelineSwitchRecovery {
        const durable_received_lsn = self.receive_log.lastLsn();
        if (durable_received_lsn == 0) return null;
        if (replayed_progress.received_lsn >= durable_received_lsn) return null;

        var entry = (try self.receive_log.entryAt(self.alloc, durable_received_lsn)) orelse return error.MissingReceivedRecord;
        defer entry.deinit(self.alloc);
        if (entry.record.kind != .timeline_switch) return null;
        if (entry.record.cluster_id != self.identity_state.cluster_id) return error.WrongCluster;
        if (!scopeDimensionMatches(self.identity_state.shard_id, entry.record.shard_id)) return error.WrongShard;
        if (!scopeDimensionMatches(self.identity_state.table_id, entry.record.table_id)) return error.WrongTable;
        if (entry.record.timeline_id < self.identity_state.timeline_id) return error.WrongTimeline;
        if (entry.record.timeline_id == self.identity_state.timeline_id and entry.record.epoch != self.identity_state.epoch) return error.WrongEpoch;
        if (entry.record.timeline_id > self.identity_state.timeline_id and entry.record.epoch <= self.identity_state.epoch) return error.InvalidTimelineSwitch;
        if (entry.record.previous_lsn != replayed_progress.received_lsn) return error.MissingReceivedRecord;

        return .{
            .identity = .{
                .cluster_id = entry.record.cluster_id,
                .shard_id = self.identity_state.shard_id,
                .table_id = self.identity_state.table_id,
                .timeline_id = entry.record.timeline_id,
                .epoch = entry.record.epoch,
            },
            .progress = .{
                .received_lsn = entry.record.lsn,
                .applied_lsn = entry.record.lsn,
                .safe_read_lsn = entry.record.lsn,
            },
        };
    }

    fn validateRecord(self: *const Standby, record: replication_record.RecordView) !void {
        if (record.cluster_id != self.identity_state.cluster_id) return error.WrongCluster;
        if (!scopeDimensionMatches(self.identity_state.shard_id, record.shard_id)) return error.WrongShard;
        if (!scopeDimensionMatches(self.identity_state.table_id, record.table_id)) return error.WrongTable;
        if (record.timeline_id != self.identity_state.timeline_id) return error.WrongTimeline;
        if (record.epoch != self.identity_state.epoch) return error.WrongEpoch;
    }

    const ProgressScan = struct {
        owner: ?*Standby,
        replay: ProgressReplay = .{},
        last_lsn: u64 = 0,

        fn run(wal: *wal_mod.WAL, owner: ?*Standby) !ProgressReplay {
            var scan = ProgressScan{ .owner = owner };
            try wal.iterateFromStreamingWithContext(1, &scan, ProgressScan.accept);
            if (scan.last_lsn != wal.lastLsn()) return error.MissingProgressRecord;
            return scan.replay;
        }

        fn accept(scan: *@This(), entry: wal_mod.WalEntry) !wal_mod.WAL.ScanAction {
            // Progress is append-only and starts at one. Missing records
            // could conceal a transfer, including an otherwise terminal one.
            if (entry.lsn - 1 != scan.last_lsn) return error.MissingProgressRecord;
            scan.last_lsn = entry.lsn;
            const replay = scan.replay;
            const current_identity = replay.identity;
            if (replay.adoption != null) return error.InvalidPromotionHandoff;
            const decoded = try decodeProgressRecord(entry.data);
            const self = scan.owner orelse {
                scan.replay.identity = decoded.identity;
                scan.replay.adoption = decoded.adoption;
                return .@"continue";
            };
            if (decoded.identity.cluster_id != self.identity_state.cluster_id) return error.WrongCluster;
            if (decoded.identity.shard_id != self.identity_state.shard_id) return error.WrongShard;
            if (decoded.identity.table_id != self.identity_state.table_id) return error.WrongTable;

            if (current_identity) |current| {
                if (decoded.identity.timeline_id < current.timeline_id) return error.NonMonotonicTimeline;
                if (decoded.identity.timeline_id == current.timeline_id and decoded.identity.epoch != current.epoch) return error.WrongEpoch;
                if (decoded.identity.timeline_id > current.timeline_id and decoded.identity.epoch <= current.epoch) return error.InvalidTimelineSwitch;
            }

            if (decoded.progress.applied_lsn > decoded.progress.received_lsn) return error.AppliedAheadOfReceived;
            if (decoded.progress.safe_read_lsn > decoded.progress.applied_lsn) return error.SafeReadAheadOfApplied;
            if (decoded.progress.received_lsn < replay.progress.received_lsn or
                decoded.progress.applied_lsn < replay.progress.applied_lsn or
                decoded.progress.safe_read_lsn < replay.progress.safe_read_lsn)
            {
                if (!try self.progressRecordTargetsTimelineSwitch(decoded)) return error.NonMonotonicProgress;
            }
            if (decoded.adoption != null) {
                // The marker may only seal the immediately preceding full
                // switch receipt. It cannot synthesize a timeline or LSN.
                if (current_identity == null or !std.meta.eql(current_identity.?, decoded.identity) or
                    !std.meta.eql(replay.progress, decoded.progress) or decoded.progress.received_lsn == 0 or
                    decoded.progress.safe_read_lsn != decoded.progress.received_lsn)
                    return error.InvalidPromotionHandoff;
            }
            scan.replay = .{
                .identity = decoded.identity,
                .adoption = decoded.adoption,
                .progress = decoded.progress,
            };
            return .@"continue";
        }
    };

    fn progressRecordTargetsTimelineSwitch(self: *Standby, decoded: ProgressRecord) !bool {
        if (decoded.progress.received_lsn == 0 or
            decoded.progress.received_lsn != decoded.progress.applied_lsn or
            decoded.progress.received_lsn != decoded.progress.safe_read_lsn) return false;

        var entry = (try self.receive_log.entryAt(self.alloc, decoded.progress.received_lsn)) orelse return false;
        defer entry.deinit(self.alloc);
        return entry.record.kind == .timeline_switch and
            entry.record.cluster_id == decoded.identity.cluster_id and
            entry.record.shard_id == decoded.identity.shard_id and
            entry.record.table_id == decoded.identity.table_id and
            entry.record.timeline_id == decoded.identity.timeline_id and
            entry.record.epoch == decoded.identity.epoch;
    }

    // The receive WAL already owns the switch or truncation. Publish its
    // identity even if the progress write fails, so the old timeline stays
    // fenced. Require cold reconciliation before any further write or a
    // terminal record that depends on this exact progress receipt.
    fn publishSwitchProgress(self: *Standby, identity: Identity, progress: Progress) !void {
        defer self.publishState(identity, progress);
        errdefer self.adoption_uncertain = true;
        try self.persistProgressForIdentity(identity, progress);
    }

    fn persistProgressForIdentity(self: *Standby, identity: Identity, progress: Progress) !void {
        if (progress.applied_lsn > progress.received_lsn) return error.AppliedAheadOfReceived;
        if (progress.safe_read_lsn > progress.applied_lsn) return error.SafeReadAheadOfApplied;

        const encoded = encodeProgress(identity, progress);
        _ = try self.progress_wal.append(&encoded);
    }
};

fn scopeDimensionMatches(expected: u64, actual: u64) bool {
    return expected == 0 or actual == expected;
}

fn recordMatchesTimeline(record: replication_record.RecordView, identity: Identity) bool {
    return record.cluster_id == identity.cluster_id and
        record.timeline_id == identity.timeline_id and
        record.epoch == identity.epoch;
}

fn recordsEqual(left: replication_record.RecordView, right: replication_record.RecordView) bool {
    return left.kind == right.kind and
        left.payload_codec == right.payload_codec and
        left.flags == right.flags and
        left.cluster_id == right.cluster_id and
        left.shard_id == right.shard_id and
        left.table_id == right.table_id and
        left.timeline_id == right.timeline_id and
        left.epoch == right.epoch and
        left.lsn == right.lsn and
        left.previous_lsn == right.previous_lsn and
        left.commit_timestamp_ns == right.commit_timestamp_ns and
        std.mem.eql(u8, left.payload, right.payload);
}

fn validateIdentityMatches(actual: Identity, expected: Identity) !void {
    if (actual.cluster_id != expected.cluster_id) return error.WrongCluster;
    if (actual.shard_id != expected.shard_id) return error.WrongShard;
    if (actual.table_id != expected.table_id) return error.WrongTable;
    if (actual.timeline_id != expected.timeline_id) return error.WrongTimeline;
    if (actual.epoch != expected.epoch) return error.WrongEpoch;
}

fn advanceOpenIdentityFromReceived(expected: Identity, received: Identity) !Identity {
    if (received.cluster_id != expected.cluster_id) return error.WrongCluster;
    if (received.shard_id != expected.shard_id) return error.WrongShard;
    if (received.table_id != expected.table_id) return error.WrongTable;
    if (received.timeline_id < expected.timeline_id) return error.WrongTimeline;
    if (received.timeline_id == expected.timeline_id) {
        if (received.epoch != expected.epoch) return error.WrongEpoch;
        return expected;
    }
    if (received.epoch <= expected.epoch) return error.InvalidTimelineSwitch;
    return received;
}

fn validateOpenIdentities(progress_identity: ?Identity, received_identity: ?Identity, expected: Identity) !void {
    if (received_identity) |received| {
        try validateIdentityMatches(received, expected);
    }

    const progress = progress_identity orelse return;
    if (recordIdentityEquals(progress, expected)) return;
    if (received_identity == null) return validateIdentityMatches(progress, expected);
    if (progress.cluster_id != expected.cluster_id) return error.WrongCluster;
    if (progress.shard_id != expected.shard_id) return error.WrongShard;
    if (progress.table_id != expected.table_id) return error.WrongTable;
    if (progress.timeline_id > expected.timeline_id) return error.WrongTimeline;
    if (progress.epoch > expected.epoch) return error.WrongEpoch;
}

fn recordIdentityEquals(actual: Identity, expected: Identity) bool {
    return actual.cluster_id == expected.cluster_id and
        actual.shard_id == expected.shard_id and
        actual.table_id == expected.table_id and
        actual.timeline_id == expected.timeline_id and
        actual.epoch == expected.epoch;
}

fn promotionPayload(
    alloc: Allocator,
    old_identity: Identity,
    new_identity: Identity,
    required_lsn: u64,
    forced: bool,
    data_loss_possible: bool,
) ![]u8 {
    return try std.json.Stringify.valueAlloc(alloc, .{
        .parent_timeline_id = old_identity.timeline_id,
        .new_timeline_id = new_identity.timeline_id,
        .parent_epoch = old_identity.epoch,
        .new_epoch = new_identity.epoch,
        .required_lsn = required_lsn,
        .forced = forced,
        .data_loss_possible = data_loss_possible,
    }, .{});
}

fn encodeProgress(identity: Identity, progress: Progress) [progress_header_len]u8 {
    var out: [progress_header_len]u8 = undefined;
    @memset(&out, 0);
    @memcpy(out[0..8], &progress_magic);
    std.mem.writeInt(u16, out[version_offset..][0..2], progress_version, .little);
    std.mem.writeInt(u16, out[header_len_offset..][0..2], progress_header_len, .little);
    std.mem.writeInt(u64, out[cluster_id_offset..][0..8], identity.cluster_id, .little);
    std.mem.writeInt(u64, out[shard_id_offset..][0..8], identity.shard_id, .little);
    std.mem.writeInt(u64, out[table_id_offset..][0..8], identity.table_id, .little);
    std.mem.writeInt(u64, out[timeline_id_offset..][0..8], identity.timeline_id, .little);
    std.mem.writeInt(u64, out[epoch_offset..][0..8], identity.epoch, .little);
    std.mem.writeInt(u64, out[received_lsn_offset..][0..8], progress.received_lsn, .little);
    std.mem.writeInt(u64, out[applied_lsn_offset..][0..8], progress.applied_lsn, .little);
    std.mem.writeInt(u64, out[safe_read_lsn_offset..][0..8], progress.safe_read_lsn, .little);
    std.mem.writeInt(u32, out[header_crc_offset..][0..4], Crc32.hash(out[0..header_crc_offset]), .little);
    return out;
}

fn decodeProgress(bytes: []const u8, expected_identity: Identity) !Progress {
    const record = try decodeProgressRecord(bytes);
    try validateIdentityMatches(record.identity, expected_identity);
    return record.progress;
}

fn decodeProgressRecord(bytes: []const u8) !ProgressRecord {
    if (bytes.len < progress_header_len) return error.EndOfStream;
    if (!std.mem.eql(u8, bytes[0..8], &progress_magic)) return error.InvalidMagic;
    const decoded_version = std.mem.readInt(u16, bytes[version_offset..][0..2], .little);
    const header_len: usize = switch (decoded_version) {
        progress_version => progress_header_len,
        Adoption.version => Adoption.record_len,
        else => return error.UnsupportedVersion,
    };
    if (bytes.len < header_len) return error.EndOfStream;
    if (bytes.len != header_len) return error.TrailingBytes;
    if (std.mem.readInt(u16, bytes[header_len_offset..][0..2], .little) != header_len) return error.UnsupportedHeaderLength;
    const checksum_offset = header_len - 4;
    const stored_crc = std.mem.readInt(u32, bytes[checksum_offset..][0..4], .little);
    if (stored_crc != Crc32.hash(bytes[0..checksum_offset])) return error.HeaderCrcMismatch;

    const decoded_identity = Identity{
        .cluster_id = std.mem.readInt(u64, bytes[cluster_id_offset..][0..8], .little),
        .shard_id = std.mem.readInt(u64, bytes[shard_id_offset..][0..8], .little),
        .table_id = std.mem.readInt(u64, bytes[table_id_offset..][0..8], .little),
        .timeline_id = std.mem.readInt(u64, bytes[timeline_id_offset..][0..8], .little),
        .epoch = std.mem.readInt(u64, bytes[epoch_offset..][0..8], .little),
    };

    return .{
        .identity = decoded_identity,
        .adoption = if (decoded_version == Adoption.version) try Adoption.decode(bytes[0..Adoption.record_len]) else null,
        .progress = .{
            .received_lsn = std.mem.readInt(u64, bytes[received_lsn_offset..][0..8], .little),
            .applied_lsn = std.mem.readInt(u64, bytes[applied_lsn_offset..][0..8], .little),
            .safe_read_lsn = std.mem.readInt(u64, bytes[safe_read_lsn_offset..][0..8], .little),
        },
    };
}

fn baseRecord(identity: Identity, lsn: u64, payload: []const u8) replication_record.Record {
    return .{
        .kind = .batch_mutation,
        .cluster_id = identity.cluster_id,
        .shard_id = identity.shard_id,
        .table_id = identity.table_id,
        .timeline_id = identity.timeline_id,
        .epoch = identity.epoch,
        .lsn = lsn,
        .previous_lsn = lsn - 1,
        .payload = payload,
    };
}

fn timelineSwitchRecord(identity: Identity, lsn: u64, previous_lsn: u64) replication_record.Record {
    return .{
        .kind = .timeline_switch,
        .payload_codec = .json,
        .cluster_id = identity.cluster_id,
        .shard_id = identity.shard_id,
        .table_id = identity.table_id,
        .timeline_id = identity.timeline_id,
        .epoch = identity.epoch,
        .lsn = lsn,
        .previous_lsn = previous_lsn,
        .payload = "{\"parent_timeline_id\":1,\"new_timeline_id\":2,\"parent_epoch\":1,\"new_epoch\":2,\"required_lsn\":2,\"forced\":false,\"data_loss_possible\":false}",
    };
}

const TestPaths = struct {
    receive_log: [:0]u8,
    progress_wal: [:0]u8,

    pub fn deinit(self: TestPaths, alloc: Allocator) void {
        alloc.free(self.receive_log);
        alloc.free(self.progress_wal);
    }
};

fn testPaths(alloc: Allocator, comptime name: []const u8) !TestPaths {
    const nonce = @atomicRmw(u64, &test_path_counter, .Add, 1, .seq_cst);
    const receive_raw = try std.fmt.allocPrint(
        alloc,
        ".zig-cache/tmp/ha-standby-" ++ name ++ "-receive-{d}-{d}",
        .{ std.testing.random_seed, nonce },
    );
    defer alloc.free(receive_raw);
    const progress_raw = try std.fmt.allocPrint(
        alloc,
        ".zig-cache/tmp/ha-standby-" ++ name ++ "-progress-{d}-{d}",
        .{ std.testing.random_seed, nonce },
    );
    defer alloc.free(progress_raw);

    var io_impl = std.Io.Threaded.init(alloc, .{});
    defer io_impl.deinit();
    std.Io.Dir.cwd().deleteTree(io_impl.io(), receive_raw) catch {};
    std.Io.Dir.cwd().deleteTree(io_impl.io(), progress_raw) catch {};

    return .{
        .receive_log = try alloc.dupeSentinel(u8, receive_raw, 0),
        .progress_wal = try alloc.dupeSentinel(u8, progress_raw, 0),
    };
}

const ApplyCapture = struct {
    alloc: Allocator,
    payloads: std.ArrayListUnmanaged([]u8) = .empty,
    fail_at_lsn: u64 = 0,

    pub fn deinit(self: *ApplyCapture) void {
        for (self.payloads.items) |payload| self.alloc.free(payload);
        self.payloads.deinit(self.alloc);
        self.* = undefined;
    }

    fn apply(ctx: *anyopaque, record: replication_record.RecordView) !void {
        const self: *ApplyCapture = @ptrCast(@alignCast(ctx));
        if (record.lsn == self.fail_at_lsn) return error.IntentionalApplyFailure;
        const owned = try self.alloc.dupe(u8, record.payload);
        errdefer self.alloc.free(owned);
        try self.payloads.append(self.alloc, owned);
    }
};

const TimelineSwitchPayload = struct {
    parent_timeline_id: u64,
    new_timeline_id: u64,
    parent_epoch: u64,
    new_epoch: u64,
    required_lsn: u64,
    forced: bool,
    data_loss_possible: bool,
};

test "storage.hot_standby standby apply window has independent work and time bounds" {
    try std.testing.expect(!applyWindowExhausted(7, 249, .{
        .max_records = 8,
        .deadline_ns = 250,
    }));
    try std.testing.expect(applyWindowExhausted(8, 249, .{
        .max_records = 8,
        .deadline_ns = 250,
    }));
    try std.testing.expect(applyWindowExhausted(1, 250, .{
        .max_records = 8,
        .deadline_ns = 250,
    }));
    try std.testing.expect(!applyWindowExhausted(std.math.maxInt(usize), std.math.maxInt(u64), .{}));
}

test "storage.hot_standby standby rejects invalid open identity" {
    const alloc = std.testing.allocator;
    const valid = Identity{ .cluster_id = 10, .timeline_id = 1, .epoch = 1 };
    const paths = try testPaths(alloc, "invalid-open-identity");
    defer paths.deinit(alloc);

    var zero_cluster = valid;
    zero_cluster.cluster_id = 0;
    try std.testing.expectError(error.InvalidIdentity, Standby.open(alloc, paths.receive_log.ptr, paths.progress_wal.ptr, zero_cluster, .{}));

    var zero_timeline = valid;
    zero_timeline.timeline_id = 0;
    try std.testing.expectError(error.InvalidIdentity, Standby.open(alloc, paths.receive_log.ptr, paths.progress_wal.ptr, zero_timeline, .{}));

    var zero_epoch = valid;
    zero_epoch.epoch = 0;
    try std.testing.expectError(error.InvalidIdentity, Standby.open(alloc, paths.receive_log.ptr, paths.progress_wal.ptr, zero_epoch, .{}));
}

test "storage.hot_standby standby allows whole instance shard table identity" {
    const alloc = std.testing.allocator;
    const identity = Identity{ .cluster_id = 10, .shard_id = 0, .table_id = 0, .timeline_id = 1, .epoch = 1 };
    const paths = try testPaths(alloc, "whole-instance-identity");
    defer paths.deinit(alloc);

    var standby = try Standby.open(alloc, paths.receive_log.ptr, paths.progress_wal.ptr, identity, .{});
    defer standby.close();
    try std.testing.expectEqual(@as(u64, 1), standby.nextReceiveLsn());
}

test "storage.hot_standby standby whole instance identity accepts mixed table records across reopen" {
    const alloc = std.testing.allocator;
    const identity = Identity{ .cluster_id = 10, .shard_id = 0, .table_id = 0, .timeline_id = 1, .epoch = 1 };
    const paths = try testPaths(alloc, "whole-instance-mixed-records");
    defer paths.deinit(alloc);

    {
        var standby = try Standby.open(alloc, paths.receive_log.ptr, paths.progress_wal.ptr, identity, .{});
        defer standby.close();

        var first = baseRecord(identity, 1, "one");
        first.shard_id = 20;
        first.table_id = 30;
        var second = baseRecord(identity, 2, "two");
        second.shard_id = 21;
        second.table_id = 31;
        _ = try standby.receive(first);
        _ = try standby.receive(second);

        var capture = ApplyCapture{ .alloc = alloc };
        defer capture.deinit();
        try std.testing.expectEqual(@as(usize, 2), try standby.applyAvailable(&capture, ApplyCapture.apply));
    }

    {
        var reopened = try Standby.open(alloc, paths.receive_log.ptr, paths.progress_wal.ptr, identity, .{});
        defer reopened.close();
        try std.testing.expectEqual(identity, reopened.identitySnapshot());
        try std.testing.expectEqual(@as(u64, 2), reopened.currentProgress().safe_read_lsn);
    }
}

test "storage.hot_standby standby snapshots do not wait behind the operation lease" {
    const alloc = std.testing.allocator;
    const identity = Identity{ .cluster_id = 10, .timeline_id = 1, .epoch = 1 };
    const paths = try testPaths(alloc, "snapshot-publication-lock");
    defer paths.deinit(alloc);

    var standby = try Standby.open(alloc, paths.receive_log.ptr, paths.progress_wal.ptr, identity, .{});
    defer standby.close();
    const Worker = struct {
        standby: *Standby,
        started: std.atomic.Value(bool) = .init(false),
        done: std.atomic.Value(bool) = .init(false),

        fn run(self: *@This()) void {
            self.started.store(true, .release);
            _ = self.standby.snapshot();
            self.done.store(true, .release);
        }
    };

    try standby.lockExclusive();
    var operation_locked = true;
    defer if (operation_locked) standby.unlockExclusive();
    var worker = Worker{ .standby = &standby };
    var thread = try std.testing.io.concurrent(Worker.run, .{&worker});
    while (!worker.started.load(.acquire)) std.atomic.spinLoopHint();
    var attempts: usize = 0;
    while (!worker.done.load(.acquire) and attempts < 1_000) : (attempts += 1)
        std.testing.io.sleep(.fromNanoseconds(1), .awake) catch {};
    const completed_while_operation_locked = worker.done.load(.acquire);
    standby.unlockExclusive();
    operation_locked = false;
    thread.await(std.testing.io);
    try std.testing.expect(completed_while_operation_locked);
}

test "storage.hot_standby standby path observation is fenced after consumption" {
    const alloc = std.testing.allocator;
    const identity = Identity{ .cluster_id = 10, .timeline_id = 1, .epoch = 1 };
    const paths = try testPaths(alloc, "path-observation");
    defer paths.deinit(alloc);

    var standby = try Standby.open(alloc, paths.receive_log.ptr, paths.progress_wal.ptr, identity, .{});
    var io_impl = std.Io.Threaded.init(alloc, .{});
    defer io_impl.deinit();
    try std.testing.expectEqual(
        PathMatchResult.match,
        try standby.pathsMatch(alloc, io_impl.io(), paths.receive_log, paths.progress_wal),
    );
    standby.close();
    try std.testing.expectError(
        error.StandbyConsumed,
        standby.pathsMatch(alloc, io_impl.io(), paths.receive_log, paths.progress_wal),
    );
    try std.testing.expectEqual(identity, standby.snapshot().identity);
}

test "storage.hot_standby standby receives applies and persists progress across reopen" {
    const alloc = std.testing.allocator;
    const identity = Identity{ .cluster_id = 10, .shard_id = 20, .table_id = 30, .timeline_id = 1, .epoch = 1 };
    const paths = try testPaths(alloc, "reopen");
    defer paths.deinit(alloc);

    {
        var standby = try Standby.open(alloc, paths.receive_log.ptr, paths.progress_wal.ptr, identity, .{});
        defer standby.close();
        try std.testing.expectEqual(@as(u64, 1), standby.nextReceiveLsn());
        _ = try standby.receive(baseRecord(identity, 1, "one"));
        _ = try standby.receive(baseRecord(identity, 2, "two"));

        var capture = ApplyCapture{ .alloc = alloc };
        defer capture.deinit();
        try std.testing.expectEqual(@as(usize, 2), try standby.applyAvailable(&capture, ApplyCapture.apply));
        try std.testing.expectEqual(@as(usize, 2), capture.payloads.items.len);
        try std.testing.expectEqualStrings("one", capture.payloads.items[0]);
        try std.testing.expectEqualStrings("two", capture.payloads.items[1]);
    }

    {
        var reopened = try Standby.open(alloc, paths.receive_log.ptr, paths.progress_wal.ptr, identity, .{});
        defer reopened.close();
        const progress = reopened.currentProgress();
        try std.testing.expectEqual(@as(u64, 2), progress.received_lsn);
        try std.testing.expectEqual(@as(u64, 2), progress.applied_lsn);
        try std.testing.expectEqual(@as(u64, 2), progress.safe_read_lsn);

        var capture = ApplyCapture{ .alloc = alloc };
        defer capture.deinit();
        try std.testing.expectEqual(@as(usize, 0), try reopened.applyAvailable(&capture, ApplyCapture.apply));
    }
}

test "storage.hot_standby standby replays received wal after crash before apply" {
    const alloc = std.testing.allocator;
    const identity = Identity{ .cluster_id = 10, .shard_id = 20, .table_id = 30, .timeline_id = 1, .epoch = 1 };
    const paths = try testPaths(alloc, "catch-up");
    defer paths.deinit(alloc);

    {
        var standby = try Standby.open(alloc, paths.receive_log.ptr, paths.progress_wal.ptr, identity, .{});
        defer standby.close();
        _ = try standby.receive(baseRecord(identity, 1, "one"));
        _ = try standby.receive(baseRecord(identity, 2, "two"));
    }

    {
        var reopened = try Standby.open(alloc, paths.receive_log.ptr, paths.progress_wal.ptr, identity, .{});
        defer reopened.close();
        const before = reopened.currentProgress();
        try std.testing.expectEqual(@as(u64, 2), before.received_lsn);
        try std.testing.expectEqual(@as(u64, 0), before.applied_lsn);

        var capture = ApplyCapture{ .alloc = alloc };
        defer capture.deinit();
        try std.testing.expectEqual(@as(usize, 2), try reopened.applyAvailable(&capture, ApplyCapture.apply));
        try std.testing.expectEqualStrings("one", capture.payloads.items[0]);
        try std.testing.expectEqualStrings("two", capture.payloads.items[1]);
    }
}

test "storage.hot_standby standby rejects wrong identity and receive gaps" {
    const alloc = std.testing.allocator;
    const identity = Identity{ .cluster_id = 10, .shard_id = 20, .table_id = 30, .timeline_id = 1, .epoch = 1 };
    const paths = try testPaths(alloc, "identity");
    defer paths.deinit(alloc);

    var standby = try Standby.open(alloc, paths.receive_log.ptr, paths.progress_wal.ptr, identity, .{});
    defer standby.close();

    var wrong_cluster = baseRecord(identity, 1, "wrong");
    wrong_cluster.cluster_id = 99;
    try std.testing.expectError(error.WrongCluster, standby.receive(wrong_cluster));

    var wrong_timeline = baseRecord(identity, 1, "wrong");
    wrong_timeline.timeline_id = 2;
    try std.testing.expectError(error.WrongTimeline, standby.receive(wrong_timeline));

    try std.testing.expectError(error.UnexpectedRecordLsn, standby.receive(baseRecord(identity, 2, "gap")));
    var wrong_previous = baseRecord(identity, 1, "wrong-previous");
    wrong_previous.previous_lsn = 9;
    try std.testing.expectError(error.UnexpectedPreviousLsn, standby.receive(wrong_previous));
    _ = try standby.receive(baseRecord(identity, 1, "one"));
    try std.testing.expectError(error.RecordAlreadyReceived, standby.receive(baseRecord(identity, 1, "duplicate")));
}

test "storage.hot_standby seed verification retains the parent identity after a durable timeline switch" {
    const alloc = std.testing.allocator;
    const parent = Identity{ .cluster_id = 10, .shard_id = 20, .table_id = 30, .timeline_id = 1, .epoch = 1 };
    const promoted = Identity{ .cluster_id = 10, .shard_id = 20, .table_id = 30, .timeline_id = 2, .epoch = 3 };
    const paths = try testPaths(alloc, "seed-promotion");
    defer paths.deinit(alloc);

    {
        var standby = try Standby.open(alloc, paths.receive_log.ptr, paths.progress_wal.ptr, parent, .{});
        defer standby.close();
        try standby.bootstrapCheckpoint(41, "seed-a");
        _ = try standby.receive(timelineSwitchRecord(promoted, 42, 41));
        try standby.verifyBootstrapCheckpoint(41, "seed-a");
    }

    {
        var reopened = try Standby.open(alloc, paths.receive_log.ptr, paths.progress_wal.ptr, parent, .{});
        defer reopened.close();
        try reopened.verifyBootstrapCheckpoint(41, "seed-a");
        try std.testing.expectError(error.StandbyBootstrapCheckpointMismatch, reopened.verifyBootstrapCheckpoint(41, "seed-b"));
        try std.testing.expectError(error.StandbyBootstrapCheckpointMismatch, reopened.verifyBootstrapCheckpoint(42, "seed-a"));
        try std.testing.expectEqualDeep(promoted, reopened.identitySnapshot());
        try std.testing.expectEqual(@as(u64, 43), reopened.nextReceiveLsn());
        try std.testing.expectError(error.WrongTimeline, reopened.receive(baseRecord(parent, 43, "stale")));
    }

    // A caller cannot claim the original checkpoint with the successor
    // timeline or an unrelated epoch, even when the payload and LSN match.
    var other_epoch = parent;
    other_epoch.epoch = 2;
    for ([_]Identity{ promoted, other_epoch }) |unrelated| {
        var reopened = try Standby.open(alloc, paths.receive_log.ptr, paths.progress_wal.ptr, unrelated, .{});
        defer reopened.close();
        try std.testing.expectError(error.StandbyBootstrapCheckpointMismatch, reopened.verifyBootstrapCheckpoint(41, "seed-a"));
    }
}

test "storage.hot_standby standby follows promoted timeline switch after applying parent timeline" {
    const alloc = std.testing.allocator;
    const parent = Identity{ .cluster_id = 10, .shard_id = 20, .table_id = 30, .timeline_id = 1, .epoch = 1 };
    const promoted = Identity{ .cluster_id = 10, .shard_id = 20, .table_id = 30, .timeline_id = 2, .epoch = 2 };
    const paths = try testPaths(alloc, "follow-timeline");
    defer paths.deinit(alloc);

    {
        var standby = try Standby.open(alloc, paths.receive_log.ptr, paths.progress_wal.ptr, parent, .{});
        defer standby.close();

        _ = try standby.receive(baseRecord(parent, 1, "one"));
        _ = try standby.receive(baseRecord(parent, 2, "two"));
        try std.testing.expectError(error.TimelineSwitchRequiresAppliedProgress, standby.receive(timelineSwitchRecord(promoted, 3, 2)));

        var capture = ApplyCapture{ .alloc = alloc };
        defer capture.deinit();
        try std.testing.expectEqual(@as(usize, 2), try standby.applyAvailable(&capture, ApplyCapture.apply));

        try std.testing.expectEqual(@as(u64, 3), try standby.receive(timelineSwitchRecord(promoted, 3, 2)));
        try std.testing.expectEqual(promoted.timeline_id, standby.identity_state.timeline_id);
        try std.testing.expectEqual(promoted.epoch, standby.identity_state.epoch);
        try std.testing.expectEqual(@as(u64, 3), standby.currentProgress().received_lsn);
        try std.testing.expectEqual(@as(u64, 3), standby.currentProgress().applied_lsn);
        try std.testing.expectEqual(@as(u64, 3), standby.currentProgress().safe_read_lsn);

        _ = try standby.receive(baseRecord(promoted, 4, "new-timeline"));
        try std.testing.expectError(error.WrongTimeline, standby.receive(baseRecord(parent, 5, "old-timeline")));
    }

    {
        var reopened = try Standby.open(alloc, paths.receive_log.ptr, paths.progress_wal.ptr, promoted, .{});
        defer reopened.close();
        try std.testing.expectEqual(@as(u64, 4), reopened.currentProgress().received_lsn);
        try std.testing.expectEqual(@as(u64, 3), reopened.currentProgress().applied_lsn);

        var capture = ApplyCapture{ .alloc = alloc };
        defer capture.deinit();
        try std.testing.expectEqual(@as(usize, 1), try reopened.applyAvailable(&capture, ApplyCapture.apply));
        try std.testing.expectEqualStrings("new-timeline", capture.payloads.items[0]);
    }
}

test "storage.hot_standby standby receive retry reconciles durable record when progress lags" {
    const alloc = std.testing.allocator;
    const identity = Identity{ .cluster_id = 10, .shard_id = 20, .table_id = 30, .timeline_id = 1, .epoch = 1 };
    const paths = try testPaths(alloc, "receive-retry");
    defer paths.deinit(alloc);

    var standby = try Standby.open(alloc, paths.receive_log.ptr, paths.progress_wal.ptr, identity, .{});
    defer standby.close();

    const first = baseRecord(identity, 1, "one");
    _ = try standby.receive(first);
    standby.progress_state = .{};

    try std.testing.expectEqual(@as(u64, 1), try standby.receive(first));
    try std.testing.expectEqual(@as(u64, 1), standby.currentProgress().received_lsn);
    try std.testing.expectEqual(@as(u64, 0), standby.currentProgress().applied_lsn);
    try std.testing.expectEqual(@as(u64, 1), standby.receive_log.lastLsn());

    standby.progress_state = .{};
    try std.testing.expectError(error.ConflictingReceivedRecord, standby.receive(baseRecord(identity, 1, "different")));
    try std.testing.expectEqual(@as(u64, 0), standby.currentProgress().received_lsn);
}

test "storage.hot_standby standby does not advance applied lsn when apply fails" {
    const alloc = std.testing.allocator;
    const identity = Identity{ .cluster_id = 10, .shard_id = 20, .table_id = 30, .timeline_id = 1, .epoch = 1 };
    const paths = try testPaths(alloc, "apply-fail");
    defer paths.deinit(alloc);

    var standby = try Standby.open(alloc, paths.receive_log.ptr, paths.progress_wal.ptr, identity, .{});
    defer standby.close();
    _ = try standby.receive(baseRecord(identity, 1, "one"));
    _ = try standby.receive(baseRecord(identity, 2, "two"));

    {
        var capture = ApplyCapture{ .alloc = alloc, .fail_at_lsn = 2 };
        defer capture.deinit();
        try std.testing.expectError(error.IntentionalApplyFailure, standby.applyAvailable(&capture, ApplyCapture.apply));
        const progress = standby.currentProgress();
        try std.testing.expectEqual(@as(u64, 2), progress.received_lsn);
        try std.testing.expectEqual(@as(u64, 1), progress.applied_lsn);
        try std.testing.expectEqual(@as(u64, 1), progress.safe_read_lsn);
    }

    {
        var capture = ApplyCapture{ .alloc = alloc };
        defer capture.deinit();
        try std.testing.expectEqual(@as(usize, 1), try standby.applyAvailable(&capture, ApplyCapture.apply));
        try std.testing.expectEqualStrings("two", capture.payloads.items[0]);
        const progress = standby.currentProgress();
        try std.testing.expectEqual(@as(u64, 2), progress.applied_lsn);
        try std.testing.expectEqual(@as(u64, 2), progress.safe_read_lsn);
    }
}

test "storage.hot_standby standby deferred publication preserves ordering progress and restart fences" {
    const alloc = std.testing.allocator;
    const identity = Identity{ .cluster_id = 10, .timeline_id = 1, .epoch = 1 };
    const paths = try testPaths(alloc, "deferred-publication");
    defer paths.deinit(alloc);
    const Deferred = struct {
        capture: ApplyCapture,
        rounds: usize = 3,
        corrupt: bool = false,
        calls: usize = 0,

        fn apply(ctx: *anyopaque, record: replication_record.RecordView) !void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.calls += 1;
            if (record.lsn == 2) {
                if (self.corrupt) return error.CorruptPublication;
                if (self.rounds != 0) {
                    self.rounds -= 1;
                    return error.CatalogPublicationProofPending;
                }
            }
            try ApplyCapture.apply(&self.capture, record);
        }
    };
    var deferred = Deferred{ .capture = .{ .alloc = alloc } };
    defer deferred.capture.deinit();
    {
        var standby = try Standby.open(alloc, paths.receive_log.ptr, paths.progress_wal.ptr, identity, .{});
        defer standby.close();
        for ([_][]const u8{ "one", "publication", "three" }, 1..) |payload, lsn| {
            _ = try standby.receive(baseRecord(identity, lsn, payload));
        }
        try std.testing.expectEqual(@as(usize, 1), try standby.applyAvailable(&deferred, Deferred.apply));
        try std.testing.expectEqual(@as(usize, 2), deferred.calls);
        try std.testing.expectEqual(@as(usize, 0), try standby.applyAvailable(&deferred, Deferred.apply));
        const progress = standby.currentProgress();
        try std.testing.expectEqual(@as(u64, 3), progress.received_lsn);
        try std.testing.expectEqual(@as(u64, 1), progress.applied_lsn);
        try std.testing.expectEqual(@as(u64, 1), progress.safe_read_lsn);
        try std.testing.expectError(error.PromotionRequiresForce, standby.promote(.{
            .new_timeline_id = 2,
            .new_epoch = 2,
            .fencing_confirmed = true,
        }));
    }
    {
        var standby = try Standby.open(alloc, paths.receive_log.ptr, paths.progress_wal.ptr, identity, .{});
        defer standby.close();
        try std.testing.expectEqual(@as(u64, 1), standby.currentProgress().safe_read_lsn);
        try std.testing.expectEqual(@as(usize, 0), try standby.applyAvailable(&deferred, Deferred.apply));
        try std.testing.expectEqual(@as(usize, 1), deferred.capture.payloads.items.len);
        deferred.corrupt = true;
        try std.testing.expectError(error.CorruptPublication, standby.applyAvailable(&deferred, Deferred.apply));
        try std.testing.expectEqual(@as(u64, 1), standby.currentProgress().applied_lsn);
        deferred.corrupt = false;
        try std.testing.expectEqual(@as(usize, 2), try standby.applyAvailable(&deferred, Deferred.apply));
        try std.testing.expectEqual(@as(u64, 3), standby.currentProgress().safe_read_lsn);
        try std.testing.expectEqual(@as(usize, 3), deferred.capture.payloads.items.len);
        try std.testing.expectEqualStrings("publication", deferred.capture.payloads.items[1]);
        try std.testing.expectEqualStrings("three", deferred.capture.payloads.items[2]);
    }
    {
        var standby = try Standby.open(alloc, paths.receive_log.ptr, paths.progress_wal.ptr, identity, .{});
        defer standby.close();
        try std.testing.expectEqual(@as(u64, 3), standby.currentProgress().safe_read_lsn);
        try std.testing.expectEqual(@as(usize, 0), try standby.applyAvailable(&deferred, Deferred.apply));
    }
}

test "storage.hot_standby standby retry and bounded apply own one record independent of backlog size" {
    const alloc = std.testing.allocator;
    const identity = Identity{ .cluster_id = 10, .timeline_id = 1, .epoch = 1 };
    const paths = try testPaths(alloc, "bounded-backlog");
    defer paths.deinit(alloc);
    var standby = try Standby.open(alloc, paths.receive_log.ptr, paths.progress_wal.ptr, identity, .{});
    defer standby.close();
    const payload: [4096]u8 = @splat('x');
    for (1..65) |lsn| _ = try standby.receive(baseRecord(identity, lsn, &payload));
    const Apply = struct {
        remaining: usize = 3,
        calls: usize = 0,
        applied: u64 = 0,
        fn apply(ptr: *anyopaque, record: replication_record.RecordView) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            try std.testing.expectEqual(self.applied + 1, record.lsn);
            try std.testing.expectEqual(@as(usize, 4096), record.payload.len);
            if (self.remaining != 0) {
                self.remaining -= 1;
                return error.CatalogPublicationProofPending;
            }
            self.applied = record.lsn;
        }
    };
    var context: Apply = .{};
    // Replacing only the record-read allocator isolates owned replay buffers
    // from the receive/progress WAL's independent storage implementation.
    defer standby.alloc = alloc;
    var failing = std.testing.FailingAllocator.init(alloc, .{ .fail_index = 0 });
    standby.alloc = failing.allocator();
    try std.testing.expectError(error.OutOfMemory, standby.applyAvailable(&context, Apply.apply));
    try std.testing.expectEqual(@as(usize, 0), context.calls);
    try std.testing.expectEqual(@as(u64, 0), standby.currentProgress().safe_read_lsn);
    var bytes: [8192]u8 = undefined;
    var bounded = std.heap.FixedBufferAllocator.init(&bytes);
    standby.alloc = bounded.allocator();
    for (0..3) |_| {
        try std.testing.expectEqual(@as(usize, 0), try standby.applyAvailable(&context, Apply.apply));
        try std.testing.expectEqual(@as(usize, 0), bounded.end_index);
        try std.testing.expectEqual(@as(u64, 64), standby.currentProgress().received_lsn);
        try std.testing.expectEqual(@as(u64, 0), standby.currentProgress().safe_read_lsn);
    }
    try std.testing.expectEqual(@as(usize, 3), context.calls);
    try standby.lockExclusive();
    {
        defer standby.unlockExclusive();
        try std.testing.expectEqual(@as(usize, 1), try standby.applyAvailableLockedWithOptions(&context, Apply.apply, .{ .max_records = 1 }));
        try std.testing.expectEqual(@as(usize, 0), bounded.end_index);
        try std.testing.expectEqual(@as(u64, 1), standby.currentProgress().safe_read_lsn);
        try std.testing.expectEqual(@as(usize, 3), try standby.applyAvailableLockedWithOptions(&context, Apply.apply, .{ .max_records = 3 }));
        try std.testing.expectEqual(@as(u64, 4), standby.currentProgress().safe_read_lsn);
        try std.testing.expectEqual(@as(usize, 0), bounded.end_index);
    }
    try std.testing.expectEqual(@as(usize, 60), try standby.applyAvailable(&context, Apply.apply));
    try std.testing.expectEqual(@as(u64, 64), standby.currentProgress().safe_read_lsn);
    try std.testing.expectEqual(@as(usize, 0), bounded.end_index);
    try std.testing.expectEqual(@as(usize, 67), context.calls);
}

test "storage.hot_standby standby promotion requires fencing and appends timeline switch" {
    const alloc = std.testing.allocator;
    const identity = Identity{ .cluster_id = 10, .shard_id = 20, .table_id = 30, .timeline_id = 1, .epoch = 1 };
    const paths = try testPaths(alloc, "promote-safe");
    defer paths.deinit(alloc);

    var standby = try Standby.open(alloc, paths.receive_log.ptr, paths.progress_wal.ptr, identity, .{});
    defer standby.close();
    _ = try standby.receive(baseRecord(identity, 1, "one"));
    _ = try standby.receive(baseRecord(identity, 2, "two"));

    try std.testing.expectError(error.FencingRequired, standby.promote(.{
        .new_timeline_id = 2,
        .new_epoch = 2,
    }));
    try std.testing.expectError(error.PromotionRequiresForce, standby.promote(.{
        .new_timeline_id = 2,
        .new_epoch = 2,
        .fencing_confirmed = true,
    }));

    var capture = ApplyCapture{ .alloc = alloc };
    defer capture.deinit();
    try std.testing.expectEqual(@as(usize, 2), try standby.applyAvailable(&capture, ApplyCapture.apply));

    const result = try standby.promote(.{
        .new_timeline_id = 2,
        .new_epoch = 2,
        .required_lsn = 2,
        .fencing_confirmed = true,
    });
    try std.testing.expectEqual(@as(u64, 3), result.switch_lsn);
    try std.testing.expectEqual(@as(u64, 1), result.old_identity.timeline_id);
    try std.testing.expectEqual(@as(u64, 2), result.new_identity.timeline_id);
    try std.testing.expect(!result.forced);
    try std.testing.expect(!result.data_loss_possible);
    try std.testing.expectEqual(@as(u64, 2), standby.identity_state.timeline_id);
    try std.testing.expectEqual(@as(u64, 3), standby.currentProgress().applied_lsn);

    const entries = try standby.receive_log.iterateFrom(alloc, 3);
    defer replication_log.freeEntries(alloc, entries);
    try std.testing.expectEqual(@as(usize, 1), entries.len);
    try std.testing.expectEqual(replication_record.RecordKind.timeline_switch, entries[0].record.kind);
    try std.testing.expectEqual(@as(u64, 2), entries[0].record.timeline_id);
    var switch_payload = try std.json.parseFromSlice(TimelineSwitchPayload, alloc, entries[0].record.payload, .{});
    defer switch_payload.deinit();
    try std.testing.expectEqual(@as(u64, 1), switch_payload.value.parent_timeline_id);
    try std.testing.expectEqual(@as(u64, 2), switch_payload.value.new_timeline_id);
    try std.testing.expectEqual(@as(u64, 1), switch_payload.value.parent_epoch);
    try std.testing.expectEqual(@as(u64, 2), switch_payload.value.new_epoch);
    try std.testing.expectEqual(@as(u64, 2), switch_payload.value.required_lsn);
    try std.testing.expect(!switch_payload.value.forced);
    try std.testing.expect(!switch_payload.value.data_loss_possible);
}

test "storage.hot_standby lost switch receipt fences adoption until progress recovers" {
    const t = std.testing;
    const a = t.allocator;
    const identity = Identity{ .cluster_id = 10, .timeline_id = 1, .epoch = 1 };
    const paths = try testPaths(a, "lost-switch-receipt");
    defer paths.deinit(a);
    const request: PromotionRequest = .{ .new_timeline_id = 2, .new_epoch = 2, .required_lsn = 1, .fencing_confirmed = true };
    {
        var standby = try Standby.open(a, paths.receive_log.ptr, paths.progress_wal.ptr, identity, .{});
        defer standby.close();
        try standby.bootstrapCheckpoint(1, "anchor");
    }
    {
        // Only the receive WAL can write. The switch succeeds but its
        // progress cannot be recorded. The two histories now disagree.
        var standby = try Standby.open(a, paths.receive_log.ptr, paths.progress_wal.ptr, identity, .{
            .progress_wal_options = .{ .read_only = true },
        });
        defer standby.close();
        const before = standby.progress_wal.lastLsn();
        try t.expectError(error.ReadOnly, standby.promote(request));
        try t.expectEqual(2, standby.receive_log.lastLsn());
        try t.expectEqual(before, standby.progress_wal.lastLsn());
        try t.expectEqual(2, standby.identitySnapshot().timeline_id);
        try t.expectError(error.PromotionRecoveryRequired, standby.promotedPrimaryHandoff());
        try t.expectError(error.PromotionRecoveryRequired, standby.receive(baseRecord(standby.identitySnapshot(), 3, "later")));
        try t.expectError(error.PromotionRecoveryRequired, standby.promote(request));
    }
    {
        var standby = try Standby.open(a, paths.receive_log.ptr, paths.progress_wal.ptr, identity, .{});
        defer standby.close();
        const handoff = try standby.promotedPrimaryHandoff();
        try t.expectEqual(2, handoff.switch_lsn);
        try t.expectEqual(2, handoff.identity.epoch);
        try standby.lockExclusive();
        defer standby.unlockExclusive();
        try standby.sealAdoptionLocked(handoff, null);
    }
    var reopened = try Standby.open(a, paths.receive_log.ptr, paths.progress_wal.ptr, identity, .{});
    defer reopened.close();
    try t.expectEqual(2, (try reopened.promotedPrimaryHandoff()).switch_lsn);
    try t.expectError(error.StandbyAlreadyPromoted, reopened.promote(request));
}

test "storage.hot_standby adopted primary rejects an unbound or nonterminal transfer" {
    const t = std.testing;
    const a = t.allocator;
    const identity = Identity{ .cluster_id = 10, .timeline_id = 1, .epoch = 1 };
    const Fault = enum { extra_progress, changed_switch, changed_store, duplicate, wrong_cut, malformed };
    for (std.enums.values(Fault)) |fault| {
        const paths = try testPaths(a, "adopted-transfer");
        defer paths.deinit(a);
        {
            var standby = try Standby.open(a, paths.receive_log.ptr, paths.progress_wal.ptr, identity, .{});
            defer standby.close();
            const promoted = try standby.promote(.{ .new_timeline_id = 2, .new_epoch = 2, .fencing_confirmed = true });
            const current = standby.currentProgress();
            var adoption: Adoption = .{
                .receive_store_id = null,
                .slot_store_id = null,
                .switch_digest = try standby.switchDigest(promoted.new_identity, promoted.switch_lsn),
            };
            var progress = current;
            switch (fault) {
                .changed_switch => adoption.switch_digest[0] ^= 1,
                .changed_store => {
                    adoption.receive_store_id = @splat(1);
                    adoption.slot_store_id = @splat(2);
                },
                .wrong_cut => progress.received_lsn += 1,
                else => {},
            }
            var marker = adoption.encode(promoted.new_identity, progress);
            if (fault == .malformed) marker[112] ^= 1;
            _ = try standby.progress_wal.append(&marker);
            if (fault == .extra_progress) _ = try standby.progress_wal.append(&encodeProgress(promoted.new_identity, current));
            if (fault == .duplicate) _ = try standby.progress_wal.append(&marker);
        }
        const expected: anyerror = switch (fault) {
            .changed_store, .changed_switch => error.PromotedLogMismatch,
            .malformed => error.HeaderCrcMismatch,
            else => error.InvalidPromotionHandoff,
        };
        try t.expectError(expected, Standby.open(a, paths.receive_log.ptr, paths.progress_wal.ptr, identity, .{}));
    }
}

test "storage.hot_standby unmarked writer suffix survives ambiguous recovery without progress repair" {
    const t = std.testing;
    const a = t.allocator;
    const identity = Identity{ .cluster_id = 10, .timeline_id = 1, .epoch = 1 };
    const paths = try testPaths(a, "unmarked-writer-suffix");
    defer paths.deinit(a);
    {
        var standby = try Standby.open(a, paths.receive_log.ptr, paths.progress_wal.ptr, identity, .{});
        defer standby.close();
        const promoted = try standby.promote(.{ .new_timeline_id = 2, .new_epoch = 2, .fencing_confirmed = true });
        // A previously released writer can own this suffix. There is no
        // progress record authorizing its removal as unfinished receive work.
        _ = try standby.receive_log.append(a, baseRecord(promoted.new_identity, 2, "preserve"));
    }
    for (0..2) |_| try t.expectError(error.PromotionRecoveryRequired, Standby.open(a, paths.receive_log.ptr, paths.progress_wal.ptr, identity, .{}));
    var log = try replication_log.ReplicationLog.open(paths.receive_log.ptr, .{});
    defer log.close();
    var entry = (try log.entryAt(a, 2)) orelse return error.MissingReceivedRecord;
    defer entry.deinit(a);
    try t.expectEqualStrings("preserve", entry.record.payload);
}

test "storage.hot_standby promoted standby handoff truncates unapplied received records after switch" {
    const alloc = std.testing.allocator;
    const identity = Identity{ .cluster_id = 10, .shard_id = 20, .table_id = 30, .timeline_id = 1, .epoch = 1 };
    const paths = try testPaths(alloc, "promote-handoff-truncate-unapplied");
    defer paths.deinit(alloc);

    var standby = try Standby.open(alloc, paths.receive_log.ptr, paths.progress_wal.ptr, identity, .{});
    defer standby.close();
    _ = try standby.receive(baseRecord(identity, 1, "one"));
    _ = try standby.receive(baseRecord(identity, 2, "two"));

    var capture = ApplyCapture{ .alloc = alloc };
    defer capture.deinit();
    try std.testing.expectEqual(@as(usize, 2), try standby.applyAvailable(&capture, ApplyCapture.apply));

    const result = try standby.promote(.{
        .new_timeline_id = 2,
        .new_epoch = 2,
        .required_lsn = 2,
        .fencing_confirmed = true,
    });
    try std.testing.expectEqual(@as(u64, 3), result.switch_lsn);

    _ = try standby.receive(baseRecord(standby.identity_state, 4, "unapplied-after-switch"));
    try std.testing.expectEqual(@as(u64, 4), standby.currentProgress().received_lsn);
    try std.testing.expectEqual(@as(u64, 3), standby.currentProgress().applied_lsn);
    try std.testing.expectEqual(@as(u64, 3), standby.currentProgress().safe_read_lsn);

    const handoff = try standby.promotedPrimaryHandoff();
    try std.testing.expectEqual(@as(u64, 3), handoff.switch_lsn);
    try std.testing.expectEqual(@as(u64, 4), handoff.next_lsn);
    try std.testing.expectEqual(@as(u64, 3), standby.currentProgress().received_lsn);
    try std.testing.expectEqual(@as(u64, 3), standby.receive_log.lastLsn());
}

test "storage.hot_standby promotion handoff preserves a pending post-switch artifact journal on retry" {
    const t = std.testing;
    const a = t.allocator;
    const identity = Identity{ .cluster_id = 10, .shard_id = 20, .table_id = 30, .timeline_id = 1, .epoch = 1 };
    const paths = try testPaths(a, "promote-handoff-journal");
    defer paths.deinit(a);
    const promoted = blk: {
        var standby = try Standby.open(a, paths.receive_log.ptr, paths.progress_wal.ptr, identity, .{});
        defer standby.close();
        const result = try standby.promote(.{ .new_timeline_id = 2, .new_epoch = 2, .fencing_confirmed = true });
        var journal = baseRecord(result.new_identity, result.switch_lsn + 1, "{\"schema_version\":41}");
        journal.payload_codec = .json;
        _ = try standby.receive(journal);
        try t.expectError(error.PendingArtifactJournal, standby.promotedPrimaryHandoff());
        break :blk result;
    };
    var reopened = try Standby.open(a, paths.receive_log.ptr, paths.progress_wal.ptr, promoted.new_identity, .{});
    defer reopened.close();
    try t.expectError(error.PendingArtifactJournal, reopened.promotedPrimaryHandoff());
    try t.expectEqual(promoted.switch_lsn + 1, reopened.receive_log.lastLsn());
    try t.expectEqual(promoted.switch_lsn, reopened.currentProgress().safe_read_lsn);
    var capture = ApplyCapture{ .alloc = a };
    defer capture.deinit();
    try t.expectEqual(@as(usize, 1), try reopened.applyAvailable(&capture, ApplyCapture.apply));
    try t.expectEqual(promoted.switch_lsn + 1, reopened.currentProgress().safe_read_lsn);
}

test "storage.hot_standby standby forced promotion records possible data loss" {
    const alloc = std.testing.allocator;
    const identity = Identity{ .cluster_id = 10, .shard_id = 20, .table_id = 30, .timeline_id = 1, .epoch = 1 };
    const paths = try testPaths(alloc, "promote-forced");
    defer paths.deinit(alloc);

    var standby = try Standby.open(alloc, paths.receive_log.ptr, paths.progress_wal.ptr, identity, .{});
    defer standby.close();
    _ = try standby.receive(baseRecord(identity, 1, "one"));
    _ = try standby.receive(baseRecord(identity, 2, "two"));

    var capture = ApplyCapture{ .alloc = alloc, .fail_at_lsn = 2 };
    defer capture.deinit();
    try std.testing.expectError(error.IntentionalApplyFailure, standby.applyAvailable(&capture, ApplyCapture.apply));
    try std.testing.expectEqual(@as(u64, 2), standby.currentProgress().received_lsn);
    try std.testing.expectEqual(@as(u64, 1), standby.currentProgress().applied_lsn);

    const result = try standby.promote(.{
        .new_timeline_id = 2,
        .new_epoch = 2,
        .required_lsn = 2,
        .force = true,
    });
    try std.testing.expectEqual(@as(u64, 3), result.switch_lsn);
    try std.testing.expect(result.forced);
    try std.testing.expect(result.data_loss_possible);
    try std.testing.expectEqual(@as(u64, 2), standby.identity_state.timeline_id);
    try std.testing.expectEqual(@as(u64, 3), standby.currentProgress().received_lsn);
    try std.testing.expectEqual(@as(u64, 3), standby.currentProgress().applied_lsn);

    const entries = try standby.receive_log.iterateFrom(alloc, 3);
    defer replication_log.freeEntries(alloc, entries);
    try std.testing.expectEqual(@as(usize, 1), entries.len);
    try std.testing.expectEqual(replication_record.RecordKind.timeline_switch, entries[0].record.kind);
    var switch_payload = try std.json.parseFromSlice(TimelineSwitchPayload, alloc, entries[0].record.payload, .{});
    defer switch_payload.deinit();
    try std.testing.expectEqual(@as(u64, 1), switch_payload.value.parent_timeline_id);
    try std.testing.expectEqual(@as(u64, 2), switch_payload.value.new_timeline_id);
    try std.testing.expectEqual(@as(u64, 1), switch_payload.value.parent_epoch);
    try std.testing.expectEqual(@as(u64, 2), switch_payload.value.new_epoch);
    try std.testing.expectEqual(@as(u64, 2), switch_payload.value.required_lsn);
    try std.testing.expect(switch_payload.value.forced);
    try std.testing.expect(switch_payload.value.data_loss_possible);
}

test "storage.hot_standby forced promotion cannot discard an unapplied artifact journal" {
    const alloc = std.testing.allocator;
    const identity = Identity{ .cluster_id = 10, .shard_id = 20, .table_id = 30, .timeline_id = 1, .epoch = 1 };
    const paths = try testPaths(alloc, "promote-artifact-journal");
    defer paths.deinit(alloc);
    {
        var standby = try Standby.open(alloc, paths.receive_log.ptr, paths.progress_wal.ptr, identity, .{});
        defer standby.close();
        _ = try standby.receive(baseRecord(identity, 1, "legacy"));
        var journal = baseRecord(identity, 2, "{\"schema_version\":41}");
        journal.payload_codec = .json;
        _ = try standby.receive(journal);
    }

    var standby = try Standby.open(alloc, paths.receive_log.ptr, paths.progress_wal.ptr, identity, .{});
    defer standby.close();
    const request: PromotionRequest = .{ .new_timeline_id = 2, .new_epoch = 2, .required_lsn = 2, .force = true };
    try std.testing.expectError(error.PendingArtifactJournal, standby.promote(request));
    try std.testing.expectEqual(@as(u64, 1), standby.identity_state.timeline_id);
    try std.testing.expectEqual(@as(u64, 0), standby.currentProgress().applied_lsn);
    try std.testing.expectEqual(@as(u64, 2), standby.receive_log.lastLsn());

    var capture = ApplyCapture{ .alloc = alloc };
    defer capture.deinit();
    try std.testing.expectEqual(@as(usize, 2), try standby.applyAvailable(&capture, ApplyCapture.apply));
    const result = try standby.promote(request);
    try std.testing.expectEqual(@as(u64, 3), result.switch_lsn);
    try std.testing.expect(!result.data_loss_possible);
}

test "storage.hot_standby promoted standby reopens on new timeline and rejects old timeline" {
    const alloc = std.testing.allocator;
    const identity = Identity{ .cluster_id = 10, .shard_id = 20, .table_id = 30, .timeline_id = 1, .epoch = 1 };
    const promoted_identity = Identity{ .cluster_id = 10, .shard_id = 20, .table_id = 30, .timeline_id = 2, .epoch = 2 };
    const paths = try testPaths(alloc, "promote-reopen");
    defer paths.deinit(alloc);

    {
        var standby = try Standby.open(alloc, paths.receive_log.ptr, paths.progress_wal.ptr, identity, .{});
        defer standby.close();
        _ = try standby.receive(baseRecord(identity, 1, "one"));

        var capture = ApplyCapture{ .alloc = alloc };
        defer capture.deinit();
        try std.testing.expectEqual(@as(usize, 1), try standby.applyAvailable(&capture, ApplyCapture.apply));
        _ = try standby.promote(.{
            .new_timeline_id = promoted_identity.timeline_id,
            .new_epoch = promoted_identity.epoch,
            .required_lsn = 1,
            .fencing_confirmed = true,
        });
    }

    {
        var recovered = try Standby.open(alloc, paths.receive_log.ptr, paths.progress_wal.ptr, identity, .{});
        defer recovered.close();
        try std.testing.expectEqual(@as(u64, 2), recovered.identitySnapshot().timeline_id);
        try std.testing.expectEqual(@as(u64, 2), recovered.identitySnapshot().epoch);
        try std.testing.expectEqual(@as(u64, 2), recovered.currentProgress().received_lsn);
        try std.testing.expectEqual(@as(u64, 2), recovered.currentProgress().applied_lsn);
        try std.testing.expectError(error.WrongTimeline, recovered.receive(baseRecord(identity, 3, "old-timeline")));
    }

    {
        var reopened = try Standby.open(alloc, paths.receive_log.ptr, paths.progress_wal.ptr, promoted_identity, .{});
        defer reopened.close();
        try std.testing.expectEqual(@as(u64, 2), reopened.identitySnapshot().timeline_id);
        try std.testing.expectEqual(@as(u64, 2), reopened.currentProgress().received_lsn);
        try std.testing.expectEqual(@as(u64, 2), reopened.currentProgress().applied_lsn);
        try std.testing.expectError(error.WrongTimeline, reopened.receive(baseRecord(identity, 3, "old-timeline")));

        var new_record = baseRecord(promoted_identity, 3, "new-timeline");
        new_record.previous_lsn = 2;
        try std.testing.expectEqual(@as(u64, 3), try reopened.receive(new_record));
    }
}

test "storage.hot_standby standby recovers timeline switch when promotion progress lags" {
    const alloc = std.testing.allocator;
    const identity = Identity{ .cluster_id = 10, .shard_id = 20, .table_id = 30, .timeline_id = 1, .epoch = 1 };
    const promoted_identity = Identity{ .cluster_id = 10, .shard_id = 20, .table_id = 30, .timeline_id = 2, .epoch = 2 };
    const paths = try testPaths(alloc, "promote-crash-recover");
    defer paths.deinit(alloc);

    {
        var standby = try Standby.open(alloc, paths.receive_log.ptr, paths.progress_wal.ptr, identity, .{});
        defer standby.close();
        _ = try standby.receive(baseRecord(identity, 1, "one"));
        _ = try standby.receive(baseRecord(identity, 2, "two"));

        var capture = ApplyCapture{ .alloc = alloc };
        defer capture.deinit();
        try std.testing.expectEqual(@as(usize, 2), try standby.applyAvailable(&capture, ApplyCapture.apply));

        const payload = try promotionPayload(alloc, identity, promoted_identity, 2, false, false);
        defer alloc.free(payload);
        _ = try standby.receive_log.append(alloc, .{
            .kind = .timeline_switch,
            .payload_codec = .json,
            .cluster_id = promoted_identity.cluster_id,
            .shard_id = promoted_identity.shard_id,
            .table_id = promoted_identity.table_id,
            .timeline_id = promoted_identity.timeline_id,
            .epoch = promoted_identity.epoch,
            .lsn = 3,
            .previous_lsn = 2,
            .payload = payload,
        });
    }

    {
        var recovered = try Standby.open(alloc, paths.receive_log.ptr, paths.progress_wal.ptr, identity, .{});
        defer recovered.close();
        try std.testing.expectEqual(promoted_identity.timeline_id, recovered.identitySnapshot().timeline_id);
        try std.testing.expectEqual(promoted_identity.epoch, recovered.identitySnapshot().epoch);
        try std.testing.expectEqual(@as(u64, 3), recovered.currentProgress().received_lsn);
        try std.testing.expectEqual(@as(u64, 3), recovered.currentProgress().applied_lsn);
        try std.testing.expectEqual(@as(u64, 3), recovered.currentProgress().safe_read_lsn);
    }

    {
        var recovered = try Standby.open(alloc, paths.receive_log.ptr, paths.progress_wal.ptr, promoted_identity, .{});
        defer recovered.close();
        try std.testing.expectEqual(@as(u64, 3), recovered.currentProgress().received_lsn);
        try std.testing.expectEqual(@as(u64, 3), recovered.currentProgress().applied_lsn);
        try std.testing.expectEqual(@as(u64, 3), recovered.currentProgress().safe_read_lsn);
    }

    {
        var reopened = try Standby.open(alloc, paths.receive_log.ptr, paths.progress_wal.ptr, promoted_identity, .{});
        defer reopened.close();
        try std.testing.expectEqual(@as(u64, 3), reopened.currentProgress().received_lsn);
        try std.testing.expectEqual(@as(u64, 3), reopened.currentProgress().applied_lsn);
    }
}
