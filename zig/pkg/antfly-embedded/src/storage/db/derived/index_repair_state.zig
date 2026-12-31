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

//! Replica-local durable state for index reconstruction.
//!
//! This file is deliberately separate from the primary document store: repair
//! candidates and replay pins belong to one physical replica and must not be
//! copied by logical table replication.  Intent and pin changes are rewritten
//! as one checksummed atomic checkpoint. Native storage uses fsync+rename;
//! external storage supplies equivalent atomic publication so restart can
//! never observe one without the other.

const std = @import("std");
const builtin = @import("builtin");
const Crc32 = @import("antfly_hash").Crc32;
const Allocator = std.mem.Allocator;
const fs_paths = @import("antfly_runtime_fs").fs_paths;
const platform_sync = @import("antfly_platform").sync;
const storage_io = @import("../../lsm_backend/storage_io.zig");
const types = @import("../types.zig");

const Protection = @import("../../lsm_backend/wal_cipher.zig").Protection;
const frame = @import("../../lsm_backend/wal_checkpoint.zig");
const checkpoint_domain = "antfly/directory/index-repair/v1";
pub const file_name = "index_repair.checkpoint";
const magic = "AFIDXRP1";
// Version 11 adds a separate resumable source-replay cursor for managed index
// admission. It deliberately does not overload the shadow candidate's build
// cursor: source replay precedes candidate creation and has a different crash
// boundary.
// A graph replacement can publish a new checkpoint before the old root
// ceases to be a rollback target. Emit v14 only while a repair needs this
// anchor. Checkpoints without it keep their existing v13 representation.
const format_version: u32 = 14;
const base_format_version: u32 = 13;
const max_file_bytes: usize = 16 * 1024 * 1024;
pub const max_sealed_bytes = max_file_bytes + frame.overhead;
const max_entries: usize = 65_536;
const max_index_name_bytes: usize = 4 * 1024;
const max_candidate_path_bytes: usize = 16 * 1024;
const max_build_resume_key_bytes: usize = 64 * 1024;
const max_error_bytes: usize = 16 * 1024;

/// Durable location for replica-local repair state. Filesystem-backed DBs use
/// the native path, while externally owned roots (for example `.aflite`) keep
/// the same checkpoint inside their storage namespace. `lock_key` identifies
/// the physical replica and must be unique even when multiple containers use
/// the same logical storage path.
pub const Location = struct {
    lock_key: []const u8,
    path: []const u8,
    storage: ?storage_io.Storage = null,
    /// Required even for a plaintext checkpoint. It must be chosen at
    /// acquisition, before a missing checkpoint can be created.
    parent: ?*const Protection,
    /// Native checkpoint operations borrow their caller's runtime. The
    /// process-wide debug runtime is retained only for compatibility callers
    /// that do not yet have an owning runtime to pass.
    io: std.Io = std.Options.debug_io,

    fn native(path: []const u8) Location {
        if (!builtin.is_test) @compileError("use the mounted repair checkpoint location");
        return nativeWithIo(path, std.testing.io, null);
    }

    pub fn nativeWithIo(path: []const u8, io: std.Io, parent: ?*const Protection) Location {
        return .{
            .parent = parent,
            .lock_key = path,
            .path = path,
            .io = io,
        };
    }
};

pub const Trigger = enum(u8) {
    incomplete_bulk_publish = 1,
    operator_generation_rebuild = 2,
    /// A physical/root identity changed while a pointer-selected candidate was
    /// still protected by an unfinished intent. The old candidate is never
    /// resumed under the new identity; a fresh generation is rebuilt while
    /// the affected index remains unavailable.
    root_generation_rebuild = 3,
    /// The serving dense generation does not have the same artifact cardinality
    /// as the authoritative source counter. It remains unavailable until a
    /// replacement is reconstructed and validated.
    artifact_coverage_mismatch = 4,
    /// The authoritative artifact counter is absent. The serving generation
    /// remains unavailable while the counter is bootstrapped and a replacement
    /// is validated.
    artifact_counter_missing = 5,
    /// Configuration/checkpoint state or backend validation proves that the
    /// current generation is unsafe to serve. Repair remains fail-closed until
    /// a replacement reaches cleanup.
    projection_generation_invalid = 6,
    /// An operator requested an online generation rebuild, but BackendRuntime
    /// has not yet proved that the currently serving dense generation is safe.
    /// This state is fail-closed and may be promoted to the online operator
    /// rebuild trigger only after generation-scoped background validation.
    operator_generation_validation = 7,
    /// Replay could not consume a missing or unreadable source artifact, but
    /// the already-published physical generation remains structurally valid.
    /// Rebuild the missing coverage in a shadow while retaining query access
    /// until the replacement reaches its fenced activation boundary.
    replay_artifact_unavailable = 8,
    /// Online physical-format upgrade. The legacy generation remains serving
    /// while a native v2 shadow is built, caught up, validated, and promoted.
    storage_format_migration = 9,
    /// A catalog definition was admitted over an existing corpus. The
    /// independent work class determines that this is initial materialization,
    /// not repair; the trigger preserves the exact control-plane cause.
    catalog_admission = 10,
    /// Build receiver-local historical projection evidence without claiming
    /// the currently serving index is corrupt or an operator requested it.
    artifact_baseline_adoption = 11,
    /// An exact historical text-projection witness authorizes a private
    /// replacement under current physical semantics. The logical schema stays
    /// immutable and the old posting generation remains unavailable.
    text_projection_upgrade = 12,
};

/// Durable scheduler work and its user-visible meaning are separate from the
/// observation which caused the work. Initial materialization may share the
/// bounded generation builder with repair, but must never be reported as
/// evidence that a previously published generation is damaged.
pub const WorkClass = enum(u8) {
    repair = 1,
    initial_build = 2,
};

/// Durable admission work which discovers generated-enrichment requests from
/// pre-existing primary rows. Older checkpoint formats imply `not_required`:
/// those binaries completed this scan synchronously before persisting repair
/// debt.
pub const SourceReplayState = enum(u8) {
    not_required = 0,
    pending = 1,
    complete = 2,
};

pub const Phase = enum(u8) {
    detected = 1,
    preflight = 2,
    building = 3,
    catching_up = 4,
    ready = 5,
    waiting_for_convergence = 6,
    activating = 7,
    validating = 8,
    cleanup = 9,
    terminal = 10,
    /// The repair owner durably chose the retained predecessor after an
    /// activated candidate could not be loaded. The active-root pointer may
    /// still select either generation after a crash. Recovery may validate an
    /// already-active candidate which became healthy, but after the predecessor
    /// is selected it must never resume this candidate as convergence work.
    rolling_back = 11,
};

pub const Automation = enum(u8) {
    enabled = 1,
    paused = 2,
};

pub const ReplicaIdentity = struct {
    db_identity: u128,
    replica_id: u128,
    root_generation: u64,

    pub fn eql(a: @This(), b: @This()) bool {
        return a.db_identity == b.db_identity and
            a.replica_id == b.replica_id and
            a.root_generation == b.root_generation;
    }
};

/// The clean projection belonging to the captured predecessor pointer.
/// Counts and completion certificates never transfer across a rollback.
pub const GraphPredecessor = struct {
    generation: u64,
    applied_sequence: u64,
};

pub const IndexRepairIntent = struct {
    version: u8 = 1,
    repair_id: u128,
    /// Monotonic checkpoint-local compare-and-swap revision. Unlike phase,
    /// every mutation advances this value, including pause, retry, pin, and
    /// progress-only updates.
    revision: u64 = 0,
    /// Checkpoint-wide repair-control revision which last mutated this intent.
    /// This orders same-name admission publications without coupling a proof
    /// to unrelated indexes' later checkpoint mutations.
    control_revision: u64 = 0,
    db_identity: u128,
    group_id: u64,
    replica_id: u128,
    root_generation: u64,
    index_name: []u8,
    kind: types.IndexKind,
    config_hash: u64,
    trigger: Trigger = .incomplete_bulk_publish,
    work_class: WorkClass = .repair,
    /// Stable API job identity for crash-idempotent forced generation rebuilds.
    /// Both values are zero until an operator job attaches to the intent.
    operator_job_id: u64 = 0,
    operator_job_created_at_ms: u64 = 0,
    candidate_relative_path: ?[]u8 = null,
    /// Durable rollback anchor captured immediately before activation. A
    /// captured null pointer means the canonical index root was active.
    previous_pointer_captured: bool = false,
    previous_active_relative_path: ?[]u8 = null,
    previous_graph: ?GraphPredecessor = null,
    detected_sequence: u64,
    build_floor_sequence: u64 = 0,
    build_source_guard: ?@import("../artifact_source_gap.zig").Guard = null,
    /// Last source-store key durably incorporated into a reopenable building
    /// candidate. Resume scans begin strictly after this key. The cumulative
    /// count is diagnostic/accounting state and is not used for correctness.
    build_resume_key: ?[]u8 = null,
    build_reprocessed: u64 = 0,
    /// Last primary-store key whose generated enrichment requests were
    /// durably appended for a managed admission. Cursor publication follows
    /// replay append, so a crash can repeat a page but can never skip one.
    source_replay_resume_key: ?[]u8 = null,
    source_replay_reprocessed: u64 = 0,
    source_replay_state: SourceReplayState = .not_required,
    /// Durable candidate replay progress before activation. Once `phase`
    /// reaches `activating`, this is the immutable sequence certified by the
    /// ready manifest and installed by the pointer publication. Later serving
    /// progress belongs to the projection checkpoint and must not rewrite this
    /// crash-recovery identity.
    candidate_applied_sequence: u64 = 0,
    /// Reconstructible node plan, not a durable reservation. The estimate is
    /// candidate bytes; planned bytes additionally include replay/WAL growth
    /// and cleanup headroom. Restart always obtains a new process-local claim.
    estimated_candidate_bytes: u64 = 0,
    planned_disk_bytes: u64 = 0,
    target_sequence: u64,
    phase: Phase = .detected,
    attempt_count: u32 = 0,
    /// Consecutive failed/deferred attempts used for retry backoff. Successful
    /// cooperative progress resets this without destroying the lifetime
    /// attempt counter exposed for diagnostics.
    failure_streak: u32 = 0,
    next_retry_at_ms: u64 = 0,
    started_at_ms: u64,
    updated_at_ms: u64,
    owner_epoch: u64,
    automation: Automation = .enabled,
    last_error: ?[]u8 = null,

    pub fn deinit(self: *@This(), alloc: Allocator) void {
        alloc.free(self.index_name);
        if (self.candidate_relative_path) |value| alloc.free(value);
        if (self.build_resume_key) |value| alloc.free(value);
        if (self.source_replay_resume_key) |value| alloc.free(value);
        if (self.previous_active_relative_path) |value| alloc.free(value);
        if (self.last_error) |value| alloc.free(value);
        self.* = undefined;
    }

    pub fn clone(self: @This(), alloc: Allocator) !@This() {
        const index_name = try alloc.dupe(u8, self.index_name);
        errdefer alloc.free(index_name);
        const candidate = if (self.candidate_relative_path) |value| try alloc.dupe(u8, value) else null;
        errdefer if (candidate) |value| alloc.free(value);
        const previous_active = if (self.previous_active_relative_path) |value| try alloc.dupe(u8, value) else null;
        errdefer if (previous_active) |value| alloc.free(value);
        const build_resume_key = if (self.build_resume_key) |value| try alloc.dupe(u8, value) else null;
        errdefer if (build_resume_key) |value| alloc.free(value);
        const source_replay_resume_key = if (self.source_replay_resume_key) |value| try alloc.dupe(u8, value) else null;
        errdefer if (source_replay_resume_key) |value| alloc.free(value);
        const last_error = if (self.last_error) |value| try alloc.dupe(u8, value) else null;
        errdefer if (last_error) |value| alloc.free(value);
        var out = self;
        out.index_name = index_name;
        out.candidate_relative_path = candidate;
        out.previous_active_relative_path = previous_active;
        out.build_resume_key = build_resume_key;
        out.source_replay_resume_key = source_replay_resume_key;
        out.last_error = last_error;
        return out;
    }

    pub fn identity(self: @This()) ReplicaIdentity {
        return .{
            .db_identity = self.db_identity,
            .replica_id = self.replica_id,
            .root_generation = self.root_generation,
        };
    }
};

pub const IndexRepairReplayPin = struct {
    version: u8 = 1,
    repair_id: u128,
    db_identity: u128,
    replica_id: u128,
    root_generation: u64,
    index_name: []u8,
    retain_after_sequence: u64,

    pub fn deinit(self: *@This(), alloc: Allocator) void {
        alloc.free(self.index_name);
        self.* = undefined;
    }

    pub fn clone(self: @This(), alloc: Allocator) !@This() {
        var out = self;
        out.index_name = try alloc.dupe(u8, self.index_name);
        return out;
    }
};

pub const Entry = struct {
    intent: IndexRepairIntent,
    pin: ?IndexRepairReplayPin = null,

    pub fn deinit(self: *@This(), alloc: Allocator) void {
        self.intent.deinit(alloc);
        if (self.pin) |*pin| pin.deinit(alloc);
        self.* = undefined;
    }

    pub fn clone(self: @This(), alloc: Allocator) !@This() {
        var intent = try self.intent.clone(alloc);
        errdefer intent.deinit(alloc);
        return .{
            .intent = intent,
            .pin = if (self.pin) |pin| try pin.clone(alloc) else null,
        };
    }
};

pub const State = struct {
    identity: ReplicaIdentity,
    /// Monotonic order of durable repair-control mutations in this physical
    /// root. Unlike an intent revision, this survives intent removal and can
    /// therefore order a delayed upsert against the clear which retired it.
    control_revision: u64 = 0,
    entries: std.ArrayListUnmanaged(Entry) = .empty,

    pub fn deinit(self: *@This(), alloc: Allocator) void {
        for (self.entries.items) |*entry| entry.deinit(alloc);
        self.entries.deinit(alloc);
        self.* = undefined;
    }

    pub fn findIndex(self: *const @This(), index_name: []const u8) ?usize {
        for (self.entries.items, 0..) |entry, i| {
            if (std.mem.eql(u8, entry.intent.index_name, index_name)) return i;
        }
        return null;
    }

    pub fn minimumRetainAfterSequence(self: *const @This()) ?u64 {
        var minimum: ?u64 = null;
        for (self.entries.items) |entry| {
            const pin = entry.pin orelse continue;
            // A build snapshot can be newer than the still-recoverable
            // previous graph. Keep its replay suffix until retirement or
            // until rollback restores its own progress. Never change the
            // snapshot floor used to validate a resumed build.
            const floor = if (entry.intent.previous_graph) |previous|
                @min(pin.retain_after_sequence, previous.applied_sequence)
            else
                pin.retain_after_sequence;
            if (floor == 0) return 0;
            minimum = if (minimum) |value| @min(value, floor) else floor;
        }
        return minimum;
    }
};

pub const ExpectedTransition = struct {
    repair_id: u128,
    revision: u64,
    phase: Phase,
    config_hash: u64,
    root_generation: u64,
    owner_epoch: u64,
};

const checkpoint_alloc = std.heap.page_allocator;
var checkpoint_registry_mutex: std.atomic.Mutex = .unlocked;
var checkpoint_locks: @import("../../../common/string_pointer_map.zig").StringPointerMap(CheckpointLock) = .empty;

const CheckpointLock = struct {
    path: []u8,
    mutex: std.atomic.Mutex = .unlocked,
    refs: usize = 0,
};

const Guard = struct {
    lock: *CheckpointLock,

    fn release(self: *@This()) void {
        self.lock.mutex.unlock();
        platform_sync.lockYielding(&checkpoint_registry_mutex);
        defer checkpoint_registry_mutex.unlock();
        std.debug.assert(self.lock.refs > 0);
        self.lock.refs -= 1;
        if (self.lock.refs != 0) return;
        const removed = checkpoint_locks.fetchRemove(self.lock.path) orelse unreachable;
        std.debug.assert(removed.value == self.lock);
        checkpoint_alloc.free(self.lock.path);
        checkpoint_alloc.destroy(self.lock);
    }
};

fn acquire(path: []const u8) !Guard {
    platform_sync.lockYielding(&checkpoint_registry_mutex);
    const gop = checkpoint_locks.getOrPut(checkpoint_alloc, path) catch |err| {
        checkpoint_registry_mutex.unlock();
        return err;
    };
    if (!gop.found_existing) {
        const owned_path = checkpoint_alloc.dupe(u8, path) catch |err| {
            _ = checkpoint_locks.remove(path);
            checkpoint_registry_mutex.unlock();
            return err;
        };
        const lock = checkpoint_alloc.create(CheckpointLock) catch |err| {
            checkpoint_alloc.free(owned_path);
            _ = checkpoint_locks.remove(path);
            checkpoint_registry_mutex.unlock();
            return err;
        };
        lock.* = .{ .path = owned_path };
        gop.key_ptr.* = owned_path;
        gop.set(lock);
    }
    const lock = gop.value();
    lock.refs += 1;
    checkpoint_registry_mutex.unlock();
    platform_sync.lockYielding(&lock.mutex);
    return .{ .lock = lock };
}

pub fn checkpointPathAlloc(alloc: Allocator, db_path: []const u8) ![]u8 {
    return try std.fmt.allocPrint(alloc, "{s}/{s}", .{ db_path, file_name });
}

pub fn newReplicaIdentity(alloc: Allocator, root_generation: u64) !ReplicaIdentity {
    return newReplicaIdentityWithIo(alloc, std.Options.debug_io, root_generation);
}

pub fn newReplicaIdentityWithIo(alloc: Allocator, io: std.Io, root_generation: u64) !ReplicaIdentity {
    _ = alloc;
    var entropy: [32]u8 = undefined;
    try @import("antfly_platform").entropy.fill(io, &entropy);
    var db_identity = std.mem.readInt(u128, entropy[0..16], .little);
    var replica_id = std.mem.readInt(u128, entropy[16..32], .little);
    if (db_identity == 0) db_identity = 1;
    if (replica_id == 0) replica_id = 1;
    return .{
        .db_identity = db_identity,
        .replica_id = replica_id,
        .root_generation = root_generation,
    };
}

pub fn newRepairId(alloc: Allocator) !u128 {
    return newRepairIdWithIo(alloc, std.Options.debug_io);
}

pub fn newRepairIdWithIo(alloc: Allocator, io: std.Io) !u128 {
    _ = alloc;
    var entropy: [16]u8 = undefined;
    try @import("antfly_platform").entropy.fill(io, &entropy);
    const value = std.mem.readInt(u128, &entropy, .little);
    return if (value == 0) 1 else value;
}

pub fn loadOrCreate(alloc: Allocator, path: []const u8, root_generation: u64) !State {
    return try loadOrCreateAt(alloc, .native(path), root_generation);
}

pub fn loadOrCreateAt(alloc: Allocator, location: Location, root_generation: u64) anyerror!State {
    if (builtin.os.tag == .freestanding) return error.DurableIndexRepairStateUnavailable;
    var guard = try acquire(location.lock_key);
    defer guard.release();
    return loadUnlockedAt(alloc, location) catch |err| switch (err) {
        error.FileNotFound => blk: {
            var state = State{ .identity = try newReplicaIdentityWithIo(alloc, location.io, root_generation) };
            errdefer state.deinit(alloc);
            try writeUnlockedAt(alloc, location, &state);
            break :blk state;
        },
        else => return err,
    };
}

pub fn load(alloc: Allocator, path: []const u8) !State {
    return try loadAt(alloc, .native(path));
}

pub fn loadAt(alloc: Allocator, location: Location) anyerror!State {
    if (builtin.os.tag == .freestanding) return error.FileNotFound;
    var guard = try acquire(location.lock_key);
    defer guard.release();
    return try loadUnlockedAt(alloc, location);
}

/// Rebinds an empty replica-local repair checkpoint to a new physical root
/// generation after the caller has fenced execution and safely discarded all
/// inactive candidates referenced by the old state.
pub fn resetForRootGeneration(
    alloc: Allocator,
    path: []const u8,
    expected_identity: ReplicaIdentity,
    root_generation: u64,
) !State {
    return try resetForRootGenerationWithIntentsAt(alloc, .native(path), expected_identity, root_generation, &.{});
}

/// Atomically replace a retired physical-root identity and bind all supplied
/// reconstruction debts to the new identity. Callers pass detected intents;
/// this function owns identity rebinding so an old candidate can never be
/// resumed under, or accidentally published into, the replacement root.
pub fn resetForRootGenerationWithIntents(
    alloc: Allocator,
    path: []const u8,
    expected_identity: ReplicaIdentity,
    root_generation: u64,
    intents: []const IndexRepairIntent,
) !State {
    return try resetForRootGenerationWithIntentsAt(
        alloc,
        .native(path),
        expected_identity,
        root_generation,
        intents,
    );
}

pub fn resetForRootGenerationWithIntentsAt(
    alloc: Allocator,
    location: Location,
    expected_identity: ReplicaIdentity,
    root_generation: u64,
    intents: []const IndexRepairIntent,
) anyerror!State {
    if (builtin.os.tag == .freestanding) return error.DurableIndexRepairStateUnavailable;
    var guard = try acquire(location.lock_key);
    defer guard.release();
    var old = try loadUnlockedAt(alloc, location);
    defer old.deinit(alloc);
    if (!old.identity.eql(expected_identity)) return error.ReplicaIdentityMismatch;
    var replacement = State{
        .identity = try newReplicaIdentityWithIo(alloc, location.io, root_generation),
        .control_revision = 1,
    };
    errdefer replacement.deinit(alloc);
    if (intents.len > max_entries) return error.IndexRepairStateTooLarge;
    for (intents) |intent| {
        var owned = try intent.clone(alloc);
        var owned_transferred = false;
        errdefer if (!owned_transferred) owned.deinit(alloc);
        owned.db_identity = replacement.identity.db_identity;
        owned.replica_id = replacement.identity.replica_id;
        owned.root_generation = replacement.identity.root_generation;
        owned.revision = 1;
        owned.control_revision = replacement.control_revision;
        if (owned.phase != .detected or replacement.findIndex(owned.index_name) != null) {
            return error.InvalidIndexRepairTransition;
        }
        try validateEntry(.{ .intent = owned });
        try replacement.entries.append(alloc, .{ .intent = owned });
        owned_transferred = true;
    }
    try writeUnlockedAt(alloc, location, &replacement);
    return replacement;
}

pub fn putEntry(
    alloc: Allocator,
    path: []const u8,
    expected_identity: ReplicaIdentity,
    expected: ?ExpectedTransition,
    entry: Entry,
) !void {
    _ = try putEntryAt(alloc, .native(path), expected_identity, expected, entry);
}

pub fn putEntryAt(
    alloc: Allocator,
    location: Location,
    expected_identity: ReplicaIdentity,
    expected: ?ExpectedTransition,
    entry: Entry,
) anyerror!u64 {
    if (builtin.os.tag == .freestanding) return error.DurableIndexRepairStateUnavailable;
    try validateEntry(entry);
    if (!entry.intent.identity().eql(expected_identity)) return error.ReplicaIdentityMismatch;

    var guard = try acquire(location.lock_key);
    defer guard.release();
    var state = try loadUnlockedAt(alloc, location);
    defer state.deinit(alloc);
    if (!state.identity.eql(expected_identity)) return error.ReplicaIdentityMismatch;

    const existing_index = state.findIndex(entry.intent.index_name);
    if (expected) |transition| {
        const existing = if (existing_index) |i| state.entries.items[i].intent else return error.RepairTransitionConflict;
        if (existing.repair_id != transition.repair_id or
            existing.revision != transition.revision or
            existing.phase != transition.phase or
            existing.config_hash != transition.config_hash or
            existing.root_generation != transition.root_generation or
            existing.owner_epoch != transition.owner_epoch)
        {
            return error.RepairTransitionConflict;
        }
        if (!phaseTransitionAllowed(existing.phase, entry.intent.phase)) {
            return error.InvalidIndexRepairTransition;
        }
    } else {
        if (existing_index != null) return error.RepairTransitionConflict;
        if (entry.intent.phase != .detected or entry.pin != null) {
            return error.InvalidIndexRepairTransition;
        }
    }

    var owned = try entry.clone(alloc);
    var owned_transferred = false;
    errdefer if (!owned_transferred) owned.deinit(alloc);
    state.control_revision = std.math.add(u64, state.control_revision, 1) catch
        return error.InvalidIndexRepairState;
    owned.intent.revision = if (expected) |transition|
        std.math.add(u64, transition.revision, 1) catch return error.InvalidIndexRepairState
    else
        1;
    owned.intent.control_revision = state.control_revision;
    if (existing_index) |i| {
        state.entries.items[i].deinit(alloc);
        state.entries.items[i] = owned;
        owned_transferred = true;
    } else {
        if (state.entries.items.len >= max_entries) return error.IndexRepairStateTooLarge;
        try state.entries.append(alloc, owned);
        owned_transferred = true;
    }
    try writeUnlockedAt(alloc, location, &state);
    return state.control_revision;
}

fn phaseTransitionAllowed(from: Phase, to: Phase) bool {
    if (from == to) return true;
    if (to == .terminal) return from != .cleanup;
    return switch (from) {
        .detected => to == .preflight,
        .preflight => to == .building,
        .building => to == .catching_up or to == .preflight,
        .catching_up => to == .ready or to == .waiting_for_convergence or to == .preflight,
        .ready => to == .waiting_for_convergence or to == .catching_up or to == .activating or to == .preflight,
        .waiting_for_convergence => to == .catching_up or to == .ready or to == .activating or to == .preflight,
        .activating => to == .validating or to == .cleanup or to == .waiting_for_convergence or to == .preflight or to == .rolling_back,
        .validating => to == .cleanup or to == .preflight or to == .rolling_back,
        .cleanup => to == .preflight or to == .rolling_back,
        .terminal => to == .detected,
        .rolling_back => to == .cleanup or to == .preflight,
    };
}

test "rolling back is durable and cannot resume candidate convergence" {
    try std.testing.expect(phaseTransitionAllowed(.activating, .rolling_back));
    try std.testing.expect(phaseTransitionAllowed(.validating, .rolling_back));
    try std.testing.expect(phaseTransitionAllowed(.cleanup, .rolling_back));
    try std.testing.expect(phaseTransitionAllowed(.rolling_back, .preflight));
    try std.testing.expect(!phaseTransitionAllowed(.rolling_back, .waiting_for_convergence));
    try std.testing.expect(!phaseTransitionAllowed(.rolling_back, .activating));
}

pub fn removeEntryAndPin(
    alloc: Allocator,
    path: []const u8,
    expected_identity: ReplicaIdentity,
    expected: ExpectedTransition,
) !void {
    _ = try removeEntryAndPinAt(alloc, .native(path), expected_identity, expected);
}

pub fn removeEntryAndPinAt(
    alloc: Allocator,
    location: Location,
    expected_identity: ReplicaIdentity,
    expected: ExpectedTransition,
) anyerror!u64 {
    if (builtin.os.tag == .freestanding) return error.DurableIndexRepairStateUnavailable;
    var guard = try acquire(location.lock_key);
    defer guard.release();
    var state = try loadUnlockedAt(alloc, location);
    defer state.deinit(alloc);
    if (!state.identity.eql(expected_identity)) return error.ReplicaIdentityMismatch;
    const i = findIndexByRepairId(&state, expected.repair_id) orelse return error.RepairTransitionConflict;
    const intent = state.entries.items[i].intent;
    if (intent.phase != expected.phase or
        intent.revision != expected.revision or
        intent.config_hash != expected.config_hash or
        intent.root_generation != expected.root_generation or
        intent.owner_epoch != expected.owner_epoch)
    {
        return error.RepairTransitionConflict;
    }
    var removed = state.entries.orderedRemove(i);
    defer removed.deinit(alloc);
    state.control_revision = std.math.add(u64, state.control_revision, 1) catch
        return error.InvalidIndexRepairState;
    try writeUnlockedAt(alloc, location, &state);
    return state.control_revision;
}

fn findIndexByRepairId(state: *const State, repair_id: u128) ?usize {
    for (state.entries.items, 0..) |entry, i| {
        if (entry.intent.repair_id == repair_id) return i;
    }
    return null;
}

fn validateEntry(entry: Entry) !void {
    const intent = entry.intent;
    if (intent.build_source_guard) |guard| _ = guard.encode() catch return error.InvalidIndexRepairState;
    if (intent.version != 1 or intent.repair_id == 0 or intent.db_identity == 0 or intent.replica_id == 0) return error.InvalidIndexRepairState;
    if (intent.index_name.len == 0 or intent.index_name.len > max_index_name_bytes) return error.InvalidIndexRepairState;
    if (intent.candidate_relative_path) |path| try validateCandidateRelativePath(intent.index_name, path);
    if (intent.previous_active_relative_path) |path| {
        if (!intent.previous_pointer_captured) return error.InvalidIndexRepairState;
        try validateCandidateRelativePath(intent.index_name, path);
    }
    if (intent.previous_graph) |prior| {
        if (intent.kind != .graph or !intent.previous_pointer_captured or
            intent.candidate_relative_path == null or entry.pin == null or
            intent.config_hash == 0 or prior.applied_sequence > intent.candidate_applied_sequence)
            return error.InvalidIndexRepairState;
    }
    if (intent.last_error) |value| if (value.len > max_error_bytes) return error.InvalidIndexRepairState;
    if (intent.build_resume_key) |value| {
        if (value.len == 0 or value.len > max_build_resume_key_bytes or
            intent.candidate_relative_path == null)
        {
            return error.InvalidIndexRepairState;
        }
    }
    if (intent.source_replay_resume_key) |value| {
        if (value.len == 0 or value.len > max_build_resume_key_bytes or intent.source_replay_state != .pending)
            return error.InvalidIndexRepairState;
    }
    if (intent.source_replay_state == .not_required and intent.source_replay_reprocessed != 0)
        return error.InvalidIndexRepairState;
    if ((intent.operator_job_id == 0) != (intent.operator_job_created_at_ms == 0)) return error.InvalidIndexRepairState;
    if (intent.planned_disk_bytes != 0 and intent.planned_disk_bytes < intent.estimated_candidate_bytes) return error.InvalidIndexRepairState;
    if (entry.pin) |pin| {
        if (pin.version != 1 or pin.repair_id != intent.repair_id or
            pin.db_identity != intent.db_identity or pin.replica_id != intent.replica_id or
            pin.root_generation != intent.root_generation or
            !std.mem.eql(u8, pin.index_name, intent.index_name))
        {
            return error.InvalidIndexRepairState;
        }
    }
}

pub fn validateCandidateRelativePath(index_name: []const u8, path: []const u8) !void {
    if (path.len == 0 or path.len > max_candidate_path_bytes or std.fs.path.isAbsolute(path)) return error.InvalidRepairCandidatePath;
    var components = std.mem.splitScalar(u8, path, '/');
    const root = components.next() orelse return error.InvalidRepairCandidatePath;
    if (!std.mem.startsWith(u8, root, ".repair-shadow-") or root.len == ".repair-shadow-".len) return error.InvalidRepairCandidatePath;
    const indexes = components.next() orelse return error.InvalidRepairCandidatePath;
    const name = components.next() orelse return error.InvalidRepairCandidatePath;
    if (!std.mem.eql(u8, indexes, "indexes") or !std.mem.eql(u8, name, index_name) or components.next() != null) return error.InvalidRepairCandidatePath;
    if (std.mem.eql(u8, root, ".") or std.mem.eql(u8, root, "..") or
        std.mem.eql(u8, name, ".") or std.mem.eql(u8, name, "..")) return error.InvalidRepairCandidatePath;
}

pub fn decodeCheckpoint(alloc: Allocator, parent: ?*const Protection, raw: []const u8) !State {
    const owner = parent orelse return decode(alloc, raw);
    var scope = owner.deriveIndex(file_name, checkpoint_domain);
    defer scope.deinit();
    const plain = try frame.open(alloc, &scope, raw);
    defer {
        std.crypto.secureZero(u8, plain);
        alloc.free(plain);
    }
    return decode(alloc, plain);
}

fn loadUnlockedAt(alloc: Allocator, location: Location) !State {
    const limit: usize = if (location.parent != null) max_sealed_bytes else max_file_bytes;
    const raw = if (location.storage) |storage|
        try storage.readFileAlloc(alloc, location.path, limit)
    else
        try std.Io.Dir.cwd().readFileAlloc(location.io, location.path, alloc, .limited(limit));
    defer alloc.free(raw);
    return decodeCheckpoint(alloc, location.parent, raw);
}

fn writeUnlockedAt(alloc: Allocator, location: Location, state: *const State) !void {
    const plain = try encode(alloc, state);
    defer alloc.free(plain);
    defer if (location.parent != null) std.crypto.secureZero(u8, plain);
    const encoded = if (location.parent) |owner| sealed: {
        var scope = owner.deriveIndex(file_name, checkpoint_domain);
        defer scope.deinit();
        break :sealed try frame.seal(alloc, &scope, plain);
    } else plain;
    defer if (location.parent != null) alloc.free(encoded);
    if (location.storage) |storage| {
        if (std.fs.path.dirname(location.path)) |parent| {
            try storage.createDirPath(parent);
        }
        var sink = try storage.beginAtomicWrite(alloc, location.path);
        var sink_active = true;
        defer if (sink_active) sink.abort();
        try sink.appendSlice(encoded);
        sink_active = false;
        try sink.finish();
        return;
    }

    if (std.fs.path.dirname(location.path)) |parent| {
        try fs_paths.createDirPathPortable(location.io, parent);
    }
    // Access is serialized by the per-location checkpoint lock, so one stable
    // sibling is sufficient and avoids hidden clock/entropy dependencies.
    const tmp_path = try std.fmt.allocPrint(alloc, "{s}.tmp-index-repair", .{location.path});
    defer alloc.free(tmp_path);
    const io = location.io;
    {
        var file = try fs_paths.createFilePortable(io, tmp_path, .{ .truncate = true });
        defer file.close(io);
        var buf: [4096]u8 = undefined;
        var writer = file.writer(io, &buf);
        try writer.interface.writeAll(encoded);
        try writer.end();
        try file.sync(io);
    }
    std.Io.Dir.rename(std.Io.Dir.cwd(), tmp_path, std.Io.Dir.cwd(), location.path, io) catch |err| {
        std.Io.Dir.cwd().deleteFile(io, tmp_path) catch {};
        return err;
    };
    try fs_paths.syncDirPortable(io, std.fs.path.dirname(location.path) orelse ".");
}

fn encode(alloc: Allocator, state: *const State) ![]u8 {
    if (state.entries.items.len > max_entries) return error.IndexRepairStateTooLarge;
    var out = std.ArrayListUnmanaged(u8).empty;
    errdefer out.deinit(alloc);
    try out.appendSlice(alloc, magic);
    const version = for (state.entries.items) |entry| {
        if (entry.intent.previous_graph != null) break format_version;
    } else base_format_version;
    try appendInt(alloc, &out, u32, version);
    try appendInt(alloc, &out, u128, state.identity.db_identity);
    try appendInt(alloc, &out, u128, state.identity.replica_id);
    try appendInt(alloc, &out, u64, state.identity.root_generation);
    try appendInt(alloc, &out, u64, state.control_revision);
    try appendInt(alloc, &out, u32, @intCast(state.entries.items.len));
    for (state.entries.items) |entry| {
        try validateEntry(entry);
        const intent = entry.intent;
        if (intent.control_revision == 0 or intent.control_revision > state.control_revision) {
            return error.InvalidIndexRepairState;
        }
        try appendInt(alloc, &out, u8, intent.version);
        try appendInt(alloc, &out, u128, intent.repair_id);
        try appendInt(alloc, &out, u64, intent.revision);
        try appendInt(alloc, &out, u64, intent.control_revision);
        try appendInt(alloc, &out, u128, intent.db_identity);
        try appendInt(alloc, &out, u64, intent.group_id);
        try appendInt(alloc, &out, u128, intent.replica_id);
        try appendInt(alloc, &out, u64, intent.root_generation);
        try appendString(alloc, &out, intent.index_name, max_index_name_bytes);
        try appendInt(alloc, &out, u8, @backingInt(intent.kind));
        try appendInt(alloc, &out, u64, intent.config_hash);
        try appendInt(alloc, &out, u8, @backingInt(intent.trigger));
        try appendInt(alloc, &out, u64, intent.operator_job_id);
        try appendInt(alloc, &out, u64, intent.operator_job_created_at_ms);
        try appendOptionalString(alloc, &out, intent.candidate_relative_path, max_candidate_path_bytes);
        try appendInt(alloc, &out, u8, @intFromBool(intent.previous_pointer_captured));
        try appendOptionalString(alloc, &out, intent.previous_active_relative_path, max_candidate_path_bytes);
        if (version >= 14) {
            try appendInt(alloc, &out, u8, @intFromBool(intent.previous_graph != null));
            if (intent.previous_graph) |previous| {
                try appendInt(alloc, &out, u64, previous.generation);
                try appendInt(alloc, &out, u64, previous.applied_sequence);
            }
        }
        try appendInt(alloc, &out, u64, intent.detected_sequence);
        try appendInt(alloc, &out, u64, intent.build_floor_sequence);
        try appendOptionalString(alloc, &out, intent.build_resume_key, max_build_resume_key_bytes);
        try appendInt(alloc, &out, u64, intent.build_reprocessed);
        try appendOptionalString(alloc, &out, intent.source_replay_resume_key, max_build_resume_key_bytes);
        try appendInt(alloc, &out, u64, intent.source_replay_reprocessed);
        try appendInt(alloc, &out, u8, @backingInt(intent.source_replay_state));
        try appendInt(alloc, &out, u64, intent.candidate_applied_sequence);
        try appendInt(alloc, &out, u64, intent.estimated_candidate_bytes);
        try appendInt(alloc, &out, u64, intent.planned_disk_bytes);
        try appendInt(alloc, &out, u64, intent.target_sequence);
        try appendInt(alloc, &out, u8, @backingInt(intent.phase));
        try appendInt(alloc, &out, u32, intent.attempt_count);
        try appendInt(alloc, &out, u32, intent.failure_streak);
        try appendInt(alloc, &out, u64, intent.next_retry_at_ms);
        try appendInt(alloc, &out, u64, intent.started_at_ms);
        try appendInt(alloc, &out, u64, intent.updated_at_ms);
        try appendInt(alloc, &out, u64, intent.owner_epoch);
        try appendInt(alloc, &out, u8, @backingInt(intent.automation));
        try appendOptionalString(alloc, &out, intent.last_error, max_error_bytes);
        try appendInt(alloc, &out, u8, @backingInt(intent.work_class));
        try appendInt(alloc, &out, u8, @intFromBool(intent.build_source_guard != null));
        if (intent.build_source_guard) |guard| try out.appendSlice(alloc, &try guard.encode());
        try appendInt(alloc, &out, u8, if (entry.pin != null) 1 else 0);
        if (entry.pin) |pin| {
            try appendInt(alloc, &out, u8, pin.version);
            try appendInt(alloc, &out, u128, pin.repair_id);
            try appendInt(alloc, &out, u128, pin.db_identity);
            try appendInt(alloc, &out, u128, pin.replica_id);
            try appendInt(alloc, &out, u64, pin.root_generation);
            try appendString(alloc, &out, pin.index_name, max_index_name_bytes);
            try appendInt(alloc, &out, u64, pin.retain_after_sequence);
        }
    }
    try appendInt(alloc, &out, u32, Crc32.hash(out.items));
    if (out.items.len > max_file_bytes) return error.IndexRepairStateTooLarge;
    return try out.toOwnedSlice(alloc);
}

fn decode(alloc: Allocator, raw: []const u8) !State {
    if (raw.len < magic.len + 4 + 4 or !std.mem.eql(u8, raw[0..magic.len], magic)) return error.InvalidIndexRepairState;
    const payload_end = raw.len - 4;
    const expected_crc = std.mem.readInt(u32, raw[payload_end..][0..4], .little);
    if (Crc32.hash(raw[0..payload_end]) != expected_crc) return error.InvalidIndexRepairState;
    var pos: usize = magic.len;
    const decoded_format_version = try readInt(raw[0..payload_end], &pos, u32);
    if (decoded_format_version < 7 or decoded_format_version > format_version) return error.InvalidIndexRepairState;
    var state = State{ .identity = .{
        .db_identity = try readInt(raw[0..payload_end], &pos, u128),
        .replica_id = try readInt(raw[0..payload_end], &pos, u128),
        .root_generation = try readInt(raw[0..payload_end], &pos, u64),
    }, .control_revision = if (decoded_format_version >= 8)
        try readInt(raw[0..payload_end], &pos, u64)
    else
        0 };
    errdefer state.deinit(alloc);
    if (state.identity.db_identity == 0 or state.identity.replica_id == 0) return error.InvalidIndexRepairState;
    const count = try readInt(raw[0..payload_end], &pos, u32);
    if (count > max_entries) return error.InvalidIndexRepairState;
    for (0..count) |_| {
        var intent = IndexRepairIntent{
            .version = try readInt(raw[0..payload_end], &pos, u8),
            .repair_id = try readInt(raw[0..payload_end], &pos, u128),
            .revision = try readInt(raw[0..payload_end], &pos, u64),
            .control_revision = if (decoded_format_version >= 9) try readInt(raw[0..payload_end], &pos, u64) else 0,
            .db_identity = try readInt(raw[0..payload_end], &pos, u128),
            .group_id = try readInt(raw[0..payload_end], &pos, u64),
            .replica_id = try readInt(raw[0..payload_end], &pos, u128),
            .root_generation = try readInt(raw[0..payload_end], &pos, u64),
            .index_name = try readString(alloc, raw[0..payload_end], &pos, max_index_name_bytes),
            .kind = try readEnum(types.IndexKind, raw[0..payload_end], &pos),
            .config_hash = try readInt(raw[0..payload_end], &pos, u64),
            .trigger = try readEnum(Trigger, raw[0..payload_end], &pos),
            .operator_job_id = try readInt(raw[0..payload_end], &pos, u64),
            .operator_job_created_at_ms = try readInt(raw[0..payload_end], &pos, u64),
            .candidate_relative_path = null,
            .detected_sequence = 0,
            .target_sequence = 0,
            .started_at_ms = 0,
            .updated_at_ms = 0,
            .owner_epoch = 0,
        };
        errdefer intent.deinit(alloc);
        intent.candidate_relative_path = try readOptionalString(alloc, raw[0..payload_end], &pos, max_candidate_path_bytes);
        const previous_pointer_captured = try readInt(raw[0..payload_end], &pos, u8);
        if (previous_pointer_captured > 1) return error.InvalidIndexRepairState;
        intent.previous_pointer_captured = previous_pointer_captured == 1;
        intent.previous_active_relative_path = try readOptionalString(alloc, raw[0..payload_end], &pos, max_candidate_path_bytes);
        if (decoded_format_version >= 14) {
            intent.previous_graph = switch (try readInt(raw[0..payload_end], &pos, u8)) {
                0 => null,
                1 => .{
                    .generation = try readInt(raw[0..payload_end], &pos, u64),
                    .applied_sequence = try readInt(raw[0..payload_end], &pos, u64),
                },
                else => return error.InvalidIndexRepairState,
            };
        }
        intent.detected_sequence = try readInt(raw[0..payload_end], &pos, u64);
        intent.build_floor_sequence = try readInt(raw[0..payload_end], &pos, u64);
        intent.build_resume_key = try readOptionalString(alloc, raw[0..payload_end], &pos, max_build_resume_key_bytes);
        intent.build_reprocessed = try readInt(raw[0..payload_end], &pos, u64);
        if (decoded_format_version >= 11) {
            intent.source_replay_resume_key = try readOptionalString(alloc, raw[0..payload_end], &pos, max_build_resume_key_bytes);
            intent.source_replay_reprocessed = try readInt(raw[0..payload_end], &pos, u64);
            intent.source_replay_state = switch (try readInt(raw[0..payload_end], &pos, u8)) {
                0 => .not_required,
                1 => .pending,
                2 => .complete,
                else => return error.InvalidIndexRepairState,
            };
        }
        intent.candidate_applied_sequence = try readInt(raw[0..payload_end], &pos, u64);
        intent.estimated_candidate_bytes = try readInt(raw[0..payload_end], &pos, u64);
        intent.planned_disk_bytes = try readInt(raw[0..payload_end], &pos, u64);
        intent.target_sequence = try readInt(raw[0..payload_end], &pos, u64);
        intent.phase = try readEnum(Phase, raw[0..payload_end], &pos);
        intent.attempt_count = try readInt(raw[0..payload_end], &pos, u32);
        intent.failure_streak = try readInt(raw[0..payload_end], &pos, u32);
        intent.next_retry_at_ms = try readInt(raw[0..payload_end], &pos, u64);
        intent.started_at_ms = try readInt(raw[0..payload_end], &pos, u64);
        intent.updated_at_ms = try readInt(raw[0..payload_end], &pos, u64);
        intent.owner_epoch = try readInt(raw[0..payload_end], &pos, u64);
        intent.automation = try readEnum(Automation, raw[0..payload_end], &pos);
        intent.last_error = try readOptionalString(alloc, raw[0..payload_end], &pos, max_error_bytes);
        if (decoded_format_version >= 12) {
            intent.work_class = try readEnum(WorkClass, raw[0..payload_end], &pos);
        }
        if (decoded_format_version >= 13) {
            const present = try readInt(raw[0..payload_end], &pos, u8);
            if (present > 1) return error.InvalidIndexRepairState;
            if (present == 1) {
                const SourceGuard = @import("../artifact_source_gap.zig").Guard;
                const size = @sizeOf(SourceGuard.Encoded);
                if (pos > payload_end or size > payload_end - pos) return error.InvalidIndexRepairState;
                intent.build_source_guard = SourceGuard.decode(raw[pos..][0..size]) catch return error.InvalidIndexRepairState;
                pos += size;
            }
        }
        const has_pin = try readInt(raw[0..payload_end], &pos, u8);
        if (has_pin > 1) return error.InvalidIndexRepairState;
        var pin: ?IndexRepairReplayPin = null;
        if (has_pin == 1) {
            pin = .{
                .version = try readInt(raw[0..payload_end], &pos, u8),
                .repair_id = try readInt(raw[0..payload_end], &pos, u128),
                .db_identity = try readInt(raw[0..payload_end], &pos, u128),
                .replica_id = try readInt(raw[0..payload_end], &pos, u128),
                .root_generation = try readInt(raw[0..payload_end], &pos, u64),
                .index_name = try readString(alloc, raw[0..payload_end], &pos, max_index_name_bytes),
                .retain_after_sequence = try readInt(raw[0..payload_end], &pos, u64),
            };
        }
        errdefer if (pin) |*value| value.deinit(alloc);
        if (decoded_format_version < 9) intent.control_revision = intent.revision;
        if (decoded_format_version < 8) state.control_revision = @max(state.control_revision, intent.revision);
        const entry = Entry{ .intent = intent, .pin = pin };
        try validateEntry(entry);
        if (!intent.identity().eql(state.identity) or state.findIndex(intent.index_name) != null) return error.InvalidIndexRepairState;
        if (intent.control_revision > state.control_revision) return error.InvalidIndexRepairState;
        try state.entries.append(alloc, entry);
    }
    if (pos != payload_end) return error.InvalidIndexRepairState;
    return state;
}

fn appendInt(alloc: Allocator, out: *std.ArrayListUnmanaged(u8), comptime T: type, value: T) !void {
    var buf: [@sizeOf(T)]u8 = undefined;
    std.mem.writeInt(T, &buf, value, .little);
    try out.appendSlice(alloc, &buf);
}

fn readInt(raw: []const u8, pos: *usize, comptime T: type) !T {
    if (pos.* + @sizeOf(T) > raw.len) return error.InvalidIndexRepairState;
    const value = std.mem.readInt(T, raw[pos.*..][0..@sizeOf(T)], .little);
    pos.* += @sizeOf(T);
    return value;
}

fn readEnum(comptime T: type, raw: []const u8, pos: *usize) !T {
    const value = try readInt(raw, pos, u8);
    inline for (@typeInfo(T).@"enum".field_values) |field_value| {
        if (field_value == value) return @fromBackingInt(@intCast(value));
    }
    return error.InvalidIndexRepairState;
}

fn appendString(alloc: Allocator, out: *std.ArrayListUnmanaged(u8), value: []const u8, maximum: usize) !void {
    if (value.len > maximum) return error.InvalidIndexRepairState;
    try appendInt(alloc, out, u32, @intCast(value.len));
    try out.appendSlice(alloc, value);
}

fn readString(alloc: Allocator, raw: []const u8, pos: *usize, maximum: usize) ![]u8 {
    const len = try readInt(raw, pos, u32);
    if (len > maximum or pos.* + len > raw.len) return error.InvalidIndexRepairState;
    const value = try alloc.dupe(u8, raw[pos.* .. pos.* + len]);
    pos.* += len;
    return value;
}

fn appendOptionalString(alloc: Allocator, out: *std.ArrayListUnmanaged(u8), value: ?[]const u8, maximum: usize) !void {
    try appendInt(alloc, out, u8, if (value != null) 1 else 0);
    if (value) |bytes| try appendString(alloc, out, bytes, maximum);
}

fn readOptionalString(alloc: Allocator, raw: []const u8, pos: *usize, maximum: usize) !?[]u8 {
    const present = try readInt(raw, pos, u8);
    if (present > 1) return error.InvalidIndexRepairState;
    return if (present == 1) try readString(alloc, raw, pos, maximum) else null;
}

fn testEntry(alloc: Allocator, identity: ReplicaIdentity, phase: Phase) !Entry {
    return .{
        .intent = .{
            .repair_id = 91,
            .db_identity = identity.db_identity,
            .group_id = 7,
            .replica_id = identity.replica_id,
            .root_generation = identity.root_generation,
            .index_name = try alloc.dupe(u8, "dense_idx"),
            .kind = .dense_vector,
            .config_hash = 44,
            .candidate_relative_path = if (phase == .detected) null else try alloc.dupe(u8, ".repair-shadow-91/indexes/dense_idx"),
            .detected_sequence = 10,
            .target_sequence = 12,
            .phase = phase,
            .started_at_ms = 100,
            .updated_at_ms = 101,
            .owner_epoch = 3,
        },
        .pin = if (phase == .detected) null else .{
            .repair_id = 91,
            .db_identity = identity.db_identity,
            .replica_id = identity.replica_id,
            .root_generation = identity.root_generation,
            .index_name = try alloc.dupe(u8, "dense_idx"),
            .retain_after_sequence = 0,
        },
    };
}

test "index repair state preserves the graph rollback cursor only during a replacement" {
    const alloc = std.testing.allocator;
    const identity = try newReplicaIdentity(alloc, 1);
    var state = State{ .identity = identity, .control_revision = 1 };
    defer state.deinit(alloc);
    try state.entries.append(alloc, try testEntry(alloc, identity, .validating));
    const intent = &state.entries.items[0].intent;
    intent.control_revision = 1;
    intent.kind = .graph;
    intent.previous_pointer_captured = true;
    intent.previous_active_relative_path = try alloc.dupe(u8, ".repair-shadow-80/indexes/dense_idx");
    intent.candidate_applied_sequence = 12;
    const base = try encode(alloc, &state);
    defer alloc.free(base);
    try std.testing.expectEqual(13, std.mem.readInt(u32, base[magic.len..][0..4], .little));
    var earlier = try decode(alloc, base);
    defer earlier.deinit(alloc);
    try std.testing.expect(earlier.entries.items[0].intent.previous_graph == null);
    intent.previous_graph = .{ .generation = 3, .applied_sequence = 11 };
    const saved = try encode(alloc, &state);
    defer alloc.free(saved);
    var reopened = try decode(alloc, saved);
    defer reopened.deinit(alloc);
    try std.testing.expectEqualDeep(intent.previous_graph, reopened.entries.items[0].intent.previous_graph);

    intent.previous_graph.?.applied_sequence = 13;
    try std.testing.expectError(error.InvalidIndexRepairState, encode(alloc, &state));
    intent.previous_graph.?.applied_sequence = 11;
    intent.kind = .dense_vector;
    try std.testing.expectError(error.InvalidIndexRepairState, encode(alloc, &state));
    intent.previous_graph = null;
    intent.kind = .graph;
    const cleared = try encode(alloc, &state);
    defer alloc.free(cleared);
    try std.testing.expectEqualSlices(u8, base, cleared);

    // With an active canonical predecessor, null is a captured value.
    // It can have generation zero and lag the build snapshot.
    alloc.free(intent.previous_active_relative_path.?);
    intent.previous_active_relative_path = null;
    intent.previous_graph = .{ .generation = 0, .applied_sequence = 4 };
    intent.build_floor_sequence = 10;
    state.entries.items[0].pin.?.retain_after_sequence = 10;
    const canonical = try encode(alloc, &state);
    defer alloc.free(canonical);
    var recovered = try decode(alloc, canonical);
    defer recovered.deinit(alloc);
    try std.testing.expectEqualDeep(intent.previous_graph, recovered.entries.items[0].intent.previous_graph);
    try std.testing.expectEqual(@as(?u64, 4), recovered.minimumRetainAfterSequence());
    recovered.entries.items[0].intent.phase = .rolling_back;
    try std.testing.expectEqual(@as(?u64, 4), recovered.minimumRetainAfterSequence());
    recovered.entries.items[0].pin.?.retain_after_sequence = 0;
    try std.testing.expectEqual(@as(?u64, 0), recovered.minimumRetainAfterSequence());
    intent.previous_pointer_captured = false;
    try std.testing.expectError(error.InvalidIndexRepairState, encode(alloc, &state));
}

test "index repair state reads inherited v7 and v12 checkpoints" {
    const alloc = std.testing.allocator;
    // The v0.2.0 encoder wrote a v7 building intent with a provisional replay pin.
    var building = try decode(alloc, @embedFile("../../testdata/index-repair-v7.checkpoint"));
    defer building.deinit(alloc);
    try std.testing.expectEqual(@as(u64, 17), building.control_revision);
    try std.testing.expectEqual(@as(usize, 1), building.entries.items.len);
    const entry = building.entries.items[0];
    try std.testing.expectEqual(Phase.building, entry.intent.phase);
    try std.testing.expectEqual(building.control_revision, entry.intent.control_revision);
    try std.testing.expectEqualStrings("source:17", entry.intent.build_resume_key.?);
    try std.testing.expectEqual(@as(u64, 23), entry.intent.build_reprocessed);
    try std.testing.expectEqual(@as(u32, 3), entry.intent.failure_streak);
    try std.testing.expectEqualStrings("dense_idx", entry.pin.?.index_name);

    var idle = try decode(alloc, @embedFile("../../testdata/v02-server/native/index_repair.checkpoint"));
    defer idle.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 0), idle.entries.items.len);
}

test "index repair state rejects retired checkpoints with valid checksums" {
    // An empty v1–v7 checkpoint has two identities, a root generation and a zero entry count.
    var bytes: [magic.len + 4 + 16 + 16 + 8 + 4 + 4]u8 = @splat(0);
    @memcpy(bytes[0..magic.len], magic);
    bytes[magic.len + 4] = 1;
    bytes[magic.len + 4 + 16] = 2;
    const end = bytes.len - 4;
    for (1..7) |retired| {
        std.mem.writeInt(u32, bytes[magic.len..][0..4], @intCast(retired), .little);
        std.mem.writeInt(u32, bytes[end..], Crc32.hash(bytes[0..end]), .little);
        try std.testing.expectError(error.InvalidIndexRepairState, decode(std.testing.allocator, &bytes));
    }
}

test "index repair state seals storage and rebinds only authenticated checkpoints" {
    const alloc = std.testing.allocator;
    var memory = storage_io.MemoryStorage.init(alloc);
    defer memory.deinit();
    var parent = Protection.initForDirectory(std.testing.io, &@as([32]u8, @splat(8)), @splat(4));
    defer parent.deinit();
    var other = Protection.initForDirectory(std.testing.io, &@as([32]u8, @splat(9)), @splat(4));
    defer other.deinit();
    const location = Location{
        .lock_key = "encrypted-repair",
        .path = "/replica/index_repair.checkpoint",
        .storage = memory.storage(),
        .parent = &parent,
        .io = std.testing.io,
    };
    var initial = try loadOrCreateAt(alloc, location, 8);
    defer initial.deinit(alloc);
    var next = try resetForRootGenerationWithIntentsAt(alloc, location, initial.identity, 9, &.{});
    defer next.deinit(alloc);
    var entry = try testEntry(alloc, next.identity, .detected);
    defer entry.deinit(alloc);
    _ = try putEntryAt(alloc, location, next.identity, null, entry);
    var reopened = try loadAt(alloc, location);
    defer reopened.deinit(alloc);
    try std.testing.expectEqualStrings("dense_idx", reopened.entries.items[0].intent.index_name);
    const raw = try memory.storage().readFileAlloc(alloc, location.path, max_file_bytes);
    defer alloc.free(raw);
    try std.testing.expect(frame.isAesVersion(frame.version(raw)));
    try std.testing.expect(std.mem.indexOf(u8, raw, "dense_idx") == null);
    try std.testing.expectError(error.AuthenticationFailed, decodeCheckpoint(alloc, &other, raw));
    raw[raw.len - 1] ^= 1;
    try std.testing.expectError(error.AuthenticationFailed, decodeCheckpoint(alloc, &parent, raw));
    try std.testing.expectError(error.InvalidManifest, decodeCheckpoint(alloc, &parent, @embedFile("../../testdata/index-repair-v7.checkpoint")));
}

test "index repair state persists through backend storage" {
    const alloc = std.testing.allocator;
    var memory = storage_io.MemoryStorage.init(alloc);
    defer memory.deinit();
    const location = Location{
        .lock_key = "memory-replica:index-repair",
        .path = "/replica/index_repair.checkpoint",
        .storage = memory.storage(),
        .parent = null,
    };

    var initial = try loadOrCreateAt(alloc, location, 8);
    const identity = initial.identity;
    initial.deinit(alloc);

    var detected = try testEntry(alloc, identity, .detected);
    defer detected.deinit(alloc);
    try std.testing.expectEqual(@as(u64, 1), try putEntryAt(alloc, location, identity, null, detected));

    var reopened = try loadAt(alloc, location);
    defer reopened.deinit(alloc);
    try std.testing.expectEqual(@as(u64, 1), reopened.control_revision);
    try std.testing.expectEqual(@as(usize, 1), reopened.entries.items.len);
    try std.testing.expectEqual(@as(u64, 1), reopened.entries.items[0].intent.revision);
    try std.testing.expectEqualStrings("dense_idx", reopened.entries.items[0].intent.index_name);
}

test "index repair state persists intent and provisional replay pin atomically" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var buf: [std.fs.max_path_bytes]u8 = undefined;
    const root = try std.fmt.bufPrint(&buf, ".zig-cache/tmp/{s}", .{tmp.sub_path});
    const path = try checkpointPathAlloc(alloc, root);
    defer alloc.free(path);

    var initial = try loadOrCreate(alloc, path, 8);
    const identity = initial.identity;
    initial.deinit(alloc);
    var detected = try testEntry(alloc, identity, .detected);
    defer detected.deinit(alloc);
    try putEntry(alloc, path, identity, null, detected);
    var preflight = try testEntry(alloc, identity, .preflight);
    defer preflight.deinit(alloc);
    try putEntry(alloc, path, identity, .{
        .repair_id = 91,
        .revision = 1,
        .phase = .detected,
        .config_hash = 44,
        .root_generation = 8,
        .owner_epoch = 3,
    }, preflight);
    var entry = try testEntry(alloc, identity, .building);
    defer entry.deinit(alloc);
    entry.intent.build_floor_sequence = 11;
    entry.intent.build_source_guard = .{ .boundary = .{ .authority = .{ .namespace = @splat(1), .epoch = 2, .catalog_digest = @splat(3) }, .replay_sequence = 4 }, .gap_epoch = 5 };
    entry.intent.build_resume_key = try alloc.dupe(u8, "artifact-key:42");
    entry.intent.build_reprocessed = 42;
    entry.intent.source_replay_resume_key = try alloc.dupe(u8, "document-key:17");
    entry.intent.source_replay_reprocessed = 17;
    entry.intent.source_replay_state = .pending;
    entry.intent.failure_streak = 3;
    entry.intent.trigger = .projection_generation_invalid;
    entry.intent.work_class = .initial_build;
    entry.intent.operator_job_id = 77;
    entry.intent.operator_job_created_at_ms = 1234;
    entry.intent.previous_pointer_captured = true;
    entry.intent.previous_active_relative_path = try alloc.dupe(
        u8,
        ".repair-shadow-77/indexes/dense_idx",
    );
    try putEntry(alloc, path, identity, .{
        .repair_id = 91,
        .revision = 2,
        .phase = .preflight,
        .config_hash = 44,
        .root_generation = 8,
        .owner_epoch = 3,
    }, entry);

    var reopened = try load(alloc, path);
    defer reopened.deinit(alloc);
    try std.testing.expect(reopened.identity.eql(identity));
    try std.testing.expectEqual(@as(usize, 1), reopened.entries.items.len);
    try std.testing.expectEqual(@as(?u64, 0), reopened.minimumRetainAfterSequence());
    try std.testing.expectEqual(Phase.building, reopened.entries.items[0].intent.phase);
    try std.testing.expectEqualDeep(entry.intent.build_source_guard, reopened.entries.items[0].intent.build_source_guard);
    try std.testing.expectEqualStrings("artifact-key:42", reopened.entries.items[0].intent.build_resume_key.?);
    try std.testing.expectEqual(@as(u64, 42), reopened.entries.items[0].intent.build_reprocessed);
    try std.testing.expectEqualStrings("document-key:17", reopened.entries.items[0].intent.source_replay_resume_key.?);
    try std.testing.expectEqual(@as(u64, 17), reopened.entries.items[0].intent.source_replay_reprocessed);
    try std.testing.expectEqual(SourceReplayState.pending, reopened.entries.items[0].intent.source_replay_state);
    try std.testing.expectEqual(@as(u32, 3), reopened.entries.items[0].intent.failure_streak);
    try std.testing.expectEqual(Trigger.projection_generation_invalid, reopened.entries.items[0].intent.trigger);
    try std.testing.expectEqual(WorkClass.initial_build, reopened.entries.items[0].intent.work_class);
    try std.testing.expectEqual(@as(u64, 77), reopened.entries.items[0].intent.operator_job_id);
    try std.testing.expectEqual(@as(u64, 1234), reopened.entries.items[0].intent.operator_job_created_at_ms);
    try std.testing.expect(reopened.entries.items[0].intent.previous_pointer_captured);
    try std.testing.expectEqualStrings(
        ".repair-shadow-77/indexes/dense_idx",
        reopened.entries.items[0].intent.previous_active_relative_path.?,
    );
}

test "index repair state rejects non-detected initial intents" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var buf: [std.fs.max_path_bytes]u8 = undefined;
    const root = try std.fmt.bufPrint(&buf, ".zig-cache/tmp/{s}", .{tmp.sub_path});
    const path = try checkpointPathAlloc(alloc, root);
    defer alloc.free(path);

    var state = try loadOrCreate(alloc, path, 2);
    const identity = state.identity;
    state.deinit(alloc);
    var building = try testEntry(alloc, identity, .building);
    defer building.deinit(alloc);
    try std.testing.expectError(error.InvalidIndexRepairTransition, putEntry(alloc, path, identity, null, building));
}

test "index repair state transitions are fenced and remove intent with pin" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var buf: [std.fs.max_path_bytes]u8 = undefined;
    const root = try std.fmt.bufPrint(&buf, ".zig-cache/tmp/{s}", .{tmp.sub_path});
    const path = try checkpointPathAlloc(alloc, root);
    defer alloc.free(path);

    var state = try loadOrCreate(alloc, path, 4);
    const identity = state.identity;
    state.deinit(alloc);
    var detected = try testEntry(alloc, identity, .detected);
    defer detected.deinit(alloc);
    try putEntry(alloc, path, identity, null, detected);

    var preflight = try testEntry(alloc, identity, .preflight);
    defer preflight.deinit(alloc);
    const expected: ExpectedTransition = .{
        .repair_id = 91,
        .revision = 1,
        .phase = .detected,
        .config_hash = 44,
        .root_generation = 4,
        .owner_epoch = 3,
    };
    try putEntry(alloc, path, identity, expected, preflight);
    try std.testing.expectError(error.RepairTransitionConflict, putEntry(alloc, path, identity, expected, preflight));

    var building = try testEntry(alloc, identity, .building);
    defer building.deinit(alloc);
    try putEntry(alloc, path, identity, .{
        .repair_id = 91,
        .revision = 2,
        .phase = .preflight,
        .config_hash = 44,
        .root_generation = 4,
        .owner_epoch = 3,
    }, building);

    var invalid = try testEntry(alloc, identity, .detected);
    defer invalid.deinit(alloc);
    try std.testing.expectError(error.InvalidIndexRepairTransition, putEntry(alloc, path, identity, .{
        .repair_id = 91,
        .revision = 3,
        .phase = .building,
        .config_hash = 44,
        .root_generation = 4,
        .owner_epoch = 3,
    }, invalid));

    try removeEntryAndPin(alloc, path, identity, .{
        .repair_id = 91,
        .revision = 3,
        .phase = .building,
        .config_hash = 44,
        .root_generation = 4,
        .owner_epoch = 3,
    });
    var empty = try load(alloc, path);
    defer empty.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 0), empty.entries.items.len);
    // Removal retains durable ordering even though no intent remains to carry
    // a per-entry revision. This is the tombstone witness used by resident
    // projections to reject a delayed pre-clear upsert.
    try std.testing.expectEqual(@as(u64, 4), empty.control_revision);
}

test "index repair state revision fences same-phase mutations" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var buf: [std.fs.max_path_bytes]u8 = undefined;
    const root = try std.fmt.bufPrint(&buf, ".zig-cache/tmp/{s}", .{tmp.sub_path});
    const path = try checkpointPathAlloc(alloc, root);
    defer alloc.free(path);

    var state = try loadOrCreate(alloc, path, 4);
    const identity = state.identity;
    state.deinit(alloc);
    var initial = try testEntry(alloc, identity, .detected);
    defer initial.deinit(alloc);
    try putEntry(alloc, path, identity, null, initial);

    var first_snapshot = try load(alloc, path);
    defer first_snapshot.deinit(alloc);
    var paused = try first_snapshot.entries.items[0].clone(alloc);
    defer paused.deinit(alloc);
    paused.intent.automation = .paused;
    const expected: ExpectedTransition = .{
        .repair_id = paused.intent.repair_id,
        .revision = paused.intent.revision,
        .phase = paused.intent.phase,
        .config_hash = paused.intent.config_hash,
        .root_generation = paused.intent.root_generation,
        .owner_epoch = paused.intent.owner_epoch,
    };
    try putEntry(alloc, path, identity, expected, paused);

    var stale = try first_snapshot.entries.items[0].clone(alloc);
    defer stale.deinit(alloc);
    stale.intent.target_sequence = 99;
    try std.testing.expectError(error.RepairTransitionConflict, putEntry(alloc, path, identity, expected, stale));

    var current = try load(alloc, path);
    defer current.deinit(alloc);
    try std.testing.expectEqual(Automation.paused, current.entries.items[0].intent.automation);
    try std.testing.expectEqual(@as(u64, 2), current.entries.items[0].intent.revision);
    try std.testing.expectEqual(@as(u64, 2), current.entries.items[0].intent.control_revision);

    var sibling = try testEntry(alloc, identity, .detected);
    defer sibling.deinit(alloc);
    sibling.intent.repair_id = 92;
    sibling.intent.config_hash = 45;
    alloc.free(sibling.intent.index_name);
    sibling.intent.index_name = try alloc.dupe(u8, "dense_sibling");
    try putEntry(alloc, path, identity, null, sibling);

    var with_sibling = try load(alloc, path);
    defer with_sibling.deinit(alloc);
    try std.testing.expectEqual(@as(u64, 3), with_sibling.control_revision);
    const original_i = with_sibling.findIndex("dense_idx").?;
    const sibling_i = with_sibling.findIndex("dense_sibling").?;
    try std.testing.expectEqual(@as(u64, 2), with_sibling.entries.items[original_i].intent.control_revision);
    try std.testing.expectEqual(@as(u64, 3), with_sibling.entries.items[sibling_i].intent.control_revision);
}

test "index repair state root-generation reset atomically rebinds replacement debt" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var buf: [std.fs.max_path_bytes]u8 = undefined;
    const root = try std.fmt.bufPrint(&buf, ".zig-cache/tmp/{s}", .{tmp.sub_path});
    const path = try checkpointPathAlloc(alloc, root);
    defer alloc.free(path);

    var initial = try loadOrCreate(alloc, path, 3);
    const old_identity = initial.identity;
    initial.deinit(alloc);
    var entry = try testEntry(alloc, old_identity, .detected);
    defer entry.deinit(alloc);
    try putEntry(alloc, path, old_identity, null, entry);

    var replacement = try resetForRootGenerationWithIntents(alloc, path, old_identity, 4, &.{entry.intent});
    defer replacement.deinit(alloc);
    try std.testing.expectEqual(@as(u64, 4), replacement.identity.root_generation);
    try std.testing.expect(!replacement.identity.eql(old_identity));
    try std.testing.expectEqual(@as(usize, 1), replacement.entries.items.len);
    try std.testing.expect(replacement.entries.items[0].intent.identity().eql(replacement.identity));
    try std.testing.expectEqualStrings("dense_idx", replacement.entries.items[0].intent.index_name);
    try std.testing.expectError(error.ReplicaIdentityMismatch, resetForRootGeneration(alloc, path, old_identity, 5));
}

test "index repair state rejects escaped candidates and corrupt checkpoints" {
    try std.testing.expectError(error.InvalidRepairCandidatePath, validateCandidateRelativePath("dense_idx", ".repair-shadow-1/../dense_idx"));
    try std.testing.expectError(error.InvalidRepairCandidatePath, validateCandidateRelativePath("dense_idx", "/tmp/.repair-shadow-1/indexes/dense_idx"));
    try validateCandidateRelativePath("dense_idx", ".repair-shadow-1/indexes/dense_idx");

    const alloc = std.testing.allocator;
    const identity = try newReplicaIdentity(alloc, 1);
    var state = State{ .identity = identity };
    defer state.deinit(alloc);
    const raw = try encode(alloc, &state);
    defer alloc.free(raw);
    raw[magic.len] ^= 0xff;
    try std.testing.expectError(error.InvalidIndexRepairState, decode(alloc, raw));
}

test "index repair state text projection upgrade survives durable reopen" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}", .{tmp.sub_path});
    defer a.free(root);
    const path = try checkpointPathAlloc(a, root);
    defer a.free(path);
    var initial = try loadOrCreate(a, path, 8);
    const identity = initial.identity;
    initial.deinit(a);
    var detected = try testEntry(a, identity, .detected);
    defer detected.deinit(a);
    detected.intent.kind = .full_text;
    detected.intent.trigger = .text_projection_upgrade;
    try putEntry(a, path, identity, null, detected);
    var reopened = try loadOrCreate(a, path, 8);
    defer reopened.deinit(a);
    try std.testing.expectEqual(Trigger.text_projection_upgrade, reopened.entries.items[0].intent.trigger);
    try std.testing.expectEqual(types.IndexKind.full_text, reopened.entries.items[0].intent.kind);
}
