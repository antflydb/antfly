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

const std = @import("std");
const Crc32 = @import("antfly_hash").Crc32;
const builtin = @import("builtin");
const platform = @import("antfly_platform");
const Allocator = std.mem.Allocator;
const AtomicU64 = platform.atomic.Value(u64);
const backend_types = @import("../backend_types.zig");
const change_journal_mod = @import("../db/derived/change_journal.zig");
const resource_manager_mod = @import("../resource_manager.zig");
const state_mod = @import("state.zig");
const storage_io = @import("storage_io.zig");

const cipher = @import("wal_cipher.zig");
pub const Protection = cipher.Protection;
pub const Lane = cipher.Lane;
const State = state_mod.State;

const legacy_wal_file_name = "wal.log";
pub const wal_dir_name = "wal";
const wal_index_file_name = "index";
const wal_checkpoint_file_name = "checkpoint.index";
const replay_index_file_name = "replay.index";
const main_replay_segments_file_name = "replay-main.segments";
const replay_segments_file_name = "replay.segments";
const replay_dir_name = "replay";
const default_wal_segment_bytes: u64 = 64 * 1024 * 1024;
const replay_chunk_bytes: usize = 1024 * 1024;
const record_magic: u32 = 0x314c5741; // "AWL1", little-endian.
const record_version: u16 = 1;
const record_header_len: usize = 16;
const entry_header_len: usize = 16;
const replay_record_magic: u32 = 0x31435741; // "AWC1", little-endian.
const replay_record_version: u16 = 1;
const replay_record_header_len: usize = 24;
const control_magic = "AFWALC01";
const control_version: u16 = 1;
const control_header_len: usize = 16;
const control_checksum_len: usize = @sizeOf(u32);
const control_overhead: usize = control_header_len + control_checksum_len;
const control_pair_len: usize = control_overhead + 16;
const control_triple_len: usize = control_overhead + 24;
const committed_segment_entry_len: usize = control_pair_len;

const ControlKind = enum(u8) {
    current_segment = 1,
    checkpoint = 2,
    replay_index = 3,
    main_replay_segment = 4,
    replay_segment = 5,
    protected_current_segment = 6,
    protected_replay_index = 7,
    protected_checkpoint = 8,
};
pub const default_replay_scratch_retained_cap_bytes: usize = replay_chunk_bytes + @max(record_header_len, replay_record_header_len);

fn scratchAllocator(allocator: Allocator) Allocator {
    return if (builtin.link_libc) std.heap.c_allocator else allocator;
}

pub const ReplayEntry = backend_types.ReplayEntry;

pub const AppendOptions = struct {
    protection: ?*const Protection = null,
    segment_bytes: u64 = default_wal_segment_bytes,
    /// Admission has already measured this immutable batch. Encoding still
    /// checks the exact length before touching storage.
    admitted_record_bytes: ?usize = null,
    /// Set when a failed append may have left bytes that could not be cut
    /// back; the caller must repair (`repairSegmentTail`) before appending.
    unrepaired_tail: ?*?TornTail = null,
    /// Set when a failed append is proven to have written nothing.
    proven_unwritten: ?*bool = null,
};

pub const AppendResult = struct {
    bytes: usize = 0,
    segment: u64 = 0,
    segment_became_nonempty: bool = false,
    segment_syncs: u64 = 0,
    index_syncs: u64 = 0,
};

pub const SyncResult = struct {
    segment_syncs: u64 = 0,
    index_syncs: u64 = 0,
};

pub const ReplayStats = struct {
    records: u64 = 0,
    entries: u64 = 0,
    bytes: u64 = 0,
    segments: u64 = 0,
    truncated_tail_bytes: u64 = 0,
    /// The current segment ended in an incomplete or junk record: replay
    /// stopped at this many bytes. A writer must cut the segment back to it
    /// (`repairSegmentTail`) before appending, or later records would follow
    /// bytes that the next recovery stops at, and be lost.
    torn_tail: ?TornTail = null,
};

pub const TornTail = struct {
    segment: u64,
    valid_bytes: u64,
};

pub const ReplayHooks = struct {
    ctx: *anyopaque,
    entry_allocator: ?*const fn (ctx: *anyopaque, default_allocator: Allocator) anyerror!Allocator = null,
    on_applied_entry: ?*const fn (ctx: *anyopaque, segment: u64, entry_bytes: u64) anyerror!void = null,
    on_applied_record: *const fn (ctx: *anyopaque, segment: u64, entries: u64) anyerror!void,
};

pub const RetentionStats = struct {
    segments: u64 = 0,
    bytes: u64 = 0,
    oldest_retained_segment: u64 = 0,
    current_segment: u64 = 0,
    current_segment_bytes: u64 = 0,
    checkpoint_covered_through_segment: u64 = 0,
};

pub const ReplayStreamStats = struct {
    records: u64 = 0,
    bytes: u64 = 0,
    segments: u64 = 0,
    truncated_tail_bytes: u64 = 0,
};

const ReplayFileOptions = struct {
    allow_corrupt_tail: bool = false,
    protection: ?*const Protection = null,
};

pub const ReplayWorkingSetOptions = struct {
    protection: ?*const Protection = null,
    resource_manager: ?*resource_manager_mod.ResourceManager = null,
    tracked_working_set_bytes: ?*u64 = null,
    retained_cap_bytes: usize = default_replay_scratch_retained_cap_bytes,
};

const ReplayWorkingSetTracker = struct {
    manager: ?*resource_manager_mod.ResourceManager,
    tracked: ?*u64,
    local_tracked: u64 = 0,

    fn init(options: ReplayWorkingSetOptions) @This() {
        return .{
            .manager = options.resource_manager,
            .tracked = options.tracked_working_set_bytes,
        };
    }

    fn observe(self: *@This(), next: u64) void {
        const manager = self.manager orelse return;
        const tracked = self.tracked orelse &self.local_tracked;
        manager.observeUsage(.lsm_recovery_working_set, tracked, next);
    }

    fn observePending(self: *@This(), pending: *const std.ArrayListUnmanaged(u8)) void {
        self.observe(@intCast(pending.capacity));
    }

    fn release(self: *@This()) void {
        self.observe(0);
    }
};

const ReplaySegmentEntry = struct {
    segment: u64,
    first_sequence: u64,
};

const ReplayScratch = struct {
    path_buf: std.ArrayListUnmanaged(u8) = .empty,
    pending: std.ArrayListUnmanaged(u8) = .empty,
    cached_root_dir: std.ArrayListUnmanaged(u8) = .empty,
    cached_dedicated_layout_only_valid: bool = false,
    cached_dedicated_layout_only: bool = false,
    cached_replay_index_valid: bool = false,
    cached_replay_index_epoch: u64 = 0,
    cached_replay_index: ReadReplayIndex = .{},

    pub fn deinit(self: *@This(), allocator: Allocator) void {
        const scratch_allocator = scratchAllocator(allocator);
        self.path_buf.deinit(scratch_allocator);
        self.pending.deinit(scratch_allocator);
        self.cached_root_dir.deinit(scratch_allocator);
        self.* = .{};
    }
};

const ThreadReplayScratch = struct {
    in_use: bool = false,
    scratch: ReplayScratch = .{},
};

threadlocal var thread_replay_scratch = ThreadReplayScratch{};
var replay_index_epoch: AtomicU64 = .init(1);

pub const control_files = [_][]const u8{
    wal_index_file_name,
    wal_checkpoint_file_name,
    replay_index_file_name,
    main_replay_segments_file_name,
    replay_segments_file_name,
};

fn emptyForEnrollment(storage: storage_io.Storage, allocator: Allocator, dir: []const u8, resuming: bool) !bool {
    const files = storage.listFileNamesAlloc(allocator, dir) catch |err| switch (err) {
        error.FileNotFound => return true,
        else => return err,
    };
    defer storage_io.Storage.freeFileNames(allocator, files);
    for (files) |name| {
        // A power loss before the first index rename may leave its private
        // atomic-write sibling. Only the matching enrollment can resume.
        const target = storage_io.atomicSiblingTarget(name) orelse return false;
        if (!resuming or !std.mem.eql(u8, target, wal_index_file_name)) return false;
    }
    const directories = try storage.listDirectoryNamesAlloc(allocator, dir);
    defer storage_io.Storage.freeFileNames(allocator, directories);
    return directories.len == 0;
}

/// Admit the current index under the root writer lock before recovery may
/// clean up or replay anything. The protected index survives WAL reset and
/// fences older readers that only understand the fixed-size legacy control.
pub fn admitProtection(storage: storage_io.Storage, allocator: Allocator, root_dir: []const u8, protection: ?*const Protection, create: bool) !void {
    _ = try admitForOpen(storage, allocator, root_dir, protection, if (create) .create else .read);
}

pub const OpenMode = enum {
    read,
    write_existing,
    create,
    /// Check whether creation/enrollment would succeed without creating any
    /// control files. The writer repeats admission under its own root lock.
    check_create,
};

fn publishEmptyManifest(storage: storage_io.Storage, allocator: Allocator, root_dir: []const u8, key: *const Protection) !void {
    const manifest_path = try std.fs.path.join(allocator, &.{ root_dir, "manifest.bin" });
    defer allocator.free(manifest_path);
    const empty = try @import("../lsm/manifest.zig").encodeAlloc(allocator, .{ .next_run_id = 1, .runs = &.{} });
    defer allocator.free(empty);
    const initial = try @import("wal_checkpoint.zig").seal(allocator, key, empty);
    defer allocator.free(initial);
    try replaceFileAtomically(storage, allocator, manifest_path, initial);
}

/// SQL UNLOGGED stores publish authenticated runs at clean shutdown but
/// never create or replay a row journal. Bind that mode to the complete
/// directory marker so a logged writer cannot mount the same live store.
pub fn admitUnlogged(storage: storage_io.Storage, allocator: Allocator, root_dir: []const u8, key: *const Protection, mode: OpenMode) !void {
    if (key.runs == null) return error.LsmProtectionModeMismatch;
    const marker_path = try std.fs.path.join(allocator, &.{ root_dir, "wal.protection" });
    defer allocator.free(marker_path);
    const marker = key.unloggedMarker();
    const legacy = try legacyPathAlloc(allocator, root_dir);
    defer allocator.free(legacy);
    if (storage.fileSize(legacy)) |_| return error.LsmProtectionModeMismatch else |err| if (err != error.FileNotFound) return err;
    const dir = try walDirPathAlloc(allocator, root_dir);
    defer allocator.free(dir);
    if (!try emptyForEnrollment(storage, allocator, dir, false)) return error.LsmProtectionModeMismatch;

    if (storage.fileSize(marker_path)) |size| {
        if (size != marker.len) return error.LsmProtectionModeMismatch;
        var tag: [64]u8 = undefined;
        try storage.readFileRangeInto(allocator, marker_path, 0, &tag);
        return verifyUnloggedMarker(key, tag);
    } else |err| if (err != error.FileNotFound) return err;

    if (mode != .create) return error.LsmWalProtectionMissing;
    // A crash between the two publications leaves a sealed standalone
    // manifest. Authenticate it before resuming, never adopt plaintext.
    if (!try @import("wal_checkpoint.zig").verifyIfPresent(storage, allocator, root_dir, key, true)) {
        const path = try std.fs.path.join(allocator, &.{ root_dir, "manifest.bin" });
        defer allocator.free(path);
        if (storage.fileSize(path)) |_| return error.LsmRunMigrationRequired else |err| if (err != error.FileNotFound) return err;
        const runs = try std.fs.path.join(allocator, &.{ root_dir, "runs" });
        defer allocator.free(runs);
        if (!try emptyForEnrollment(storage, allocator, runs, false)) return error.LsmRunMigrationRequired;
        try publishEmptyManifest(storage, allocator, root_dir, key);
    }
    try replaceFileAtomically(storage, allocator, marker_path, &marker);
}

pub fn verifyUnloggedMarker(key: *const Protection, tag: [64]u8) !void {
    if (key.runs == null) return error.LsmProtectionModeMismatch;
    if (!std.crypto.timing_safe.eql([64]u8, tag, key.unloggedMarker())) return error.AuthenticationFailed;
}

pub fn verifyRunMarker(key: *const Protection, tag: [64]u8) !void {
    if (key.runs == null) return error.LsmProtectionModeMismatch;
    if (!std.crypto.timing_safe.eql([64]u8, tag, key.runMarker())) return error.AuthenticationFailed;
}

pub fn admitForOpen(storage: storage_io.Storage, allocator: Allocator, root_dir: []const u8, protection: ?*const Protection, mode: OpenMode) !enum { journal, standalone } {
    const marker_path = try std.fs.path.join(allocator, &.{ root_dir, "wal.protection" });
    defer allocator.free(marker_path);
    const marker_size: ?u64 = storage.fileSize(marker_path) catch |err| switch (err) {
        error.FileNotFound => null,
        else => return err,
    };
    if (marker_size) |size| {
        const key = protection orelse return error.LsmWalKeyRequired;
        if (key.runs != null) {
            if (size != 64) return error.LsmProtectionModeMismatch;
            var tag: [64]u8 = undefined;
            try storage.readFileRangeInto(allocator, marker_path, 0, &tag);
            try verifyRunMarker(key, tag);
        } else {
            if (size == 64) return error.LsmProtectionModeMismatch;
            if (size != 32) return error.CorruptLsmWalIndex;
            var tag: [32]u8 = undefined;
            try storage.readFileRangeInto(allocator, marker_path, 0, &tag);
            // Segment zero cannot identify a current segment. Its MAC commits
            // this root to the key even if the rotating current index disappears.
            if (!std.crypto.timing_safe.eql([32]u8, tag, key.indexTag(0, 0))) return error.AuthenticationFailed;
        }
    }
    const current = readCurrentSegmentIfPresent(storage, allocator, root_dir) catch |err| switch (err) {
        error.FileNotFound => {
            const restored_cut = try @import("wal_checkpoint.zig").verifyIfPresent(storage, allocator, root_dir, protection, mode != .read);
            const key = protection orelse return .journal;
            if (mode != .create and mode != .check_create and !restored_cut) return error.LsmWalProtectionMissing;
            if (key.runs != null and !restored_cut and marker_size == null) {
                const manifest = try std.fs.path.join(allocator, &.{ root_dir, "manifest.bin" });
                defer allocator.free(manifest);
                if (storage.fileSize(manifest)) |_| return error.LsmRunMigrationRequired else |e| if (e != error.FileNotFound) return e;
                const runs = try std.fs.path.join(allocator, &.{ root_dir, "runs" });
                defer allocator.free(runs);
                if (!try emptyForEnrollment(storage, allocator, runs, false)) return error.LsmRunMigrationRequired;
            }
            if (key.runs != null and marker_size != null and !restored_cut) return error.LsmWalProtectionMissing;
            const legacy = try legacyPathAlloc(allocator, root_dir);
            defer allocator.free(legacy);
            const legacy_size: ?u64 = storage.fileSize(legacy) catch |e| switch (e) {
                error.FileNotFound => null,
                else => return e,
            };
            if (legacy_size != null) return error.LsmWalMigrationRequired;
            const dir = try walDirPathAlloc(allocator, root_dir);
            defer allocator.free(dir);
            if (!try emptyForEnrollment(storage, allocator, dir, marker_size != null))
                return if (marker_size != null) error.LsmWalProtectionMissing else error.LsmWalMigrationRequired;
            if (mode == .read) {
                if (marker_size != null) return error.LsmWalProtectionMissing;
                return .standalone;
            }
            if (mode == .check_create) return if (restored_cut) .standalone else .journal;
            try storage.createDirPath(dir);
            try storage.syncParentAbsolute(dir);
            if (key.runs != null and !restored_cut) {
                // An enrolled directory always has an authoritative manifest,
                // even before its first flush. Publishing the empty cut first
                // also makes an interrupted first enrollment resumable.
                try publishEmptyManifest(storage, allocator, root_dir, key);
            }
            if (marker_size == null) try replaceFileAtomically(storage, allocator, marker_path, if (key.runs != null) &key.runMarker() else &key.indexTag(0, 0));
            try writeBoundCurrentSegment(storage, allocator, root_dir, 1, 0, key);
            return .journal;
        },
        else => return err,
    };
    try current.verify(protection);
    if (current.tag != null and marker_size == null) return error.LsmWalProtectionMissing;
    return .journal;
}

pub fn pathAlloc(allocator: Allocator, root_dir: []const u8) ![]u8 {
    return legacyPathAlloc(allocator, root_dir);
}

pub fn appendState(
    storage: storage_io.Storage,
    allocator: Allocator,
    root_dir: []const u8,
    state: anytype,
    sync: bool,
) !usize {
    return try appendStateWithOptions(storage, allocator, root_dir, state, sync, .{});
}

pub fn appendStateWithOptions(
    storage: storage_io.Storage,
    allocator: Allocator,
    root_dir: []const u8,
    state: anytype,
    sync: bool,
    options: AppendOptions,
) !usize {
    return (try appendStateWithOptionsResult(storage, allocator, root_dir, state, sync, options)).bytes;
}

pub fn appendStateWithOptionsResult(
    storage: storage_io.Storage,
    allocator: Allocator,
    root_dir: []const u8,
    state: anytype,
    sync: bool,
    options: AppendOptions,
) !AppendResult {
    if (state.entryCount() == 0) return .{};

    const protected = options.protection != null;
    const header_size: usize = if (protected) cipher.header_len else record_header_len;
    const overhead: usize = if (protected) cipher.overhead else record_header_len;
    const record_len = options.admitted_record_bytes orelse encodedStateRecordLenWithProtection(state, options.protection);
    if (record_len < overhead + @sizeOf(u32)) return error.BufferTooSmall;
    const payload_len = record_len - overhead;
    if (payload_len > std.math.maxInt(u32)) return error.WalRecordTooLarge;
    const record = try allocator.alloc(u8, record_len);
    defer allocator.free(record);
    const payload = record[header_size..][0..payload_len];
    errdefer if (protected) std.crypto.secureZero(u8, payload);
    try encodePayloadIntoSlice(payload, state);

    const wal_dir = try walDirPathAlloc(allocator, root_dir);
    defer allocator.free(wal_dir);
    try storage.createDirPath(wal_dir);

    const current = try readBoundCurrentSegment(storage, allocator, root_dir, options.protection);
    var segment = current.segment;
    var current_size = current.size;
    var index_syncs: u64 = 0;
    if (!current.index_exists) {
        try admitProtection(storage, allocator, root_dir, options.protection, true);
        // Persist the WAL directory's own namespace entry once during
        // initialization. Segment rotation only needs the already-durable WAL
        // directory and does not add a steady-state parent sync.
        if (options.protection == null) {
            if (sync) try storage.syncParentAbsolute(wal_dir);
            try writeCurrentSegment(storage, allocator, root_dir, segment, current_size);
        }
        index_syncs += 1;
        try writeBoundCheckpointIndex(storage, allocator, root_dir, .{
            .oldest_retained_segment = 1,
            .covered_through_segment = 0,
        }, options.protection);
        index_syncs += 1;
    }
    var segment_path = try segmentPathAlloc(allocator, root_dir, segment);
    var segment_path_owned = true;
    errdefer if (segment_path_owned) allocator.free(segment_path);
    if (current_size > 0 and current_size + record.len > options.segment_bytes) {
        allocator.free(segment_path);
        segment_path_owned = false;
        segment += 1;
        current_size = 0;
        try writeBoundCurrentSegment(storage, allocator, root_dir, segment, current_size, options.protection);
        index_syncs += 1;
        segment_path = try segmentPathAlloc(allocator, root_dir, segment);
        segment_path_owned = true;
    }
    const segment_became_nonempty = current_size == 0;
    if (options.protection) |key| {
        try cipher.seal(key, .{ .lane = .main, .segment = segment, .offset = current_size }, record_magic, 0, record);
    } else {
        std.mem.writeInt(u32, record[0..4], record_magic, .little);
        std.mem.writeInt(u16, record[4..6], record_version, .little);
        std.mem.writeInt(u16, record[6..8], record_header_len, .little);
        std.mem.writeInt(u32, record[8..12], @intCast(payload.len), .little);
        std.mem.writeInt(u32, record[12..16], Crc32.hash(payload), .little);
    }
    appendRecordOnce(storage, allocator, wal_dir, segment_path, record, sync, segment_became_nonempty) catch |err| {
        if (comptime @import("builtin").is_test) if (err == error.TestCrashAfterPartialAppend) return err;
        // The original error is always returned: callers act on its cause
        // (for example cancellation). Only the tail is handled here.
        const size: ?u64 = storage.fileSize(segment_path) catch |size_err| switch (size_err) {
            error.FileNotFound => 0,
            else => null,
        };
        // Proven: the append was refused before writing anything.
        if (size == current_size) {
            if (options.proven_unwritten) |out| out.* = true;
            return err;
        }
        // Bytes may have landed. Cut the segment back before anything else
        // is appended after them; if that fails, the caller repairs before
        // its next append (and recovery repairs after a crash).
        repairFileTail(storage, allocator, segment_path, current_size) catch |repair_err| {
            std.log.warn("lsm wal append failed; tail repair deferred path={s} append_err={s} repair_err={s}", .{ segment_path, @errorName(err), @errorName(repair_err) });
            if (options.unrepaired_tail) |out| out.* = .{ .segment = segment, .valid_bytes = current_size };
        };
        return err;
    };
    allocator.free(segment_path);
    segment_path_owned = false;
    return .{
        .bytes = record.len,
        .segment = segment,
        .segment_became_nonempty = segment_became_nonempty,
        .segment_syncs = @intFromBool(sync),
        .index_syncs = index_syncs,
    };
}

/// Test hook: append only the first `bytes` of the next record, then fail.
/// With `crash`, the failure skips tail repair, as if the process died.
pub const TestAppendFault = struct { bytes: usize, crash: bool = false, err: anyerror = error.InputOutput, fail_repairs: usize = 0 };
pub var test_append_fault: if (@import("builtin").is_test) ?TestAppendFault else void = if (@import("builtin").is_test) null else {};
/// Test hook: fail this many upcoming tail repairs.
pub var test_fail_repairs: if (@import("builtin").is_test) usize else void = if (@import("builtin").is_test) 0 else {};

fn appendRecordOnce(storage: storage_io.Storage, allocator: Allocator, wal_dir: []const u8, segment_path: []const u8, record: []const u8, sync: bool, segment_became_nonempty: bool) !void {
    if (comptime @import("builtin").is_test) if (test_append_fault) |fault| {
        test_append_fault = null;
        test_fail_repairs = fault.fail_repairs;
        if (fault.bytes != 0) try storage.appendFileAbsolute(allocator, segment_path, record[0..@min(fault.bytes, record.len)], true);
        return if (fault.crash) error.TestCrashAfterPartialAppend else fault.err;
    };
    storage.appendFileAbsolute(allocator, segment_path, record, sync) catch |err| switch (err) {
        error.FileNotFound => {
            try storage.createDirPath(wal_dir);
            try storage.appendFileAbsolute(allocator, segment_path, record, sync);
        },
        else => return err,
    };
    // fsync(file) does not make a newly-created directory entry durable on
    // POSIX filesystems. Pay the parent-directory boundary only for the first
    // record in a segment; steady-state appends remain one file sync.
    if (sync and segment_became_nonempty) try storage.syncParentAbsolute(segment_path);
}

pub fn encodedStateRecordLen(state: anytype) usize {
    return encodedStateRecordLenWithProtection(state, null);
}

pub fn encodedStateRecordLenWithProtection(state: anytype, protection: ?*const Protection) usize {
    return (if (protection != null) @as(usize, cipher.overhead) else record_header_len) + encodedPayloadLen(state);
}

pub fn currentSegment(storage: storage_io.Storage, allocator: Allocator, root_dir: []const u8) !u64 {
    return (try readCurrentSegment(storage, allocator, root_dir)).segment;
}

pub fn syncCurrentState(storage: storage_io.Storage, allocator: Allocator, root_dir: []const u8) !SyncResult {
    return syncCurrentStateWithProtection(storage, allocator, root_dir, null);
}

pub fn syncCurrentStateWithProtection(storage: storage_io.Storage, allocator: Allocator, root_dir: []const u8, protection: ?*const Protection) !SyncResult {
    const current = readVerifiedCurrentIfPresent(storage, allocator, root_dir, protection) catch |err| switch (err) {
        error.FileNotFound => return .{},
        else => return err,
    };
    const temp_allocator = allocator;
    const segment_path = try segmentPathAlloc(temp_allocator, root_dir, current.segment);
    defer temp_allocator.free(segment_path);
    try storage.appendFileAbsolute(allocator, segment_path, "", true);

    const index_path = try indexPathAlloc(temp_allocator, root_dir);
    defer temp_allocator.free(index_path);
    try storage.appendFileAbsolute(allocator, index_path, "", true);
    return .{ .segment_syncs = 1, .index_syncs = 1 };
}

pub fn replayIntoMutable(
    storage: storage_io.Storage,
    allocator: Allocator,
    root_dir: []const u8,
    mutable: anytype,
) !ReplayStats {
    return try replayIntoMutableWithHooks(storage, allocator, root_dir, mutable, null);
}

pub fn replayIntoMutableWithHooks(
    storage: storage_io.Storage,
    allocator: Allocator,
    root_dir: []const u8,
    mutable: anytype,
    hooks: ?ReplayHooks,
) !ReplayStats {
    return try replayIntoMutableWithHooksAndOptions(storage, allocator, root_dir, mutable, hooks, .{});
}

pub fn replayIntoMutableWithHooksAndOptions(
    storage: storage_io.Storage,
    allocator: Allocator,
    root_dir: []const u8,
    mutable: anytype,
    hooks: ?ReplayHooks,
    options: ReplayWorkingSetOptions,
) !ReplayStats {
    try admitProtection(storage, allocator, root_dir, options.protection, false);
    var stats = ReplayStats{};
    var working_set = ReplayWorkingSetTracker.init(options);
    defer working_set.release();
    const retained_cap_bytes = normalizedReplayPendingRetainedCap(options.retained_cap_bytes);
    const legacy_path = try legacyPathAlloc(allocator, root_dir);
    defer allocator.free(legacy_path);
    try replayFileStreaming(storage, allocator, legacy_path, 0, mutable, &stats, hooks, .{ .protection = options.protection }, &working_set, retained_cap_bytes);

    const current_segment = (readVerifiedCurrentIfPresent(storage, allocator, root_dir, options.protection) catch |err| switch (err) {
        error.FileNotFound => return stats,
        else => return err,
    }).segment;
    const checkpoint = try readBoundCheckpointIndex(storage, allocator, root_dir, options.protection);
    if (options.protection != null and checkpoint.oldest_retained_segment > current_segment) return error.CorruptLsmWalIndex;
    var segment: u64 = checkpoint.oldest_retained_segment;
    while (segment <= current_segment) : (segment += 1) {
        const segment_path = try segmentPathAlloc(allocator, root_dir, segment);
        errdefer allocator.free(segment_path);
        try replayFileStreaming(storage, allocator, segment_path, segment, mutable, &stats, hooks, .{
            .allow_corrupt_tail = segment == current_segment,
            .protection = options.protection,
        }, &working_set, retained_cap_bytes);
        allocator.free(segment_path);
    }

    return stats;
}

fn normalizedReplayPendingRetainedCap(retained_cap_bytes: usize) usize {
    const min_retained = replay_chunk_bytes + @max(record_header_len, replay_record_header_len);
    return @max(retained_cap_bytes, min_retained);
}

pub fn reset(storage: storage_io.Storage, allocator: Allocator, root_dir: []const u8) !void {
    return resetWithProtection(storage, allocator, root_dir, null);
}

pub fn resetWithProtection(storage: storage_io.Storage, allocator: Allocator, root_dir: []const u8, protection: ?*const Protection) !void {
    try admitProtection(storage, allocator, root_dir, protection, true);
    const wal_dir = try walDirPathAlloc(allocator, root_dir);
    defer allocator.free(wal_dir);
    try storage.createDirPath(wal_dir);
    try storage.syncParentAbsolute(wal_dir);

    const current_segment = (readVerifiedCurrentIfPresent(storage, allocator, root_dir, protection) catch |err| switch (err) {
        error.FileNotFound => CurrentSegment{ .segment = 1, .size = 0, .index_exists = false },
        else => return err,
    }).segment;
    try writeBoundCurrentSegment(storage, allocator, root_dir, 1, 0, protection);
    try writeBoundCheckpointIndex(storage, allocator, root_dir, .{
        .oldest_retained_segment = 1,
        .covered_through_segment = 0,
    }, protection);
    const first_segment = try segmentPathAlloc(allocator, root_dir, 1);
    defer allocator.free(first_segment);
    try storage.writeFileAbsolute(first_segment, "");
    try writeBoundReplayIndex(storage, allocator, root_dir, .{
        .current_segment = 1,
        .next_sequence = 1,
        .truncated_through = 0,
    }, protection);
    if (protection == null) {
        const replay_segments_path = try replaySegmentsPathAlloc(allocator, root_dir);
        defer allocator.free(replay_segments_path);
        try replaceFileAtomically(storage, allocator, replay_segments_path, "");
    }

    var segment: u64 = 2;
    while (segment <= current_segment) : (segment += 1) {
        const segment_path = try segmentPathAlloc(allocator, root_dir, segment);
        errdefer allocator.free(segment_path);
        storage.deleteFileAbsolute(segment_path) catch |err| switch (err) {
            error.FileNotFound => {},
            else => return err,
        };
        allocator.free(segment_path);
    }

    const legacy_path = try legacyPathAlloc(allocator, root_dir);
    defer allocator.free(legacy_path);
    storage.deleteFileAbsolute(legacy_path) catch |err| switch (err) {
        error.FileNotFound => {},
        else => return err,
    };
}

pub fn snapshotRetention(
    storage: storage_io.Storage,
    allocator: Allocator,
    root_dir: []const u8,
) !RetentionStats {
    return snapshotRetentionWithProtection(storage, allocator, root_dir, null);
}

pub fn snapshotRetentionWithProtection(storage: storage_io.Storage, allocator: Allocator, root_dir: []const u8, protection: ?*const Protection) !RetentionStats {
    var stats = RetentionStats{};

    const legacy_path = try legacyPathAlloc(allocator, root_dir);
    defer allocator.free(legacy_path);
    const legacy_size = storage.fileSize(legacy_path) catch |err| switch (err) {
        error.FileNotFound => 0,
        else => return err,
    };
    if (legacy_size > 0) {
        stats.segments += 1;
        stats.bytes += legacy_size;
    }

    const current_segment = (readVerifiedCurrentIfPresent(storage, allocator, root_dir, protection) catch |err| switch (err) {
        error.FileNotFound => return stats,
        else => return err,
    }).segment;
    const checkpoint = try readBoundCheckpointIndex(storage, allocator, root_dir, protection);
    if (protection != null and checkpoint.oldest_retained_segment > current_segment) return error.CorruptLsmWalIndex;
    stats.oldest_retained_segment = checkpoint.oldest_retained_segment;
    stats.checkpoint_covered_through_segment = checkpoint.covered_through_segment;
    stats.current_segment = current_segment;

    var segment: u64 = checkpoint.oldest_retained_segment;
    while (segment <= current_segment) : (segment += 1) {
        const segment_path = try segmentPathAlloc(allocator, root_dir, segment);
        const size = storage.fileSize(segment_path) catch |err| switch (err) {
            error.FileNotFound => {
                allocator.free(segment_path);
                continue;
            },
            else => return err,
        };
        allocator.free(segment_path);
        if (size == 0) continue;
        if (segment == current_segment) stats.current_segment_bytes = size;
        stats.segments += 1;
        stats.bytes += size;
    }

    return stats;
}

pub fn snapshotReplayRetention(
    storage: storage_io.Storage,
    allocator: Allocator,
    root_dir: []const u8,
) !RetentionStats {
    return snapshotReplayRetentionWithProtection(storage, allocator, root_dir, null);
}

pub fn snapshotReplayRetentionWithProtection(storage: storage_io.Storage, allocator: Allocator, root_dir: []const u8, protection: ?*const Protection) !RetentionStats {
    var stats = RetentionStats{};
    const index = try readReplayIndex(storage, allocator, root_dir);
    try verifyReplayIndex(storage, allocator, root_dir, index, protection);
    if (!index.exists) return stats;

    stats.current_segment = index.current_segment;
    var segment: u64 = 1;
    while (segment <= index.current_segment) : (segment += 1) {
        const segment_path = try replaySegmentPathAlloc(allocator, root_dir, segment);
        const size = storage.fileSize(segment_path) catch |err| switch (err) {
            error.FileNotFound => {
                allocator.free(segment_path);
                continue;
            },
            else => return err,
        };
        allocator.free(segment_path);
        if (size == 0) continue;
        if (segment == index.current_segment) stats.current_segment_bytes = size;
        if (stats.oldest_retained_segment == 0) stats.oldest_retained_segment = segment;
        stats.segments += 1;
        stats.bytes += size;
    }

    return stats;
}

pub fn retireCoveredSegments(
    storage: storage_io.Storage,
    allocator: Allocator,
    root_dir: []const u8,
    covered_through_segment: u64,
) !void {
    return retireCoveredSegmentsWithProtection(storage, allocator, root_dir, covered_through_segment, null);
}

pub fn retireCoveredSegmentsWithProtection(storage: storage_io.Storage, allocator: Allocator, root_dir: []const u8, covered_through_segment: u64, protection: ?*const Protection) !void {
    if (covered_through_segment == 0) return;
    const current = readVerifiedCurrentIfPresent(storage, allocator, root_dir, protection) catch |err| switch (err) {
        error.FileNotFound => return,
        else => return err,
    };
    const current_segment = current.segment;
    if (current_segment <= 1) return;
    const checkpoint = try readBoundCheckpointIndex(storage, allocator, root_dir, protection);
    const max_covered = @min(covered_through_segment, current_segment - 1);
    if (max_covered < checkpoint.oldest_retained_segment) return;

    var segment = checkpoint.oldest_retained_segment;
    while (segment <= max_covered) : (segment += 1) {
        const segment_path = try segmentPathAlloc(allocator, root_dir, segment);
        errdefer allocator.free(segment_path);
        storage.deleteFileAbsolute(segment_path) catch |err| switch (err) {
            error.FileNotFound => {},
            else => return err,
        };
        allocator.free(segment_path);
    }

    try writeBoundCheckpointIndex(storage, allocator, root_dir, .{
        .oldest_retained_segment = max_covered + 1,
        .covered_through_segment = max_covered,
    }, protection);
}

const ReplayIndex = struct {
    committed_bytes: u64 = 0,
    current_segment: u64,
    next_sequence: u64,
    truncated_through: u64,
};

pub fn appendReplay(
    storage: storage_io.Storage,
    allocator: Allocator,
    root_dir: []const u8,
    sequence: u64,
    payload: []const u8,
    sync: bool,
    options: AppendOptions,
) !usize {
    if (payload.len == 0) return 0;

    if (payload.len > std.math.maxInt(u32)) return error.Overflow;
    const protected = options.protection != null;
    const overhead: usize = if (protected) cipher.overhead else replay_record_header_len;
    const record = try allocator.alloc(u8, try std.math.add(usize, overhead, payload.len));
    defer allocator.free(record);

    try admitProtection(storage, allocator, root_dir, options.protection, true);
    const wal_dir = try walDirPathAlloc(allocator, root_dir);
    defer allocator.free(wal_dir);
    try storage.createDirPath(wal_dir);
    const replay_dir = try replayDirPathAlloc(allocator, root_dir);
    defer allocator.free(replay_dir);
    try storage.createDirPath(replay_dir);

    const index = try readReplayIndex(storage, allocator, root_dir);
    try verifyReplayIndex(storage, allocator, root_dir, index, options.protection);
    if (options.protection != null and (sequence != index.next_sequence or sequence == std.math.maxInt(u64))) return error.InvalidLsmWalSequence;
    if (!index.exists) {
        // The replay segment is nested two directory levels below the root.
        // Make both ancestors durable before publishing an index that can
        // expose replay data after a crash.
        if (sync) {
            try storage.syncParentAbsolute(wal_dir);
            try storage.syncParentAbsolute(replay_dir);
        }
        try writeBoundReplayIndex(storage, allocator, root_dir, .{
            .current_segment = 1,
            .next_sequence = index.next_sequence,
            .truncated_through = index.truncated_through,
        }, options.protection);
    }
    if (options.protection == null and index.next_sequence == 1) {
        try writeDedicatedReplayMarker(storage, allocator, root_dir);
    }

    var segment = if (index.exists) index.current_segment else 1;
    var segment_path = try replaySegmentPathAlloc(allocator, root_dir, segment);
    var segment_path_owned = true;
    defer if (segment_path_owned) allocator.free(segment_path);
    var current_size = storage.fileSize(segment_path) catch |err| switch (err) {
        error.FileNotFound => 0,
        else => return err,
    };
    if (index.committed_bytes) |end| {
        if (current_size < end) return error.CorruptLsmWal;
        if (current_size > end) try repairFileTail(storage, allocator, segment_path, end);
        current_size = end;
    }
    var segment_became_nonempty = current_size == 0;
    if (current_size > 0 and current_size + record.len > options.segment_bytes) {
        segment += 1;
        allocator.free(segment_path);
        segment_path_owned = false;
        segment_path = try replaySegmentPathAlloc(allocator, root_dir, segment);
        segment_path_owned = true;
        // An interrupted rotation can leave a file in the next slot before
        // the replay index commits. A retry starts this unpublished slot at zero.
        if (options.protection != null) try repairFileTail(storage, allocator, segment_path, 0);
        segment_became_nonempty = true;
    }

    if (options.protection) |key| {
        const data = record[cipher.header_len..][0..payload.len];
        @memcpy(data, payload);
        errdefer std.crypto.secureZero(u8, data);
        try cipher.seal(key, .{ .lane = .changefeed, .segment = segment, .offset = if (segment_became_nonempty) 0 else current_size }, replay_record_magic, sequence, record);
    } else {
        std.mem.writeInt(u32, record[0..4], replay_record_magic, .little);
        std.mem.writeInt(u16, record[4..6], replay_record_version, .little);
        std.mem.writeInt(u16, record[6..8], replay_record_header_len, .little);
        std.mem.writeInt(u64, record[8..16], sequence, .little);
        std.mem.writeInt(u32, record[16..20], @intCast(payload.len), .little);
        std.mem.writeInt(u32, record[20..24], Crc32.hash(payload), .little);
        @memcpy(record[replay_record_header_len..], payload);
    }
    if (options.protection == null) try appendReplaySegmentEntryIfNeeded(storage, allocator, root_dir, segment, sequence, true);
    try storage.appendFileAbsolute(allocator, segment_path, record, sync);
    if (sync and segment_became_nonempty) try storage.syncParentAbsolute(segment_path);
    try writeBoundReplayIndex(storage, allocator, root_dir, .{
        .current_segment = segment,
        .next_sequence = sequence + 1,
        .committed_bytes = (if (segment_became_nonempty) @as(u64, 0) else current_size) + record.len,
        .truncated_through = index.truncated_through,
    }, options.protection);
    return record.len;
}

pub fn nextReplaySequence(
    storage: storage_io.Storage,
    allocator: Allocator,
    root_dir: []const u8,
    fallback_next: u64,
) u64 {
    const index = readReplayIndex(storage, allocator, root_dir) catch return fallback_next;
    verifyReplayIndex(storage, allocator, root_dir, index, null) catch return fallback_next;
    return if (index.exists) index.next_sequence else fallback_next;
}

pub fn lastReplaySequence(
    storage: storage_io.Storage,
    allocator: Allocator,
    root_dir: []const u8,
    fallback_last: u64,
) u64 {
    const next = nextReplaySequence(storage, allocator, root_dir, fallback_last + 1);
    return if (next <= 1) 0 else next - 1;
}

pub fn truncateReplayUpTo(
    storage: storage_io.Storage,
    allocator: Allocator,
    root_dir: []const u8,
    up_to_sequence: u64,
) !void {
    return truncateReplayUpToWithProtection(storage, allocator, root_dir, up_to_sequence, null);
}

pub fn truncateReplayUpToWithProtection(storage: storage_io.Storage, allocator: Allocator, root_dir: []const u8, up_to_sequence: u64, protection: ?*const Protection) !void {
    if (up_to_sequence == 0) return;
    try admitProtection(storage, allocator, root_dir, protection, false);
    const index = try readReplayIndex(storage, allocator, root_dir);
    try verifyReplayIndex(storage, allocator, root_dir, index, protection);
    if (!index.exists) return;
    if (protection != null and up_to_sequence >= index.next_sequence) return error.InvalidLsmWalSequence;
    if (up_to_sequence <= index.truncated_through) return;
    try writeBoundReplayIndex(storage, allocator, root_dir, .{
        .current_segment = index.current_segment,
        .next_sequence = index.next_sequence,
        .truncated_through = up_to_sequence,
        .committed_bytes = index.committed_bytes orelse 0,
    }, protection);
}

pub fn iterateReplayFrom(
    storage: storage_io.Storage,
    allocator: Allocator,
    root_dir: []const u8,
    from_sequence: u64,
) ![]ReplayEntry {
    var results = std.ArrayListUnmanaged(ReplayEntry).empty;
    errdefer {
        for (results.items) |*entry| entry.deinit(allocator);
        results.deinit(allocator);
    }
    const Collector = struct {
        allocator: Allocator,
        out: *std.ArrayListUnmanaged(ReplayEntry),

        fn append(self: *@This(), sequence: u64, payload: []const u8) !void {
            try self.out.append(self.allocator, .{
                .sequence = sequence,
                .payload = try self.allocator.dupe(u8, payload),
            });
        }
    };
    var collector = Collector{
        .allocator = allocator,
        .out = &results,
    };
    try forEachReplayFrom(storage, allocator, root_dir, from_sequence, &collector, Collector.append);
    return try results.toOwnedSlice(allocator);
}

pub fn forEachReplayFrom(
    storage: storage_io.Storage,
    allocator: Allocator,
    root_dir: []const u8,
    from_sequence: u64,
    ctx: anytype,
    comptime callback: fn (@TypeOf(ctx), u64, []const u8) anyerror!void,
) !void {
    try forEachReplayFromMatchingHintMask(storage, allocator, root_dir, from_sequence, 0, ctx, callback);
}

pub fn forEachReplayFromMatchingHintMask(
    storage: storage_io.Storage,
    allocator: Allocator,
    root_dir: []const u8,
    from_sequence: u64,
    required_hint_mask: u8,
    ctx: anytype,
    comptime callback: fn (@TypeOf(ctx), u64, []const u8) anyerror!void,
) !void {
    return forEachReplayWithProtection(storage, allocator, root_dir, from_sequence, required_hint_mask, null, ctx, callback);
}

pub fn forEachReplayWithProtection(
    storage: storage_io.Storage,
    allocator: Allocator,
    root_dir: []const u8,
    from_sequence: u64,
    required_hint_mask: u8,
    protection: ?*const Protection,
    ctx: anytype,
    comptime callback: fn (@TypeOf(ctx), u64, []const u8) anyerror!void,
) !void {
    try admitProtection(storage, allocator, root_dir, protection, false);
    var stats = ReplayStreamStats{};
    if (builtin.link_libc and !thread_replay_scratch.in_use) {
        thread_replay_scratch.in_use = true;
        defer thread_replay_scratch.in_use = false;
        try iterateReplayStreaming(
            storage,
            allocator,
            root_dir,
            from_sequence,
            required_hint_mask,
            &thread_replay_scratch.scratch,
            protection,
            ctx,
            callback,
            &stats,
        );
        return;
    }

    var scratch = ReplayScratch{};
    defer scratch.deinit(allocator);
    try iterateReplayStreaming(storage, allocator, root_dir, from_sequence, required_hint_mask, &scratch, protection, ctx, callback, &stats);
}

fn iterateReplayStreaming(
    storage: storage_io.Storage,
    allocator: Allocator,
    root_dir: []const u8,
    from_sequence: u64,
    required_hint_mask: u8,
    scratch: *ReplayScratch,
    protection: ?*const Protection,
    ctx: anytype,
    comptime callback: fn (@TypeOf(ctx), u64, []const u8) anyerror!void,
    stats: *ReplayStreamStats,
) !void {
    const index = try readReplayIndexCached(storage, allocator, root_dir, scratch, protection != null);
    try verifyReplayIndex(storage, allocator, root_dir, index, protection);
    if (!index.exists) return;

    const effective_from = @max(from_sequence, index.truncated_through + 1);
    const scratch_allocator = scratchAllocator(allocator);
    scratch.path_buf.clearRetainingCapacity();
    scratch.pending.clearRetainingCapacity();
    const max_path_len =
        root_dir.len +
        1 +
        wal_dir_name.len +
        1 +
        replay_dir_name.len +
        1 +
        "00000000000000000000.log".len;
    try scratch.path_buf.ensureTotalCapacityPrecise(scratch_allocator, max_path_len);
    try scratch.pending.ensureTotalCapacityPrecise(scratch_allocator, default_replay_scratch_retained_cap_bytes);

    // Only released plaintext stores can contain a mixed changefeed. Protected
    // streams always use the dedicated lane and never consult plaintext hints.
    if (protection == null and !(try replayScratchDedicatedLayoutOnly(scratch, storage, allocator, root_dir))) {
        const main_wal_start_segment = try replayMainWalStartSegment(storage, allocator, root_dir, effective_from);
        const current_segment = (readVerifiedCurrentIfPresent(storage, allocator, root_dir, protection) catch |err| switch (err) {
            error.FileNotFound => CurrentSegment{ .segment = 0, .size = 0, .index_exists = false },
            else => return err,
        }).segment;
        if (main_wal_start_segment <= current_segment) {
            const main_prefix_len = try appendWalSegmentPathPrefix(&scratch.path_buf, scratch_allocator, root_dir);
            var segment = main_wal_start_segment;
            while (segment <= current_segment) : (segment += 1) {
                const segment_path = try appendSegmentPathSuffix(&scratch.path_buf, scratch_allocator, main_prefix_len, segment);
                try replayRecordsFromMainWal(storage, allocator, &scratch.pending, segment_path, segment, segment == current_segment, protection, effective_from, required_hint_mask, ctx, callback, stats);
            }
        }
    }

    const replay_prefix_len = try appendReplaySegmentPathPrefix(&scratch.path_buf, scratch_allocator, root_dir);
    var cursor = ReplayCursor{ .next = @min(effective_from, index.next_sequence), .limit = index.next_sequence };
    var segment = if (protection) |key|
        try protectedReplayStart(storage, scratch_allocator, &scratch.path_buf, replay_prefix_len, key, index, effective_from)
    else
        try replayStartSegment(storage, allocator, root_dir, effective_from);
    while (segment <= index.current_segment) : (segment += 1) {
        const segment_path = try appendSegmentPathSuffix(&scratch.path_buf, scratch_allocator, replay_prefix_len, segment);
        try replayFile(storage, allocator, &scratch.pending, segment_path, segment, segment == index.current_segment, if (segment == index.current_segment) index.committed_bytes else null, protection, if (protection != null) &cursor else null, effective_from, required_hint_mask, ctx, callback, stats);
    }
    if (protection != null and cursor.next != cursor.limit) return error.CorruptLsmWal;
}

const ReplayCursor = struct {
    next: u64,
    limit: u64,
};

/// Seek by the authenticated first sequence of each segment. Sealed segment
/// numbers are contiguous, and logical truncation keeps the files in place.
/// No auxiliary sequence list or allocation proportional to WAL size is needed.
fn protectedReplayStart(storage: storage_io.Storage, allocator: Allocator, path: *std.ArrayListUnmanaged(u8), prefix_len: usize, key: *const Protection, index: ReadReplayIndex, from: u64) !u64 {
    if (from <= 1) return 1;
    var lo: u64 = 1;
    var hi = index.current_segment;
    while (lo < hi) {
        const mid = hi - (hi - lo) / 2;
        const file = try appendSegmentPathSuffix(path, allocator, prefix_len, mid);
        var bytes: [cipher.header_len]u8 = undefined;
        storage.readFileRangeInto(allocator, file, 0, &bytes) catch |err| switch (err) {
            error.FileNotFound, error.EndOfStream => return error.CorruptLsmWal,
            else => return err,
        };
        if (std.mem.readInt(u32, bytes[0..4], .little) != replay_record_magic) return error.CorruptLsmWal;
        var header = (try cipher.openHeader(key, .{ .lane = .changefeed, .segment = mid, .offset = 0 }, &bytes)) orelse return error.CorruptLsmWal;
        defer header.deinit();
        if (header.sequence < mid or header.sequence >= index.next_sequence) return error.CorruptLsmWal;
        if (header.sequence <= from) lo = mid else hi = mid - 1;
    }
    return lo;
}

fn readReplayIndexCached(
    storage: storage_io.Storage,
    allocator: Allocator,
    root_dir: []const u8,
    scratch: *ReplayScratch,
    refresh: bool,
) !ReadReplayIndex {
    const epoch = replay_index_epoch.load(.monotonic);
    if (!refresh and scratch.cached_replay_index_valid and
        scratch.cached_replay_index_epoch == epoch and
        std.mem.eql(u8, scratch.cached_root_dir.items, root_dir))
    {
        return scratch.cached_replay_index;
    }

    scratch.cached_dedicated_layout_only_valid = false;
    const index = try readReplayIndex(storage, allocator, root_dir);
    const scratch_allocator = scratchAllocator(allocator);
    if (!std.mem.eql(u8, scratch.cached_root_dir.items, root_dir)) {
        scratch.cached_root_dir.clearRetainingCapacity();
        try scratch.cached_root_dir.appendSlice(scratch_allocator, root_dir);
    }
    scratch.cached_replay_index = index;
    scratch.cached_replay_index_epoch = epoch;
    scratch.cached_replay_index_valid = true;
    return index;
}

fn replayScratchDedicatedLayoutOnly(
    scratch: *ReplayScratch,
    storage: storage_io.Storage,
    allocator: Allocator,
    root_dir: []const u8,
) !bool {
    if (scratch.cached_dedicated_layout_only_valid and std.mem.eql(u8, scratch.cached_root_dir.items, root_dir)) {
        return scratch.cached_dedicated_layout_only;
    }

    const scratch_allocator = scratchAllocator(allocator);
    scratch.cached_root_dir.clearRetainingCapacity();
    try scratch.cached_root_dir.appendSlice(scratch_allocator, root_dir);

    const segments_path = try mainReplaySegmentsPathAlloc(scratch_allocator, root_dir);
    defer scratch_allocator.free(segments_path);
    const size = storage.fileSize(segments_path) catch |err| switch (err) {
        error.FileNotFound => {
            scratch.cached_dedicated_layout_only = false;
            scratch.cached_dedicated_layout_only_valid = true;
            return false;
        },
        else => return err,
    };

    scratch.cached_dedicated_layout_only = size == 0;
    scratch.cached_dedicated_layout_only_valid = true;
    return scratch.cached_dedicated_layout_only;
}

fn replayRecordsFromMainWal(
    storage: storage_io.Storage,
    allocator: Allocator,
    pending: *std.ArrayListUnmanaged(u8),
    wal_path: []const u8,
    segment: u64,
    active: bool,
    protection: ?*const Protection,
    from_sequence: u64,
    required_hint_mask: u8,
    ctx: anytype,
    comptime callback: fn (@TypeOf(ctx), u64, []const u8) anyerror!void,
    stats: *ReplayStreamStats,
) !void {
    const chunk_allocator = scratchAllocator(allocator);
    const file_size = storage.fileSize(wal_path) catch |err| switch (err) {
        error.FileNotFound => return,
        else => return err,
    };
    if (file_size == 0) return;
    stats.segments += 1;
    stats.bytes += file_size;
    pending.clearRetainingCapacity();

    var offset: u64 = 0;
    while (offset < file_size) {
        const len: usize = @intCast(@min(@as(u64, replay_chunk_bytes), file_size - offset));
        const start = pending.items.len;
        try pending.ensureUnusedCapacity(chunk_allocator, len);
        pending.items.len += len;
        errdefer pending.items.len = start;
        try storage.readFileRangeInto(chunk_allocator, wal_path, offset, pending.items[start..][0..len]);
        offset += len;
        consumeReplayRecordsFromMixedWal(allocator, pending, protection, .{ .lane = .main, .segment = segment, .offset = offset - pending.items.len }, from_sequence, required_hint_mask, ctx, callback, stats) catch |err| switch (err) {
            error.CorruptLsmWal => {
                std.log.warn("lsm replay corrupt path={s} source=main_wal offset={} pending_len={}", .{
                    wal_path,
                    offset,
                    pending.items.len,
                });
                return err;
            },
            else => return err,
        };
        releaseOversizedReplayPendingBuffer(chunk_allocator, pending, default_replay_scratch_retained_cap_bytes);
    }
    if (protection != null and !active and pending.items.len != 0) return error.CorruptLsmWal;
    if (pending.items.len > 0) stats.truncated_tail_bytes += @intCast(pending.items.len);
}

fn replayFile(
    storage: storage_io.Storage,
    allocator: Allocator,
    pending: *std.ArrayListUnmanaged(u8),
    wal_path: []const u8,
    segment: u64,
    active: bool,
    committed_end: ?u64,
    protection: ?*const Protection,
    cursor: ?*ReplayCursor,
    from_sequence: u64,
    required_hint_mask: u8,
    ctx: anytype,
    comptime callback: fn (@TypeOf(ctx), u64, []const u8) anyerror!void,
    stats: *ReplayStreamStats,
) !void {
    const chunk_allocator = scratchAllocator(allocator);
    pending.clearRetainingCapacity();

    var offset: u64 = 0;
    var saw_bytes = false;
    while (true) {
        const want: usize = if (committed_end) |end| @intCast(@min(replay_chunk_bytes, end - offset)) else replay_chunk_bytes;
        if (want == 0) break;
        const start = pending.items.len;
        try pending.ensureUnusedCapacity(chunk_allocator, want);
        pending.items.len += want;
        errdefer pending.items.len = start;
        const read_len = storage.readFileRangeAtMostInto(
            chunk_allocator,
            wal_path,
            offset,
            pending.items[start..][0..want],
        ) catch |err| switch (err) {
            error.FileNotFound => {
                if (protection != null) return error.CorruptLsmWal;
                pending.items.len = start;
                return;
            },
            else => return err,
        };
        if (committed_end != null and read_len != want) return error.CorruptLsmWal;
        pending.items.len = start + read_len;
        if (read_len == 0) break;
        saw_bytes = true;
        stats.bytes += read_len;
        offset += read_len;
        consumeCompleteReplayRecords(allocator, pending, protection, cursor, .{ .lane = .changefeed, .segment = segment, .offset = offset - pending.items.len }, from_sequence, required_hint_mask, ctx, callback, stats) catch |err| switch (err) {
            error.TruncatedLsmWalSparseHole => {
                const retained_bytes: u64 = offset - pending.items.len;
                repairTruncatedReplayFile(storage, allocator, wal_path, retained_bytes) catch |repair_err| {
                    std.log.warn("lsm replay zero-hole repair failed path={s} retained_bytes={} err={s}", .{
                        wal_path,
                        retained_bytes,
                        @errorName(repair_err),
                    });
                };
                std.log.warn("lsm replay truncated zero hole path={s} source=dedicated_replay offset={} pending_len={}", .{
                    wal_path,
                    offset,
                    pending.items.len,
                });
                stats.truncated_tail_bytes += @intCast(pending.items.len);
                pending.clearRetainingCapacity();
                releaseOversizedReplayPendingBuffer(chunk_allocator, pending, default_replay_scratch_retained_cap_bytes);
                break;
            },
            error.CorruptLsmWal => {
                std.log.warn("lsm replay corrupt path={s} source=dedicated_replay offset={} pending_len={}", .{
                    wal_path,
                    offset,
                    pending.items.len,
                });
                return err;
            },
            else => return err,
        };
        releaseOversizedReplayPendingBuffer(chunk_allocator, pending, default_replay_scratch_retained_cap_bytes);
        if (read_len < replay_chunk_bytes) break;
    }
    if (saw_bytes) stats.segments += 1;
    if (protection != null and (!active or committed_end != null) and pending.items.len != 0) return error.CorruptLsmWal;
    if (pending.items.len > 0) stats.truncated_tail_bytes += @intCast(pending.items.len);
}

fn releaseOversizedReplayPendingBuffer(allocator: Allocator, pending: *std.ArrayListUnmanaged(u8), retained_cap_bytes: usize) void {
    const retained_cap = normalizedReplayPendingRetainedCap(retained_cap_bytes);
    if (pending.capacity <= retained_cap) return;
    if (pending.items.len > retained_cap) return;
    pending.shrinkAndFree(allocator, pending.items.len);
}

fn repairTruncatedReplayFile(
    storage: storage_io.Storage,
    allocator: Allocator,
    wal_path: []const u8,
    retained_bytes: u64,
) !void {
    const temp_allocator = allocator;
    const retained = try storage.readFileRangeAlloc(temp_allocator, wal_path, 0, @intCast(retained_bytes));
    defer temp_allocator.free(retained);
    try storage.writeFileAbsolute(wal_path, retained);
}

// Preserve an incompatible generation even if a crash left only its format
// prefix. Writers may truncate tails classified as incomplete during recovery.
fn knownHeader(bytes: []const u8, comptime version: u16, comptime size: usize) !?*const [size]u8 {
    if (bytes.len < 6) return null;
    if (std.mem.readInt(u16, bytes[4..6], .little) != version) return error.UnsupportedLsmWalVersion;
    if (bytes.len < 8) return null;
    if (std.mem.readInt(u16, bytes[6..8], .little) != size) return error.UnsupportedLsmWalHeader;
    return if (bytes.len >= size) bytes[0..size] else null;
}

fn validatePartialMagic(bytes: []const u8, protection: ?*const Protection, lane: cipher.Lane) !void {
    if (protection == null or bytes.len >= 4) return;
    if (std.mem.startsWith(u8, "AWC1", bytes)) return;
    if (lane == .main and std.mem.startsWith(u8, "AWL1", bytes)) return;
    return error.CorruptLsmWal;
}

const RecordView = struct {
    payload: []u8,
    sequence: u64,
    size: usize,
    crc: ?u32,

    fn verify(self: RecordView) !void {
        if (self.crc) |crc| if (Crc32.hash(self.payload) != crc) return error.CorruptLsmWal;
    }

    fn clear(self: RecordView) void {
        if (self.crc == null) std.crypto.secureZero(u8, self.payload);
    }
};

pub const SegmentCipherVerification = struct {
    sha256: [32]u8,
    aes256_gcm_records: u64,
};

/// Audit a selected physical segment, including retained records skipped by
/// normal recovery. A torn tail cannot furnish complete retirement evidence.
pub fn verifyRetainedSegment(allocator: Allocator, input: *std.Io.Reader, size: u64, protection: *const Protection, lane: Lane, segment: u64) !SegmentCipherVerification {
    if (segment == 0) return error.InvalidArgument;
    var hash = std.crypto.hash.sha2.Sha256.init(.{});
    var scratch: std.ArrayListUnmanaged(u8) = .empty;
    defer scratch.deinit(allocator);
    var result: SegmentCipherVerification = .{ .sha256 = undefined, .aes256_gcm_records = 0 };
    var offset: u64 = 0;
    while (offset < size) {
        if (size - offset < cipher.overhead) return error.CorruptLsmWal;
        var bytes: [cipher.header_len]u8 = undefined;
        try input.readSliceAll(&bytes);
        const magic = std.mem.readInt(u32, bytes[0..4], .little);
        if (magic != replay_record_magic and (lane != .main or magic != record_magic)) return error.CorruptLsmWal;
        var header = (try cipher.openHeader(protection, .{ .lane = lane, .segment = segment, .offset = offset }, &bytes)) orelse return error.CorruptLsmWal;
        defer header.deinit();
        if ((magic == record_magic) != (header.sequence == 0)) return error.CorruptLsmWal;
        const total = try std.math.add(usize, cipher.overhead, header.len);
        if (total > size - offset) return error.CorruptLsmWal;
        try scratch.resize(allocator, total);
        @memcpy(scratch.items[0..bytes.len], &bytes);
        try input.readSliceAll(scratch.items[bytes.len..]);
        hash.update(scratch.items);
        const frame = (try header.openBody(scratch.items)) orelse return error.CorruptLsmWal;
        std.crypto.secureZero(u8, frame.payload);
        switch (header.suite()) {
            .aes256_gcm => result.aes256_gcm_records += 1,
        }
        offset += total;
    }
    var trailing: [1]u8 = undefined;
    if (try input.readSliceShort(&trailing) != 0) return error.SourceFileChanged;
    result.sha256 = hash.finalResult();
    return result;
}

fn readRecord(bytes: []u8, comptime magic: u32, protection: ?*const Protection, base: cipher.Position, pos: usize) !?RecordView {
    if (protection) |key| {
        var position = base;
        position.offset = try std.math.add(u64, position.offset, pos);
        const frame = (try cipher.open(key, position, bytes)) orelse return null;
        return .{ .payload = frame.payload, .sequence = frame.sequence, .size = frame.size, .crc = null };
    }
    const state = magic == record_magic;
    const size = if (state) record_header_len else replay_record_header_len;
    const header = (try knownHeader(bytes, if (state) record_version else replay_record_version, size)) orelse return null;
    const len: usize = std.mem.readInt(u32, header[size - 8 ..][0..4], .little);
    const total = try std.math.add(usize, size, len);
    if (bytes.len < total) return null;
    return .{
        .payload = bytes[size..total],
        .sequence = if (state) 0 else std.mem.readInt(u64, header[8..16], .little),
        .size = total,
        .crc = std.mem.readInt(u32, header[size - 4 ..][0..4], .little),
    };
}

fn consumeCompleteReplayRecords(
    allocator: Allocator,
    pending: *std.ArrayListUnmanaged(u8),
    protection: ?*const Protection,
    cursor: ?*ReplayCursor,
    position: cipher.Position,
    from_sequence: u64,
    required_hint_mask: u8,
    ctx: anytype,
    comptime callback: fn (@TypeOf(ctx), u64, []const u8) anyerror!void,
    stats: *ReplayStreamStats,
) !void {
    var pos: usize = 0;
    while (pending.items.len - pos >= 4) {
        const bytes = pending.items[pos..];
        const magic = std.mem.readInt(u32, bytes[0..4], .little);
        if (magic != replay_record_magic) {
            if (protection != null) return error.CorruptLsmWal;
            if (bytes.len < replay_record_header_len) break;
            if (magic == 0) {
                if (pos == 0) {
                    logCorruptWalDetail("replay_zero_hole", 0, pos, pending.items.len, "zero-filled replay file has no valid prefix");
                    return error.CorruptLsmWal;
                }
                if (pos > 0) {
                    const remaining_len = pending.items.len - pos;
                    std.mem.copyForwards(u8, pending.items[0..remaining_len], pending.items[pos..]);
                    pending.items.len = remaining_len;
                }
                std.log.warn("lsm wal truncated zero hole site=replay_zero_hole pos={} pending_len={}", .{
                    pos,
                    pending.items.len,
                });
                return error.TruncatedLsmWalSparseHole;
            }
            logCorruptWalDetail("replay_magic", 0, pos, pending.items.len, "unknown replay record magic");
            return error.CorruptLsmWal;
        }
        const frame = (try readRecord(bytes, replay_record_magic, protection, position, pos)) orelse break;
        defer frame.clear();
        const sequence = frame.sequence;
        const total_len = frame.size;
        if (sequence >= from_sequence) {
            // Count all frames before filtering. A complete frame removed
            // at a closed segment boundary must not silently skip a row.
            if (cursor) |progress| {
                if (sequence != progress.next or sequence >= progress.limit) return error.CorruptLsmWal;
                progress.next += 1;
            }
            const payload = frame.payload;
            try frame.verify();
            if (required_hint_mask != 0 and !(try change_journal_mod.encodedRecordMatchesHintMask(payload, required_hint_mask))) {
                pos += total_len;
                continue;
            }
            _ = allocator;
            try callback(ctx, sequence, payload);
            stats.records += 1;
        }
        pos += total_len;
    }

    try validatePartialMagic(pending.items[pos..], protection, position.lane);
    if (pos == 0) return;
    const remaining_len = pending.items.len - pos;
    if (remaining_len > 0) {
        std.mem.copyForwards(u8, pending.items[0..remaining_len], pending.items[pos..]);
    }
    pending.items.len = remaining_len;
}

fn consumeReplayRecordsFromMixedWal(
    allocator: Allocator,
    pending: *std.ArrayListUnmanaged(u8),
    protection: ?*const Protection,
    position: cipher.Position,
    from_sequence: u64,
    required_hint_mask: u8,
    ctx: anytype,
    comptime callback: fn (@TypeOf(ctx), u64, []const u8) anyerror!void,
    stats: *ReplayStreamStats,
) !void {
    var pos: usize = 0;
    while (pending.items.len - pos >= 4) {
        const magic = std.mem.readInt(u32, pending.items[pos..][0..4], .little);
        if (magic == record_magic) {
            const frame = (try readRecord(pending.items[pos..], record_magic, protection, position, pos)) orelse break;
            frame.clear();
            pos += frame.size;
            continue;
        }
        if (magic == replay_record_magic) {
            const frame = (try readRecord(pending.items[pos..], replay_record_magic, protection, position, pos)) orelse break;
            defer frame.clear();
            const sequence = frame.sequence;
            const total_len = frame.size;
            if (sequence >= from_sequence) {
                const payload = frame.payload;
                try frame.verify();
                if (required_hint_mask != 0 and !(try change_journal_mod.encodedRecordMatchesHintMask(payload, required_hint_mask))) {
                    pos += total_len;
                    continue;
                }
                _ = allocator;
                try callback(ctx, sequence, payload);
                stats.records += 1;
            }
            pos += total_len;
            continue;
        }
        logCorruptWalDetail("mixed_record_magic", 0, pos, pending.items.len, "unknown mixed WAL record magic");
        return error.CorruptLsmWal;
    }

    try validatePartialMagic(pending.items[pos..], protection, position.lane);
    if (pos == 0) return;
    const remaining_len = pending.items.len - pos;
    if (remaining_len > 0) {
        std.mem.copyForwards(u8, pending.items[0..remaining_len], pending.items[pos..]);
    }
    pending.items.len = remaining_len;
}

fn replayFileStreaming(
    storage: storage_io.Storage,
    allocator: Allocator,
    wal_path: []const u8,
    segment: u64,
    mutable: anytype,
    stats: *ReplayStats,
    hooks: ?ReplayHooks,
    options: ReplayFileOptions,
    working_set: *ReplayWorkingSetTracker,
    retained_cap_bytes: usize,
) !void {
    const file_size = storage.fileSize(wal_path) catch |err| switch (err) {
        error.FileNotFound => return,
        else => return err,
    };
    if (file_size == 0) return;
    stats.segments += 1;
    stats.bytes += file_size;

    var pending = std.ArrayListUnmanaged(u8).empty;
    defer pending.deinit(allocator);
    try pending.ensureTotalCapacityPrecise(allocator, retained_cap_bytes);
    working_set.observePending(&pending);
    defer working_set.observe(0);

    var offset: u64 = 0;
    while (offset < file_size) {
        const len: usize = @intCast(@min(@as(u64, replay_chunk_bytes), file_size - offset));
        const start = pending.items.len;
        try pending.ensureUnusedCapacity(allocator, len);
        pending.items.len += len;
        working_set.observePending(&pending);
        errdefer pending.items.len = start;
        try storage.readFileRangeInto(allocator, wal_path, offset, pending.items[start..][0..len]);
        const final_chunk = offset + len >= file_size;
        offset += len;
        consumeCompleteRecords(allocator, &pending, options.protection, .{ .lane = .main, .segment = segment, .offset = offset - pending.items.len }, mutable, stats, hooks) catch |err| switch (err) {
            error.TruncatedLsmWalTailJunk => {
                if (!options.allow_corrupt_tail or !final_chunk) {
                    std.log.warn("lsm wal replay corrupt path={s} segment={} offset={} final_chunk={} pending_len={}", .{
                        wal_path,
                        segment,
                        offset,
                        final_chunk,
                        pending.items.len,
                    });
                    return err;
                }
                std.log.warn("lsm wal replay truncated corrupt tail path={s} segment={} bytes={}", .{
                    wal_path,
                    segment,
                    pending.items.len,
                });
                stats.truncated_tail_bytes += @intCast(pending.items.len);
                // Consumed records were removed from `pending`; only the junk
                // remains, so the valid prefix ends just before it.
                stats.torn_tail = .{ .segment = segment, .valid_bytes = offset - pending.items.len };
                pending.clearRetainingCapacity();
                releaseOversizedReplayPendingBuffer(allocator, &pending, retained_cap_bytes);
                working_set.observePending(&pending);
                break;
            },
            else => return err,
        };
        releaseOversizedReplayPendingBuffer(allocator, &pending, retained_cap_bytes);
        working_set.observePending(&pending);
    }
    if (pending.items.len > 0) {
        if (options.protection != null and !options.allow_corrupt_tail) return error.CorruptLsmWal;
        stats.truncated_tail_bytes += @intCast(pending.items.len);
        if (options.allow_corrupt_tail) stats.torn_tail = .{ .segment = segment, .valid_bytes = file_size - pending.items.len };
    }
}

/// Durably cuts a segment back to its first `valid_bytes` (the end of its
/// last complete record) by atomic replacement, so no later append can land
/// after torn bytes. Bounded by the segment size, and only run after a failed
/// append or a recovery that found a torn tail.
pub fn repairSegmentTail(storage: storage_io.Storage, allocator: Allocator, root_dir: []const u8, segment: u64, valid_bytes: u64) !void {
    return repairSegmentTailWithProtection(storage, allocator, root_dir, segment, valid_bytes, null);
}

pub fn repairSegmentTailWithProtection(storage: storage_io.Storage, allocator: Allocator, root_dir: []const u8, segment: u64, valid_bytes: u64, protection: ?*const Protection) !void {
    try admitProtection(storage, allocator, root_dir, protection, false);
    const path = try segmentPathAlloc(allocator, root_dir, segment);
    defer allocator.free(path);
    try repairFileTail(storage, allocator, path, valid_bytes);
}

fn repairFileTail(storage: storage_io.Storage, allocator: Allocator, path: []const u8, valid_bytes: u64) !void {
    if (comptime @import("builtin").is_test) if (test_fail_repairs > 0) {
        test_fail_repairs -= 1;
        return error.InputOutput;
    };
    const size = storage.fileSize(path) catch |err| switch (err) {
        error.FileNotFound => if (valid_bytes == 0) return else return err,
        else => return err,
    };
    if (size == valid_bytes) return;
    if (size < valid_bytes) return error.CorruptLsmWal;
    var sink = try storage.beginAtomicWrite(allocator, path);
    var owned = true;
    errdefer if (owned) sink.abort();
    const chunk = try allocator.alloc(u8, @intCast(@min(valid_bytes, @as(u64, replay_chunk_bytes))));
    defer allocator.free(chunk);
    var offset: u64 = 0;
    while (offset < valid_bytes) {
        const len: usize = @intCast(@min(valid_bytes - offset, @as(u64, chunk.len)));
        try storage.readFileRangeInto(allocator, path, offset, chunk[0..len]);
        try sink.appendSlice(chunk[0..len]);
        offset += len;
    }
    owned = false;
    try sink.finish();
    std.log.warn("lsm wal repaired torn tail path={s} from={} to={}", .{ path, size, valid_bytes });
}

fn logCorruptWalDetail(site: []const u8, segment: u64, pos: usize, pending_len: usize, detail: []const u8) void {
    std.log.warn("lsm wal corrupt site={s} segment={} pos={} pending_len={} detail={s}", .{
        site,
        segment,
        pos,
        pending_len,
        detail,
    });
}

fn consumeCompleteRecords(
    allocator: Allocator,
    pending: *std.ArrayListUnmanaged(u8),
    protection: ?*const Protection,
    position: cipher.Position,
    mutable: anytype,
    stats: *ReplayStats,
    hooks: ?ReplayHooks,
) !void {
    const segment = position.segment;
    var pos: usize = 0;
    while (pending.items.len - pos >= 4) {
        const magic = std.mem.readInt(u32, pending.items[pos..][0..4], .little);
        if (magic == record_magic) {
            const frame = (try readRecord(pending.items[pos..], record_magic, protection, position, pos)) orelse break;
            defer frame.clear();
            try frame.verify();
            const payload = frame.payload;
            const total_len = frame.size;
            const apply_allocator = if (hooks) |active_hooks|
                if (active_hooks.entry_allocator) |entry_allocator_hook|
                    try entry_allocator_hook(active_hooks.ctx, allocator)
                else
                    allocator
            else
                allocator;
            const applied = decodePayloadIntoMutableWithHooks(apply_allocator, payload, mutable, hooks, segment) catch |err| switch (err) {
                error.CorruptLsmWal => {
                    logCorruptWalDetail("record_decode", segment, pos, pending.items.len, "state record payload decode failed");
                    return err;
                },
                else => return err,
            };
            if (hooks) |active_hooks| {
                try active_hooks.on_applied_record(active_hooks.ctx, segment, applied);
            }
            stats.records += 1;
            stats.entries += applied;
            pos += total_len;
            continue;
        }
        if (magic == replay_record_magic) {
            const frame = (try readRecord(pending.items[pos..], replay_record_magic, protection, position, pos)) orelse break;
            defer frame.clear();
            try frame.verify();
            pos += frame.size;
            continue;
        }
        logCorruptWalDetail("record_magic", segment, pos, pending.items.len, "unknown WAL record magic");
        if (protection != null or pos == 0) return error.CorruptLsmWal;
        const remaining_len = pending.items.len - pos;
        if (remaining_len < @min(record_header_len, replay_record_header_len)) {
            // Records before `pos` were applied: leave only the junk.
            std.mem.copyForwards(u8, pending.items[0..remaining_len], pending.items[pos..]);
            pending.items.len = remaining_len;
            return error.TruncatedLsmWalTailJunk;
        }
        return error.CorruptLsmWal;
    }

    try validatePartialMagic(pending.items[pos..], protection, position.lane);
    if (pos == 0) return;
    const remaining_len = pending.items.len - pos;
    if (remaining_len > 0) {
        std.mem.copyForwards(u8, pending.items[0..remaining_len], pending.items[pos..]);
    }
    pending.items.len = remaining_len;
}

fn legacyPathAlloc(allocator: Allocator, root_dir: []const u8) ![]u8 {
    return try std.fs.path.join(allocator, &.{ root_dir, legacy_wal_file_name });
}

fn walDirPathAlloc(allocator: Allocator, root_dir: []const u8) ![]u8 {
    return try std.fs.path.join(allocator, &.{ root_dir, wal_dir_name });
}

fn replayDirPathAlloc(allocator: Allocator, root_dir: []const u8) ![]u8 {
    return try std.fs.path.join(allocator, &.{ root_dir, wal_dir_name, replay_dir_name });
}

fn indexPathAlloc(allocator: Allocator, root_dir: []const u8) ![]u8 {
    return try std.fs.path.join(allocator, &.{ root_dir, wal_dir_name, wal_index_file_name });
}

fn checkpointPathAlloc(allocator: Allocator, root_dir: []const u8) ![]u8 {
    return try std.fs.path.join(allocator, &.{ root_dir, wal_dir_name, wal_checkpoint_file_name });
}

fn replayIndexPathAlloc(allocator: Allocator, root_dir: []const u8) ![]u8 {
    return try std.fs.path.join(allocator, &.{ root_dir, wal_dir_name, replay_index_file_name });
}

fn mainReplaySegmentsPathAlloc(allocator: Allocator, root_dir: []const u8) ![]u8 {
    return try std.fs.path.join(allocator, &.{ root_dir, wal_dir_name, main_replay_segments_file_name });
}

fn replaySegmentsPathAlloc(allocator: Allocator, root_dir: []const u8) ![]u8 {
    return try std.fs.path.join(allocator, &.{ root_dir, wal_dir_name, replay_segments_file_name });
}

fn segmentPathAlloc(allocator: Allocator, root_dir: []const u8, segment: u64) ![]u8 {
    return try std.fmt.allocPrint(allocator, "{s}/{s}/{d:0>20}.log", .{ root_dir, wal_dir_name, segment });
}

fn replaySegmentPathAlloc(allocator: Allocator, root_dir: []const u8, segment: u64) ![]u8 {
    return try std.fmt.allocPrint(allocator, "{s}/{s}/{s}/{d:0>20}.log", .{ root_dir, wal_dir_name, replay_dir_name, segment });
}

fn appendWalSegmentPathPrefix(
    out: *std.ArrayListUnmanaged(u8),
    allocator: Allocator,
    root_dir: []const u8,
) !usize {
    out.clearRetainingCapacity();
    try out.appendSlice(allocator, root_dir);
    try out.append(allocator, '/');
    try out.appendSlice(allocator, wal_dir_name);
    try out.append(allocator, '/');
    return out.items.len;
}

fn appendReplaySegmentPathPrefix(
    out: *std.ArrayListUnmanaged(u8),
    allocator: Allocator,
    root_dir: []const u8,
) !usize {
    out.clearRetainingCapacity();
    try out.appendSlice(allocator, root_dir);
    try out.append(allocator, '/');
    try out.appendSlice(allocator, wal_dir_name);
    try out.append(allocator, '/');
    try out.appendSlice(allocator, replay_dir_name);
    try out.append(allocator, '/');
    return out.items.len;
}

fn appendSegmentPathSuffix(
    out: *std.ArrayListUnmanaged(u8),
    allocator: Allocator,
    prefix_len: usize,
    segment: u64,
) ![]const u8 {
    var segment_name_buf: [32]u8 = undefined;
    const segment_name = try std.fmt.bufPrint(&segment_name_buf, "{d:0>20}.log", .{segment});
    out.items.len = prefix_len;
    try out.appendSlice(allocator, segment_name);
    return out.items;
}

fn encodeControl(out: []u8, kind: ControlKind, payload: []const u8) void {
    std.debug.assert(out.len == control_overhead + payload.len);
    @memcpy(out[0..control_magic.len], control_magic);
    std.mem.writeInt(u16, out[8..10], control_version, .little);
    out[10] = @backingInt(kind);
    out[11] = 0;
    std.mem.writeInt(u32, out[12..16], @intCast(payload.len), .little);
    @memcpy(out[control_header_len .. control_header_len + payload.len], payload);
    std.mem.writeInt(
        u32,
        out[out.len - control_checksum_len ..][0..control_checksum_len],
        Crc32.hash(out[0 .. out.len - control_checksum_len]),
        .little,
    );
}

fn decodeControl(raw: []const u8, kind: ControlKind, payload_len: usize) ![]const u8 {
    if (raw.len != control_overhead + payload_len) return error.CorruptLsmWalIndex;
    if (!std.mem.eql(u8, raw[0..control_magic.len], control_magic)) return error.CorruptLsmWalIndex;
    if (std.mem.readInt(u16, raw[8..10], .little) != control_version) return error.CorruptLsmWalIndex;
    if (raw[10] != @backingInt(kind) or raw[11] != 0) return error.CorruptLsmWalIndex;
    if (std.mem.readInt(u32, raw[12..16], .little) != payload_len) return error.CorruptLsmWalIndex;
    const expected_checksum = std.mem.readInt(
        u32,
        raw[raw.len - control_checksum_len ..][0..control_checksum_len],
        .little,
    );
    if (Crc32.hash(raw[0 .. raw.len - control_checksum_len]) != expected_checksum)
        return error.CorruptLsmWalIndex;
    return raw[control_header_len .. control_header_len + payload_len];
}

const CommittedSegmentEntry = struct {
    segment: u64,
    first_sequence: u64,
};

fn encodeCommittedSegmentEntry(kind: ControlKind, segment: u64, sequence: u64) [committed_segment_entry_len]u8 {
    var payload: [16]u8 = undefined;
    std.mem.writeInt(u64, payload[0..8], segment, .little);
    std.mem.writeInt(u64, payload[8..16], sequence, .little);
    var raw: [committed_segment_entry_len]u8 = undefined;
    encodeControl(&raw, kind, &payload);
    return raw;
}

fn decodeCommittedSegmentEntry(raw: []const u8, kind: ControlKind) !CommittedSegmentEntry {
    const payload = try decodeControl(raw, kind, 16);
    const entry = CommittedSegmentEntry{
        .segment = std.mem.readInt(u64, payload[0..8], .little),
        .first_sequence = std.mem.readInt(u64, payload[8..16], .little),
    };
    if (entry.segment == 0 or entry.first_sequence == 0) return error.CorruptLsmWalIndex;
    return entry;
}

fn appendMainReplaySegmentEntryIfNeeded(
    storage: storage_io.Storage,
    allocator: Allocator,
    root_dir: []const u8,
    segment: u64,
    sequence: u64,
    allow_create: bool,
) !void {
    const temp_allocator = allocator;
    const segments_path = try mainReplaySegmentsPathAlloc(temp_allocator, root_dir);
    defer temp_allocator.free(segments_path);

    const size = storage.fileSize(segments_path) catch |err| switch (err) {
        error.FileNotFound => {
            if (!allow_create) return;
            const raw = encodeCommittedSegmentEntry(.main_replay_segment, segment, sequence);
            try replaceFileAtomically(storage, allocator, segments_path, &raw);
            return;
        },
        else => return err,
    };
    if (size == 0) {
        if (!allow_create) return;
        const raw = encodeCommittedSegmentEntry(.main_replay_segment, segment, sequence);
        try replaceFileAtomically(storage, allocator, segments_path, &raw);
        return;
    }
    if (size % committed_segment_entry_len != 0) return error.CorruptLsmWalIndex;

    const tail = try storage.readFileRangeAlloc(
        temp_allocator,
        segments_path,
        size - committed_segment_entry_len,
        committed_segment_entry_len,
    );
    defer temp_allocator.free(tail);
    if (tail.len != committed_segment_entry_len) return error.CorruptLsmWalIndex;
    const last = try decodeCommittedSegmentEntry(tail, .main_replay_segment);
    if (last.segment == segment) return;

    const raw = encodeCommittedSegmentEntry(.main_replay_segment, segment, sequence);
    try storage.appendFileAbsolute(allocator, segments_path, &raw, true);
}

fn appendReplaySegmentEntryIfNeeded(
    storage: storage_io.Storage,
    allocator: Allocator,
    root_dir: []const u8,
    segment: u64,
    sequence: u64,
    allow_create: bool,
) !void {
    const temp_allocator = allocator;
    const segments_path = try replaySegmentsPathAlloc(temp_allocator, root_dir);
    defer temp_allocator.free(segments_path);

    const size = storage.fileSize(segments_path) catch |err| switch (err) {
        error.FileNotFound => {
            if (!allow_create) return;
            const raw = encodeCommittedSegmentEntry(.replay_segment, segment, sequence);
            try replaceFileAtomically(storage, allocator, segments_path, &raw);
            return;
        },
        else => return err,
    };
    if (size == 0) {
        if (!allow_create) return;
        const raw = encodeCommittedSegmentEntry(.replay_segment, segment, sequence);
        try replaceFileAtomically(storage, allocator, segments_path, &raw);
        return;
    }
    if (size % committed_segment_entry_len != 0) return error.CorruptLsmWalIndex;

    const tail = try storage.readFileRangeAlloc(
        temp_allocator,
        segments_path,
        size - committed_segment_entry_len,
        committed_segment_entry_len,
    );
    defer temp_allocator.free(tail);
    if (tail.len != committed_segment_entry_len) return error.CorruptLsmWalIndex;
    const last = try decodeCommittedSegmentEntry(tail, .replay_segment);
    if (last.segment == segment) return;

    const raw = encodeCommittedSegmentEntry(.replay_segment, segment, sequence);
    try storage.appendFileAbsolute(allocator, segments_path, &raw, true);
}

fn writeDedicatedReplayMarker(
    storage: storage_io.Storage,
    allocator: Allocator,
    root_dir: []const u8,
) !void {
    const temp_allocator = allocator;
    const segments_path = try mainReplaySegmentsPathAlloc(temp_allocator, root_dir);
    defer temp_allocator.free(segments_path);
    try replaceFileAtomically(storage, allocator, segments_path, "");
}

fn replayMainWalStartSegment(
    storage: storage_io.Storage,
    allocator: Allocator,
    root_dir: []const u8,
    from_sequence: u64,
) !u64 {
    const temp_allocator = allocator;
    const segments_path = try mainReplaySegmentsPathAlloc(temp_allocator, root_dir);
    defer temp_allocator.free(segments_path);

    const size = storage.fileSize(segments_path) catch |err| switch (err) {
        error.FileNotFound => return 1,
        else => return err,
    };
    if (size == 0) return try replayStartSegment(storage, allocator, root_dir, from_sequence);
    if (size % committed_segment_entry_len != 0) return error.CorruptLsmWalIndex;

    const raw = try storage.readFileRangeAlloc(temp_allocator, segments_path, 0, @intCast(size));
    defer temp_allocator.free(raw);
    if (raw.len != size) return error.CorruptLsmWalIndex;

    var start_segment: u64 = 1;
    var pos: usize = 0;
    while (pos < raw.len) : (pos += committed_segment_entry_len) {
        const entry = try decodeCommittedSegmentEntry(
            raw[pos..][0..committed_segment_entry_len],
            .main_replay_segment,
        );
        if (entry.first_sequence > from_sequence) break;
        start_segment = entry.segment;
    }
    return start_segment;
}

fn replayStartSegment(
    storage: storage_io.Storage,
    allocator: Allocator,
    root_dir: []const u8,
    from_sequence: u64,
) !u64 {
    const temp_allocator = allocator;
    const segments_path = try replaySegmentsPathAlloc(temp_allocator, root_dir);
    defer temp_allocator.free(segments_path);

    const size = storage.fileSize(segments_path) catch |err| switch (err) {
        error.FileNotFound => return 1,
        else => return err,
    };
    if (size == 0) return 1;
    if (size % committed_segment_entry_len != 0) return error.CorruptLsmWalIndex;

    const raw = try storage.readFileRangeAlloc(temp_allocator, segments_path, 0, @intCast(size));
    defer temp_allocator.free(raw);
    if (raw.len != size) return error.CorruptLsmWalIndex;

    var start_segment: u64 = 1;
    var pos: usize = 0;
    while (pos < raw.len) : (pos += committed_segment_entry_len) {
        const entry = try decodeCommittedSegmentEntry(
            raw[pos..][0..committed_segment_entry_len],
            .replay_segment,
        );
        if (entry.first_sequence > from_sequence) break;
        start_segment = entry.segment;
    }
    return start_segment;
}

const CurrentSegment = struct {
    tag: ?[32]u8 = null,

    segment: u64,
    size: u64,
    index_exists: bool,

    fn verify(self: CurrentSegment, protection: ?*const Protection) !void {
        const tag = self.tag orelse {
            if (protection != null and self.index_exists) return error.LsmWalMigrationRequired;
            return;
        };
        const key = protection orelse return error.LsmWalKeyRequired;
        if (!std.crypto.timing_safe.eql([32]u8, tag, key.indexTag(self.segment, self.size))) return error.AuthenticationFailed;
    }
};

const ReadCheckpoint = struct {
    oldest_retained_segment: u64 = 1,
    covered_through_segment: u64 = 0,
    exists: bool = false,
};

const CheckpointIndex = struct {
    oldest_retained_segment: u64,
    covered_through_segment: u64,
};

fn readCurrentSegment(storage: storage_io.Storage, allocator: Allocator, root_dir: []const u8) !CurrentSegment {
    return readBoundCurrentSegment(storage, allocator, root_dir, null);
}

fn readBoundCurrentSegment(storage: storage_io.Storage, allocator: Allocator, root_dir: []const u8, protection: ?*const Protection) !CurrentSegment {
    var segment = readCurrentSegmentIfPresent(storage, allocator, root_dir) catch |err| switch (err) {
        error.FileNotFound => return .{ .segment = 1, .size = 0, .index_exists = false },
        else => return err,
    };
    try segment.verify(protection);
    // The index's size field is advisory for backwards compatibility. Derive
    // the active size from the segment itself so a normal append needs only the
    // segment fsync; the atomic index is published only when the segment changes.
    const segment_path = try segmentPathAlloc(allocator, root_dir, segment.segment);
    defer allocator.free(segment_path);
    segment.size = storage.fileSize(segment_path) catch |err| switch (err) {
        error.FileNotFound => 0,
        else => return err,
    };
    return segment;
}

fn readVerifiedCurrentIfPresent(storage: storage_io.Storage, allocator: Allocator, root_dir: []const u8, protection: ?*const Protection) !CurrentSegment {
    const current = readCurrentSegmentIfPresent(storage, allocator, root_dir) catch |err| {
        if (err == error.FileNotFound and protection != null) {
            if (try admitForOpen(storage, allocator, root_dir, protection, .read) == .standalone) return error.FileNotFound;
            return error.LsmWalProtectionMissing;
        }
        return err;
    };
    try current.verify(protection);
    return current;
}

fn readCurrentSegmentIfPresent(storage: storage_io.Storage, allocator: Allocator, root_dir: []const u8) !CurrentSegment {
    const temp_allocator = allocator;
    const index_path = try indexPathAlloc(temp_allocator, root_dir);
    defer temp_allocator.free(index_path);
    const index_size = try storage.fileSize(index_path);
    const protected = index_size == control_pair_len + 32;
    if (!protected and index_size != control_pair_len) return error.CorruptLsmWalIndex;
    var raw: [control_pair_len + 32]u8 = undefined;
    const bytes = raw[0..@intCast(index_size)];
    try storage.readFileRangeInto(temp_allocator, index_path, 0, bytes);
    return decodeCurrent(bytes);
}

fn decodeCurrent(bytes: []const u8) !CurrentSegment {
    const protected = bytes.len == control_overhead + 48;
    const payload = try decodeControl(bytes, if (protected) .protected_current_segment else .current_segment, if (protected) 48 else 16);
    const segment = std.mem.readInt(u64, payload[0..8], .little);
    if (segment == 0) return error.CorruptLsmWalIndex;
    return .{
        .segment = segment,
        .size = std.mem.readInt(u64, payload[8..16], .little),
        .tag = if (protected) payload[16..48].* else null,
        .index_exists = true,
    };
}

fn writeCurrentSegment(storage: storage_io.Storage, allocator: Allocator, root_dir: []const u8, segment: u64, size: u64) !void {
    try writeBoundCurrentSegment(storage, allocator, root_dir, segment, size, null);
}

fn writeBoundCurrentSegment(storage: storage_io.Storage, allocator: Allocator, root_dir: []const u8, segment: u64, size: u64, protection: ?*const Protection) !void {
    var payload: [48]u8 = undefined;
    std.mem.writeInt(u64, payload[0..8], segment, .little);
    std.mem.writeInt(u64, payload[8..16], size, .little);
    if (protection) |key| payload[16..48].* = key.indexTag(segment, size);
    var buffer: [control_pair_len + 32]u8 = undefined;
    const raw = if (protection != null) buffer[0..] else buffer[0..control_pair_len];
    encodeControl(raw, if (protection != null) .protected_current_segment else .current_segment, payload[0 .. raw.len - control_overhead]);
    const index_path = try indexPathAlloc(allocator, root_dir);
    defer allocator.free(index_path);
    try replaceFileAtomically(storage, allocator, index_path, raw);
}

fn readCheckpointIndex(storage: storage_io.Storage, allocator: Allocator, root_dir: []const u8) !ReadCheckpoint {
    return readBoundCheckpointIndex(storage, allocator, root_dir, null);
}

fn readBoundCheckpointIndex(storage: storage_io.Storage, allocator: Allocator, root_dir: []const u8, protection: ?*const Protection) !ReadCheckpoint {
    const temp_allocator = allocator;
    const checkpoint_path = try checkpointPathAlloc(temp_allocator, root_dir);
    defer temp_allocator.free(checkpoint_path);
    const index_size = storage.fileSize(checkpoint_path) catch |err| switch (err) {
        error.FileNotFound => return .{},
        else => return err,
    };
    const protected = index_size == control_pair_len + 32;
    if (!protected and index_size != control_pair_len) return error.CorruptLsmWalIndex;
    var buffer: [control_pair_len + 32]u8 = undefined;
    const raw = buffer[0..@intCast(index_size)];
    try storage.readFileRangeInto(temp_allocator, checkpoint_path, 0, raw);
    return decodeCheckpoint(raw, protection);
}

fn decodeCheckpoint(raw: []const u8, protection: ?*const Protection) !ReadCheckpoint {
    const protected = raw.len == control_overhead + 48;
    const payload = try decodeControl(raw, if (protected) .protected_checkpoint else .checkpoint, if (protected) 48 else 16);
    if (protected) {
        const key = protection orelse return error.LsmWalKeyRequired;
        if (!std.crypto.timing_safe.eql([32]u8, payload[16..48].*, key.controlTag(checkpoint_domain, payload[0..16]))) return error.AuthenticationFailed;
    } else if (protection != null) {
        return error.UnsupportedLsmWalVersion;
    }
    const oldest_retained_segment = std.mem.readInt(u64, payload[0..8], .little);
    const covered_through_segment = std.mem.readInt(u64, payload[8..16], .little);
    if (oldest_retained_segment == 0) return error.CorruptLsmWalIndex;
    if (covered_through_segment < oldest_retained_segment - 1) return error.CorruptLsmWalIndex;
    return .{
        .oldest_retained_segment = oldest_retained_segment,
        .covered_through_segment = covered_through_segment,
        .exists = true,
    };
}

const checkpoint_domain = "antfly/directory-wal/retirement-checkpoint/v2";

fn writeCheckpointIndex(storage: storage_io.Storage, allocator: Allocator, root_dir: []const u8, index: CheckpointIndex) !void {
    return writeBoundCheckpointIndex(storage, allocator, root_dir, index, null);
}

fn writeBoundCheckpointIndex(storage: storage_io.Storage, allocator: Allocator, root_dir: []const u8, index: CheckpointIndex, protection: ?*const Protection) !void {
    if (index.oldest_retained_segment == 0) return error.CorruptLsmWalIndex;
    if (index.covered_through_segment < index.oldest_retained_segment - 1) return error.CorruptLsmWalIndex;
    var payload: [48]u8 = undefined;
    std.mem.writeInt(u64, payload[0..8], index.oldest_retained_segment, .little);
    std.mem.writeInt(u64, payload[8..16], index.covered_through_segment, .little);
    if (protection) |key| payload[16..48].* = key.controlTag(checkpoint_domain, payload[0..16]);
    var buffer: [control_pair_len + 32]u8 = undefined;
    const raw = if (protection != null) buffer[0..] else buffer[0..control_pair_len];
    encodeControl(raw, if (protection != null) .protected_checkpoint else .checkpoint, payload[0 .. raw.len - control_overhead]);
    const temp_allocator = allocator;
    const checkpoint_path = try checkpointPathAlloc(temp_allocator, root_dir);
    defer temp_allocator.free(checkpoint_path);
    try replaceFileAtomically(storage, allocator, checkpoint_path, raw);
}

const ReadReplayIndex = struct {
    committed_bytes: ?u64 = null,
    tag: ?[32]u8 = null,
    current_segment: u64 = 1,
    next_sequence: u64 = 1,
    truncated_through: u64 = 0,
    exists: bool = false,
};

fn readReplayIndex(storage: storage_io.Storage, allocator: Allocator, root_dir: []const u8) !ReadReplayIndex {
    const temp_allocator = allocator;
    const index_path = try replayIndexPathAlloc(temp_allocator, root_dir);
    defer temp_allocator.free(index_path);
    const size = storage.fileSize(index_path) catch |err| switch (err) {
        error.FileNotFound => return .{},
        else => return err,
    };
    const protected = size == control_overhead + 64;
    if (!protected and size != control_triple_len) return error.CorruptLsmWalIndex;
    var buffer: [control_overhead + 64]u8 = undefined;
    const raw = buffer[0..@intCast(size)];
    storage.readFileRangeInto(temp_allocator, index_path, 0, raw) catch |err| switch (err) {
        error.EndOfStream => return error.CorruptLsmWalIndex,
        else => return err,
    };
    return decodeReplayIndex(raw);
}

fn decodeReplayIndex(raw: []const u8) !ReadReplayIndex {
    const protected = raw.len == control_overhead + 64;
    const payload = try decodeControl(raw, if (protected) .protected_replay_index else .replay_index, if (protected) 64 else 24);
    const current_segment = std.mem.readInt(u64, payload[0..8], .little);
    const next_sequence = std.mem.readInt(u64, payload[8..16], .little);
    const truncated_through = std.mem.readInt(u64, payload[16..24], .little);
    if (current_segment == 0 or next_sequence == 0) return error.CorruptLsmWalIndex;
    return .{
        .current_segment = current_segment,
        .next_sequence = next_sequence,
        .truncated_through = truncated_through,
        .committed_bytes = if (protected) std.mem.readInt(u64, payload[24..32], .little) else null,
        .tag = if (protected) payload[32..64].* else null,
        .exists = true,
    };
}

fn writeReplayIndex(storage: storage_io.Storage, allocator: Allocator, root_dir: []const u8, index: ReplayIndex) !void {
    return writeBoundReplayIndex(storage, allocator, root_dir, index, null);
}

fn encodeReplayIndex(index: ReplayIndex) [32]u8 {
    var payload: [32]u8 = undefined;
    std.mem.writeInt(u64, payload[0..8], index.current_segment, .little);
    std.mem.writeInt(u64, payload[8..16], index.next_sequence, .little);
    std.mem.writeInt(u64, payload[16..24], index.truncated_through, .little);
    std.mem.writeInt(u64, payload[24..32], index.committed_bytes, .little);
    return payload;
}

fn verifyReplayIndex(storage: storage_io.Storage, allocator: Allocator, root_dir: []const u8, index: ReadReplayIndex, protection: ?*const Protection) !void {
    if (!index.exists) {
        if (protection != null) {
            const dir = try replayDirPathAlloc(allocator, root_dir);
            defer allocator.free(dir);
            if (!try emptyForEnrollment(storage, allocator, dir, false)) return error.LsmWalProtectionMissing;
        }
        return;
    }
    try verifyReplayTag(index, protection);
}

fn verifyReplayTag(index: ReadReplayIndex, protection: ?*const Protection) !void {
    if (index.tag) |tag| {
        const key = protection orelse return error.LsmWalKeyRequired;
        const encoded = encodeReplayIndex(.{ .current_segment = index.current_segment, .next_sequence = index.next_sequence, .truncated_through = index.truncated_through, .committed_bytes = index.committed_bytes.? });
        if (!std.crypto.timing_safe.eql([32]u8, tag, key.controlTag("antfly/directory-wal/changefeed-index/v2", &encoded))) return error.AuthenticationFailed;
        if (index.truncated_through >= index.next_sequence or index.current_segment > index.next_sequence or
            (index.committed_bytes.? == 0) != (index.next_sequence == 1)) return error.CorruptLsmWalIndex;
    } else if (protection != null) return error.LsmWalMigrationRequired;
}

pub const RetainedControl = enum {
    wal_current,
    wal_checkpoint,
    wal_replay,

    pub fn size(self: RetainedControl) usize {
        return control_overhead + @as(usize, if (self == .wal_replay) 64 else 48);
    }

    pub fn verify(self: RetainedControl, key: *const Protection, bytes: []const u8) !void {
        if (bytes.len != self.size()) return error.CorruptLsmWalIndex;
        switch (self) {
            .wal_current => try (try decodeCurrent(bytes)).verify(key),
            .wal_checkpoint => _ = try decodeCheckpoint(bytes, key),
            .wal_replay => try verifyReplayTag(try decodeReplayIndex(bytes), key),
        }
    }
};

fn writeBoundReplayIndex(storage: storage_io.Storage, allocator: Allocator, root_dir: []const u8, index: ReplayIndex, protection: ?*const Protection) !void {
    const encoded = encodeReplayIndex(index);
    var buffer: [control_overhead + 64]u8 = undefined;
    const raw = if (protection) |key| blk: {
        var payload: [64]u8 = undefined;
        payload[0..32].* = encoded;
        payload[32..64].* = key.controlTag("antfly/directory-wal/changefeed-index/v2", &encoded);
        encodeControl(&buffer, .protected_replay_index, &payload);
        break :blk buffer[0..];
    } else blk: {
        const raw = buffer[0..control_triple_len];
        encodeControl(raw, .replay_index, encoded[0..24]);
        break :blk raw;
    };
    const wal_dir = try walDirPathAlloc(allocator, root_dir);
    defer allocator.free(wal_dir);
    try storage.createDirPath(wal_dir);
    const temp_allocator = allocator;
    const index_path = try replayIndexPathAlloc(temp_allocator, root_dir);
    defer temp_allocator.free(index_path);
    try replaceFileAtomically(storage, allocator, index_path, raw);
    _ = replay_index_epoch.fetchAdd(1, .monotonic);
}

fn replaceFileAtomically(storage: storage_io.Storage, allocator: Allocator, path: []const u8, contents: []const u8) !void {
    var writer = try storage.beginAtomicWrite(allocator, path);
    var active = true;
    errdefer if (active) writer.abort();
    try writer.appendSlice(contents);
    active = false;
    try writer.finish();
}

fn encodePayload(allocator: Allocator, out: *std.ArrayListUnmanaged(u8), state: anytype) !void {
    try appendInt(out, allocator, u32, @intCast(state.entryCount()));
    for (0..state.entryCount()) |entry_index| {
        const entry = state.entryAt(entry_index);
        const ns = entry.namespace_name orelse "";
        const flags: u8 = @as(u8, @intFromBool(entry.tombstone)) |
            (@as(u8, @intFromBool(entry.namespace_name != null)) << 1);
        try out.append(allocator, flags);
        try out.appendNTimes(allocator, 0, 3);
        try appendInt(out, allocator, u32, @intCast(ns.len));
        try appendInt(out, allocator, u32, @intCast(entry.key.len));
        try appendInt(out, allocator, u32, @intCast(entry.value.len));
        try out.appendSlice(allocator, ns);
        try out.appendSlice(allocator, entry.key);
        try out.appendSlice(allocator, entry.value);
    }
}

fn encodePayloadIntoSlice(out: []u8, state: anytype) !void {
    var pos: usize = 0;
    writeIntToPayload(out, &pos, u32, @intCast(state.entryCount()));
    for (0..state.entryCount()) |entry_index| {
        const entry = state.entryAt(entry_index);
        const ns = entry.namespace_name orelse "";
        const flags: u8 = @as(u8, @intFromBool(entry.tombstone)) |
            (@as(u8, @intFromBool(entry.namespace_name != null)) << 1);
        if (out.len - pos < entry_header_len + ns.len + entry.key.len + entry.value.len) return error.BufferTooSmall;
        out[pos] = flags;
        out[pos + 1] = 0;
        out[pos + 2] = 0;
        out[pos + 3] = 0;
        pos += 4;
        writeIntToPayload(out, &pos, u32, @intCast(ns.len));
        writeIntToPayload(out, &pos, u32, @intCast(entry.key.len));
        writeIntToPayload(out, &pos, u32, @intCast(entry.value.len));
        @memcpy(out[pos..][0..ns.len], ns);
        pos += ns.len;
        @memcpy(out[pos..][0..entry.key.len], entry.key);
        pos += entry.key.len;
        @memcpy(out[pos..][0..entry.value.len], entry.value);
        pos += entry.value.len;
    }
    if (pos != out.len) return error.BufferTooSmall;
}

fn writeIntToPayload(out: []u8, pos: *usize, comptime T: type, value: T) void {
    const len = @divExact(@typeInfo(T).int.bits, 8);
    std.mem.writeInt(T, out[pos.*..][0..len], value, .little);
    pos.* += len;
}

fn encodedPayloadLen(state: anytype) usize {
    if (comptime @TypeOf(state) == *const state_mod.ActiveMemTable or @TypeOf(state) == *state_mod.ActiveMemTable) {
        return @sizeOf(u32) + entry_header_len * state.entryCount() + state.entryDataBytes();
    }
    var total: usize = @sizeOf(u32);
    for (0..state.entryCount()) |entry_index| {
        const entry = state.entryAt(entry_index);
        const ns = entry.namespace_name orelse "";
        total += entry_header_len + ns.len + entry.key.len + entry.value.len;
    }
    return total;
}

fn decodePayloadIntoMutable(allocator: Allocator, payload: []const u8, mutable: anytype) !u64 {
    return try decodePayloadIntoMutableWithHooks(allocator, payload, mutable, null, 0);
}

fn decodePayloadIntoMutableWithHooks(
    allocator: Allocator,
    payload: []const u8,
    mutable: anytype,
    hooks: ?ReplayHooks,
    segment: u64,
) !u64 {
    var pos: usize = 0;
    const entry_count = try readInt(payload, &pos, u32);
    var applied: u64 = 0;
    var i: u32 = 0;
    while (i < entry_count) : (i += 1) {
        if (payload.len - pos < entry_header_len) return error.CorruptLsmWal;
        const flags = payload[pos];
        pos += 4;
        const ns_len: usize = @intCast(try readInt(payload, &pos, u32));
        const key_len: usize = @intCast(try readInt(payload, &pos, u32));
        const value_len: usize = @intCast(try readInt(payload, &pos, u32));
        if (ns_len > payload.len - pos) return error.CorruptLsmWal;
        const ns = payload[pos .. pos + ns_len];
        pos += ns_len;
        if (key_len > payload.len - pos) return error.CorruptLsmWal;
        const key = payload[pos .. pos + key_len];
        pos += key_len;
        if (value_len > payload.len - pos) return error.CorruptLsmWal;
        const value = payload[pos .. pos + value_len];
        pos += value_len;

        const namespace = backend_types.Namespace{ .name = if ((flags & 0x02) != 0) ns else null };
        try mutable.upsert(allocator, namespace, key, value, (flags & 0x01) != 0);
        applied += 1;
        if (hooks) |active_hooks| {
            if (active_hooks.on_applied_entry) |on_applied_entry| {
                try on_applied_entry(active_hooks.ctx, segment, @intCast(ns.len + key.len + value.len));
            }
        }
    }
    if (pos != payload.len) return error.CorruptLsmWal;
    return applied;
}

fn appendInt(out: *std.ArrayListUnmanaged(u8), allocator: Allocator, comptime T: type, value: T) !void {
    var bytes: [@divExact(@typeInfo(T).int.bits, 8)]u8 = undefined;
    std.mem.writeInt(T, &bytes, value, .little);
    try out.appendSlice(allocator, &bytes);
}

fn readInt(bytes: []const u8, pos: *usize, comptime T: type) !T {
    const len = @divExact(@typeInfo(T).int.bits, 8);
    if (bytes.len - pos.* < len) return error.CorruptLsmWal;
    const value = std.mem.readInt(T, bytes[pos.*..][0..len], .little);
    pos.* += len;
    return value;
}

test "lsm wal replay pending scratch releases oversized retained capacity" {
    var pending = std.ArrayListUnmanaged(u8).empty;
    defer pending.deinit(std.testing.allocator);

    try pending.ensureTotalCapacityPrecise(std.testing.allocator, default_replay_scratch_retained_cap_bytes * 2);
    try std.testing.expect(pending.capacity > default_replay_scratch_retained_cap_bytes);

    pending.items.len = default_replay_scratch_retained_cap_bytes + 1;
    releaseOversizedReplayPendingBuffer(std.testing.allocator, &pending, default_replay_scratch_retained_cap_bytes);
    try std.testing.expect(pending.capacity > default_replay_scratch_retained_cap_bytes);

    pending.items.len = 8;
    releaseOversizedReplayPendingBuffer(std.testing.allocator, &pending, default_replay_scratch_retained_cap_bytes);
    try std.testing.expectEqual(@as(usize, 8), pending.items.len);
    try std.testing.expect(pending.capacity <= default_replay_scratch_retained_cap_bytes);
}

test "lsm wal admitted size matches mutable overwrites and rejects stale lengths before writing" {
    const alloc = std.testing.allocator;
    for ([_]bool{ false, true }) |ordered| {
        var storage = storage_io.MemoryStorage.init(alloc);
        defer storage.deinit();
        var batch: state_mod.ActiveMemTable = .{ .ordered_enabled = ordered };
        defer batch.deinit(alloc);
        try batch.upsert(alloc, .{ .name = "ns" }, "a", "longer", false);
        try batch.upsert(alloc, .{}, "b", "value", false);
        try batch.upsert(alloc, .{ .name = "ns" }, "a", "v", false);
        try batch.upsert(alloc, .{}, "b", "", true);

        const size = encodedStateRecordLen(&batch);
        try std.testing.expectEqual(record_header_len + @sizeOf(u32) + 2 * entry_header_len + 5, size);
        for ([_]usize{ 0, size - 1, size + 1 }) |bad| {
            try std.testing.expectError(error.BufferTooSmall, appendStateWithOptions(
                storage.storage(),
                alloc,
                "/wal-size",
                &batch,
                false,
                .{ .admitted_record_bytes = bad },
            ));
        }
        const bytes = try appendStateWithOptions(storage.storage(), alloc, "/wal-size", &batch, false, .{ .admitted_record_bytes = size });
        try std.testing.expectEqual(size, bytes);
        var out: State = .{};
        defer out.deinit(alloc);
        const stats = try replayIntoMutable(storage.storage(), alloc, "/wal-size", &out);
        try std.testing.expectEqual(@as(u64, 1), stats.records);
        try std.testing.expectEqualStrings("v", try out.get(.{ .name = "ns" }, "a"));
        try std.testing.expectError(error.NotFound, out.get(.{}, "b"));
    }
}

test "lsm wal encodes and replays state" {
    var storage = storage_io.MemoryStorage.init(std.testing.allocator);
    defer storage.deinit();
    const root_dir = "/wal-test";
    try storage.storage().createDirPath(root_dir);

    var state: State = .{};
    defer state.deinit(std.testing.allocator);
    try state.upsert(std.testing.allocator, .{ .name = "docs" }, "a", "A", false);
    try state.upsert(std.testing.allocator, .{}, "b", "", true);

    _ = try appendState(storage.storage(), std.testing.allocator, root_dir, &state, false);

    var replayed: State = .{};
    defer replayed.deinit(std.testing.allocator);
    const stats = try replayIntoMutable(storage.storage(), std.testing.allocator, root_dir, &replayed);
    try std.testing.expectEqual(@as(u64, 1), stats.records);
    try std.testing.expectEqual(@as(u64, 2), stats.entries);
    try std.testing.expectEqualStrings("A", try replayed.get(.{ .name = "docs" }, "a"));
    try std.testing.expectError(error.NotFound, replayed.get(.{}, "b"));
}

test "lsm wal replay reads chunks into bounded pending buffer" {
    const CountingStorage = struct {
        backing: *storage_io.MemoryStorage,
        range_alloc_reads: usize = 0,
        range_alloc_log_reads: usize = 0,
        range_into_reads: usize = 0,
        range_into_log_reads: usize = 0,

        fn createDirPath(ptr: *anyopaque, path: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.backing.storage().createDirPath(path);
        }

        fn readFileAlloc(ptr: *anyopaque, allocator: Allocator, path: []const u8, max_bytes: usize) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.backing.storage().readFileAlloc(allocator, path, max_bytes);
        }

        fn readFileRangeAlloc(ptr: *anyopaque, allocator: Allocator, path: []const u8, offset: u64, len: usize) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.range_alloc_reads += 1;
            if (std.mem.endsWith(u8, path, ".log")) self.range_alloc_log_reads += 1;
            return self.backing.storage().readFileRangeAlloc(allocator, path, offset, len);
        }

        fn readFileRangeInto(ptr: *anyopaque, path: []const u8, offset: u64, out: []u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.range_into_reads += 1;
            if (std.mem.endsWith(u8, path, ".log")) self.range_into_log_reads += 1;
            return self.backing.storage().readFileRangeInto(std.testing.allocator, path, offset, out);
        }

        fn fileSize(ptr: *anyopaque, path: []const u8) !u64 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.backing.storage().fileSize(path);
        }

        fn readFileTrailerAlloc(ptr: *anyopaque, allocator: Allocator, path: []const u8, len: usize) !storage_io.FileTrailer {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.backing.storage().readFileTrailerAlloc(allocator, path, len);
        }

        fn writeFileAbsolute(ptr: *anyopaque, path: []const u8, contents: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.backing.storage().writeFileAbsolute(path, contents);
        }

        fn appendFileAbsolute(ptr: *anyopaque, path: []const u8, contents: []const u8, sync: bool) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.backing.storage().appendFileAbsolute(std.testing.allocator, path, contents, sync);
        }

        fn syncFileContentsAbsolute(ptr: *anyopaque, path: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.backing.storage().syncFileContentsAbsolute(path);
        }

        fn syncParentAbsolute(ptr: *anyopaque, path: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.backing.storage().syncParentAbsolute(path);
        }

        fn renameAbsolute(ptr: *anyopaque, old_path: []const u8, new_path: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.backing.storage().renameAbsolute(old_path, new_path);
        }

        fn deleteFileAbsolute(ptr: *anyopaque, path: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.backing.storage().deleteFileAbsolute(path);
        }

        fn deleteTree(ptr: *anyopaque, path: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.backing.storage().deleteTree(path);
        }

        fn nowNs(ptr: *anyopaque) u64 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.backing.storage().nowNs();
        }
    };

    const vtable: storage_io.Storage.VTable = .{
        .create_dir_path = CountingStorage.createDirPath,
        .read_file_alloc = CountingStorage.readFileAlloc,
        .read_file_range_alloc = CountingStorage.readFileRangeAlloc,
        .read_file_range_into = CountingStorage.readFileRangeInto,
        .file_size = CountingStorage.fileSize,
        .read_file_trailer_alloc = CountingStorage.readFileTrailerAlloc,
        .write_file_absolute = CountingStorage.writeFileAbsolute,
        .append_file_absolute = CountingStorage.appendFileAbsolute,
        .sync_contents_absolute = CountingStorage.syncFileContentsAbsolute,
        .sync_parent_absolute = CountingStorage.syncParentAbsolute,
        .rename_is_atomic = true,
        .rename_absolute = CountingStorage.renameAbsolute,
        .delete_file_absolute = CountingStorage.deleteFileAbsolute,
        .delete_tree = CountingStorage.deleteTree,
        .now_ns = CountingStorage.nowNs,
    };

    var backing = storage_io.MemoryStorage.init(std.testing.allocator);
    defer backing.deinit();
    var counting = CountingStorage{ .backing = &backing };
    const storage = storage_io.HostStorage.init(&counting, &vtable).storage();
    const root_dir = "/wal-replay-bounded-buffer-test";
    try storage.createDirPath(root_dir);

    var state: State = .{};
    defer state.deinit(std.testing.allocator);
    for (0..64) |i| {
        var key_buf: [32]u8 = undefined;
        const key = try std.fmt.bufPrint(&key_buf, "doc:{d:0>3}", .{i});
        try state.upsert(std.testing.allocator, .{ .name = "docs" }, key, "value", false);
    }
    _ = try appendStateWithOptions(storage, std.testing.allocator, root_dir, &state, false, .{ .segment_bytes = 256 });

    var replayed: State = .{};
    defer replayed.deinit(std.testing.allocator);
    const stats = try replayIntoMutable(storage, std.testing.allocator, root_dir, &replayed);
    try std.testing.expectEqual(@as(u64, 1), stats.records);
    try std.testing.expectEqual(@as(u64, 64), stats.entries);
    try std.testing.expect(counting.range_into_reads > 0);
    try std.testing.expect(counting.range_into_log_reads > 0);
    try std.testing.expectEqual(@as(usize, 0), counting.range_alloc_log_reads);
}

test "lsm wal rotates small segments and replays all records" {
    var storage = storage_io.MemoryStorage.init(std.testing.allocator);
    defer storage.deinit();
    const root_dir = "/wal-rotation-test";
    try storage.storage().createDirPath(root_dir);

    var first: State = .{};
    defer first.deinit(std.testing.allocator);
    try first.upsert(std.testing.allocator, .{ .name = "docs" }, "a", "A", false);

    var second: State = .{};
    defer second.deinit(std.testing.allocator);
    try second.upsert(std.testing.allocator, .{ .name = "docs" }, "b", "B", false);

    _ = try appendStateWithOptions(storage.storage(), std.testing.allocator, root_dir, &first, false, .{ .segment_bytes = 32 });
    _ = try appendStateWithOptions(storage.storage(), std.testing.allocator, root_dir, &second, false, .{ .segment_bytes = 32 });

    var replayed: State = .{};
    defer replayed.deinit(std.testing.allocator);
    const stats = try replayIntoMutable(storage.storage(), std.testing.allocator, root_dir, &replayed);
    try std.testing.expect(stats.segments > 1);
    try std.testing.expectEqual(@as(u64, 2), stats.records);
    try std.testing.expectEqual(@as(u64, 2), stats.entries);
    try std.testing.expectEqualStrings("A", try replayed.get(.{ .name = "docs" }, "a"));
    try std.testing.expectEqualStrings("B", try replayed.get(.{ .name = "docs" }, "b"));
}

test "lsm wal derives current segment size without republishing the index" {
    var storage = storage_io.MemoryStorage.init(std.testing.allocator);
    defer storage.deinit();
    const root_dir = "/wal-current-segment-size-test";
    try storage.storage().createDirPath(root_dir);

    var state: State = .{};
    defer state.deinit(std.testing.allocator);
    try state.upsert(std.testing.allocator, .{ .name = "docs" }, "a", "A", false);

    _ = try appendStateWithOptions(storage.storage(), std.testing.allocator, root_dir, &state, false, .{});

    const index_path = try indexPathAlloc(std.testing.allocator, root_dir);
    defer std.testing.allocator.free(index_path);
    try std.testing.expectEqual(@as(u64, control_pair_len), try storage.storage().fileSize(index_path));

    const segment_path = try segmentPathAlloc(std.testing.allocator, root_dir, 1);
    defer std.testing.allocator.free(segment_path);
    const current = try readCurrentSegment(storage.storage(), std.testing.allocator, root_dir);
    try std.testing.expectEqual(@as(u64, 1), current.segment);
    try std.testing.expectEqual(try storage.storage().fileSize(segment_path), current.size);

    const raw_index = try storage.storage().readFileAlloc(std.testing.allocator, index_path, control_pair_len);
    defer std.testing.allocator.free(raw_index);
    const payload = try decodeControl(raw_index, .current_segment, 16);
    try std.testing.expectEqual(@as(u64, 0), std.mem.readInt(u64, payload[8..16], .little));
}

test "lsm wal control indexes reject plausible checksummed corruption" {
    var storage = storage_io.MemoryStorage.init(std.testing.allocator);
    defer storage.deinit();
    const root_dir = "/wal-control-checksum-test";
    try storage.storage().createDirPath(root_dir);

    const Cases = struct {
        fn corruptFile(
            store: storage_io.Storage,
            path: []const u8,
            len: usize,
        ) !void {
            const raw = try store.readFileAlloc(std.testing.allocator, path, len);
            defer std.testing.allocator.free(raw);
            raw[control_header_len] ^= 0x40;
            try store.writeFileAbsolute(path, raw);
        }
    };

    try writeCurrentSegment(storage.storage(), std.testing.allocator, root_dir, 7, 4096);
    const current_path = try indexPathAlloc(std.testing.allocator, root_dir);
    defer std.testing.allocator.free(current_path);
    try Cases.corruptFile(storage.storage(), current_path, control_pair_len);
    try std.testing.expectError(
        error.CorruptLsmWalIndex,
        readCurrentSegmentIfPresent(storage.storage(), std.testing.allocator, root_dir),
    );

    try writeCheckpointIndex(storage.storage(), std.testing.allocator, root_dir, .{
        .oldest_retained_segment = 3,
        .covered_through_segment = 6,
    });
    const checkpoint_path = try checkpointPathAlloc(std.testing.allocator, root_dir);
    defer std.testing.allocator.free(checkpoint_path);
    try Cases.corruptFile(storage.storage(), checkpoint_path, control_pair_len);
    try std.testing.expectError(
        error.CorruptLsmWalIndex,
        readCheckpointIndex(storage.storage(), std.testing.allocator, root_dir),
    );

    try writeReplayIndex(storage.storage(), std.testing.allocator, root_dir, .{
        .current_segment = 4,
        .next_sequence = 17,
        .truncated_through = 9,
    });
    const replay_path = try replayIndexPathAlloc(std.testing.allocator, root_dir);
    defer std.testing.allocator.free(replay_path);
    try Cases.corruptFile(storage.storage(), replay_path, control_triple_len);
    try std.testing.expectError(
        error.CorruptLsmWalIndex,
        readReplayIndex(storage.storage(), std.testing.allocator, root_dir),
    );

    const segments_path = try replaySegmentsPathAlloc(std.testing.allocator, root_dir);
    defer std.testing.allocator.free(segments_path);
    var segment_entry = encodeCommittedSegmentEntry(.replay_segment, 4, 17);
    segment_entry[control_header_len] ^= 0x20;
    try storage.storage().writeFileAbsolute(segments_path, &segment_entry);
    try std.testing.expectError(
        error.CorruptLsmWalIndex,
        replayStartSegment(storage.storage(), std.testing.allocator, root_dir, 17),
    );
}

test "lsm wal retention snapshot counts replayed segment debt and reset clears it" {
    var storage = storage_io.MemoryStorage.init(std.testing.allocator);
    defer storage.deinit();
    const root_dir = "/wal-retention-snapshot-test";
    try storage.storage().createDirPath(root_dir);

    var first: State = .{};
    defer first.deinit(std.testing.allocator);
    try first.upsert(std.testing.allocator, .{ .name = "docs" }, "a", "A", false);

    var second: State = .{};
    defer second.deinit(std.testing.allocator);
    try second.upsert(std.testing.allocator, .{ .name = "docs" }, "b", "B", false);

    _ = try appendStateWithOptions(storage.storage(), std.testing.allocator, root_dir, &first, false, .{ .segment_bytes = 32 });
    _ = try appendStateWithOptions(storage.storage(), std.testing.allocator, root_dir, &second, false, .{ .segment_bytes = 32 });

    const retained = try snapshotRetention(storage.storage(), std.testing.allocator, root_dir);
    try std.testing.expectEqual(@as(u64, 1), retained.oldest_retained_segment);
    try std.testing.expectEqual(@as(u64, 2), retained.current_segment);
    try std.testing.expectEqual(@as(u64, 2), retained.segments);
    try std.testing.expect(retained.bytes > 0);
    try std.testing.expect(retained.current_segment_bytes > 0);
    try std.testing.expect(retained.current_segment_bytes <= retained.bytes);

    try reset(storage.storage(), std.testing.allocator, root_dir);

    const after_reset = try snapshotRetention(storage.storage(), std.testing.allocator, root_dir);
    try std.testing.expectEqual(@as(u64, 1), after_reset.oldest_retained_segment);
    try std.testing.expectEqual(@as(u64, 1), after_reset.current_segment);
    try std.testing.expectEqual(@as(u64, 0), after_reset.segments);
    try std.testing.expectEqual(@as(u64, 0), after_reset.bytes);
    try std.testing.expectEqual(@as(u64, 0), after_reset.current_segment_bytes);
}

test "lsm wal checkpoint retires covered segments and replay starts at retained floor" {
    var storage = storage_io.MemoryStorage.init(std.testing.allocator);
    defer storage.deinit();
    const root_dir = "/wal-checkpoint-retire-test";
    try storage.storage().createDirPath(root_dir);

    var first: State = .{};
    defer first.deinit(std.testing.allocator);
    try first.upsert(std.testing.allocator, .{ .name = "docs" }, "a", "A", false);

    var second: State = .{};
    defer second.deinit(std.testing.allocator);
    try second.upsert(std.testing.allocator, .{ .name = "docs" }, "b", "B", false);

    var third: State = .{};
    defer third.deinit(std.testing.allocator);
    try third.upsert(std.testing.allocator, .{ .name = "docs" }, "c", "C", false);

    _ = try appendStateWithOptions(storage.storage(), std.testing.allocator, root_dir, &first, false, .{ .segment_bytes = 32 });
    _ = try appendStateWithOptions(storage.storage(), std.testing.allocator, root_dir, &second, false, .{ .segment_bytes = 32 });
    _ = try appendStateWithOptions(storage.storage(), std.testing.allocator, root_dir, &third, false, .{ .segment_bytes = 32 });

    try retireCoveredSegments(storage.storage(), std.testing.allocator, root_dir, 2);

    const retained = try snapshotRetention(storage.storage(), std.testing.allocator, root_dir);
    try std.testing.expectEqual(@as(u64, 3), retained.oldest_retained_segment);
    try std.testing.expectEqual(@as(u64, 2), retained.checkpoint_covered_through_segment);
    try std.testing.expectEqual(@as(u64, 3), retained.current_segment);
    try std.testing.expectEqual(@as(u64, 1), retained.segments);
    try std.testing.expect(retained.bytes > 0);

    var replayed: State = .{};
    defer replayed.deinit(std.testing.allocator);
    const stats = try replayIntoMutable(storage.storage(), std.testing.allocator, root_dir, &replayed);
    try std.testing.expectEqual(@as(u64, 1), stats.records);
    try std.testing.expectEqual(@as(u64, 1), stats.entries);
    try std.testing.expectEqualStrings("C", try replayed.get(.{ .name = "docs" }, "c"));
    try std.testing.expectError(error.NotFound, replayed.get(.{ .name = "docs" }, "a"));
    try std.testing.expectError(error.NotFound, replayed.get(.{ .name = "docs" }, "b"));
}

test "lsm wal replay tolerates corrupt tail on current segment" {
    var storage = storage_io.MemoryStorage.init(std.testing.allocator);
    defer storage.deinit();
    const root_dir = "/wal-corrupt-tail-current-segment-test";
    try storage.storage().createDirPath(root_dir);

    var first: State = .{};
    defer first.deinit(std.testing.allocator);
    try first.upsert(std.testing.allocator, .{ .name = "docs" }, "a", "A", false);

    _ = try appendStateWithOptions(storage.storage(), std.testing.allocator, root_dir, &first, false, .{});

    const current_segment = try currentSegment(storage.storage(), std.testing.allocator, root_dir);
    const segment_path = try segmentPathAlloc(std.testing.allocator, root_dir, current_segment);
    defer std.testing.allocator.free(segment_path);
    try storage.storage().appendFileAbsolute(std.testing.allocator, segment_path, "JUNK", false);

    var replayed: State = .{};
    defer replayed.deinit(std.testing.allocator);
    const stats = try replayIntoMutable(storage.storage(), std.testing.allocator, root_dir, &replayed);
    try std.testing.expectEqual(@as(u64, 1), stats.records);
    try std.testing.expectEqual(@as(u64, 1), stats.entries);
    try std.testing.expect(stats.truncated_tail_bytes >= 4);
    try std.testing.expectEqualStrings("A", try replayed.get(.{ .name = "docs" }, "a"));
}

test "lsm wal recovery preserves short unsupported record prefixes" {
    const a = std.testing.allocator;
    var memory = storage_io.MemoryStorage.init(a);
    defer memory.deinit();
    const storage = memory.storage();
    const root = "/lsm-upgrade-tail";
    var state = State{};
    defer state.deinit(a);
    try state.upsert(a, .{}, "acknowledged", "value", false);
    _ = try appendState(storage, a, root, &state, false);
    _ = try appendReplay(storage, a, root, 1, "change", false, .{});
    const main = try segmentPathAlloc(a, root, 1);
    defer a.free(main);
    const replay = try replaySegmentPathAlloc(a, root, 1);
    defer a.free(replay);
    const Callback = struct {
        fn visit(_: void, _: u64, _: []const u8) !void {}
    };
    for ([_][]const u8{ main, main, replay }, [_]u32{ record_magic, replay_record_magic, replay_record_magic }) |path, magic| {
        const original = try storage.readFileAlloc(a, path, 65536);
        defer a.free(original);
        var prefix: [8]u8 = undefined;
        std.mem.writeInt(u32, prefix[0..4], magic, .little);
        for ([_]usize{ 6, 8 }) |n| {
            std.mem.writeInt(u16, prefix[4..6], if (n == 6) 2 else 1, .little);
            std.mem.writeInt(u16, prefix[6..8], 64, .little);
            const expected: anyerror = if (n == 6) error.UnsupportedLsmWalVersion else error.UnsupportedLsmWalHeader;
            try storage.appendFileAbsolute(a, path, prefix[0..n], false);
            if (std.mem.eql(u8, path, main)) {
                var recovered = State{};
                defer recovered.deinit(a);
                try std.testing.expectError(expected, replayIntoMutable(storage, a, root, &recovered));
                var pending = std.ArrayListUnmanaged(u8).empty;
                defer pending.deinit(scratchAllocator(a));
                var stats = ReplayStreamStats{};
                try std.testing.expectError(expected, replayRecordsFromMainWal(storage, a, &pending, path, 1, true, null, 1, 0, {}, Callback.visit, &stats));
            } else {
                try std.testing.expectError(expected, forEachReplayFrom(storage, a, root, 1, {}, Callback.visit));
            }
            const tail = try storage.readFileRangeAlloc(a, path, original.len, n);
            defer a.free(tail);
            try std.testing.expectEqualSlices(u8, prefix[0..n], tail);
            try storage.writeFileAbsolute(path, original);
        }
    }
}

test "lsm wal replay rejects complete corrupt final record" {
    var storage = storage_io.MemoryStorage.init(std.testing.allocator);
    defer storage.deinit();
    const root_dir = "/wal-corrupt-final-record-test";
    try storage.storage().createDirPath(root_dir);

    var first: State = .{};
    defer first.deinit(std.testing.allocator);
    try first.upsert(std.testing.allocator, .{ .name = "docs" }, "a", "A", false);
    _ = try appendStateWithOptions(storage.storage(), std.testing.allocator, root_dir, &first, false, .{});

    const current_segment = try currentSegment(storage.storage(), std.testing.allocator, root_dir);
    const segment_path = try segmentPathAlloc(std.testing.allocator, root_dir, current_segment);
    defer std.testing.allocator.free(segment_path);
    const original = try storage.storage().readFileAlloc(std.testing.allocator, segment_path, 1024 * 1024);
    defer std.testing.allocator.free(original);

    const corrupted = try std.testing.allocator.dupe(u8, original);
    defer std.testing.allocator.free(corrupted);
    corrupted[corrupted.len - 1] ^= 0xFF;
    try storage.storage().writeFileAbsolute(segment_path, corrupted);

    var replayed: State = .{};
    defer replayed.deinit(std.testing.allocator);
    try std.testing.expectError(error.CorruptLsmWal, replayIntoMutable(storage.storage(), std.testing.allocator, root_dir, &replayed));
}

test "lsm wal replay rejects unreadable current segment without valid prefix" {
    var storage = storage_io.MemoryStorage.init(std.testing.allocator);
    defer storage.deinit();
    const root_dir = "/wal-unreadable-current-segment-test";
    try storage.storage().createDirPath(root_dir);

    var first: State = .{};
    defer first.deinit(std.testing.allocator);
    try first.upsert(std.testing.allocator, .{ .name = "docs" }, "a", "A", false);
    _ = try appendStateWithOptions(storage.storage(), std.testing.allocator, root_dir, &first, false, .{});

    const current_segment = try currentSegment(storage.storage(), std.testing.allocator, root_dir);
    const segment_path = try segmentPathAlloc(std.testing.allocator, root_dir, current_segment);
    defer std.testing.allocator.free(segment_path);
    try storage.storage().writeFileAbsolute(segment_path, "JUNK");

    var replayed: State = .{};
    defer replayed.deinit(std.testing.allocator);
    try std.testing.expectError(error.CorruptLsmWal, replayIntoMutable(storage.storage(), std.testing.allocator, root_dir, &replayed));
}

test "lsm wal replay rejects final record with corrupted header magic" {
    var storage = storage_io.MemoryStorage.init(std.testing.allocator);
    defer storage.deinit();
    const root_dir = "/wal-corrupt-final-header-record-test";
    try storage.storage().createDirPath(root_dir);

    var first: State = .{};
    defer first.deinit(std.testing.allocator);
    try first.upsert(std.testing.allocator, .{ .name = "docs" }, "a", "A", false);
    _ = try appendStateWithOptions(storage.storage(), std.testing.allocator, root_dir, &first, false, .{});

    const current_segment = try currentSegment(storage.storage(), std.testing.allocator, root_dir);
    const segment_path = try segmentPathAlloc(std.testing.allocator, root_dir, current_segment);
    defer std.testing.allocator.free(segment_path);
    const first_size = try storage.storage().fileSize(segment_path);

    var second: State = .{};
    defer second.deinit(std.testing.allocator);
    try second.upsert(std.testing.allocator, .{ .name = "docs" }, "a", "A", false);
    try second.upsert(std.testing.allocator, .{ .name = "docs" }, "b", "B", false);
    _ = try appendStateWithOptions(storage.storage(), std.testing.allocator, root_dir, &second, false, .{});

    const original = try storage.storage().readFileAlloc(std.testing.allocator, segment_path, 1024 * 1024);
    defer std.testing.allocator.free(original);
    const corrupted = try std.testing.allocator.dupe(u8, original);
    defer std.testing.allocator.free(corrupted);
    corrupted[@intCast(first_size)] ^= 0xFF;
    try storage.storage().writeFileAbsolute(segment_path, corrupted);

    var replayed: State = .{};
    defer replayed.deinit(std.testing.allocator);
    try std.testing.expectError(error.CorruptLsmWal, replayIntoMutable(storage.storage(), std.testing.allocator, root_dir, &replayed));
}

test "lsm wal appends iterates and truncates replay rows" {
    var storage = storage_io.MemoryStorage.init(std.testing.allocator);
    defer storage.deinit();
    const root_dir = "/wal-committed-changes-test";
    try storage.storage().createDirPath(root_dir);

    _ = try appendReplay(
        storage.storage(),
        std.testing.allocator,
        root_dir,
        1,
        "first",
        false,
        .{ .segment_bytes = 32 },
    );
    _ = try appendReplay(
        storage.storage(),
        std.testing.allocator,
        root_dir,
        2,
        "second",
        false,
        .{ .segment_bytes = 32 },
    );

    const replay_retention = try snapshotReplayRetention(storage.storage(), std.testing.allocator, root_dir);
    try std.testing.expectEqual(@as(u64, 2), replay_retention.segments);
    try std.testing.expect(replay_retention.bytes > 0);

    try std.testing.expectEqual(
        @as(u64, 2),
        lastReplaySequence(storage.storage(), std.testing.allocator, root_dir, 0),
    );
    try std.testing.expectEqual(
        @as(u64, 3),
        nextReplaySequence(storage.storage(), std.testing.allocator, root_dir, 1),
    );

    const after_first = try iterateReplayFrom(storage.storage(), std.testing.allocator, root_dir, 2);
    defer {
        for (after_first) |*entry| entry.deinit(std.testing.allocator);
        std.testing.allocator.free(after_first);
    }
    try std.testing.expectEqual(@as(usize, 1), after_first.len);
    try std.testing.expectEqual(@as(u64, 2), after_first[0].sequence);
    try std.testing.expectEqualStrings("second", after_first[0].payload);

    try truncateReplayUpTo(storage.storage(), std.testing.allocator, root_dir, 1);

    const from_zero = try iterateReplayFrom(storage.storage(), std.testing.allocator, root_dir, 0);
    defer {
        for (from_zero) |*entry| entry.deinit(std.testing.allocator);
        std.testing.allocator.free(from_zero);
    }
    try std.testing.expectEqual(@as(usize, 1), from_zero.len);
    try std.testing.expectEqual(@as(u64, 2), from_zero[0].sequence);
    try std.testing.expectEqualStrings("second", from_zero[0].payload);

    const replay_index_path = try replayIndexPathAlloc(std.testing.allocator, root_dir);
    defer std.testing.allocator.free(replay_index_path);
    try std.testing.expectEqual(@as(u64, control_triple_len), try storage.storage().fileSize(replay_index_path));

    const replay_segment_path = try replaySegmentPathAlloc(std.testing.allocator, root_dir, 1);
    defer std.testing.allocator.free(replay_segment_path);
    try std.testing.expect((try storage.storage().fileSize(replay_segment_path)) > 0);

    const main_replay_segments_path = try mainReplaySegmentsPathAlloc(std.testing.allocator, root_dir);
    defer std.testing.allocator.free(main_replay_segments_path);
    try std.testing.expectEqual(@as(u64, 0), try storage.storage().fileSize(main_replay_segments_path));

    const replay_segments_path = try replaySegmentsPathAlloc(std.testing.allocator, root_dir);
    defer std.testing.allocator.free(replay_segments_path);
    try std.testing.expect((try storage.storage().fileSize(replay_segments_path)) > 0);
}

test "lsm wal replay rows tolerate zero-filled gap and ignore stale tail" {
    var storage = storage_io.MemoryStorage.init(std.testing.allocator);
    defer storage.deinit();
    const root_dir = "/wal-committed-zero-gap-test";
    try storage.storage().createDirPath(root_dir);

    _ = try appendReplay(
        storage.storage(),
        std.testing.allocator,
        root_dir,
        1,
        "first",
        false,
        .{ .segment_bytes = 1024 * 1024 },
    );

    const replay_segment_path = try replaySegmentPathAlloc(std.testing.allocator, root_dir, 1);
    defer std.testing.allocator.free(replay_segment_path);
    const original = try storage.storage().readFileAlloc(std.testing.allocator, replay_segment_path, 1024 * 1024);
    defer std.testing.allocator.free(original);

    var corrupted = std.ArrayListUnmanaged(u8).empty;
    defer corrupted.deinit(std.testing.allocator);
    try corrupted.appendSlice(std.testing.allocator, original);
    try corrupted.appendNTimes(std.testing.allocator, 0, 8192);
    try corrupted.appendSlice(std.testing.allocator, original);
    try storage.storage().writeFileAbsolute(replay_segment_path, corrupted.items);

    const entries = try iterateReplayFrom(storage.storage(), std.testing.allocator, root_dir, 1);
    defer {
        for (entries) |*entry| entry.deinit(std.testing.allocator);
        std.testing.allocator.free(entries);
    }
    try std.testing.expectEqual(@as(usize, 1), entries.len);
    try std.testing.expectEqual(@as(u64, 1), entries[0].sequence);
    try std.testing.expectEqualStrings("first", entries[0].payload);
    try std.testing.expectEqual(@as(u64, original.len), try storage.storage().fileSize(replay_segment_path));
}

test "lsm wal replay rows reject leading zero-filled file" {
    var storage = storage_io.MemoryStorage.init(std.testing.allocator);
    defer storage.deinit();
    const root_dir = "/wal-committed-leading-zero-gap-test";
    try storage.storage().createDirPath(root_dir);

    _ = try appendReplay(
        storage.storage(),
        std.testing.allocator,
        root_dir,
        1,
        "first",
        false,
        .{ .segment_bytes = 1024 * 1024 },
    );

    const replay_segment_path = try replaySegmentPathAlloc(std.testing.allocator, root_dir, 1);
    defer std.testing.allocator.free(replay_segment_path);
    const original_len = try storage.storage().fileSize(replay_segment_path);
    const zeros = try std.testing.allocator.alloc(u8, @intCast(original_len));
    defer std.testing.allocator.free(zeros);
    @memset(zeros, 0);
    try storage.storage().writeFileAbsolute(replay_segment_path, zeros);

    try std.testing.expectError(
        error.CorruptLsmWal,
        iterateReplayFrom(storage.storage(), std.testing.allocator, root_dir, 1),
    );
    try std.testing.expectEqual(original_len, try storage.storage().fileSize(replay_segment_path));
}

test "lsm wal records main replay segment sequence floors" {
    var storage = storage_io.MemoryStorage.init(std.testing.allocator);
    defer storage.deinit();
    const root_dir = "/wal-committed-segment-floor-test";
    try storage.storage().createDirPath(root_dir);

    _ = try appendReplay(
        storage.storage(),
        std.testing.allocator,
        root_dir,
        1,
        "one",
        false,
        .{ .segment_bytes = 28 },
    );
    _ = try appendReplay(
        storage.storage(),
        std.testing.allocator,
        root_dir,
        2,
        "two",
        false,
        .{ .segment_bytes = 28 },
    );
    _ = try appendReplay(
        storage.storage(),
        std.testing.allocator,
        root_dir,
        3,
        "three",
        false,
        .{ .segment_bytes = 28 },
    );

    try std.testing.expectEqual(@as(u64, 1), try replayMainWalStartSegment(storage.storage(), std.testing.allocator, root_dir, 1));
    try std.testing.expectEqual(@as(u64, 2), try replayMainWalStartSegment(storage.storage(), std.testing.allocator, root_dir, 2));
    try std.testing.expectEqual(@as(u64, 3), try replayMainWalStartSegment(storage.storage(), std.testing.allocator, root_dir, 3));
}

test "lsm wal records dedicated replay segment sequence floors" {
    var storage = storage_io.MemoryStorage.init(std.testing.allocator);
    defer storage.deinit();
    const root_dir = "/wal-dedicated-committed-segment-floor-test";
    try storage.storage().createDirPath(root_dir);

    _ = try appendReplay(
        storage.storage(),
        std.testing.allocator,
        root_dir,
        1,
        "one",
        false,
        .{ .segment_bytes = 28 },
    );
    _ = try appendReplay(
        storage.storage(),
        std.testing.allocator,
        root_dir,
        2,
        "two",
        false,
        .{ .segment_bytes = 28 },
    );
    _ = try appendReplay(
        storage.storage(),
        std.testing.allocator,
        root_dir,
        3,
        "three",
        false,
        .{ .segment_bytes = 28 },
    );

    try std.testing.expectEqual(@as(u64, 1), try replayStartSegment(storage.storage(), std.testing.allocator, root_dir, 1));
    try std.testing.expectEqual(@as(u64, 2), try replayStartSegment(storage.storage(), std.testing.allocator, root_dir, 2));
    try std.testing.expectEqual(@as(u64, 3), try replayStartSegment(storage.storage(), std.testing.allocator, root_dir, 3));
}

test "lsm wal replays state and replay rows from shared wal segments" {
    var storage = storage_io.MemoryStorage.init(std.testing.allocator);
    defer storage.deinit();
    const root_dir = "/wal-mixed-test";
    try storage.storage().createDirPath(root_dir);

    var state: State = .{};
    defer state.deinit(std.testing.allocator);
    try state.upsert(std.testing.allocator, .{ .name = "docs" }, "doc:a", "A", false);

    _ = try appendReplay(
        storage.storage(),
        std.testing.allocator,
        root_dir,
        1,
        "first",
        false,
        .{ .segment_bytes = 64 },
    );
    _ = try appendStateWithOptions(storage.storage(), std.testing.allocator, root_dir, &state, false, .{ .segment_bytes = 64 });

    var replayed: State = .{};
    defer replayed.deinit(std.testing.allocator);
    const replay_stats = try replayIntoMutable(storage.storage(), std.testing.allocator, root_dir, &replayed);
    try std.testing.expectEqual(@as(u64, 1), replay_stats.records);
    try std.testing.expectEqual(@as(u64, 1), replay_stats.entries);
    try std.testing.expectEqualStrings("A", try replayed.get(.{ .name = "docs" }, "doc:a"));

    const entries = try iterateReplayFrom(storage.storage(), std.testing.allocator, root_dir, 1);
    defer {
        for (entries) |*entry| entry.deinit(std.testing.allocator);
        std.testing.allocator.free(entries);
    }
    try std.testing.expectEqual(@as(usize, 1), entries.len);
    try std.testing.expectEqual(@as(u64, 1), entries[0].sequence);
    try std.testing.expectEqualStrings("first", entries[0].payload);
}

test "lsm wal protected state and changefeed authenticate lengths, payloads and locations" {
    const a = std.testing.allocator;
    var memory = storage_io.MemoryStorage.init(a);
    defer memory.deinit();
    const storage = memory.storage();
    const root = "/protected-wal";
    try storage.createDirPath(root);
    var protection = Protection.initForStore(std.testing.io, &(@as([32]u8, @splat(0xa7))), @splat(0x35));
    defer protection.deinit();

    var state = State{};
    defer state.deinit(a);
    const marker = "sensitive-directory-row-value";
    try state.upsert(a, .{}, "sensitive-directory-key", marker, false);
    const admitted = encodedStateRecordLenWithProtection(&state, &protection);
    for ([_]usize{ encodedStateRecordLen(&state), admitted - 1, admitted + 1 }) |bad| {
        try std.testing.expectError(error.BufferTooSmall, appendStateWithOptions(storage, a, root, &state, true, .{
            .protection = &protection,
            .admitted_record_bytes = bad,
        }));
    }
    const options = AppendOptions{ .protection = &protection, .admitted_record_bytes = admitted };
    const size = try appendStateWithOptions(storage, a, root, &state, true, options);
    try std.testing.expectEqual(encodedStateRecordLenWithProtection(&state, &protection), size);
    protection.write_suite = .aes256_gcm;
    _ = try appendStateWithOptions(storage, a, root, &state, true, options);
    const path = try segmentPathAlloc(a, root, 1);
    defer a.free(path);
    const bytes = try storage.readFileAlloc(a, path, 1 << 20);
    defer a.free(bytes);
    try std.testing.expectEqual(@backingInt(cipher.Suite.aes256_gcm), std.mem.readInt(u16, bytes[4..6], .little));
    try std.testing.expectEqual(@backingInt(cipher.Suite.aes256_gcm), std.mem.readInt(u16, bytes[size + 4 ..][0..2], .little));
    try std.testing.expect(std.mem.indexOf(u8, bytes, marker) == null);
    try std.testing.expect(std.mem.indexOf(u8, bytes, "sensitive-directory-key") == null);
    try std.testing.expect(!std.mem.eql(u8, bytes[8..32], bytes[size..][8..32]));
    var restored = State{};
    defer restored.deinit(a);
    const reader = ReplayWorkingSetOptions{ .protection = &protection };
    const result = try replayIntoMutableWithHooksAndOptions(storage, a, root, &restored, null, reader);
    try std.testing.expectEqual(@as(u64, 2), result.records);
    try std.testing.expectEqualStrings(marker, try restored.get(.{}, "sensitive-directory-key"));
    try std.testing.expectError(error.LsmWalKeyRequired, replayIntoMutable(storage, a, root, &restored));

    for ([_]usize{ 8, 32, 44, cipher.header_len, size - 1, size + 32, bytes.len - 1 }) |index| {
        bytes[index] ^= 1;
        try storage.writeFileAbsolute(path, bytes);
        try std.testing.expectError(error.AuthenticationFailed, replayIntoMutableWithHooksAndOptions(storage, a, root, &restored, null, reader));
        bytes[index] ^= 1;
    }
    try storage.writeFileAbsolute(path, bytes[0..size]);
    try storage.appendFileAbsolute(a, path, "AX", true);
    try std.testing.expectError(error.CorruptLsmWal, replayIntoMutableWithHooksAndOptions(storage, a, root, &restored, null, reader));
    try storage.writeFileAbsolute(path, bytes[size..]);
    try std.testing.expectError(error.AuthenticationFailed, replayIntoMutableWithHooksAndOptions(storage, a, root, &restored, null, reader));
    bytes[size + 4] = 2;
    try storage.writeFileAbsolute(path, bytes[0 .. size + 5]);
    try std.testing.expectError(error.UnsupportedLsmWalVersion, replayIntoMutableWithHooksAndOptions(storage, a, root, &restored, null, reader));
    bytes[size + 4] = @backingInt(cipher.Suite.aes256_gcm);
    try storage.writeFileAbsolute(path, bytes[0 .. bytes.len - 1]);
    const torn = try replayIntoMutableWithHooksAndOptions(storage, a, root, &restored, null, reader);
    try std.testing.expectEqual(@as(u64, size), torn.torn_tail.?.valid_bytes);
    try std.testing.expectError(error.LsmWalKeyRequired, repairSegmentTail(storage, a, root, 1, torn.torn_tail.?.valid_bytes));
    try repairSegmentTailWithProtection(storage, a, root, 1, torn.torn_tail.?.valid_bytes, &protection);

    const Collector = struct {
        count: usize = 0,
        fn visit(self: *@This(), seq: u64, payload: []const u8) !void {
            self.count += 1;
            try std.testing.expectEqual(@as(u64, self.count), seq);
            try std.testing.expectEqualStrings(marker, payload);
        }
    };
    const small = AppendOptions{ .protection = &protection, .segment_bytes = 1 };
    _ = try appendReplay(storage, a, root, 1, marker, true, small);
    protection.write_suite = .aes256_gcm;
    _ = try appendReplay(storage, a, root, 2, marker, true, small);
    var seen = Collector{};
    try forEachReplayWithProtection(storage, a, root, 1, 0, &protection, &seen, Collector.visit);
    try std.testing.expectEqual(@as(usize, 2), seen.count);
    const change_path = try replaySegmentPathAlloc(a, root, 1);
    defer a.free(change_path);
    const change = try storage.readFileAlloc(a, change_path, 1024);
    defer a.free(change);
    try std.testing.expect(std.mem.indexOf(u8, change, marker) == null);
    // A valid changefeed record cannot be moved into the main log, even with
    // the same scope, segment number, offset and data key.
    try storage.writeFileAbsolute(path, change);
    try std.testing.expectError(error.AuthenticationFailed, replayIntoMutableWithHooksAndOptions(storage, a, root, &restored, null, reader));
    protection.scope_id[0] ^= 1;
    try std.testing.expectError(error.AuthenticationFailed, forEachReplayWithProtection(storage, a, root, 1, 0, &protection, &seen, Collector.visit));
}

test "lsm wal protected key gate survives reset and detects missing controls" {
    const a = std.testing.allocator;
    var memory = storage_io.MemoryStorage.init(a);
    defer memory.deinit();
    const storage = memory.storage();
    const root = "/wal-gate";
    try storage.createDirPath(root);
    const table_key: [32]u8 = @splat(0x12);
    var key = Protection.initForStore(std.testing.io, &table_key, @splat(1));
    defer key.deinit();
    var sibling = Protection.initForStore(std.testing.io, &table_key, @splat(2));
    defer sibling.deinit();
    try std.testing.expect(!std.mem.eql(u8, &key.key, &sibling.key));
    try admitProtection(storage, a, root, &key, true);
    try resetWithProtection(storage, a, root, &key);
    const index = try storage.readFileAlloc(a, root ++ "/wal/index", 256);
    defer a.free(index);
    try std.testing.expect(index.len != control_pair_len);
    try std.testing.expectError(error.LsmWalKeyRequired, reset(storage, a, root));
    try std.testing.expectError(error.AuthenticationFailed, admitProtection(storage, a, root, &sibling, false));
    try storage.deleteFileAbsolute(root ++ "/wal/index");
    try std.testing.expectError(error.LsmWalKeyRequired, admitProtection(storage, a, root, null, true));
    try std.testing.expectError(error.LsmWalProtectionMissing, admitProtection(storage, a, root, &key, true));
    try storage.writeFileAbsolute(root ++ "/wal/index", index);
    try storage.deleteFileAbsolute(root ++ "/wal.protection");
    try std.testing.expectError(error.LsmWalProtectionMissing, admitProtection(storage, a, root, &key, true));

    const interrupted = "/wal-gate-interrupted";
    try storage.createDirPath(interrupted ++ "/wal");
    try storage.writeFileAbsolute(interrupted ++ "/wal.protection", &key.indexTag(0, 0));
    try storage.writeFileAbsolute(interrupted ++ "/wal/index.tmp-123", "incomplete control");
    try admitProtection(storage, a, interrupted, &key, true);
    try admitProtection(storage, a, interrupted, &key, false);
    try std.testing.expectError(error.LsmWalKeyRequired, admitProtection(storage, a, interrupted, null, false));

    const legacy = "/wal-gate-legacy";
    try storage.createDirPath(legacy);
    try reset(storage, a, legacy);
    try std.testing.expectError(error.LsmWalMigrationRequired, admitProtection(storage, a, legacy, &key, true));
    try std.testing.expectError(error.FileNotFound, storage.fileSize(legacy ++ "/wal.protection"));
}

test "directory encryption refuses truncated controls and enrollment over existing runs" {
    const a = std.testing.allocator;
    var memory = storage_io.MemoryStorage.init(a);
    defer memory.deinit();
    const storage = memory.storage();
    const root = "/directory-protection";
    try storage.createDirPath(root);
    var directory = Protection.initForDirectory(std.testing.io, &@splat(31), @splat(19));
    defer directory.deinit();
    var wal_only = Protection.initForStore(std.testing.io, &@splat(31), @splat(19));
    defer wal_only.deinit();
    try admitProtection(storage, a, root, &directory, true);
    const marker = directory.runMarker();
    for ([_][]const u8{ marker[0..32], marker[32..] }) |half| {
        try storage.writeFileAbsolute(root ++ "/wal.protection", half);
        try std.testing.expectError(error.AuthenticationFailed, admitProtection(storage, a, root, &wal_only, true));
        try std.testing.expectError(error.LsmProtectionModeMismatch, admitProtection(storage, a, root, &directory, true));
    }
    try storage.writeFileAbsolute(root ++ "/wal.protection", &wal_only.indexTag(0, 0));
    try std.testing.expectError(error.AuthenticationFailed, admitProtection(storage, a, root, &wal_only, true));
    try storage.deleteFileAbsolute(root ++ "/wal.protection");
    try std.testing.expectError(error.LsmWalProtectionMissing, admitProtection(storage, a, root, &directory, true));
    try storage.writeFileAbsolute(root ++ "/wal.protection", &marker);
    try admitProtection(storage, a, root, &directory, false);

    const legacy = "/unprotected-runs";
    try storage.createDirPath(legacy ++ "/runs");
    try storage.writeFileAbsolute(legacy ++ "/runs/1.tbl", "retained run");
    try std.testing.expectError(error.LsmRunMigrationRequired, admitProtection(storage, a, legacy, &directory, true));
    try std.testing.expectError(error.FileNotFound, storage.fileSize(legacy ++ "/wal.protection"));
    try std.testing.expectEqual(@as(u64, 12), try storage.fileSize(legacy ++ "/runs/1.tbl"));
}

test "lsm wal protected mixed and dedicated changefeeds span read windows and reject a torn closed segment" {
    const a = std.testing.allocator;
    var memory = storage_io.MemoryStorage.init(a);
    defer memory.deinit();
    const storage = memory.storage();
    const root = "/mixed-protected-stream";
    try storage.createDirPath(root);
    const table_key: [32]u8 = @splat(0x46);
    var key = Protection.initForStore(std.testing.io, &table_key, @splat(0x21));
    defer key.deinit();
    const payload = try a.alloc(u8, replay_chunk_bytes + 17);
    defer a.free(payload);
    @memset(payload, 'z');
    payload[payload.len - 1] = '!';
    const Visitor = struct {
        count: u64 = 0,
        expected: []const u8,
        fn visit(self: *@This(), sequence: u64, value: []const u8) !void {
            self.count += 1;
            try std.testing.expectEqual(self.count, sequence);
            try std.testing.expectEqualSlices(u8, self.expected, value);
        }
    };
    // Old mixed layouts place changefeed frames after state frames in the
    // main segment. Only one decode window fits in the read buffer.
    var state = State{};
    defer state.deinit(a);
    try state.upsert(a, .{}, "k", "v", false);
    const pos = try appendStateWithOptions(storage, a, root, &state, true, .{ .protection = &key });
    const mixed_path = try segmentPathAlloc(a, root, 1);
    defer a.free(mixed_path);
    const frame = try a.alloc(u8, cipher.overhead + payload.len);
    defer a.free(frame);
    @memcpy(frame[cipher.header_len..][0..payload.len], payload);
    try cipher.seal(&key, .{ .lane = .main, .segment = 1, .offset = pos }, replay_record_magic, 1, frame);
    try storage.appendFileAbsolute(a, mixed_path, frame, true);
    var seen = Visitor{ .expected = payload };
    var pending: std.ArrayListUnmanaged(u8) = .empty;
    defer pending.deinit(scratchAllocator(a));
    var stats = ReplayStreamStats{};
    try replayRecordsFromMainWal(storage, a, &pending, mixed_path, 1, true, &key, 1, 0, &seen, Visitor.visit, &stats);
    try std.testing.expectEqual(@as(u64, 1), seen.count);

    const small = AppendOptions{ .protection = &key, .segment_bytes = 1 };
    for (1..3) |seq| _ = try appendReplay(storage, a, root, seq, payload, true, small);
    seen.count = 0;
    try forEachReplayWithProtection(storage, a, root, 1, 0, &key, &seen, Visitor.visit);
    try std.testing.expectEqual(@as(u64, 2), seen.count);
    const first = try replaySegmentPathAlloc(a, root, 1);
    defer a.free(first);
    const truncated = try storage.readFileRangeAlloc(a, first, 0, cipher.header_len + payload.len);
    defer a.free(truncated);
    try storage.writeFileAbsolute(first, truncated);
    seen.count = 0;
    try std.testing.expectError(error.CorruptLsmWal, forEachReplayWithProtection(storage, a, root, 1, 0, &key, &seen, Visitor.visit));
    try std.testing.expectEqual(@as(u64, 0), seen.count);
}

test "lsm wal protected changefeed publishes exactly the authenticated byte extent across retry and rotation" {
    const a = std.testing.allocator;
    var memory = storage_io.MemoryStorage.init(a);
    defer memory.deinit();
    const storage = memory.storage();
    const root = "/committed-changefeed";
    try storage.createDirPath(root);
    const table_key: [32]u8 = @splat(0x7a);
    var key = Protection.initForStore(std.testing.io, &table_key, @splat(1));
    defer key.deinit();
    const options = AppendOptions{ .protection = &key };
    const one = try appendReplay(storage, a, root, 1, "x", true, options);
    const first = try replaySegmentPathAlloc(a, root, 1);
    defer a.free(first);
    // Simulate a crash after a complete second frame reaches disk but before
    // the replay index publishes it. Readers cannot observe this value.
    var stale: [cipher.overhead + 1]u8 = undefined;
    stale[cipher.header_len] = 'y';
    try cipher.seal(&key, .{ .lane = .changefeed, .segment = 1, .offset = one }, replay_record_magic, 2, &stale);
    try storage.appendFileAbsolute(a, first, &stale, true);
    const Visitor = struct {
        count: u64 = 0,
        fn visit(self: *@This(), sequence: u64, value: []const u8) !void {
            self.count += 1;
            try std.testing.expectEqual(self.count, sequence);
            try std.testing.expectEqualStrings("x", value);
        }
    };
    var seen = Visitor{};
    try forEachReplayWithProtection(storage, a, root, 1, 0, &key, &seen, Visitor.visit);
    try std.testing.expectEqual(@as(u64, 1), seen.count);
    _ = try appendReplay(storage, a, root, 2, "x", true, options);
    try std.testing.expectEqual(@as(u64, 2 * one), try storage.fileSize(first));
    try std.testing.expectError(error.InvalidLsmWalSequence, appendReplay(storage, a, root, 2, "x", true, options));
    const next = try replaySegmentPathAlloc(a, root, 2);
    defer a.free(next);
    try storage.writeFileAbsolute(next, stale[0..17]);
    _ = try appendReplay(storage, a, root, 3, "x", true, .{ .protection = &key, .segment_bytes = 1 });
    seen.count = 0;
    try forEachReplayWithProtection(storage, a, root, 1, 0, &key, &seen, Visitor.visit);
    try std.testing.expectEqual(@as(u64, 3), seen.count);
    for ([_][]const u8{ root ++ "/wal/replay.segments", root ++ "/wal/replay-main.segments" }) |path| {
        try std.testing.expectError(error.FileNotFound, storage.fileSize(path));
        try storage.writeFileAbsolute(path, "unused");
    }
    for (1..5) |start| {
        seen.count = start - 1;
        try forEachReplayWithProtection(storage, a, root, start, 0, &key, &seen, Visitor.visit);
        try std.testing.expectEqual(@as(u64, 3), seen.count);
    }
    // Removal at an exact frame boundary still leaves a valid prefix.
    const full = try storage.readFileAlloc(a, first, 4096);
    defer a.free(full);
    try storage.writeFileAbsolute(first, full[0..one]);
    seen.count = 1;
    try std.testing.expectError(error.CorruptLsmWal, forEachReplayWithProtection(storage, a, root, 2, 0, &key, &seen, Visitor.visit));
    try std.testing.expectEqual(@as(u64, 1), seen.count);
    try storage.writeFileAbsolute(first, full);
    try std.testing.expectError(error.InvalidLsmWalSequence, truncateReplayUpToWithProtection(storage, a, root, std.math.maxInt(u64), &key));
    try storage.writeFileAbsolute(next, stale[0..1]);
    seen.count = 0;
    try std.testing.expectError(error.CorruptLsmWal, forEachReplayWithProtection(storage, a, root, 1, 0, &key, &seen, Visitor.visit));
    try std.testing.expectError(error.CorruptLsmWal, appendReplay(storage, a, root, 4, "x", true, options));
    try storage.deleteFileAbsolute(root ++ "/wal/replay.index");
    try std.testing.expectError(error.LsmWalProtectionMissing, forEachReplayWithProtection(storage, a, root, 1, 0, &key, &seen, Visitor.visit));
}

test "lsm retained WAL audit verifies AES in both lanes and rejects damaged records" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const directory = @import("../../common/directory_key.zig");
    const backup_files = @import("../../common/backup_files.zig");
    const Keyring = @import("../../common/secret_keyring.zig").Keyring;
    var temp = std.testing.tmpDir(.{});
    defer temp.cleanup();
    try temp.dir.writeFile(io, .{ .sub_path = "keys.json", .data =
        \\{"active":"retained","keys":[{"id":"retained","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });
    const key_path = try temp.dir.realPathFileAlloc(io, "keys.json", a);
    defer a.free(key_path);
    var ring: Keyring = .{ .alloc = a, .io = io, .path = key_path };
    const managed: directory.Managed = .{ .io = io, .provider = ring.provider(), .owner = "retained-wal-owner" };
    var material = try directory.Material.create(io);
    defer material.deinit();
    const wrapped = try material.wrap(a, io, managed);
    defer a.free(wrapped);
    try temp.dir.writeFile(io, .{ .sub_path = directory.basename, .data = wrapped });
    const envelope = try temp.dir.realPathFileAlloc(io, directory.basename, a);
    defer a.free(envelope);
    const output = try temp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(output);
    const retained = try std.fs.path.join(a, &.{ output, "segment.log" });
    defer a.free(retained);
    var key = Protection.initForManaged(io, &material);
    defer key.deinit();
    var memory = storage_io.MemoryStorage.init(a);
    defer memory.deinit();
    const storage = memory.storage();
    const root = "/retained-wal";
    try storage.createDirPath(root);
    var state: State = .{};
    defer state.deinit(a);
    try state.upsert(a, .{}, "record", "value", false);
    for (1..3) |sequence| {
        _ = try appendStateWithOptions(storage, a, root, &state, true, .{ .protection = &key });
        _ = try appendReplay(storage, a, root, sequence, "value", true, .{ .protection = &key });
    }
    for ([_]Lane{ .main, .changefeed }) |lane| {
        const path = if (lane == .main) try segmentPathAlloc(a, root, 1) else try replaySegmentPathAlloc(a, root, 1);
        defer a.free(path);
        const wire = try storage.readFileAlloc(a, path, 4096);
        defer a.free(wire);
        try temp.dir.writeFile(io, .{ .sub_path = "segment.log", .data = wire });
        var request: backup_files.DirectoryWalSegment = .{
            .path = retained,
            .envelope = envelope,
            .owner = managed.owner,
            .keyring = key_path,
            .lane = lane,
            .segment = 1,
        };
        const report = try backup_files.verifyDirectoryWalSegment(a, io, request, 4096);
        defer a.free(report);
        const parsed = try std.json.parseFromSlice(std.json.Value, a, report, .{});
        defer parsed.deinit();
        try std.testing.expectEqual(@as(i64, 2), parsed.value.object.get("aes256_gcm_records").?.integer);
        try std.testing.expect(!parsed.value.object.contains("xchacha20_poly1305_records"));
        var digest: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(wire, &digest, .{});
        try std.testing.expectEqualStrings(&std.fmt.bytesToHex(digest, .lower), parsed.value.object.get("sha256").?.string);
        request.segment = 2;
        try std.testing.expectError(error.AuthenticationFailed, backup_files.verifyDirectoryWalSegment(a, io, request, 4096));
        request.segment = 1;
        try temp.dir.writeFile(io, .{ .sub_path = "segment.log", .data = wire[0 .. wire.len - 1] });
        try std.testing.expectError(error.CorruptLsmWal, backup_files.verifyDirectoryWalSegment(a, io, request, 4096));
        wire[wire.len - 1] ^= 1;
        try temp.dir.writeFile(io, .{ .sub_path = "segment.log", .data = wire });
        try std.testing.expectError(error.AuthenticationFailed, backup_files.verifyDirectoryWalSegment(a, io, request, 4096));
    }
}

test "lsm wal protected retirement checkpoint gates recovery retention and sync" {
    const a = std.testing.allocator;
    var memory = storage_io.MemoryStorage.init(a);
    defer memory.deinit();
    const storage = memory.storage();
    const root = "/wal-protected-retirement";
    try storage.createDirPath(root);
    var key = Protection.initForStore(std.testing.io, &@splat(1), @splat(2));
    defer key.deinit();
    var other = Protection.initForStore(std.testing.io, &@splat(1), @splat(3));
    defer other.deinit();
    const options: AppendOptions = .{ .protection = &key, .segment_bytes = 1 };
    var state: State = .{};
    defer state.deinit(a);
    try state.upsert(a, .{}, "one", "data", false);
    _ = try appendStateWithOptions(storage, a, root, &state, true, options);
    try state.upsert(a, .{}, "two", "more", false);
    _ = try appendStateWithOptions(storage, a, root, &state, true, options);
    try retireCoveredSegmentsWithProtection(storage, a, root, 1, &key);
    const valid = try snapshotRetentionWithProtection(storage, a, root, &key);
    try std.testing.expectEqual(@as(u64, 2), valid.oldest_retained_segment);
    try std.testing.expectEqual(@as(u64, 1), valid.segments);
    _ = try syncCurrentStateWithProtection(storage, a, root, &key);
    try std.testing.expectError(error.LsmWalKeyRequired, syncCurrentState(storage, a, root));
    try std.testing.expectError(error.AuthenticationFailed, syncCurrentStateWithProtection(storage, a, root, &other));
    try std.testing.expectError(error.LsmWalKeyRequired, readCheckpointIndex(storage, a, root));

    const retired: CheckpointIndex = .{ .oldest_retained_segment = 2, .covered_through_segment = 1 };
    try writeBoundCheckpointIndex(storage, a, root, retired, &other);
    var restored: State = .{};
    defer restored.deinit(a);
    try std.testing.expectError(error.AuthenticationFailed, replayIntoMutableWithHooksAndOptions(storage, a, root, &restored, null, .{ .protection = &key }));
    try std.testing.expectEqual(@as(usize, 0), restored.entryCount());
    try std.testing.expectError(error.AuthenticationFailed, snapshotRetentionWithProtection(storage, a, root, &key));
    try std.testing.expectError(error.AuthenticationFailed, retireCoveredSegmentsWithProtection(storage, a, root, 1, &key));

    try writeCheckpointIndex(storage, a, root, retired);
    try std.testing.expectError(error.UnsupportedLsmWalVersion, readBoundCheckpointIndex(storage, a, root, &key));
    try writeCheckpointIndex(storage, a, root, .{ .oldest_retained_segment = 1, .covered_through_segment = 0 });
    try std.testing.expectError(error.UnsupportedLsmWalVersion, replayIntoMutableWithHooksAndOptions(storage, a, root, &restored, null, .{ .protection = &key }));
    try std.testing.expectEqual(@as(usize, 0), restored.entryCount());
}

test "lsm wal protected control receipts require the original scope and seek across rotations" {
    const a = std.testing.allocator;
    var memory = storage_io.MemoryStorage.init(a);
    defer memory.deinit();
    const storage = memory.storage();
    const root = "/protected-seek";
    try storage.createDirPath(root);
    const data_key: [32]u8 = @splat(41);
    var key = Protection.initForStore(std.testing.io, &data_key, @splat(17));
    defer key.deinit();
    var other = Protection.initForStore(std.testing.io, &data_key, @splat(18));
    defer other.deinit();
    try resetWithProtection(storage, a, root, &key);
    for (1..14) |sequence| _ = try appendReplay(storage, a, root, sequence, "v", true, .{ .protection = &key, .segment_bytes = 2 * (cipher.overhead + 1) });
    for ([_]RetainedControl{ .wal_current, .wal_checkpoint, .wal_replay }, [_][]const u8{ wal_index_file_name, wal_checkpoint_file_name, replay_index_file_name }) |kind, name| {
        const path = try std.fs.path.join(a, &.{ root, wal_dir_name, name });
        defer a.free(path);
        const bytes = try storage.readFileAlloc(a, path, 100);
        defer a.free(bytes);
        try kind.verify(&key, bytes);
        try std.testing.expectError(error.AuthenticationFailed, kind.verify(&other, bytes));
        try std.testing.expectError(error.CorruptLsmWalIndex, kind.verify(&key, bytes[1..]));
    }
    const Visitor = struct {
        next: u64,
        fn visit(self: *@This(), sequence: u64, value: []const u8) !void {
            try std.testing.expectEqual(self.next, sequence);
            try std.testing.expectEqualStrings("v", value);
            self.next += 1;
        }
    };
    try truncateReplayUpToWithProtection(storage, a, root, 7, &key);
    for (0..16) |start| {
        var visitor = Visitor{ .next = @max(8, start) };
        try forEachReplayWithProtection(storage, a, root, start, 0, &key, &visitor, Visitor.visit);
        try std.testing.expectEqual(@as(u64, @max(14, start)), visitor.next);
    }
}
