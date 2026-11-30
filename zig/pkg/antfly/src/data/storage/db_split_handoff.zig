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
const data_store = @import("raft_apply_store.zig");
const data_raft_batch = @import("../raft_batch.zig");
const fs_paths = @import("antfly_runtime_fs").fs_paths;
const threaded_io_limits = @import("antfly_runtime_fs").threaded_io_limits;
const shard_state_store = @import("shard_state_store.zig");
const internal_keys = @import("antfly_local_sources").storage_internal_keys;
const shard_mod = @import("antfly_local_sources").storage_shard;
const db_mod = @import("antfly_source_root").antfly_sources.physical_db;
const doc_identity = @import("antfly_local_sources").storage_db_doc_identity;
const db_types = @import("antfly_local_sources").storage_db_types;
const range_state = @import("antfly_local_sources").storage_db_range_state;
const merge_state = @import("antfly_local_sources").storage_db_merge_state;
const raft_state_machine = @import("../../raft/state_machine/mod.zig");
const range_transition = @import("range_transition.zig");

pub const DestinationConfig = struct {
    root_dir: []const u8,
    db: db_mod.OpenOptions = .{},
};

pub const BorrowedDestinationDb = struct {
    db: *db_mod.DB,
    ctx: *anyopaque,
    release_fn: *const fn (*anyopaque) void,

    pub fn release(self: BorrowedDestinationDb) void {
        self.release_fn(self.ctx);
    }
};

pub const SyncConfig = struct {
    transition_id: u64 = 1,
    attempt_epoch: u64 = 1,
    source_root_dir: []const u8,
    dest_root_dir: []const u8,
    source_group_id: u64,
    dest_group_id: u64,
    source: data_store.RaftApplyStoreConfig = .{ .root_dir = "" },
    source_store: ?*data_store.RaftApplyStore = null,
    dest: DestinationConfig = .{ .root_dir = "" },
    dest_db: ?*db_mod.DB = null,
    /// Optional durable source-side acknowledgement used by distributed
    /// handoff, where the source leader need not host a destination replica.
    progress_db: ?*db_mod.DB = null,
    /// Optional lease that keeps source writes and topology transition work
    /// mutually exclusive for the lifetime of one transition action.
    source_lease: ?BorrowedDestinationDb = null,
    dest_lease: ?BorrowedDestinationDb = null,
};

pub fn observeSplitStatus(alloc: std.mem.Allocator, cfg: SyncConfig) !SplitSyncStatus {
    var owned_source: ?data_store.RaftApplyStore = null;
    defer if (owned_source) |*source| source.deinit();
    const source = cfg.source_store orelse source: {
        owned_source = try data_store.RaftApplyStore.init(alloc, cfg.source);
        break :source &owned_source.?;
    };
    const source_state = try source.currentSplitState(alloc, cfg.source_group_id);
    defer if (source_state) |state| shard_state_store.freeSplitState(alloc, state);
    if (source_state) |state| try validateActiveSplitDestination(state, cfg.transition_id, cfg.attempt_epoch, cfg.dest_group_id);
    const source_terminal = try source.currentSplitTerminal(alloc, cfg.source_group_id);
    defer if (source_terminal) |terminal| shard_state_store.freeSplitTerminal(alloc, terminal);
    const matching_terminal = if (source_state == null and source_terminal != null) terminal: {
        const terminal = source_terminal.?;
        if (cfg.attempt_epoch < terminal.attempt_epoch) return error.StaleSplitAttempt;
        if (cfg.attempt_epoch > terminal.attempt_epoch) break :terminal null;
        try shard_state_store.validateSplitTerminalIdentity(
            terminal,
            cfg.transition_id,
            cfg.attempt_epoch,
            cfg.dest_group_id,
            null,
        );
        break :terminal terminal.outcome;
    } else null;

    var owned_dest: ?db_mod.DB = null;
    defer if (owned_dest) |*dest| dest.close();
    var dest_db = cfg.dest_db;
    if (cfg.progress_db == null and dest_db == null) {
        var dest_opts = cfg.dest.db;
        dest_opts.open_mode = .status_only;
        dest_opts.start_index_workers = false;
        owned_dest = try db_mod.DB.open(alloc, cfg.dest_root_dir, dest_opts);
        dest_db = &owned_dest.?;
    }
    if (dest_db) |db| try validateConfiguredDestinationIdentityNamespace(cfg.dest.db.identity_namespace, db);

    const progress_db = cfg.progress_db orelse dest_db orelse return error.MissingSplitProgressStore;
    const bootstrap_marker = try progress_db.getSplitBootstrapMarker(alloc);
    const bootstrapped = if (bootstrap_marker) |marker|
        marker.transition_id == cfg.transition_id and
            marker.attempt_epoch == cfg.attempt_epoch and
            marker.source_group_id == cfg.source_group_id and
            marker.destination_group_id == cfg.dest_group_id and
            marker.bootstrap_complete
    else
        false;
    const source_seq = try source.currentSplitDeltaSequence(alloc, cfg.source_group_id);
    const dest_seq = try progress_db.getSplitDeltaFinalSeq(alloc);
    if (matching_terminal) |outcome| {
        return range_transition.completedSplitStatus(outcome == .finalized, source_seq, dest_seq);
    }
    // No active source state is the prepare trigger for a successor. The
    // controller uses the record's split coordinates to issue the fenced
    // prepare command; the source epoch rejects stale predecessors.
    const source_phase = if (source_state) |state| state.phase else null;
    const derived = range_transition.deriveSplitStatus(source_phase, bootstrapped, source_seq, dest_seq);
    return .{
        .phase = derived.phase,
        .source_split_phase = derived.source_split_phase orelse switch (derived.phase) {
            .finalized, .rolled_back => .none,
            else => null,
        },
        .bootstrapped = derived.bootstrapped,
        .replay_required = derived.replay_required,
        .replay_caught_up = derived.replay_caught_up,
        .cutover_ready = derived.cutover_ready,
        .destination_ready_for_reads = derived.destination_ready_for_reads,
        .source_delta_sequence = derived.source_delta_sequence,
        .dest_delta_sequence = derived.dest_delta_sequence,
    };
}

fn validateConfiguredDestinationIdentityNamespace(expected: ?doc_identity.Namespace, db: *const db_mod.DB) !void {
    const namespace = expected orelse return;
    if (!db.core.identity_namespace.eql(namespace)) return error.DocIdentityNamespaceMismatch;
}

fn validateActiveSplitDestination(state: shard_state_store.AppliedSplitState, transition_id: u64, attempt_epoch: u64, destination_group_id: u64) !void {
    if (state.phase == .none) return;
    try shard_state_store.validateSplitIdentity(state, transition_id, attempt_epoch, destination_group_id, null);
}

pub const MergeConfig = struct {
    transition_id: u64 = 0,
    donor_root_dir: []const u8,
    receiver_root_dir: []const u8,
    donor_group_id: u64,
    receiver_group_id: u64,
    donor: data_store.RaftApplyStoreConfig = .{ .root_dir = "" },
    donor_db: db_mod.OpenOptions = .{},
    donor_store: ?*data_store.RaftApplyStore = null,
    receiver: DestinationConfig = .{ .root_dir = "" },
    receiver_db: ?*db_mod.DB = null,
    donor_lease: ?BorrowedDestinationDb = null,
    receiver_lease: ?BorrowedDestinationDb = null,
    receiver_identity_reassignment_namespace: ?doc_identity.Namespace = null,
};

const merge_state_key = merge_state.key;
const MergeLifecyclePhase = merge_state.Phase;
const PersistedMergeState = merge_state.State;

pub const SplitTransitionPhase = range_transition.TransitionPhase;

pub const Destination = struct {
    alloc: std.mem.Allocator,
    io_impl: std.Io.Threaded,
    root_dir: []u8,
    db: *db_mod.DB,
    owned_db: ?*db_mod.DB,
    borrowed_lease: ?BorrowedDestinationDb,

    pub fn init(alloc: std.mem.Allocator, cfg: DestinationConfig) !Destination {
        return try initWithCreateRoot(alloc, cfg, true);
    }

    fn initWithCreateRoot(alloc: std.mem.Allocator, cfg: DestinationConfig, create_root: bool) !Destination {
        var io_impl = threaded_io_limits.initService(alloc);
        errdefer io_impl.deinit();

        const root_dir = try alloc.dupe(u8, cfg.root_dir);
        errdefer alloc.free(root_dir);
        if (create_root) {
            try fs_paths.createDirPathPortable(io_impl.io(), root_dir);
        } else {
            try std.Io.Dir.cwd().access(io_impl.io(), root_dir, .{});
        }

        const db = try alloc.create(db_mod.DB);
        errdefer alloc.destroy(db);
        db.* = try db_mod.DB.open(alloc, root_dir, cfg.db);
        return .{
            .alloc = alloc,
            .io_impl = io_impl,
            .root_dir = root_dir,
            .db = db,
            .owned_db = db,
            .borrowed_lease = null,
        };
    }

    pub fn initBorrowed(alloc: std.mem.Allocator, root_dir_raw: []const u8, lease: BorrowedDestinationDb) !Destination {
        var io_impl = threaded_io_limits.initService(alloc);
        errdefer io_impl.deinit();
        return .{
            .alloc = alloc,
            .io_impl = io_impl,
            .root_dir = try alloc.dupe(u8, root_dir_raw),
            .db = lease.db,
            .owned_db = null,
            .borrowed_lease = lease,
        };
    }

    pub fn initReadOnly(alloc: std.mem.Allocator, root_dir_raw: []const u8) !Destination {
        return try initReadOnlyWithOptions(alloc, root_dir_raw, .{});
    }

    pub fn initReadOnlyWithOptions(alloc: std.mem.Allocator, root_dir_raw: []const u8, db_options: db_mod.OpenOptions) !Destination {
        return try initWithReadOnlyMode(alloc, root_dir_raw, db_options, .status_only);
    }

    pub fn initQueryReadOnlyWithOptions(alloc: std.mem.Allocator, root_dir_raw: []const u8, db_options: db_mod.OpenOptions) !Destination {
        return try initWithReadOnlyMode(alloc, root_dir_raw, db_options, .query_readonly);
    }

    fn initWithReadOnlyMode(
        alloc: std.mem.Allocator,
        root_dir_raw: []const u8,
        db_options: db_mod.OpenOptions,
        mode: db_mod.OpenOptions.OpenMode,
    ) !Destination {
        var read_only_options = db_options;
        read_only_options.open_mode = mode;
        read_only_options.start_index_workers = false;
        read_only_options.start_optional_runtimes = false;
        return try initWithCreateRoot(
            alloc,
            .{
                .root_dir = root_dir_raw,
                .db = read_only_options,
            },
            false,
        );
    }

    pub fn deinit(self: *Destination) void {
        if (self.owned_db) |owned| {
            owned.close();
            self.alloc.destroy(owned);
        }
        if (self.borrowed_lease) |lease| lease.release();
        self.alloc.free(self.root_dir);
        self.io_impl.deinit();
        self.* = undefined;
    }

    pub fn applyHandoff(
        self: *Destination,
        alloc: std.mem.Allocator,
        handoff: data_store.SplitHandoff,
        marker: range_state.SplitBootstrapMarker,
    ) !bool {
        if (!marker.bootstrap_complete) return error.InvalidSplitBootstrapMarker;

        const writes = try alloc.alloc(db_types.BatchWrite, handoff.entries.len);
        defer alloc.free(writes);
        for (handoff.entries, 0..) |entry, i| {
            writes[i] = .{
                .key = entry.key,
                .value = entry.value,
            };
        }
        var reservation = marker;
        reservation.bootstrap_complete = false;
        const replaced = try self.db.replaceSplitBootstrap(
            alloc,
            handoff.byte_range,
            writes,
            handoff.base_delta_sequence,
            reservation,
        );
        const completed = try self.db.completeSplitBootstrap(
            alloc,
            handoff.byte_range,
            handoff.base_delta_sequence,
            marker,
        );
        return replaced or completed;
    }

    pub fn applyMergeBootstrap(
        self: *Destination,
        alloc: std.mem.Allocator,
        donor_range: db_types.ByteRange,
        donor_entries: []const shard_state_store.AppliedDataKV,
    ) !void {
        const current_range = self.db.getRange();
        try self.db.updateRange(mergeRanges(current_range, donor_range));
        // Replace the donor-owned slice, including deletions and removed
        // artifacts. The receiver's original range is untouched.
        try self.deleteDocsInRange(alloc, donor_range);

        if (donor_entries.len > 0) {
            const writes = try alloc.alloc(db_types.BatchWrite, donor_entries.len);
            defer alloc.free(writes);
            for (donor_entries, 0..) |entry, i| {
                writes[i] = .{
                    .key = entry.key,
                    .value = entry.value,
                };
            }
            try self.db.batch(.{ .writes = writes });
        }
    }

    pub fn applyDeltas(self: *Destination, alloc: std.mem.Allocator, deltas: []const shard_mod.SplitDelta) !void {
        const current_range = self.db.getRange();
        var max_seq = try self.db.getSplitDeltaFinalSeq(alloc);

        for (deltas) |delta| {
            var write_list = std.ArrayListUnmanaged(db_types.BatchWrite).empty;
            defer write_list.deinit(alloc);
            var owned_write_keys = std.ArrayListUnmanaged([]u8).empty;
            defer {
                for (owned_write_keys.items) |key| alloc.free(key);
                owned_write_keys.deinit(alloc);
            }
            var delete_list = std.ArrayListUnmanaged([]const u8).empty;
            defer delete_list.deinit(alloc);

            for (delta.writes) |write| {
                const key = try decodeDocumentKeyAlloc(alloc, write.key);
                if (!current_range.contains(key)) {
                    alloc.free(key);
                    continue;
                }
                try owned_write_keys.append(alloc, key);
                try write_list.append(alloc, .{
                    .key = key,
                    .value = write.value,
                });
            }

            for (delta.deletes) |delete_key| {
                const key = try decodeDocumentKeyAlloc(alloc, delete_key);
                defer alloc.free(key);
                if (!current_range.contains(key)) continue;
                try delete_list.append(alloc, try alloc.dupe(u8, key));
            }

            defer for (delete_list.items) |key| alloc.free(@constCast(key));

            try self.db.batch(.{
                .writes = write_list.items,
                .deletes = delete_list.items,
            });
            max_seq = @max(max_seq, delta.sequence);
        }

        try self.db.setSplitDeltaFinalSeq(max_seq);
    }

    pub fn get(self: *Destination, alloc: std.mem.Allocator, key: []const u8) !?[]u8 {
        return try self.db.get(alloc, key);
    }

    pub fn getRange(self: *Destination) db_types.ByteRange {
        return self.db.getRange();
    }

    pub fn appliedDeltaSequence(self: *Destination, alloc: std.mem.Allocator) !u64 {
        return try self.db.getSplitDeltaFinalSeq(alloc);
    }

    pub fn loadMergeState(self: *Destination, alloc: std.mem.Allocator) !?PersistedMergeState {
        const raw = (try merge_state.loadRawAlloc(alloc, self.db.core.store)) orelse return null;
        defer alloc.free(raw);
        return try merge_state.decodeAlloc(alloc, raw);
    }

    pub fn saveMergeState(self: *Destination, alloc: std.mem.Allocator, state: PersistedMergeState) !void {
        var encoded = std.ArrayListUnmanaged(u8).empty;
        defer encoded.deinit(alloc);
        try merge_state.encode(&encoded, alloc, state);
        try self.db.core.putStoreBatch(&.{
            .{ .key = merge_state_key, .value = encoded.items },
        }, &.{merge_state.legacy_key});
    }

    pub fn deleteDocsInRange(self: *Destination, alloc: std.mem.Allocator, byte_range: db_types.ByteRange) !void {
        if (byte_range.end.len != 0 and std.mem.order(u8, byte_range.start, byte_range.end) != .lt) return error.InvalidRange;
        const lower = try internal_keys.documentRangeLowerAlloc(alloc, byte_range.start);
        defer alloc.free(lower);
        const upper = try internal_keys.documentRangeEndAlloc(alloc, byte_range.end);
        defer if (upper) |buf| alloc.free(buf);
        var after: ?[]u8 = null;
        defer if (after) |key| alloc.free(key);
        // Transition owners are quiescent/exclusively leased. Each page releases
        // its snapshot before the ordinary mutation transaction, which removes
        // primary, every index generation, identity and catalog effects together.
        // Bound physical visits too: a row with many artifacts must not turn a
        // page into an unbounded scan. Never copy or decode primary row values.
        while (true) {
            try self.io_impl.io().checkCancel();
            var arena = std.heap.ArenaAllocator.init(alloc);
            defer arena.deinit();
            const page_alloc = arena.allocator();
            var deletes: std.ArrayList([]const u8) = .empty;
            var seen_owners = std.StringHashMapUnmanaged(void).empty;
            defer seen_owners.deinit(page_alloc);
            var next: ?[]const u8 = null;
            var exhausted = true;
            {
                var read = try self.db.core.store.beginReadTxn();
                defer read.abort();
                var cursor = try read.openPhysicalCursorAdapter();
                defer cursor.close();
                var item = try cursor.seekAtOrAfter(after orelse lower);
                if (item) |entry| if (after != null and std.mem.eql(u8, entry.key, after.?)) {
                    item = try cursor.next();
                };
                var visited: usize = 0;
                var key_bytes: usize = 0;
                while (item) |entry| : (item = try cursor.next()) {
                    if (upper) |end| if (std.mem.order(u8, entry.key, end) != .lt) break;
                    if (!std.mem.startsWith(u8, entry.key, &.{internal_keys.user_namespace})) break;
                    // One maximum-sized document key is always admitted; all
                    // subsequent keys must fit the page's one-MiB byte budget.
                    if (visited == 256 or (visited != 0 and entry.key.len > 1024 * 1024 -| key_bytes)) {
                        exhausted = false;
                        break;
                    }
                    visited += 1;
                    key_bytes +|= entry.key.len;
                    next = try page_alloc.dupe(u8, entry.key);
                    // A direct graph write can own artifacts without a
                    // primary document row. Include every document-owned
                    // physical key so a retry also retires orphan artifacts.
                    if (try internal_keys.decodeDocumentComponentAlloc(page_alloc, entry.key)) |key| {
                        if (internal_keys.isInternalUserKey(key)) continue;
                        const owner = try seen_owners.getOrPut(page_alloc, key);
                        if (!owner.found_existing) try deletes.append(page_alloc, key);
                    }
                }
            }
            if (deletes.items.len != 0) try self.db.batch(.{ .deletes = deletes.items });
            if (exhausted) return;
            const continued = try alloc.dupe(u8, next orelse return error.InvalidState);
            if (after) |key| alloc.free(key);
            after = continued;
        }
    }
};

pub const SyncCoordinator = struct {
    alloc: std.mem.Allocator,
    transition_id: u64,
    attempt_epoch: u64,
    source_root_dir: []u8,
    dest_root_dir: []u8,
    source_group_id: u64,
    dest_group_id: u64,
    source_cfg: data_store.RaftApplyStoreConfig,
    dest_cfg: DestinationConfig,
    source: *data_store.RaftApplyStore,
    source_owned: bool,
    source_open: bool,
    source_lease: ?BorrowedDestinationDb,
    dest: Destination,
    dest_open: bool,

    pub fn init(alloc: std.mem.Allocator, cfg: SyncConfig) !SyncCoordinator {
        // Leases are consumed by init on both success and failure. Keep local
        // ownership until each lease is transferred into its final owner.
        var source_lease = cfg.source_lease;
        errdefer if (source_lease) |lease| lease.release();
        var dest_lease = cfg.dest_lease;
        errdefer if (dest_lease) |lease| lease.release();

        const source_root_dir = try alloc.dupe(u8, cfg.source_root_dir);
        var source_root_dir_owned = true;
        errdefer if (source_root_dir_owned) alloc.free(source_root_dir);
        const dest_root_dir = try alloc.dupe(u8, cfg.dest_root_dir);
        errdefer alloc.free(dest_root_dir);

        var source_cfg = cfg.source;
        source_cfg.root_dir = source_root_dir;
        source_root_dir_owned = false;
        errdefer freeConfig(alloc, source_cfg);

        var dest_cfg = cfg.dest;
        dest_cfg.root_dir = dest_root_dir;

        var source_owned = false;
        const source = cfg.source_store orelse source: {
            const owned = try alloc.create(data_store.RaftApplyStore);
            errdefer alloc.destroy(owned);
            owned.* = try data_store.RaftApplyStore.init(alloc, source_cfg);
            source_owned = true;
            break :source owned;
        };
        errdefer if (source_owned) {
            source.deinit();
            alloc.destroy(source);
        };
        const source_state = try source.currentSplitState(alloc, cfg.source_group_id);
        defer if (source_state) |state| shard_state_store.freeSplitState(alloc, state);
        if (source_state) |state| try validateActiveSplitDestination(state, cfg.transition_id, cfg.attempt_epoch, cfg.dest_group_id);

        var dest = if (dest_lease) |lease|
            try Destination.initBorrowed(alloc, dest_root_dir, lease)
        else
            try Destination.init(alloc, dest_cfg);
        dest_lease = null;
        errdefer dest.deinit();

        const owned_source_lease = source_lease;
        source_lease = null;
        return .{
            .alloc = alloc,
            .transition_id = cfg.transition_id,
            .attempt_epoch = cfg.attempt_epoch,
            .source_root_dir = source_root_dir,
            .dest_root_dir = dest_root_dir,
            .source_group_id = cfg.source_group_id,
            .dest_group_id = cfg.dest_group_id,
            .source_cfg = source_cfg,
            .dest_cfg = dest_cfg,
            .source = source,
            .source_owned = source_owned,
            .source_open = true,
            .source_lease = owned_source_lease,
            .dest = dest,
            .dest_open = true,
        };
    }

    pub fn deinit(self: *SyncCoordinator) void {
        if (self.dest_open) self.dest.deinit();
        if (self.source_lease) |lease| lease.release();
        if (self.source_owned) {
            if (self.source_open) self.source.deinit();
            self.alloc.destroy(self.source);
        }
        freeConfig(self.alloc, self.source_cfg);
        self.alloc.free(self.dest_root_dir);
        self.* = undefined;
    }

    pub fn reopenSource(self: *SyncCoordinator) !void {
        try self.reopenSourceWithAllocator(self.alloc);
    }

    fn reopenSourceWithAllocator(self: *SyncCoordinator, reopen_alloc: std.mem.Allocator) !void {
        if (!self.source_owned) return error.BorrowedSplitSourceStore;
        _ = try self.sourceStore();
        self.source.deinit();
        self.source_open = false;
        self.source.* = try data_store.RaftApplyStore.init(reopen_alloc, self.source_cfg);
        self.source_open = true;
    }

    pub fn reopenDestination(self: *SyncCoordinator) !void {
        try self.reopenDestinationWithAllocator(self.alloc);
    }

    fn reopenDestinationWithAllocator(self: *SyncCoordinator, reopen_alloc: std.mem.Allocator) !void {
        const source = try self.sourceStore();
        const dest = try self.destination();
        if (dest.owned_db == null) return error.BorrowedSplitDestinationDb;
        const source_state = try source.currentSplitState(self.alloc, self.source_group_id);
        defer if (source_state) |state| shard_state_store.freeSplitState(self.alloc, state);
        if (source_state) |state| try self.validateActiveState(state);
        self.dest.deinit();
        self.dest_open = false;
        self.dest = try Destination.init(reopen_alloc, self.dest_cfg);
        self.dest_open = true;
    }

    pub fn validateTransitionCoordinates(self: *const SyncCoordinator, transition_id: u64, attempt_epoch: u64, source_group_id: u64, destination_group_id: u64) !void {
        if (self.transition_id != transition_id or self.attempt_epoch != attempt_epoch or
            self.source_group_id != source_group_id or self.dest_group_id != destination_group_id)
        {
            return error.ConflictingSplitTransition;
        }
    }

    fn validateActiveState(self: *const SyncCoordinator, state: shard_state_store.AppliedSplitState) !void {
        try validateActiveSplitDestination(state, self.transition_id, self.attempt_epoch, self.dest_group_id);
    }

    fn sourceStore(self: *SyncCoordinator) !*data_store.RaftApplyStore {
        if (!self.source_open) return error.SplitCoordinatorSourceClosed;
        return self.source;
    }

    fn destination(self: *SyncCoordinator) !*Destination {
        if (!self.dest_open) return error.SplitCoordinatorDestinationClosed;
        return &self.dest;
    }

    pub fn ensureBootstrapped(self: *SyncCoordinator) !bool {
        const source = try self.sourceStore();
        const dest = try self.destination();
        const source_state = try source.currentSplitState(self.alloc, self.source_group_id);
        defer if (source_state) |state| shard_state_store.freeSplitState(self.alloc, state);
        if (source_state) |state| try self.validateActiveState(state);
        const source_phase = if (source_state) |state| state.phase else null;
        if (source_phase == null) return false;
        if (source_phase.? != .splitting and source_phase.? != .finalizing) return false;

        if (try dest.db.getSplitBootstrapMarker(self.alloc)) |marker| {
            const same_attempt = marker.transition_id == self.transition_id and
                marker.attempt_epoch == self.attempt_epoch and
                marker.source_group_id == self.source_group_id and
                marker.destination_group_id == self.dest_group_id;
            if (same_attempt and marker.bootstrap_complete) return false;
        }

        const handoff = try source.captureSplitHandoff(self.alloc, self.source_group_id);
        defer shard_state_store.freeHandoff(self.alloc, handoff);
        return try dest.applyHandoff(self.alloc, handoff, .{
            .transition_id = self.transition_id,
            .attempt_epoch = self.attempt_epoch,
            .source_group_id = self.source_group_id,
            .destination_group_id = self.dest_group_id,
            .bootstrap_complete = true,
        });
    }

    pub fn startSourceSplit(self: *SyncCoordinator) !bool {
        const source = try self.sourceStore();
        const source_state = try source.currentSplitState(self.alloc, self.source_group_id);
        defer if (source_state) |state| shard_state_store.freeSplitState(self.alloc, state);
        const state = source_state orelse return false;
        try self.validateActiveState(state);
        if (state.phase != .prepare) return false;

        const op = try std.fmt.allocPrint(self.alloc, "split_start:{d}:{d}:{d}:{s}", .{
            self.transition_id,
            self.attempt_epoch,
            self.dest_group_id,
            state.split_key,
        });
        defer self.alloc.free(op);
        try self.applySourceControlEntry(op);
        return true;
    }

    pub fn prepareSourceSplit(self: *SyncCoordinator, split_key: []const u8, source_range_end: ?[]const u8) !bool {
        const source = try self.sourceStore();
        const source_state = try source.currentSplitState(self.alloc, self.source_group_id);
        defer if (source_state) |state| shard_state_store.freeSplitState(self.alloc, state);
        if (source_state) |state| {
            if (state.phase != .none) {
                try self.validateActiveState(state);
                if (!std.mem.eql(u8, state.split_key, split_key)) return error.ConflictingSplitTransition;
                return false;
            }

            const current_range = try source.currentRange(self.alloc, self.source_group_id);
            defer range_state.freeRange(self.alloc, current_range);
            const restore = try std.fmt.allocPrint(self.alloc, "range:{s}:{s}", .{
                current_range.start,
                state.original_range_end,
            });
            defer self.alloc.free(restore);
            try self.applySourceControlEntryVia(source, restore);
        } else if (source_range_end) |range_end| {
            const current_range = try source.currentRange(self.alloc, self.source_group_id);
            defer range_state.freeRange(self.alloc, current_range);
            const restore = try std.fmt.allocPrint(self.alloc, "range:{s}:{s}", .{
                current_range.start,
                range_end,
            });
            defer self.alloc.free(restore);
            try self.applySourceControlEntryVia(source, restore);
        }

        const op = try std.fmt.allocPrint(self.alloc, "split_prepare:{d}:{d}:{d}:{s}", .{ self.transition_id, self.attempt_epoch, self.dest_group_id, split_key });
        defer self.alloc.free(op);
        try self.applySourceControlEntryVia(source, op);
        return true;
    }

    pub fn catchUp(self: *SyncCoordinator) !usize {
        const source = try self.sourceStore();
        const dest = try self.destination();
        const source_state = try source.currentSplitState(self.alloc, self.source_group_id);
        defer if (source_state) |state| shard_state_store.freeSplitState(self.alloc, state);
        if (source_state) |state| try self.validateActiveState(state);
        const source_phase = if (source_state) |state| state.phase else null;
        if (source_phase == null) return 0;
        if (source_phase.? != .splitting and source_phase.? != .finalizing) return 0;

        const dest_range = dest.getRange();
        if (dest_range.start.len == 0 and dest_range.end.len == 0) return 0;

        const after_seq = try dest.appliedDeltaSequence(self.alloc);
        const deltas = try source.listSplitDeltasAfter(self.alloc, self.source_group_id, after_seq);
        defer shard_mod.freeDeltas(self.alloc, deltas);
        if (deltas.len == 0) return 0;
        try dest.applyDeltas(self.alloc, deltas);
        return deltas.len;
    }

    pub fn status(self: *SyncCoordinator) !SplitSyncStatus {
        const source = try self.sourceStore();
        const dest = try self.destination();
        const source_state = try source.currentSplitState(self.alloc, self.source_group_id);
        defer if (source_state) |state| shard_state_store.freeSplitState(self.alloc, state);
        if (source_state) |state| try self.validateActiveState(state);
        const source_terminal = try source.currentSplitTerminal(self.alloc, self.source_group_id);
        defer if (source_terminal) |terminal| shard_state_store.freeSplitTerminal(self.alloc, terminal);
        if (source_state == null) {
            if (source_terminal) |terminal| {
                if (self.attempt_epoch < terminal.attempt_epoch) return error.StaleSplitAttempt;
                if (self.attempt_epoch == terminal.attempt_epoch) {
                    try shard_state_store.validateSplitTerminalIdentity(
                        terminal,
                        self.transition_id,
                        self.attempt_epoch,
                        self.dest_group_id,
                        null,
                    );
                    return range_transition.completedSplitStatus(
                        terminal.outcome == .finalized,
                        try source.currentSplitDeltaSequence(self.alloc, self.source_group_id),
                        try dest.appliedDeltaSequence(self.alloc),
                    );
                }
            }
        }

        const bootstrap_marker = try dest.db.getSplitBootstrapMarker(self.alloc);
        const bootstrapped = if (bootstrap_marker) |marker|
            marker.transition_id == self.transition_id and
                marker.attempt_epoch == self.attempt_epoch and
                marker.source_group_id == self.source_group_id and
                marker.destination_group_id == self.dest_group_id and
                marker.bootstrap_complete
        else
            false;
        const source_phase = if (source_state) |state| state.phase else null;
        const source_seq = try source.currentSplitDeltaSequence(self.alloc, self.source_group_id);
        const dest_seq = try dest.appliedDeltaSequence(self.alloc);
        const derived = range_transition.deriveSplitStatus(source_phase, bootstrapped, source_seq, dest_seq);
        return .{
            .phase = derived.phase,
            .source_split_phase = derived.source_split_phase orelse switch (derived.phase) {
                .finalized, .rolled_back => .none,
                else => null,
            },
            .bootstrapped = derived.bootstrapped,
            .replay_required = derived.replay_required,
            .replay_caught_up = derived.replay_caught_up,
            .cutover_ready = derived.cutover_ready,
            .destination_ready_for_reads = derived.destination_ready_for_reads,
            .source_delta_sequence = derived.source_delta_sequence,
            .dest_delta_sequence = derived.dest_delta_sequence,
        };
    }

    pub fn finalizeSource(self: *SyncCoordinator) !bool {
        const transition_status = try self.status();
        if (transition_status.phase != .cutover_ready) return false;
        const source = try self.sourceStore();
        const source_state = (try source.currentSplitState(self.alloc, self.source_group_id)) orelse return false;
        defer shard_state_store.freeSplitState(self.alloc, source_state);
        try self.validateActiveState(source_state);
        const op = try std.fmt.allocPrint(self.alloc, "finalize_split:{d}:{d}:{d}:{s}", .{ self.transition_id, self.attempt_epoch, self.dest_group_id, source_state.split_key });
        defer self.alloc.free(op);
        try self.applySourceControlEntry(op);
        return true;
    }

    pub fn rollbackSource(self: *SyncCoordinator) !bool {
        const transition_status = try self.status();
        switch (transition_status.phase) {
            .prepare, .bootstrap_peer, .replay_deltas, .rolling_back => {},
            else => return false,
        }
        const source = try self.sourceStore();
        const source_state = (try source.currentSplitState(self.alloc, self.source_group_id)) orelse return false;
        defer shard_state_store.freeSplitState(self.alloc, source_state);
        try self.validateActiveState(source_state);
        const op = try std.fmt.allocPrint(self.alloc, "rollback_split:{d}:{d}:{d}:{s}", .{ self.transition_id, self.attempt_epoch, self.dest_group_id, source_state.split_key });
        defer self.alloc.free(op);
        try self.applySourceControlEntry(op);
        return true;
    }

    pub fn syncOnce(self: *SyncCoordinator) !SyncResult {
        const bootstrapped = try self.ensureBootstrapped();
        const applied_deltas = try self.catchUp();
        const transition_status = try self.status();
        return .{
            .bootstrapped = bootstrapped,
            .applied_deltas = applied_deltas,
            .replay_required = transition_status.replay_required,
            .replay_caught_up = transition_status.replay_caught_up,
            .cutover_ready = transition_status.cutover_ready,
        };
    }

    fn applySourceControlEntry(self: *SyncCoordinator, op: []const u8) !void {
        try self.applySourceControlEntryVia(try self.sourceStore(), op);
    }

    fn applySourceControlEntryVia(self: *SyncCoordinator, source: *data_store.RaftApplyStore, op: []const u8) !void {
        const latest = (try source.latestBatch(self.source_group_id)) orelse return error.MissingSplitSourceBatch;
        const term = if (latest.last_entry_term > 0) latest.last_entry_term else 1;
        const index = latest.last_entry_index + 1;
        const entries = try raft_state_machine.encodeCommittedEntries(self.alloc, &.{
            .{
                .term = term,
                .index = index,
                .entry_type = .normal,
                .data = @constCast(op),
            },
        });
        defer self.alloc.free(entries);
        try source.snapshotBuilder().applyBatch(.{
            .group_id = self.source_group_id,
            .commit_index = index,
            .entries_bytes = entries,
        });
    }
};

pub const MergeCoordinator = struct {
    alloc: std.mem.Allocator,
    donor_root_dir: []u8,
    receiver_root_dir: []u8,
    donor_group_id: u64,
    receiver_group_id: u64,
    transition_id: u64,
    donor_cfg: data_store.RaftApplyStoreConfig,
    donor_db_options: db_mod.OpenOptions,
    receiver_cfg: DestinationConfig,
    donor: *data_store.RaftApplyStore,
    donor_owned: bool,
    donor_lease: ?BorrowedDestinationDb,
    receiver: Destination,
    receiver_accepts_donor_range: bool,
    receiver_base_range: db_types.ByteRange,
    merge_phase: MergeLifecyclePhase,
    allow_doc_identity_reassignment: bool,
    receiver_identity_reassignment_namespace: ?doc_identity.Namespace,
    bootstrap_complete: bool,
    bootstrap_applied_index: u64,
    copy_attempt: db_types.MergeCopyAttempt,
    retired_transition_ids: []u64,

    pub fn init(alloc: std.mem.Allocator, cfg: MergeConfig) !MergeCoordinator {
        // As with split coordinators, init consumes borrowed leases on every
        // return path so callers never need ambiguous partial-init cleanup.
        var donor_lease = cfg.donor_lease;
        errdefer if (donor_lease) |lease| lease.release();
        var receiver_lease = cfg.receiver_lease;
        errdefer if (receiver_lease) |lease| lease.release();

        const donor_root_dir = try alloc.dupe(u8, cfg.donor_root_dir);
        var donor_root_dir_owned = true;
        errdefer if (donor_root_dir_owned) alloc.free(donor_root_dir);
        const receiver_root_dir = try alloc.dupe(u8, cfg.receiver_root_dir);
        errdefer alloc.free(receiver_root_dir);

        var donor_cfg = cfg.donor;
        donor_cfg.root_dir = donor_root_dir;
        donor_root_dir_owned = false;
        errdefer freeConfig(alloc, donor_cfg);

        var receiver_cfg = cfg.receiver;
        receiver_cfg.root_dir = receiver_root_dir;

        var donor_owned = false;
        const donor = cfg.donor_store orelse donor: {
            const owned = try alloc.create(data_store.RaftApplyStore);
            errdefer alloc.destroy(owned);
            owned.* = try data_store.RaftApplyStore.init(alloc, donor_cfg);
            donor_owned = true;
            break :donor owned;
        };
        errdefer if (donor_owned) {
            donor.deinit();
            alloc.destroy(donor);
        };
        var receiver = if (receiver_lease) |lease|
            try Destination.initBorrowed(alloc, receiver_root_dir, lease)
        else
            try Destination.init(alloc, receiver_cfg);
        receiver_lease = null;
        errdefer receiver.deinit();

        var persisted = try receiver.loadMergeState(alloc);
        defer if (persisted) |*state| state.deinit(alloc);
        var retired_ids: []u64 = &.{};
        errdefer alloc.free(retired_ids);
        if (persisted) |state| {
            if (merge_state.isRetired(state, cfg.transition_id)) return error.ConflictingMergeTransition;
            if (cfg.transition_id != state.transition_id) {
                if (cfg.transition_id == 0 or (state.phase != .finalized and state.phase != .rolled_back))
                    return error.ConflictingMergeTransition;
                retired_ids = try merge_state.retireCurrentAlloc(alloc, state);
                persisted.?.deinit(alloc);
                persisted = null;
            } else {
                if (state.donor_group_id != cfg.donor_group_id or state.receiver_group_id != cfg.receiver_group_id)
                    return error.ConflictingMergeTransition;
                retired_ids = try alloc.dupe(u64, state.retired_transition_ids);
            }
        }

        const base_range: db_types.ByteRange = if (persisted) |state| .{
            .start = try alloc.dupe(u8, state.receiver_base_range.start),
            .end = try alloc.dupe(u8, state.receiver_base_range.end),
        } else .{
            .start = try alloc.dupe(u8, receiver.getRange().start),
            .end = try alloc.dupe(u8, receiver.getRange().end),
        };
        errdefer range_state.freeRange(alloc, base_range);

        const owned_donor_lease = donor_lease;
        donor_lease = null;
        return .{
            .alloc = alloc,
            .donor_root_dir = donor_root_dir,
            .receiver_root_dir = receiver_root_dir,
            .donor_group_id = cfg.donor_group_id,
            .receiver_group_id = cfg.receiver_group_id,
            .transition_id = cfg.transition_id,
            .donor_cfg = donor_cfg,
            .donor_db_options = cfg.donor_db,
            .receiver_cfg = receiver_cfg,
            .donor = donor,
            .donor_owned = donor_owned,
            .donor_lease = owned_donor_lease,
            .receiver = receiver,
            .receiver_accepts_donor_range = if (persisted) |state|
                state.phase == .accepting or state.phase == .finalized or state.phase == .rolling_back
            else
                false,
            .receiver_base_range = base_range,
            .merge_phase = if (persisted) |state| state.phase else .none,
            .allow_doc_identity_reassignment = if (persisted) |state| state.allow_doc_identity_reassignment else false,
            .receiver_identity_reassignment_namespace = cfg.receiver_identity_reassignment_namespace orelse if (persisted) |state|
                state.receiver_identity_reassignment_namespace
            else
                null,
            .bootstrap_complete = if (persisted) |state| state.bootstrap_complete else false,
            .bootstrap_applied_index = if (persisted) |state| state.bootstrap_applied_index else 0,
            .copy_attempt = if (persisted) |state| state.copy_attempt else .{},
            .retired_transition_ids = retired_ids,
        };
    }

    pub fn deinit(self: *MergeCoordinator) void {
        self.alloc.free(self.retired_transition_ids);
        self.receiver.deinit();
        if (self.donor_lease) |lease| lease.release();
        if (self.donor_owned) {
            self.donor.deinit();
            self.alloc.destroy(self.donor);
        }
        range_state.freeRange(self.alloc, self.receiver_base_range);
        freeConfig(self.alloc, self.donor_cfg);
        self.alloc.free(self.receiver_root_dir);
        self.* = undefined;
    }

    pub fn reopenDonor(self: *MergeCoordinator) !void {
        if (!self.donor_owned) return error.BorrowedMergeDonorStore;
        self.donor.deinit();
        self.donor.* = try data_store.RaftApplyStore.init(self.alloc, self.donor_cfg);
    }

    pub fn reopenReceiver(self: *MergeCoordinator) !void {
        if (self.receiver.owned_db == null) return error.BorrowedMergeReceiverDb;
        self.receiver.deinit();
        self.receiver = try Destination.init(self.alloc, self.receiver_cfg);
    }

    pub fn acceptDonorRange(self: *MergeCoordinator) !void {
        try self.requireConfiguredReceiverIdentityReassignmentOptIn();
        if (self.merge_phase != .accepting) {
            self.bootstrap_complete = false;
            self.bootstrap_applied_index = 0;
        }
        self.receiver_accepts_donor_range = true;
        self.merge_phase = .accepting;
        try self.persistMergeState();
    }

    pub fn recordDocIdentityReassignmentOptIn(self: *MergeCoordinator) !void {
        const was_allowed = self.allow_doc_identity_reassignment;
        self.allow_doc_identity_reassignment = true;
        if (self.receiver_identity_reassignment_namespace) |namespace| {
            self.reassignReceiverIdentityNamespace(namespace) catch |err| {
                if (!was_allowed) self.allow_doc_identity_reassignment = false;
                return err;
            };
        }
        if (!was_allowed and self.merge_phase != .none) try self.persistMergeState();
    }

    pub fn reassignReceiverIdentityNamespace(self: *MergeCoordinator, namespace: doc_identity.Namespace) !void {
        if (!self.allow_doc_identity_reassignment) return error.DocIdentityReassignmentNotAllowed;
        try self.receiver.db.reassignIdentityNamespaceForInternalTransition(namespace);
    }

    pub fn ensureReceiverBootstrapped(self: *MergeCoordinator) !bool {
        try self.requireConfiguredReceiverIdentityReassignmentOptIn();
        if (!self.receiver_accepts_donor_range or self.merge_phase == .rolled_back) return false;
        const donor_range = try self.donor.currentRange(self.alloc, self.donor_group_id);
        defer range_state.freeRange(self.alloc, donor_range);
        if (self.bootstrap_complete) return false;

        _ = try self.copyCurrentDonorSnapshot(donor_range);
        return true;
    }

    fn copyCurrentDonorSnapshot(self: *MergeCoordinator, donor_range: db_types.ByteRange) !u64 {
        const donor_applied_index = try self.donorAppliedIndex();
        // The direct coordinator owns exclusive DB leases, but still opens a
        // fresh durable attempt before refreshing a previously completed copy.
        self.copy_attempt.donor_term = @max(1, self.copy_attempt.donor_term);
        self.copy_attempt.sequence = try std.math.add(u64, self.copy_attempt.sequence, 1);
        self.bootstrap_complete = false;
        self.bootstrap_applied_index = 0;
        try self.persistMergeState();
        if (self.donor_lease) |lease| {
            // A live DB is authoritative for transforms, predicates and 2PC
            // outcomes. The raw Raft request/projection is not an effects log.
            if (try lease.db.hasTopologySensitiveTransactions()) return error.TransactionConflict;
            try self.receiver.db.updateRange(mergeRanges(self.receiver.getRange(), donor_range));
            try self.receiver.deleteDocsInRange(self.alloc, donor_range);
            var after_key: ?[]u8 = null;
            defer if (after_key) |key| self.alloc.free(key);
            while (true) {
                const rows = try lease.db.mergeDocumentsPage(self.alloc, donor_range, after_key);
                defer {
                    for (rows) |row| {
                        self.alloc.free(row.key);
                        self.alloc.free(row.value);
                    }
                    self.alloc.free(rows);
                }
                if (rows.len == 0) break;
                try self.receiver.db.batch(.{ .writes = rows });
                const next_after = try self.alloc.dupe(u8, rows[rows.len - 1].key);
                if (after_key) |key| self.alloc.free(key);
                after_key = next_after;
            }
        } else {
            // Offline coordinators consume an already reconciled projection.
            // Use the same bounded pages as replicated transfer: materializing
            // groupState here otherwise makes an offline recovery allocate the
            // entire donor corpus, even though the live-owner path is bounded.
            try self.receiver.db.updateRange(mergeRanges(self.receiver.getRange(), donor_range));
            try self.receiver.deleteDocsInRange(self.alloc, donor_range);
            try self.copyProjectedDonorDocuments(self.alloc, donor_range);
        }

        if (self.donor_lease) |lease| {
            try self.copyDonorArtifacts(lease.db, .{
                .start = donor_range.start,
                .end = donor_range.end,
            });
            // Context dependency state (per-document freshness, lineage,
            // shadows, hints, unapplied inbox) moves with the documents.
            try self.receiver.db.importContextMergeState(lease.db, .{ .start = donor_range.start, .end = donor_range.end });
        } else {
            var donor_db_options = self.donor_db_options;
            donor_db_options.open_mode = .query_readonly;
            donor_db_options.start_index_workers = false;
            donor_db_options.start_optional_runtimes = false;
            donor_db_options.prefer_existing_identity_namespace = true;
            var donor_db = try db_mod.DB.open(self.alloc, self.donor_root_dir, donor_db_options);
            defer donor_db.close();
            try self.copyDonorArtifacts(&donor_db, .{
                .start = donor_range.start,
                .end = donor_range.end,
            });
            try self.receiver.db.importContextMergeState(&donor_db, .{ .start = donor_range.start, .end = donor_range.end });
        }

        // Publish the watermark only after both documents and artifacts are
        // durable. Never replay retained requests over this current snapshot.
        try self.receiver.db.setSplitDeltaFinalSeq(donor_applied_index);
        self.bootstrap_complete = true;
        self.bootstrap_applied_index = donor_applied_index;
        try self.persistMergeState();
        return donor_applied_index;
    }

    fn copyProjectedDonorDocuments(self: *MergeCoordinator, work_alloc: std.mem.Allocator, donor_range: db_types.ByteRange) !void {
        var after_key: ?[]u8 = null;
        defer if (after_key) |key| self.alloc.free(key);
        while (true) {
            try self.receiver.io_impl.io().checkCancel();
            var arena = std.heap.ArenaAllocator.init(work_alloc);
            defer arena.deinit();
            const page_alloc = arena.allocator();
            var page = try self.donor.groupStatePageInRange(
                page_alloc,
                self.donor_group_id,
                .{ .start = donor_range.start, .end = donor_range.end },
                after_key,
                128,
                1024 * 1024,
            );
            defer page.deinit(page_alloc);
            if (page.entries.len == 0) {
                if (!page.exhausted) return error.MergeSourceProjectionNotReady;
                break;
            }
            const writes = try page_alloc.alloc(db_types.BatchWrite, page.entries.len);
            for (page.entries, 0..) |entry, i| writes[i] = .{ .key = entry.key, .value = entry.value };
            try self.receiver.db.batch(.{ .writes = writes });
            const next = try self.alloc.dupe(u8, page.entries[page.entries.len - 1].key);
            if (after_key) |key| self.alloc.free(key);
            after_key = next;
            if (page.exhausted) break;
        }
    }

    fn copyDonorArtifacts(self: *MergeCoordinator, donor_db: *db_mod.DB, donor_range: db_types.ByteRange) !void {
        var after_key: ?[]u8 = null;
        defer if (after_key) |key| self.alloc.free(key);
        while (true) {
            const rows = try donor_db.mergeArtifactsPage(self.alloc, donor_range, after_key);
            defer {
                for (rows) |row| {
                    self.alloc.free(row.key);
                    self.alloc.free(row.value);
                }
                self.alloc.free(rows);
            }
            if (rows.len == 0) break;
            try self.receiver.db.batch(.{
                .merge_artifacts = rows,
                .merge_replication = .{
                    .transition_id = self.transition_id,
                    .donor_group_id = self.donor_group_id,
                    .receiver_group_id = self.receiver_group_id,
                    .identity_namespace = self.receiver.db.core.identity_namespace,
                    .copy_attempt = self.copy_attempt,
                },
                .sync_level = .full_index,
            });
            const next_after = try self.alloc.dupe(u8, rows[rows.len - 1].key);
            if (after_key) |key| self.alloc.free(key);
            after_key = next_after;
        }
    }

    pub fn catchUp(self: *MergeCoordinator) !usize {
        try self.requireConfiguredReceiverIdentityReassignmentOptIn();
        if (!self.receiver_accepts_donor_range or self.merge_phase != .accepting or !self.bootstrap_complete) return 0;

        const donor_range = try self.donor.currentRange(self.alloc, self.donor_group_id);
        defer range_state.freeRange(self.alloc, donor_range);
        if (!receiverCoversDonor(self.receiver.getRange(), donor_range)) return 0;

        const after_index = try self.receiver.appliedDeltaSequence(self.alloc);
        if (try self.donorAppliedIndex() <= after_index) return 0;
        const copied_index = try self.copyCurrentDonorSnapshot(donor_range);
        return @intCast(copied_index - after_index);
    }

    pub fn status(self: *MergeCoordinator) !range_transition.MergeStatus {
        const donor_range = try self.donor.currentRange(self.alloc, self.donor_group_id);
        defer range_state.freeRange(self.alloc, donor_range);
        const receiver_range = self.receiver.getRange();
        const bootstrapped = self.bootstrap_complete and
            receiverCoversDonor(receiver_range, donor_range);
        const donor_seq = try self.donorAppliedIndex();
        const receiver_seq = try self.receiver.appliedDeltaSequence(self.alloc);
        var merge_status = range_transition.deriveMergeStatus(
            self.donor_group_id,
            self.receiver_group_id,
            self.receiver_accepts_donor_range,
            bootstrapped,
            donor_seq,
            receiver_seq,
            self.merge_phase == .rolling_back,
            self.merge_phase == .finalized,
            self.merge_phase == .rolled_back,
        );
        merge_status.allow_doc_identity_reassignment = self.allow_doc_identity_reassignment;
        if (self.receiver_identity_reassignment_namespace) |namespace| {
            merge_status.receiver_identity_reassignment_namespace_table_id = namespace.table_id;
            merge_status.receiver_identity_reassignment_namespace_shard_id = namespace.shard_id;
            merge_status.receiver_identity_reassignment_namespace_range_id = namespace.range_id;
        }
        return merge_status;
    }

    pub fn syncOnce(self: *MergeCoordinator) !range_transition.MergeStatus {
        _ = try self.ensureReceiverBootstrapped();
        _ = try self.catchUp();
        return try self.status();
    }

    pub fn finalizeMerge(self: *MergeCoordinator) !bool {
        try self.requireConfiguredReceiverIdentityReassignmentOptIn();
        const transition_status = try self.status();
        if (transition_status.phase != .cutover_ready) return false;
        self.merge_phase = .finalized;
        try self.persistMergeState();
        return true;
    }

    pub fn rollbackMerge(self: *MergeCoordinator) !bool {
        if (self.allow_doc_identity_reassignment) try self.requireConfiguredReceiverIdentityReassignmentOptIn();
        const transition_status = try self.status();
        switch (transition_status.phase) {
            .prepare, .bootstrap_peer, .replay_deltas, .cutover_ready => {},
            else => return false,
        }

        self.merge_phase = .rolling_back;
        try self.persistMergeState();

        const donor_range = try self.donor.currentRange(self.alloc, self.donor_group_id);
        defer range_state.freeRange(self.alloc, donor_range);
        try self.receiver.deleteDocsInRange(self.alloc, .{
            .start = donor_range.start,
            .end = donor_range.end,
        });
        try self.receiver.db.updateRange(.{
            .start = self.receiver_base_range.start,
            .end = self.receiver_base_range.end,
        });
        try self.receiver.db.clearSplitDeltaFinalSeq();
        self.receiver_accepts_donor_range = false;
        self.merge_phase = .rolled_back;
        self.bootstrap_complete = false;
        self.bootstrap_applied_index = 0;
        try self.persistMergeState();
        return true;
    }

    fn donorAppliedIndex(self: *MergeCoordinator) !u64 {
        const latest = (try self.donor.latestBatch(self.donor_group_id)) orelse return 0;
        return latest.last_entry_index;
    }

    fn persistMergeState(self: *MergeCoordinator) !void {
        const donor_range = try self.donor.currentRange(self.alloc, self.donor_group_id);
        defer range_state.freeRange(self.alloc, donor_range);
        const merged_range = mergeRanges(self.receiver_base_range, donor_range);
        try self.receiver.saveMergeState(self.alloc, .{
            .transition_id = self.transition_id,
            .donor_group_id = self.donor_group_id,
            .receiver_group_id = self.receiver_group_id,
            .phase = self.merge_phase,
            .receiver_base_range = .{
                .start = self.receiver_base_range.start,
                .end = self.receiver_base_range.end,
            },
            .merged_range = merged_range,
            .allow_doc_identity_reassignment = self.allow_doc_identity_reassignment,
            .receiver_identity_reassignment_namespace = self.receiver_identity_reassignment_namespace,
            .bootstrap_complete = self.bootstrap_complete,
            .bootstrap_applied_index = self.bootstrap_applied_index,
            .retired_transition_ids = self.retired_transition_ids,
            .copy_attempt = self.copy_attempt,
        });
    }

    fn requireConfiguredReceiverIdentityReassignmentOptIn(self: *MergeCoordinator) !void {
        if (self.receiver_identity_reassignment_namespace) |namespace| {
            if (!self.allow_doc_identity_reassignment) return error.DocIdentityReassignmentNotAllowed;
            try self.reassignReceiverIdentityNamespace(namespace);
        }
    }
};

pub const SyncResult = struct {
    bootstrapped: bool,
    applied_deltas: usize,
    replay_required: bool,
    replay_caught_up: bool,
    cutover_ready: bool,
};

pub const SplitSyncStatus = range_transition.SplitStatus;

pub const MergeSyncStatus = range_transition.MergeStatus;

fn freeConfig(alloc: std.mem.Allocator, cfg: data_store.RaftApplyStoreConfig) void {
    if (cfg.root_dir.len > 0) alloc.free(@constCast(cfg.root_dir));
}

fn decodeDocumentKeyAlloc(alloc: std.mem.Allocator, internal_key: []const u8) ![]u8 {
    const logical_key = (try internal_keys.decodePrimaryDocumentKeyAlloc(alloc, internal_key)) orelse return error.InvalidAppliedDataDocumentKey;
    defer alloc.free(logical_key);
    if (!std.mem.startsWith(u8, logical_key, "g:")) return error.InvalidAppliedDataDocumentKey;
    const sep = std.mem.indexOfScalarPos(u8, logical_key, 2, ':') orelse return error.InvalidAppliedDataDocumentKey;
    return try alloc.dupe(u8, logical_key[sep + 1 ..]);
}

fn mergeRanges(left: db_types.ByteRange, right: db_types.ByteRange) db_types.ByteRange {
    return .{
        .start = if (left.start.len == 0 or (right.start.len > 0 and std.mem.order(u8, right.start, left.start) == .lt))
            right.start
        else
            left.start,
        .end = if (left.end.len == 0 or right.end.len == 0)
            if (left.end.len == 0) left.end else right.end
        else if (std.mem.order(u8, right.end, left.end) == .gt)
            right.end
        else
            left.end,
    };
}

fn rangesEqual(left: db_types.ByteRange, right: db_types.ByteRange) bool {
    return std.mem.eql(u8, left.start, right.start) and std.mem.eql(u8, left.end, right.end);
}

fn receiverCoversDonor(receiver: db_types.ByteRange, donor: db_types.ByteRange) bool {
    const starts_ok = receiver.start.len == 0 or donor.start.len == 0 or std.mem.order(u8, receiver.start, donor.start) != .gt;
    const ends_ok = receiver.end.len == 0 or donor.end.len == 0 or std.mem.order(u8, receiver.end, donor.end) != .lt;
    return starts_ok and ends_ok;
}

test "db split destination read-only open does not create missing root" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const dst_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/db-handoff-readonly-missing", .{tmp.sub_path});
    defer std.testing.allocator.free(dst_root);

    var io_impl = std.Io.Threaded.init(std.testing.allocator, .{});
    defer io_impl.deinit();
    try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().access(io_impl.io(), dst_root, .{}));

    try std.testing.expectError(error.FileNotFound, Destination.initReadOnly(std.testing.allocator, dst_root));
    try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().access(io_impl.io(), dst_root, .{}));
}

test "db split destination applies handoff and filtered split deltas" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const src_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/db-handoff-src", .{tmp.sub_path});
    defer std.testing.allocator.free(src_root);
    const dst_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/db-handoff-dst", .{tmp.sub_path});
    defer std.testing.allocator.free(dst_root);

    var src = try data_store.RaftApplyStore.init(std.testing.allocator, .{ .root_dir = src_root });
    defer src.deinit();
    var dst = try Destination.init(std.testing.allocator, .{ .root_dir = dst_root });
    defer dst.deinit();

    const setup = try raft_state_machine.encodeCommittedEntries(std.testing.allocator, &.{
        .{ .term = 1, .index = 1, .entry_type = .normal, .data = @constCast("range:doc:a:doc:z") },
        .{ .term = 1, .index = 2, .entry_type = .normal, .data = @constCast("put:doc:b={\"v\":\"left-0\"}") },
        .{ .term = 1, .index = 3, .entry_type = .normal, .data = @constCast("put:doc:t={\"v\":\"right-0\"}") },
        .{ .term = 1, .index = 4, .entry_type = .normal, .data = @constCast("split_prepare:90:1:90:doc:m") },
        .{ .term = 1, .index = 5, .entry_type = .normal, .data = @constCast("split_start:90:1:90:doc:m") },
        .{ .term = 1, .index = 6, .entry_type = .normal, .data = @constCast("put:doc:u={\"v\":\"right-1\"}") },
    });
    defer std.testing.allocator.free(setup);
    try src.snapshotBuilder().applyBatch(.{
        .group_id = 101,
        .commit_index = 6,
        .entries_bytes = setup,
    });

    const handoff = try src.captureSplitHandoff(std.testing.allocator, 101);
    defer shard_state_store.freeHandoff(std.testing.allocator, handoff);
    _ = try dst.applyHandoff(std.testing.allocator, handoff, .{
        .transition_id = 90,
        .attempt_epoch = 1,
        .source_group_id = 101,
        .destination_group_id = 90,
        .bootstrap_complete = true,
    });
    try std.testing.expectEqual(@as(u64, 6), try dst.appliedDeltaSequence(std.testing.allocator));
    try std.testing.expectEqualStrings("doc:m", dst.getRange().start);
    try std.testing.expectEqualStrings("doc:z", dst.getRange().end);

    const catchup = try raft_state_machine.encodeCommittedEntries(std.testing.allocator, &.{
        .{ .term = 1, .index = 7, .entry_type = .normal, .data = @constCast("put:doc:c={\"v\":\"left-1\"}") },
        .{ .term = 1, .index = 8, .entry_type = .normal, .data = @constCast("put:doc:x={\"v\":\"right-2\"}") },
        .{ .term = 1, .index = 9, .entry_type = .normal, .data = @constCast("del:doc:t") },
    });
    defer std.testing.allocator.free(catchup);
    try src.snapshotBuilder().applyBatch(.{
        .group_id = 101,
        .commit_index = 9,
        .entries_bytes = catchup,
    });

    const deltas = try src.listSplitDeltasAfter(std.testing.allocator, 101, handoff.base_delta_sequence);
    defer shard_mod.freeDeltas(std.testing.allocator, deltas);
    try dst.applyDeltas(std.testing.allocator, deltas);

    try std.testing.expectEqual(@as(u64, 9), try dst.appliedDeltaSequence(std.testing.allocator));
    try std.testing.expect((try dst.get(std.testing.allocator, "doc:t")) == null);
    const right = (try dst.get(std.testing.allocator, "doc:x")) orelse return error.TestExpectedEqual;
    defer std.testing.allocator.free(right);
    try std.testing.expectEqualStrings("{\"v\":\"right-2\"}", right);
    try std.testing.expect((try dst.get(std.testing.allocator, "doc:c")) == null);
}

test "db split successor bootstrap atomically replaces stale destination generation" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const dst_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/db-handoff-successor", .{tmp.sub_path});
    defer std.testing.allocator.free(dst_root);
    var dst = try Destination.init(std.testing.allocator, .{ .root_dir = dst_root });
    defer dst.deinit();

    var first_entries = [_]shard_state_store.AppliedDataKV{
        .{ .key = "doc:m", .value = "{\"v\":1}" },
        .{ .key = "doc:t", .value = "{\"stale\":true}" },
    };
    const first = data_store.SplitHandoff{
        .byte_range = .{ .start = "doc:m", .end = "doc:z" },
        .split_state = .{
            .phase = .splitting,
            .transition_id = 80,
            .attempt_epoch = 1,
            .split_key = "doc:m",
            .new_shard_id = 200,
            .original_range_end = "doc:z",
        },
        .base_delta_sequence = 7,
        .entries = &first_entries,
    };
    try std.testing.expect(try dst.applyHandoff(std.testing.allocator, first, .{
        .transition_id = 80,
        .attempt_epoch = 1,
        .source_group_id = 100,
        .destination_group_id = 200,
        .bootstrap_complete = true,
    }));

    var successor_entries = [_]shard_state_store.AppliedDataKV{
        .{ .key = "doc:n", .value = "{\"v\":2}" },
    };
    const successor = data_store.SplitHandoff{
        .byte_range = .{ .start = "doc:m", .end = "doc:z" },
        .split_state = .{
            .phase = .splitting,
            .transition_id = 81,
            .attempt_epoch = 2,
            .split_key = "doc:m",
            .new_shard_id = 200,
            .original_range_end = "doc:z",
        },
        .base_delta_sequence = 3,
        .entries = &successor_entries,
    };
    try std.testing.expect(try dst.applyHandoff(std.testing.allocator, successor, .{
        .transition_id = 81,
        .attempt_epoch = 2,
        .source_group_id = 100,
        .destination_group_id = 200,
        .bootstrap_complete = true,
    }));

    try std.testing.expect((try dst.get(std.testing.allocator, "doc:m")) == null);
    try std.testing.expect((try dst.get(std.testing.allocator, "doc:t")) == null);
    const current = (try dst.get(std.testing.allocator, "doc:n")) orelse return error.TestExpectedEqual;
    defer std.testing.allocator.free(current);
    try std.testing.expectEqualStrings("{\"v\":2}", current);
    try std.testing.expectEqual(@as(u64, 3), try dst.appliedDeltaSequence(std.testing.allocator));
    const marker = (try dst.db.getSplitBootstrapMarker(std.testing.allocator)) orelse return error.TestExpectedEqual;
    try std.testing.expectEqual(@as(u64, 81), marker.transition_id);
    try std.testing.expectEqual(@as(u64, 2), marker.attempt_epoch);
}

test "db split destination persists handoff state across reopen" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const src_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/db-handoff-reopen-src", .{tmp.sub_path});
    defer std.testing.allocator.free(src_root);
    const dst_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/db-handoff-reopen-dst", .{tmp.sub_path});
    defer std.testing.allocator.free(dst_root);

    var src = try data_store.RaftApplyStore.init(std.testing.allocator, .{ .root_dir = src_root });
    defer src.deinit();

    const setup = try raft_state_machine.encodeCommittedEntries(std.testing.allocator, &.{
        .{ .term = 1, .index = 1, .entry_type = .normal, .data = @constCast("range:doc:a:doc:z") },
        .{ .term = 1, .index = 2, .entry_type = .normal, .data = @constCast("put:doc:t={\"v\":\"right-0\"}") },
        .{ .term = 1, .index = 3, .entry_type = .normal, .data = @constCast("split_prepare:91:1:91:doc:m") },
        .{ .term = 1, .index = 4, .entry_type = .normal, .data = @constCast("split_start:91:1:91:doc:m") },
    });
    defer std.testing.allocator.free(setup);
    try src.snapshotBuilder().applyBatch(.{
        .group_id = 111,
        .commit_index = 4,
        .entries_bytes = setup,
    });

    const handoff = try src.captureSplitHandoff(std.testing.allocator, 111);
    defer shard_state_store.freeHandoff(std.testing.allocator, handoff);

    {
        var dst = try Destination.init(std.testing.allocator, .{ .root_dir = dst_root });
        defer dst.deinit();
        _ = try dst.applyHandoff(std.testing.allocator, handoff, .{
            .transition_id = 91,
            .attempt_epoch = 1,
            .source_group_id = 111,
            .destination_group_id = 91,
            .bootstrap_complete = true,
        });
        try std.testing.expectEqual(@as(u64, 0), try dst.appliedDeltaSequence(std.testing.allocator));

        const catchup = try raft_state_machine.encodeCommittedEntries(std.testing.allocator, &.{
            .{ .term = 1, .index = 5, .entry_type = .normal, .data = @constCast("put:doc:x={\"v\":\"right-1\"}") },
        });
        defer std.testing.allocator.free(catchup);
        try src.snapshotBuilder().applyBatch(.{
            .group_id = 111,
            .commit_index = 5,
            .entries_bytes = catchup,
        });

        const deltas = try src.listSplitDeltasAfter(std.testing.allocator, 111, handoff.base_delta_sequence);
        defer shard_mod.freeDeltas(std.testing.allocator, deltas);
        try dst.applyDeltas(std.testing.allocator, deltas);
        try std.testing.expectEqual(@as(u64, 5), try dst.appliedDeltaSequence(std.testing.allocator));
    }

    {
        var reopened = try Destination.init(std.testing.allocator, .{ .root_dir = dst_root });
        defer reopened.deinit();
        try std.testing.expectEqualStrings("doc:m", reopened.getRange().start);
        try std.testing.expectEqualStrings("doc:z", reopened.getRange().end);
        try std.testing.expectEqual(@as(u64, 5), try reopened.appliedDeltaSequence(std.testing.allocator));
        const right = (try reopened.get(std.testing.allocator, "doc:x")) orelse return error.TestExpectedEqual;
        defer std.testing.allocator.free(right);
        try std.testing.expectEqualStrings("{\"v\":\"right-1\"}", right);
    }
}

test "db split sync coordinator resumes catch-up across source and destination reopen" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const src_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/db-sync-src", .{tmp.sub_path});
    defer std.testing.allocator.free(src_root);
    const dst_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/db-sync-dst", .{tmp.sub_path});
    defer std.testing.allocator.free(dst_root);

    {
        var source = try data_store.RaftApplyStore.init(std.testing.allocator, .{ .root_dir = src_root });
        defer source.deinit();
        const setup = try raft_state_machine.encodeCommittedEntries(std.testing.allocator, &.{
            .{ .term = 1, .index = 1, .entry_type = .normal, .data = @constCast("range:doc:a:doc:z") },
            .{ .term = 1, .index = 2, .entry_type = .normal, .data = @constCast("put:doc:b={\"v\":\"left-0\"}") },
            .{ .term = 1, .index = 3, .entry_type = .normal, .data = @constCast("put:doc:t={\"v\":\"right-0\"}") },
            .{ .term = 1, .index = 4, .entry_type = .normal, .data = @constCast("split_prepare:92:1:122:doc:m") },
            .{ .term = 1, .index = 5, .entry_type = .normal, .data = @constCast("split_start:92:1:122:doc:m") },
        });
        defer std.testing.allocator.free(setup);
        try source.snapshotBuilder().applyBatch(.{
            .group_id = 121,
            .commit_index = 5,
            .entries_bytes = setup,
        });
    }

    var coord = try SyncCoordinator.init(std.testing.allocator, .{
        .transition_id = 92,
        .attempt_epoch = 1,
        .source_root_dir = src_root,
        .dest_root_dir = dst_root,
        .source_group_id = 121,
        .dest_group_id = 122,
    });
    defer coord.deinit();

    // Placement provisions the destination range before data handoff. Range
    // ownership alone must never be interpreted as completed bootstrap.
    try coord.dest.db.updateRange(.{ .start = "doc:m", .end = "doc:z" });

    {
        const result = try coord.syncOnce();
        try std.testing.expect(result.bootstrapped);
        try std.testing.expectEqual(@as(usize, 0), result.applied_deltas);
        try std.testing.expect(result.replay_required);
        try std.testing.expect(result.replay_caught_up);
        try std.testing.expect(result.cutover_ready);
        try std.testing.expectEqual(@as(u64, 0), try coord.dest.appliedDeltaSequence(std.testing.allocator));
    }

    const catchup_1 = try raft_state_machine.encodeCommittedEntries(std.testing.allocator, &.{
        .{ .term = 1, .index = 6, .entry_type = .normal, .data = @constCast("put:doc:u={\"v\":\"right-1\"}") },
    });
    defer std.testing.allocator.free(catchup_1);
    try coord.source.snapshotBuilder().applyBatch(.{
        .group_id = 121,
        .commit_index = 6,
        .entries_bytes = catchup_1,
    });

    {
        const result = try coord.syncOnce();
        try std.testing.expect(!result.bootstrapped);
        try std.testing.expectEqual(@as(usize, 1), result.applied_deltas);
        try std.testing.expect(result.replay_required);
        try std.testing.expect(result.replay_caught_up);
        try std.testing.expect(result.cutover_ready);
        try std.testing.expectEqual(@as(u64, 6), try coord.dest.appliedDeltaSequence(std.testing.allocator));
    }

    try coord.reopenSource();
    try coord.reopenDestination();

    {
        const status = try coord.status();
        try std.testing.expect(status.bootstrapped);
        try std.testing.expect(status.replay_required);
        try std.testing.expect(status.replay_caught_up);
        try std.testing.expect(status.cutover_ready);
        try std.testing.expectEqual(@as(u64, 6), status.source_delta_sequence);
        try std.testing.expectEqual(@as(u64, 6), status.dest_delta_sequence);
    }

    const catchup_2 = try raft_state_machine.encodeCommittedEntries(std.testing.allocator, &.{
        .{ .term = 1, .index = 7, .entry_type = .normal, .data = @constCast("put:doc:x={\"v\":\"right-2\"}") },
        .{ .term = 1, .index = 8, .entry_type = .normal, .data = @constCast("put:doc:c={\"v\":\"left-1\"}") },
        .{ .term = 1, .index = 9, .entry_type = .normal, .data = @constCast("del:doc:t") },
    });
    defer std.testing.allocator.free(catchup_2);
    try coord.source.snapshotBuilder().applyBatch(.{
        .group_id = 121,
        .commit_index = 9,
        .entries_bytes = catchup_2,
    });

    {
        const result = try coord.syncOnce();
        try std.testing.expect(!result.bootstrapped);
        // Each committed entry advances the cluster-stable cursor, including
        // an entry whose document is filtered out by destination ownership.
        try std.testing.expectEqual(@as(usize, 3), result.applied_deltas);
        try std.testing.expect(result.replay_required);
        try std.testing.expect(result.replay_caught_up);
        try std.testing.expect(result.cutover_ready);
        try std.testing.expectEqual(@as(u64, 9), try coord.dest.appliedDeltaSequence(std.testing.allocator));
        try std.testing.expect((try coord.dest.get(std.testing.allocator, "doc:t")) == null);
        const u = (try coord.dest.get(std.testing.allocator, "doc:u")) orelse return error.TestExpectedEqual;
        defer std.testing.allocator.free(u);
        try std.testing.expectEqualStrings("{\"v\":\"right-1\"}", u);
        const x = (try coord.dest.get(std.testing.allocator, "doc:x")) orelse return error.TestExpectedEqual;
        defer std.testing.allocator.free(x);
        try std.testing.expectEqualStrings("{\"v\":\"right-2\"}", x);
        try std.testing.expect((try coord.dest.get(std.testing.allocator, "doc:c")) == null);
    }
}

test "db split sync coordinator allocates destination identity namespace" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const src_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/db-sync-identity-src", .{tmp.sub_path});
    defer std.testing.allocator.free(src_root);
    const dst_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/db-sync-identity-dst", .{tmp.sub_path});
    defer std.testing.allocator.free(dst_root);

    {
        var source = try data_store.RaftApplyStore.init(std.testing.allocator, .{ .root_dir = src_root });
        defer source.deinit();
        const setup = try raft_state_machine.encodeCommittedEntries(std.testing.allocator, &.{
            .{ .term = 1, .index = 1, .entry_type = .normal, .data = @constCast("range:doc:a:doc:z") },
            .{ .term = 1, .index = 2, .entry_type = .normal, .data = @constCast("put:doc:t={\"v\":\"right-0\"}") },
            .{ .term = 1, .index = 3, .entry_type = .normal, .data = @constCast("split_prepare:7022:1:7022:doc:m") },
            .{ .term = 1, .index = 4, .entry_type = .normal, .data = @constCast("split_start:7022:1:7022:doc:m") },
        });
        defer std.testing.allocator.free(setup);
        try source.snapshotBuilder().applyBatch(.{
            .group_id = 7021,
            .commit_index = 4,
            .entries_bytes = setup,
        });
    }

    const destination_namespace = doc_identity.Namespace{
        .table_id = 70,
        .shard_id = 7022,
        .range_id = 9102,
    };
    var coord = try SyncCoordinator.init(std.testing.allocator, .{
        .transition_id = 7022,
        .attempt_epoch = 1,
        .source_root_dir = src_root,
        .dest_root_dir = dst_root,
        .source_group_id = 7021,
        .dest_group_id = 7022,
        .dest = .{ .root_dir = dst_root, .db = .{ .identity_namespace = destination_namespace } },
    });
    defer coord.deinit();

    const result = try coord.syncOnce();
    try std.testing.expect(result.bootstrapped);
    const value = (try coord.dest.get(std.testing.allocator, "doc:t")) orelse return error.TestExpectedEqual;
    defer std.testing.allocator.free(value);
    try std.testing.expectEqualStrings("{\"v\":\"right-0\"}", value);

    const stats = try coord.dest.db.stats(std.testing.allocator);
    try std.testing.expectEqual(destination_namespace.table_id, stats.doc_identity.namespace_table_id);
    try std.testing.expectEqual(destination_namespace.shard_id, stats.doc_identity.namespace_shard_id);
    try std.testing.expectEqual(destination_namespace.range_id, stats.doc_identity.namespace_range_id);
    try std.testing.expectEqual(@as(u64, 1), stats.doc_identity.allocated_ordinals);
    try std.testing.expect(!stats.doc_identity.rebuild_required);
}

test "db split status rejects stale destination identity namespace" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const src_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/db-sync-status-stale-identity-src", .{tmp.sub_path});
    defer std.testing.allocator.free(src_root);
    const dst_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/db-sync-status-stale-identity-dst", .{tmp.sub_path});
    defer std.testing.allocator.free(dst_root);

    {
        var source = try data_store.RaftApplyStore.init(std.testing.allocator, .{ .root_dir = src_root });
        defer source.deinit();
    }

    const stale_namespace = doc_identity.Namespace{
        .table_id = 70,
        .shard_id = 7022,
        .range_id = 9101,
    };
    const expected_namespace = doc_identity.Namespace{
        .table_id = 70,
        .shard_id = 7022,
        .range_id = 9102,
    };
    {
        var dest = try Destination.init(std.testing.allocator, .{
            .root_dir = dst_root,
            .db = .{ .identity_namespace = stale_namespace },
        });
        defer dest.deinit();
        try dest.db.batch(.{
            .writes = &.{.{ .key = "doc:t", .value = "{\"v\":\"right-0\"}" }},
        });
    }

    try std.testing.expectError(error.DocIdentityNamespaceMismatch, observeSplitStatus(std.testing.allocator, .{
        .transition_id = 7022,
        .attempt_epoch = 1,
        .source_root_dir = src_root,
        .dest_root_dir = dst_root,
        .source_group_id = 7021,
        .dest_group_id = 7022,
        .source = .{ .root_dir = src_root },
        .dest = .{
            .root_dir = dst_root,
            .db = .{
                .identity_namespace = expected_namespace,
                .prefer_existing_identity_namespace = true,
            },
        },
    }));
}

test "db split status borrows the live raft apply store without a second writer" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const src_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/db-sync-status-borrowed-src", .{tmp.sub_path});
    defer std.testing.allocator.free(src_root);
    const dst_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/db-sync-status-borrowed-dst", .{tmp.sub_path});
    defer std.testing.allocator.free(dst_root);

    var source = try data_store.RaftApplyStore.init(std.testing.allocator, .{ .root_dir = src_root });
    defer source.deinit();
    {
        var dest = try Destination.init(std.testing.allocator, .{ .root_dir = dst_root });
        dest.deinit();
    }

    const status = try observeSplitStatus(std.testing.allocator, .{
        .transition_id = 7002,
        .attempt_epoch = 1,
        .source_root_dir = src_root,
        .dest_root_dir = dst_root,
        .source_group_id = 7001,
        .dest_group_id = 7002,
        .source = .{ .root_dir = src_root },
        .source_store = &source,
        .dest = .{ .root_dir = dst_root },
    });
    try std.testing.expectEqual(SplitTransitionPhase.prepare, status.phase);
    try std.testing.expect(!status.bootstrapped);
}

test "db split status uses source acknowledgement without opening destination" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const src_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/db-sync-status-source-ack-src", .{tmp.sub_path});
    defer std.testing.allocator.free(src_root);
    const progress_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/db-sync-status-source-ack-progress", .{tmp.sub_path});
    defer std.testing.allocator.free(progress_root);
    const missing_dest_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/db-sync-status-source-ack-missing-dest", .{tmp.sub_path});
    defer std.testing.allocator.free(missing_dest_root);

    var source = try data_store.RaftApplyStore.init(std.testing.allocator, .{ .root_dir = src_root });
    defer source.deinit();
    var progress = try db_mod.DB.open(std.testing.allocator, progress_root, .{});
    defer progress.close();
    try progress.setSplitBootstrapMarker(.{
        .transition_id = 7002,
        .attempt_epoch = 1,
        .source_group_id = 7001,
        .destination_group_id = 7002,
        .bootstrap_complete = true,
    });
    try progress.setSplitDeltaFinalSeq(4);

    const status = try observeSplitStatus(std.testing.allocator, .{
        .transition_id = 7002,
        .attempt_epoch = 1,
        .source_root_dir = src_root,
        .dest_root_dir = missing_dest_root,
        .source_group_id = 7001,
        .dest_group_id = 7002,
        .source = .{ .root_dir = src_root },
        .source_store = &source,
        .progress_db = &progress,
    });
    try std.testing.expectEqual(SplitTransitionPhase.prepare, status.phase);
    try std.testing.expect(!status.bootstrapped);
    try std.testing.expect(!status.destination_ready_for_reads);
}

test "db split sync coordinator tracks explicit split transition phases" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const src_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/db-sync-phase-src", .{tmp.sub_path});
    defer std.testing.allocator.free(src_root);
    const dst_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/db-sync-phase-dst", .{tmp.sub_path});
    defer std.testing.allocator.free(dst_root);

    var source = try data_store.RaftApplyStore.init(std.testing.allocator, .{ .root_dir = src_root });
    defer source.deinit();

    const prepare = try raft_state_machine.encodeCommittedEntries(std.testing.allocator, &.{
        .{ .term = 1, .index = 1, .entry_type = .normal, .data = @constCast("range:doc:a:doc:z") },
        .{ .term = 1, .index = 2, .entry_type = .normal, .data = @constCast("put:doc:b={\"v\":\"left-0\"}") },
        .{ .term = 1, .index = 3, .entry_type = .normal, .data = @constCast("put:doc:t={\"v\":\"right-0\"}") },
        .{ .term = 1, .index = 4, .entry_type = .normal, .data = @constCast("split_prepare:132:1:132:doc:m") },
    });
    defer std.testing.allocator.free(prepare);
    try source.snapshotBuilder().applyBatch(.{
        .group_id = 131,
        .commit_index = 4,
        .entries_bytes = prepare,
    });

    var coord = try SyncCoordinator.init(std.testing.allocator, .{
        .transition_id = 132,
        .attempt_epoch = 1,
        .source_root_dir = src_root,
        .dest_root_dir = dst_root,
        .source_group_id = 131,
        .dest_group_id = 132,
        .source_store = &source,
    });
    defer coord.deinit();

    {
        const status = try coord.status();
        try std.testing.expectEqual(SplitTransitionPhase.prepare, status.phase);
        try std.testing.expectEqual(shard_mod.SplitPhase.prepare, status.source_split_phase.?);
        try std.testing.expect(!status.bootstrapped);
        try std.testing.expect(!status.destination_ready_for_reads);
        const result = try coord.syncOnce();
        try std.testing.expect(!result.bootstrapped);
        try std.testing.expectEqual(@as(usize, 0), result.applied_deltas);
    }

    const start = try raft_state_machine.encodeCommittedEntries(std.testing.allocator, &.{
        .{ .term = 1, .index = 5, .entry_type = .normal, .data = @constCast("split_start:132:1:132:doc:m") },
    });
    defer std.testing.allocator.free(start);
    try coord.source.snapshotBuilder().applyBatch(.{
        .group_id = 131,
        .commit_index = 5,
        .entries_bytes = start,
    });

    {
        const status = try coord.status();
        try std.testing.expectEqual(SplitTransitionPhase.bootstrap_peer, status.phase);
        const result = try coord.syncOnce();
        try std.testing.expect(result.bootstrapped);
        try std.testing.expectEqual(@as(usize, 0), result.applied_deltas);
        const post = try coord.status();
        try std.testing.expectEqual(SplitTransitionPhase.cutover_ready, post.phase);
        try std.testing.expect(post.destination_ready_for_reads);
    }

    const delta = try raft_state_machine.encodeCommittedEntries(std.testing.allocator, &.{
        .{ .term = 1, .index = 6, .entry_type = .normal, .data = @constCast("put:doc:x={\"v\":\"right-1\"}") },
    });
    defer std.testing.allocator.free(delta);
    try coord.source.snapshotBuilder().applyBatch(.{
        .group_id = 131,
        .commit_index = 6,
        .entries_bytes = delta,
    });

    {
        const status = try coord.status();
        try std.testing.expectEqual(SplitTransitionPhase.replay_deltas, status.phase);
        try std.testing.expect(!status.destination_ready_for_reads);
        const result = try coord.syncOnce();
        try std.testing.expect(!result.bootstrapped);
        try std.testing.expectEqual(@as(usize, 1), result.applied_deltas);
        const post = try coord.status();
        try std.testing.expectEqual(SplitTransitionPhase.cutover_ready, post.phase);
        try std.testing.expect(post.destination_ready_for_reads);
    }

    try std.testing.expect(try coord.finalizeSource());
    {
        const status = try coord.status();
        try std.testing.expectEqual(SplitTransitionPhase.finalized, status.phase);
        try std.testing.expect(status.destination_ready_for_reads);
    }
}

test "db split sync coordinator can start source split from prepare" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const src_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/db-sync-start-src", .{tmp.sub_path});
    defer std.testing.allocator.free(src_root);
    const dst_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/db-sync-start-dst", .{tmp.sub_path});
    defer std.testing.allocator.free(dst_root);

    var source = try data_store.RaftApplyStore.init(std.testing.allocator, .{ .root_dir = src_root });
    defer source.deinit();

    const prepare = try raft_state_machine.encodeCommittedEntries(std.testing.allocator, &.{
        .{ .term = 1, .index = 1, .entry_type = .normal, .data = @constCast("range:doc:a:doc:z") },
        .{ .term = 1, .index = 2, .entry_type = .normal, .data = @constCast("split_prepare:134:1:134:doc:m") },
    });
    defer std.testing.allocator.free(prepare);
    try source.snapshotBuilder().applyBatch(.{
        .group_id = 133,
        .commit_index = 2,
        .entries_bytes = prepare,
    });

    var coord = try SyncCoordinator.init(std.testing.allocator, .{
        .transition_id = 134,
        .attempt_epoch = 1,
        .source_root_dir = src_root,
        .dest_root_dir = dst_root,
        .source_group_id = 133,
        .dest_group_id = 134,
        .source_store = &source,
    });
    defer coord.deinit();

    const before = try coord.status();
    try std.testing.expectEqual(SplitTransitionPhase.prepare, before.phase);
    try std.testing.expect(try coord.startSourceSplit());
    const after = try coord.status();
    try std.testing.expectEqual(SplitTransitionPhase.bootstrap_peer, after.phase);
}

test "db split sync coordinator can prepare source split again after rollback" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const src_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/db-sync-reprepare-src", .{tmp.sub_path});
    defer std.testing.allocator.free(src_root);
    const dst_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/db-sync-reprepare-dst", .{tmp.sub_path});
    defer std.testing.allocator.free(dst_root);

    {
        var source = try data_store.RaftApplyStore.init(std.testing.allocator, .{ .root_dir = src_root });
        defer source.deinit();

        const setup = try raft_state_machine.encodeCommittedEntries(std.testing.allocator, &.{
            .{ .term = 1, .index = 1, .entry_type = .normal, .data = @constCast("range:doc:a:doc:z") },
            .{ .term = 1, .index = 2, .entry_type = .normal, .data = @constCast("put:doc:b={\"v\":\"left-0\"}") },
            .{ .term = 1, .index = 3, .entry_type = .normal, .data = @constCast("put:doc:t={\"v\":\"right-0\"}") },
            .{ .term = 1, .index = 4, .entry_type = .normal, .data = @constCast("split_prepare:136:1:136:doc:m") },
        });
        defer std.testing.allocator.free(setup);
        try source.snapshotBuilder().applyBatch(.{
            .group_id = 135,
            .commit_index = 4,
            .entries_bytes = setup,
        });
    }

    var coord = try SyncCoordinator.init(std.testing.allocator, .{
        .transition_id = 136,
        .attempt_epoch = 1,
        .source_root_dir = src_root,
        .dest_root_dir = dst_root,
        .source_group_id = 135,
        .dest_group_id = 136,
    });
    defer coord.deinit();

    try std.testing.expect(try coord.startSourceSplit());
    {
        const started = try coord.status();
        try std.testing.expectEqual(SplitTransitionPhase.bootstrap_peer, started.phase);
    }

    try std.testing.expect(try coord.rollbackSource());
    {
        const rolled_back = try coord.status();
        try std.testing.expectEqual(SplitTransitionPhase.rolled_back, rolled_back.phase);
        try std.testing.expectEqual(shard_state_store.SplitPhase.none, rolled_back.source_split_phase);
    }

    // A durable rollback terminal fences the completed attempt. Re-prepare as
    // a successor attempt instead of reusing the rolled-back identity.
    coord.transition_id = 137;
    coord.attempt_epoch = 2;
    try std.testing.expect(try coord.prepareSourceSplit("doc:m", "doc:z"));
    {
        const prepared = try coord.status();
        try std.testing.expectEqual(SplitTransitionPhase.prepare, prepared.phase);
        try std.testing.expectEqual(shard_state_store.SplitPhase.prepare, prepared.source_split_phase);
    }
}

test "db split coordinator rejects mismatched active transition destination" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const src_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/db-split-identity-src", .{tmp.sub_path});
    defer std.testing.allocator.free(src_root);
    const dst_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/db-split-identity-dst", .{tmp.sub_path});
    defer std.testing.allocator.free(dst_root);

    var source = try data_store.RaftApplyStore.init(std.testing.allocator, .{ .root_dir = src_root });
    defer source.deinit();

    const setup = try raft_state_machine.encodeCommittedEntries(std.testing.allocator, &.{
        .{ .term = 1, .index = 1, .entry_type = .normal, .data = @constCast("range:doc:a:doc:z") },
    });
    defer std.testing.allocator.free(setup);
    try source.snapshotBuilder().applyBatch(.{
        .group_id = 301,
        .commit_index = 1,
        .entries_bytes = setup,
    });

    {
        var coord = try SyncCoordinator.init(std.testing.allocator, .{
            .transition_id = 302,
            .attempt_epoch = 1,
            .source_root_dir = src_root,
            .dest_root_dir = dst_root,
            .source_group_id = 301,
            .dest_group_id = 303,
            .source_store = &source,
        });
        defer coord.deinit();

        const prepare = try raft_state_machine.encodeCommittedEntries(std.testing.allocator, &.{
            .{ .term = 1, .index = 2, .entry_type = .normal, .data = @constCast("split_prepare:302:1:302:doc:m") },
        });
        defer std.testing.allocator.free(prepare);
        try source.snapshotBuilder().applyBatch(.{
            .group_id = 301,
            .commit_index = 2,
            .entries_bytes = prepare,
        });

        try std.testing.expectError(error.ConflictingSplitTransition, coord.validateTransitionCoordinates(302, 1, 301, 302));
        try std.testing.expectError(error.ConflictingSplitTransition, coord.status());
        try std.testing.expectError(error.ConflictingSplitTransition, coord.prepareSourceSplit("doc:m", "doc:z"));
        try std.testing.expectError(error.ConflictingSplitTransition, coord.startSourceSplit());
        try std.testing.expectError(error.ConflictingSplitTransition, coord.ensureBootstrapped());
        try std.testing.expectError(error.ConflictingSplitTransition, coord.catchUp());
        try std.testing.expectError(error.ConflictingSplitTransition, coord.finalizeSource());
        try std.testing.expectError(error.ConflictingSplitTransition, coord.rollbackSource());
        try std.testing.expectError(error.ConflictingSplitTransition, coord.syncOnce());
        try std.testing.expectError(error.ConflictingSplitTransition, coord.reopenDestination());
    }

    try std.testing.expectError(error.ConflictingSplitTransition, SyncCoordinator.init(std.testing.allocator, .{
        .transition_id = 302,
        .attempt_epoch = 1,
        .source_root_dir = src_root,
        .dest_root_dir = dst_root,
        .source_group_id = 301,
        .dest_group_id = 303,
        .source_store = &source,
    }));
}

test "db split coordinator remains closed after failed reopen" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const source_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/db-split-reopen-failure-source", .{tmp.sub_path});
    defer std.testing.allocator.free(source_root);
    const destination_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/db-split-reopen-failure-destination", .{tmp.sub_path});
    defer std.testing.allocator.free(destination_root);
    const second_source_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/db-split-reopen-failure-source-2", .{tmp.sub_path});
    defer std.testing.allocator.free(second_source_root);
    const second_destination_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/db-split-reopen-failure-destination-2", .{tmp.sub_path});
    defer std.testing.allocator.free(second_destination_root);

    {
        var coordinator = try SyncCoordinator.init(std.testing.allocator, .{
            .transition_id = 4102,
            .attempt_epoch = 1,
            .source_root_dir = source_root,
            .dest_root_dir = destination_root,
            .source_group_id = 4101,
            .dest_group_id = 4102,
        });
        defer coordinator.deinit();

        var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = 0 });
        try std.testing.expectError(error.OutOfMemory, coordinator.reopenSourceWithAllocator(failing.allocator()));
        try std.testing.expectError(error.SplitCoordinatorSourceClosed, coordinator.status());
        try std.testing.expectError(error.SplitCoordinatorSourceClosed, coordinator.syncOnce());
    }

    {
        var coordinator = try SyncCoordinator.init(std.testing.allocator, .{
            .transition_id = 4202,
            .attempt_epoch = 1,
            .source_root_dir = second_source_root,
            .dest_root_dir = second_destination_root,
            .source_group_id = 4201,
            .dest_group_id = 4202,
        });
        defer coordinator.deinit();

        var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = 0 });
        try std.testing.expectError(error.OutOfMemory, coordinator.reopenDestinationWithAllocator(failing.allocator()));
        try std.testing.expectError(error.SplitCoordinatorDestinationClosed, coordinator.status());
        try std.testing.expectError(error.SplitCoordinatorDestinationClosed, coordinator.syncOnce());
    }
}

test "db merge coordinator copies committed outcomes without replaying transforms or aborted intents" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const donor_root = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/merge-outcomes-donor", .{tmp.sub_path});
    defer alloc.free(donor_root);
    const receiver_root = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/merge-outcomes-receiver", .{tmp.sub_path});
    defer alloc.free(receiver_root);
    var donor_db = try db_mod.DB.open(alloc, donor_root, .{ .start_index_workers = false });
    defer donor_db.close();
    try donor_db.updateRange(.{ .start = "doc:m", .end = "doc:z" });
    try donor_db.addIndex(.{ .name = "gr_v1", .kind = .graph, .config_json = "{}" });
    var donor = try data_store.RaftApplyStore.init(alloc, .{ .root_dir = donor_root });
    defer donor.deinit();
    const Helpers = struct {
        fn release(_: *anyopaque) void {}
        fn append(store: *data_store.RaftApplyStore, index: u64, req: db_types.BatchRequest) !void {
            const encoded = try data_raft_batch.encode(std.testing.allocator, "docs", req);
            defer std.testing.allocator.free(encoded);
            const entries = try raft_state_machine.encodeCommittedEntries(std.testing.allocator, &.{.{ .term = 1, .index = index, .entry_type = .normal, .data = encoded }});
            defer std.testing.allocator.free(entries);
            try store.snapshotBuilder().applyBatch(.{ .group_id = 141, .commit_index = index, .entries_bytes = entries });
        }
        fn expectCount(receiver: *db_mod.DB, count: i64) !void {
            const raw = (try receiver.get(std.testing.allocator, "doc:t")).?;
            defer std.testing.allocator.free(raw);
            var parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, raw, .{});
            defer parsed.deinit();
            try std.testing.expectEqual(count, parsed.value.object.get("count").?.integer);
            try std.testing.expect((try receiver.get(std.testing.allocator, "doc:u")) == null);
            const edges = try receiver.getEdges(std.testing.allocator, "gr_v1", "doc:t", "links", .out);
            defer @import("antfly_local_sources").graph_graph.GraphIndex.freeEdges(std.testing.allocator, edges);
            try std.testing.expectEqual(@as(usize, 1), edges.len);
            try std.testing.expectEqualStrings("doc:y", edges[0].target);
        }
    };
    const range_entry = try raft_state_machine.encodeCommittedEntries(alloc, &.{.{ .term = 1, .index = 1, .entry_type = .normal, .data = @constCast("range:doc:m:doc:z") }});
    defer alloc.free(range_entry);
    try donor.snapshotBuilder().applyBatch(.{ .group_id = 141, .commit_index = 1, .entries_bytes = range_entry });
    const original: db_types.BatchRequest = .{ .writes = &.{.{ .key = "doc:t", .value = "{\"count\":0,\"_edges\":{\"gr_v1\":{\"links\":[{\"target\":\"doc:y\"}]}}}" }} };
    const increment: db_types.BatchRequest = .{ .transforms = &.{.{ .key = "doc:t", .operations = &.{.{ .op = .inc, .path = "count", .value_json = "1" }} }} };
    try donor_db.batch(original);
    try Helpers.append(&donor, 2, original);
    try donor_db.batch(increment);
    try Helpers.append(&donor, 3, increment);
    const txn = try donor_db.beginTransaction(100);
    const intent_writes = [_]db_types.BatchWrite{.{ .key = "doc:u", .value = "{\"aborted\":true}" }};
    const intents = [_]db_types.TransactionWrite{.{ .key = intent_writes[0].key, .value = intent_writes[0].value }};
    try donor_db.writeTransaction(txn, .{ .writes = &intents });
    try Helpers.append(&donor, 4, .{ .writes = &intent_writes, .transaction = .{ .prepare = .{ .txn_id = txn, .topology_epoch = 1 } } });
    try donor_db.abortTransaction(txn, 101);
    try Helpers.append(&donor, 5, .{ .transaction = .{ .resolve = .{ .txn_id = txn, .status = .aborted, .commit_version = 101 } } });

    var coord = try MergeCoordinator.init(alloc, .{
        .donor_root_dir = donor_root,
        .receiver_root_dir = receiver_root,
        .donor_group_id = 141,
        .receiver_group_id = 142,
        .donor_store = &donor,
        .donor_lease = .{ .db = &donor_db, .ctx = &donor_db, .release_fn = Helpers.release },
    });
    defer coord.deinit();
    try coord.receiver.db.updateRange(.{ .start = "doc:a", .end = "doc:m" });
    try coord.receiver.db.addIndex(.{ .name = "gr_v1", .kind = .graph, .config_json = "{}" });
    try coord.receiver.db.batch(.{ .writes = &.{.{ .key = "doc:b", .value = "{}" }} });
    try coord.acceptDonorRange();
    try std.testing.expect(try coord.ensureReceiverBootstrapped());
    try Helpers.expectCount(coord.receiver.db, 1);

    // Tail refresh must also use outcomes: delete/recreate then transform,
    // plus a failed conditional prepare whose raw writes remain in the log.
    try donor_db.batch(.{ .deletes = &.{"doc:t"} });
    try Helpers.append(&donor, 6, .{ .deletes = &.{"doc:t"} });
    try donor_db.batch(original);
    try Helpers.append(&donor, 7, original);
    try donor_db.batch(increment);
    try Helpers.append(&donor, 8, increment);
    const failed_txn = try donor_db.beginTransaction(200);
    const predicates = [_]db_types.TransactionVersionPredicate{.{ .key = "doc:u", .expected_version = 999 }};
    try std.testing.expectError(error.VersionConflict, donor_db.writeTransaction(failed_txn, .{ .writes = &intents, .predicates = &predicates }));
    try Helpers.append(&donor, 9, .{ .writes = &intent_writes, .predicates = &predicates, .transaction = .{ .prepare = .{ .txn_id = failed_txn, .topology_epoch = 1 } } });
    try donor_db.abortTransaction(failed_txn, 201);
    try Helpers.append(&donor, 10, .{ .transaction = .{ .resolve = .{ .txn_id = failed_txn, .status = .aborted, .commit_version = 201 } } });
    try std.testing.expectEqual(@as(usize, 5), try coord.catchUp());
    try Helpers.expectCount(coord.receiver.db, 1);
    try donor_db.batch(.{ .deletes = &.{"doc:t"} });
    try Helpers.append(&donor, 11, .{ .deletes = &.{"doc:t"} });
    try std.testing.expectEqual(@as(usize, 1), try coord.catchUp());
    try std.testing.expect((try coord.receiver.get(alloc, "doc:t")) == null);
    const preserved = (try coord.receiver.get(alloc, "doc:b")).?;
    defer alloc.free(preserved);
    try std.testing.expectEqualStrings("{}", preserved);
    try std.testing.expectEqual(@as(usize, 0), try coord.catchUp());
}

test "db merge coordinator offline copy bounds memory and retries partial pages after reopen" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const donor_root = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/merge-paged-donor", .{tmp.sub_path});
    defer alloc.free(donor_root);
    const receiver_root = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/merge-paged-receiver", .{tmp.sub_path});
    defer alloc.free(receiver_root);
    const Helpers = struct {
        fn apply(store: *data_store.RaftApplyStore, index: u64, request: db_types.BatchRequest) !void {
            const a = std.testing.allocator;
            const encoded = try data_raft_batch.encode(a, "docs", request);
            defer a.free(encoded);
            const entries = try raft_state_machine.encodeCommittedEntries(a, &.{.{ .term = 1, .index = index, .entry_type = .normal, .data = encoded }});
            defer a.free(entries);
            try store.snapshotBuilder().applyBatch(.{ .group_id = 141, .commit_index = index, .entries_bytes = entries });
        }
    };
    const payload = try alloc.alloc(u8, 32 * 1024);
    defer alloc.free(payload);
    @memset(payload, 'x');
    const value = try std.fmt.allocPrint(alloc, "{{\"payload\":\"{s}\"}}", .{payload});
    defer alloc.free(value);
    {
        var donor = try data_store.RaftApplyStore.init(alloc, .{ .root_dir = donor_root });
        defer donor.deinit();
        const entries = try raft_state_machine.encodeCommittedEntries(alloc, &.{.{ .term = 1, .index = 1, .entry_type = .normal, .data = @constCast("range:doc:m:doc:z") }});
        defer alloc.free(entries);
        try donor.snapshotBuilder().applyBatch(.{ .group_id = 141, .commit_index = 1, .entries_bytes = entries });
        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();
        var writes: [256]db_types.BatchWrite = undefined;
        for (&writes, 0..) |*write, i| write.* = .{
            .key = try std.fmt.allocPrint(arena.allocator(), "doc:m{d:0>4}", .{i}),
            .value = value,
        };
        try Helpers.apply(&donor, 2, .{ .writes = &writes });
        // Install malformed historical projection data through the raw
        // projection fixture, rather than an invalid JSON batch envelope.
        const malformed = try raft_state_machine.encodeCommittedEntries(alloc, &.{.{ .term = 1, .index = 3, .entry_type = .normal, .data = @constCast("put:doc:m0129=invalid-json") }});
        defer alloc.free(malformed);
        try donor.snapshotBuilder().applyBatch(.{ .group_id = 141, .commit_index = 3, .entries_bytes = malformed });
    }
    {
        var receiver = try Destination.init(alloc, .{ .root_dir = receiver_root });
        defer receiver.deinit();
        try receiver.db.updateRange(.{ .start = "doc:a", .end = "doc:m" });
        try receiver.db.batch(.{ .writes = &.{.{ .key = "doc:b", .value = "{}" }} });
    }
    const config: MergeConfig = .{
        .donor_root_dir = donor_root,
        .receiver_root_dir = receiver_root,
        .donor_group_id = 141,
        .receiver_group_id = 142,
    };
    {
        var coord = try MergeCoordinator.init(alloc, config);
        defer coord.deinit();
        try coord.acceptDonorRange();
        try std.testing.expectError(error.SyntaxError, coord.ensureReceiverBootstrapped());
        try std.testing.expect(!coord.bootstrap_complete);
        // At least one committed page precedes the malformed later row; no
        // completion watermark may certify that partially populated receiver.
        const copied = (try coord.receiver.get(alloc, "doc:m0000")) orelse return error.TestExpectedEqual;
        defer alloc.free(copied);
        try std.testing.expectEqualStrings(value, copied);
        try std.testing.expectEqual(@as(u64, 0), coord.bootstrap_applied_index);
        try Helpers.apply(coord.donor, 4, .{ .writes = &.{.{ .key = "doc:m0129", .value = value }} });
    }
    {
        var coord = try MergeCoordinator.init(alloc, config);
        defer coord.deinit();
        try std.testing.expect(!coord.bootstrap_complete);
        // Eight MiB of source JSON must fit into four MiB of reusable caller
        // scratch. This runs the production page loop, not a mock page source.
        const scratch = try alloc.alloc(u8, 4 * 1024 * 1024);
        defer alloc.free(scratch);
        var fixed = std.heap.FixedBufferAllocator.init(scratch);
        try coord.copyProjectedDonorDocuments(fixed.allocator(), .{ .start = "doc:m", .end = "doc:z" });
        try std.testing.expect(try coord.ensureReceiverBootstrapped());
        try std.testing.expectEqual(@as(u64, 2), coord.copy_attempt.sequence);
        try std.testing.expectEqual(@as(u64, 4), coord.bootstrap_applied_index);
        const copied = (try coord.receiver.get(alloc, "doc:m0255")) orelse return error.TestExpectedEqual;
        defer alloc.free(copied);
        try std.testing.expectEqualStrings(value, copied);
        const preserved = (try coord.receiver.get(alloc, "doc:b")) orelse return error.TestExpectedEqual;
        defer alloc.free(preserved);
        try std.testing.expectEqualStrings("{}", preserved);
    }
}

test "db merge receiver cleanup retires orphan graph ttl artifacts" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/merge-orphan-graph", .{tmp.sub_path});
    defer alloc.free(root);

    var receiver = try Destination.init(alloc, .{ .root_dir = root });
    defer receiver.deinit();
    try receiver.db.updateRange(.{ .start = "doc:a", .end = "doc:z" });
    try receiver.db.addIndex(.{ .name = "links", .kind = .graph, .config_json =
        \\{"ttl":{"duration":"1h"}}
    });
    try receiver.db.batch(.{ .graph_writes = &.{.{
        .index_name = "links",
        .source = "doc:m",
        .target = "doc:n",
        .edge_type = "related",
    }}, .sync_level = .full_index });
    try std.testing.expect((try receiver.db.get(alloc, "doc:m")) == null);
    const artifact_key = try internal_keys.graphEdgeArtifactKeyAlloc(alloc, "doc:m", "links", "related", "doc:n");
    defer alloc.free(artifact_key);
    const before = try receiver.db.core.store.get(alloc, artifact_key);
    defer alloc.free(before);

    try receiver.deleteDocsInRange(alloc, .{ .start = "doc:m", .end = "doc:z" });
    try std.testing.expectError(error.NotFound, receiver.db.core.store.get(alloc, artifact_key));
    const due = try receiver.db.core.store.scanPrefix(alloc, &internal_keys.graph_edge_expiration_index_prefix);
    defer @import("antfly_local_sources").storage_docstore.DocStore.freeResults(alloc, due);
    try std.testing.expectEqual(@as(usize, 0), due.len);
}

test "db merge receiver keeps its own documents at and past the donor range end" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/db-merge-range-end", .{tmp.sub_path});
    defer alloc.free(root);
    var receiver = try Destination.init(alloc, .{ .root_dir = root });
    defer receiver.deinit();
    try receiver.db.updateRange(.{ .start = "a", .end = "z" });
    // "l" is the donor's; the rest begin at or share the prefix of its end.
    const keys = [_][]const u8{ "l", "m", "m\x00", "m1", "ma", "n" };
    for (keys) |key| try receiver.db.batch(.{ .writes = &.{.{ .key = key, .value = "{\"v\":1}" }}, .sync_level = .write });

    const page = try receiver.db.mergeDocumentsPage(alloc, .{ .start = "a", .end = "m" }, null);
    defer {
        for (page) |row| {
            alloc.free(row.key);
            alloc.free(row.value);
        }
        alloc.free(page);
    }
    try std.testing.expectEqual(@as(usize, 1), page.len);
    try std.testing.expectEqualStrings("l", page[0].key);

    try receiver.deleteDocsInRange(alloc, .{ .start = "a", .end = "m" });
    for (keys, 0..) |key, i| {
        const value = try receiver.db.get(alloc, key);
        defer if (value) |bytes| alloc.free(bytes);
        try std.testing.expectEqual(i != 0, value != null);
    }
}

test "db merge coordinator bootstraps receiver for donor range" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const donor_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/db-merge-donor", .{tmp.sub_path});
    defer std.testing.allocator.free(donor_root);
    const receiver_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/db-merge-receiver", .{tmp.sub_path});
    defer std.testing.allocator.free(receiver_root);

    {
        var donor = try data_store.RaftApplyStore.init(std.testing.allocator, .{ .root_dir = donor_root });
        defer donor.deinit();

        const donor_setup = try raft_state_machine.encodeCommittedEntries(std.testing.allocator, &.{
            .{ .term = 1, .index = 1, .entry_type = .normal, .data = @constCast("range:doc:m:doc:z") },
            .{ .term = 1, .index = 2, .entry_type = .normal, .data = @constCast("put:doc:t={\"v\":\"donor\"}") },
            .{ .term = 1, .index = 3, .entry_type = .normal, .data = @constCast("put:doc:y={\"v\":\"donor-2\"}") },
        });
        defer std.testing.allocator.free(donor_setup);
        try donor.snapshotBuilder().applyBatch(.{
            .group_id = 141,
            .commit_index = 3,
            .entries_bytes = donor_setup,
        });
    }

    {
        var receiver = try Destination.init(std.testing.allocator, .{ .root_dir = receiver_root });
        defer receiver.deinit();
        try receiver.db.updateRange(.{ .start = "doc:a", .end = "doc:m" });
        try receiver.db.batch(.{
            .writes = &.{
                .{ .key = "doc:b", .value = "{\"v\":\"receiver\"}" },
            },
        });
    }

    var coord = try MergeCoordinator.init(std.testing.allocator, .{
        .donor_root_dir = donor_root,
        .receiver_root_dir = receiver_root,
        .donor_group_id = 141,
        .receiver_group_id = 142,
    });
    defer coord.deinit();

    {
        const status = try coord.status();
        try std.testing.expectEqual(range_transition.TransitionPhase.prepare, status.phase);
        try std.testing.expect(!status.receiver_ready_for_reads);
    }

    try coord.acceptDonorRange();
    {
        const status = try coord.status();
        try std.testing.expectEqual(range_transition.TransitionPhase.bootstrap_peer, status.phase);
    }

    {
        const status = try coord.syncOnce();
        try std.testing.expectEqual(range_transition.TransitionPhase.cutover_ready, status.phase);
        try std.testing.expect(status.receiver_ready_for_reads);
        try std.testing.expectEqualStrings("doc:a", coord.receiver.getRange().start);
        try std.testing.expectEqualStrings("doc:z", coord.receiver.getRange().end);
        const donor_doc = (try coord.receiver.get(std.testing.allocator, "doc:t")) orelse return error.TestExpectedEqual;
        defer std.testing.allocator.free(donor_doc);
        try std.testing.expectEqualStrings("{\"v\":\"donor\"}", donor_doc);
        const receiver_doc = (try coord.receiver.get(std.testing.allocator, "doc:b")) orelse return error.TestExpectedEqual;
        defer std.testing.allocator.free(receiver_doc);
        try std.testing.expectEqualStrings("{\"v\":\"receiver\"}", receiver_doc);
    }

    const catchup = try raft_state_machine.encodeCommittedEntries(std.testing.allocator, &.{
        .{ .term = 1, .index = 4, .entry_type = .normal, .data = @constCast("put:doc:x={\"v\":\"donor-3\"}") },
        .{ .term = 1, .index = 5, .entry_type = .normal, .data = @constCast("del:doc:t") },
    });
    defer std.testing.allocator.free(catchup);
    try coord.donor.snapshotBuilder().applyBatch(.{
        .group_id = 141,
        .commit_index = 5,
        .entries_bytes = catchup,
    });

    {
        const status = try coord.status();
        try std.testing.expectEqual(range_transition.TransitionPhase.replay_deltas, status.phase);
        try std.testing.expect(!status.replay_caught_up);
    }

    {
        const status = try coord.syncOnce();
        try std.testing.expectEqual(range_transition.TransitionPhase.cutover_ready, status.phase);
        try std.testing.expect(status.replay_caught_up);
        try std.testing.expect((try coord.receiver.get(std.testing.allocator, "doc:t")) == null);
        const donor_x = (try coord.receiver.get(std.testing.allocator, "doc:x")) orelse return error.TestExpectedEqual;
        defer std.testing.allocator.free(donor_x);
        try std.testing.expectEqualStrings("{\"v\":\"donor-3\"}", donor_x);
    }

    try coord.reopenDonor();
    try coord.reopenReceiver();
    {
        const status = try coord.status();
        try std.testing.expectEqual(range_transition.TransitionPhase.cutover_ready, status.phase);
        try std.testing.expect(status.receiver_ready_for_reads);
        try std.testing.expectEqual(@as(u64, 5), status.donor_delta_sequence);
        try std.testing.expectEqual(@as(u64, 5), status.receiver_delta_sequence);
    }
}

test "db merge coordinator requires durable bootstrap evidence for a pre-covering receiver" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const donor_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/db-merge-covered-donor", .{tmp.sub_path});
    defer std.testing.allocator.free(donor_root);
    const receiver_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/db-merge-covered-receiver", .{tmp.sub_path});
    defer std.testing.allocator.free(receiver_root);

    {
        var donor = try data_store.RaftApplyStore.init(std.testing.allocator, .{ .root_dir = donor_root });
        defer donor.deinit();
        const setup = try raft_state_machine.encodeCommittedEntries(std.testing.allocator, &.{
            .{ .term = 1, .index = 1, .entry_type = .normal, .data = @constCast("range::") },
            .{ .term = 1, .index = 2, .entry_type = .normal, .data = @constCast("put:doc:t={\"v\":\"donor\"}") },
        });
        defer std.testing.allocator.free(setup);
        try donor.snapshotBuilder().applyBatch(.{
            .group_id = 145,
            .commit_index = 2,
            .entries_bytes = setup,
        });
    }

    {
        var receiver = try Destination.init(std.testing.allocator, .{ .root_dir = receiver_root });
        defer receiver.deinit();
        // The receiver already covers the donor byte range. Coverage alone
        // must not be mistaken for a completed data copy.
        try receiver.db.updateRange(.{ .start = "", .end = "" });
    }

    var coord = try MergeCoordinator.init(std.testing.allocator, .{
        .donor_root_dir = donor_root,
        .receiver_root_dir = receiver_root,
        .donor_group_id = 145,
        .receiver_group_id = 146,
    });
    defer coord.deinit();

    try coord.acceptDonorRange();
    const before = try coord.status();
    try std.testing.expectEqual(range_transition.TransitionPhase.bootstrap_peer, before.phase);
    try std.testing.expect(!before.bootstrapped);

    const after = try coord.syncOnce();
    try std.testing.expectEqual(range_transition.TransitionPhase.cutover_ready, after.phase);
    try std.testing.expect(after.bootstrapped);
    const donor_doc = (try coord.receiver.get(std.testing.allocator, "doc:t")) orelse return error.TestExpectedEqual;
    defer std.testing.allocator.free(donor_doc);
    try std.testing.expectEqualStrings("{\"v\":\"donor\"}", donor_doc);
}

test "db merge coordinator finalize persists across reopen" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const donor_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/db-merge-finalize-donor", .{tmp.sub_path});
    defer std.testing.allocator.free(donor_root);
    const receiver_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/db-merge-finalize-receiver", .{tmp.sub_path});
    defer std.testing.allocator.free(receiver_root);

    {
        var donor = try data_store.RaftApplyStore.init(std.testing.allocator, .{ .root_dir = donor_root });
        defer donor.deinit();
        const donor_setup = try raft_state_machine.encodeCommittedEntries(std.testing.allocator, &.{
            .{ .term = 1, .index = 1, .entry_type = .normal, .data = @constCast("range:doc:m:doc:z") },
            .{ .term = 1, .index = 2, .entry_type = .normal, .data = @constCast("put:doc:t={\"v\":\"donor\"}") },
        });
        defer std.testing.allocator.free(donor_setup);
        try donor.snapshotBuilder().applyBatch(.{
            .group_id = 151,
            .commit_index = 2,
            .entries_bytes = donor_setup,
        });
    }

    {
        var receiver = try Destination.init(std.testing.allocator, .{ .root_dir = receiver_root });
        defer receiver.deinit();
        try receiver.db.updateRange(.{ .start = "doc:a", .end = "doc:m" });
    }

    {
        var coord = try MergeCoordinator.init(std.testing.allocator, .{
            .donor_root_dir = donor_root,
            .receiver_root_dir = receiver_root,
            .donor_group_id = 151,
            .receiver_group_id = 152,
        });
        defer coord.deinit();

        try coord.recordDocIdentityReassignmentOptIn();
        try coord.acceptDonorRange();
        _ = try coord.syncOnce();
        try std.testing.expect(try coord.finalizeMerge());
    }

    {
        var reopened = try MergeCoordinator.init(std.testing.allocator, .{
            .donor_root_dir = donor_root,
            .receiver_root_dir = receiver_root,
            .donor_group_id = 151,
            .receiver_group_id = 152,
        });
        defer reopened.deinit();
        const status = try reopened.status();
        try std.testing.expectEqual(range_transition.TransitionPhase.finalized, status.phase);
        try std.testing.expect(status.receiver_ready_for_reads);
        try std.testing.expect(reopened.allow_doc_identity_reassignment);
        try std.testing.expect(status.allow_doc_identity_reassignment);
    }
}

test "db merge coordinator accepts successive donors and fences retired identities" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const receiver_root = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/successive-receiver", .{tmp.sub_path});
    defer alloc.free(receiver_root);
    const donor_root = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/successive-donor", .{tmp.sub_path});
    defer alloc.free(donor_root);
    {
        var receiver = try Destination.init(alloc, .{ .root_dir = receiver_root });
        defer receiver.deinit();
        try receiver.db.updateRange(.{ .start = "m", .end = "t" });
        try receiver.db.batch(.{ .writes = &.{.{ .key = "p", .value = "{}" }} });
    }
    var donor = try data_store.RaftApplyStore.init(alloc, .{ .root_dir = donor_root });
    defer donor.deinit();
    const ranges = [_]db_types.ByteRange{ .{ .start = "t", .end = "z" }, .{ .start = "a", .end = "m" } };
    for (ranges, 0..) |range, i| {
        const group: u64 = 1001 + @as(u64, @intCast(i));
        const key = if (i == 0) "u" else "b";
        try std.testing.expect(try donor.seedGroupSnapshotIfAbsent(alloc, group, 1, range, &.{.{ .key = key, .value = "{}" }}));
        var coord = try MergeCoordinator.init(alloc, .{
            .transition_id = 2001 + @as(u64, @intCast(i)),
            .donor_root_dir = donor_root,
            .receiver_root_dir = receiver_root,
            .donor_group_id = group,
            .receiver_group_id = 1003,
            .donor_store = &donor,
        });
        defer coord.deinit();
        try std.testing.expectEqualStrings("m", coord.receiver_base_range.start);
        try std.testing.expectEqualStrings(if (i == 0) "t" else "z", coord.receiver_base_range.end);
        try coord.acceptDonorRange();
        _ = try coord.syncOnce();
        try std.testing.expect(try coord.finalizeMerge());
    }
    try std.testing.expectError(error.ConflictingMergeTransition, MergeCoordinator.init(alloc, .{
        .transition_id = 2001,
        .donor_root_dir = donor_root,
        .receiver_root_dir = receiver_root,
        .donor_group_id = 1001,
        .receiver_group_id = 1003,
        .donor_store = &donor,
    }));
    var receiver = try Destination.init(alloc, .{ .root_dir = receiver_root });
    defer receiver.deinit();
    for ([_][]const u8{ "b", "p", "u" }) |key| {
        const value = (try receiver.get(alloc, key)) orelse return error.TestExpectedEqual;
        alloc.free(value);
    }
    try std.testing.expectEqualStrings("a", receiver.getRange().start);
    try std.testing.expectEqualStrings("z", receiver.getRange().end);
    var state = (try receiver.loadMergeState(alloc)).?;
    defer state.deinit(alloc);
    try std.testing.expectEqualSlices(u64, &.{2001}, state.retired_transition_ids);
}

test "db merge coordinator reassigns receiver identity namespace only after opt-in" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const donor_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/db-merge-reassign-donor", .{tmp.sub_path});
    defer std.testing.allocator.free(donor_root);
    const receiver_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/db-merge-reassign-receiver", .{tmp.sub_path});
    defer std.testing.allocator.free(receiver_root);

    {
        var donor = try data_store.RaftApplyStore.init(std.testing.allocator, .{ .root_dir = donor_root });
        defer donor.deinit();
    }

    const old_namespace = doc_identity.Namespace{
        .table_id = 7,
        .shard_id = 191,
        .range_id = 9001,
    };
    const new_namespace = doc_identity.Namespace{
        .table_id = 7,
        .shard_id = 191,
        .range_id = 9002,
    };
    const receiver_db_options = db_mod.OpenOptions{ .identity_namespace = old_namespace };

    {
        var receiver = try Destination.init(std.testing.allocator, .{
            .root_dir = receiver_root,
            .db = receiver_db_options,
        });
        defer receiver.deinit();
        try receiver.db.batch(.{
            .writes = &.{
                .{ .key = "doc:b", .value = "{\"v\":\"receiver\"}" },
            },
        });
    }

    var coord = try MergeCoordinator.init(std.testing.allocator, .{
        .donor_root_dir = donor_root,
        .receiver_root_dir = receiver_root,
        .donor_group_id = 190,
        .receiver_group_id = 191,
        .receiver = .{
            .root_dir = receiver_root,
            .db = receiver_db_options,
        },
    });
    defer coord.deinit();

    try std.testing.expectError(error.DocIdentityReassignmentNotAllowed, coord.reassignReceiverIdentityNamespace(new_namespace));

    try coord.recordDocIdentityReassignmentOptIn();
    try coord.reassignReceiverIdentityNamespace(new_namespace);

    const stats = try coord.receiver.db.runtimeStatusStatsConsistent(std.testing.allocator);
    try std.testing.expectEqual(new_namespace.table_id, stats.doc_identity.namespace_table_id);
    try std.testing.expectEqual(new_namespace.shard_id, stats.doc_identity.namespace_shard_id);
    try std.testing.expectEqual(new_namespace.range_id, stats.doc_identity.namespace_range_id);

    var txn = try coord.receiver.db.core.store.beginProbeTxn();
    defer txn.abort();
    const ordinal = (try doc_identity.lookupOrdinalTxn(std.testing.allocator, &txn, "doc:b")) orelse return error.TestUnexpectedResult;
    const state = (try doc_identity.lookupStateTxn(&txn, ordinal)) orelse return error.TestUnexpectedResult;
    try std.testing.expectEqual(doc_identity.canonicalDocIdForNamespace(new_namespace, "doc:b"), state.canonical_doc_id);
}

test "db merge coordinator opt-in applies configured receiver identity namespace" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const donor_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/db-merge-reassign-target-donor", .{tmp.sub_path});
    defer std.testing.allocator.free(donor_root);
    const receiver_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/db-merge-reassign-target-receiver", .{tmp.sub_path});
    defer std.testing.allocator.free(receiver_root);

    {
        var donor = try data_store.RaftApplyStore.init(std.testing.allocator, .{ .root_dir = donor_root });
        defer donor.deinit();
    }

    const old_namespace = doc_identity.Namespace{
        .table_id = 8,
        .shard_id = 291,
        .range_id = 9101,
    };
    const target_namespace = doc_identity.Namespace{
        .table_id = 8,
        .shard_id = 291,
        .range_id = 9102,
    };
    const receiver_db_options = db_mod.OpenOptions{ .identity_namespace = old_namespace };

    {
        var receiver = try Destination.init(std.testing.allocator, .{
            .root_dir = receiver_root,
            .db = receiver_db_options,
        });
        defer receiver.deinit();
        try receiver.db.batch(.{
            .writes = &.{
                .{ .key = "doc:b", .value = "{\"v\":\"receiver\"}" },
            },
        });
    }

    var coord = try MergeCoordinator.init(std.testing.allocator, .{
        .donor_root_dir = donor_root,
        .receiver_root_dir = receiver_root,
        .donor_group_id = 290,
        .receiver_group_id = 291,
        .receiver = .{
            .root_dir = receiver_root,
            .db = receiver_db_options,
        },
        .receiver_identity_reassignment_namespace = target_namespace,
    });

    try std.testing.expectError(error.DocIdentityReassignmentNotAllowed, coord.acceptDonorRange());
    try std.testing.expect(!coord.allow_doc_identity_reassignment);

    try coord.recordDocIdentityReassignmentOptIn();

    const stats = try coord.receiver.db.runtimeStatusStatsConsistent(std.testing.allocator);
    try std.testing.expectEqual(target_namespace.table_id, stats.doc_identity.namespace_table_id);
    try std.testing.expectEqual(target_namespace.shard_id, stats.doc_identity.namespace_shard_id);
    try std.testing.expectEqual(target_namespace.range_id, stats.doc_identity.namespace_range_id);
    try std.testing.expect(coord.allow_doc_identity_reassignment);

    {
        var txn = try coord.receiver.db.core.store.beginProbeTxn();
        defer txn.abort();
        const ordinal = (try doc_identity.lookupOrdinalTxn(std.testing.allocator, &txn, "doc:b")) orelse return error.TestUnexpectedResult;
        const state = (try doc_identity.lookupStateTxn(&txn, ordinal)) orelse return error.TestUnexpectedResult;
        try std.testing.expectEqual(doc_identity.canonicalDocIdForNamespace(target_namespace, "doc:b"), state.canonical_doc_id);
    }

    try coord.acceptDonorRange();
    const status = try coord.status();
    try std.testing.expect(status.allow_doc_identity_reassignment);
    try std.testing.expectEqual(target_namespace.table_id, status.receiver_identity_reassignment_namespace_table_id);
    try std.testing.expectEqual(target_namespace.shard_id, status.receiver_identity_reassignment_namespace_shard_id);
    try std.testing.expectEqual(target_namespace.range_id, status.receiver_identity_reassignment_namespace_range_id);
    coord.deinit();

    {
        var reopened = try MergeCoordinator.init(std.testing.allocator, .{
            .donor_root_dir = donor_root,
            .receiver_root_dir = receiver_root,
            .donor_group_id = 290,
            .receiver_group_id = 291,
            .receiver = .{
                .root_dir = receiver_root,
                .db = .{
                    .identity_namespace = target_namespace,
                    .prefer_existing_identity_namespace = true,
                },
            },
            .receiver_identity_reassignment_namespace = target_namespace,
        });
        defer reopened.deinit();
        try std.testing.expect(reopened.allow_doc_identity_reassignment);
        const reopened_stats = try reopened.receiver.db.runtimeStatusStatsConsistent(std.testing.allocator);
        try std.testing.expectEqual(target_namespace.table_id, reopened_stats.doc_identity.namespace_table_id);
        try std.testing.expectEqual(target_namespace.shard_id, reopened_stats.doc_identity.namespace_shard_id);
        try std.testing.expectEqual(target_namespace.range_id, reopened_stats.doc_identity.namespace_range_id);
    }

    {
        var reopened = try MergeCoordinator.init(std.testing.allocator, .{
            .donor_root_dir = donor_root,
            .receiver_root_dir = receiver_root,
            .donor_group_id = 290,
            .receiver_group_id = 291,
            .receiver = .{
                .root_dir = receiver_root,
                .db = .{
                    .identity_namespace = old_namespace,
                    .prefer_existing_identity_namespace = true,
                },
            },
        });
        defer reopened.deinit();
        try std.testing.expect(reopened.allow_doc_identity_reassignment);
        const reopened_status = try reopened.status();
        try std.testing.expect(reopened_status.allow_doc_identity_reassignment);
        try std.testing.expectEqual(target_namespace.table_id, reopened_status.receiver_identity_reassignment_namespace_table_id);
        try std.testing.expectEqual(target_namespace.shard_id, reopened_status.receiver_identity_reassignment_namespace_shard_id);
        try std.testing.expectEqual(target_namespace.range_id, reopened_status.receiver_identity_reassignment_namespace_range_id);
        const recovered_namespace = reopened.receiver_identity_reassignment_namespace orelse return error.TestUnexpectedResult;
        try std.testing.expectEqual(target_namespace.table_id, recovered_namespace.table_id);
        try std.testing.expectEqual(target_namespace.shard_id, recovered_namespace.shard_id);
        try std.testing.expectEqual(target_namespace.range_id, recovered_namespace.range_id);
    }
}

test "db merge coordinator allocates donor docs in receiver identity namespace" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const donor_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/db-merge-identity-donor", .{tmp.sub_path});
    defer std.testing.allocator.free(donor_root);
    const receiver_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/db-merge-identity-receiver", .{tmp.sub_path});
    defer std.testing.allocator.free(receiver_root);

    {
        var donor = try data_store.RaftApplyStore.init(std.testing.allocator, .{ .root_dir = donor_root });
        defer donor.deinit();
        const donor_setup = try raft_state_machine.encodeCommittedEntries(std.testing.allocator, &.{
            .{ .term = 1, .index = 1, .entry_type = .normal, .data = @constCast("range:doc:m:doc:z") },
            .{ .term = 1, .index = 2, .entry_type = .normal, .data = @constCast("put:doc:t={\"v\":\"donor\"}") },
        });
        defer std.testing.allocator.free(donor_setup);
        try donor.snapshotBuilder().applyBatch(.{
            .group_id = 171,
            .commit_index = 2,
            .entries_bytes = donor_setup,
        });
    }

    const receiver_namespace = doc_identity.Namespace{
        .table_id = 7,
        .shard_id = 172,
        .range_id = 9002,
    };
    const receiver_db_options = db_mod.OpenOptions{ .identity_namespace = receiver_namespace };

    {
        var receiver = try Destination.init(std.testing.allocator, .{
            .root_dir = receiver_root,
            .db = receiver_db_options,
        });
        defer receiver.deinit();
        try receiver.db.updateRange(.{ .start = "doc:a", .end = "doc:m" });
        try receiver.db.batch(.{
            .writes = &.{
                .{ .key = "doc:b", .value = "{\"v\":\"receiver\"}" },
            },
        });
    }

    var coord = try MergeCoordinator.init(std.testing.allocator, .{
        .donor_root_dir = donor_root,
        .receiver_root_dir = receiver_root,
        .donor_group_id = 171,
        .receiver_group_id = 172,
        .receiver = .{
            .root_dir = receiver_root,
            .db = receiver_db_options,
        },
    });
    defer coord.deinit();

    try coord.acceptDonorRange();
    _ = try coord.syncOnce();

    const stats = try coord.receiver.db.runtimeStatusStatsConsistent(std.testing.allocator);
    try std.testing.expectEqual(receiver_namespace.table_id, stats.doc_identity.namespace_table_id);
    try std.testing.expectEqual(receiver_namespace.shard_id, stats.doc_identity.namespace_shard_id);
    try std.testing.expectEqual(receiver_namespace.range_id, stats.doc_identity.namespace_range_id);

    var txn = try coord.receiver.db.core.store.beginProbeTxn();
    defer txn.abort();
    const donor_ordinal = (try doc_identity.lookupOrdinalTxn(std.testing.allocator, &txn, "doc:t")) orelse return error.TestUnexpectedResult;
    const donor_state = (try doc_identity.lookupStateTxn(&txn, donor_ordinal)) orelse return error.TestUnexpectedResult;
    try std.testing.expectEqual(doc_identity.canonicalDocIdForNamespace(receiver_namespace, "doc:t"), donor_state.canonical_doc_id);
    try std.testing.expect(donor_state.isLive());

    const receiver_ordinal = (try doc_identity.lookupOrdinalTxn(std.testing.allocator, &txn, "doc:b")) orelse return error.TestUnexpectedResult;
    try std.testing.expect(receiver_ordinal != donor_ordinal);

    var filtered = try coord.receiver.db.search(std.testing.allocator, .{
        .query = .{ .match_all = {} },
        .filter_doc_ids = &.{"doc:t"},
        .filter_doc_ids_positive = true,
        .limit = 10,
    });
    defer filtered.deinit();
    try std.testing.expectEqual(@as(u32, 1), filtered.total_hits);
    try std.testing.expectEqualStrings("doc:t", filtered.hits[0].id);
    try std.testing.expectEqual(@as(?doc_identity.DocOrdinal, donor_ordinal), filtered.hits[0].doc_ordinal);

    var receiver_filtered = try coord.receiver.db.search(std.testing.allocator, .{
        .query = .{ .match_all = {} },
        .filter_doc_ids = &.{"doc:b"},
        .filter_doc_ids_positive = true,
        .limit = 10,
    });
    defer receiver_filtered.deinit();
    try std.testing.expectEqual(@as(u32, 1), receiver_filtered.total_hits);
    try std.testing.expectEqualStrings("doc:b", receiver_filtered.hits[0].id);
    try std.testing.expectEqual(@as(?doc_identity.DocOrdinal, receiver_ordinal), receiver_filtered.hits[0].doc_ordinal);
}

test "db merge coordinator rollback restores receiver base range" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const donor_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/db-merge-rollback-donor", .{tmp.sub_path});
    defer std.testing.allocator.free(donor_root);
    const receiver_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/db-merge-rollback-receiver", .{tmp.sub_path});
    defer std.testing.allocator.free(receiver_root);

    {
        var donor = try data_store.RaftApplyStore.init(std.testing.allocator, .{ .root_dir = donor_root });
        defer donor.deinit();
        const donor_setup = try raft_state_machine.encodeCommittedEntries(std.testing.allocator, &.{
            .{ .term = 1, .index = 1, .entry_type = .normal, .data = @constCast("range:doc:m:doc:z") },
            .{ .term = 1, .index = 2, .entry_type = .normal, .data = @constCast("put:doc:t={\"v\":\"donor\"}") },
            .{ .term = 1, .index = 3, .entry_type = .normal, .data = @constCast("put:doc:y={\"v\":\"donor-2\"}") },
        });
        defer std.testing.allocator.free(donor_setup);
        try donor.snapshotBuilder().applyBatch(.{
            .group_id = 161,
            .commit_index = 3,
            .entries_bytes = donor_setup,
        });
    }

    {
        var receiver = try Destination.init(std.testing.allocator, .{ .root_dir = receiver_root });
        defer receiver.deinit();
        try receiver.db.updateRange(.{ .start = "doc:a", .end = "doc:m" });
        try receiver.db.batch(.{
            .writes = &.{
                .{ .key = "doc:b", .value = "{\"v\":\"receiver\"}" },
            },
        });
    }

    {
        var coord = try MergeCoordinator.init(std.testing.allocator, .{
            .donor_root_dir = donor_root,
            .receiver_root_dir = receiver_root,
            .donor_group_id = 161,
            .receiver_group_id = 162,
        });
        defer coord.deinit();

        try coord.acceptDonorRange();
        _ = try coord.syncOnce();
        try std.testing.expect(try coord.rollbackMerge());

        const status = try coord.status();
        try std.testing.expectEqual(range_transition.TransitionPhase.rolled_back, status.phase);
        try std.testing.expect(!status.receiver_ready_for_reads);
        try std.testing.expectEqualStrings("doc:a", coord.receiver.getRange().start);
        try std.testing.expectEqualStrings("doc:m", coord.receiver.getRange().end);
        try std.testing.expect((try coord.receiver.get(std.testing.allocator, "doc:t")) == null);
        const receiver_doc = (try coord.receiver.get(std.testing.allocator, "doc:b")) orelse return error.TestExpectedEqual;
        defer std.testing.allocator.free(receiver_doc);
        try std.testing.expectEqualStrings("{\"v\":\"receiver\"}", receiver_doc);
    }

    {
        var reopened = try MergeCoordinator.init(std.testing.allocator, .{
            .donor_root_dir = donor_root,
            .receiver_root_dir = receiver_root,
            .donor_group_id = 161,
            .receiver_group_id = 162,
        });
        defer reopened.deinit();
        const status = try reopened.status();
        try std.testing.expectEqual(range_transition.TransitionPhase.rolled_back, status.phase);
        try std.testing.expectEqualStrings("doc:a", reopened.receiver.getRange().start);
        try std.testing.expectEqualStrings("doc:m", reopened.receiver.getRange().end);
    }
}

test "db merge coordinator rollback reapplies target namespace for persisted reassignment opt-in" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const donor_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/db-merge-rollback-reassign-donor", .{tmp.sub_path});
    defer std.testing.allocator.free(donor_root);
    const receiver_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/db-merge-rollback-reassign-receiver", .{tmp.sub_path});
    defer std.testing.allocator.free(receiver_root);

    const old_namespace = doc_identity.Namespace{
        .table_id = 10,
        .shard_id = 262,
        .range_id = 9201,
    };
    const target_namespace = doc_identity.Namespace{
        .table_id = 10,
        .shard_id = 262,
        .range_id = 9202,
    };

    {
        var donor = try data_store.RaftApplyStore.init(std.testing.allocator, .{ .root_dir = donor_root });
        defer donor.deinit();
        const donor_setup = try raft_state_machine.encodeCommittedEntries(std.testing.allocator, &.{
            .{ .term = 1, .index = 1, .entry_type = .normal, .data = @constCast("range:doc:m:doc:z") },
            .{ .term = 1, .index = 2, .entry_type = .normal, .data = @constCast("put:doc:t={\"v\":\"donor\"}") },
        });
        defer std.testing.allocator.free(donor_setup);
        try donor.snapshotBuilder().applyBatch(.{
            .group_id = 261,
            .commit_index = 2,
            .entries_bytes = donor_setup,
        });
    }

    {
        var receiver = try Destination.init(std.testing.allocator, .{
            .root_dir = receiver_root,
            .db = .{ .identity_namespace = old_namespace },
        });
        defer receiver.deinit();
        try receiver.db.updateRange(.{ .start = "doc:a", .end = "doc:m" });
        try receiver.db.batch(.{
            .writes = &.{.{ .key = "doc:b", .value = "{\"v\":\"receiver\"}" }},
        });
    }

    {
        var coord = try MergeCoordinator.init(std.testing.allocator, .{
            .donor_root_dir = donor_root,
            .receiver_root_dir = receiver_root,
            .donor_group_id = 261,
            .receiver_group_id = 262,
            .receiver = .{
                .root_dir = receiver_root,
                .db = .{
                    .identity_namespace = old_namespace,
                    .prefer_existing_identity_namespace = true,
                },
            },
            .receiver_identity_reassignment_namespace = target_namespace,
        });
        defer coord.deinit();

        try coord.recordDocIdentityReassignmentOptIn();
        try coord.acceptDonorRange();
        _ = try coord.syncOnce();
    }

    {
        var reopened = try MergeCoordinator.init(std.testing.allocator, .{
            .donor_root_dir = donor_root,
            .receiver_root_dir = receiver_root,
            .donor_group_id = 261,
            .receiver_group_id = 262,
            .receiver = .{
                .root_dir = receiver_root,
                .db = .{
                    .identity_namespace = old_namespace,
                    .prefer_existing_identity_namespace = true,
                },
            },
        });
        defer reopened.deinit();

        try std.testing.expect(reopened.allow_doc_identity_reassignment);
        const recovered_namespace = reopened.receiver_identity_reassignment_namespace orelse return error.TestUnexpectedResult;
        try std.testing.expectEqual(target_namespace.table_id, recovered_namespace.table_id);
        try std.testing.expectEqual(target_namespace.shard_id, recovered_namespace.shard_id);
        try std.testing.expectEqual(target_namespace.range_id, recovered_namespace.range_id);
        try std.testing.expect(try reopened.rollbackMerge());

        const status = try reopened.status();
        try std.testing.expectEqual(range_transition.TransitionPhase.rolled_back, status.phase);
        try std.testing.expectEqualStrings("doc:a", reopened.receiver.getRange().start);
        try std.testing.expectEqualStrings("doc:m", reopened.receiver.getRange().end);
        try std.testing.expect((try reopened.receiver.get(std.testing.allocator, "doc:t")) == null);

        const receiver_doc = (try reopened.receiver.get(std.testing.allocator, "doc:b")) orelse return error.TestExpectedEqual;
        defer std.testing.allocator.free(receiver_doc);
        try std.testing.expectEqualStrings("{\"v\":\"receiver\"}", receiver_doc);

        const stats = try reopened.receiver.db.runtimeStatusStatsConsistent(std.testing.allocator);
        try std.testing.expectEqual(target_namespace.table_id, stats.doc_identity.namespace_table_id);
        try std.testing.expectEqual(target_namespace.shard_id, stats.doc_identity.namespace_shard_id);
        try std.testing.expectEqual(target_namespace.range_id, stats.doc_identity.namespace_range_id);

        var txn = try reopened.receiver.db.core.store.beginProbeTxn();
        defer txn.abort();
        const ordinal = (try doc_identity.lookupOrdinalTxn(std.testing.allocator, &txn, "doc:b")) orelse return error.TestUnexpectedResult;
        const state = (try doc_identity.lookupStateTxn(&txn, ordinal)) orelse return error.TestUnexpectedResult;
        try std.testing.expectEqual(doc_identity.canonicalDocIdForNamespace(target_namespace, "doc:b"), state.canonical_doc_id);
    }
}
