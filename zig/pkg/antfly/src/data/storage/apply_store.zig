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
const record_reader = @import("antfly-json").records;
const builtin = @import("builtin");
const raft_engine = @import("raft_engine");
const file_snapshot_artifact = @import("../../replication/file_snapshot_artifact.zig");
const checkpoint_storage = @import("replication_checkpoint");
const platform = @import("antfly_platform");
const fs_paths = @import("antfly_runtime_fs").fs_paths;
const threaded_io_limits = @import("antfly_runtime_fs").threaded_io_limits;
const background_runtime = @import("antfly_local_sources").storage_background_runtime;
const docstore = @import("antfly_local_sources").storage_docstore;
const generation_lifecycle = @import("antfly_local_sources").storage_db_generation_lifecycle;
const range_state = @import("antfly_local_sources").storage_db_range_state;
const db_types = @import("antfly_local_sources").storage_db_types;
const merge_state = @import("antfly_local_sources").storage_db_merge_state;
const merge_rows = @import("merge_row_admission.zig");
const lsm_backend = @import("antfly_local_sources").storage_lsm_backend;
const resource_manager_mod = @import("antfly_local_sources").storage_resource_manager;
const raft_storage_mod = @import("../../raft/storage/mod.zig");
const wal_replica_state_mod = @import("../../raft/storage/wal_replica_state.zig");
const shard_mod = @import("antfly_local_sources").storage_shard;
const raft_entries = @import("../../raft/state_machine/entries.zig");
const replication_apply = @import("../../replication/application.zig");
const consensus_handoff = @import("../../replication/handoff.zig");
const shard_state_store = @import("shard_state_store.zig");
const data_raft_batch = @import("../raft_batch.zig");
const apply_snapshot = @import("managed_apply_snapshot.zig");
const snapshot_files = @import("../../storage/snapshot_files.zig");
const shard_work = @import("../quepaxa_work.zig");
const RaftRequest = @import("../../replication/request_identity.zig").RaftRequest;
const return_outcome = @import("../../replication/return_outcome.zig");
const batch_shard_count: usize = 64;
const default_cached_group_stores_per_shard: usize = 4;
const group_store_owner_accounting_bytes: u64 = 64 * 1024;
var snapshot_spool_nonce = std.atomic.Value(u64).init(1);
var test_block_snapshot_staging = std.atomic.Value(bool).init(false);
var test_snapshot_staging_started = std.atomic.Value(bool).init(false);

// A managed checkpoint is published under snapshots/, never from this
// scratch name. A process can die before the first encrypted byte lands.
const managed_spool_name = "group-{d}-{d}.sealed-partial";

fn recoverManagedSpool(alloc: std.mem.Allocator, io: std.Io, path: []const u8, group: u64) !void {
    const dir = try std.Io.Dir.cwd().openDir(io, path, .{ .iterate = true, .follow_symlinks = false });
    defer dir.close(io);
    var pending: std.ArrayList(u64) = .empty;
    defer pending.deinit(alloc);
    var files = dir.iterate();
    var buf: [80]u8 = undefined;
    while (try files.next(io)) |entry| {
        const invalid = error.ManagedApplySnapshotProtectionRequired;
        if (entry.kind != .file) return invalid;
        const dot = std.mem.lastIndexOfScalar(u8, entry.name, '.') orelse return invalid;
        const dash = std.mem.lastIndexOfScalar(u8, entry.name[0..dot], '-') orelse return invalid;
        if (dot <= dash + 1) return invalid;
        const nonce = std.fmt.parseInt(u64, entry.name[dash + 1 .. dot], 10) catch return invalid;
        const expected = try std.fmt.bufPrint(&buf, managed_spool_name, .{ group, nonce });
        if (nonce == 0 or !std.mem.eql(u8, entry.name, expected)) return invalid;
        try pending.append(alloc, nonce);
    }
    // Leave the whole spool untouched if any member is unclassified.
    for (pending.items) |nonce| {
        try dir.deleteFile(io, try std.fmt.bufPrint(&buf, managed_spool_name, .{ group, nonce }));
    }
}

pub const AppliedDataBatch = struct {
    commit_index: u64,
    entry_count: usize,
    normal_entry_count: usize,
    admin_entry_count: usize,
    last_entry_term: u64,
    last_entry_index: u64,
};

pub const AppliedNormalEntry = struct {
    index: u64,
    data: []const u8,
};

pub const AppliedDataKV = shard_state_store.AppliedDataKV;
pub const AppliedDataRange = shard_state_store.AppliedDataRange;
pub const AppliedSplitState = shard_state_store.AppliedSplitState;
pub const SplitHandoff = shard_state_store.SplitHandoff;
pub const SplitHandoffMetadata = shard_state_store.SplitHandoffMetadata;
pub const GroupStatePage = shard_state_store.GroupStatePage;

pub const RowProjectionOutcome = struct {
    bytes: [132]u8 = @splat(0),

    pub const applied: RowProjectionOutcome = .{ .bytes = .{1} ++ @as([131]u8, @splat(0)) };

    pub fn rejected(tag: []const u8) !RowProjectionOutcome {
        if (tag.len == 0 or tag.len >= applied.bytes.len) return error.InvalidResolvedRowProjection;
        var result: RowProjectionOutcome = .{};
        result.bytes[0] = @intCast(tag.len + 1);
        @memcpy(result.bytes[1..][0..tag.len], tag);
        return result;
    }

    pub fn rejection(self: *const RowProjectionOutcome) ?[]const u8 {
        return if (self.bytes[0] > 1) self.encoded()[1..] else null;
    }

    fn encoded(self: *const RowProjectionOutcome) []const u8 {
        return self.bytes[0..self.bytes[0]];
    }

    fn decode(bytes: []const u8) !RowProjectionOutcome {
        if (bytes.len == 0 or bytes.len > applied.bytes.len or bytes[0] != bytes.len) return error.ConflictingDataApplyBatch;
        var result: RowProjectionOutcome = .{};
        @memcpy(result.bytes[0..bytes.len], bytes);
        return result;
    }
};

pub const SplitControlObservation = struct {
    range_missing: bool = false,
    state: ?AppliedSplitState = null,
    terminal: ?shard_state_store.AppliedSplitTerminal = null,
    acknowledgement: ?shard_state_store.SplitAcknowledgement = null,
    delta_sequence: u64 = 0,

    pub fn deinit(self: *@This(), alloc: std.mem.Allocator) void {
        if (self.state) |state| shard_state_store.freeSplitState(alloc, state);
        if (self.terminal) |terminal| shard_state_store.freeSplitTerminal(alloc, terminal);
        self.* = undefined;
    }
};

/// Key families are contiguous intervals. In particular, latest-batch metadata
/// must not make every compaction overlap the entire append-only command log.
fn applyRunPartition(key: []const u8) []const u8 {
    const first = std.mem.indexOfScalar(u8, key, ':') orelse return key;
    const second = std.mem.indexOfScalarPos(u8, key, first + 1, ':') orelse return key;
    return key[0 .. second + 1];
}

/// Stable physical-node identity and wrapping provider selected by trusted
/// host configuration. The provider and I/O implementation outlive the store.
pub const ManagedApplyKeys = struct {
    node_scope: [16]u8,
    io: std.Io,
    provider: @import("antfly_local_sources").common_secret_record.KeyProvider,
    pub fn directory(self: @This(), alloc: std.mem.Allocator, group: ?u64) !lsm_backend.DirectoryKey {
        if (std.mem.allEqual(u8, &self.node_scope, 0)) return error.InvalidManagedApplyIdentity;
        const owner = if (group) |id|
            try std.fmt.allocPrint(alloc, "antfly/data-raft/apply/v1/{x}/group-{d}", .{ &self.node_scope, id })
        else
            try std.fmt.allocPrint(alloc, "antfly/data-raft/apply/v1/{x}/root", .{&self.node_scope});
        return .{ .io = self.io, .provider = self.provider, .owner = owner };
    }
};

pub const ApplyStoreConfig = struct {
    create_if_missing: bool = true,
    wrapping_key_id: ?[]const u8 = null,
    root_dir: []const u8,
    managed_keys: ?ManagedApplyKeys = null,
    /// A plaintext projection may still require authenticated transfer.
    snapshot_authority: ?apply_snapshot.Authority = null,
    /// Trusted host construction only: a native document delegate must apply
    /// source controls before the shared Raft applied watermark can advance.
    native_source_delegate: bool = false,
    no_sync: bool = false,
    /// Borrowed runtime for filesystem and synchronization operations. The
    /// caller owns it and must outlive the store. Native production callers
    /// that omit it retain the bounded Threaded fallback.
    io: ?std.Io = null,
    /// Writable stores inherit the LSM backend's process and native-path
    /// exclusive writer lease. Read-only inspection may coexist with the owner.
    read_only: bool = false,
    backend_runtime: ?*background_runtime.BackendRuntime = null,
    resource_manager: ?*resource_manager_mod.ResourceManager = null,
    max_cached_group_stores_per_shard: usize = default_cached_group_stores_per_shard,
};

pub const ApplyStore = struct {
    alloc: std.mem.Allocator,
    borrowed_io: ?std.Io,
    owned_io_impl: ?std.Io.Threaded,
    root_dir: []u8,
    path: []u8,
    groups_root: []u8,
    managed_keys: ?ManagedApplyKeys,
    snapshot_authority: ?apply_snapshot.Authority,
    root_key_owner: ?[]const u8,
    controlled_group: ?u64 = null,
    create_if_missing: bool = true,
    keyring_mount: ?*@import("antfly_local_sources").common_directory_key_mount.Mount = null,
    snapshot_mount: ?*@import("antfly_local_sources").common_directory_key_mount.Mount = null,
    no_sync: bool,
    native_source_delegate: bool,
    read_only: bool,
    backend_runtime: ?*background_runtime.BackendRuntime,
    resource_manager: ?*resource_manager_mod.ResourceManager,
    max_cached_group_stores_per_shard: usize,
    group_store_access_clock: std.atomic.Value(u64) = .init(1),
    // The root backend is an ownership sentinel: its native writer lease keeps
    // one process-wide data apply owner while physical state lives per group.
    backend: lsm_backend.BackendHandle,
    shutting_down: std.atomic.Value(bool) = .init(false),
    placement_transition_mutex: std.atomic.Mutex = .unlocked,
    batch_shards: [batch_shard_count]BatchShard = @as([batch_shard_count]BatchShard, @splat(.{})),

    test_park_projection: if (builtin.is_test) ?*ProjectionPark else void = if (builtin.is_test) null else {},

    const OwnedBatch = AppliedDataBatch;
    const trace_projection = @hasDecl(@import("root"), "trace_ordered_projection") and @import("root").trace_ordered_projection;
    const statement_test_faults = @hasDecl(@import("root"), "statement_test_faults") and @import("root").statement_test_faults;
    var parked_projection = std.atomic.Value(bool).init(false);
    const ProjectionPark = struct {
        group: u64,
        cold_open: bool = false,
        deny_open: bool = false,
        park_close: bool = false,
        started: std.atomic.Value(bool) = .init(false),
        release: std.atomic.Value(bool) = .init(false),
    };

    const BatchShard = struct {
        mutex: std.Io.Mutex = .init,
        state_changed: std.Io.Condition = .init,
        batches: std.AutoHashMapUnmanaged(u64, OwnedBatch) = .empty,
        stores: std.AutoHashMapUnmanaged(u64, *GroupStore) = .empty,
        snapshot_readers: std.AutoHashMapUnmanaged(u64, usize) = .empty,
        generation_preparations: std.AutoHashMapUnmanaged(u64, enum { opening, append, replace }) = .empty,
        opening_stores: u32 = 0,
        active_groups: std.AutoHashMapUnmanaged(u64, void) = .empty,
        placement_filter_enabled: bool = false,

        // Reserve retirement fences when acquiring a slot, never during
        // placement commit or last-reader release. Include in-flight opens
        // because their stores return without another allocation.
        fn reservePreparation(shard: *BatchShard, alloc: std.mem.Allocator) !void {
            try shard.generation_preparations.ensureUnusedCapacity(alloc, shard.stores.count() + shard.opening_stores + 1);
        }

        // Any in-flight generation may need one new summary on return.
        // Every insertion (including a cold load) preserves those slots so
        // publishing an already durable write never needs an allocation.
        fn reserveSummary(shard: *BatchShard, alloc: std.mem.Allocator) !void {
            try shard.batches.ensureUnusedCapacity(alloc, shard.generation_preparations.count() + 1);
        }
    };

    const GroupStore = struct {
        alloc: std.mem.Allocator,
        path: []u8,
        key_owner: ?[]const u8,
        backend: lsm_backend.BackendHandle,
        store: docstore.DocStore,
        owner_reservation: ?resource_manager_mod.Reservation = null,
        last_access: u64,
        // A lost cleanup target only retains more history. A reopened owner
        // must wait for the next accepted compaction before reclaiming it.
        pending_replay_prune: u64 = 0,

        fn drainReplayPage(self: *GroupStore, group_id: u64) !void {
            const through = self.pending_replay_prune;
            if (through == 0) return;
            self.pending_replay_prune = 0;
            if (try pruneReplayPage(&self.store, self.alloc, group_id, through))
                self.pending_replay_prune = through;
        }

        fn open(parent: *ApplyStore, group_id: u64, path: []const u8, read_only: bool) !*GroupStore {
            try parent.requireGroup(group_id);
            const alloc = parent.alloc;
            const last_access = parent.nextGroupStoreAccess();
            var owner_reservation = if (parent.resource_manager) |manager|
                try manager.reserve(.lsm_in_memory_state, group_store_owner_accounting_bytes)
            else
                null;
            errdefer if (owner_reservation) |*reservation| reservation.release();
            const owned = try alloc.create(GroupStore);
            errdefer alloc.destroy(owned);
            const owned_path = try alloc.dupe(u8, path);
            errdefer alloc.free(owned_path);
            const executor: ?lsm_backend.BackgroundExecutor = if (parent.backend_runtime) |shared|
                lsm_backend.BackgroundExecutor.init(shared, try shared.allocOwnerId())
            else
                null;
            const managed = if (parent.managed_keys) |cfg| try cfg.directory(alloc, group_id) else null;
            errdefer if (managed) |key| alloc.free(key.owner);
            var backend = try lsm_backend.BackendHandle.open(alloc, path, .{
                .directory_key = managed,
                .backend = .{
                    .durability = if (parent.no_sync) .none else .full,
                    .read_only = read_only,
                    .create_if_missing = !read_only and parent.create_if_missing,
                },
                // Full durability syncs the WAL before acknowledgement. SST
                // publication is byte-bounded maintenance, not one flush per
                // Raft entry while the host progress mutex is held.
                .flush_threshold = 1024,
                .flush_threshold_bytes = 8 * 1024 * 1024,
                .max_deferred_immutable_memtables = 8,
                .max_deferred_immutable_bytes = 64 * 1024 * 1024,
                .immutable_flush_window_bytes = 32 * 1024 * 1024,
                .immutable_flush_window_max_memtables = 8,
                .l0_soft_limit_runs = 16,
                .l0_hard_limit_runs = 64,
                .l0_soft_limit_bytes = 128 * 1024 * 1024,
                .l0_hard_limit_bytes = 512 * 1024 * 1024,
                .level_target_bytes_base = 64 * 1024 * 1024,
                .max_compaction_input_bytes = 128 * 1024 * 1024,
                .run_partition_key = applyRunPartition,
                .wal_soft_limit_bytes = 128 * 1024 * 1024,
                .wal_hard_limit_bytes = 512 * 1024 * 1024,
                .foreground_soft_wal_checkpoint = true,
                .background_executor = if (executor) |*value| value else null,
                .resource_manager = parent.resource_manager,
            });
            errdefer backend.close();
            var runtime_store = try backend.backend.runtimeStore(alloc, .{ .name = "data-apply-group" });
            errdefer runtime_store.deinit();
            owned.* = .{
                .alloc = alloc,
                .path = owned_path,
                .key_owner = if (managed) |key| key.owner else null,
                .backend = backend,
                .store = try docstore.DocStore.openRuntime(alloc, runtime_store),
                .owner_reservation = owner_reservation,
                .last_access = last_access,
            };
            owner_reservation = null;
            return owned;
        }

        fn close(self: *GroupStore) void {
            const alloc = self.alloc;
            self.store.close();
            self.backend.close();
            if (self.key_owner) |owner| alloc.free(owner);
            if (self.owner_reservation) |*reservation| reservation.release();
            alloc.free(self.path);
            alloc.destroy(self);
        }
    };

    fn runtimeIo(self: *ApplyStore) std.Io {
        if (self.borrowed_io) |io| return io;
        return self.owned_io_impl.?.io();
    }

    /// Open the process-local projection owner for one catalog-admitted group.
    /// Verify its sentinel and group directory before exposing a writable store.
    pub fn initManagedKeyring(alloc: std.mem.Allocator, cfg: ApplyStoreConfig, group_id: u64, node_scope: [16]u8, keyring_path: []const u8) !ApplyStore {
        if (group_id == 0) return error.InvalidManagedApplyIdentity;
        return initKeyring(alloc, cfg, group_id, node_scope, keyring_path);
    }

    fn initKeyring(alloc: std.mem.Allocator, cfg: ApplyStoreConfig, group: ?u64, node_scope: [16]u8, keyring_path: []const u8) !ApplyStore {
        if (std.mem.allEqual(u8, &node_scope, 0) or cfg.managed_keys != null) return error.InvalidManagedApplyIdentity;
        const Mount = @import("antfly_local_sources").common_directory_key_mount.Mount;
        const mount = try Mount.init(alloc, .{ .owner = &std.fmt.bytesToHex(node_scope, .lower), .keyring_path = keyring_path, .wrapping_key_id = cfg.wrapping_key_id });
        var next = cfg;
        next.managed_keys = .{ .io = mount.keyring.io, .node_scope = node_scope, .provider = mount.keyring.provider() };
        var store = initScoped(alloc, next, group) catch |err| {
            mount.deinit();
            return err;
        };
        errdefer store.deinit();
        store.keyring_mount = mount;
        if (group) |id| {
            _ = (try store.groupStoreLocked(store.batchShard(id), id, !cfg.read_only)) orelse return error.FileNotFound;
            // Following cache eviction this group must authenticate its original directory.
            store.create_if_missing = false;
        }
        return store;
    }

    pub fn initManagedKeyringWithSnapshot(alloc: std.mem.Allocator, cfg: ApplyStoreConfig, group_id: u64, node_scope: [16]u8, keyring_path: []const u8, transfer: @import("antfly_local_sources").common_config.primary_key_policy.SnapshotKeyring) !ApplyStore {
        if (group_id == 0) return error.InvalidManagedApplyIdentity;
        return initKeyringWithSnapshot(alloc, cfg, group_id, node_scope, keyring_path, transfer);
    }

    pub fn initNodeWithSnapshot(alloc: std.mem.Allocator, cfg: ApplyStoreConfig, keyring_path: ?[]const u8, transfer: @import("antfly_local_sources").common_config.primary_key_policy.SnapshotKeyring) !ApplyStore {
        if (cfg.read_only or cfg.no_sync) return error.InvalidArgument;
        var identity_io = threaded_io_limits.initService(alloc);
        defer identity_io.deinit();
        const io = cfg.io orelse identity_io.io();
        const authority = @import("antfly_local_sources").storage_db_root_identity;
        const root = if (cfg.create_if_missing)
            try authority.loadOrCreate(alloc, io, cfg.root_dir)
        else
            try authority.load(alloc, io, cfg.root_dir);
        var node_scope: [16]u8 = undefined;
        std.mem.writeInt(u128, &node_scope, root.incarnation, .little);
        return initKeyringWithSnapshot(alloc, cfg, null, node_scope, keyring_path, transfer);
    }

    fn initKeyringWithSnapshot(alloc: std.mem.Allocator, cfg: ApplyStoreConfig, group: ?u64, node_scope: [16]u8, keyring_path: ?[]const u8, transfer: @import("antfly_local_sources").common_config.primary_key_policy.SnapshotKeyring) !ApplyStore {
        if (std.mem.allEqual(u8, &transfer.scope, 0) or std.mem.eql(u8, &node_scope, &transfer.scope)) return error.InvalidManagedApplyIdentity;
        const Mount = @import("antfly_local_sources").common_directory_key_mount.Mount;
        const snapshot = try Mount.init(alloc, .{ .owner = &std.fmt.bytesToHex(transfer.scope, .lower), .keyring_path = transfer.keyring_path });
        errdefer snapshot.deinit();
        try snapshot.keyring.validate();
        var next = cfg;
        next.snapshot_authority = .{ .scope = transfer.scope, .provider = snapshot.keyring.provider() };
        var store = if (keyring_path) |path| try initKeyring(alloc, next, group, node_scope, path) else try initScoped(alloc, next, group);
        store.snapshot_mount = snapshot;
        return store;
    }

    pub fn init(alloc: std.mem.Allocator, cfg: ApplyStoreConfig) !ApplyStore {
        return initScoped(alloc, cfg, null);
    }

    fn initScoped(alloc: std.mem.Allocator, cfg: ApplyStoreConfig, controlled_group: ?u64) !ApplyStore {
        var owned_io_impl: ?std.Io.Threaded = if (cfg.io == null)
            threaded_io_limits.initService(alloc)
        else
            null;
        errdefer if (owned_io_impl) |*io_impl| io_impl.deinit();
        const io = cfg.io orelse owned_io_impl.?.io();

        const root_dir = try alloc.dupe(u8, cfg.root_dir);
        errdefer alloc.free(root_dir);

        if (!cfg.read_only and cfg.create_if_missing) try fs_paths.createDirPathPortable(io, root_dir);
        const path = try std.fmt.allocPrint(alloc, "{s}/data-apply-store", .{root_dir});
        errdefer alloc.free(path);
        const groups_root = try std.fmt.allocPrint(alloc, "{s}/data-apply-groups", .{root_dir});
        errdefer alloc.free(groups_root);
        if (!cfg.read_only and cfg.create_if_missing) try fs_paths.createDirPathPortable(io, groups_root);

        const managed = if (cfg.managed_keys) |keys| try keys.directory(alloc, null) else null;
        errdefer if (managed) |key| alloc.free(key.owner);
        // Existing groups require the original sentinel even if the local
        // ring was omitted during a restart. Otherwise an incomplete restore
        // can create a plaintext owner and discard the pending snapshot spool
        // before any protected group is opened. A plaintext donor with its
        // existing sentinel can still transfer to a newly enrolled voter.
        const create_root = create: {
            if (cfg.read_only) break :create false;
            if (cfg.create_if_missing) {
                const groups = try std.Io.Dir.cwd().openDir(io, groups_root, .{ .iterate = true, .follow_symlinks = false });
                defer groups.close(io);
                var entries = groups.iterate();
                if (try entries.next(io) == null) {
                    try fs_paths.createDirPathPortable(io, path);
                    break :create true;
                }
            }
            const sentinel = try std.Io.Dir.cwd().openDir(io, path, .{ .iterate = true, .follow_symlinks = false });
            defer sentinel.close(io);
            var files = sentinel.iterate();
            if (try files.next(io) == null) {
                if (managed != null) return error.LsmDirectoryKeyMissing;
                return error.InvalidManagedApplyIdentity;
            }
            break :create false;
        };
        var backend = try lsm_backend.BackendHandle.open(alloc, path, .{
            .directory_key = managed,
            .backend = .{
                .durability = if (cfg.no_sync) .none else .full,
                .read_only = cfg.read_only,
                .create_if_missing = create_root,
            },
            .flush_threshold = 1,
        });
        errdefer backend.close();

        if (!cfg.read_only) {
            const spool_dir = try std.fmt.allocPrint(alloc, "{s}/snapshot-spool", .{root_dir});
            defer alloc.free(spool_dir);
            if (controlled_group == null) try std.Io.Dir.cwd().deleteTree(io, spool_dir);
            try fs_paths.createDirPathPortable(io, spool_dir);
            if (controlled_group) |group| try recoverManagedSpool(alloc, io, spool_dir, group);
        }

        return .{
            .alloc = alloc,
            .borrowed_io = cfg.io,
            .owned_io_impl = owned_io_impl,
            .root_dir = root_dir,
            .path = path,
            .groups_root = groups_root,
            .managed_keys = cfg.managed_keys,
            .snapshot_authority = cfg.snapshot_authority,
            .controlled_group = controlled_group,
            .create_if_missing = cfg.create_if_missing,
            .root_key_owner = if (managed) |key| key.owner else null,
            .no_sync = cfg.no_sync,
            .native_source_delegate = cfg.native_source_delegate,
            .read_only = cfg.read_only,
            .backend_runtime = cfg.backend_runtime,
            .resource_manager = cfg.resource_manager,
            .max_cached_group_stores_per_shard = @max(@as(usize, 1), cfg.max_cached_group_stores_per_shard),
            .backend = backend,
        };
    }

    /// Attaches the node-wide resource policy before the Raft host starts
    /// serving. Existing group owners would have been opened without complete
    /// accounting, so changing managers after admission is intentionally
    /// rejected.
    pub fn attachResourceManager(self: *ApplyStore, manager: *resource_manager_mod.ResourceManager) !void {
        const io = self.runtimeIo();
        for (&self.batch_shards) |*shard| {
            shard.mutex.lockUncancelable(io);
            if (shard.stores.count() != 0) {
                shard.mutex.unlock(io);
                return error.ApplyStoreAlreadyServing;
            }
            shard.mutex.unlock(io);
        }
        self.resource_manager = manager;
    }

    pub const ActiveGroupTransition = struct {
        store: *ApplyStore,
        previous: [batch_shard_count]std.AutoHashMapUnmanaged(u64, void),
        next_exact: [batch_shard_count]std.AutoHashMapUnmanaged(u64, void),
        retire_candidates: [batch_shard_count]std.AutoHashMapUnmanaged(u64, void),
        active: bool = true,
        temporary: bool = false,
        inserted_group: ?u64 = null,

        /// Commits exact placement only after the Raft host has reconciled.
        pub fn commit(self: *@This()) void {
            std.debug.assert(self.active);
            std.debug.assert(!self.temporary);
            const io = self.store.runtimeIo();
            for (&self.store.batch_shards, 0..) |*shard, shard_index| {
                shard.mutex.lockUncancelable(io);
                const admitted_union = shard.active_groups;
                shard.active_groups = self.next_exact[shard_index];
                self.next_exact[shard_index] = admitted_union;
                var candidates = self.retire_candidates[shard_index].keyIterator();
                while (candidates.next()) |group_id| {
                    self.store.closeRetiredGroupIfDrainedLocked(shard, group_id.*);
                }
                shard.mutex.unlock(io);
            }
            self.finish();
        }

        /// Reconciliation can have externally visible partial side effects.
        /// Keep old and new groups admitted so neither side is invalidated;
        /// the next successful metadata sync narrows admission exactly.
        pub fn abort(self: *@This()) void {
            if (!self.active) return;
            if (self.inserted_group) |group| {
                const io = self.store.runtimeIo();
                const shard = self.store.batchShard(group);
                shard.mutex.lockUncancelable(io);
                const removed = shard.active_groups.remove(group);
                std.debug.assert(removed);
                self.store.closeRetiredGroupIfDrainedLocked(shard, group);
                shard.mutex.unlock(io);
            }
            self.finish();
        }

        pub fn deinit(self: *@This()) void {
            self.abort();
        }

        fn finish(self: *@This()) void {
            for (&self.previous) |*groups| groups.deinit(self.store.alloc);
            for (&self.next_exact) |*groups| groups.deinit(self.store.alloc);
            for (&self.retire_candidates) |*groups| groups.deinit(self.store.alloc);
            self.active = false;
            self.store.placement_transition_mutex.unlock();
        }
    };

    /// Admit an authorized private staging operation without widening the
    /// committed serving assignment. Deinit restores the prior admission.
    pub fn beginStagedGroup(self: *ApplyStore, group_id: u64) !ActiveGroupTransition {
        platform.sync.lockYielding(&self.placement_transition_mutex);
        errdefer self.placement_transition_mutex.unlock();
        const io = self.runtimeIo();
        const shard = self.batchShard(group_id);
        shard.mutex.lockUncancelable(io);
        defer shard.mutex.unlock(io);
        const insert = shard.placement_filter_enabled and !shard.active_groups.contains(group_id);
        if (insert) try shard.active_groups.put(self.alloc, group_id, {});
        return .{
            .store = self,
            .previous = @splat(.empty),
            .next_exact = @splat(.empty),
            .retire_candidates = @splat(.empty),
            .temporary = true,
            .inserted_group = if (insert) group_id else null,
        };
    }

    /// Prepares exact placement and publishes conservative old-or-new
    /// admission before fallible host reconciliation starts. No existing
    /// owner is retired until commit().
    pub fn beginActiveGroupTransition(self: *ApplyStore, group_ids: []const u64) !ActiveGroupTransition {
        platform.sync.lockYielding(&self.placement_transition_mutex);
        errdefer self.placement_transition_mutex.unlock();

        var next_exact = @as([batch_shard_count]std.AutoHashMapUnmanaged(u64, void), @splat(.empty));
        errdefer for (&next_exact) |*groups| groups.deinit(self.alloc);
        var admitted_union = @as([batch_shard_count]std.AutoHashMapUnmanaged(u64, void), @splat(.empty));
        errdefer for (&admitted_union) |*groups| groups.deinit(self.alloc);
        for (group_ids) |group_id| {
            const shard_index: usize = @intCast(group_id % batch_shard_count);
            try next_exact[shard_index].put(self.alloc, group_id, {});
            try admitted_union[shard_index].put(self.alloc, group_id, {});
        }

        const io = self.runtimeIo();
        for (&self.batch_shards, 0..) |*shard, shard_index| {
            shard.mutex.lockUncancelable(io);
            var previous = shard.active_groups.keyIterator();
            while (previous.next()) |group_id| {
                admitted_union[shard_index].put(self.alloc, group_id.*, {}) catch |err| {
                    shard.mutex.unlock(io);
                    return err;
                };
            }
            shard.mutex.unlock(io);
        }

        var previous = @as([batch_shard_count]std.AutoHashMapUnmanaged(u64, void), @splat(.empty));
        errdefer for (&previous) |*groups| groups.deinit(self.alloc);
        for (&self.batch_shards, 0..) |*shard, shard_index| {
            shard.mutex.lockUncancelable(io);
            previous[shard_index] = shard.active_groups;
            shard.active_groups = admitted_union[shard_index];
            admitted_union[shard_index] = .empty;
            shard.placement_filter_enabled = true;
            shard.mutex.unlock(io);
        }

        // Once conservative admission is published, no new group outside the
        // union can enter a shard. Build a deduplicated retirement set while
        // holding only that shard's mutex. An allocation failure leaves the
        // safe union admitted, exactly like an aborted host reconciliation.
        var retire_candidates = @as([batch_shard_count]std.AutoHashMapUnmanaged(u64, void), @splat(.empty));
        errdefer for (&retire_candidates) |*groups| groups.deinit(self.alloc);
        for (&self.batch_shards, 0..) |*shard, shard_index| {
            shard.mutex.lockUncancelable(io);
            const upper_bound = std.math.add(
                usize,
                @intCast(shard.active_groups.count()),
                std.math.add(usize, @intCast(shard.stores.count()), @intCast(shard.batches.count())) catch {
                    shard.mutex.unlock(io);
                    return error.OutOfMemory;
                },
            ) catch {
                shard.mutex.unlock(io);
                return error.OutOfMemory;
            };
            const candidate_capacity = std.math.cast(@TypeOf(shard.active_groups.count()), upper_bound) orelse {
                shard.mutex.unlock(io);
                return error.OutOfMemory;
            };
            retire_candidates[shard_index].ensureTotalCapacity(self.alloc, candidate_capacity) catch |err| {
                shard.mutex.unlock(io);
                return err;
            };
            var active = shard.active_groups.keyIterator();
            while (active.next()) |group_id| {
                if (!next_exact[shard_index].contains(group_id.*)) {
                    retire_candidates[shard_index].putAssumeCapacity(group_id.*, {});
                }
            }
            var stores = shard.stores.keyIterator();
            while (stores.next()) |group_id| {
                if (!next_exact[shard_index].contains(group_id.*)) {
                    retire_candidates[shard_index].putAssumeCapacity(group_id.*, {});
                }
            }
            var batches = shard.batches.keyIterator();
            while (batches.next()) |group_id| {
                if (!next_exact[shard_index].contains(group_id.*)) {
                    retire_candidates[shard_index].putAssumeCapacity(group_id.*, {});
                }
            }
            shard.mutex.unlock(io);
        }
        return .{
            .store = self,
            .previous = previous,
            .next_exact = next_exact,
            .retire_candidates = retire_candidates,
        };
    }

    /// Convenience for initialization and tests without an external host
    /// reconciliation phase.
    pub fn retainActiveGroups(self: *ApplyStore, group_ids: []const u64) !void {
        var transition = try self.beginActiveGroupTransition(group_ids);
        transition.commit();
    }

    fn cachedGroupStoreCount(self: *ApplyStore) usize {
        const io = self.runtimeIo();
        var count: usize = 0;
        for (&self.batch_shards) |*shard| {
            shard.mutex.lockUncancelable(io);
            count += shard.stores.count();
            shard.mutex.unlock(io);
        }
        return count;
    }

    pub fn deinit(self: *ApplyStore) void {
        self.shutting_down.store(true, .release);
        const io = self.runtimeIo();
        for (&self.batch_shards) |*shard| {
            shard.mutex.lockUncancelable(io);
            shard.state_changed.broadcast(io);
            while (shard.snapshot_readers.count() != 0 or shard.generation_preparations.count() != 0) {
                shard.state_changed.waitUncancelable(io, &shard.mutex);
            }
            var stores = shard.stores.valueIterator();
            while (stores.next()) |store| store.*.close();
            shard.stores.deinit(self.alloc);
            shard.snapshot_readers.deinit(self.alloc);
            shard.generation_preparations.deinit(self.alloc);
            shard.active_groups.deinit(self.alloc);
            shard.batches.deinit(self.alloc);
            shard.mutex.unlock(io);
        }
        self.backend.close();
        if (self.snapshot_mount) |mount| mount.deinit();
        if (self.keyring_mount) |mount| mount.deinit();
        if (self.root_key_owner) |owner| self.alloc.free(owner);
        self.alloc.free(self.groups_root);
        self.alloc.free(self.path);
        self.alloc.free(self.root_dir);
        if (self.owned_io_impl) |*io_impl| io_impl.deinit();
        self.* = undefined;
    }

    fn requireGroup(self: *ApplyStore, group_id: u64) !void {
        if (self.controlled_group) |id| if (id != group_id) return error.InvalidManagedApplyIdentity;
    }

    fn groupPathAlloc(self: *ApplyStore, group_id: u64) ![]u8 {
        try self.requireGroup(group_id);
        return try std.fmt.allocPrint(self.alloc, "{s}/group-{d}", .{ self.groups_root, group_id });
    }

    fn pathExists(self: *ApplyStore, path: []const u8) bool {
        _ = std.Io.Dir.cwd().statFile(self.runtimeIo(), path, .{}) catch return false;
        return true;
    }

    fn nextGroupStoreAccess(self: *ApplyStore) u64 {
        return self.group_store_access_clock.fetchAdd(1, .monotonic);
    }

    fn groupStorePinnedLocked(shard: *BatchShard, group_id: u64) bool {
        return (shard.snapshot_readers.get(group_id) orelse 0) != 0 or
            shard.generation_preparations.contains(group_id);
    }

    fn closeRetiredGroupIfDrainedLocked(self: *ApplyStore, shard: *BatchShard, group_id: u64) void {
        if (!shard.placement_filter_enabled or shard.active_groups.contains(group_id) or groupStorePinnedLocked(shard, group_id)) return;
        _ = shard.batches.remove(group_id);
        if (shard.stores.contains(group_id)) self.closeFencedStoreLocked(shard, group_id);
    }

    fn evictOldestGroupStoreLocked(self: *ApplyStore, shard: *BatchShard, exclude_group_id: ?u64) bool {
        _ = self;
        const group_id = oldestEvictableGroupLocked(shard, exclude_group_id) orelse return false;
        const removed = shard.stores.fetchRemove(group_id) orelse unreachable;
        removed.value.close();
        return true;
    }

    fn oldestEvictableGroupLocked(shard: *BatchShard, exclude_group_id: ?u64) ?u64 {
        var oldest_group_id: ?u64 = null;
        var oldest_access: u64 = std.math.maxInt(u64);
        var it = shard.stores.iterator();
        while (it.next()) |entry| {
            const group_id = entry.key_ptr.*;
            if (exclude_group_id != null and exclude_group_id.? == group_id) continue;
            if (groupStorePinnedLocked(shard, group_id)) continue;
            if (entry.value_ptr.*.last_access >= oldest_access) continue;
            oldest_group_id = group_id;
            oldest_access = entry.value_ptr.*.last_access;
        }
        return oldest_group_id;
    }

    fn groupStoreTarget(self: *ApplyStore) usize {
        const pressure = if (self.resource_manager) |manager|
            manager.sliceStats(.lsm_in_memory_state).pressure
        else
            resource_manager_mod.Pressure.normal;
        return switch (pressure) {
            .normal => self.max_cached_group_stores_per_shard,
            .soft => @max(@as(usize, 1), self.max_cached_group_stores_per_shard / 2),
            .hard => 1,
        };
    }

    fn trimGroupStoresForPressureLocked(self: *ApplyStore, shard: *BatchShard, group_id: u64) void {
        // Ordered batches pay at most one pressure trim across all prefixes.
        if (shard.generation_preparations.get(group_id) == .append) return;
        if (shard.stores.count() > self.groupStoreTarget())
            _ = self.evictOldestGroupStoreLocked(shard, group_id);
    }

    fn trimOrderedStoreLocked(self: *ApplyStore, shard: *BatchShard, group_id: u64) void {
        if (shard.stores.count() <= self.groupStoreTarget()) return;
        const id = oldestEvictableGroupLocked(shard, group_id) orelse return;
        self.closeFencedStoreLocked(shard, id);
    }

    fn closeFencedStoreLocked(self: *ApplyStore, shard: *BatchShard, id: u64) void {
        std.debug.assert(!groupStorePinnedLocked(shard, id));
        shard.generation_preparations.putAssumeCapacity(id, .opening);
        const retiring = shard.stores.fetchRemove(id).?.value;
        shard.opening_stores += 1;
        const io = self.runtimeIo();
        shard.mutex.unlock(io);
        if (builtin.is_test) if (self.test_park_projection) |park| {
            if (park.group == id and park.park_close) {
                park.started.store(true, .release);
                while (!park.release.load(.acquire)) platform.time.yieldBriefly();
            }
        };
        retiring.close();
        shard.mutex.lockUncancelable(io);
        shard.opening_stores -= 1;
        self.finishGenerationPreparationLocked(shard, id);
    }

    fn groupStoreLocked(self: *ApplyStore, shard: *BatchShard, group_id: u64, create: bool) !?*GroupStore {
        return self.acquireGroupStoreLocked(shard, group_id, create, false);
    }

    fn acquireGroupStoreLocked(self: *ApplyStore, shard: *BatchShard, group_id: u64, create: bool, ordered_open: bool) !?*GroupStore {
        if (shard.generation_preparations.get(group_id) == .opening) return error.RaftApplyWriterUnavailable;
        if (shard.stores.get(group_id)) |store| {
            store.last_access = self.nextGroupStoreAccess();
            self.trimGroupStoresForPressureLocked(shard, group_id);
            return store;
        }
        const path = try self.groupPathAlloc(group_id);
        defer self.alloc.free(path);
        if (!create and !self.pathExists(path)) return null;
        if (self.read_only and !self.pathExists(path)) return null;
        // A sibling can resize the cache while an ordered open is away.
        // Reserve both the physical slot and the map insertion before I/O.
        try shard.reservePreparation(self.alloc);
        try shard.stores.ensureUnusedCapacity(self.alloc, shard.opening_stores + 1);
        var relieve = false;
        while (true) {
            const full = shard.stores.count() + shard.opening_stores >= self.max_cached_group_stores_per_shard;
            if (!ordered_open and full) {
                // The opaque kernel boundary only preserves declared
                // errors. Signal retry here for both consensus drivers,
                // including lookups before the durable batch is submitted.
                if (!self.evictOldestGroupStoreLocked(shard, null)) return error.RaftApplyWriterUnavailable;
            }
            const store = self.openGroupStoreLocked(shard, group_id, path, ordered_open, full or relieve) catch |err| switch (err) {
                error.ResourceBudgetExceeded => {
                    // Never chase an unbounded stream of new cache entries.
                    // One extra victim per ordered attempt, then yield to
                    // the consensus owner with the original admission error.
                    if (ordered_open) {
                        if (relieve or shard.stores.count() == 0) return error.RaftApplyWriterUnavailable;
                        relieve = true;
                        continue;
                    }
                    if (self.evictOldestGroupStoreLocked(shard, null)) continue;
                    return err;
                },
                else => return err,
            };
            errdefer store.close();
            shard.stores.putAssumeCapacity(group_id, store);
            self.trimGroupStoresForPressureLocked(shard, group_id);
            return store;
        }
    }

    fn openGroupStoreLocked(self: *ApplyStore, shard: *BatchShard, group_id: u64, path: []const u8, ordered: bool, evict: bool) !*GroupStore {
        const io = self.runtimeIo();
        var victim: ?u64 = null;
        var retiring: ?*GroupStore = null;
        if (ordered) {
            if (evict) {
                const id = oldestEvictableGroupLocked(shard, null) orelse return error.RaftApplyWriterUnavailable;
                // Block reopening this path until close has drained all
                // workers. The replacement inherits the victim's slot.
                try shard.reservePreparation(self.alloc);
                shard.generation_preparations.putAssumeCapacity(id, .opening);
                victim = id;
                retiring = shard.stores.fetchRemove(id).?.value;
            }
            std.debug.assert(shard.generation_preparations.get(group_id) == .append);
            shard.generation_preparations.getPtr(group_id).?.* = .opening;
            shard.opening_stores += 1;
            shard.mutex.unlock(io);
        }
        defer if (ordered) {
            shard.mutex.lockUncancelable(io);
            if (victim) |id| self.finishGenerationPreparationLocked(shard, id);
            shard.opening_stores -= 1;
            shard.generation_preparations.getPtr(group_id).?.* = .append;
        };
        if (builtin.is_test and ordered) if (self.test_park_projection) |park| {
            if (park.group == group_id and park.cold_open) {
                park.started.store(true, .release);
                while (!park.release.load(.acquire)) platform.time.yieldBriefly();
            }
        };
        if (retiring) |store| store.close();
        if (builtin.is_test and ordered) if (self.test_park_projection) |park| {
            if (park.group == group_id and park.deny_open) return error.ResourceBudgetExceeded;
        };
        return GroupStore.open(self, group_id, path, self.read_only);
    }

    fn writableGroupStoreLocked(self: *ApplyStore, shard: *BatchShard, group_id: u64) !*GroupStore {
        if (self.read_only) return error.ReadOnly;
        return (try self.groupStoreLocked(shard, group_id, true)).?;
    }

    fn readableGroupStoreLocked(self: *ApplyStore, shard: *BatchShard, group_id: u64) !?*GroupStore {
        return try self.groupStoreLocked(shard, group_id, !self.read_only);
    }

    // A single committed observation needs a stable store lifetime, not
    // exclusive ownership of the stripe. Reuse snapshot retirement pins.
    // Transitions spanning multiple transactions still require their fence.
    fn pinPublishedGroup(self: *ApplyStore, group_id: u64) !?*GroupStore {
        const io = self.runtimeIo();
        const shard = self.batchShard(group_id);
        shard.mutex.lockUncancelable(io);
        defer shard.mutex.unlock(io);
        try self.requirePublishedStoreLocked(shard, group_id);
        const cached = shard.stores.get(group_id);
        if (cached == null) {
            if (shard.generation_preparations.contains(group_id)) return error.RaftApplyWriterUnavailable;
            try shard.reservePreparation(self.alloc);
            shard.generation_preparations.putAssumeCapacity(group_id, .append);
        }
        defer if (cached == null) self.finishGenerationPreparationLocked(shard, group_id);
        const store = cached orelse (try self.acquireGroupStoreLocked(shard, group_id, !self.read_only, true)) orelse return null;
        // Placement and shutdown can change while the path is opening.
        try self.requirePublishedStoreLocked(shard, group_id);
        store.last_access = self.nextGroupStoreAccess();
        try self.retainSnapshotReaderLocked(shard, group_id);
        self.trimOrderedStoreLocked(shard, group_id);
        return store;
    }

    fn retainSnapshotReaderLocked(self: *ApplyStore, shard: *BatchShard, group_id: u64) !void {
        const readers = try shard.snapshot_readers.getOrPut(self.alloc, group_id);
        if (!readers.found_existing) readers.value_ptr.* = 0;
        readers.value_ptr.* = try std.math.add(usize, readers.value_ptr.*, 1);
    }

    fn releaseSnapshotReader(self: *ApplyStore, group_id: u64) void {
        const io = self.runtimeIo();
        const shard = self.batchShard(group_id);
        shard.mutex.lockUncancelable(io);
        defer shard.mutex.unlock(io);
        const readers = shard.snapshot_readers.getPtr(group_id) orelse unreachable;
        std.debug.assert(readers.* > 0);
        readers.* -= 1;
        if (readers.* == 0) {
            _ = shard.snapshot_readers.remove(group_id);
            self.closeRetiredGroupIfDrainedLocked(shard, group_id);
            shard.state_changed.broadcast(io);
        }
    }

    fn waitForSnapshotReadersLocked(self: *ApplyStore, shard: *BatchShard, group_id: u64) void {
        const io = self.runtimeIo();
        while ((shard.snapshot_readers.get(group_id) orelse 0) != 0) {
            shard.state_changed.waitUncancelable(io, &shard.mutex);
        }
    }

    fn waitForGenerationPreparationLocked(self: *ApplyStore, shard: *BatchShard, group_id: u64) !void {
        const io = self.runtimeIo();
        while (shard.generation_preparations.contains(group_id)) {
            if (self.shutting_down.load(.acquire)) return error.ApplyStoreShuttingDown;
            shard.state_changed.waitUncancelable(io, &shard.mutex);
        }
        if (self.shutting_down.load(.acquire)) return error.ApplyStoreShuttingDown;
        if (shard.placement_filter_enabled and !shard.active_groups.contains(group_id)) return error.ApplyStoreGroupRetired;
    }

    fn requireTransitionReadyLocked(self: *ApplyStore, shard: *BatchShard, group_id: u64) !void {
        try self.requirePublishedStoreLocked(shard, group_id);
        if (shard.generation_preparations.contains(group_id)) return error.SplitSourceProjectionNotReady;
    }

    // A single storage transaction can read the committed prefix during
    // append. A replacement can invalidate the store itself. Transitions
    // and writers still require exclusive ownership in both cases.
    fn requirePublishedStoreLocked(self: *ApplyStore, shard: *BatchShard, group_id: u64) !void {
        if (self.shutting_down.load(.acquire)) return error.ApplyStoreShuttingDown;
        if (shard.generation_preparations.get(group_id) == .replace) return error.SplitSourceProjectionNotReady;
        if (shard.placement_filter_enabled and !shard.active_groups.contains(group_id)) return error.ApplyStoreGroupRetired;
    }

    fn beginGenerationPreparation(self: *ApplyStore, group_id: u64) !void {
        const io = self.runtimeIo();
        const shard = self.batchShard(group_id);
        shard.mutex.lockUncancelable(io);
        defer shard.mutex.unlock(io);
        try self.waitForGenerationPreparationLocked(shard, group_id);
        try shard.reservePreparation(self.alloc);
        if (shard.batches.getPtr(group_id) == null) try shard.reserveSummary(self.alloc);
        shard.generation_preparations.putAssumeCapacity(group_id, .replace);
    }

    const SnapshotPreparation = union(enum) {
        skip,
        fresh,
        replace: struct { store: *docstore.DocStore, last_entry_index: u64, has_manifest: bool },
        /// A returned Raft group can have committed identified writes past
        /// the persisted snapshot, but not yet flushed its applied watermark.
        /// Pin the projection while checking the surviving native generation.
        newer_return: struct { store: *docstore.DocStore, through: u64 },
    };

    fn beginSnapshotGenerationPreparation(
        self: *ApplyStore,
        group_id: u64,
        snapshot_index: u64,
        handoff_hash: ?[32]u8,
        incoming_return: ?[]const u8,
        native: bool,
    ) !SnapshotPreparation {
        var preparation: SnapshotPreparation = .fresh;
        const io = self.runtimeIo();
        const shard = self.batchShard(group_id);
        shard.mutex.lockUncancelable(io);
        defer shard.mutex.unlock(io);
        try self.waitForGenerationPreparationLocked(shard, group_id);
        if (try self.ensureLoaded(shard, group_id)) |current| {
            if (handoff_hash) |expected| {
                const group_store = (try self.readableGroupStoreLocked(shard, group_id)) orelse return error.MissingHandoffOrigin;
                const marker = group_store.store.get(self.alloc, handoff_origin_key) catch |err| switch (err) {
                    error.NotFound => return error.MissingHandoffOrigin,
                    else => return err,
                };
                defer self.alloc.free(marker);
                if (!std.mem.eql(u8, marker, &expected) or current.commit_index < snapshot_index) return error.ConflictingHandoff;
                // Publication may have renamed the generation and lost the
                // directory-sync acknowledgement on a previous install.
                const path = try self.groupPathAlloc(group_id);
                defer self.alloc.free(path);
                try fs_paths.syncDirPortable(io, std.fs.path.dirname(path) orelse ".");
                return .skip;
            }
            const previous = (try self.readableGroupStoreLocked(shard, group_id)) orelse return error.MissingHandoffOrigin;
            const retained: ?[]u8 = previous.store.get(self.alloc, return_receipts.manifest_key) catch |err| switch (err) {
                error.NotFound => null,
                else => return err,
            };
            if (retained) |manifest| {
                defer self.alloc.free(manifest);
                if (!std.mem.eql(u8, manifest, incoming_return orelse return error.ConflictingHandoff))
                    return error.ConflictingHandoff;
            }
            if (current.commit_index > snapshot_index or current.last_entry_index > snapshot_index) {
                if (!native or incoming_return == null) return .skip;
                if (retained == null or !self.native_source_delegate or self.no_sync or
                    current.last_entry_index != current.commit_index) return error.ConflictingHandoff;
                preparation = .{ .newer_return = .{ .store = &previous.store, .through = current.commit_index } };
            } else {
                // The replacement pins the store. Copy the index because another
                // group can grow the batch map while the mutex is released.
                preparation = .{ .replace = .{ .store = &previous.store, .last_entry_index = current.last_entry_index, .has_manifest = retained != null } };
            }
        }
        try shard.reservePreparation(self.alloc);
        if (shard.batches.getPtr(group_id) == null) try shard.reserveSummary(self.alloc);
        shard.generation_preparations.putAssumeCapacity(group_id, .replace);
        return preparation;
    }

    fn finishGenerationPreparationLocked(self: *ApplyStore, shard: *BatchShard, group_id: u64) void {
        std.debug.assert(shard.generation_preparations.remove(group_id));
        self.closeRetiredGroupIfDrainedLocked(shard, group_id);
        shard.state_changed.broadcast(self.runtimeIo());
    }

    fn cancelGenerationPreparation(self: *ApplyStore, group_id: u64) void {
        const io = self.runtimeIo();
        const shard = self.batchShard(group_id);
        shard.mutex.lockUncancelable(io);
        defer shard.mutex.unlock(io);
        self.finishGenerationPreparationLocked(shard, group_id);
    }

    pub const SnapshotSourceHistory = enum { prune, retain };

    pub fn snapshotBuilder(self: *ApplyStore) replication_apply.SnapshotBuilder {
        return self.snapshotBuilderWithHistory(.prune);
    }

    pub fn snapshotBuilderWithHistory(self: *ApplyStore, comptime history: SnapshotSourceHistory) replication_apply.SnapshotBuilder {
        return .{
            .ptr = self,
            .vtable = &.{
                .build_snapshot = buildSnapshot,
                .prepare_snapshot = prepareSnapshot,
                .snapshot_compacted = if (history == .prune) snapshotCompacted else null,
                .install_snapshot = installSnapshotFromRaft,
                .apply_batch = applyBatch,
                .requires_apply_delegate = requiresApplyDelegate,
            },
        };
    }

    fn requiresApplyDelegate(ptr: *anyopaque) bool {
        const self: *ApplyStore = @ptrCast(@alignCast(ptr));
        return self.native_source_delegate;
    }

    pub fn latestBatch(self: *ApplyStore, group_id: u64) !?AppliedDataBatch {
        const io = self.runtimeIo();
        const shard = self.batchShard(group_id);
        shard.mutex.lockUncancelable(io);
        defer shard.mutex.unlock(io);
        try self.waitForGenerationPreparationLocked(shard, group_id);
        const batch = (try self.ensureLoaded(shard, group_id)) orelse return null;
        return batch.*;
    }

    pub fn workAssignment(self: *ApplyStore, group_id: u64) !?shard_work.Assignment {
        const group_store = (try self.pinPublishedGroup(group_id)) orelse return null;
        defer self.releaseSnapshotReader(group_id);
        var key_buf: [128]u8 = undefined;
        return loadWorkAssignment(&group_store.store, self.alloc, try workAssignmentKey(&key_buf, group_id));
    }

    /// Returns a transition watermark without waiting behind snapshot
    /// installation. Transition RPCs are retried by the metadata driver and
    /// must not consume an HTTP worker while a replacement generation stages.
    pub fn latestBatchForTransition(self: *ApplyStore, group_id: u64) !?AppliedDataBatch {
        const io = self.runtimeIo();
        const shard = self.batchShard(group_id);
        shard.mutex.lockUncancelable(io);
        defer shard.mutex.unlock(io);
        try self.requireTransitionReadyLocked(shard, group_id);
        const batch = (try self.ensureLoaded(shard, group_id)) orelse return null;
        return batch.*;
    }

    const InstalledRoute = struct {
        bytes: []u8,
        parsed: std.json.Parsed(statement_control.Record),
    };

    /// Return the same validated, independently owned route as the linked client.
    pub fn installedStatementRoute(self: *ApplyStore, alloc: std.mem.Allocator, group_id: u64) !std.json.Parsed(statement_control.Record) {
        const route = try self.readInstalledStatementRoute(alloc, group_id);
        alloc.free(route.bytes);
        return route.parsed;
    }

    /// Only the compiled storage boundary transports the encoded record.
    pub fn installedStatementRouteBytes(self: *ApplyStore, alloc: std.mem.Allocator, group_id: u64) ![]u8 {
        const route = try self.readInstalledStatementRoute(alloc, group_id);
        route.parsed.deinit();
        return route.bytes;
    }

    fn readInstalledStatementRoute(self: *ApplyStore, alloc: std.mem.Allocator, group_id: u64) !InstalledRoute {
        if (!self.native_source_delegate or group_id == 0) return error.StorageKernelOwnerUnavailable;
        const mounted = (try self.pinPublishedGroup(group_id)) orelse return error.MissingTimelineBaseline;
        defer self.releaseSnapshotReader(group_id);
        var buf: [160]u8 = undefined;
        var txn = try mounted.store.beginReadTxn();
        defer txn.abort();
        const mark = try txn.getLeased(try keyForGroup(&buf, group_id));
        if (mark.len < 8) return error.InvalidDataApplyBatch;
        const watermark = std.mem.readInt(u64, mark[0..8], .little);
        const route = (try shard_state_store.statementRouteValue(&txn, group_id)) orelse return error.MissingTimelineBaseline;
        const bytes = try alloc.dupe(u8, route);
        errdefer alloc.free(bytes);
        const record = try statement_control.decode(alloc, group_id, bytes);
        errdefer record.deinit();
        if (record.value.installed.index > watermark) return error.InvalidTimelinePosition;
        return .{ .bytes = bytes, .parsed = record };
    }

    pub fn checkStatementHandoff(self: *ApplyStore, a: std.mem.Allocator, group: u64, term: u64, index: u64, bytes: []const u8) !void {
        if (!self.native_source_delegate or group == 0 or index <= 1 or term == 0) return error.InvalidTimelinePosition;
        if (bytes.len == 0 or bytes.len > @import("../statement_entry.zig").max_bytes) return error.InvalidTimelineRecord;
        const io = self.runtimeIo();
        const shard = self.batchShard(group);
        shard.mutex.lockUncancelable(io);
        defer shard.mutex.unlock(io);
        try self.requireTransitionReadyLocked(shard, group);
        const mounted = (try self.readableGroupStoreLocked(shard, group)) orelse return error.MissingTimelineBaseline;
        {
            var tx = try mounted.store.beginReadTxn();
            defer tx.abort();
            var key: [160]u8 = undefined;
            const mark = try tx.get(try keyForGroup(&key, group));
            if (mark.len < 8 or std.mem.readInt(u64, mark[0..8], .little) != index - 1) return error.InvalidTimelinePosition;
        }
        try checkHandoffAtPrefix(.{ .store = &mounted.store, .group = group }, a, .{ .term = term, .index = index, .entry_type = .normal, .data = bytes });
    }

    // Use the follower's decoder and fold, including the exact split
    // acknowledgment and delta sequence. Never stage a durable write
    // or accept ordinary data through this preflight.
    fn checkHandoffAtPrefix(prefix: StatementPrefix, a: std.mem.Allocator, entry: replication_apply.DecodedCommittedEntry) !void {
        const action = @import("../statement_entry.zig").sealAction(entry.data);
        const source_control = @import("../statement_entry.zig").sourceControl(entry.data);
        const merge_copy = @import("../statement_entry.zig").isMergeCopy(entry.data);
        if (!source_control and !merge_copy and action == null and !statement_control.changesRoute(entry.data)) return error.InvalidTimelineRecord;
        const decoded = try describeDecodedEntries(prefix, a, &.{entry}, entry.index - 1, true, null);
        defer freeEntryMetadata(a, decoded);
        if (merge_copy) {
            const effect = decoded.statement_effect orelse return error.InvalidTimelinePosition;
            if (effect.index != entry.index or effect.term != entry.term or !decoded.invalidate_projection)
                return error.InvalidTimelinePosition;
            if (decoded.operations.len != 0 or decoded.statement_seal != null) return error.InvalidTimelineRecord;
            return;
        }
        if (source_control) {
            const effect = decoded.statement_effect orelse return error.InvalidTimelinePosition;
            if (effect.index != entry.index or effect.term != entry.term or decoded.statement_seal != null) return error.InvalidTimelineRecord;
            // The prefix fold can restore a missing raw projection from
            // the installed route before its first PREPARE or cancellation.
            // This is still a single source action, with no row mutations.
            switch (decoded.operations.len) {
                1 => switch (decoded.operations[0]) {
                    .rollback_split, .prepare_split, .start_split, .acknowledge_split => {},
                    else => return error.InvalidTimelineRecord,
                },
                2 => {
                    if (decoded.operations[0] != .set_range) return error.InvalidTimelineRecord;
                    switch (decoded.operations[1]) {
                        .prepare_split => {},
                        .rollback_split => |step| if (!step.statement_cancel or !step.allow_unprepared) return error.InvalidTimelineRecord,
                        else => return error.InvalidTimelineRecord,
                    }
                },
                else => return error.InvalidTimelineRecord,
            }
            return;
        }
        if (action) |requested| {
            const effect = decoded.statement_effect orelse return error.InvalidTimelinePosition;
            if (effect.index != entry.index or effect.term != entry.term or
                (decoded.statement_seal != null) != (requested == .freeze)) return error.InvalidTimelineRecord;
            return;
        }
        const install = decoded.install orelse return error.InvalidTimelineRecord;
        const cut = install.replacement orelse return error.InvalidTimelineRecord;
        var scratch: std.ArrayListUnmanaged(docstore.OwnedKVPair) = .empty;
        defer shard_state_store.freeOwnedWrites(a, &scratch);
        var tx = try prefix.store.beginReadTxn();
        defer tx.abort();
        try shard_state_store.stageOrderedSuccessor(&tx, a, &cut.plan, &cut.parents, &install.record, &scratch);
    }

    /// Called only after the storage owner has persisted a no-effect
    /// decision at this exact entry. The raw projection can be ahead of
    /// native apply. Never roll it back over a newer committed document.
    /// Remove its root proof so handoff must reconcile the native cut.
    pub fn rejectStatementRows(self: *ApplyStore, group: u64, term: u64, index: u64, bytes: []const u8) !void {
        const ordered = @import("../statement_entry.zig");
        if (!self.native_source_delegate) return error.StorageKernelOwnerUnavailable;
        if (group == 0 or term == 0 or index == 0 or bytes.len > ordered.max_bytes or !ordered.looksLikeEntry(bytes))
            return error.InvalidDataApplyBatch;
        const io = self.runtimeIo();
        const shard = self.batchShard(group);
        const mounted = prepare: {
            shard.mutex.lockUncancelable(io);
            defer shard.mutex.unlock(io);
            try self.requireTransitionReadyLocked(shard, group);
            const latest = (try self.ensureLoaded(shard, group)) orelse return error.MissingTimelineBaseline;
            if (latest.last_entry_index < index) return error.InvalidTimelinePosition;
            try shard.reservePreparation(self.alloc);
            const store = try self.writableGroupStoreLocked(shard, group);
            shard.generation_preparations.putAssumeCapacity(group, .replace);
            break :prepare store;
        };
        defer self.cancelGenerationPreparation(group);
        const store = &mounted.store;
        if (!try persistedEntryIdentityMatches(store, self.alloc, group, 0, .{
            .term = term,
            .index = index,
            .entry_type = .normal,
            .data = bytes,
        })) return error.ConflictingDataApplyBatch;
        const current = try shard_state_store.statementRouteBytes(store, self.alloc, group);
        defer self.alloc.free(current);
        const route = try statement_control.decode(self.alloc, group, current);
        defer route.deinit();
        const target = try route.value.forEntry(group, .{ .term = term, .index = index });
        var command = try ordered.decode(self.alloc, target, bytes);
        defer command.deinit(self.alloc);
        const rows = command.rows orelse return error.InvalidTimelineRecord;
        if (!ordered.canRejectHistory(rows.req)) return error.InvalidTimelineRecord;
        const proof = try projectionRootIncarnationKeyAlloc(self.alloc, group);
        defer self.alloc.free(proof);
        try shard_state_store.rejectProjectedStatementRows(store, self.alloc, group, index, proof);
    }

    pub fn statementRouteBytesForEntry(self: *ApplyStore, alloc: std.mem.Allocator, group_id: u64, term: u64, index: u64, bytes: []const u8) ![]u8 {
        return self.projectStatementEntry(alloc, group_id, term, index, bytes, .route);
    }

    /// Historical replay pays for the second projection only after discovering
    /// a newer route. Bind identity, route and ancestry under the same shard
    /// lease. A concurrently superseded route cannot authorize the first read.
    pub fn projectStatementEntry(self: *ApplyStore, alloc: std.mem.Allocator, group_id: u64, term: u64, index: u64, bytes: []const u8, kind: enum { route, predecessor }) ![]u8 {
        if (!self.native_source_delegate) return error.StorageKernelOwnerUnavailable;
        if (group_id == 0 or term == 0 or index == 0 or bytes.len > @import("../statement_entry.zig").max_bytes or
            (!@import("../statement_entry.zig").looksLikeEntry(bytes) and !statement_control.changesRoute(bytes))) return error.InvalidDataApplyBatch;
        const io = self.runtimeIo();
        const shard = self.batchShard(group_id);
        shard.mutex.lockUncancelable(io);
        defer shard.mutex.unlock(io);
        try self.requireTransitionReadyLocked(shard, group_id);
        const group_store = (try self.readableGroupStoreLocked(shard, group_id)) orelse return error.MissingTimelineBaseline;
        if (!try persistedEntryIdentityMatches(&group_store.store, alloc, group_id, 0, .{
            .term = term,
            .index = index,
            .entry_type = .normal,
            .data = bytes,
        })) return error.ConflictingDataApplyBatch;
        const current = try shard_state_store.statementRouteBytes(&group_store.store, alloc, group_id);
        if (kind == .route) return current;
        defer alloc.free(current);
        const prior = try shard_state_store.predecessorStatementCut(&group_store.store, alloc, group_id, term, index, current) orelse return error.InvalidTimelinePosition;
        if (statement_control.changesRoute(bytes)) {
            const install = try statement_control.decodeInstall(alloc, group_id, .{ .term = term, .index = index }, bytes);
            defer install.deinit();
            const encoded = try install.record.encode(alloc, group_id);
            defer alloc.free(encoded);
            if (!std.mem.eql(u8, encoded[0..32], &prior.entry_digest)) return error.InvalidTimelineOwner;
        }
        const proof: @import("../../storage/data_raft_projection_wire.zig").StatementPredecessor = .{
            .current_route = current[0..32].*,
            .frozen_term = prior.frozen.term,
            .frozen_index = prior.frozen.index,
            .raw_term = prior.raw_head.term,
            .raw_index = prior.raw_head.index,
            .plan = prior.seal.plan,
            .bounds = prior.seal.bounds,
            .copy = prior.seal.copy,
        };
        return proof.encode(alloc);
    }

    /// Read the irreversible protocol floor without waiting for an import.
    pub fn raftBatchProtocolVersionForRequest(self: *ApplyStore, group_id: u64) !u16 {
        const group_store = (try self.pinPublishedGroup(group_id)) orelse return 0;
        defer self.releaseSnapshotReader(group_id);
        return try shard_state_store.currentRaftBatchProtocolVersion(&group_store.store, self.alloc, group_id);
    }

    /// Called after obtaining a quorum predecessor and before submitting
    /// at exactly that predecessor. The drain survives installation, so
    /// even a writer with a stale catalog cannot append an ordinary row
    /// between the drain and install or after the timeline takes over.
    pub fn legacyBatchProtocolVersionForRequest(self: *ApplyStore, group_id: u64) !u16 {
        const group_store = (try self.pinPublishedGroup(group_id)) orelse return 0;
        defer self.releaseSnapshotReader(group_id);
        var txn = try group_store.store.beginReadTxn();
        defer txn.abort();
        if (try shard_state_store.statementDrainTxn(&txn, group_id) != null) return error.TopologyChanged;
        return shard_state_store.snapshotProtocolVersion(&txn, group_id);
    }

    /// Control-lane point read of an exact durable normal entry. Missing retained
    /// bytes/identity are not evidence of noncommit and never authorize replay.
    /// No legacy identity fallback is permitted for this recovery capability.
    pub fn committedNormalEntry(self: *ApplyStore, alloc: std.mem.Allocator, group_id: u64, term: u64, index: u64, max_bytes: usize) ![]u8 {
        if (group_id == 0 or term == 0 or index == 0 or max_bytes == 0 or
            max_bytes > @import("../../storage/data_raft_projection_wire.zig").max_committed_entry_bytes) return error.InvalidDataApplyBatch;
        const group_store = (try self.pinPublishedGroup(group_id)) orelse return error.NotFound;
        defer self.releaseSnapshotReader(group_id);
        var read = try group_store.store.beginReadTxn();
        defer read.abort();
        var identity_buf: [176]u8 = undefined;
        const identity = try read.getLeased(try entryIdentityKeyForGroup(&identity_buf, group_id, index));
        if (identity.len < 9 or std.mem.readInt(u64, identity[0..8], .little) != term or
            identity[8] != @backingInt(raft_engine.core.types.EntryType.normal)) return error.ConflictingDataApplyBatch;
        var normal_buf: [160]u8 = undefined;
        const bytes = try read.getLeased(try normalEntryKeyForGroup(&normal_buf, group_id, index));
        if (bytes.len > max_bytes) return error.InvalidDataApplyBatch;
        if (identity.len != 9 and !std.mem.eql(u8, identity[9..], bytes)) return error.ConflictingDataApplyBatch;
        return alloc.dupe(u8, bytes);
    }

    pub fn appliedNormalEntries(self: *ApplyStore, alloc: std.mem.Allocator, group_id: u64) ![]AppliedNormalEntry {
        const io = self.runtimeIo();
        const shard = self.batchShard(group_id);
        shard.mutex.lockUncancelable(io);
        defer shard.mutex.unlock(io);
        try self.waitForGenerationPreparationLocked(shard, group_id);
        const group_store = (try self.readableGroupStoreLocked(shard, group_id)) orelse return try alloc.alloc(AppliedNormalEntry, 0);
        var prefix_buf: [128]u8 = undefined;
        const prefix = try normalEntryPrefixForGroup(&prefix_buf, group_id);
        const kvs = try group_store.store.scanPrefix(alloc, prefix);
        defer {
            for (kvs) |kv| {
                alloc.free(kv.key);
                alloc.free(kv.value);
            }
            alloc.free(kvs);
        }

        var entries = try alloc.alloc(AppliedNormalEntry, kvs.len);
        errdefer {
            for (entries[0..kvs.len]) |entry| alloc.free(entry.data);
            alloc.free(entries);
        }
        for (kvs, 0..) |kv, i| {
            entries[i] = .{
                .index = try parseNormalEntryIndex(kv.key, prefix.len),
                .data = try alloc.dupe(u8, kv.value),
            };
        }
        return entries;
    }

    pub fn groupState(self: *ApplyStore, alloc: std.mem.Allocator, group_id: u64) ![]AppliedDataKV {
        const io = self.runtimeIo();
        const shard = self.batchShard(group_id);
        shard.mutex.lockUncancelable(io);
        defer shard.mutex.unlock(io);
        try self.waitForGenerationPreparationLocked(shard, group_id);
        const group_store = (try self.readableGroupStoreLocked(shard, group_id)) orelse return try alloc.alloc(AppliedDataKV, 0);
        return try shard_state_store.groupState(&group_store.store, alloc, group_id);
    }

    pub const handoff_application = std.mem.readInt(u64, "AFRAWS01", .big);
    // Each GroupStore is a distinct physical generation. This marker is not
    // part of client rows or source snapshot controls.
    const handoff_origin_key = "\x00\x00__metadata__:quepaxa_raft_origin_v1";

    pub fn verifySourceSnapshot(self: *ApplyStore, alloc: std.mem.Allocator, plan: consensus_handoff.Plan) !void {
        if (plan.native != null or plan.application != handoff_application or self.native_source_delegate) return error.WrongHandoffApplication;
        const batch = try self.latestBatch(plan.group) orelse return error.MissingSourceProjection;
        if (batch.commit_index != plan.index) return error.SourcePrefixChanged;
        const bytes = try self.snapshotBuilder().buildSnapshot(alloc, plan.group);
        defer alloc.free(bytes);
        try verifySnapshotDigest(bytes, plan.snapshot_sha256);
    }

    fn verifySnapshotDigest(bytes: []const u8, expected: [32]u8) !void {
        var actual: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(bytes, &actual, .{});
        if (!std.mem.eql(u8, &actual, &expected)) return error.HandoffSnapshotMismatch;
    }

    /// Exclusive startup for a migrated raw shard. The controller supplies
    /// authenticated receipts and retains the package through cold recovery.
    /// Publish the manifest before installing the identified projection.
    pub fn openQuePaxaFromRaft(
        self: *ApplyStore,
        comptime Log: type,
        alloc: std.mem.Allocator,
        wal: anytype,
        node: u64,
        plan: consensus_handoff.Plan,
        seals: []const consensus_handoff.Receipt,
        authorization: consensus_handoff.Authorization,
        snapshot: []const u8,
        mode: enum { install, recover },
    ) !Log {
        if (plan.native != null or plan.application != handoff_application or self.native_source_delegate) return error.WrongHandoffApplication;
        try plan.verifySeals(seals, authorization.verification_root);
        if (plan.target_voters.len != Log.voter_count) return error.WrongSuccessor;
        try verifySnapshotDigest(snapshot, plan.snapshot_sha256);
        const origin = try plan.digest();
        if (!std.mem.eql(u8, &origin, &authorization.plan_digest)) return error.UnauthorizedHandoff;
        const config: Log.Config = .{
            .node = node,
            .group = plan.group,
            .epoch = 1,
            .members = plan.target_voters[0..Log.voter_count].*,
            .application = plan.application,
            .snapshot_base = .{ .index = plan.index, .hash = origin },
        };
        var log = if (wal.lastLsn() == 0) blk: {
            if (mode == .recover or try self.latestBatch(plan.group) != null) return error.MissingReplicaLog;
            break :blk try Log.create(alloc, wal, config);
        } else try Log.recover(alloc, wal, config);
        errdefer log.deinit();
        try self.installSnapshotInternal(alloc, plan.group, plan.index, snapshot, null, origin, null);
        const mounted = try self.latestBatch(plan.group) orelse return error.MissingHandoffOrigin;
        if (mounted.commit_index > log.committed) return error.AppliedIndexAheadOfLog;
        return log;
    }

    pub fn installSnapshot(
        self: *ApplyStore,
        alloc: std.mem.Allocator,
        group_id: u64,
        commit_index: u64,
        encoded: []const u8,
    ) !void {
        var admitted = try self.openSnapshotForInstall(alloc, group_id, commit_index, encoded);
        defer admitted.deinit(alloc);
        return admitted.install(alloc, null);
    }

    pub fn installSnapshotWithNativeSource(
        self: *ApplyStore,
        alloc: std.mem.Allocator,
        group_id: u64,
        commit_index: u64,
        encoded: []const u8,
        native_source: *docstore.DocStore,
    ) !void {
        var admitted = try self.openSnapshotForInstall(alloc, group_id, commit_index, encoded);
        defer admitted.deinit(alloc);
        return admitted.install(alloc, native_source);
    }

    /// Authenticate once before staging either the native primary or its
    /// projection. An unconfigured legacy store borrows the supplied bytes.
    /// A staged native primary can be closed only once its last projection
    /// read has finished. Seal it before the projection becomes visible,
    /// including on idempotent retries that reuse an existing projection.
    pub const PrimarySeal = struct {
        context: *anyopaque,
        finish: *const fn (*anyopaque) anyerror!void,
        verify_newer_return: ?*const fn (*anyopaque, return_receipts.NativeRequirement) anyerror!void = null,

        fn run(self: PrimarySeal) !void {
            try self.finish(self.context);
        }
    };

    pub const SnapshotInput = struct {
        owner: *ApplyStore,
        group_id: u64,
        index: u64,
        bytes: []const u8,
        protected: ?apply_snapshot.Opened = null,

        pub fn deinit(self: *@This(), alloc: std.mem.Allocator) void {
            if (self.protected) |*value| value.deinit(alloc);
            self.* = undefined;
        }

        pub fn install(self: *const @This(), alloc: std.mem.Allocator, native_source: ?*docstore.DocStore) !void {
            return self.installProjection(alloc, native_source, null, null);
        }

        pub fn installNativeImport(self: *const @This(), alloc: std.mem.Allocator, native_source: *docstore.DocStore, origin: [32]u8) !void {
            return self.installProjection(alloc, native_source, origin, null);
        }

        pub fn installStaged(self: *const @This(), alloc: std.mem.Allocator, source: *docstore.DocStore, origin: ?[32]u8, seal: PrimarySeal) !void {
            return self.installProjection(alloc, source, origin, seal);
        }

        fn installProjection(self: *const @This(), alloc: std.mem.Allocator, native_source: ?*docstore.DocStore, origin: ?[32]u8, seal: ?PrimarySeal) !void {
            if (origin != null and (!self.owner.native_source_delegate or self.owner.no_sync or self.index == 0)) return error.WrongHandoffApplication;
            const state = try shard_state_store.GroupStateSnapshotStream.init(self.bytes);
            if (self.protected) |verified| try verified.requireNativeIdentity(state);
            return self.owner.installSnapshotState(alloc, self.group_id, self.index, state, .{
                .source = native_source,
                .origin = origin,
                .seal = seal,
                .manifest = try state.returnManifest(),
            });
        }
    };

    pub fn openSnapshotForInstall(self: *ApplyStore, alloc: std.mem.Allocator, group_id: u64, index: u64, encoded: []const u8) !SnapshotInput {
        try self.requireGroup(group_id);
        if (self.snapshot_authority) |authority| {
            const opened = try authority.open(alloc, group_id, index, encoded);
            return .{ .owner = self, .group_id = group_id, .index = index, .bytes = opened.bytes, .protected = opened };
        }
        if (!@import("../../replication/native_snapshot_delegate.zig").Image.matchesProtection(encoded, false)) return error.ManagedApplySnapshotProtectionRequired;
        return .{ .owner = self, .group_id = group_id, .index = index, .bytes = encoded };
    }

    pub const RetainedEvidence = apply_snapshot.RetainedEvidence;

    /// The receiver may inspect the range and controls during staging.
    /// Only a completed extraction may publish the corresponding projection.
    pub const NativeTransfer = struct {
        owner: *ApplyStore,
        reader: *apply_snapshot.NativeInput,
        enrollment: bool,

        pub fn deinit(self: *NativeTransfer) void {
            self.reader.deinit();
            self.* = undefined;
        }

        pub fn installStaged(self: *const NativeTransfer, alloc: std.mem.Allocator, source: *docstore.DocStore, seal: PrimarySeal) !void {
            const state = try self.reader.verifiedProjection();
            const identity = self.reader.expected;
            return self.owner.installSnapshotState(alloc, identity.group_id, identity.through_index, state, .{
                .source = source,
                .seal = seal,
                .manifest = self.reader.projection_summary.return_manifest,
            });
        }
    };

    /// Both ordinary and returned voters install a witnessed frame. The only
    /// body-only directory install is the locally verified handoff cut.
    pub fn openDirectoryTransfer(self: *ApplyStore, alloc: std.mem.Allocator, group_id: u64, index: u64, encoded: []const u8) !NativeTransfer {
        const wire = @import("../../replication/return_image.zig").Transfer;
        if (!wire.framed(encoded))
            return self.openNativeTransfer(alloc, group_id, index, encoded, .staged_return);
        const image = try wire.decode(encoded);
        try @import("../../replication/native_snapshot_delegate.zig").Image.requireNative(true, image.manifest, image.bytes);
        return self.openNativeTransfer(alloc, group_id, index, image.bytes, .{ .directory = image.manifest });
    }

    pub fn openNativeTransfer(self: *ApplyStore, alloc: std.mem.Allocator, group_id: u64, index: u64, encoded: []const u8, admission: apply_snapshot.NativeAdmission) !NativeTransfer {
        try self.requireGroup(group_id);
        if (admission == .quepaxa and (self.managed_keys == null or !self.native_source_delegate or self.no_sync or index == 0))
            return error.WrongHandoffApplication;
        const authority = self.snapshot_authority orelse return error.ManagedApplySnapshotProtectionRequired;
        return .{
            .owner = self,
            .reader = try apply_snapshot.NativeInput.begin(alloc, authority, group_id, index, encoded, admission),
            .enrollment = admission == .quepaxa,
        };
    }

    /// The owner supplies a new private group store and publishes it with
    /// the staged primary after both are verified. Discard the private store
    /// on any error, including an invalid final ciphertext frame.
    pub fn stageCohortProjection(self: *ApplyStore, alloc: std.mem.Allocator, group: u64, cut: @import("antfly_local_sources").storage_db_types.OrderedApplyReceipt, path: []const u8, bytes: u64, sha256: [32]u8) !void {
        try self.requireGroup(group);
        if (group == 0 or cut.term == 0 or cut.index == 0) return error.InvalidManagedApplyIdentity;
        if (self.managed_keys == null) return error.ManagedApplySnapshotProtectionRequired;
        const authority = self.snapshot_authority orelse return error.ManagedApplySnapshotProtectionRequired;
        const shard = self.batchShard(group);
        const io = self.runtimeIo();
        const input = try std.Io.Dir.cwd().openFile(io, path, .{ .follow_symlinks = false, .allow_directory = false });
        defer input.close(io);
        const projection: apply_snapshot.CohortFile = .{ .bytes = bytes, .sha256 = sha256 };
        try projection.requireFile(io, input);
        shard.mutex.lockUncancelable(io);
        defer shard.mutex.unlock(io);
        if (try self.ensureLoaded(shard, group) != null) return error.InvalidManagedApplyIdentity;
        const candidate = (try self.groupStoreLocked(shard, group, false)) orelse return error.InvalidManagedApplyIdentity;
        const empty = try replication_apply.encodeCommittedEntries(alloc, &.{});
        defer alloc.free(empty);
        const batch = try alloc.alloc(u8, 8 + empty.len);
        defer alloc.free(batch);
        std.mem.writeInt(u64, batch[0..8], cut.index, .little);
        @memcpy(batch[8..], empty);
        var batch_key: [128]u8 = undefined;
        var coverage_key: [176]u8 = undefined;
        var cut_key: [128]u8 = undefined;
        var coverage: [8]u8 = undefined;
        std.mem.writeInt(u64, &coverage, std.math.add(u64, cut.index, 1) catch return error.InvalidManagedApplyIdentity, .little);
        var position: [16]u8 = undefined;
        std.mem.writeInt(u64, position[0..8], cut.index, .little);
        std.mem.writeInt(u64, position[8..16], cut.term, .little);
        try authority.restoreCohortProjection(alloc, io, group, cut.index, input, &candidate.store, &.{
            .{ .key = try keyForGroup(&batch_key, group), .value = batch },
            .{ .key = try entryIdentityCoverageKeyForGroup(&coverage_key, group), .value = &coverage },
            .{ .key = try cohortProjectionCutKey(&cut_key, group), .value = &position },
        });
    }

    pub fn installNativeRaftImport(
        self: *ApplyStore,
        alloc: std.mem.Allocator,
        group: u64,
        cut: u64,
        encoded: []const u8,
        native_source: *docstore.DocStore,
        origin: [32]u8,
    ) !void {
        var input = try self.openSnapshotForInstall(alloc, group, cut, encoded);
        defer input.deinit(alloc);
        try input.installNativeImport(alloc, native_source, origin);
    }

    pub fn verifyNativeRaftImportOrigin(self: *ApplyStore, group: u64, cut: u64, origin: [32]u8) !void {
        if (!self.native_source_delegate or self.no_sync or cut == 0) return error.WrongHandoffApplication;
        const io = self.runtimeIo();
        const shard = self.batchShard(group);
        shard.mutex.lockUncancelable(io);
        defer shard.mutex.unlock(io);
        try self.waitForGenerationPreparationLocked(shard, group);
        const current = (try self.ensureLoaded(shard, group)) orelse return error.MissingHandoffOrigin;
        const group_store = (try self.readableGroupStoreLocked(shard, group)) orelse return error.MissingHandoffOrigin;
        const marker = group_store.store.get(self.alloc, handoff_origin_key) catch |err| switch (err) {
            error.NotFound => return error.MissingHandoffOrigin,
            else => return err,
        };
        defer self.alloc.free(marker);
        if (current.commit_index < cut or !std.mem.eql(u8, marker, &origin)) return error.ConflictingHandoff;
        // A retry may observe a generation rename whose sync was interrupted.
        const path = try self.groupPathAlloc(group);
        defer self.alloc.free(path);
        try fs_paths.syncDirPortable(io, std.fs.path.dirname(path) orelse ".");
    }

    const return_receipts = @import("raft_return_receipts.zig");

    /// The raw return adapter installs a clear projection and rewrites
    /// replay controls. Refuse a protected owner before opening a guard WAL.
    pub fn requireRaftReturnStaging(self: *const ApplyStore) !void {
        if (self.native_source_delegate or self.no_sync) return error.WrongHandoffApplication;
        if (self.managed_keys != null or self.snapshot_authority != null) return error.UnsupportedRaftReturnHost;
    }

    /// Install the authenticated raw image and original receipts as one
    /// unpublished generation. Raft startup separately guards this import.
    pub fn stageRaftReturn(
        self: *ApplyStore,
        alloc: std.mem.Allocator,
        plan: consensus_handoff.ReturnPlan,
        authorization: consensus_handoff.Authorization,
        seals: []const consensus_handoff.Receipt,
        snapshot: []const u8,
        receipts: []const consensus_handoff.ReplayReceipt,
    ) ![]u8 {
        try self.requireRaftReturnStaging();
        if (plan.source_application != handoff_application) return error.WrongHandoffApplication;
        try plan.verify(authorization, seals, snapshot, receipts);
        try self.installSnapshotInternal(alloc, plan.target_group, plan.cut, snapshot, null, authorization.plan_digest, receipts);
        const staged = try self.latestBatch(plan.target_group) orelse return error.MissingHandoffOrigin;
        if (staged.commit_index != plan.cut) return error.ConflictingHandoff;
        return self.snapshotBuilder().buildSnapshot(alloc, plan.target_group);
    }

    pub fn verifyRaftReturn(self: *ApplyStore, group_id: u64, cut: u64, plan: [32]u8, applied: u64) !void {
        if (self.native_source_delegate) return error.WrongHandoffApplication;
        _ = try self.verifyRaftReturnReceipts(group_id, cut, plan, applied, null);
    }

    pub fn verifyRaftReturnReceipts(self: *ApplyStore, group_id: u64, cut: u64, plan: [32]u8, applied: u64, expected_receipts: ?[32]u8) !?return_receipts.NativeRequirement {
        if (self.no_sync) return error.WrongHandoffApplication;
        const io = self.runtimeIo();
        const shard = self.batchShard(group_id);
        shard.mutex.lockUncancelable(io);
        defer shard.mutex.unlock(io);
        try self.waitForGenerationPreparationLocked(shard, group_id);
        const current = (try self.ensureLoaded(shard, group_id)) orelse return error.MissingHandoffOrigin;
        if (current.commit_index < applied or applied < cut) return error.IncompleteHandoff;
        const owner = (try self.readableGroupStoreLocked(shard, group_id)) orelse return error.MissingHandoffOrigin;
        const manifest = try shard_state_store.verifyReturnedReceiptSet(&owner.store, cut, plan);
        // Compare the approved import against this verified generation while
        // its owner is pinned. Later Raft receipts are a separate journal.
        if (expected_receipts) |digest| {
            if (!std.mem.eql(u8, &manifest.digest, &digest)) return error.ConflictingHandoff;
        }
        if (manifest.native_floor == null) {
            try shard_state_store.verifyRaftReceiptJournal(&owner.store, manifest, current.commit_index);
            return null;
        }
        // The projection can be ahead of the completed WAL watermark. An
        // identified success is never executed again, even on suffix replay.
        return try self.verifiedReturnRequirement(&owner.store, group_id, manifest, null, current.commit_index);
    }

    /// Return an owned replay result for the original command. The returned
    /// record must be released with the same allocator.
    pub fn raftReturnReceipt(self: *ApplyStore, alloc: std.mem.Allocator, group_id: u64, plan: [32]u8, request: u128, value: u256) !?ReturnReceipt {
        return self.raftReturnReceiptMatching(alloc, group_id, plan, request, .{ .encoded = value });
    }

    pub fn raftReturnReceiptMatching(self: *ApplyStore, alloc: std.mem.Allocator, group_id: u64, plan: [32]u8, request: u128, match: return_receipts.Match) !?ReturnReceipt {
        const io = self.runtimeIo();
        const shard = self.batchShard(group_id);
        shard.mutex.lockUncancelable(io);
        defer shard.mutex.unlock(io);
        try self.waitForGenerationPreparationLocked(shard, group_id);
        const owner = (try self.readableGroupStoreLocked(shard, group_id)) orelse return error.MissingHandoffOrigin;
        var txn = try owner.store.beginReadTxn();
        defer txn.abort();
        const raw_manifest = txn.get(return_receipts.manifest_key) catch |err| switch (err) {
            error.NotFound => return error.MissingHandoffOrigin,
            else => return err,
        };
        const manifest = try return_receipts.Manifest.decode(raw_manifest);
        if (!std.mem.eql(u8, &manifest.plan, &plan)) return error.ConflictingHandoff;
        const original = if (txn.get(&return_receipts.keyFor(request))) |record| blk: {
            const imported = try return_receipts.Record.decode(record);
            if (imported.index == 0 or imported.index >= manifest.cut or (!manifest.identified and imported.request_digest != null))
                return error.ConflictingHandoff;
            break :blk imported;
        } else |err| blk: {
            if (err != error.NotFound) return err;
            if (manifest.native_floor == null) return null;
            const key = return_receipts.raftKeyFor(request);
            const record = txn.get(&key) catch |read_err| switch (read_err) {
                error.NotFound => return null,
                else => return read_err,
            };
            const through = (try self.ensureLoaded(shard, group_id) orelse return error.IncompleteHandoff).commit_index;
            break :blk try return_receipts.decodeRaftRecord(&key, record, manifest.cut, through);
        };
        if (!original.matches(match)) return error.RequestConflict;
        return .{
            .index = original.index,
            .outcome_bytes = try alloc.dupe(u8, &original.outcome),
            .fingerprint = original.request_digest,
        };
    }

    pub const ReturnReceipt = struct {
        index: u64,
        outcome_bytes: []u8,
        fingerprint: ?[32]u8,

        pub fn outcome(self: ReturnReceipt) []const u8 {
            return self.outcome_bytes;
        }

        pub fn deinit(self: ReturnReceipt, alloc: std.mem.Allocator) void {
            alloc.free(self.outcome_bytes);
        }
    };

    fn installSnapshotInternal(
        self: *ApplyStore,
        alloc: std.mem.Allocator,
        group_id: u64,
        commit_index: u64,
        encoded: []const u8,
        native_source: ?*docstore.DocStore,
        handoff_hash: ?[32]u8,
        receipts: ?[]const consensus_handoff.ReplayReceipt,
    ) !void {
        const snapshot = try shard_state_store.GroupStateSnapshotStream.init(encoded);
        return self.installSnapshotState(alloc, group_id, commit_index, snapshot, .{
            .source = native_source,
            .origin = handoff_hash,
            .receipts = receipts,
            .manifest = try snapshot.returnManifest(),
        });
    }

    const ProjectionInstall = struct {
        source: ?*docstore.DocStore,
        origin: ?[32]u8 = null,
        receipts: ?[]const consensus_handoff.ReplayReceipt = null,
        manifest: ?return_receipts.Manifest,
        seal: ?PrimarySeal = null,
    };

    fn installSnapshotState(
        self: *ApplyStore,
        alloc: std.mem.Allocator,
        group_id: u64,
        commit_index: u64,
        snapshot: shard_state_store.GroupStateSnapshotStream,
        install: ProjectionInstall,
    ) !void {
        const native_source = install.source;
        const receipts = install.receipts;
        const manifest = install.manifest;
        const handoff_hash = install.origin;
        if (snapshot.hasNative() != (native_source != null)) return error.NativeSnapshotRequired;
        var manifest_buf: [return_receipts.Manifest.max_encoded_len]u8 = undefined;
        const manifest_bytes = if (manifest) |incoming| blk: {
            if (receipts != null or incoming.cut > commit_index or
                (incoming.native_floor != null and native_source == null)) return error.ConflictingHandoff;
            break :blk incoming.encode(&manifest_buf);
        } else null;
        const empty_batch = try replication_apply.encodeCommittedEntries(alloc, &.{});
        defer alloc.free(empty_batch);
        var key_buf: [128]u8 = undefined;
        const key = try keyForGroup(&key_buf, group_id);
        const value = try alloc.alloc(u8, @sizeOf(u64) + empty_batch.len);
        defer alloc.free(value);
        std.mem.writeInt(u64, value[0..8], commit_index, .little);
        @memcpy(value[8..], empty_batch);
        const coverage_start = std.math.add(u64, commit_index, 1) catch return error.InvalidDataApplyBatch;
        var coverage_key_buf: [176]u8 = undefined;
        const coverage_key = try entryIdentityCoverageKeyForGroup(&coverage_key_buf, group_id);
        var coverage_value: [8]u8 = undefined;
        std.mem.writeInt(u64, &coverage_value, coverage_start, .little);

        var preparation_active = false;
        defer if (preparation_active) self.cancelGenerationPreparation(group_id);
        {
            const incoming_route = try shard_state_store.snapshotStatementCut(alloc, group_id, snapshot, commit_index);
            defer if (incoming_route) |cut| cut.deinit();
            const base = try self.beginSnapshotGenerationPreparation(group_id, commit_index, handoff_hash, manifest_bytes, snapshot.hasNative());
            if (base == .skip) {
                if (install.seal) |seal| try seal.run();
                return;
            }
            preparation_active = true;
            if (base == .newer_return) {
                const newer = base.newer_return;
                const seal = install.seal orelse return error.ConflictingHandoff;
                const verify = seal.verify_newer_return orelse return error.ConflictingHandoff;
                const installed = try shard_state_store.verifyReturnedReceiptSet(newer.store, manifest.?.cut, manifest.?.plan);
                if (!std.meta.eql(installed, manifest.?)) return error.ConflictingHandoff;
                const requirement = try self.verifiedReturnRequirement(newer.store, group_id, installed, commit_index, newer.through);
                try verify(seal.context, requirement);
                // The caller must discard this candidate without publishing or
                // advancing its root generation. Only the Raft apply lane can
                // acknowledge this disposition and replay the committed suffix.
                return error.NativeSnapshotSuperseded;
            }
            // Replay authenticated controls under the group reservation only.
            if (base == .replace) {
                const previous = base.replace;
                const drain = try shard_state_store.snapshotStatementDrain(group_id, snapshot);
                try shard_state_store.requireRetainedStatementCut(self.alloc, previous.store, group_id, previous.last_entry_index, drain, incoming_route);
                if (previous.has_manifest) try shard_state_store.verifyRetainedRaftReceipts(previous.store, snapshot);
            }
        }
        if (builtin.is_test and test_block_snapshot_staging.load(.acquire)) {
            test_snapshot_staging_started.store(true, .release);
            while (test_block_snapshot_staging.load(.acquire)) platform.time.yieldBriefly();
        }

        const path = try self.groupPathAlloc(group_id);
        defer self.alloc.free(path);
        var preparation = try generation_lifecycle.beginProcessPreparationWithRuntime(path, self.backend_runtime);
        defer preparation.deinit();
        var staged = try preparation.beginStaging();
        defer staged.deinit();
        {
            const candidate = try GroupStore.open(self, group_id, staged.path(), false);
            defer candidate.close();
            var writes: [3]docstore.KVPair = undefined;
            writes[0] = .{ .key = key, .value = value };
            writes[1] = .{ .key = coverage_key, .value = &coverage_value };
            const metadata_writes: []const docstore.KVPair = if (handoff_hash) |*hash| blk: {
                writes[2] = .{ .key = handoff_origin_key, .value = hash };
                break :blk &writes;
            } else writes[0..2];
            if (native_source) |source| {
                try shard_state_store.installNativeSnapshotStreamIntoEmptyStore(&candidate.store, alloc, group_id, snapshot, source, metadata_writes);
            } else {
                try shard_state_store.installSnapshotStreamIntoEmptyStore(&candidate.store, alloc, group_id, snapshot, metadata_writes);
            }
            if (manifest) |incoming| try shard_state_store.verifyRaftReceiptJournal(&candidate.store, incoming, commit_index);
            if (receipts) |rows| {
                const ordered = try alloc.dupe(consensus_handoff.ReplayReceipt, rows);
                defer alloc.free(ordered);
                std.mem.sortUnstable(consensus_handoff.ReplayReceipt, ordered, {}, struct {
                    fn lessThan(_: void, left: consensus_handoff.ReplayReceipt, right: consensus_handoff.ReplayReceipt) bool {
                        return left.request < right.request;
                    }
                }.lessThan);
                var stream = return_receipts.Stream.init();
                for (ordered) |receipt| {
                    if (receipt.outcome.len != 4) return error.UnsupportedReturnOutcome;
                    const original: return_receipts.Record = .{
                        .index = receipt.index,
                        .value = receipt.value,
                        .outcome = receipt.outcome[0..4].*,
                        .request_digest = receipt.request_digest,
                    };
                    var buffer: [return_receipts.max_record_len]u8 = undefined;
                    const record = original.encode(&buffer);
                    const receipt_key = return_receipts.keyFor(receipt.request);
                    try stream.add(commit_index, &receipt_key, record);
                    try candidate.store.put(&receipt_key, record);
                }
                const imported: return_receipts.Manifest = .{
                    .plan = handoff_hash orelse return error.MissingHandoffOrigin,
                    .cut = commit_index,
                    .count = stream.count,
                    .digest = stream.finish(),
                    .identified = stream.identified,
                };
                var encoded_manifest: [return_receipts.Manifest.max_encoded_len]u8 = undefined;
                try candidate.store.put(return_receipts.manifest_key, imported.encode(&encoded_manifest));
                try candidate.store.sync(true);
            }
        }
        try staged.seal();
        // Everything that can read the staged primary has finished. Avoid
        // holding the shard mutex during the primary's close and tree sync.
        if (install.seal) |seal| try seal.run();

        const io = self.runtimeIo();
        const shard = self.batchShard(group_id);
        shard.mutex.lockUncancelable(io);
        defer shard.mutex.unlock(io);
        self.waitForSnapshotReadersLocked(shard, group_id);
        // Staging deliberately releases the shard mutex. Another group on the
        // same shard may consume the earlier reservation, so re-establish the
        // capacity contract while exclusively holding the map immediately
        // before the irreversible generation publication.
        if (shard.batches.getPtr(group_id) == null) try shard.reserveSummary(self.alloc);
        if (shard.stores.fetchRemove(group_id)) |removed| removed.value.close();
        var transition = try preparation.promote();
        defer transition.deinit();
        const publication_outcome = try staged.publish();

        const summary = AppliedDataBatch{
            .commit_index = commit_index,
            .entry_count = 0,
            .normal_entry_count = 0,
            .admin_entry_count = 0,
            .last_entry_term = 0,
            .last_entry_index = commit_index,
        };
        if (shard.batches.getPtr(group_id)) |existing| {
            existing.* = summary;
        } else {
            shard.batches.putAssumeCapacity(group_id, summary);
        }
        self.finishGenerationPreparationLocked(shard, group_id);
        preparation_active = false;
        if (publication_outcome == .durability_uncertain) return error.GenerationDurabilityUncertain;
    }

    /// Seeds a group that predates the data-Raft apply projection. Index zero is
    /// reserved for this synthetic baseline so later real Raft entries retain
    /// their original indexes. The per-group apply shard lock makes the
    /// existence check atomic with normal apply. Snapshot data and its baseline
    /// watermark are committed in one DocStore batch for crash-safe retry.
    pub fn seedGroupSnapshotIfAbsent(
        self: *ApplyStore,
        alloc: std.mem.Allocator,
        group_id: u64,
        root_incarnation: u128,
        byte_range: AppliedDataRange,
        entries: []const AppliedDataKV,
    ) !bool {
        const encoded = try replication_apply.encodeCommittedEntries(alloc, &.{.{
            .term = 0,
            .index = 0,
            .entry_type = .normal,
            .data = @constCast("snapshot_seed"),
        }});
        defer alloc.free(encoded);

        const io = self.runtimeIo();
        const shard = self.batchShard(group_id);
        shard.mutex.lockUncancelable(io);
        defer shard.mutex.unlock(io);
        try self.waitForGenerationPreparationLocked(shard, group_id);
        if ((try self.ensureLoaded(shard, group_id)) != null) return false;
        try shard.reserveSummary(self.alloc);
        const group_store = try self.writableGroupStoreLocked(shard, group_id);

        var key_buf: [128]u8 = undefined;
        const key = try keyForGroup(&key_buf, group_id);
        const value = try alloc.alloc(u8, @sizeOf(u64) + encoded.len);
        defer alloc.free(value);
        std.mem.writeInt(u64, value[0..8], 0, .little);
        @memcpy(value[8..], encoded);
        if (root_incarnation == 0) return error.DurableRootIncarnationUnavailable;
        const marker_key = try projectionRootIncarnationKeyAlloc(alloc, group_id);
        defer alloc.free(marker_key);
        var marker_value: [16]u8 = undefined;
        std.mem.writeInt(u128, &marker_value, root_incarnation, .little);
        try shard_state_store.replaceGroupSnapshotWithMetadata(
            &group_store.store,
            alloc,
            group_id,
            byte_range,
            entries,
            &.{
                .{ .key = key, .value = value },
                .{ .key = marker_key, .value = &marker_value },
            },
        );

        var summary = try summarizeEntries(alloc, encoded);
        summary.commit_index = 0;
        shard.batches.putAssumeCapacity(group_id, summary);
        return true;
    }

    pub fn seedGroupSnapshotFromAuthoritativeStoreIfAbsent(
        self: *ApplyStore,
        alloc: std.mem.Allocator,
        group_id: u64,
        root_incarnation: u128,
        byte_range: AppliedDataRange,
        source: *docstore.DocStore,
        max_page_entries: usize,
        max_page_bytes: usize,
    ) !bool {
        if (root_incarnation == 0) return error.DurableRootIncarnationUnavailable;
        const encoded = try replication_apply.encodeCommittedEntries(alloc, &.{.{
            .term = 0,
            .index = 0,
            .entry_type = .normal,
            .data = @constCast("snapshot_seed"),
        }});
        defer alloc.free(encoded);
        var key_buf: [128]u8 = undefined;
        const batch_key = try keyForGroup(&key_buf, group_id);
        const batch_value = try alloc.alloc(u8, @sizeOf(u64) + encoded.len);
        defer alloc.free(batch_value);
        std.mem.writeInt(u64, batch_value[0..8], 0, .little);
        @memcpy(batch_value[8..], encoded);
        const marker_key = try projectionRootIncarnationKeyAlloc(alloc, group_id);
        defer alloc.free(marker_key);
        var marker_value: [16]u8 = undefined;
        std.mem.writeInt(u128, &marker_value, root_incarnation, .little);

        const io = self.runtimeIo();
        const shard = self.batchShard(group_id);
        const group_store = prepare: {
            shard.mutex.lockUncancelable(io);
            defer shard.mutex.unlock(io);
            try self.waitForGenerationPreparationLocked(shard, group_id);
            if ((try self.ensureLoaded(shard, group_id)) != null) return false;
            try shard.reservePreparation(self.alloc);
            try shard.reserveSummary(self.alloc);
            const store = try self.writableGroupStoreLocked(shard, group_id);
            shard.generation_preparations.putAssumeCapacity(group_id, .replace);
            break :prepare store;
        };

        var preparation_active = true;
        defer if (preparation_active) self.cancelGenerationPreparation(group_id);
        try shard_state_store.reconcileAuthoritativeGroupDocumentsPaged(
            &group_store.store,
            source,
            alloc,
            group_id,
            byte_range,
            &.{
                .{ .key = batch_key, .value = batch_value },
                .{ .key = marker_key, .value = &marker_value },
            },
            max_page_entries,
            max_page_bytes,
        );

        shard.mutex.lockUncancelable(io);
        defer shard.mutex.unlock(io);
        if ((try self.ensureLoaded(shard, group_id)) == null)
            return error.SplitSourceProjectionNotReady;
        var summary = try summarizeEntries(alloc, encoded);
        summary.commit_index = 0;
        if (shard.batches.getPtr(group_id)) |existing| {
            existing.* = summary;
        } else {
            shard.batches.putAssumeCapacity(group_id, summary);
        }
        self.finishGenerationPreparationLocked(shard, group_id);
        preparation_active = false;
        return true;
    }

    /// Reconciles the split projection from the authoritative document DB only
    /// while Raft remains at the caller's observed watermark. This is the
    /// generation-handoff counterpart to `seedGroupSnapshotIfAbsent`: replica
    /// replacement may inherit a document root while its new Raft generation
    /// starts with only a bootstrap entry. Normal-entry history and the apply
    /// watermark are preserved. Reconciliation replaces only projected
    /// document keys, so active split controls and delta history remain
    /// durable while a relocated generation imports its inherited root.
    pub fn reconcileGroupSnapshotAtRootIncarnation(
        self: *ApplyStore,
        alloc: std.mem.Allocator,
        group_id: u64,
        expected: AppliedDataBatch,
        root_incarnation: u128,
        byte_range: AppliedDataRange,
        entries: []const AppliedDataKV,
    ) !bool {
        const io = self.runtimeIo();
        const shard = self.batchShard(group_id);
        shard.mutex.lockUncancelable(io);
        defer shard.mutex.unlock(io);
        return try self.reconcileGroupSnapshotAtWatermarkLocked(
            shard,
            alloc,
            group_id,
            expected,
            byte_range,
            entries,
            root_incarnation,
        );
    }

    // The raw Raft watermark is durable before the native transaction.
    // A retired projection can be rebuilt only from a matching native head.
    // Verify that head in the same transaction used to stream the documents.
    fn verifyStatementProjection(
        projected: *docstore.DocStore,
        source_txn: *docstore.DocStore.Txn,
        alloc: std.mem.Allocator,
        group_id: u64,
        expected: AppliedDataBatch,
        root_incarnation: u128,
        marker_key: []const u8,
        byte_range: AppliedDataRange,
    ) !bool {
        const receipts = @import("antfly_local_sources").storage_db_apply_receipts;
        var read = try projected.beginReadTxn();
        defer read.abort();
        var route = try shard_state_store.statementRouteTxn(&read, alloc, group_id) orelse return false;
        defer route.deinit();
        const ranked = @import("antfly_local_sources").storage_statement_read_fence.RankedRead;
        if (!std.meta.eql(route.value.bounds, ranked.rangeDigest(byte_range.start, byte_range.end)))
            return error.SplitSourceProjectionNotReady;
        const ns = route.value.fence.route.identity_namespace;
        const binding = receipts.visibility.Binding{
            .root = root_incarnation,
            .namespace = .{ .table_id = ns.table_id, .shard_id = ns.shard_id, .range_id = ns.range_id },
        };
        const progress = receipts.visibility.Progress.load(source_txn, .{
            .lineage = (route.value.fence.statement_timeline orelse return error.InvalidTimelineOwner).lineage,
            .incarnation = binding.domain() orelse return error.InvalidTimelineOwner,
        }) catch |err| switch (err) {
            error.InvalidTimelinePosition, error.MissingTimelineBaseline => return error.SplitSourceProjectionNotReady,
            else => return err,
        };
        const head = progress.position;
        if (head.index < route.value.installed.index or head.index > expected.last_entry_index or
            (head.index == expected.last_entry_index and expected.last_entry_term != 0 and head.term != expected.last_entry_term))
            return error.SplitSourceProjectionNotReady;

        // Per-entry identities disappear at compaction. The raw control
        // tracks exactly the last non-empty ordered command across no-ops.
        const required = try shard_state_store.statementHeadTxn(&read, group_id);
        if (!std.meta.eql(head, required.position) or !std.meta.eql(progress.seal, required.seal)) return error.SplitSourceProjectionNotReady;
        // Only an untrusted projection can be destructively rebuilt. The
        // completion marker stays absent throughout interrupted page writes.
        _ = read.get(marker_key) catch |err| switch (err) {
            error.NotFound => return true,
            else => return err,
        };
        return false;
    }

    /// Reconciles an authoritative document root with bounded memory while
    /// excluding Raft apply only for this group. Page commits are bounded and
    /// retry-safe; the root marker is the final commit, so readers never mistake
    /// an interrupted import for a complete projection.
    pub fn reconcileGroupSnapshotFromAuthoritativeStoreAtRootIncarnation(
        self: *ApplyStore,
        alloc: std.mem.Allocator,
        group_id: u64,
        expected: AppliedDataBatch,
        root_incarnation: u128,
        byte_range: AppliedDataRange,
        source: *docstore.DocStore,
        max_page_entries: usize,
        max_page_bytes: usize,
    ) !bool {
        if (root_incarnation == 0) return error.DurableRootIncarnationUnavailable;
        const io = self.runtimeIo();
        const shard = self.batchShard(group_id);
        const group_store = prepare: {
            shard.mutex.lockUncancelable(io);
            defer shard.mutex.unlock(io);
            try self.waitForGenerationPreparationLocked(shard, group_id);
            const current = (try self.ensureLoaded(shard, group_id)) orelse
                return false;
            if (!batchIdentityEqual(current.*, expected)) return false;
            try shard.reservePreparation(self.alloc);
            const store = try self.writableGroupStoreLocked(shard, group_id);
            shard.generation_preparations.putAssumeCapacity(group_id, .replace);
            break :prepare store;
        };

        var preparation_active = true;
        defer if (preparation_active) self.cancelGenerationPreparation(group_id);
        const marker_key = try projectionRootIncarnationKeyAlloc(alloc, group_id);
        defer alloc.free(marker_key);
        var marker_value: [16]u8 = undefined;
        std.mem.writeInt(u128, &marker_value, root_incarnation, .little);
        var source_txn = try source.beginReadTxn();
        defer source_txn.abort();
        const exact_repair = try verifyStatementProjection(&group_store.store, &source_txn, alloc, group_id, expected, root_incarnation, marker_key, byte_range);
        try shard_state_store.reconcileAuthoritativeGroupDocumentsTxn(
            &group_store.store,
            &source_txn,
            exact_repair,
            alloc,
            group_id,
            byte_range,
            &.{.{ .key = marker_key, .value = &marker_value }},
            max_page_entries,
            max_page_bytes,
        );

        shard.mutex.lockUncancelable(io);
        defer shard.mutex.unlock(io);
        const published = (try self.ensureLoaded(shard, group_id)) orelse
            return error.SplitSourceProjectionNotReady;
        if (!batchIdentityEqual(published.*, expected))
            return error.SplitSourceProjectionNotReady;
        self.finishGenerationPreparationLocked(shard, group_id);
        preparation_active = false;
        return true;
    }

    /// Publishes an authoritative document projection and derives its split
    /// handoff under the same apply-store lock and Raft watermark. A caller can
    /// therefore never acknowledge a handoff from a different projection
    /// generation than the one it just validated.
    pub fn reconcileAndCaptureSplitHandoffAtRootIncarnation(
        self: *ApplyStore,
        alloc: std.mem.Allocator,
        group_id: u64,
        expected: AppliedDataBatch,
        root_incarnation: u128,
        byte_range: AppliedDataRange,
        entries: []const AppliedDataKV,
    ) !?SplitHandoff {
        const io = self.runtimeIo();
        const shard = self.batchShard(group_id);
        shard.mutex.lockUncancelable(io);
        defer shard.mutex.unlock(io);
        if (!try self.reconcileGroupSnapshotAtWatermarkLocked(
            shard,
            alloc,
            group_id,
            expected,
            byte_range,
            entries,
            root_incarnation,
        )) return null;
        const group_store = (try self.readableGroupStoreLocked(shard, group_id)) orelse
            return error.AppliedDataRangeNotFound;
        return try shard_state_store.captureSplitHandoff(&group_store.store, alloc, group_id);
    }

    /// Fast path for a projection already reconciled against this DB root.
    /// The marker is durable and root-scoped; the exact Raft watermark check
    /// prevents publication after a concurrent apply.
    pub fn captureVerifiedSplitHandoffAtRootIncarnation(
        self: *ApplyStore,
        alloc: std.mem.Allocator,
        group_id: u64,
        expected: AppliedDataBatch,
        root_incarnation: u128,
    ) !?SplitHandoff {
        const io = self.runtimeIo();
        const shard = self.batchShard(group_id);
        shard.mutex.lockUncancelable(io);
        defer shard.mutex.unlock(io);
        try self.requireTransitionReadyLocked(shard, group_id);
        const current = (try self.ensureLoaded(shard, group_id)) orelse return null;
        if (!batchIdentityEqual(current.*, expected)) return null;
        const group_store = (try self.readableGroupStoreLocked(shard, group_id)) orelse return null;
        if (root_incarnation == 0) return error.DurableRootIncarnationUnavailable;
        const marker_key = try projectionRootIncarnationKeyAlloc(alloc, group_id);
        defer alloc.free(marker_key);
        const marker = group_store.store.get(alloc, marker_key) catch |err| switch (err) {
            error.NotFound => return null,
            else => return err,
        };
        defer alloc.free(marker);
        if (marker.len != 16 or std.mem.readInt(u128, marker[0..16], .little) != root_incarnation) return null;
        return try shard_state_store.captureSplitHandoff(&group_store.store, alloc, group_id);
    }

    pub fn captureVerifiedSplitHandoffMetadataAtRootIncarnation(
        self: *ApplyStore,
        alloc: std.mem.Allocator,
        group_id: u64,
        expected: AppliedDataBatch,
        root_incarnation: u128,
    ) !?SplitHandoffMetadata {
        const io = self.runtimeIo();
        const shard = self.batchShard(group_id);
        shard.mutex.lockUncancelable(io);
        defer shard.mutex.unlock(io);
        try self.requireTransitionReadyLocked(shard, group_id);
        const current = (try self.ensureLoaded(shard, group_id)) orelse return null;
        if (!batchIdentityEqual(current.*, expected)) return null;
        const group_store = (try self.readableGroupStoreLocked(shard, group_id)) orelse return null;
        if (root_incarnation == 0) return error.DurableRootIncarnationUnavailable;
        const marker_key = try projectionRootIncarnationKeyAlloc(alloc, group_id);
        defer alloc.free(marker_key);
        const marker = group_store.store.get(alloc, marker_key) catch |err| switch (err) {
            error.NotFound => return null,
            else => return err,
        };
        defer alloc.free(marker);
        if (marker.len != 16 or std.mem.readInt(u128, marker[0..16], .little) != root_incarnation) return null;
        return try shard_state_store.captureSplitHandoffMetadata(&group_store.store, alloc, group_id);
    }

    fn reconcileGroupSnapshotAtWatermarkLocked(
        self: *ApplyStore,
        shard: *BatchShard,
        alloc: std.mem.Allocator,
        group_id: u64,
        expected: AppliedDataBatch,
        byte_range: AppliedDataRange,
        entries: []const AppliedDataKV,
        root_incarnation: u128,
    ) !bool {
        try self.requireTransitionReadyLocked(shard, group_id);
        const current = (try self.ensureLoaded(shard, group_id)) orelse return false;
        if (!batchIdentityEqual(current.*, expected)) return false;
        const group_store = try self.writableGroupStoreLocked(shard, group_id);
        // Caller-provided rows carry no native ordered receipt.
        try requireLegacyProjection(&group_store.store, alloc, group_id);
        const active_split = try shard_state_store.currentSplitState(&group_store.store, alloc, group_id);
        defer if (active_split) |state| shard_state_store.freeSplitState(alloc, state);
        const current_range = try shard_state_store.currentRange(&group_store.store, alloc, group_id);
        defer range_state.freeRange(alloc, current_range);
        // Split start narrows the projected serving range while deliberately
        // retaining right-hand documents for handoff. Import documents from
        // the authoritative DB without widening that serving range again.
        const replacement_range = if (active_split != null) current_range else byte_range;
        // At this exact applied watermark, the projection already contains
        // every committed put/delete. A DB generation that omits one of those
        // keys is stale or incomplete; replacing from it would erase the split
        // handoff while preserving the Raft watermark, making the loss look
        // durable. Values may differ because the inherited DB can be ahead,
        // and additional keys are safe to import.
        const comparison = try shard_state_store.compareGroupSnapshot(&group_store.store, alloc, group_id, byte_range, entries);
        if (!comparison.contains_projected_keys)
            return error.SplitSourceProjectionNotReady;
        if (root_incarnation == 0) return error.DurableRootIncarnationUnavailable;
        const marker_key = try projectionRootIncarnationKeyAlloc(alloc, group_id);
        defer alloc.free(marker_key);
        var marker_value: [16]u8 = undefined;
        std.mem.writeInt(u128, &marker_value, root_incarnation, .little);
        const metadata_writes: []const docstore.KVPair = &.{.{ .key = marker_key, .value = &marker_value }};
        if (std.mem.eql(u8, current_range.start, replacement_range.start) and
            std.mem.eql(u8, current_range.end, replacement_range.end) and comparison.equal)
        {
            for (metadata_writes) |write| try group_store.store.put(write.key, write.value);
            return true;
        }
        try shard_state_store.replaceGroupSnapshotWithMetadata(
            &group_store.store,
            alloc,
            group_id,
            replacement_range,
            entries,
            metadata_writes,
        );
        return true;
    }

    pub fn currentRange(self: *ApplyStore, alloc: std.mem.Allocator, group_id: u64) !AppliedDataRange {
        const io = self.runtimeIo();
        const shard = self.batchShard(group_id);
        shard.mutex.lockUncancelable(io);
        defer shard.mutex.unlock(io);
        try self.waitForGenerationPreparationLocked(shard, group_id);
        const group_store = (try self.readableGroupStoreLocked(shard, group_id)) orelse return .{ .start = "", .end = "" };
        return try shard_state_store.currentRange(&group_store.store, alloc, group_id);
    }

    pub fn currentSplitState(self: *ApplyStore, alloc: std.mem.Allocator, group_id: u64) !?AppliedSplitState {
        const io = self.runtimeIo();
        const shard = self.batchShard(group_id);
        shard.mutex.lockUncancelable(io);
        defer shard.mutex.unlock(io);
        try self.waitForGenerationPreparationLocked(shard, group_id);
        const group_store = (try self.readableGroupStoreLocked(shard, group_id)) orelse return null;
        return try shard_state_store.currentSplitState(&group_store.store, alloc, group_id);
    }

    pub fn topologyRejection(self: *ApplyStore, alloc: std.mem.Allocator, group_id: u64, index: u64) !?@import("../../storage/data_raft_projection_wire.zig").TopologyRejection {
        const group_store = (try self.pinPublishedGroup(group_id)) orelse return null;
        defer self.releaseSnapshotReader(group_id);
        var key_buf: [176]u8 = undefined;
        const raw = group_store.store.get(alloc, try @import("online_topology_arbitration.zig").rejectionKey(&key_buf, group_id, index)) catch |err| switch (err) {
            error.NotFound => return null,
            else => return err,
        };
        defer alloc.free(raw);
        if (raw.len != 1) return error.InvalidOnlineTopologyReservation;
        return std.enums.fromInt(@import("../../storage/data_raft_projection_wire.zig").TopologyRejection, raw[0]) orelse error.InvalidOnlineTopologyReservation;
    }

    pub fn currentMergeSourceState(
        self: *ApplyStore,
        alloc: std.mem.Allocator,
        group_id: u64,
    ) !?shard_state_store.AppliedMergeSourceState {
        const group_store = (try self.pinPublishedGroup(group_id)) orelse return null;
        defer self.releaseSnapshotReader(group_id);
        return try shard_state_store.currentMergeSourceState(&group_store.store, alloc, group_id);
    }

    pub fn observeBatchAdmission(self: *ApplyStore, alloc: std.mem.Allocator, group_id: u64) !@import("../../storage/data_raft_projection_wire.zig").BatchAdmission {
        const io = self.runtimeIo();
        const shard = self.batchShard(group_id);
        shard.mutex.lockUncancelable(io);
        defer shard.mutex.unlock(io);
        try self.requireTransitionReadyLocked(shard, group_id);
        const group_store = (try self.readableGroupStoreLocked(shard, group_id)) orelse return .{};
        return try shard_state_store.observeBatchAdmission(&group_store.store, alloc, group_id);
    }

    /// Read lifecycle fences and their watermark atomically with respect to
    /// raw apply and snapshot installation. No native DB open is needed on the
    /// Raft owner thread. Generation preparation fails closed instead of waiting.
    pub fn observeMergeMembership(
        self: *ApplyStore,
        alloc: std.mem.Allocator,
        group_id: u64,
    ) !@import("../merge_membership_admission.zig").Observation {
        const admission = @import("../merge_membership_admission.zig");
        const arbitration = @import("online_topology_arbitration.zig");
        const group_store = (try self.pinPublishedGroup(group_id)) orelse return .{};
        defer self.releaseSnapshotReader(group_id);
        var txn = try group_store.store.beginReadTxn();
        defer txn.abort();
        var result: admission.Observation = .{};
        var key_buf: [160]u8 = undefined;
        const watermark = txn.getLeased(try keyForGroup(&key_buf, group_id)) catch |err| switch (err) {
            error.NotFound => null,
            else => return err,
        };
        if (watermark) |raw| {
            if (raw.len < 8) return error.InvalidDataApplyBatch;
            result.applied_index = std.mem.readInt(u64, raw[0..8], .little);
        }
        result.statement_drain = try shard_state_store.statementDrainTxn(&txn, group_id);
        if (try shard_state_store.statementRouteTxn(&txn, alloc, group_id)) |route| {
            defer route.deinit();
            if (route.value.installed.index > result.applied_index) return error.InvalidTimelinePosition;
            if (!std.meta.eql(result.statement_drain orelse return error.InvalidTimelineOwner, route.value.logical_digest)) return error.InvalidTimelineOwner;
            result.statement_drain = null;
            const head = try shard_state_store.statementHeadTxn(&txn, group_id);
            if (head.position.index < route.value.installed.index or head.position.index > result.applied_index or
                head.position.term < route.value.installed.term) return error.InvalidTimelinePosition;
            result.statement_head = head;
            result.statement_target = try route.value.target().admissionDigest(alloc);
        }
        const reservation = txn.getLeased(try arbitration.reservationKey(&key_buf, group_id)) catch |err| switch (err) {
            error.NotFound => null,
            else => return err,
        };
        if (reservation) |raw| {
            const value = try arbitration.Reservation.decode(raw);
            if (!value.released and value.scope.fence.role == .merge_source) result.source_scope = value.scope;
        }
        if (try shard_state_store.currentMergeReceiverStateTxn(&txn, alloc, group_id)) |value| {
            var receiver = value;
            defer receiver.deinit(alloc);
            if (receiver.phase != .finalized and receiver.phase != .rolled_back and receiver.phase != .none) {
                result.receiver = .{
                    .transition_id = receiver.transition_id,
                    .donor_group_id = receiver.donor_group_id,
                    .receiver_group_id = receiver.receiver_group_id,
                    .copy_attempt = receiver.copy_attempt,
                };
            }
        }
        return result;
    }

    pub fn currentMergeReceiverState(
        self: *ApplyStore,
        alloc: std.mem.Allocator,
        group_id: u64,
    ) !?merge_state.State {
        const group_store = (try self.pinPublishedGroup(group_id)) orelse return null;
        defer self.releaseSnapshotReader(group_id);
        return try shard_state_store.currentMergeReceiverState(&group_store.store, alloc, group_id);
    }

    /// Reads all source split control fields from one committed transaction.
    /// Unlike the general state accessors, observation fails fast while a new
    /// generation is staging so control-plane polling cannot wedge serving
    /// threads behind snapshot I/O.
    pub fn observeSplitControl(
        self: *ApplyStore,
        alloc: std.mem.Allocator,
        group_id: u64,
    ) !SplitControlObservation {
        const group_store = (try self.pinPublishedGroup(group_id)) orelse return .{};
        defer self.releaseSnapshotReader(group_id);

        var txn = try group_store.store.beginReadTxn();
        defer txn.abort();
        var observation = SplitControlObservation{ .range_missing = !try shard_state_store.hasCurrentRangeTxn(&txn, alloc, group_id) };
        errdefer observation.deinit(alloc);
        observation.state = try shard_state_store.currentSplitStateTxn(&txn, alloc, group_id);
        observation.terminal = try shard_state_store.currentSplitTerminalTxn(&txn, alloc, group_id);
        observation.acknowledgement = try shard_state_store.currentSplitAcknowledgementTxn(&txn, alloc, group_id);
        observation.delta_sequence = try shard_state_store.currentSplitDeltaSequenceTxn(&txn, alloc, group_id);
        return observation;
    }

    pub fn currentSplitDeltaSequence(self: *ApplyStore, alloc: std.mem.Allocator, group_id: u64) !u64 {
        const io = self.runtimeIo();
        const shard = self.batchShard(group_id);
        shard.mutex.lockUncancelable(io);
        defer shard.mutex.unlock(io);
        try self.waitForGenerationPreparationLocked(shard, group_id);
        const group_store = (try self.readableGroupStoreLocked(shard, group_id)) orelse return 0;
        return try shard_state_store.currentSplitDeltaSequence(&group_store.store, alloc, group_id);
    }

    pub fn currentSplitAcknowledgement(self: *ApplyStore, alloc: std.mem.Allocator, group_id: u64) !?shard_state_store.SplitAcknowledgement {
        const io = self.runtimeIo();
        const shard = self.batchShard(group_id);
        shard.mutex.lockUncancelable(io);
        defer shard.mutex.unlock(io);
        try self.waitForGenerationPreparationLocked(shard, group_id);
        const group_store = (try self.readableGroupStoreLocked(shard, group_id)) orelse return null;
        return try shard_state_store.currentSplitAcknowledgement(&group_store.store, alloc, group_id);
    }

    pub fn currentSplitTerminal(self: *ApplyStore, alloc: std.mem.Allocator, group_id: u64) !?shard_state_store.AppliedSplitTerminal {
        const io = self.runtimeIo();
        const shard = self.batchShard(group_id);
        shard.mutex.lockUncancelable(io);
        defer shard.mutex.unlock(io);
        try self.waitForGenerationPreparationLocked(shard, group_id);
        const group_store = (try self.readableGroupStoreLocked(shard, group_id)) orelse return null;
        return try shard_state_store.currentSplitTerminal(&group_store.store, alloc, group_id);
    }

    // An interrupted paged rebuild can leave a partial projection without
    // a root marker. Installed routes require a verified capture.
    fn requireLegacyProjection(store: *docstore.DocStore, alloc: std.mem.Allocator, group_id: u64) !void {
        {
            var read = try store.beginReadTxn();
            defer read.abort();
            if (try shard_state_store.statementRouteTxn(&read, alloc, group_id)) |route| {
                route.deinit();
                return error.SplitSourceProjectionNotReady;
            }
        }
    }

    pub fn captureSplitHandoff(self: *ApplyStore, alloc: std.mem.Allocator, group_id: u64) !SplitHandoff {
        const io = self.runtimeIo();
        const shard = self.batchShard(group_id);
        shard.mutex.lockUncancelable(io);
        defer shard.mutex.unlock(io);
        try self.waitForGenerationPreparationLocked(shard, group_id);
        const group_store = (try self.readableGroupStoreLocked(shard, group_id)) orelse return error.AppliedDataRangeNotFound;
        try requireLegacyProjection(&group_store.store, alloc, group_id);
        return try shard_state_store.captureSplitHandoff(&group_store.store, alloc, group_id);
    }

    pub fn listSplitDeltasAfter(self: *ApplyStore, alloc: std.mem.Allocator, group_id: u64, after_seq: u64) ![]shard_state_store.SplitDelta {
        const io = self.runtimeIo();
        const shard = self.batchShard(group_id);
        shard.mutex.lockUncancelable(io);
        defer shard.mutex.unlock(io);
        try self.waitForGenerationPreparationLocked(shard, group_id);
        const group_store = (try self.readableGroupStoreLocked(shard, group_id)) orelse return try alloc.alloc(shard_state_store.SplitDelta, 0);
        return try shard_state_store.listDeltasAfter(&group_store.store, alloc, group_id, after_seq);
    }

    pub fn listSplitDeltasPage(
        self: *ApplyStore,
        alloc: std.mem.Allocator,
        group_id: u64,
        after_seq: u64,
        through_seq: u64,
        max_entries: usize,
        max_bytes: usize,
    ) ![]shard_state_store.SplitDelta {
        const io = self.runtimeIo();
        const shard = self.batchShard(group_id);
        shard.mutex.lockUncancelable(io);
        defer shard.mutex.unlock(io);
        try self.waitForGenerationPreparationLocked(shard, group_id);
        const group_store = (try self.readableGroupStoreLocked(shard, group_id)) orelse
            return try alloc.alloc(shard_state_store.SplitDelta, 0);
        return try shard_state_store.listDeltasPage(
            &group_store.store,
            alloc,
            group_id,
            after_seq,
            through_seq,
            max_entries,
            max_bytes,
        );
    }

    pub fn groupStatePageInRange(
        self: *ApplyStore,
        alloc: std.mem.Allocator,
        group_id: u64,
        byte_range: AppliedDataRange,
        after_key: ?[]const u8,
        max_entries: usize,
        max_bytes: usize,
    ) !GroupStatePage {
        const io = self.runtimeIo();
        const shard = self.batchShard(group_id);
        shard.mutex.lockUncancelable(io);
        defer shard.mutex.unlock(io);
        try self.waitForGenerationPreparationLocked(shard, group_id);
        const group_store = (try self.readableGroupStoreLocked(shard, group_id)) orelse
            return .{ .entries = try alloc.alloc(AppliedDataKV, 0), .exhausted = true };
        return try shard_state_store.groupStatePageInRange(
            &group_store.store,
            alloc,
            group_id,
            byte_range,
            after_key,
            max_entries,
            max_bytes,
        );
    }

    pub fn groupStateKeysPageInRange(
        self: *ApplyStore,
        alloc: std.mem.Allocator,
        group_id: u64,
        byte_range: AppliedDataRange,
        after_key: ?[]const u8,
        max_entries: usize,
        max_bytes: usize,
    ) !GroupStatePage {
        const io = self.runtimeIo();
        const shard = self.batchShard(group_id);
        shard.mutex.lockUncancelable(io);
        defer shard.mutex.unlock(io);
        try self.waitForGenerationPreparationLocked(shard, group_id);
        const group_store = (try self.readableGroupStoreLocked(shard, group_id)) orelse
            return .{ .entries = try alloc.alloc(AppliedDataKV, 0), .exhausted = true };
        return try shard_state_store.groupStateKeysPageInRange(
            &group_store.store,
            alloc,
            group_id,
            byte_range,
            after_key,
            max_entries,
            max_bytes,
        );
    }

    pub fn applySplitHandoff(self: *ApplyStore, alloc: std.mem.Allocator, group_id: u64, handoff: SplitHandoff) !void {
        const io = self.runtimeIo();
        const shard = self.batchShard(group_id);
        shard.mutex.lockUncancelable(io);
        defer shard.mutex.unlock(io);
        try self.waitForGenerationPreparationLocked(shard, group_id);
        const group_store = try self.writableGroupStoreLocked(shard, group_id);
        try shard_state_store.applyHandoff(&group_store.store, alloc, group_id, handoff);
    }

    pub fn applySplitDeltas(self: *ApplyStore, alloc: std.mem.Allocator, group_id: u64, deltas: []const shard_state_store.SplitDelta) !void {
        const io = self.runtimeIo();
        const shard = self.batchShard(group_id);
        shard.mutex.lockUncancelable(io);
        defer shard.mutex.unlock(io);
        try self.waitForGenerationPreparationLocked(shard, group_id);
        const group_store = try self.writableGroupStoreLocked(shard, group_id);
        try shard_state_store.applyDeltas(&group_store.store, alloc, group_id, deltas);
    }

    fn buildSnapshot(ptr: *anyopaque, alloc: std.mem.Allocator, group_id: u64) ![]u8 {
        const self: *ApplyStore = @ptrCast(@alignCast(ptr));
        if (self.snapshot_authority) |authority| {
            const prepared = (try self.prepareSnapshotAt(group_id, null)) orelse return error.AppliedDataRangeNotFound;
            defer prepared.destroy();
            if (prepared.requires_native) return error.NativeSnapshotRequired;
            var output: std.Io.Writer.Allocating = .init(alloc);
            defer output.deinit();
            const witness = try prepared.writeProtectedTo(alloc, authority, &output.writer);
            defer alloc.free(witness);
            return output.toOwnedSlice();
        }
        if (self.managed_keys != null) return error.ManagedApplySnapshotProtectionRequired;
        const io = self.runtimeIo();
        const shard = self.batchShard(group_id);
        shard.mutex.lockUncancelable(io);
        defer shard.mutex.unlock(io);
        try self.waitForGenerationPreparationLocked(shard, group_id);
        const group_store = (try self.readableGroupStoreLocked(shard, group_id)) orelse return error.AppliedDataRangeNotFound;
        return try shard_state_store.buildSnapshot(&group_store.store, alloc, group_id);
    }

    pub const PreparedSnapshotFile = struct {
        path: []u8,
        size: u64,
        application_manifest: []u8 = &.{},
    };

    pub const NativeSnapshotSource = struct {
        ptr: *anyopaque,
        group_id: u64,
        applied_index: u64,
        size: u64,
        byte_range: AppliedDataRange,
        measure_protected: ?*const fn (*anyopaque) anyerror!u64 = null,
        write: *const fn (*anyopaque, *std.Io.Writer, *const std.atomic.Value(bool)) anyerror!void,
        /// Allocator-owned bounded provenance for the stream just written;
        /// arguments are its actual offset and total file size. The callback
        /// must never recapture live state or claim artifact publication.
        application_manifest: ?*const fn (*anyopaque, std.mem.Allocator, u64, u64) anyerror![]u8 = null,
        deinit: *const fn (*anyopaque) void,
    };

    pub const PreparedSnapshot = struct {
        owner: *ApplyStore,
        txn: docstore.DocStore.Txn,
        group_id: u64,
        applied_index: u64,
        requires_native: bool,
        group_protocol_version: u16 = 0,
        native: ?NativeSnapshotSource = null,
        cancelled: std.atomic.Value(bool) = .init(false),

        /// Ownership transfers only on success. The two independently pinned
        /// stores must describe the same completed application boundary.
        pub fn attachNative(self: *@This(), native_source: NativeSnapshotSource) !void {
            if (!self.requires_native or self.native != null or native_source.size == 0 or
                native_source.group_id != self.group_id or native_source.applied_index != self.applied_index)
                return error.InvalidGroupStateSnapshot;
            if (self.cancelled.load(.acquire)) return error.SnapshotBuildCancelled;
            self.native = native_source;
        }

        fn source(self: *@This()) checkpoint_storage.Pin {
            return .{
                .ptr = self,
                .vtable = &.{
                    .materialize = materialize,
                    .cancel = cancelSource,
                    .deinit = deinitSource,
                },
            };
        }

        fn materialize(ptr: *anyopaque, alloc: std.mem.Allocator) !checkpoint_storage.Materialization {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const materialized = try self.materializeFile(alloc);
            defer alloc.free(materialized.path);
            defer alloc.free(materialized.application_manifest);
            errdefer snapshot_files.discardFile(self.owner.runtimeIo(), .cwd(), materialized.path);
            return .{ .artifact = try file_snapshot_artifact.FileSnapshotArtifact.createWithApplicationManifest(
                alloc,
                self.owner.runtimeIo(),
                materialized.path,
                materialized.size,
                materialized.application_manifest,
            ) };
        }

        fn writeProtectedTo(self: *@This(), alloc: std.mem.Allocator, authority: apply_snapshot.Authority, destination: *std.Io.Writer) ![]u8 {
            const io = self.owner.runtimeIo();
            if (self.native) |native| {
                const protocol = @import("../../common/data_raft_protocol.zig");
                const marker = self.group_protocol_version;
                if (!protocol.isManagedNativeMarker(marker))
                    return error.UnsupportedSnapshotFormat;
                if (protocol.isRaftDirectoryMarker(marker) and native.application_manifest == null)
                    return error.InvalidSnapshot;
            } else if (self.requires_native) return error.NativeSnapshotRequired;
            var bounded = apply_snapshot.BoundedWriter.init(destination);
            var sealed = try authority.start(alloc, io, self.group_id, self.applied_index, &bounded.writer);
            defer sealed.stream.deinit(alloc);
            var native_offset: u64 = 0;
            if (self.native) |native| {
                const size = if (native.measure_protected) |measure| try measure(native.ptr) else native.size;
                try shard_state_store.writeNativeSnapshotPrefixTxn(&self.txn, alloc, self.group_id, &sealed.stream.interface, size, &self.cancelled, native.byte_range);
                native_offset = sealed.stream.plaintextSize();
                try native.write(native.ptr, &sealed.stream.interface, &self.cancelled);
                if (sealed.stream.plaintextSize() - native_offset != size) return error.InvalidGroupStateSnapshot;
            } else {
                try shard_state_store.writeSnapshotTxn(&self.txn, alloc, self.group_id, &sealed.stream.interface, &self.cancelled);
            }
            if (self.cancelled.load(.acquire)) return error.SnapshotBuildCancelled;
            try sealed.stream.finish();
            const native = self.native orelse return &.{};
            const get = native.application_manifest orelse return &.{};
            const witness = try get(native.ptr, alloc, native_offset, sealed.stream.plaintextSize());
            defer {
                std.crypto.secureZero(u8, witness);
                alloc.free(witness);
            }
            const encoded = try authority.sealWitness(alloc, io, self.group_id, self.applied_index, sealed.materialization, witness);
            errdefer alloc.free(encoded);
            if (self.cancelled.load(.acquire)) return error.SnapshotBuildCancelled;
            return encoded;
        }

        pub fn materializeFile(self: *@This(), alloc: std.mem.Allocator) !PreparedSnapshotFile {
            if (self.cancelled.load(.acquire)) return error.SnapshotBuildCancelled;
            if (self.requires_native and self.native == null) return error.NativeSnapshotRequired;
            const io = self.owner.runtimeIo();
            const spool_dir = try std.fmt.allocPrint(alloc, "{s}/snapshot-spool", .{self.owner.root_dir});
            defer alloc.free(spool_dir);
            try fs_paths.createDirPathPortable(io, spool_dir);
            const nonce = snapshot_spool_nonce.fetchAdd(1, .monotonic);
            const path = if (self.owner.controlled_group) |group| managed: {
                if (group != self.group_id or self.owner.snapshot_authority == null) return error.ManagedApplySnapshotProtectionRequired;
                break :managed try std.fmt.allocPrint(alloc, "{s}/" ++ managed_spool_name, .{ spool_dir, group, nonce });
            } else try std.fmt.allocPrint(alloc, "{s}/group-{d}-{d}.snap", .{ spool_dir, self.group_id, nonce });
            errdefer alloc.free(path);
            var created = false;
            errdefer if (created) snapshot_files.discardFile(io, .cwd(), path);

            var size: u64 = 0;
            var native_offset: u64 = 0;
            var manifest: []u8 = &.{};
            errdefer alloc.free(manifest);
            {
                var file = try snapshot_files.create(io, .cwd(), path, .exclusive);
                defer file.close(io);
                created = true;
                var buffer: [64 * 1024]u8 = undefined;
                var writer = file.writer(io, &buffer);
                if (self.owner.snapshot_authority) |authority| {
                    manifest = try self.writeProtectedTo(alloc, authority, &writer.interface);
                } else if (self.native) |native| {
                    try shard_state_store.writeNativeSnapshotPrefixTxn(&self.txn, alloc, self.group_id, &writer.interface, native.size, &self.cancelled, native.byte_range);
                    try writer.interface.flush();
                    const prefix_size = (try file.stat(io)).size;
                    native_offset = prefix_size;
                    try native.write(native.ptr, &writer.interface, &self.cancelled);
                    try writer.interface.flush();
                    if ((try file.stat(io)).size -| prefix_size != native.size) return error.InvalidGroupStateSnapshot;
                } else {
                    try shard_state_store.writeSnapshotTxn(&self.txn, alloc, self.group_id, &writer.interface, &self.cancelled);
                }
                try writer.end();
                try file.sync(io);
                size = (try file.stat(io)).size;
            }
            if (self.owner.snapshot_authority == null) if (self.native) |native| {
                if (native.application_manifest) |get| manifest = try get(native.ptr, alloc, native_offset, size);
            };
            if (manifest.len > checkpoint_storage.Artifact.max_application_manifest_bytes) return error.SnapshotPayloadTooLarge;
            if (self.cancelled.load(.acquire)) return error.SnapshotBuildCancelled;
            return .{ .path = path, .size = size, .application_manifest = manifest };
        }

        fn cancelSource(ptr: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.cancel();
        }

        pub fn cancel(self: *@This()) void {
            self.cancelled.store(true, .release);
        }

        fn deinitSource(ptr: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.destroy();
        }

        pub fn destroy(self: *@This()) void {
            if (self.native) |native| native.deinit(native.ptr);
            self.txn.abort();
            self.owner.releaseSnapshotReader(self.group_id);
            std.heap.page_allocator.destroy(self);
        }
    };

    fn prepareSnapshot(ptr: *anyopaque, group_id: u64, applied_index: u64) !?checkpoint_storage.Pin {
        const self: *ApplyStore = @ptrCast(@alignCast(ptr));
        const prepared = (try self.prepareSnapshotHandle(group_id, applied_index)) orelse return null;
        return prepared.source();
    }

    fn snapshotCompacted(ptr: *anyopaque, group_id: u64, compact_index: u64, snapshot_index: u64) !void {
        const self: *ApplyStore = @ptrCast(@alignCast(ptr));
        try self.compactSnapshotHistory(group_id, compact_index, snapshot_index);
    }

    /// Reclaim at most one page on the publication path. Remaining pages
    /// drain on later writes, never by replaying a completed publication.
    pub fn compactSnapshotHistory(self: *ApplyStore, group_id: u64, compact_index: u64, snapshot_index: u64) !void {
        if (self.read_only) return error.ReadOnly;
        if (group_id == 0 or compact_index == 0 or compact_index > snapshot_index) return error.InvalidDataApplyBatch;
        const io = self.runtimeIo();
        const shard = self.batchShard(group_id);
        shard.mutex.lockUncancelable(io);
        defer shard.mutex.unlock(io);
        try self.requireTransitionReadyLocked(shard, group_id);
        // Never mount a replacement or create a store for a cleanup notice.
        const owner = shard.stores.get(group_id) orelse return;
        const applied = if (shard.batches.get(group_id)) |latest| latest.commit_index else (try snapshotAppliedIndex(&owner.store, group_id)) orelse return;
        if (snapshot_index > applied) return error.AppliedSnapshotIndexMismatch;
        owner.pending_replay_prune = @max(owner.pending_replay_prune, compact_index);
        try owner.drainReplayPage(group_id);
    }

    fn snapshotAppliedIndex(store: *docstore.DocStore, group_id: u64) !?u64 {
        var probe = try store.beginProbeTxn();
        defer probe.abort();
        var key_buf: [128]u8 = undefined;
        const value = probe.getLeased(try keyForGroup(&key_buf, group_id)) catch |err| switch (err) {
            error.NotFound => return null,
            else => return err,
        };
        if (value.len < @sizeOf(u64)) return error.InvalidDataApplyBatch;
        return std.mem.readInt(u64, value[0..8], .little);
    }

    pub fn prepareSnapshotHandle(self: *ApplyStore, group_id: u64, applied_index: u64) !?*PreparedSnapshot {
        if (self.managed_keys != null and self.snapshot_authority == null) return error.ManagedApplySnapshotProtectionRequired;
        return self.prepareSnapshotAt(group_id, applied_index);
    }

    /// Capturing a paired primary never grants permission to prune replay.
    pub fn pinSnapshotHandle(self: *ApplyStore, group_id: u64, applied_index: u64) !?*PreparedSnapshot {
        return self.prepareSnapshotHandle(group_id, applied_index);
    }

    fn prepareSnapshotAt(self: *ApplyStore, group_id: u64, expected: ?u64) !?*PreparedSnapshot {
        const io = self.runtimeIo();
        const shard = self.batchShard(group_id);
        shard.mutex.lockUncancelable(io);
        defer shard.mutex.unlock(io);
        try self.waitForGenerationPreparationLocked(shard, group_id);
        const group_store = (try self.groupStoreLocked(shard, group_id, false)) orelse return null;
        const applied_index = (try snapshotAppliedIndex(&group_store.store, group_id)) orelse return null;
        if (expected) |index| if (index != applied_index) return error.AppliedSnapshotIndexMismatch;

        var txn = try group_store.store.beginReadTxn();
        errdefer txn.abort();
        const protocol_version = try shard_state_store.snapshotProtocolVersion(&txn, group_id);
        const requires_native = protocol_version >= @import("../../common/data_raft_protocol.zig").batch_native_snapshot_protocol_version;

        const prepared = try std.heap.page_allocator.create(PreparedSnapshot);
        errdefer std.heap.page_allocator.destroy(prepared);
        try self.retainSnapshotReaderLocked(shard, group_id);
        prepared.* = .{
            .owner = self,
            .txn = txn,
            .group_id = group_id,
            .applied_index = applied_index,
            .requires_native = requires_native,
            .group_protocol_version = protocol_version,
        };
        return prepared;
    }

    fn installSnapshotFromRaft(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        group_id: u64,
        commit_index: u64,
        encoded: []const u8,
    ) !void {
        const self: *ApplyStore = @ptrCast(@alignCast(ptr));
        try self.installSnapshot(alloc, group_id, commit_index, encoded);
    }

    fn applyBatch(ptr: *anyopaque, batch: replication_apply.ApplyBatch) !void {
        const self: *ApplyStore = @ptrCast(@alignCast(ptr));
        try self.writeBatch(batch.group_id, batch.commit_index, batch.entries_bytes);
    }

    /// Publish one ordinary native row command after its owner resolved it.
    /// A rejection advances the projection and preserves the original entry
    /// identity in the same transaction, without applying the row operations.
    pub fn projectResolvedRows(self: *ApplyStore, group_id: u64, entry: raft_engine.core.Entry, outcome: RowProjectionOutcome) !void {
        if (RaftRequest.isEnvelope(entry.data)) return error.InvalidRequestIdentity;
        try self.projectRows(group_id, entry, outcome, null);
    }

    /// A durable identified success will not execute again on suffix replay.
    /// The original receipt and its exact entry determine the native position
    /// that must survive, including delete-only and transform-only commands.
    /// Duplicate requests consume a slot without advancing that position.
    /// A stale snapshot must have a complete replay suffix. A cold open
    /// instead starts at the first retained identity after any compaction.
    fn verifiedReturnRequirement(self: *ApplyStore, store: *docstore.DocStore, group: u64, manifest: return_receipts.Manifest, replay_after: ?u64, through: u64) !return_receipts.NativeRequirement {
        var floor = manifest.native_floor orelse return error.ConflictingHandoff;
        if (through < manifest.cut) return error.ConflictingHandoff;
        const after = if (replay_after) |start| blk: {
            if (start >= through or start < manifest.cut) return error.ConflictingHandoff;
            const coverage = try loadEntryIdentityCoverageStart(store, self.alloc, group) orelse return error.ConflictingHandoff;
            if (coverage == 0 or coverage > start + 1) return error.ConflictingHandoff;
            break :blk start;
        } else if (through == manifest.cut) through else blk: {
            const coverage = try loadEntryIdentityCoverageStart(store, self.alloc, group) orelse return error.ConflictingHandoff;
            if (coverage == 0 or coverage - 1 > through) return error.ConflictingHandoff;
            break :blk @max(manifest.cut, coverage - 1);
        };
        const journal = try shard_state_store.verifyRaftReceiptJournalAfter(store, manifest, after, through);
        if (after == through) return .{ .floor = floor, .last_success_index = journal.last_success_index };
        var unmatched = journal.original_count;

        // Returned groups admit only normal entries. Walk their ordered
        // command prefix rather than the sparse outcomes, so a missing slot
        // or outcome cannot be mistaken for an unapplied mutation.
        var key_buf: [160]u8 = undefined;
        const lower = try normalEntryKeyForGroup(&key_buf, group, after + 1);
        const prefix = lower[0 .. lower.len - 8];
        var upper_buf: [160]u8 = undefined;
        const upper = upper_buf[0..prefix.len];
        @memcpy(upper, prefix);
        upper[upper.len - 1] += 1;
        var scan = try store.beginReadTxn();
        defer scan.abort();
        var cursor = try scan.openCursor();
        defer cursor.close();
        cursor.setUpperBound(upper);
        var previous = after;
        var previous_term = floor.term;
        var entry = try cursor.seekAtOrAfter(lower);
        while (entry) |kv| : (entry = try cursor.next()) {
            if (!std.mem.startsWith(u8, kv.key, prefix)) break;
            const index = try parseEntryIdentityIndex(kv.key, prefix.len);
            if (previous >= through or index != previous + 1) return error.ConflictingHandoff;
            previous = index;
            // End the lease on each command before reading the next one.
            var read = try store.beginProbeTxn();
            defer read.abort();
            var identity_buf: [176]u8 = undefined;
            const identity = try requiredReturnValue(&read, try entryIdentityKeyForGroup(&identity_buf, group, index));
            if (identity.len != 9 or identity[8] != @backingInt(raft_engine.core.types.EntryType.normal)) return error.ConflictingHandoff;
            const term = std.mem.readInt(u64, identity[0..8], .little);
            if (term == 0 or term < previous_term) return error.ConflictingHandoff;
            previous_term = term;
            const request = (try RaftRequest.decode(kv.value)) orelse continue;
            var outcome_buf: [176]u8 = undefined;
            const result = try RowProjectionOutcome.decode(try requiredReturnValue(&read, try resolvedRowOutcomeKey(&outcome_buf, group, index)));
            const key = return_receipts.raftKeyFor(request.id);
            const record = if (read.getLeased(&key)) |bytes|
                try return_receipts.decodeRaftRecord(&key, bytes, manifest.cut, index)
            else |err| switch (err) {
                error.NotFound => try return_receipts.Record.decode(try requiredReturnValue(&read, &return_receipts.keyFor(request.id))),
                else => return err,
            };
            const known = try checkIdentifiedReplay(request, record);
            if (record.index == index) {
                if (unmatched == 0 or record.value != RaftRequest.commandDigest(kv.value) or
                    !record.matches(.{ .logical = request.fingerprint })) return error.ConflictingHandoff;
                unmatched -= 1;
            }
            if (record.index != index or try known.rejection() != null) {
                const tag = result.rejection() orelse return error.ConflictingHandoff;
                if (!std.mem.eql(u8, tag, &known.bytes)) return error.ConflictingHandoff;
                continue;
            }
            if (result.rejection() != null)
                return error.ConflictingHandoff;
            floor.index = index;
            floor.term = term;
        }
        if (previous != through or unmatched != 0) return error.ConflictingHandoff;
        return .{ .floor = floor, .last_success_index = journal.last_success_index };
    }

    fn requiredReturnValue(read: *docstore.DocStore.Txn, key: []const u8) ![]const u8 {
        return read.getLeased(key) catch |err| switch (err) {
            error.NotFound => error.ConflictingHandoff,
            else => err,
        };
    }

    /// Examine the journal before the native delegate opens a row mutation.
    /// The group apply lane serializes this decision through publication.
    pub fn inspectIdentifiedRows(self: *ApplyStore, group_id: u64, entry: raft_engine.core.Entry) !return_outcome.RowDecision {
        if (group_id == 0 or entry.index == 0 or entry.term == 0 or entry.entry_type != .normal or !self.native_source_delegate or self.no_sync)
            return error.InvalidResolvedRowProjection;
        const request = (try RaftRequest.decode(entry.data)) orelse return error.InvalidRequestIdentity;
        const io = self.runtimeIo();
        const shard = self.batchShard(group_id);
        shard.mutex.lockUncancelable(io);
        defer shard.mutex.unlock(io);
        try self.requireTransitionReadyLocked(shard, group_id);
        const progress = (try self.ensureLoaded(shard, group_id)) orelse return error.MissingHandoffOrigin;
        const owner = (try self.readableGroupStoreLocked(shard, group_id)) orelse return error.MissingHandoffOrigin;
        if (progress.commit_index >= entry.index) {
            const resolved = try self.readResolvedRowOutcome(&owner.store, group_id, raft_entries.project(entry));
            const result = if (resolved.rejection()) |encoded| blk: {
                if (encoded.len != @sizeOf(@FieldType(return_outcome.RowResult, "bytes"))) return error.ConflictingDataApplyBatch;
                break :blk return_outcome.RowResult{ .bytes = encoded[0..5].* };
            } else return_outcome.RowResult.success;
            _ = try result.rejection();
            return .{ .durable = result };
        }
        if (progress.commit_index != entry.index - 1) return error.ConflictingDataApplyBatch;

        {
            var txn = try owner.store.beginReadTxn();
            defer txn.abort();
            const manifest = try return_receipts.Manifest.decode(try txn.get(return_receipts.manifest_key));
            if (manifest.native_floor == null or manifest.cut > progress.commit_index) return error.WrongHandoffApplication;
            const imported_key = return_receipts.keyFor(request.id);
            if (txn.get(&imported_key)) |bytes| {
                const record = try return_receipts.Record.decode(bytes);
                if (record.index == 0 or record.index >= manifest.cut or (!manifest.identified and record.request_digest != null))
                    return error.ConflictingHandoff;
                return .{ .replay = try checkIdentifiedReplay(request, record) };
            } else |err| if (err != error.NotFound) return err;
            const key = return_receipts.raftKeyFor(request.id);
            if (txn.get(&key)) |bytes| {
                return .{ .replay = try checkIdentifiedReplay(request, try return_receipts.decodeRaftRecord(&key, bytes, manifest.cut, progress.commit_index)) };
            } else |err| if (err != error.NotFound) return err;
        }

        var applying = try data_raft_batch.decodeForApply(self.alloc, request.admitted);
        defer applying.deinit(self.alloc);
        if (applying != .batch or applying.batch.protocol_barrier_version != null or
            !applying.batch.batch.req.hasOnlyOrdinaryDocumentEffects())
            return error.InvalidResolvedRowProjection;
        self.validateRowsBeforeNative(&owner.store, group_id, applying.batch.batch.req) catch |err| switch (err) {
            error.TopologyChanged, error.KeyOutOfRange, error.SplitInProgress => return .{ .reject = try return_outcome.RowResult.fromRejection(error.IntegrityTopologyChanged) },
            else => return err,
        };
        return .execute;
    }

    fn checkIdentifiedReplay(request: RaftRequest, record: return_receipts.Record) !return_outcome.RowResult {
        if (!record.matches(.{ .logical = request.fingerprint })) return return_outcome.RowResult.conflict;
        _ = try return_outcome.decode(&record.outcome);
        return .{ .bytes = .{0} ++ record.outcome };
    }

    /// Store the result with the projection and its position. Replays consume
    /// their own log slot without repeating effects or replacing the receipt.
    pub fn completeIdentifiedRows(self: *ApplyStore, group_id: u64, entry: raft_engine.core.Entry, result: return_outcome.RowResult) !void {
        const failure = try result.rejection();
        const decision = try self.inspectIdentifiedRows(group_id, entry);
        switch (decision) {
            .execute, .reject => {
                if (decision == .reject and !std.mem.eql(u8, &decision.reject.bytes, &result.bytes))
                    return error.ConflictingDataApplyBatch;
                if (failure == @as(?anyerror, error.RequestConflict)) return error.InvalidResolvedRowProjection;
                const request = (try RaftRequest.decode(entry.data)).?;
                try self.projectRows(group_id, entry, if (failure == null) .applied else try .rejected(&result.bytes), .{
                    .id = request.id,
                    .record = .{
                        .index = entry.index,
                        .value = RaftRequest.commandDigest(entry.data),
                        .request_digest = request.fingerprint,
                        .outcome = result.bytes[1..].*,
                    },
                });
            },
            .replay => |known| {
                if (!std.mem.eql(u8, &known.bytes, &result.bytes)) return error.ConflictingDataApplyBatch;
                try self.projectRows(group_id, entry, try .rejected(&known.bytes), null);
            },
            .durable => |known| {
                if (!std.mem.eql(u8, &known.bytes, &result.bytes)) return error.ConflictingDataApplyBatch;
            },
        }
    }

    const FreshRaftReceipt = struct { id: u128, record: return_receipts.Record };

    fn projectRows(self: *ApplyStore, group_id: u64, entry: raft_engine.core.Entry, outcome: RowProjectionOutcome, receipt: ?FreshRaftReceipt) !void {
        if (group_id == 0 or entry.index == 0 or entry.term == 0 or entry.entry_type != .normal or !self.native_source_delegate or self.no_sync)
            return error.InvalidResolvedRowProjection;
        if (outcome.bytes[0] == 0 or outcome.bytes[0] > outcome.bytes.len) return error.InvalidResolvedRowProjection;
        const bytes = try replication_apply.encodeSingleCommand(self.alloc, entry.term, entry.index, entry.data);
        defer self.alloc.free(bytes);
        try self.writeBatchWithRowOutcome(group_id, entry.index, bytes, outcome, receipt);
    }

    /// Look up the outcome for one exact command. A watermark that covers
    /// the command without an outcome cannot authorize a replay decision.
    pub fn resolvedRowOutcome(self: *ApplyStore, group_id: u64, entry: raft_engine.core.Entry) !?RowProjectionOutcome {
        return self.readRowProjection(group_id, entry, null);
    }

    /// Verify the exact predecessor and exclude structural transitions before
    /// allowing the native owner to run ahead of this projection.
    pub fn rowProjectionBeforeNative(self: *ApplyStore, group_id: u64, entry: raft_engine.core.Entry, rows: db_types.BatchRequest) !?RowProjectionOutcome {
        return self.readRowProjection(group_id, entry, rows);
    }

    fn readRowProjection(self: *ApplyStore, group_id: u64, entry: raft_engine.core.Entry, before_native: ?db_types.BatchRequest) !?RowProjectionOutcome {
        if (group_id == 0 or entry.index == 0 or entry.term == 0 or entry.entry_type != .normal or !self.native_source_delegate or self.no_sync)
            return error.InvalidResolvedRowProjection;
        const io = self.runtimeIo();
        const shard = self.batchShard(group_id);
        shard.mutex.lockUncancelable(io);
        defer shard.mutex.unlock(io);
        try self.requireTransitionReadyLocked(shard, group_id);
        const progress = try self.ensureLoaded(shard, group_id);
        const prior = if (progress) |batch| batch.commit_index else 0;
        if (prior < entry.index) {
            if (before_native) |rows| {
                if (prior != entry.index - 1) return error.ConflictingDataApplyBatch;
                if (try self.readableGroupStoreLocked(shard, group_id)) |group_store| {
                    try self.validateRowsBeforeNative(&group_store.store, group_id, rows);
                }
            }
            return null;
        }
        const group_store = (try self.readableGroupStoreLocked(shard, group_id)) orelse return error.ConflictingDataApplyBatch;
        return try self.readResolvedRowOutcome(&group_store.store, group_id, raft_entries.project(entry));
    }

    fn validateRowsBeforeNative(self: *ApplyStore, store: *docstore.DocStore, group_id: u64, rows: db_types.BatchRequest) !void {
        var arena = std.heap.ArenaAllocator.init(self.alloc);
        defer arena.deinit();
        const temp = arena.allocator();
        if ((try shard_state_store.currentSplitState(store, temp, group_id)) != null) return error.TopologyChanged;
        if (try shard_state_store.currentMergeSourceState(store, temp, group_id)) |donor|
            if (donor.phase != .rolled_back) return error.TopologyChanged;
        if (try shard_state_store.currentMergeReceiverState(store, temp, group_id)) |receiver|
            try merge_rows.requireRows(receiver, rows);
        if (rows.writes.len != 0 or rows.transforms.len != 0 or rows.deletes.len != 0) {
            const range = try shard_state_store.currentRange(store, temp, group_id);
            for (rows.writes) |row| try shard_mod.validateSplitAwareOwnership(range, null, row.key);
            for (rows.transforms) |row| try shard_mod.validateSplitAwareOwnership(range, null, row.key);
            for (rows.deletes) |key| try shard_mod.validateSplitAwareOwnership(range, null, key);
        }
    }

    fn readResolvedRowOutcome(self: *ApplyStore, store: *docstore.DocStore, group_id: u64, entry: replication_apply.DecodedCommittedEntry) !RowProjectionOutcome {
        var buf: [176]u8 = undefined;
        const key = try resolvedRowOutcomeKey(&buf, group_id, entry.index);
        const value = store.get(self.alloc, key) catch |err| switch (err) {
            error.NotFound => return error.ConflictingDataApplyBatch,
            else => return err,
        };
        defer self.alloc.free(value);
        if (!try persistedEntryIdentityMatches(store, self.alloc, group_id, 0, entry))
            return error.ConflictingDataApplyBatch;
        return RowProjectionOutcome.decode(value);
    }

    fn resolvedRowOutcomeKey(buf: []u8, group_id: u64, index: u64) ![]u8 {
        const prefix = try resolvedRowOutcomePrefix(buf[0 .. buf.len - 8], group_id);
        const suffix: *[8]u8 = @ptrCast(buf[prefix.len .. prefix.len + 8]);
        std.mem.writeInt(u64, suffix, index, .big);
        return buf[0 .. prefix.len + 8];
    }

    fn resolvedRowOutcomePrefix(buf: []u8, group_id: u64) ![]const u8 {
        return std.fmt.bufPrint(buf, "\x00\x00__metadata__:native_row_projection:{d}:", .{group_id});
    }

    fn writeBatch(self: *ApplyStore, group_id: u64, commit_index: u64, entries_bytes: []const u8) !void {
        try self.writeBatchWithRowOutcome(group_id, commit_index, entries_bytes, null, null);
    }

    fn writeBatchWithRowOutcome(self: *ApplyStore, group_id: u64, commit_index: u64, entries_bytes: []const u8, row_outcome: ?RowProjectionOutcome, receipt: ?FreshRaftReceipt) !void {
        const io = self.runtimeIo();
        const shard = self.batchShard(group_id);
        shard.mutex.lockUncancelable(io);
        defer shard.mutex.unlock(io);
        // This callback runs on the Raft progress owner. Keep the committed
        // entry queued while the generation publisher finishes outside Raft.
        self.requireTransitionReadyLocked(shard, group_id) catch |err| switch (err) {
            error.SplitSourceProjectionNotReady => return error.RaftApplyWriterUnavailable,
            else => return err,
        };
        self.writeBatchLocked(shard, group_id, commit_index, entries_bytes, row_outcome, receipt) catch |err| {
            if (!builtin.is_test and err == error.ConflictingDataApplyBatch) {
                self.logConflictingBatch(shard, group_id, commit_index, entries_bytes);
            }
            return err;
        };
    }

    fn logConflictingBatch(self: *ApplyStore, shard: *BatchShard, group_id: u64, commit_index: u64, bytes: []const u8) void {
        std.log.err("data apply conflict group_id={d} incoming_commit={d} persisted_commit={d}", .{
            group_id, commit_index, if (shard.batches.get(group_id)) |batch| batch.commit_index else 0,
        });
        self.logBatchIdentities(group_id, "incoming", bytes);
        const group_store = (self.groupStoreLocked(shard, group_id, false) catch return) orelse return;
        var key_buf: [128]u8 = undefined;
        const key = keyForGroup(&key_buf, group_id) catch return;
        const persisted = group_store.store.get(self.alloc, key) catch return;
        defer self.alloc.free(persisted);
        if (persisted.len >= 8) self.logBatchIdentities(group_id, "persisted", persisted[8..]);
    }

    fn logBatchIdentities(self: *ApplyStore, group_id: u64, source: []const u8, bytes: []const u8) void {
        const entries = replication_apply.decodeCommittedEntries(self.alloc, bytes) catch return;
        defer self.alloc.free(entries);
        for (entries, 0..) |entry, i| {
            // Bound fatal diagnostics without logging document payloads.
            if (i >= 8 and i + 1 != entries.len) continue;
            std.log.err("data apply conflict identity group_id={d} source={s} index={d} term={d} type={s} bytes={d} digest={x}", .{
                group_id, source, entry.index, entry.term, @tagName(entry.entry_type), entry.data.len, std.hash.Wyhash.hash(0, entry.data),
            });
        }
    }

    fn writeBatchLocked(
        self: *ApplyStore,
        shard: *BatchShard,
        group_id: u64,
        commit_index: u64,
        entries_bytes: []const u8,
        row_outcome: ?RowProjectionOutcome,
        receipt: ?FreshRaftReceipt,
    ) !void {
        const decoded_entries = replication_apply.decodeCommittedEntries(self.alloc, entries_bytes) catch |err| switch (err) {
            error.InvalidCommittedEntriesEncoding => return error.ConflictingDataApplyBatch,
            else => return err,
        };
        defer self.alloc.free(decoded_entries);
        if (decoded_entries.len == 0 or
            !entriesAreContiguous(decoded_entries) or
            decoded_entries[decoded_entries.len - 1].index != commit_index)
        {
            return error.ConflictingDataApplyBatch;
        }

        // Own the entire Ready, including all prefixes. Retirement during
        // I/O must not close and reopen this group between durable writes.
        try shard.reservePreparation(self.alloc);
        shard.generation_preparations.putAssumeCapacity(group_id, .append);
        defer self.finishGenerationPreparationLocked(shard, group_id);

        if (!self.read_only and !shard.stores.contains(group_id))
            _ = try self.acquireGroupStoreLocked(shard, group_id, true, true);
        self.trimOrderedStoreLocked(shard, group_id);

        // A freeze certifies the durable projection through its predecessor.
        // Followers can receive that predecessor in the same Ready, including
        // an acknowledgement or the last split delta. Persist each preceding
        // prefix under this same group reservation. Its entry identities also make
        // replay after a crash between the writes idempotent.
        var start: usize = 0;
        if (row_outcome == null and receipt == null) {
            for (decoded_entries, 0..) |entry, i| {
                const ordered = @import("../statement_entry.zig");
                if (i == start) continue;
                const after_control = decoded_entries[i - 1].entry_type == .normal and ordered.sourceControl(decoded_entries[i - 1].data);
                if (!after_control and (entry.entry_type != .normal or (ordered.sealAction(entry.data) != .freeze and !ordered.sourceControl(entry.data)))) continue;
                const part = decoded_entries[start..i];
                const encoded = try replication_apply.encodeCommittedEntries(self.alloc, part);
                defer self.alloc.free(encoded);
                try self.persistDecodedLocked(shard, group_id, part[part.len - 1].index, encoded, part, null, null);
                start = i;
            }
        }
        if (start == 0) return self.persistDecodedLocked(shard, group_id, commit_index, entries_bytes, decoded_entries, row_outcome, receipt);
        const suffix = decoded_entries[start..];
        const encoded = try replication_apply.encodeCommittedEntries(self.alloc, suffix);
        defer self.alloc.free(encoded);
        return self.persistDecodedLocked(shard, group_id, commit_index, encoded, suffix, null, null);
    }

    fn persistDecodedLocked(
        self: *ApplyStore,
        shard: *BatchShard,
        group_id: u64,
        commit_index: u64,
        entries_bytes: []const u8,
        decoded_entries: []const replication_apply.DecodedCommittedEntry,
        row_outcome: ?RowProjectionOutcome,
        receipt: ?FreshRaftReceipt,
    ) !void {
        const existing_batch = try self.ensureLoaded(shard, group_id);
        if (existing_batch) |existing| {
            // The durable state can be ahead when another state machine's applied watermark lags.
            if (commit_index <= existing.commit_index) {
                try self.verifyPersistedBatch(group_id, commit_index, entries_bytes, decoded_entries);
                if (row_outcome) |expected| {
                    const group_store = (try self.readableGroupStoreLocked(shard, group_id)) orelse return error.ConflictingDataApplyBatch;
                    const recorded = try self.readResolvedRowOutcome(&group_store.store, group_id, decoded_entries[0]);
                    if (!std.mem.eql(u8, expected.encoded(), recorded.encoded()))
                        return error.ConflictingDataApplyBatch;
                    if (receipt) |fresh| {
                        const key = return_receipts.raftKeyFor(fresh.id);
                        var buffer: [return_receipts.max_record_len]u8 = undefined;
                        const persisted = try group_store.store.get(self.alloc, &key);
                        defer self.alloc.free(persisted);
                        if (!std.mem.eql(u8, persisted, fresh.record.encode(&buffer))) return error.ConflictingDataApplyBatch;
                    }
                }
                return;
            }
        } else {
            // Reserve before the durable write so cache publication cannot fail
            // after storage has advanced.
            try shard.reserveSummary(self.alloc);
        }
        if (row_outcome != null) {
            const predecessor = if (existing_batch) |batch| batch.last_entry_index else 0;
            if (decoded_entries.len != 1 or commit_index - 1 != predecessor) return error.InvalidResolvedRowProjection;
        }
        const group_store = try self.writableGroupStoreLocked(shard, group_id);
        const identity_coverage_start = try ensureEntryIdentityCoverageStart(
            &group_store.store,
            self.alloc,
            group_id,
            if (existing_batch) |existing| existing.last_entry_index else 0,
        );
        if (existing_batch) |existing| {
            // The effects for this prefix are already durable. Verify their
            // exact Raft identities before accepting and applying the suffix;
            // filtering first would silently bless a conflicting recovery
            // window and move the durable watermark beyond it.
            for (decoded_entries) |entry| {
                if (entry.index > existing.last_entry_index) break;
                if (!try persistedEntryIdentityMatches(
                    &group_store.store,
                    self.alloc,
                    group_id,
                    identity_coverage_start,
                    entry,
                )) return error.ConflictingDataApplyBatch;
            }
        }
        // A failed sibling state machine can leave this store ahead of Raft's
        // shared applied watermark. Raft then legitimately presents an
        // overlapping committed prefix. Apply effects only for entries newer
        // than this store's own durable watermark.
        const trace = trace_projection;
        const describe_start: u64 = if (trace) platform.time.monotonicNs() else 0;
        var describe_end = describe_start;
        var effects_start = describe_start;
        var effects_end = describe_start;
        var persist_end = describe_start;
        defer if (trace and persist_end > describe_start) {
            const end = platform.time.monotonicNs();
            if (end -| describe_start >= 100 * std.time.ns_per_ms)
                std.log.warn("ordered_projection_phases group={d} index={d} bytes={d} describe_ns={d} stage_ns={d} effects_ns={d} persist_ns={d} release_ns={d}", .{
                    group_id,                     commit_index,               entries_bytes.len,  describe_end -| describe_start, effects_start -| describe_end,
                    effects_end -| effects_start, persist_end -| effects_end, end -| persist_end,
                });
        };
        const metadata = try describeDecodedEntries(
            .{ .store = &group_store.store, .group = group_id },
            self.alloc,
            decoded_entries,
            if (existing_batch) |existing| existing.last_entry_index else 0,
            self.native_source_delegate,
            row_outcome,
        );
        defer freeEntryMetadata(self.alloc, metadata);
        if (trace) describe_end = platform.time.monotonicNs();
        var writes = std.ArrayListUnmanaged(docstore.OwnedKVPair).empty;
        defer shard_state_store.freeOwnedWrites(self.alloc, &writes);
        var deletes = std.ArrayListUnmanaged([]u8).empty;
        defer {
            for (deletes.items) |key_to_delete| self.alloc.free(key_to_delete);
            deletes.deinit(self.alloc);
        }
        var key_buf: [128]u8 = undefined;
        const key = try keyForGroup(&key_buf, group_id);
        {
            const owned_key = try self.alloc.dupe(u8, key);
            errdefer self.alloc.free(owned_key);
            const value = try self.alloc.alloc(u8, @sizeOf(u64) + entries_bytes.len);
            errdefer self.alloc.free(value);
            std.mem.writeInt(u64, value[0..8], commit_index, .little);
            @memcpy(value[8..], entries_bytes);
            try writes.append(self.alloc, .{ .key = owned_key, .value = value });
        }

        for (metadata.normal_entries) |entry| {
            var normal_key_buf: [160]u8 = undefined;
            const normal_key = try normalEntryKeyForGroup(&normal_key_buf, group_id, entry.index);
            const owned_key = try self.alloc.dupe(u8, normal_key);
            errdefer self.alloc.free(owned_key);
            const owned_value = try self.alloc.dupe(u8, entry.data);
            errdefer self.alloc.free(owned_value);
            try writes.append(self.alloc, .{ .key = owned_key, .value = owned_value });
        }
        for (metadata.entry_identities) |entry| {
            var identity_key_buf: [176]u8 = undefined;
            const identity_key = try entryIdentityKeyForGroup(&identity_key_buf, group_id, entry.index);
            const owned_key = try self.alloc.dupe(u8, identity_key);
            errdefer self.alloc.free(owned_key);
            const owned_value = try self.alloc.alloc(u8, @sizeOf(u64) + 1 + entry.data.len);
            errdefer self.alloc.free(owned_value);
            std.mem.writeInt(u64, owned_value[0..8], entry.term, .little);
            owned_value[8] = @backingInt(entry.entry_type);
            @memcpy(owned_value[9..], entry.data);
            try writes.append(self.alloc, .{ .key = owned_key, .value = owned_value });
        }
        if (row_outcome) |outcome| {
            var outcome_buf: [176]u8 = undefined;
            const outcome_key = try self.alloc.dupe(u8, try resolvedRowOutcomeKey(&outcome_buf, group_id, commit_index));
            errdefer self.alloc.free(outcome_key);
            const outcome_value = try self.alloc.dupe(u8, outcome.encoded());
            errdefer self.alloc.free(outcome_value);
            try writes.append(self.alloc, .{ .key = outcome_key, .value = outcome_value });
        }
        if (receipt) |fresh| try self.appendFreshRaftReceipt(&group_store.store, fresh, &writes);
        try appendWorkAssignment(&group_store.store, self.alloc, group_id, if (existing_batch) |batch| batch.last_entry_index else 0, decoded_entries, &writes);
        if (metadata.drain) |digest|
            try shard_state_store.stageOrderedStatementDrain(&group_store.store, self.alloc, group_id, digest, &writes);
        if (metadata.install != null and metadata.install.?.replacement != null) {
            try shard_state_store.appendStatementSuccessor(&group_store.store, self.alloc, &metadata.install.?, &writes, &deletes);
        } else {
            if (metadata.install) |*install|
                try shard_state_store.stageOrderedStatementRoute(&group_store.store, self.alloc, group_id, &install.record, &writes);
            if (metadata.statement_effect) |effect|
                try shard_state_store.stageStatementHead(self.alloc, group_id, effect, metadata.statement_seal, &writes);
        }
        // Retire the projection proof atomically with the raw position.
        // Split handoff must reconcile against the matching native head.
        if (metadata.invalidate_projection) {
            var arena = std.heap.ArenaAllocator.init(self.alloc);
            defer arena.deinit();
            if (try shard_state_store.currentSplitState(&group_store.store, arena.allocator(), group_id) != null)
                return error.TopologyChanged;
            try deletes.ensureUnusedCapacity(self.alloc, 1);
            deletes.appendAssumeCapacity(try projectionRootIncarnationKeyAlloc(self.alloc, group_id));
        }
        if (trace) effects_start = platform.time.monotonicNs();
        try shard_state_store.appendOperationEffects(&group_store.store, self.alloc, group_id, metadata.operations, &writes, &deletes);
        if (trace) effects_end = platform.time.monotonicNs();
        // Pin the store, not its cache stripe, during durable I/O. Other
        // groups can rehash both maps, so only retain the heap-owned store.
        {
            const io = self.runtimeIo();
            shard.mutex.unlock(io);
            defer shard.mutex.lockUncancelable(io);
            if (builtin.is_test) if (self.test_park_projection) |park| {
                if (park.group == group_id and !park.cold_open) {
                    park.started.store(true, .release);
                    while (!park.release.load(.acquire)) platform.time.yieldBriefly();
                }
            };
            // Exercise the actual unlocked I/O boundary, with the group
            // and all cache reservations held, in fault-injection builds.
            // Use the validated participant decision that invalidates the
            // projection proof. The wire envelope may be encoded or batched.
            if (statement_test_faults and metadata.invalidate_projection and
                @import("antfly_platform").env.getenvBool("ANTFLY_TEST_PARK_ORDERED_PROJECTION") and
                !parked_projection.swap(true, .acq_rel))
            {
                std.log.warn("ordered projection parked group={d} index={d}", .{ group_id, commit_index });
                platform.time.sleepNs(10 * std.time.ns_per_s);
                std.log.warn("ordered projection resumed group={d} index={d}", .{ group_id, commit_index });
            }
            try shard_state_store.putOrderedBatch(&group_store.store, self.alloc, writes.items, deletes.items);
            if (trace) persist_end = platform.time.monotonicNs();
            // This page is independent of the already committed apply batch.
            // Any failure abandons the hint until a later accepted checkpoint.
            group_store.drainReplayPage(group_id) catch |err|
                std.log.warn("raft replay history cleanup deferred group_id={d} error={s}", .{ group_id, @errorName(err) });
        }

        const summary = AppliedDataBatch{
            .commit_index = commit_index,
            .entry_count = metadata.entry_count,
            .normal_entry_count = metadata.normal_entry_count,
            .admin_entry_count = metadata.admin_entry_count,
            .last_entry_term = metadata.last_entry_term,
            .last_entry_index = metadata.last_entry_index,
        };
        if (shard.batches.getPtr(group_id)) |existing| {
            existing.* = summary;
            return;
        }
        shard.batches.putAssumeCapacity(group_id, summary);
    }

    fn appendFreshRaftReceipt(self: *ApplyStore, store: *docstore.DocStore, fresh: FreshRaftReceipt, writes: *std.ArrayListUnmanaged(docstore.OwnedKVPair)) !void {
        const key = return_receipts.raftKeyFor(fresh.id);
        var buffer: [return_receipts.max_record_len]u8 = undefined;
        const value = fresh.record.encode(&buffer);
        {
            var txn = try store.beginReadTxn();
            defer txn.abort();
            const manifest = try return_receipts.Manifest.decode(try txn.get(return_receipts.manifest_key));
            if (manifest.native_floor == null) return error.WrongHandoffApplication;
            _ = try return_receipts.decodeRaftRecord(&key, value, manifest.cut, fresh.record.index);
            for ([_][]const u8{ &return_receipts.keyFor(fresh.id), &key }) |existing| {
                if (txn.get(existing)) |_| {
                    return error.ReturnRequestAlreadyApplied;
                } else |err| {
                    if (err != error.NotFound) return err;
                }
            }
        }
        const owned_key = try self.alloc.dupe(u8, &key);
        errdefer self.alloc.free(owned_key);
        const owned_value = try self.alloc.dupe(u8, value);
        errdefer self.alloc.free(owned_value);
        try writes.append(self.alloc, .{ .key = owned_key, .value = owned_value });
    }

    fn verifyPersistedBatch(
        self: *ApplyStore,
        group_id: u64,
        commit_index: u64,
        entries_bytes: []const u8,
        replay_entries: []const replication_apply.DecodedCommittedEntry,
    ) !void {
        const shard = self.batchShard(group_id);
        const group_store = (try self.groupStoreLocked(shard, group_id, false)) orelse return error.InvalidDataApplyBatch;
        var key_buf: [128]u8 = undefined;
        const key = try keyForGroup(&key_buf, group_id);
        const encoded = group_store.store.get(self.alloc, key) catch |err| switch (err) {
            error.NotFound => return error.InvalidDataApplyBatch,
            else => return err,
        };
        defer self.alloc.free(encoded);
        if (encoded.len < @sizeOf(u64)) return error.InvalidDataApplyBatch;
        const persisted_commit_index = std.mem.readInt(u64, encoded[0..8], .little);
        if (persisted_commit_index < commit_index) {
            return error.ConflictingDataApplyBatch;
        }
        const coverage_start = try ensureEntryIdentityCoverageStart(
            &group_store.store,
            self.alloc,
            group_id,
            persisted_commit_index,
        );
        const persisted_bytes = encoded[8..];
        if (persisted_commit_index == commit_index and std.mem.eql(u8, persisted_bytes, entries_bytes)) return;

        const persisted_entries = replication_apply.decodeCommittedEntries(self.alloc, persisted_bytes) catch |err| switch (err) {
            error.InvalidCommittedEntriesEncoding => return error.ConflictingDataApplyBatch,
            else => return err,
        };
        defer self.alloc.free(persisted_entries);
        if (persisted_entries.len > 0 and
            (!entriesAreContiguous(persisted_entries) or
                persisted_entries[persisted_entries.len - 1].index != persisted_commit_index))
        {
            return error.ConflictingDataApplyBatch;
        }

        var persisted_pos: usize = 0;
        for (replay_entries) |replay| {
            while (persisted_pos < persisted_entries.len and persisted_entries[persisted_pos].index < replay.index) {
                persisted_pos += 1;
            }
            if (persisted_pos < persisted_entries.len and persisted_entries[persisted_pos].index == replay.index) {
                if (!committedEntriesEqual(persisted_entries[persisted_pos], replay)) return error.ConflictingDataApplyBatch;
                continue;
            }
            if (!try persistedEntryIdentityMatches(&group_store.store, self.alloc, group_id, coverage_start, replay)) {
                return error.ConflictingDataApplyBatch;
            }
        }
    }

    fn persistedEntryIdentityMatches(
        store: *docstore.DocStore,
        alloc: std.mem.Allocator,
        group_id: u64,
        coverage_start: u64,
        replay: replication_apply.DecodedCommittedEntry,
    ) !bool {
        var identity_key_buf: [176]u8 = undefined;
        const identity_key = try entryIdentityKeyForGroup(&identity_key_buf, group_id, replay.index);
        const identity = store.get(alloc, identity_key) catch |err| switch (err) {
            error.NotFound => {
                if (replay.index >= coverage_start) return false;
                if (replay.entry_type == .normal) {
                    const data_match = try persistedNormalEntryDataMatch(store, alloc, group_id, replay);
                    if (data_match == .match) return true;
                    if (data_match == .mismatch) return false;
                }
                return true;
            },
            else => return err,
        };
        defer alloc.free(identity);
        const header_len = @sizeOf(u64) + 1;
        if (identity.len < header_len or
            std.mem.readInt(u64, identity[0..8], .little) != replay.term or
            identity[8] != @backingInt(replay.entry_type))
        {
            return false;
        }
        if (replay.entry_type != .normal or identity.len > header_len) {
            return std.mem.eql(u8, identity[header_len..], replay.data);
        }
        return try persistedNormalEntryDataMatch(store, alloc, group_id, replay) == .match;
    }

    const PersistedNormalEntryDataMatch = enum { match, mismatch, missing };

    fn persistedNormalEntryDataMatch(
        store: *docstore.DocStore,
        alloc: std.mem.Allocator,
        group_id: u64,
        replay: replication_apply.DecodedCommittedEntry,
    ) !PersistedNormalEntryDataMatch {
        if (replay.entry_type != .normal) return .mismatch;
        var normal_key_buf: [160]u8 = undefined;
        const normal_key = try normalEntryKeyForGroup(&normal_key_buf, group_id, replay.index);
        const normal_data = store.get(alloc, normal_key) catch |err| switch (err) {
            error.NotFound => return .missing,
            else => return err,
        };
        defer alloc.free(normal_data);
        return if (std.mem.eql(u8, normal_data, replay.data)) .match else .mismatch;
    }

    fn entriesAreContiguous(entries: []const replication_apply.DecodedCommittedEntry) bool {
        if (entries.len == 0) return true;
        for (entries[1..], 1..) |entry, i| {
            const previous_index = entries[i - 1].index;
            if (entry.index <= previous_index or entry.index - previous_index != 1) return false;
        }
        return true;
    }

    fn committedEntriesEqual(
        left: replication_apply.DecodedCommittedEntry,
        right: replication_apply.DecodedCommittedEntry,
    ) bool {
        return left.term == right.term and
            left.index == right.index and
            left.entry_type == right.entry_type and
            std.mem.eql(u8, left.data, right.data);
    }

    fn batchShard(self: *ApplyStore, group_id: u64) *BatchShard {
        return &self.batch_shards[@as(usize, @intCast(group_id % batch_shard_count))];
    }

    fn ensureLoaded(self: *ApplyStore, shard: *BatchShard, group_id: u64) !?*OwnedBatch {
        if (shard.batches.getPtr(group_id)) |batch| return batch;

        const group_store = (try self.groupStoreLocked(shard, group_id, false)) orelse return null;
        var key_buf: [128]u8 = undefined;
        const key = try keyForGroup(&key_buf, group_id);
        const encoded = group_store.store.get(self.alloc, key) catch |err| switch (err) {
            error.NotFound => return null,
            else => return err,
        };
        defer self.alloc.free(encoded);
        if (encoded.len < @sizeOf(u64)) return error.InvalidDataApplyBatch;

        const commit_index = std.mem.readInt(u64, encoded[0..8], .little);
        var summary = try summarizeEntries(self.alloc, encoded[8..]);
        summary.commit_index = commit_index;
        if (summary.last_entry_index == 0 and commit_index > 0) {
            summary.last_entry_index = commit_index;
            if (self.managed_keys != null) {
                var cut_key: [128]u8 = undefined;
                const cut = group_store.store.get(self.alloc, try cohortProjectionCutKey(&cut_key, group_id)) catch |err| switch (err) {
                    error.NotFound => null,
                    else => return err,
                };
                if (cut) |position| {
                    defer self.alloc.free(position);
                    if (position.len != 16 or std.mem.readInt(u64, position[0..8], .little) != commit_index)
                        return error.InvalidManagedApplyIdentity;
                    summary.last_entry_term = std.mem.readInt(u64, position[8..16], .little);
                    if (summary.last_entry_term == 0) return error.InvalidManagedApplyIdentity;
                }
            }
        }
        try shard.reserveSummary(self.alloc);
        shard.batches.putAssumeCapacity(group_id, summary);
        return shard.batches.getPtr(group_id);
    }

    fn summarizeEntries(alloc: std.mem.Allocator, entries_bytes: []const u8) !AppliedDataBatch {
        const decoded = try replication_apply.decodeCommittedEntries(alloc, entries_bytes);
        defer alloc.free(decoded);
        var normal_entry_count: usize = 0;
        var admin_entry_count: usize = 0;
        for (decoded) |entry| switch (entry.entry_type) {
            .normal => normal_entry_count += 1,
            .conf_change, .conf_change_v2 => admin_entry_count += 1,
        };
        return .{
            .commit_index = 0,
            .entry_count = decoded.len,
            .normal_entry_count = normal_entry_count,
            .admin_entry_count = admin_entry_count,
            .last_entry_term = if (decoded.len > 0) decoded[decoded.len - 1].term else 0,
            .last_entry_index = if (decoded.len > 0) decoded[decoded.len - 1].index else 0,
        };
    }

    const statement_control = @import("../statement_route.zig");

    fn cohortProjectionCutKey(buf: []u8, group_id: u64) ![]const u8 {
        return std.fmt.bufPrint(buf, "\x00\x00__metadata__:data_raft_cohort_cut:{d}", .{group_id});
    }

    const EntryMetadata = struct {
        drain: ?[32]u8 = null,
        install: ?statement_control.Installation,
        invalidate_projection: bool = false,
        statement_seal: ?@import("antfly_local_sources").storage_db_apply_receipts.visibility.SourceSeal = null,
        statement_effect: ?@import("antfly_local_sources").storage_db_apply_receipts.OrderedApplyReceipt = null,
        entry_count: usize,
        normal_entry_count: usize,
        admin_entry_count: usize,
        last_entry_term: u64,
        last_entry_index: u64,
        normal_entries: []AppliedNormalEntry,
        entry_identities: []AppliedEntryIdentity,
        operations: []DataOperation,
    };

    const AppliedEntryIdentity = struct {
        term: u64,
        index: u64,
        entry_type: replication_apply.EntryKind,
        data: []const u8,
    };

    const DataOperation = shard_state_store.DataOperation;

    fn freeDataOperation(alloc: std.mem.Allocator, operation: DataOperation) void {
        switch (operation) {
            .put => |put| {
                alloc.free(put.key);
                alloc.free(put.value);
            },
            .delete => |key| alloc.free(key),
            .set_range => |range| {
                alloc.free(range.start);
                alloc.free(range.end);
            },
            .prepare_split, .start_split, .finalize_split, .rollback_split => |transition| {
                alloc.free(transition.split_key);
                if (transition.initial_range) |range| range_state.freeRange(alloc, range);
            },
            .merge_receiver_checkpoint => |checkpoint| checkpoint.deinit(alloc),
            .merge_page_fence => |payload| alloc.free(payload),
            .acknowledge_split, .merge_source_transition, .merge_copy_fence, .set_raft_batch_protocol, .require_source_pin_protocol, .require_raft_batch_protocol, .require_batch_protocol, .topology_guard, .topology_end, .flush_split_delta => {},
        }
    }

    fn freeDataOperations(alloc: std.mem.Allocator, operations: []DataOperation) void {
        for (operations) |operation| freeDataOperation(alloc, operation);
        alloc.free(operations);
    }

    fn freeEntryMetadata(alloc: std.mem.Allocator, metadata: EntryMetadata) void {
        if (metadata.install) |*install| install.deinit();
        for (metadata.normal_entries) |entry| alloc.free(entry.data);
        alloc.free(metadata.normal_entries);
        alloc.free(metadata.entry_identities);
        freeDataOperations(alloc, metadata.operations);
    }

    fn describeEntries(alloc: std.mem.Allocator, entries_bytes: []const u8, after_index: u64) !EntryMetadata {
        const decoded = try replication_apply.decodeCommittedEntries(alloc, entries_bytes);
        defer alloc.free(decoded);
        return try describeDecodedEntries(null, alloc, decoded, after_index, false, null);
    }

    const StatementPrefix = struct {
        store: *docstore.DocStore,
        group: u64,
    };

    fn describeDecodedEntries(
        prefix: ?StatementPrefix,
        alloc: std.mem.Allocator,
        decoded: []const replication_apply.DecodedCommittedEntry,
        after_index: u64,
        native_source_delegate: bool,
        row_outcome: ?RowProjectionOutcome,
    ) !EntryMetadata {
        var normal_entry_count: usize = 0;
        var admin_entry_count: usize = 0;
        var normal_entries = std.ArrayListUnmanaged(AppliedNormalEntry).empty;
        var entry_identities = std.ArrayListUnmanaged(AppliedEntryIdentity).empty;
        var drain: ?[32]u8 = null;
        var installation: ?statement_control.Installation = null;
        var invalidate_projection = false;
        var statement_seal: ?@import("antfly_local_sources").storage_db_apply_receipts.visibility.SourceSeal = null;
        var statement_effect: ?@import("antfly_local_sources").storage_db_apply_receipts.OrderedApplyReceipt = null;
        errdefer if (installation) |*install| install.deinit();
        var checked_legacy_prefix = false;
        var existing_route: ?std.json.Parsed(statement_control.Record) = null;
        defer if (existing_route) |*route| route.deinit();
        var operations = std.ArrayListUnmanaged(DataOperation).empty;
        errdefer {
            for (normal_entries.items) |entry| alloc.free(entry.data);
            normal_entries.deinit(alloc);
        }
        errdefer {
            entry_identities.deinit(alloc);
        }
        errdefer {
            for (operations.items) |op| freeDataOperation(alloc, op);
            operations.deinit(alloc);
        }
        for (decoded) |entry| {
            if (entry.index > after_index) {
                try entry_identities.append(alloc, .{
                    .term = entry.term,
                    .index = entry.index,
                    .entry_type = entry.entry_type,
                    .data = if (entry.entry_type == .normal) &.{} else entry.data,
                });
            }
            switch (entry.entry_type) {
                .normal => {
                    normal_entry_count += 1;
                    if (entry.index <= after_index) continue;
                    {
                        const data = try alloc.dupe(u8, entry.data);
                        errdefer alloc.free(data);
                        try normal_entries.append(alloc, .{ .index = entry.index, .data = data });
                    }
                    if (statement_control.isDrain(entry.data)) {
                        try operations.append(alloc, .{ .require_batch_protocol = @import("../../common/data_raft_protocol.zig").statement_version });
                        if (!native_source_delegate) return error.StorageKernelOwnerUnavailable;
                        const owner = prefix orelse return error.MissingTimelineBaseline;
                        const control = try statement_control.decodeDrain(alloc, owner.group, entry.data);
                        if (installation != null or existing_route != null or row_outcome != null) return error.InvalidTimelinePosition;
                        if (drain) |previous| if (!std.meta.eql(previous, control.logical)) return error.InvalidTimelineOwner;
                        drain = control.logical;
                        continue;
                    }
                    if (statement_control.changesRoute(entry.data)) {
                        // A handoff is a hard boundary, including during leader
                        // catch-up. Its predecessor must already be durable.
                        if (!statement_control.isInstall(entry.data) and decoded.len != 1) return error.InvalidTimelinePosition;
                        try operations.append(alloc, .{ .require_batch_protocol = @import("../../common/data_raft_protocol.zig").statement_version });
                        if (!native_source_delegate) return error.StorageKernelOwnerUnavailable;
                        if (row_outcome != null) return error.InvalidResolvedRowProjection;
                        const owner = prefix orelse return error.MissingTimelineBaseline;
                        if (installation != null or existing_route != null) return error.InvalidTimelinePosition;
                        installation = try statement_control.decodeInstall(alloc, owner.group, .{ .term = entry.term, .index = entry.index }, entry.data);
                        if (installation.?.replacement) |cut| {
                            // A former split can leave physical rows behind.
                            // Require native reconciliation even for an empty
                            // donor before treating the enlarged image as raw.
                            if (cut.plan.kind == .merge and cut.plan.destination == owner.group) invalidate_projection = true;
                        } else {
                            // Raft seals CREATE at the exact install slot. A mounted
                            // voter must already hold its ordered work-prefix seal.
                            const selected = for (installation.?.intent.ranges) |range| {
                                if (range.group == owner.group) break range;
                            } else return error.InvalidTimelineOwner;
                            if (selected.quepaxa == null) {
                                if (drain != null) return error.InvalidTimelinePosition;
                                drain = installation.?.record.logical_digest;
                            }
                        }
                        statement_effect = installation.?.record.installed;
                        continue;
                    }
                    if (@import("../statement_entry.zig").looksLikeEntry(entry.data)) {
                        if (!native_source_delegate) return error.StorageKernelOwnerUnavailable;
                        if (row_outcome != null) return error.InvalidResolvedRowProjection;
                        const owner = prefix orelse return error.MissingTimelineBaseline;
                        // A single Ready can include installation and its
                        // first rows. Only earlier entries in this fold count.
                        if (installation == null and existing_route == null) {
                            var txn = try owner.store.beginReadTxn();
                            defer txn.abort();
                            existing_route = try shard_state_store.statementRouteTxn(&txn, alloc, owner.group) orelse return error.MissingTimelineBaseline;
                            const head = try shard_state_store.statementHeadTxn(&txn, owner.group);
                            statement_effect = head.position;
                            statement_seal = head.seal;
                        }
                        const record = if (installation) |*installed| &installed.record else &existing_route.?.value;
                        const target = try record.forEntry(owner.group, .{ .term = entry.term, .index = entry.index });
                        var stamped = try @import("../statement_entry.zig").decode(alloc, target, entry.data);
                        defer stamped.deinit(alloc);
                        if (shard_work.Claim.isStatement(entry.data))
                            try operations.append(alloc, .{ .require_batch_protocol = @import("../../common/data_raft_protocol.zig").statement_version });
                        if (stamped.source) |step| {
                            if (!std.meta.eql(step.prior, record.logical_digest)) return error.InvalidTimelineOwner;
                            if (operations.items.len != 0 or invalidate_projection) return error.SplitSourceProjectionNotReady;
                            try shard_state_store.appendStatementSourceOperations(owner.store, alloc, owner.group, step, record.bounds, stamped.seal != null, &operations);
                        }
                        if (stamped.seal) |cmd| {
                            if (!std.meta.eql(cmd.prior_cut, record.logical_digest) or !std.meta.eql(cmd.seal.bounds, record.bounds))
                                return error.InvalidTimelineOwner;
                            if (!std.meta.eql(cmd.predecessor, statement_effect orelse return error.MissingTimelineBaseline) or
                                cmd.predecessor.term > entry.term or cmd.predecessor.index >= entry.index) return error.InvalidTimelinePosition;
                            switch (cmd.action) {
                                .freeze => {
                                    if (statement_seal) |held| {
                                        if (!cmd.seal.finishesDrain(held)) return error.TimelineSealed;
                                    }
                                    if (cmd.split) |split| {
                                        if (invalidate_projection or operations.items.len != 0) return error.SplitSourceProjectionNotReady;
                                        var txn = try owner.store.beginReadTxn();
                                        defer txn.abort();
                                        const expected = try shard_state_store.splitSealTxn(&txn, alloc, owner.group, .{
                                            .plan = cmd.seal.plan,
                                            .prior_cut = cmd.prior_cut,
                                            .predecessor = cmd.predecessor,
                                            .ack = .{ .transition_id = split.transition_id, .attempt_epoch = split.attempt_epoch, .destination_group_id = split.destination_group_id, .delta_sequence = split.delta_sequence },
                                            .destination_bounds = split.destination_bounds,
                                        });
                                        if (!std.meta.eql(expected, cmd.seal)) return error.InvalidTimelineOwner;
                                    } else if (try shard_state_store.currentSplitState(owner.store, alloc, owner.group)) |active| {
                                        defer shard_state_store.freeSplitState(alloc, active);
                                        return error.ConflictingSplitTransition;
                                    }
                                    statement_seal = cmd.seal;
                                },
                                .release => {
                                    if (!std.meta.eql(statement_seal orelse return error.InvalidTimelineOwner, cmd.seal))
                                        return error.InvalidTimelineOwner;
                                    statement_seal = null;
                                },
                            }
                        } else if (statement_seal) |held| {
                            if (held.drain == null or !stamped.permits_history_drain) return error.TimelineSealed;
                        }
                        if (stamped.merge_copy) |copy| {
                            // Never project a hidden donor page as a user write.
                            // A stale command only advances the ordered cursor.
                            const current = try shard_state_store.checkStatementMergePrefix(owner.store, alloc, owner.group, record, copy, statement_effect orelse return error.MissingTimelineBaseline, .{ .term = entry.term, .index = entry.index });
                            invalidate_projection = invalidate_projection or current;
                        }
                        statement_effect = .{ .term = entry.term, .index = entry.index };
                        // COMMIT materializes intents in native storage. Even
                        // ABORT can leave a speculative literal put or delete
                        // that native apply rejected against an earlier vote.
                        invalidate_projection = invalidate_projection or stamped.participant_effect == .decision;
                        if (stamped.rows) |rows| {
                            if (rows.req.prepared_enrichments_json != null) {
                                // A conditional postimage is authoritative only
                                // after native apply. Rebuild this projection from
                                // that cut, just like a resolved participant.
                                invalidate_projection = true;
                                continue;
                            }
                            const start = operations.items.len;
                            try appendProjectedRows(alloc, rows.req, &operations);
                            if (operations.items.len > start) try operations.append(alloc, .{ .flush_split_delta = entry.index });
                        }
                        continue;
                    }
                    // Empty Raft election entries carry no effects. Once
                    // installed, no other command may bypass the timeline.
                    // Check the prefix once per batch, including a retry
                    // whose original install has already been projected.
                    if (entry.data.len != 0) {
                        if (installation != null or existing_route != null) return error.MissingTimelineStamp;
                        if (!checked_legacy_prefix and native_source_delegate) {
                            if (prefix) |owner| {
                                var txn = try owner.store.beginReadTxn();
                                defer txn.abort();
                                existing_route = try shard_state_store.statementRouteTxn(&txn, alloc, owner.group);
                                if (existing_route != null) return error.MissingTimelineStamp;
                            }
                            checked_legacy_prefix = true;
                        }
                    }
                    const request = if (row_outcome != null) try RaftRequest.decode(entry.data) else null;
                    const data = if (request) |identified| identified.admitted else entry.data;
                    try appendDataOperations(alloc, entry.index, data, &operations, native_source_delegate, row_outcome, request != null);
                },
                .conf_change, .conf_change_v2 => admin_entry_count += 1,
            }
        }
        const owned_normal_entries = try normal_entries.toOwnedSlice(alloc);
        errdefer {
            for (owned_normal_entries) |entry| alloc.free(entry.data);
            alloc.free(owned_normal_entries);
        }
        const owned_entry_identities = try entry_identities.toOwnedSlice(alloc);
        errdefer alloc.free(owned_entry_identities);
        const owned_operations = try operations.toOwnedSlice(alloc);
        errdefer freeDataOperations(alloc, owned_operations);
        const last = if (decoded.len == 0) null else decoded[decoded.len - 1];
        return .{
            .entry_count = decoded.len,
            .normal_entry_count = normal_entry_count,
            .admin_entry_count = admin_entry_count,
            .last_entry_term = if (last) |entry| entry.term else 0,
            .last_entry_index = if (last) |entry| entry.index else 0,
            .normal_entries = owned_normal_entries,
            .entry_identities = owned_entry_identities,
            .drain = drain,
            .install = installation,
            .invalidate_projection = invalidate_projection,
            .statement_seal = statement_seal,
            .statement_effect = statement_effect,
            .operations = owned_operations,
        };
    }

    fn workAssignmentKey(buf: []u8, group_id: u64) ![]const u8 {
        return std.fmt.bufPrint(buf, "\x00\x00__metadata__:quepaxa_shard_work:{d}", .{group_id});
    }

    fn loadWorkAssignment(store: *docstore.DocStore, alloc: std.mem.Allocator, key: []const u8) !?shard_work.Assignment {
        const value = store.get(alloc, key) catch |err| switch (err) {
            error.NotFound => return null,
            else => return err,
        };
        defer alloc.free(value);
        return try shard_work.Assignment.decode(value);
    }

    fn appendWorkAssignment(
        store: *docstore.DocStore,
        alloc: std.mem.Allocator,
        group_id: u64,
        applied: u64,
        entries: []const replication_apply.DecodedCommittedEntry,
        writes: *std.ArrayListUnmanaged(docstore.OwnedKVPair),
    ) !void {
        var key_buf: [128]u8 = undefined;
        var key: ?[]const u8 = null;
        var next: ?shard_work.Assignment = null;
        for (entries) |entry| {
            if (entry.index <= applied or entry.entry_type != .normal) continue;
            const claim = (try shard_work.Claim.entry(entry.data) orelse continue).claim;
            if (key == null) {
                key = try workAssignmentKey(&key_buf, group_id);
                next = try loadWorkAssignment(store, alloc, key.?);
            }
            const previous = if (next) |old| old.generation else 0;
            if (previous != claim.previous) continue;
            if (entry.index <= previous or entry.term == 0) return error.InvalidShardWorkClaim;
            next = .{ .claim = claim, .generation = entry.index, .configuration = entry.term };
        }
        const assignment = next orelse return;
        if (assignment.generation <= applied) return;
        const owned_key = try alloc.dupe(u8, key.?);
        errdefer alloc.free(owned_key);
        const owned_value = try alloc.dupe(u8, &assignment.encode());
        errdefer alloc.free(owned_value);
        try writes.append(alloc, .{ .key = owned_key, .value = owned_value });
    }

    fn keyForGroup(buf: []u8, group_id: u64) ![]const u8 {
        return try std.fmt.bufPrint(buf, "\x00\x00__metadata__:data_raft_apply:{d}", .{group_id});
    }

    fn projectionRootIncarnationKeyAlloc(alloc: std.mem.Allocator, group_id: u64) ![]u8 {
        return try std.fmt.allocPrint(alloc, "\x00\x00__metadata__:data_projection_root_incarnation:{d}", .{group_id});
    }

    fn batchIdentityEqual(left: AppliedDataBatch, right: AppliedDataBatch) bool {
        return left.commit_index == right.commit_index and
            left.last_entry_index == right.last_entry_index and
            left.last_entry_term == right.last_entry_term;
    }

    fn normalEntryPrefixForGroup(buf: []u8, group_id: u64) ![]const u8 {
        return try std.fmt.bufPrint(buf, "\x00\x00__metadata__:data_raft_normal:{d}:", .{group_id});
    }

    fn normalEntryKeyForGroup(buf: []u8, group_id: u64, index: u64) ![]const u8 {
        const prefix = try normalEntryPrefixForGroup(buf[0 .. buf.len - 8], group_id);
        const suffix: *[8]u8 = @ptrCast(buf[prefix.len .. prefix.len + 8]);
        std.mem.writeInt(u64, suffix, index, .big);
        return buf[0 .. prefix.len + 8];
    }

    fn entryIdentityPrefixForGroup(buf: []u8, group_id: u64) ![]const u8 {
        return try std.fmt.bufPrint(buf, "\x00\x00__metadata__:data_raft_entry_identity:{d}:", .{group_id});
    }

    fn entryIdentityKeyForGroup(buf: []u8, group_id: u64, index: u64) ![]const u8 {
        const prefix = try entryIdentityPrefixForGroup(buf[0 .. buf.len - 8], group_id);
        const suffix: *[8]u8 = @ptrCast(buf[prefix.len .. prefix.len + 8]);
        std.mem.writeInt(u64, suffix, index, .big);
        return buf[0 .. prefix.len + 8];
    }

    fn entryIdentityCoverageKeyForGroup(buf: []u8, group_id: u64) ![]const u8 {
        return try std.fmt.bufPrint(buf, "\x00\x00__metadata__:data_raft_entry_identity_coverage:{d}", .{group_id});
    }

    fn parseEntryIdentityIndex(key: []const u8, prefix_len: usize) !u64 {
        if (key.len != prefix_len + 8) return error.InvalidAppliedEntryIdentityKey;
        return std.mem.readInt(u64, key[prefix_len..][0..8], .big);
    }

    fn loadEntryIdentityCoverageStart(
        store: *docstore.DocStore,
        alloc: std.mem.Allocator,
        group_id: u64,
    ) !?u64 {
        var key_buf: [176]u8 = undefined;
        const key = try entryIdentityCoverageKeyForGroup(&key_buf, group_id);
        const value = store.get(alloc, key) catch |err| switch (err) {
            error.NotFound => return null,
            else => return err,
        };
        defer alloc.free(value);
        if (value.len != @sizeOf(u64)) return error.InvalidDataApplyBatch;
        return std.mem.readInt(u64, value[0..8], .little);
    }

    fn ensureEntryIdentityCoverageStart(
        store: *docstore.DocStore,
        alloc: std.mem.Allocator,
        group_id: u64,
        legacy_through_index: u64,
    ) !u64 {
        if (try loadEntryIdentityCoverageStart(store, alloc, group_id)) |coverage_start| return coverage_start;
        const coverage_start = std.math.add(u64, legacy_through_index, 1) catch return error.InvalidDataApplyBatch;
        var key_buf: [176]u8 = undefined;
        const key = try entryIdentityCoverageKeyForGroup(&key_buf, group_id);
        var value: [8]u8 = undefined;
        std.mem.writeInt(u64, &value, coverage_start, .little);
        try store.put(key, &value);
        return coverage_start;
    }

    // All three key families end in a unique big-endian Raft index. Use
    // one shared interval so a crash never drops an outcome while retaining
    // the corresponding identity or advances coverage ahead of deletion.
    const ReplayHistoryPage = struct {
        const indices = 128;
        const max_keys = 3 * indices;
        keys: [max_keys][176]u8,
        deletes: [max_keys][]const u8,
        count: usize,

        fn collect(self: *ReplayHistoryPage, txn: *docstore.DocStore.Txn, group_id: u64, first: u64, end: u64) !void {
            self.count = 0;
            const arbitration = @import("online_topology_arbitration.zig");
            inline for (.{ entryIdentityKeyForGroup, arbitration.rejectionKey, resolvedRowOutcomeKey }) |makeKey| {
                var lower_buf: [176]u8 = undefined;
                var upper_buf: [176]u8 = undefined;
                const lower = try makeKey(&lower_buf, group_id, first);
                const upper = try makeKey(&upper_buf, group_id, end);
                const prefix = lower[0 .. lower.len - 8];
                var cursor = try txn.openPhysicalKeyCursorAdapter();
                defer cursor.close();
                cursor.setUpperBound(upper);
                var next = first;
                var entry = try cursor.seekAtOrAfter(lower);
                while (entry) |kv| : (entry = try cursor.next()) {
                    if (!std.mem.startsWith(u8, kv.key, prefix)) break;
                    const index = try parseEntryIdentityIndex(kv.key, prefix.len);
                    if (index >= end) break;
                    if (index < next or self.count >= max_keys) return error.InvalidAppliedEntryIdentityKey;
                    next = index + 1;
                    const key = self.keys[self.count][0..kv.key.len];
                    @memcpy(key, kv.key);
                    self.deletes[self.count] = key;
                    self.count += 1;
                }
            }
        }
    };

    /// Return true if more of this already compacted prefix can be reclaimed.
    /// The persisted coverage marker doubles as the restart cursor.
    fn pruneReplayPage(store: *docstore.DocStore, alloc: std.mem.Allocator, group_id: u64, compact_index: u64) !bool {
        const first = (try loadEntryIdentityCoverageStart(store, alloc, group_id)) orelse return false;
        if (first == 0 or compact_index == std.math.maxInt(u64)) return error.InvalidDataApplyBatch;
        if (first > compact_index) return false;
        const end = @min(compact_index + 1, first +| ReplayHistoryPage.indices);
        const page = try alloc.create(ReplayHistoryPage);
        defer alloc.destroy(page);
        {
            var txn = try store.beginReadTxn();
            defer txn.abort();
            try page.collect(&txn, group_id, first, end);
        }
        var coverage_key_buf: [176]u8 = undefined;
        const coverage_key = try entryIdentityCoverageKeyForGroup(&coverage_key_buf, group_id);
        var coverage_value: [8]u8 = undefined;
        std.mem.writeInt(u64, &coverage_value, end, .little);
        try store.putBatch(&.{.{ .key = coverage_key, .value = &coverage_value }}, page.deletes[0..page.count]);
        return end <= compact_index;
    }

    fn parseNormalEntryIndex(key: []const u8, prefix_len: usize) !u64 {
        if (key.len != prefix_len + 8) return error.InvalidAppliedNormalEntryKey;
        return std.mem.readInt(u64, key[prefix_len..][0..8], .big);
    }

    fn parseSplitTransition(alloc: std.mem.Allocator, payload: []const u8) !shard_state_store.SplitTransition {
        const transition_sep = std.mem.indexOfScalar(u8, payload, ':') orelse return error.InvalidAppliedDataRange;
        const attempt_start = transition_sep + 1;
        const attempt_rel_sep = std.mem.indexOfScalar(u8, payload[attempt_start..], ':') orelse
            return error.InvalidAppliedDataRange;
        const attempt_sep = attempt_start + attempt_rel_sep;
        const destination_start = attempt_sep + 1;
        const destination_rel_sep = std.mem.indexOfScalar(u8, payload[destination_start..], ':') orelse
            return error.InvalidAppliedDataRange;
        const destination_sep = destination_start + destination_rel_sep;
        const transition_id = try std.fmt.parseInt(u64, payload[0..transition_sep], 10);
        const attempt_epoch = try std.fmt.parseInt(u64, payload[attempt_start..attempt_sep], 10);
        const destination_group_id = try std.fmt.parseInt(u64, payload[destination_start..destination_sep], 10);
        const split_key = payload[destination_sep + 1 ..];
        if (transition_id == 0 or attempt_epoch == 0 or destination_group_id == 0 or split_key.len == 0)
            return error.InvalidAppliedDataRange;
        return .{
            .transition_id = transition_id,
            .attempt_epoch = attempt_epoch,
            .new_shard_id = destination_group_id,
            .split_key = try alloc.dupe(u8, split_key),
        };
    }

    fn parseDataOperation(alloc: std.mem.Allocator, data: []const u8) !?DataOperation {
        if (std.mem.startsWith(u8, data, "range:")) {
            const payload = data["range:".len..];
            if (std.mem.indexOfScalar(u8, payload, ':')) |first_sep| {
                if (first_sep > 0) {
                    const namespace = payload[0 .. first_sep + 1];
                    if (std.mem.indexOfPos(u8, payload, namespace.len, namespace)) |repeat_pos| {
                        const sep = repeat_pos - 1;
                        const start = try alloc.dupe(u8, payload[0..sep]);
                        errdefer alloc.free(start);
                        const end = try alloc.dupe(u8, payload[repeat_pos..]);
                        return .{ .set_range = .{
                            .start = start,
                            .end = end,
                        } };
                    }
                }
            }
            if (std.mem.indexOfScalar(u8, payload, ':')) |sep| {
                const start = try alloc.dupe(u8, payload[0..sep]);
                errdefer alloc.free(start);
                const end = try alloc.dupe(u8, payload[sep + 1 ..]);
                return .{ .set_range = .{
                    .start = start,
                    .end = end,
                } };
            }
            return error.InvalidAppliedDataRange;
        }
        if (std.mem.startsWith(u8, data, "split_prepare:")) {
            return .{ .prepare_split = try parseSplitTransition(alloc, data["split_prepare:".len..]) };
        }
        if (std.mem.startsWith(u8, data, "split_start:")) {
            return .{ .start_split = try parseSplitTransition(alloc, data["split_start:".len..]) };
        }
        if (std.mem.startsWith(u8, data, "split_finalize:") or std.mem.startsWith(u8, data, "finalize_split:")) {
            const prefix_len = if (std.mem.startsWith(u8, data, "split_finalize:")) "split_finalize:".len else "finalize_split:".len;
            return .{ .finalize_split = try parseSplitTransition(alloc, data[prefix_len..]) };
        }
        if (std.mem.startsWith(u8, data, "split_rollback:") or std.mem.startsWith(u8, data, "rollback_split:")) {
            const prefix_len = if (std.mem.startsWith(u8, data, "split_rollback:")) "split_rollback:".len else "rollback_split:".len;
            return .{ .rollback_split = try parseSplitTransition(alloc, data[prefix_len..]) };
        }
        if (std.mem.startsWith(u8, data, "put:")) {
            const payload = data["put:".len..];
            if (std.mem.indexOfScalar(u8, payload, '=')) |sep| {
                const key = try alloc.dupe(u8, payload[0..sep]);
                errdefer alloc.free(key);
                const value = try alloc.dupe(u8, payload[sep + 1 ..]);
                return .{ .put = .{
                    .key = key,
                    .value = value,
                } };
            }
            const key = try alloc.dupe(u8, payload);
            errdefer alloc.free(key);
            const value = try alloc.dupe(u8, "");
            return .{ .put = .{
                .key = key,
                .value = value,
            } };
        }
        if (std.mem.startsWith(u8, data, "del:")) {
            return .{ .delete = try alloc.dupe(u8, data["del:".len..]) };
        }
        return null;
    }

    fn appendProjectedRows(alloc: std.mem.Allocator, rows: db_types.BatchRequest, operations: *std.ArrayListUnmanaged(DataOperation)) !void {
        for (rows.writes) |write| {
            const key = try alloc.dupe(u8, write.key);
            errdefer alloc.free(key);
            const value = try alloc.dupe(u8, write.value);
            errdefer alloc.free(value);
            try operations.append(alloc, .{ .put = .{ .key = key, .value = value } });
        }
        for (rows.deletes) |key| {
            const owned_key = try alloc.dupe(u8, key);
            errdefer alloc.free(owned_key);
            try operations.append(alloc, .{ .delete = owned_key });
        }
    }

    fn appendDataOperations(
        alloc: std.mem.Allocator,
        raft_index: u64,
        data: []const u8,
        operations: *std.ArrayListUnmanaged(DataOperation),
        native_source_delegate: bool,
        row_outcome: ?RowProjectionOutcome,
        identified: bool,
    ) !void {
        const operation_start = operations.items.len;
        var topology_guarded = false;
        if (@import("../schema_control_log.zig").looksLikeEnvelope(data)) {
            if (row_outcome != null) return error.InvalidResolvedRowProjection;
            // Reserved binary controls cannot fall through the legacy parser
            // as an empty successful entry, including projection-only owners.
            var schema = try @import("../schema_control_log.zig").decode(alloc, data);
            defer schema.deinit();
            if (!native_source_delegate) return error.StorageKernelOwnerUnavailable;
            // Keep the writer version unadvertised until native prepared
            // dispatch is wired. The persisted barrier must gate this family.
            try operations.append(alloc, .{ .require_raft_batch_protocol = .{
                .version = @import("../schema_control_log.zig").protocol_version,
                .owner_group_id = schema.command.binding.fence.owner_group_id,
            } });
            return;
        }
        if (!data_raft_batch.looksLikeEnvelope(data)) {
            if (row_outcome != null) return error.InvalidResolvedRowProjection;
            if (try parseDataOperation(alloc, data)) |operation| {
                switch (operation) {
                    .prepare_split, .start_split, .finalize_split, .rollback_split, .merge_source_transition => {
                        operations.append(alloc, .{ .topology_guard = .{ .index = raft_index, .action = .ordinary } }) catch |err| {
                            freeDataOperation(alloc, operation);
                            return err;
                        };
                        topology_guarded = true;
                    },
                    else => {},
                }
                operations.append(alloc, operation) catch |err| {
                    freeDataOperation(alloc, operation);
                    return err;
                };
            }
            if (operations.items.len != operation_start) try operations.append(alloc, .{ .flush_split_delta = raft_index });
            if (topology_guarded) try operations.append(alloc, .topology_end);
            return;
        }

        var applying = try data_raft_batch.decodeForApply(alloc, data);
        defer applying.deinit(alloc);
        if (row_outcome) |outcome| {
            if (applying != .batch or (!identified and applying.batch.history_commit_time_ns != null) or
                !applying.batch.batch.req.hasOnlyOrdinaryDocumentEffects()) return error.InvalidResolvedRowProjection;
            if (outcome.rejection() != null) return;
        }
        if (applying == .source_legacy_terminal) {
            if (!native_source_delegate) return error.StorageKernelOwnerUnavailable;
            try operations.append(alloc, .{ .require_batch_protocol = @import("../source_legacy_terminal_entry.zig").required_protocol_version });
            return;
        }
        if (applying == .source_producer_closure) {
            if (!native_source_delegate) return error.StorageKernelOwnerUnavailable;
            try operations.append(alloc, .{ .require_batch_protocol = @import("../source_producer_closure_entry.zig").required_protocol_version });
            return;
        }
        if (applying == .source_retirement) {
            if (!native_source_delegate) return error.StorageKernelOwnerUnavailable;
            try operations.append(alloc, .{ .require_batch_protocol = @import("../source_retirement_entry.zig").required_protocol_version });
            return;
        }
        if (applying == .source_scope_control) {
            if (!native_source_delegate) return error.StorageKernelOwnerUnavailable;
            try operations.append(alloc, .{ .require_batch_protocol = applying.source_scope_control.value().protocol });
            return;
        }
        if (applying == .source_plan) {
            if (!native_source_delegate) return error.StorageKernelOwnerUnavailable;
            try operations.append(alloc, .{ .require_batch_protocol = @import("../source_plan_entry.zig").required_protocol_version });
            return;
        }
        if (applying == .history_control) {
            if (!native_source_delegate) return error.StorageKernelOwnerUnavailable;
            try operations.append(alloc, .{ .require_batch_protocol = applying.history_control.value().protocol });
            // No row mutation or split delta is manufactured. The native
            // owner must complete before the shared applied watermark moves.
            return;
        }
        const decoded = applying.batch;
        if (decoded.history_commit_time_ns != null) {
            if (!native_source_delegate) return error.StorageKernelOwnerUnavailable;
            try operations.append(alloc, .{ .require_batch_protocol = @import("../history_clock_entry.zig").required_protocol_version });
        }
        if (decoded.protocol_barrier_version) |version| {
            try operations.append(alloc, .{ .set_raft_batch_protocol = version });
            return;
        }
        const protocol = @import("../../common/data_raft_protocol.zig");
        if (protocol.withExactEnvelopeFloor(try protocol.completionProtocolVersion(alloc, decoded.batch.req), decoded.exact_prepare)) |required| {
            if (!native_source_delegate) return error.StorageKernelOwnerUnavailable;
            try operations.append(alloc, .{ .require_batch_protocol = required });
        }
        if (protocol.replicationSourceProtocol(decoded.batch.req)) |required| {
            if (!native_source_delegate) return error.StorageKernelOwnerUnavailable;
            try operations.append(alloc, .{ .require_raft_batch_protocol = .{ .version = required } });
            // The native owner stages PREPARE rows and publishes them only
            // on committed RESOLVE. Projecting their writes here would expose
            // uncommitted rows and leave them visible after an abort.
            return;
        }
        if (@import("../../api/internal_batch_forwarding.zig").graphTransactionProtocol(decoded.batch.req)) |required| {
            // Replay must verify the durable barrier, even if a producer
            // bypassed live preflight or the log is restored without it.
            if (!native_source_delegate) return error.StorageKernelOwnerUnavailable;
            try operations.append(alloc, .{ .require_raft_batch_protocol = .{ .version = required } });
        }
        if (protocol.contextArtifactProtocolVersion(decoded.batch.req)) |required|
            try operations.append(alloc, .{ .require_raft_batch_protocol = .{ .version = required } });
        if (decoded.batch.req.merge_proof_adoption) |command| {
            if (!native_source_delegate) return error.StorageKernelOwnerUnavailable;
            try @import("antfly_local_sources").storage_db_merge_proof_adoption.validateRequest(decoded.batch.req);
            const required = if (command.graph_rebinding) protocol.batch_merge_graph_proof_protocol_version else protocol.batch_merge_proof_adoption_protocol_version;
            try operations.append(alloc, .{ .require_batch_protocol = required });
            return;
        }
        if (decoded.batch.req.graph_endpoint_cleanup) {
            // The delete keys name native graph cleanup records, not rows in
            // the projected document range. Only the native delegate applies
            // them, including their owner and generation guards.
            if (!native_source_delegate) return error.StorageKernelOwnerUnavailable;
            try operations.append(alloc, .{ .require_raft_batch_protocol = .{ .version = protocol.batch_graph_cleanup_neutral_protocol_version } });
            try operations.append(alloc, .{ .flush_split_delta = raft_index });
            return;
        }
        if (decoded.batch.req.relational_index_owner_control) |command| {
            if (!native_source_delegate) return error.StorageKernelOwnerUnavailable;
            try operations.append(alloc, .{ .require_raft_batch_protocol = .{
                .version = data_raft_batch.index_owner_control_protocol_version,
                .owner_group_id = command.fence().owner_group_id,
            } });
            return;
        }
        const native_transfer = decoded.batch.req.restore_staging != null or
            (if (decoded.batch.req.merge_page) |page| page.source.integrity != null else false) or
            (if (decoded.batch.req.merge_checkpoint) |checkpoint| if (checkpoint.page_source) |source| source.integrity != null else false else false);
        if (native_transfer) {
            // The projection may mirror rows/cursors only when the native
            // owner commits the accompanying integrity/rewrite transaction.
            // Never acknowledge a projection-only copy that drops those
            // effects, even after installing a newer decoder barrier.
            if (!native_source_delegate) return error.StorageKernelOwnerUnavailable;
            try operations.append(alloc, .require_source_pin_protocol);
        }
        // Retention controls require the native source transaction, including
        // durable consumers, after-image frames, and topology admission. A
        // projection-only adapter cannot acknowledge them as empty batches.
        if (decoded.batch.req.online_source != null) {
            if (!native_source_delegate) return error.StorageKernelOwnerUnavailable;
            try @import("antfly_local_sources").storage_db_online_source_contract.validateRequest(decoded.batch.req);
            try operations.append(alloc, .require_source_pin_protocol);
            try operations.append(alloc, .{ .topology_guard = .{ .index = raft_index, .action = .{ .source = decoded.batch.req.online_source.? } } });
            try operations.append(alloc, .{ .flush_split_delta = raft_index });
            try operations.append(alloc, .topology_end);
            // The ordinary committed-entry identity is durable here; no source
            // effect is fabricated. The trusted native delegate applies it and
            // must succeed before DataStateMachine publishes applied_index.
            return;
        }
        if (decoded.batch.req.split_transition) |transition| if (transition.kind == .cancel) {
            try operations.append(alloc, .{ .require_batch_protocol = @import("../../common/data_raft_protocol.zig").batch_split_cancel_protocol_version });
        };
        if (decoded.batch.req.split_transition != null or decoded.batch.req.split_checkpoint != null or decoded.batch.req.merge_source_transition != null or
            decoded.batch.req.merge_checkpoint != null or decoded.batch.req.merge_replication != null or decoded.batch.req.merge_page != null)
        {
            try operations.append(alloc, .{ .topology_guard = .{ .index = raft_index, .action = .ordinary } });
            topology_guarded = true;
        } else if (decoded.batch.req.relational_topology) |control| if (control.action == .abort_transition) {
            try operations.append(alloc, .{ .topology_guard = .{ .index = raft_index, .action = .{ .revoke = control.fence } } });
            topology_guarded = true;
        };
        const fenced_copy = decoded.batch.req.merge_replication != null and decoded.batch.req.merge_checkpoint == null;
        if (decoded.batch.req.merge_page != null) {
            if (decoded.batch.req.merge_page.?.tail) |tail| if (tail == .finish and tail.finish.adoption_end != null) {
                if (!native_source_delegate) return error.StorageKernelOwnerUnavailable;
                try operations.append(alloc, .{ .require_batch_protocol = protocol.batch_merge_proof_completion_protocol_version });
            };
            try @import("antfly_local_sources").storage_db_merge_page_contract.validateRequest(decoded.batch.req);
            const payload = try std.json.Stringify.valueAlloc(alloc, decoded.batch.req, .{});
            errdefer alloc.free(payload);
            try operations.append(alloc, .{ .merge_page_fence = payload });
        } else if (fenced_copy) try operations.append(alloc, .{ .merge_copy_fence = decoded.batch.req.merge_replication });
        // The native split marker decides whether a page or delta can
        // change rows. Its rejection or idempotent success must not change
        // the raw rows. Source handoffs reconcile from the native owner.
        if (!native_source_delegate or decoded.batch.req.split_replication == null) {
            try appendProjectedRows(alloc, decoded.batch.req, operations);
        }
        if (fenced_copy) try operations.append(alloc, .{ .merge_copy_fence = null });
        if (decoded.batch.req.split_transition) |transition| switch (transition.kind) {
            .prepare => {
                const split_key = try alloc.dupe(u8, transition.split_key);
                errdefer alloc.free(split_key);
                const bounds = if (decoded.storage_owner_descriptor) |owner| owner.descriptor.initial_range else null;
                const initial = if (bounds) |range| try shard_state_store.dupeRangeAlloc(alloc, .{ .start = range.start, .end = range.end }) else null;
                errdefer if (initial) |range| range_state.freeRange(alloc, range);
                try operations.append(alloc, .{ .prepare_split = .{
                    .initial_range = initial,
                    .transition_id = transition.transition_id,
                    .attempt_epoch = transition.attempt_epoch,
                    .new_shard_id = transition.destination_group_id,
                    .split_key = split_key,
                } });
            },
            .start => {
                const split_key = try alloc.dupe(u8, transition.split_key);
                errdefer alloc.free(split_key);
                try operations.append(alloc, .{ .start_split = .{
                    .transition_id = transition.transition_id,
                    .attempt_epoch = transition.attempt_epoch,
                    .new_shard_id = transition.destination_group_id,
                    .split_key = split_key,
                } });
            },
            .finalize, .rollback, .cancel => {
                const split_key = try alloc.dupe(u8, transition.split_key);
                errdefer alloc.free(split_key);
                const operation: shard_state_store.DataOperation = switch (transition.kind) {
                    .finalize => .{ .finalize_split = .{
                        .transition_id = transition.transition_id,
                        .attempt_epoch = transition.attempt_epoch,
                        .new_shard_id = transition.destination_group_id,
                        .split_key = split_key,
                    } },
                    .rollback, .cancel => .{ .rollback_split = .{
                        .transition_id = transition.transition_id,
                        .attempt_epoch = transition.attempt_epoch,
                        .new_shard_id = transition.destination_group_id,
                        .split_key = split_key,
                        .allow_unprepared = transition.kind == .cancel,
                    } },
                    else => unreachable,
                };
                try operations.append(alloc, operation);
            },
        };
        if (decoded.batch.req.split_checkpoint) |checkpoint| {
            if (checkpoint.kind == .source_ack) {
                try operations.append(alloc, .{ .acknowledge_split = .{
                    .transition_id = checkpoint.transition_id,
                    .attempt_epoch = checkpoint.attempt_epoch,
                    .destination_group_id = checkpoint.destination_group_id,
                    .delta_sequence = checkpoint.delta_sequence,
                } });
            } else {
                // Destination checkpoints are the durable ownership record
                // for the new Raft group. The document DB persists the same
                // range, but topology observation and snapshot transfer read
                // the apply store, so project it here in the identical log
                // entry instead of leaving the group at the empty default.
                const range_start = try alloc.dupe(u8, checkpoint.range_start);
                errdefer alloc.free(range_start);
                const range_end = try alloc.dupe(u8, checkpoint.range_end);
                errdefer alloc.free(range_end);
                try operations.append(alloc, .{ .set_range = .{
                    .start = range_start,
                    .end = range_end,
                } });
            }
        }
        if (decoded.batch.req.merge_source_transition) |transition| {
            try operations.append(alloc, .{ .merge_source_transition = .{
                .kind = switch (transition.kind) {
                    .prepare => .prepare,
                    .finalize => .finalize,
                    .rollback => .rollback,
                },
                .transition_id = transition.transition_id,
                .receiver_group_id = transition.receiver_group_id,
                .raft_index = raft_index,
            } });
        }
        if (operations.items.len != operation_start) try operations.append(alloc, .{ .flush_split_delta = raft_index });
        if (decoded.batch.req.merge_checkpoint) |checkpoint| {
            const owned = try shard_state_store.MergeReceiverCheckpoint.init(alloc, checkpoint);
            errdefer owned.deinit(alloc);
            try operations.append(alloc, .{ .merge_receiver_checkpoint = owned });
        }
        if (topology_guarded) try operations.append(alloc, .topology_end);
    }
};

test "data raft schema controls cannot advance projection state before native decoder activation" {
    const a = std.testing.allocator;
    const schema = @import("../schema_control_log.zig");
    const command = try schema.testing.command().encodeRaft(a);
    defer a.free(command);
    const frame = try schema.encode(a, "rows", 11, command);
    defer a.free(frame);
    const entries = try replication_apply.encodeCommittedEntries(a, &.{.{ .term = 1, .index = 1, .entry_type = .normal, .data = frame }});
    defer a.free(entries);
    for ([_]bool{ false, true }) |native| {
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();
        const path = try tmp.dir.realPathFileAlloc(std.testing.io, ".", a);
        defer a.free(path);
        var store = try ApplyStore.init(a, .{ .root_dir = path, .native_source_delegate = native });
        defer store.deinit();
        const request: replication_apply.ApplyBatch = .{ .group_id = 72, .commit_index = 1, .entries_bytes = entries };
        try std.testing.expectError(if (native) error.UnsupportedBatchProtocolVersion else error.StorageKernelOwnerUnavailable, store.snapshotBuilder().applyBatch(request));
        try std.testing.expect(try store.latestBatch(72) == null);
        const retained = try store.appliedNormalEntries(a, 72);
        defer a.free(retained);
        try std.testing.expectEqual(@as(usize, 0), retained.len);
        try std.testing.expectEqual(@as(u16, 0), try store.raftBatchProtocolVersionForRequest(72));
    }
}

test "data raft merge projection owns the donor artifact catalog after decoding" {
    const alloc = std.testing.allocator;
    const local = @import("antfly_local_sources");
    const catalogs: local.storage_db_artifact_inventory.Catalogs = .{
        .indexes = "AIDX\x02\x00\x00\x00\x00\x00\x00\x00",
        .enrichments = "[]",
        .resolvers = "{\"version\":4,\"resolvers\":[]}",
    };
    const binding: local.storage_db_artifact_inventory.Binding = .{
        .epoch = 1,
        .digest = catalogs.digest(),
        .semantic_digest = try catalogs.semanticDigest(alloc),
        .effect_protocol = 16,
    };
    const encoded = try data_raft_batch.encode(alloc, "rows", .{ .merge_checkpoint = .{
        .kind = .begin_copy,
        .transition_id = 9,
        .donor_group_id = 2,
        .receiver_group_id = 3,
        .receiver_base_start = "m",
        .receiver_base_end = "",
        .merged_start = "",
        .merged_end = "",
        .copy_attempt = .{ .donor_term = 1, .sequence = 1 },
        .page_receiver_namespace = .{ .table_id = 1, .shard_id = 3, .range_id = 3 },
        .page_source = .{
            .namespace = .{ .table_id = 1, .shard_id = 2, .range_id = 2 },
            .pin_digest = @splat(1),
            .applied_index = 3,
            .retention = .{ .epoch = 1, .after_sequence = 0 },
            .artifact_catalog = binding,
        },
        .page_source_catalogs = catalogs,
    } });
    defer alloc.free(encoded);
    var operations: std.ArrayListUnmanaged(shard_state_store.DataOperation) = .empty;
    defer {
        for (operations.items) |operation| ApplyStore.freeDataOperation(alloc, operation);
        operations.deinit(alloc);
    }
    try ApplyStore.appendDataOperations(alloc, 4, encoded, &operations, true, null, false);
    const checkpoint = for (operations.items) |operation| {
        if (operation == .merge_receiver_checkpoint) break operation.merge_receiver_checkpoint.checkpoint;
    } else return error.TestUnexpectedResult;
    try std.testing.expectEqualDeep(catalogs, checkpoint.page_source_catalogs.?);
    try std.testing.expectEqual(binding.digest, checkpoint.page_source_catalogs.?.digest());
}

test "data raft integrity transfer refuses projection only owners and retains native protocol barrier" {
    const alloc = std.testing.allocator;
    const pages = @import("antfly_local_sources").storage_db_merge_page_contract;
    const source: pages.Source = .{
        .namespace = .{ .table_id = 1, .shard_id = 2, .range_id = 2 },
        .pin_digest = @splat(1),
        .applied_index = 3,
        .retention = .{ .epoch = 1, .after_sequence = 0 },
        .integrity = .{ .catalog_digest = @splat(2), .generation_set = @splat(3) },
    };
    var page_request: db_types.BatchRequest = .{
        .merge_replication = .{ .transition_id = 9, .donor_group_id = 2, .receiver_group_id = 3, .identity_namespace = .{ .table_id = 1, .shard_id = 3, .range_id = 3 }, .copy_attempt = .{ .donor_term = 1, .sequence = 1 } },
        .merge_page = .{ .source = source, .sequence = 1, .phase = .cleanup_integrity, .exhausted = true, .digest = @splat(0) },
    };
    page_request.merge_page.?.digest = pages.commandDigest(page_request);
    const requests = [_]db_types.BatchRequest{
        page_request,
        .{ .merge_checkpoint = .{ .kind = .accept, .transition_id = 9, .donor_group_id = 2, .receiver_group_id = 3, .receiver_base_start = "m", .receiver_base_end = "", .merged_start = "", .merged_end = "", .page_source = source, .page_receiver_namespace = .{ .table_id = 1, .shard_id = 3, .range_id = 3 } } },
        .{ .restore_staging = .{ .finish = .{ .scope = @splat(1), .phase = .validated } } },
    };
    for (requests) |request| {
        const bytes = try data_raft_batch.encode(alloc, "rows", request);
        defer alloc.free(bytes);
        var operations: std.ArrayListUnmanaged(shard_state_store.DataOperation) = .empty;
        defer {
            for (operations.items) |operation| ApplyStore.freeDataOperation(alloc, operation);
            operations.deinit(alloc);
        }
        try std.testing.expectError(error.StorageKernelOwnerUnavailable, ApplyStore.appendDataOperations(alloc, 1, bytes, &operations, false, null, false));
        try std.testing.expectEqual(@as(usize, 0), operations.items.len);
        try ApplyStore.appendDataOperations(alloc, 1, bytes, &operations, true, null, false);
        try std.testing.expect(operations.items[0] == .require_source_pin_protocol);
    }
}

test "data merge proof adoption requires the native delegate and activated protocol" {
    const alloc = std.testing.allocator;
    var command: db_types.BatchRequest = .{ .merge_proof_adoption = .{
        .transition_id = 7,
        .attempt = .{ .donor_term = 3, .sequence = 4 },
        .source_pin = @splat(1),
        .proof_digest = @splat(2),
        .record_digest = @splat(3),
    } };
    for ([_]bool{ false, true }) |graph| {
        command.merge_proof_adoption.?.graph_rebinding = graph;
        const bytes = try data_raft_batch.encode(alloc, "rows", command);
        defer alloc.free(bytes);
        var operations: std.ArrayListUnmanaged(shard_state_store.DataOperation) = .empty;
        defer operations.deinit(alloc);
        try std.testing.expectError(error.StorageKernelOwnerUnavailable, ApplyStore.appendDataOperations(alloc, 1, bytes, &operations, false, null, false));
        try std.testing.expectEqual(@as(usize, 0), operations.items.len);
        try ApplyStore.appendDataOperations(alloc, 1, bytes, &operations, true, null, false);
        try std.testing.expectEqual(@as(usize, 1), operations.items.len);
        const protocol = @import("../../common/data_raft_protocol.zig");
        const expected = if (graph) protocol.batch_merge_graph_proof_protocol_version else protocol.batch_merge_proof_adoption_protocol_version;
        try std.testing.expectEqual(expected, operations.items[0].require_batch_protocol);
    }
}

test "data raft history control projection requires a native delegate and the durable barrier" {
    const a = std.testing.allocator;
    const history = @import("../history_control_entry.zig");
    var namespace: [24]u8 = undefined;
    std.mem.writeInt(u64, namespace[0..8], 7, .big);
    std.mem.writeInt(u64, namespace[8..16], 601, .big);
    std.mem.writeInt(u64, namespace[16..24], 700, .big);
    const payload = try history.encode(a, .{ .table = "docs", .storage_owner = .{ .lsm_root_generation = 0, .identity = .{ .table_id = 7, .shard_id = 601, .range_id = 700 }, .schema_json = "{}", .indexes_json = "{}" }, .history_control = .{ .command = .{ .collect = .{ .namespace = namespace, .authority = @splat(1), .max_frames = 1 } } } }, history.required_protocol_version);
    defer a.free(payload);
    var operations: std.ArrayListUnmanaged(shard_state_store.DataOperation) = .empty;
    defer operations.deinit(a);
    try std.testing.expectError(error.StorageKernelOwnerUnavailable, ApplyStore.appendDataOperations(a, 1, payload, &operations, false, null, false));
    try std.testing.expectEqual(@as(usize, 0), operations.items.len);
    try ApplyStore.appendDataOperations(a, 1, payload, &operations, true, null, false);
    try std.testing.expectEqual(@as(usize, 1), operations.items.len);
    try std.testing.expectEqual(history.required_protocol_version, operations.items[0].require_batch_protocol);

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/history-control-projection", .{tmp.sub_path});
    defer a.free(root);
    var store = try ApplyStore.init(a, .{ .root_dir = root, .native_source_delegate = true });
    defer store.deinit();
    try std.testing.expect(try store.seedGroupSnapshotIfAbsent(a, 601, 1, .{ .start = "", .end = "z" }, &.{}));
    const Apply = struct {
        fn run(owner: *ApplyStore, index: u64, bytes: []const u8) !void {
            const entries = try replication_apply.encodeCommittedEntries(std.testing.allocator, &.{.{ .term = 1, .index = index, .entry_type = .normal, .data = @constCast(bytes) }});
            defer std.testing.allocator.free(entries);
            try owner.snapshotBuilder().applyBatch(.{ .group_id = 601, .commit_index = index, .entries_bytes = entries });
        }
    };
    try std.testing.expectError(error.UnsupportedBatchProtocolVersion, Apply.run(&store, 1, payload));
    try std.testing.expectEqual(@as(u64, 0), (try store.latestBatchForTransition(601)).?.last_entry_index);
    const prior = history.required_protocol_version - 1;
    const barrier = try data_raft_batch.encodeProtocolBarrier(a, "docs", prior);
    defer a.free(barrier);
    try Apply.run(&store, 1, barrier);
    // Codec input claiming activation cannot replace the authoritative marker.
    // An older durable floor cannot authorize the retention decoder.
    try std.testing.expectError(error.UnsupportedBatchProtocolVersion, Apply.run(&store, 2, payload));
    try std.testing.expectEqual(@as(u64, 1), (try store.latestBatchForTransition(601)).?.last_entry_index);
    const retained = try store.appliedNormalEntries(a, 601);
    defer {
        for (retained) |entry| a.free(entry.data);
        a.free(retained);
    }
    try std.testing.expectEqual(@as(usize, 1), retained.len);
    try std.testing.expectEqualSlices(u8, barrier, retained[0].data);
}

test "data raft online topology arbitration persists exact rejection and scopes release across reopen" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/arbitration", .{tmp.sub_path});
    defer alloc.free(root);
    var store = try ApplyStore.init(alloc, .{ .root_dir = root, .native_source_delegate = true });
    defer store.deinit();
    const group: u64 = 601;
    const Apply = struct {
        fn bytes(owner: *ApplyStore, index: u64, payload: []const u8) !void {
            const encoded = try replication_apply.encodeCommittedEntries(std.testing.allocator, &.{.{ .term = 1, .index = index, .entry_type = .normal, .data = @constCast(payload) }});
            defer std.testing.allocator.free(encoded);
            try owner.snapshotBuilder().applyBatch(.{ .group_id = 601, .commit_index = index, .entries_bytes = encoded });
        }
        fn request(owner: *ApplyStore, index: u64, value: db_types.BatchRequest) !void {
            const encoded = try data_raft_batch.encode(std.testing.allocator, "docs", value);
            defer std.testing.allocator.free(encoded);
            try bytes(owner, index, encoded);
        }
    };
    const barrier = try data_raft_batch.encodeProtocolBarrier(alloc, "docs", data_raft_batch.source_pin_protocol_version);
    defer alloc.free(barrier);
    try std.testing.expect(try store.seedGroupSnapshotIfAbsent(alloc, group, 1, .{ .start = "", .end = "m" }, &.{}));
    try Apply.bytes(&store, 1, barrier);
    const scope: @import("antfly_local_sources").storage_db_online_source_contract.Scope = .{
        .fence = .{ .transition_id = 91, .attempt = 1, .admission_epoch = 1, .owner_group_id = group, .peer_group_id = 602, .role = .merge_source, .namespace = .{ .table_id = 7, .shard_id = group, .range_id = 700 }, .catalog_digest = @splat(8) },
        .receiver_namespace = .{ .table_id = 7, .shard_id = 602, .range_id = 701 },
        .consumer_epoch = 4,
        .copy_attempt = .{ .donor_term = 1, .sequence = 1 },
    };
    try Apply.request(&store, 2, .{ .online_source = .{ .admit = .{ .scope = scope } } });
    const admitted_membership = try store.observeMergeMembership(alloc, group);
    try std.testing.expectEqual(@as(u64, 2), admitted_membership.applied_index);
    try std.testing.expectEqualDeep(scope, admitted_membership.source_scope.?);
    const ordinary: db_types.BatchRequest = .{ .merge_source_transition = .{ .kind = .prepare, .transition_id = 99, .receiver_group_id = 602 } };
    try Apply.request(&store, 3, ordinary);
    try std.testing.expectEqual(@as(?@import("../../storage/data_raft_projection_wire.zig").TopologyRejection, .busy), try store.topologyRejection(alloc, group, 3));
    try std.testing.expect((try store.currentMergeSourceState(alloc, group)) == null);
    try Apply.request(&store, 4, .{ .split_transition = .{ .kind = .prepare, .transition_id = 92, .attempt_epoch = 1, .destination_group_id = 602, .split_key = "doc:m" } });
    try std.testing.expectEqual(@as(?@import("../../storage/data_raft_projection_wire.zig").TopologyRejection, .busy), try store.topologyRejection(alloc, group, 4));
    try std.testing.expect((try store.currentSplitState(alloc, group)) == null);
    store.deinit();
    store = try ApplyStore.init(alloc, .{ .root_dir = root, .native_source_delegate = true });
    const reopened_membership = try store.observeMergeMembership(alloc, group);
    try std.testing.expectEqual(@as(u64, 4), reopened_membership.applied_index);
    try std.testing.expectEqualDeep(scope, reopened_membership.source_scope.?);
    try std.testing.expectEqual(@as(?@import("../../storage/data_raft_projection_wire.zig").TopologyRejection, .busy), try store.topologyRejection(alloc, group, 3));
    // Exact replay preserves its rejection even if a later command releases.
    try Apply.request(&store, 4, .{ .split_transition = .{ .kind = .prepare, .transition_id = 92, .attempt_epoch = 1, .destination_group_id = 602, .split_key = "doc:m" } });
    try Apply.request(&store, 5, .{ .online_source = .{ .admit = .{ .scope = scope } } });
    var wrong = scope;
    wrong.copy_attempt.sequence += 1;
    try Apply.request(&store, 6, .{ .online_source = .{ .release = wrong } });
    try std.testing.expectEqualDeep(scope, (try store.observeMergeMembership(alloc, group)).source_scope.?);
    try std.testing.expectEqual(@as(?@import("../../storage/data_raft_projection_wire.zig").TopologyRejection, .scope_changed), try store.topologyRejection(alloc, group, 6));
    try Apply.request(&store, 7, .{ .relational_topology = .{ .fence = scope.fence, .action = .abort_transition } });
    const released_membership = try store.observeMergeMembership(alloc, group);
    try std.testing.expectEqual(@as(u64, 7), released_membership.applied_index);
    try std.testing.expect(released_membership.source_scope == null);
    try Apply.request(&store, 8, ordinary);
    try std.testing.expect((try store.topologyRejection(alloc, group, 8)) == null);
    try std.testing.expectEqual(@as(u64, 99), (try store.currentMergeSourceState(alloc, group)).?.transition_id);
    var fresh = scope;
    fresh.fence.transition_id += 1;
    fresh.fence.admission_epoch += 1;
    fresh.consumer_epoch += 1;
    try Apply.request(&store, 9, .{ .online_source = .{ .admit = .{ .scope = fresh } } });
    try std.testing.expectEqual(@as(?@import("../../storage/data_raft_projection_wire.zig").TopologyRejection, .busy), try store.topologyRejection(alloc, group, 9));
    try Apply.request(&store, 10, .{ .merge_source_transition = .{ .kind = .rollback, .transition_id = 99, .receiver_group_id = 602 } });
    try Apply.request(&store, 11, .{ .online_source = .{ .admit = .{ .scope = fresh } } });
    try std.testing.expect((try store.topologyRejection(alloc, group, 11)) == null);
    try Apply.request(&store, 12, .{ .online_source = .{ .release = scope } });
    try std.testing.expectEqual(@as(?@import("../../storage/data_raft_projection_wire.zig").TopologyRejection, .scope_changed), try store.topologyRejection(alloc, group, 12));
    const shard = store.batchShard(group);
    const group_store = (try store.readableGroupStoreLocked(shard, group)).?;
    // The v4 control stream transports the reservation, not old applied-error
    // receipts. A fresh replica therefore cannot admit an ordinary prepare.
    var txn = try group_store.store.beginReadTxn();
    defer txn.abort();
    var output = std.Io.Writer.Allocating.init(alloc);
    defer output.deinit();
    try shard_state_store.writeNativeSnapshotPrefixTxn(&txn, alloc, group, &output.writer, 1, null, null);
    try output.writer.writeByte(0);
    const stream = try shard_state_store.GroupStateSnapshotStream.init(output.written());
    try shard_state_store.validateGroupStateSnapshotStream(alloc, group, stream);
    var controls = stream.controls();
    var found = false;
    var reservation_key_buf: [160]u8 = undefined;
    const reservation_key = try @import("online_topology_arbitration.zig").reservationKey(&reservation_key_buf, group);
    while (try controls.next()) |entry| if (std.mem.eql(u8, entry.key, reservation_key)) {
        const restored = try @import("online_topology_arbitration.zig").Reservation.decode(entry.value);
        try std.testing.expect(std.meta.eql(restored.scope, fresh));
        try std.testing.expect(!restored.released);
        found = true;
    };
    try std.testing.expect(found);
    txn.abort();
    txn = try group_store.store.beginReadTxn();
    try std.testing.expect(!try ApplyStore.pruneReplayPage(&group_store.store, alloc, group, 12));
    try std.testing.expect((try store.topologyRejection(alloc, group, 3)) == null);
    try std.testing.expect((try store.topologyRejection(alloc, group, 12)) == null);
    // One Ready may contain a rejected topology command followed by ordinary
    // writes. The rejection must terminate exactly at the command boundary
    // and cannot swallow the later entry's effects.
    const rejected_command = try data_raft_batch.encode(alloc, "docs", ordinary);
    defer alloc.free(rejected_command);
    const later_write = try data_raft_batch.encode(alloc, "docs", .{ .writes = &.{.{ .key = "doc:a", .value = "{}" }} });
    defer alloc.free(later_write);
    const mixed = try replication_apply.encodeCommittedEntries(alloc, &.{
        .{ .term = 1, .index = 13, .entry_type = .normal, .data = rejected_command },
        .{ .term = 1, .index = 14, .entry_type = .normal, .data = later_write },
    });
    defer alloc.free(mixed);
    try store.snapshotBuilder().applyBatch(.{ .group_id = group, .commit_index = 14, .entries_bytes = mixed });
    try std.testing.expectEqual(@as(?@import("../../storage/data_raft_projection_wire.zig").TopologyRejection, .busy), try store.topologyRejection(alloc, group, 13));
    const rows = try shard_state_store.groupState(&group_store.store, alloc, group);
    defer shard_state_store.freeGroupStateEntries(alloc, rows);
    try std.testing.expectEqual(@as(usize, 1), rows.len);
    try std.testing.expectEqualStrings("doc:a", rows[0].key);
    const receiver_accept: db_types.BatchRequest = .{ .merge_checkpoint = .{ .kind = .accept, .transition_id = 120, .donor_group_id = 603, .receiver_group_id = group, .receiver_base_start = "", .receiver_base_end = "m", .merged_start = "", .merged_end = "z" } };
    try Apply.request(&store, 15, receiver_accept);
    try std.testing.expectEqual(@as(?@import("../../storage/data_raft_projection_wire.zig").TopologyRejection, .busy), try store.topologyRejection(alloc, group, 15));
    try std.testing.expect((try store.currentMergeReceiverState(alloc, group)) == null);
    try Apply.request(&store, 16, .{ .merge_replication = .{ .transition_id = 120, .donor_group_id = 603, .receiver_group_id = group, .identity_namespace = scope.fence.namespace, .copy_attempt = .{ .donor_term = 1, .sequence = 1 } }, .writes = &.{.{ .key = "n", .value = "{}" }} });
    try std.testing.expectEqual(@as(?@import("../../storage/data_raft_projection_wire.zig").TopologyRejection, .busy), try store.topologyRejection(alloc, group, 16));
    try Apply.request(&store, 17, .{ .online_source = .{ .release = fresh } });
    try Apply.request(&store, 18, receiver_accept);
    try std.testing.expect((try store.topologyRejection(alloc, group, 18)) == null);
    var accepted = (try store.currentMergeReceiverState(alloc, group)).?;
    defer accepted.deinit(alloc);
    try std.testing.expectEqual(@as(u64, 120), accepted.transition_id);
    const receiver_membership = try store.observeMergeMembership(alloc, group);
    try std.testing.expectEqual(@as(u64, 18), receiver_membership.applied_index);
    try std.testing.expectEqual(@as(u64, 120), receiver_membership.receiver.?.transition_id);
}

test "data raft apply store retains protected replay until Raft accepts its compact index" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    try tmp.dir.writeFile(io, .{ .sub_path = "keys.json", .data =
        \\{"active":"k","keys":[{"id":"k","key":"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"}]}
    });
    const key_path = try tmp.dir.realPathFileAlloc(io, "keys.json", a);
    defer a.free(key_path);
    const transfer: @import("antfly_local_sources").common_config.primary_key_policy.SnapshotKeyring = .{ .scope = @splat(0x71), .keyring_path = key_path };
    const group = 31;
    const config: ApplyStoreConfig = .{ .root_dir = root, .io = io };
    {
        var store = try ApplyStore.initNodeWithSnapshot(a, config, key_path, transfer);
        defer store.deinit();
        try std.testing.expect(try store.seedGroupSnapshotIfAbsent(a, group, 1, .{ .start = "a", .end = "z" }, &.{}));
        const entries = try replication_apply.encodeCommittedEntries(a, &.{
            .{ .term = 4, .index = 1, .data = "put:one=1" },
            .{ .term = 4, .index = 2, .data = "put:two=2" },
            .{ .term = 4, .index = 3, .data = "put:three=3" },
        });
        defer a.free(entries);
        const builder = store.snapshotBuilder();
        try builder.applyBatch(.{ .group_id = group, .commit_index = 3, .entries_bytes = entries });
        {
            const pin = (try builder.prepareSnapshot(group, 3)).?;
            defer pin.deinit();
            pin.cancel();
            try std.testing.expectError(error.SnapshotBuildCancelled, pin.materialize(a));
        }
        {
            const pin = (try builder.prepareSnapshot(group, 3)).?;
            defer pin.deinit();
            var failing = std.testing.FailingAllocator.init(a, .{ .fail_index = 0 });
            try std.testing.expectError(error.OutOfMemory, pin.materialize(failing.allocator()));
        }
        // Neither an exported image nor a paired projection proves a log cut.
        const image = try builder.buildSnapshot(a, group);
        defer a.free(image);
        try store.snapshotBuilderWithHistory(.retain).snapshotCompacted(group, 3, 3);
        try std.testing.expectError(error.InvalidDataApplyBatch, builder.snapshotCompacted(group, 3, 2));
        try std.testing.expectError(error.AppliedSnapshotIndexMismatch, builder.snapshotCompacted(group, 2, 4));
    }
    var reopened = try ApplyStore.initNodeWithSnapshot(a, config, key_path, transfer);
    defer reopened.deinit();
    for (1..4) |index| {
        const retained = try reopened.committedNormalEntry(a, group, 4, index, 64);
        defer a.free(retained);
    }
    // A retained log suffix is still replayable after the newer image lands.
    try reopened.snapshotBuilder().snapshotCompacted(group, 2, 3);
    try std.testing.expectError(error.NotFound, reopened.committedNormalEntry(a, group, 4, 1, 64));
    try std.testing.expectError(error.NotFound, reopened.committedNormalEntry(a, group, 4, 2, 64));
    const suffix = try reopened.committedNormalEntry(a, group, 4, 3, 64);
    defer a.free(suffix);
    try std.testing.expectEqualStrings("put:three=3", suffix);
}

test "data raft apply store reclaims replay history in bounded atomic pages" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", a);
    defer a.free(root);
    const group = 205;
    const page = ApplyStore.ReplayHistoryPage.indices;
    const cut = 2 * page + 1;
    const total = cut + 1;
    var store = try ApplyStore.init(a, .{ .root_dir = root });
    defer store.deinit();
    const builder = store.snapshotBuilder();
    const entries = try a.alloc(replication_apply.DecodedCommittedEntry, total);
    defer a.free(entries);
    for (entries, 1..) |*entry, index| entry.* = .{ .term = 2, .index = index, .entry_type = .conf_change, .data = "admin" };
    // A single historical identity exceeds the entire scratch budget.
    const large = try a.alloc(u8, 256 << 10);
    defer a.free(large);
    @memset(large, 0x61);
    entries[0].data = large;
    const batch = try replication_apply.encodeCommittedEntries(a, entries);
    defer a.free(batch);
    try builder.applyBatch(.{ .group_id = group, .commit_index = total, .entries_bytes = batch });
    const owner = store.batchShard(group).stores.get(group).?;
    const arbitration = @import("online_topology_arbitration.zig");
    var buf: [176]u8 = undefined;
    for ([_]u64{ 1, page, page + 1, cut, total }) |index| {
        try owner.store.put(try arbitration.rejectionKey(&buf, group, index), "r");
        try owner.store.put(try ApplyStore.resolvedRowOutcomeKey(&buf, group, index), "o");
    }
    const room = try a.alloc(u8, @sizeOf(ApplyStore.ReplayHistoryPage) + 1024);
    defer a.free(room);
    var small = std.heap.FixedBufferAllocator.init(room);
    try std.testing.expect(try ApplyStore.pruneReplayPage(&owner.store, small.allocator(), group, cut));
    var failing = std.testing.FailingAllocator.init(a, .{ .fail_index = 0 });
    try std.testing.expectError(error.OutOfMemory, ApplyStore.pruneReplayPage(&owner.store, failing.allocator(), group, cut));
    try std.testing.expectEqual(@as(?u64, page + 1), try ApplyStore.loadEntryIdentityCoverageStart(&owner.store, a, group));
    inline for (.{ ApplyStore.entryIdentityKeyForGroup, arbitration.rejectionKey, ApplyStore.resolvedRowOutcomeKey }) |makeKey| {
        try std.testing.expectError(error.NotFound, owner.store.get(a, try makeKey(&buf, group, page)));
        const retained = try owner.store.get(a, try makeKey(&buf, group, page + 1));
        defer a.free(retained);
    }

    // Retry at the durable cursor. Later writes can finish a pending page,
    // but never reclaim the retained suffix or the new command.
    try builder.snapshotCompacted(group, cut, total);
    try std.testing.expectEqual(cut, owner.pending_replay_prune);
    const next = try replication_apply.encodeSingleCommand(a, 2, total + 1, "put:new=1");
    defer a.free(next);
    try builder.applyBatch(.{ .group_id = group, .commit_index = total + 1, .entries_bytes = next });
    try std.testing.expectEqual(0, owner.pending_replay_prune);
    try builder.snapshotCompacted(group, cut, total);
    try std.testing.expectEqual(@as(?u64, total), try ApplyStore.loadEntryIdentityCoverageStart(&owner.store, a, group));
    inline for (.{ ApplyStore.entryIdentityKeyForGroup, arbitration.rejectionKey, ApplyStore.resolvedRowOutcomeKey }) |makeKey| {
        try std.testing.expectError(error.NotFound, owner.store.get(a, try makeKey(&buf, group, cut)));
        const retained = try owner.store.get(a, try makeKey(&buf, group, total));
        defer a.free(retained);
    }
    const fresh = try store.committedNormalEntry(a, group, 2, total + 1, 64);
    defer a.free(fresh);
    try std.testing.expectEqualStrings("put:new=1", fresh);
}

test "data raft apply store migrates a plaintext projection with encrypted snapshots" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    const recipient_root = try std.fs.path.join(a, &.{ root, "recipient" });
    defer a.free(recipient_root);
    try tmp.dir.writeFile(io, .{ .sub_path = "keys.json", .data =
        \\{"active":"k","keys":[{"id":"k","key":"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"}]}
    });
    const key_path = try tmp.dir.realPathFileAlloc(io, "keys.json", a);
    defer a.free(key_path);
    const transfer: @import("antfly_local_sources").common_config.primary_key_policy.SnapshotKeyring = .{ .scope = @splat(0x71), .keyring_path = key_path };
    const group = 31;
    const marker = "legacy-projection-row";
    const plaintext = blk: {
        var legacy = try ApplyStore.init(a, .{ .root_dir = root, .io = io });
        defer legacy.deinit();
        try std.testing.expect(try legacy.seedGroupSnapshotIfAbsent(a, group, 1, .{ .start = "a", .end = "z" }, &.{.{ .key = "doc", .value = marker }}));
        break :blk try legacy.snapshotBuilder().buildSnapshot(a, group);
    };
    defer a.free(plaintext);
    var sender = try ApplyStore.initNodeWithSnapshot(a, .{ .root_dir = root, .io = io }, null, transfer);
    defer sender.deinit();
    var recipient = try ApplyStore.initNodeWithSnapshot(a, .{ .root_dir = recipient_root, .io = io }, key_path, transfer);
    defer recipient.deinit();
    try std.testing.expectError(error.InvalidEncryptedBackup, sender.installSnapshot(a, group, 0, plaintext));
    try std.testing.expectError(error.InvalidEncryptedBackup, recipient.installSnapshot(a, group, 0, plaintext));
    const encrypted = try sender.snapshotBuilder().buildSnapshot(a, group);
    defer a.free(encrypted);
    try std.testing.expect(std.mem.indexOf(u8, encrypted, marker) == null);
    try recipient.installSnapshot(a, group, 0, encrypted);
    const rows = try recipient.groupState(a, group);
    defer shard_state_store.freeGroupStateEntries(a, rows);
    try std.testing.expectEqual(@as(usize, 1), rows.len);
    try std.testing.expectEqualStrings(marker, rows[0].value);
    try std.testing.expect(sender.batchShard(group).stores.get(group).?.backend.backend.options.wal_protection == null);
    try std.testing.expect(recipient.batchShard(group).stores.get(group).?.backend.backend.options.wal_protection != null);
}

test "data raft apply store persists batches across reopen with rotating voter keys and requires its sentinel" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    const cfg: ApplyStoreConfig = .{ .root_dir = root, .io = io };
    try tmp.dir.writeFile(io, .{ .sub_path = "old.json", .data =
        \\{"active":"old","keys":[{"id":"old","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });
    try tmp.dir.writeFile(io, .{ .sub_path = "rolling.json", .data =
        \\{"active":"new","keys":[{"id":"old","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"},{"id":"new","key":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}]}
    });
    const old = try tmp.dir.realPathFileAlloc(io, "old.json", a);
    defer a.free(old);
    const rolling = try tmp.dir.realPathFileAlloc(io, "rolling.json", a);
    defer a.free(rolling);
    const transfer: @import("antfly_local_sources").common_config.primary_key_policy.SnapshotKeyring = .{ .scope = @splat(0x71), .keyring_path = rolling };
    const batch = try replication_apply.encodeCommittedEntries(a, &.{.{
        .term = 3,
        .index = 14,
        .entry_type = .normal,
        .data = @constCast("put:row=projection"),
    }});
    defer a.free(batch);
    {
        var store = try ApplyStore.initNodeWithSnapshot(a, cfg, old, transfer);
        defer store.deinit();
        try store.snapshotBuilder().applyBatch(.{ .group_id = 31, .commit_index = 14, .entries_bytes = batch });
    }

    // Model an interrupted restore before the root sentinel was copied.
    try tmp.dir.rename("data-apply-store", tmp.dir, "saved-sentinel", io);
    try tmp.dir.writeFile(io, .{ .sub_path = "snapshot-spool/pending", .data = "pending" });
    try std.testing.expectError(error.FileNotFound, ApplyStore.init(a, cfg));
    try std.testing.expectError(error.FileNotFound, ApplyStore.initNodeWithSnapshot(a, cfg, null, transfer));
    try std.testing.expectError(error.FileNotFound, ApplyStore.initNodeWithSnapshot(a, cfg, rolling, transfer));
    try tmp.dir.createDir(io, "data-apply-store", .default_dir);
    try std.testing.expectError(error.InvalidManagedApplyIdentity, ApplyStore.initNodeWithSnapshot(a, cfg, null, transfer));
    try std.testing.expectError(error.LsmDirectoryKeyMissing, ApplyStore.initNodeWithSnapshot(a, cfg, rolling, transfer));
    var recover = cfg;
    recover.create_if_missing = false;
    try std.testing.expectError(error.InvalidManagedApplyIdentity, ApplyStore.initNodeWithSnapshot(a, recover, null, transfer));
    try tmp.dir.deleteDir(io, "data-apply-store");
    const pending = try tmp.dir.readFileAlloc(io, "snapshot-spool/pending", a, .limited(32));
    defer a.free(pending);
    try std.testing.expectEqualStrings("pending", pending);
    try tmp.dir.rename("saved-sentinel", tmp.dir, "data-apply-store", io);

    // A newly assigned group inherits the replacement key. Existing groups
    // and the sentinel must still authenticate with the predecessor.
    {
        var store = try ApplyStore.initNodeWithSnapshot(a, cfg, rolling, transfer);
        defer store.deinit();
        try std.testing.expectEqual(@as(u64, 14), (try store.latestBatch(31)).?.commit_index);
        try store.snapshotBuilder().applyBatch(.{ .group_id = 95, .commit_index = 14, .entries_bytes = batch });
    }
    {
        var store = try ApplyStore.initNodeWithSnapshot(a, cfg, old, transfer);
        defer store.deinit();
        try std.testing.expectEqual(@as(u64, 14), (try store.latestBatch(31)).?.commit_index);
        try std.testing.expectError(error.Unavailable, store.latestBatch(95));
    }
    var store = try ApplyStore.initNodeWithSnapshot(a, cfg, rolling, transfer);
    defer store.deinit();
    for ([_]u64{ 31, 95 }) |group| {
        try std.testing.expectEqual(@as(u64, 14), (try store.latestBatch(group)).?.commit_index);
        try std.testing.expect(store.batchShard(group).stores.get(group).?.backend.backend.options.wal_protection != null);
    }
}

test "data raft apply store managed snapshot seals spool and logical export for an independent recipient" {
    try testManagedSnapshotTransfer(.raft);
    try testManagedSnapshotTransfer(.quepaxa);
}

fn inspectTestTransfer(backend: @import("../../storage/replica_protection.zig").Backend, options: apply_snapshot.RetainedCheckpoint.Options, cut: u64, bytes: []const u8, witness: []const u8) !apply_snapshot.RetainedCheckpoint {
    var checkpoint = try apply_snapshot.RetainedCheckpoint.begin(std.testing.allocator, std.testing.io, backend, options);
    errdefer checkpoint.deinit();
    var reader: std.Io.Reader = .fixed(bytes);
    try checkpoint.verifyTransfer(31, cut, 2, &reader, witness, bytes.len);
    try checkpoint.requireStable(false);
    return checkpoint;
}

fn testManagedSnapshotTransfer(backend: @import("../../storage/replica_protection.zig").Backend) !void {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(base);
    const sender_root = try std.fs.path.join(a, &.{ base, "sender" });
    defer a.free(sender_root);
    const recipient_root = try std.fs.path.join(a, &.{ base, "recipient" });
    defer a.free(recipient_root);
    try tmp.dir.writeFile(io, .{ .sub_path = "keys.json", .data =
        \\{"active":"k","keys":[{"id":"k","key":"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"}]}
    });
    const key_path = try tmp.dir.realPathFileAlloc(io, "keys.json", a);
    defer a.free(key_path);
    var ring = @import("antfly_local_sources").common_secret_keyring.Keyring{ .alloc = a, .io = io, .path = key_path };
    const authority: apply_snapshot.Authority = .{ .scope = @splat(0x71), .provider = ring.provider() };
    const transfer: @import("antfly_local_sources").common_config.primary_key_policy.SnapshotKeyring = .{ .scope = authority.scope, .keyring_path = key_path };
    var sender = try ApplyStore.initNodeWithSnapshot(a, .{ .root_dir = sender_root, .io = io }, key_path, transfer);
    defer sender.deinit();
    try tmp.dir.writeFile(io, .{ .sub_path = "recipient.json", .data =
        \\{"active":"k","keys":[{"id":"k","key":"dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd"}]}
    });
    const recipient_key = try tmp.dir.realPathFileAlloc(io, "recipient.json", a);
    defer a.free(recipient_key);
    var recipient_ring = @import("antfly_local_sources").common_secret_keyring.Keyring{ .alloc = a, .io = io, .path = recipient_key };
    var receiver = try ApplyStore.initNodeWithSnapshot(a, .{ .root_dir = recipient_root, .io = io }, recipient_key, transfer);
    defer receiver.deinit();
    const marker = "private-raft-snapshot-document-9b21";
    const data = try a.alloc(u8, 600 * 1024);
    defer a.free(data);
    // A real incompressible run exceeds the receiver's allocation budget.
    var random = std.Random.DefaultPrng.init(31);
    random.random().bytes(data);
    @memcpy(data[240000..][0..marker.len], marker);
    try std.testing.expect(try sender.seedGroupSnapshotIfAbsent(a, 31, 1, .{ .start = "a", .end = "z" }, &.{.{ .key = "doc", .value = data }}));
    const direct = try sender.snapshotBuilder().buildSnapshot(a, 31);
    defer a.free(direct);
    try std.testing.expect(std.mem.indexOf(u8, direct, marker) == null);
    const prepared = (try sender.prepareSnapshotHandle(31, 0)).?;
    defer prepared.destroy();
    const file = try prepared.materializeFile(a);
    defer a.free(file.path);
    defer a.free(file.application_manifest);
    try std.testing.expect(snapshot_files.canLink(try std.Io.Dir.cwd().statFile(io, file.path, .{ .follow_symlinks = false })));
    const spooled = try std.Io.Dir.cwd().readFileAlloc(io, file.path, a, .limited(1 << 20));
    defer a.free(spooled);
    try std.testing.expectEqual(file.size, spooled.len);
    try std.testing.expect(std.mem.indexOf(u8, spooled, marker) == null);
    try std.testing.expect(!std.mem.eql(u8, direct, spooled));
    var admitted = try receiver.openSnapshotForInstall(a, 31, 0, direct);
    defer admitted.deinit(a);
    try std.testing.expect(std.mem.indexOf(u8, admitted.bytes, marker) != null);
    try std.testing.expectError(error.InvalidEncryptedBackup, receiver.installSnapshot(a, 31, 0, admitted.bytes));
    try std.testing.expectError(error.CorruptInput, receiver.installSnapshot(a, 32, 0, direct));
    try std.testing.expectError(error.CorruptInput, receiver.installSnapshot(a, 31, 1, direct));
    const other_scope: apply_snapshot.Authority = .{ .scope = @splat(0x72), .provider = authority.provider };
    try std.testing.expectError(error.CorruptInput, other_scope.open(a, 31, 0, direct));
    const other_key: apply_snapshot.Authority = .{ .scope = authority.scope, .provider = recipient_ring.provider() };
    try std.testing.expectError(error.CorruptInput, other_key.open(a, 31, 0, direct));
    const pos = spooled.len - 2;
    spooled[pos] ^= 1;
    try std.testing.expectError(error.InvalidEncryptedBackup, receiver.installSnapshot(a, 31, 0, spooled));
    spooled[pos] ^= 1;
    try std.testing.expectError(error.EndOfStream, receiver.installSnapshot(a, 31, 0, spooled[0 .. spooled.len - 1]));
    const trailing = try std.mem.concat(a, u8, &.{ spooled, "extra" });
    defer a.free(trailing);
    try std.testing.expectError(error.InvalidEncryptedBackup, receiver.installSnapshot(a, 31, 0, trailing));
    try std.testing.expect((try receiver.latestBatch(31)) == null);
    try receiver.installSnapshot(a, 31, 0, spooled);
    const installed = try receiver.groupState(a, 31);
    defer shard_state_store.freeGroupStateEntries(a, installed);
    try std.testing.expectEqual(@as(usize, 1), installed.len);
    try std.testing.expectEqualSlices(u8, data, installed[0].value);
    const source_store = sender.batchShard(31).stores.get(31).?;
    const target_store = receiver.batchShard(31).stores.get(31).?;
    try std.testing.expect(!std.mem.eql(u8, &source_store.backend.backend.options.wal_protection.?.scope_id, &target_store.backend.backend.options.wal_protection.?.scope_id));

    // Join a real authenticated native checkpoint receipt to its exact
    // projection. This binary still rejects activation of the future barrier.
    const cut: u64 = 5;
    const batch = try replication_apply.encodeCommittedEntries(a, &.{.{ .term = 2, .index = cut, .entry_type = .normal, .data = @constCast("put:after=latest") }});
    defer a.free(batch);
    try sender.snapshotBuilder().applyBatch(.{ .group_id = 31, .commit_index = cut, .entries_bytes = batch });
    const with_native = (try sender.prepareSnapshotHandle(31, cut)).?;
    defer with_native.destroy();
    const wire_format = @import("../../raft/storage/native_snapshot.zig");
    const required = @import("../../common/data_raft_protocol.zig").native_managed_snapshot_protocol_version;
    const Native = struct {
        capture: wire_format.Capture,
        receipt: ?wire_format.StreamReceipt = null,
        fail_after_write: bool = false,
        fn write(ptr: *anyopaque, out: *std.Io.Writer, cancelled: *const std.atomic.Value(bool)) anyerror!void {
            const context: *@This() = @ptrCast(@alignCast(ptr));
            context.receipt = try context.capture.writeWithReceipt(out, .fromAtomic(cancelled));
            if (context.fail_after_write) return error.SnapshotBuildCancelled;
        }
        fn witness(ptr: *anyopaque, alloc: std.mem.Allocator, offset: u64, size: u64) anyerror![]u8 {
            const context: *@This() = @ptrCast(@alignCast(ptr));
            const value: wire_format.MaterializationWitness = .{ .native_offset = offset, .native_size = size - offset, .stream = context.receipt orelse return error.InvalidSnapshot };
            try value.validate(size);
            return std.json.Stringify.valueAlloc(alloc, value, .{});
        }
        fn close(_: *anyopaque) void {}
    };
    var capture = Native{ .capture = .{
        .alloc = a,
        .io = io,
        .identity = .{ .group_id = 31, .namespace = @splat(0), .through_index = cut, .native_term = 2, .native_index = cut, .origin = .{
            .physical_root_incarnation = 7,
            .namespace = null,
            .authority = null,
            .applied = .{ .term = 2, .index = cut },
            .schema_header = null,
            .transaction_directory = null,
            .schema_outcomes = null,
        } },
        .primary = .{ .lsm = try source_store.backend.backend.pinNativeCheckpoint() },
        .activated_protocol = required,
    } };
    defer capture.capture.deinit();
    with_native.requires_native = true;
    try with_native.attachNative(.{ .ptr = &capture, .group_id = 31, .applied_index = cut, .size = try capture.capture.encodedSize(), .byte_range = .{ .start = "a", .end = "z" }, .write = Native.write, .application_manifest = Native.witness, .deinit = Native.close });
    try std.testing.expectError(error.UnsupportedSnapshotFormat, with_native.materializeFile(a));
    {
        const protocol = @import("../../common/data_raft_protocol.zig");
        with_native.group_protocol_version = protocol.quepaxa_generation_successor_decoder_version;
        try std.testing.expectError(error.UnsupportedSnapshotFormat, with_native.materializeFile(a));
        with_native.native.?.application_manifest = null;
        defer with_native.native.?.application_manifest = Native.witness;
        for ([_]u16{ protocol.raft_portable_native_snapshot_protocol_version, protocol.statement_version }) |directory_marker| {
            with_native.group_protocol_version = directory_marker;
            try std.testing.expectError(error.InvalidSnapshot, with_native.materializeFile(a));
        }
    }
    with_native.group_protocol_version = required;
    capture.fail_after_write = true;
    try std.testing.expectError(error.SnapshotBuildCancelled, with_native.materializeFile(a));
    capture.fail_after_write = false;
    {
        var dir = try std.Io.Dir.cwd().openDir(io, std.fs.path.dirname(file.path).?, .{ .iterate = true });
        defer dir.close(io);
        var it = dir.iterate();
        const only_file = (try it.next(io)) orelse return error.FileNotFound;
        try std.testing.expectEqualStrings(std.fs.path.basename(file.path), only_file.name);
        try std.testing.expect((try it.next(io)) == null);
    }
    const native_file = try with_native.materializeFile(a);
    defer a.free(native_file.path);
    defer a.free(native_file.application_manifest);
    const wire = try std.Io.Dir.cwd().readFileAlloc(io, native_file.path, a, .limited(4 << 20));
    defer a.free(wire);
    try std.testing.expect(std.mem.indexOf(u8, wire, wire_format.managed_magic) == null);
    try std.testing.expect(std.mem.indexOf(u8, native_file.application_manifest, "native_replica_stream") == null);
    var native_input = try receiver.openSnapshotForInstall(a, 31, cut, wire);
    defer native_input.deinit(a);
    const opened = native_input.protected.?;
    const logical = try shard_state_store.GroupStateSnapshotStream.init(native_input.bytes);
    try std.testing.expect(std.mem.startsWith(u8, logical.native_primary.?, wire_format.managed_magic));
    try std.testing.expectError(error.UnsupportedSnapshotFormat, native_input.install(a, null));
    var clear_receipt = try opened.openWitness(a, native_file.application_manifest);
    defer clear_receipt.deinit(a);
    const receipt = try record_reader.parseFromSlice(wire_format.MaterializationWitness, a, clear_receipt.bytes, .{});
    defer receipt.deinit();
    try std.testing.expectEqualDeep(capture.receipt.?, receipt.value.stream);
    try std.testing.expectError(error.InvalidSnapshot, receipt.value.requireFor(31, cut, 1, opened.bytes.len));
    try std.testing.expectError(error.CorruptInput, admitted.protected.?.openWitness(a, native_file.application_manifest));
    const retained_ref: [32]u8 = @splat(0x41);
    const consensus = raft_storage_mod.snapshot_payload_store;
    const consensus_root = try std.fs.path.join(a, &.{ base, "consensus" });
    defer a.free(consensus_root);
    const consensus_keys = consensus.Keyring{ .owner = "consensus/group-31/replica-2", .keyring_path = recipient_key };
    const source_artifact = try raft_storage_mod.file_snapshot_artifact.FileSnapshotArtifact.createWithApplicationManifest(a, io, native_file.path, native_file.size, native_file.application_manifest);
    defer source_artifact.deinit();
    const durable_receipt = try consensus.writeArtifact(a, io, consensus_root, cut, 2, source_artifact, consensus_keys);
    var pin = try consensus.RetentionTarget.init(a, io, consensus_root, retained_ref);
    defer pin.deinit();
    try pin.pinWithKeyring(consensus_root, durable_receipt, .copy, consensus_keys);
    var retained = try pin.finish(a);
    defer retained.deinit(a);
    const recovered = try consensus.readPayload(a, io, consensus_root, cut, 2, consensus_keys);
    defer a.free(recovered);
    var evidence: ApplyStore.RetainedEvidence = .{ .expected_reference = retained_ref, .expected_term = 2, .retained = retained };
    var unactivated = try consensus.openRetainedWithKeyring(a, io, consensus_root, retained_ref, retained.identity, consensus_keys);
    defer unactivated.deinit();
    try std.testing.expectError(error.UnsupportedSnapshotFormat, authority.verifyRetainedWitness(a, 31, logical.byte_range, evidence, &unactivated, .{}));
    try std.testing.expectError(error.InvalidGroupStateSnapshot, receiver.openNativeTransfer(a, 31, cut, recovered, .{ .retained = evidence }));
    try testActivatedSourceReceipt(a, io, base, &receiver, authority, consensus_keys, opened.bytes, logical, receipt.value, null);
    const donor = try sender.managed_keys.?.directory(a, 31);
    defer a.free(donor.owner);
    try testLargeNativeProjection(a, io, base, &receiver, authority, logical, &capture.capture, donor);
    evidence.expected_reference[0] ^= 1;
    try std.testing.expectError(error.InvalidSnapshotRetention, receiver.openNativeTransfer(a, 31, cut, wire, .{ .retained = evidence }));
    evidence.expected_reference = retained_ref;
    evidence.retained.digest[0] ^= 1;
    try std.testing.expectError(error.InvalidSnapshotRetention, receiver.openNativeTransfer(a, 31, cut, wire, .{ .retained = evidence }));
    // A valid scoped payload alone does not qualify a donor-bound primary.
    const audit_options: apply_snapshot.RetainedCheckpoint.Options = .{
        .journal = recipient_key,
        .transfer = .{ .keyring = key_path, .scope = authority.scope },
    };
    try std.testing.expectError(error.CorruptInput, inspectTestTransfer(backend, audit_options, cut, wire, native_file.application_manifest));
    // Capture both physical stores under different historical transfer keys.
    // The payload and witness continue using the active key.
    const archive_root = try std.fs.path.join(a, &.{ base, "archive" });
    defer a.free(archive_root);
    var archive_key = donor;
    archive_key.owner = "group-31-frozen";
    var archive = try lsm_backend.Backend.open(a, archive_root, .{ .directory_key = archive_key });
    defer archive.close();
    try archive.ingestSortedTableEntries(&.{.{ .key = "old-row", .value = "previous" }});
    const ns: @import("antfly_local_sources").storage_db_doc_identity.Namespace = .{ .table_id = 21, .shard_id = 31, .range_id = 23 };
    @import("antfly_local_sources").storage_db_doc_identity.encodeNamespace(&capture.capture.identity.namespace, ns);
    capture.capture.identity.origin.?.namespace = ns;
    capture.capture.identity.frozen_base = .{ .scope = @splat(1), .population = @splat(2), .content = @splat(3), .rows = 1, .namespace = ns };
    capture.capture.archive = .{ .primary = .{ .lsm = try archive.pinNativeCheckpoint() }, .owner = &archive, .release = Native.close };
    defer {
        capture.capture.archive.?.primary.deinit();
        capture.capture.archive = null;
    }
    const active = "{\"active\":\"k\",\"keys\":[{\"id\":\"k\",\"key\":\"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc\"}";
    const primary_entry = ",{\"id\":\"primary\",\"key\":\"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\"}";
    const frozen_entry = ",{\"id\":\"frozen\",\"key\":\"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb\"}";
    try tmp.dir.writeFile(io, .{ .sub_path = "keys.json", .data = active ++ primary_entry ++ frozen_entry ++ "]}" });
    var primary_ring = ring;
    primary_ring.wrapping_key_id = "primary";
    var frozen_ring = ring;
    frozen_ring.wrapping_key_id = "frozen";
    var scope: apply_snapshot.Authority.PortableNativeScope = undefined;
    var destination = try authority.transferNativeKeys(io, 31, cut, true, &scope, backend);
    destination.primary.provider = primary_ring.provider();
    destination.frozen.?.provider = frozen_ring.provider();
    try capture.capture.makePortable(.{ .primary = donor, .frozen = archive_key }, destination);
    with_native.native.?.size = try capture.capture.encodedSize();
    var portable: std.Io.Writer.Allocating = .init(a);
    defer portable.deinit();
    const proof = try with_native.writeProtectedTo(a, authority, &portable.writer);
    defer a.free(proof);
    if (backend == .raft) {
        const transfer_keys = audit_options.transfer.?;
        // The portable stores are sealed, but this synthetic projection
        // still lacks the activated Raft directory protocol marker.
        var missing = try apply_snapshot.RetainedCheckpoint.beginRaftTransfer(a, io, transfer_keys);
        defer missing.deinit();
        var stream: std.Io.Reader = .fixed(portable.written());
        try std.testing.expectError(error.UnsupportedSnapshotFormat, missing.verifyTransfer(31, cut, 2, &stream, proof, portable.written().len));
        try std.testing.expectError(error.InvalidSnapshot, missing.report(false));

        var image = try authority.open(a, 31, cut, portable.written());
        defer image.deinit(a);
        var clear = try image.openWitness(a, proof);
        defer clear.deinit(a);
        const witness = try std.json.parseFromSlice(wire_format.MaterializationWitness, a, clear.bytes, .{});
        defer witness.deinit();
        const projection = try shard_state_store.GroupStateSnapshotStream.init(image.bytes);
        try testActivatedSourceReceipt(a, io, base, &receiver, authority, consensus_keys, image.bytes, projection, witness.value, transfer_keys);
    }
    try std.testing.expectError(error.CorruptInput, inspectTestTransfer(if (backend == .raft) .quepaxa else .raft, audit_options, cut, portable.written(), proof));
    var verified = try inspectTestTransfer(backend, audit_options, cut, portable.written(), proof);
    defer verified.deinit();
    const report = (try verified.report(false)).?;
    try std.testing.expectEqual(cut, report.index);
    try std.testing.expectEqualSlices(u8, &std.fmt.bytesToHex(authority.scope, .lower), &report.transfer_scope);
    try std.testing.expectEqualStrings("k", report.payload_key_id);
    try std.testing.expectEqualStrings("k", report.witness_key_id.?);
    const descriptors = report.transfer_dependencies;
    try std.testing.expectEqualStrings(destination.primary.owner, descriptors.primary.?.member);
    try std.testing.expectEqualStrings(destination.frozen.?.owner, descriptors.frozen.?.member);
    try std.testing.expectEqualStrings("antfly/directory-primary-key/v1", descriptors.frozen.?.scope);
    try std.testing.expectEqualStrings("antfly/data-raft/apply-snapshot/v1", descriptors.payload.scope);
    try std.testing.expectEqualStrings(apply_snapshot.Authority.witness_scope, descriptors.witness.?.scope);
    try std.testing.expect(std.mem.endsWith(u8, descriptors.witness.?.member, &report.transfer_materialization));
    try std.testing.expectEqualStrings("primary", report.primary_key_id.?);
    try std.testing.expectEqualStrings("frozen", report.frozen_key_id.?);
    try std.testing.expectEqualStrings(report.transfer_ciphers.payload.envelope_cipher, report.transfer_ciphers.witness.?);
    {
        const suites = report.transfer_ciphers;
        for ([_]@TypeOf(suites.primary.?){ suites.primary.?, suites.frozen.? }) |snapshot| {
            try std.testing.expect(snapshot.runs > 0);
            try std.testing.expectEqual(snapshot.runs, snapshot.aes256_gcm_runs);
        }
    }
    try std.testing.expectError(error.CorruptInput, inspectTestTransfer(backend, audit_options, cut, portable.written(), native_file.application_manifest));
    for ([_][]const u8{ active ++ primary_entry ++ "]}", active ++ frozen_entry ++ "]}" }) |incomplete| {
        try tmp.dir.writeFile(io, .{ .sub_path = "keys.json", .data = incomplete });
        try std.testing.expectError(error.SourceFileChanged, verified.report(false));
        try std.testing.expectError(error.Unavailable, inspectTestTransfer(backend, audit_options, cut, portable.written(), proof));
    }
}

fn testLargeNativeProjection(a: std.mem.Allocator, io: std.Io, base: []const u8, receiver: *ApplyStore, authority: apply_snapshot.Authority, logical: shard_state_store.GroupStateSnapshotStream, capture: *@import("../../raft/storage/native_snapshot.zig").Capture, donor: lsm_backend.DirectoryKey) !void {
    const receipts = @import("raft_return_receipts.zig");
    const Fixture = struct {
        fn write(w: *std.Io.Writer, key: []const u8, value: []const u8) !void {
            try w.writeByte(1);
            try w.writeInt(u32, @intCast(key.len), .little);
            try w.writeAll(key);
            try w.writeInt(u32, @intCast(value.len), .little);
            try w.writeAll(value);
        }

        fn entry(id: usize, bytes: *[receipts.max_record_len]u8) []const u8 {
            const record: receipts.Record = .{ .index = id, .value = id, .outcome = @splat(0), .request_digest = @splat(@truncate(id)) };
            return record.encode(bytes);
        }
    };
    const count = 16_384;
    const cut = count + 1;
    const group = capture.identity.group_id;
    // Hold the captured primary fixed while the consensus cut advances.
    const previous = capture.identity.through_index;
    capture.identity.through_index = cut;
    defer capture.identity.through_index = previous;
    var output: std.Io.Writer.Allocating = .init(a);
    defer output.deinit();
    var sealed = try authority.start(a, io, group, cut, &output.writer);
    defer sealed.stream.deinit(a);
    const w = &sealed.stream.interface;
    try w.writeAll(logical.encoded[0..logical.controls_pos]);
    const key = try shard_state_store.groupRaftBatchProtocolKeyAlloc(a, group);
    defer a.free(key);
    var version: [2]u8 = undefined;
    std.mem.writeInt(u16, &version, @import("../../common/data_raft_protocol.zig").native_managed_snapshot_protocol_version, .little);
    try Fixture.write(w, key, &version);
    var hash = receipts.Stream.init();
    var bytes: [receipts.max_record_len]u8 = undefined;
    for (1..cut) |id| try hash.add(cut, &receipts.keyFor(id), Fixture.entry(id, &bytes));
    const manifest: receipts.Manifest = .{ .plan = @splat(1), .cut = cut, .count = count, .identified = true, .digest = hash.finish() };
    var raw: [receipts.Manifest.max_encoded_len]u8 = undefined;
    try Fixture.write(w, receipts.manifest_key, manifest.encode(&raw));
    for (1..cut) |id| try Fixture.write(w, &receipts.keyFor(id), Fixture.entry(id, &bytes));
    try w.writeByte(0);
    try w.writeInt(u64, try capture.encodedSize(), .little);
    const offset = sealed.stream.plaintextSize();
    const receipt = try capture.writeWithReceipt(w, .none);
    try sealed.stream.finish();

    const budget = try a.alloc(u8, 1024 * 1024);
    defer a.free(budget);
    try std.testing.expect(offset > 2 * budget.len);
    var bounded = std.heap.FixedBufferAllocator.init(budget);
    errdefer std.debug.print("receipt history reader used {d} of {d} bytes\n", .{ bounded.end_index, budget.len });
    var transfer = try receiver.openNativeTransfer(bounded.allocator(), group, cut, output.written(), .live);
    defer transfer.deinit();
    const reader = transfer.reader;
    try std.testing.expect(reader.state.control_replay != null);
    try std.testing.expectEqual(logical.controls_pos, reader.state.encoded.len);
    try std.testing.expectError(error.InvalidSnapshot, reader.verifiedProjection());
    // Exercise the real recipient writer across the 256 KiB frame
    // boundary. Its page batch and manifest use the staging allocator,
    // separate from the capped transport reader.
    const native = @import("../../raft/storage/native_snapshot.zig");
    const local = @import("antfly_local_sources");
    const stage = try std.fs.path.join(a, &.{ base, "replay-checkpoint" });
    defer a.free(stage);
    const recipient = try receiver.managed_keys.?.directory(a, group);
    defer a.free(recipient.owner);
    const mode: native.Extraction = .{ .managed = .{
        .activated_protocol = try reader.state.batchProtocolVersion(group),
        .keys = .{ .primary = donor },
        .destination = .{ .primary = recipient },
    } };
    const digest = try native.extractStream(a, io, reader, stage, mode, .none);
    try std.testing.expectEqualSlices(u8, &receipt.footer_digest, &digest);
    const current = try std.fs.path.join(a, &.{ stage, local.storage_db_core.primary_lsm_checkpoint_directory_name });
    defer a.free(current);
    const report = try local.storage_db_native_backup.verifyManagedPrimaryCheckpoint(a, io, current, recipient, std.math.maxInt(u64));
    defer a.free(report);
    try std.testing.expect(report.len > 0);
    try std.testing.expectError(error.CorruptInput, local.storage_db_native_backup.verifyManagedPrimaryCheckpoint(a, io, current, donor, std.math.maxInt(u64)));
    const state = try reader.verifiedProjection();
    try std.testing.expectEqualDeep(manifest, reader.projection_summary.return_manifest.?);
    try std.testing.expectEqual(try state.batchProtocolVersion(group), reader.projection_summary.protocol_version);
    try shard_state_store.validateGroupStateSnapshotStream(a, group, state);
    const target_path = try std.fmt.allocPrintSentinel(a, "{s}/replay-target", .{base}, 0);
    defer a.free(target_path);
    var target = try docstore.DocStore.open(a, target_path.ptr, .{});
    defer target.close();
    const primary_path = try std.fmt.allocPrintSentinel(a, "{s}/replay-source", .{base}, 0);
    defer a.free(primary_path);
    var primary = try docstore.DocStore.open(a, primary_path.ptr, .{});
    defer primary.close();
    // A primary sync error after staging the projection cannot expose the
    // new cut. The transient preparation must release the old generation.
    const RefuseSeal = struct {
        fn fail(ctx: *anyopaque) !void {
            const count_ptr: *usize = @ptrCast(@alignCast(ctx));
            count_ptr.* += 1;
            return error.InputOutput;
        }
    };
    var attempts: usize = 0;
    const original = try receiver.latestBatch(group);
    try std.testing.expectError(error.InputOutput, transfer.installStaged(a, &primary, .{ .context = &attempts, .finish = RefuseSeal.fail }));
    try std.testing.expectEqual(1, attempts);
    try std.testing.expectEqualDeep(original, try receiver.latestBatch(group));

    try shard_state_store.installNativeSnapshotStreamIntoEmptyStore(&target, a, group, state, &primary, &.{});
    var txn = try target.beginReadTxn();
    defer txn.abort();
    var recovered = receipts.Stream.init();
    for (1..cut) |id| {
        const k = receipts.keyFor(id);
        try recovered.add(cut, &k, try txn.get(&k));
    }
    try recovered.validate(manifest);
}

fn expectNativeBytes(reader: *apply_snapshot.NativeInput, expected: []const u8) !void {
    try std.testing.expectEqual(expected.len, reader.size);
    var bytes: [4093]u8 = undefined;
    defer std.crypto.secureZero(u8, &bytes);
    var offset: usize = 0;
    while (offset < expected.len) {
        // Split both the replayed identity and the underlying AEAD frames.
        const n = @min(expected.len - offset, if (offset == 0) @as(usize, 7) else bytes.len);
        try reader.read(bytes[0..n]);
        try std.testing.expectEqualSlices(u8, expected[offset..][0..n], bytes[0..n]);
        offset += n;
    }
}

fn testInnerTransferAudit(base: []const u8, source: anytype, keys: raft_storage_mod.snapshot_payload_store.Keyring, transfer: apply_snapshot.RetainedCheckpoint.Transfer, group: u64, cut: u64, term: u64) !void {
    const rotation = @import("../../raft/storage/snapshot_rotation.zig");
    const store = raft_storage_mod.snapshot_payload_store;
    const t = std.testing;
    const a = t.allocator;
    const io = t.io;
    const dir = try std.fs.path.join(a, &.{ base, "inner-only" });
    defer a.free(dir);
    const receipt = try store.writeArtifact(a, io, dir, cut, term, source, null);
    const path = try store.pathAlloc(a, dir, cut, term);
    defer a.free(path);
    const bytes = try std.Io.Dir.cwd().readFileAlloc(io, path, a, .limited(4 << 20));
    defer a.free(bytes);
    const input: rotation.InnerInput = .{ .path = path, .group = group, .index = cut, .term = term, .max_bytes = bytes.len, .transfer = transfer };
    const json = try rotation.verifyInner(a, io, input);
    defer a.free(json);
    const parsed = try std.json.parseFromSlice(std.json.Value, a, json, .{});
    defer parsed.deinit();
    const report = parsed.value.object;
    try t.expectEqualStrings("raft_snapshot_transfer", report.get("format").?.string);
    try t.expect(!report.get("outer_protected").?.bool);
    try t.expectEqual(@as(i64, @intCast(group)), report.get("group").?.integer);
    try t.expectEqual(@as(i64, @intCast(cut)), report.get("index").?.integer);
    try t.expectEqual(@as(i64, @intCast(term)), report.get("term").?.integer);
    try t.expectEqual(@as(i64, @intCast(bytes.len)), report.get("size_bytes").?.integer);
    var sha256: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(bytes, &sha256, .{});
    try t.expectEqualStrings(&std.fmt.bytesToHex(sha256, .lower), report.get("sha256").?.string);
    try t.expectEqualStrings(&std.fmt.bytesToHex(receipt.digest, .lower), report.get("digest").?.string);
    try t.expectEqualStrings("k", report.get("payload_key_id").?.string);
    try t.expectEqualStrings("k", report.get("witness_key_id").?.string);
    try t.expectEqualStrings("primary", report.get("primary_key_id").?.string);
    try t.expectEqualStrings("frozen", report.get("frozen_key_id").?.string);
    for ([_][]const u8{ "owner", "key_id", "key_dependency", "cipher", "ciphertext_digest", "changed", "native_return" }) |field| {
        try t.expect(!report.contains(field));
    }

    var bad = input;
    bad.max_bytes -= 1;
    try t.expectError(error.SnapshotPayloadTooLarge, rotation.verifyInner(a, io, bad));
    bad = input;
    bad.group += 1;
    try t.expectError(error.CorruptInput, rotation.verifyInner(a, io, bad));
    bad = input;
    bad.transfer.scope[0] ^= 1;
    try t.expectError(error.CorruptInput, rotation.verifyInner(a, io, bad));
    bad = input;
    bad.term += 1;
    try t.expectError(error.SnapshotPayloadIdentityMismatch, rotation.verifyInner(a, io, bad));

    // Even the same authenticated payload and witness cannot change which
    // outer owner the caller is verifying.
    try t.expectError(error.UnsupportedSnapshotPayloadVersion, rotation.run(a, io, .{
        .path = path,
        .owner = keys.owner,
        .keyring = keys.keyring_path,
        .replacement = null,
        .index = cut,
        .term = term,
        .max_bytes = bytes.len,
    }));
    const wrapped = try std.fs.path.join(a, &.{ base, "wrapped" });
    defer a.free(wrapped);
    _ = try store.writeArtifact(a, io, wrapped, cut, term, source, keys);
    bad = input;
    bad.path = try store.pathAlloc(a, wrapped, cut, term);
    defer a.free(bad.path);
    bad.max_bytes = 4 << 20;
    try t.expectError(error.UnsupportedSnapshotPayloadVersion, rotation.verifyInner(a, io, bad));
}

/// Model activation over the producer's real captured bytes. Include the
/// portable Raft marker only after rewrapping both native stores.
fn testActivatedSourceReceipt(a: std.mem.Allocator, io: std.Io, base: []const u8, receiver: *ApplyStore, authority: apply_snapshot.Authority, keys: raft_storage_mod.snapshot_payload_store.Keyring, projection: []const u8, logical: shard_state_store.GroupStateSnapshotStream, original: @import("../../raft/storage/native_snapshot.zig").MaterializationWitness, transfer: ?apply_snapshot.RetainedCheckpoint.Transfer) !void {
    const consensus = raft_storage_mod.snapshot_payload_store;
    const group = original.stream.identity.group_id;
    const cut = original.stream.identity.through_index;
    const term = original.stream.identity.native_term;
    var output: std.Io.Writer.Allocating = .init(a);
    defer output.deinit();
    var sealed = try authority.start(a, io, group, cut, &output.writer);
    defer sealed.stream.deinit(a);
    const w = &sealed.stream.interface;
    try w.writeAll(projection[0..logical.controls_pos]);
    const key = try shard_state_store.groupRaftBatchProtocolKeyAlloc(a, group);
    defer a.free(key);
    try w.writeByte(1);
    try w.writeInt(u32, @intCast(key.len), .little);
    try w.writeAll(key);
    try w.writeInt(u32, 2, .little);
    const protocol = @import("../../common/data_raft_protocol.zig");
    try w.writeInt(u16, if (transfer != null) protocol.raft_portable_native_snapshot_protocol_version else protocol.native_managed_snapshot_protocol_version, .little);
    var witness = original;
    witness.native_offset += sealed.stream.plaintextSize() - logical.controls_pos;
    try w.writeAll(projection[logical.controls_pos..]);
    try sealed.stream.finish();
    const receipt_json = try std.json.Stringify.valueAlloc(a, witness, .{});
    defer a.free(receipt_json);
    const manifest = try authority.sealWitness(a, io, group, cut, sealed.materialization, receipt_json);
    defer a.free(manifest);
    const dir = try std.fs.path.join(a, &.{ base, "activated-peer" });
    defer a.free(dir);
    const source = struct {
        bytes: []const u8,
        manifest: []const u8,
        pub fn len(self: @This()) u64 {
            return self.bytes.len;
        }
        pub fn writeTo(self: @This(), writer: *std.Io.Writer) !void {
            try writer.writeAll(self.bytes);
        }
        pub fn applicationManifest(self: @This()) []const u8 {
            return self.manifest;
        }
    }{ .bytes = output.written(), .manifest = manifest };
    if (transfer) |settings| return testInnerTransferAudit(base, source, keys, settings, group, cut, term);
    const durable = try consensus.writeArtifact(a, io, dir, cut, term, source, keys);
    const ref: [32]u8 = @splat(9);
    var target = try consensus.RetentionTarget.init(a, io, dir, ref);
    defer target.deinit();
    try target.pinWithKeyring(dir, durable, .copy, keys);
    var retained = try target.finish(a);
    defer retained.deinit(a);
    var pinned = try consensus.openRetainedWithKeyring(a, io, dir, ref, retained.identity, keys);
    defer pinned.deinit();
    var evidence: apply_snapshot.RetainedEvidence = .{ .expected_reference = ref, .expected_term = term, .retained = retained };
    var verified = try authority.verifyRetainedWitness(a, group, logical.byte_range, evidence, &pinned, .{});
    defer verified.deinit();
    try std.testing.expectEqualDeep(witness, verified.value);
    const native = logical.native_primary.?;
    const budget = try a.alloc(u8, 512 * 1024);
    defer a.free(budget);
    // The complete cut cannot fit. This budget includes the 256 KiB frame,
    // the replayed identity, range, controls and materialization witness.
    try std.testing.expect(native.len > budget.len);
    var bounded = std.heap.FixedBufferAllocator.init(budget);
    errdefer std.debug.print("retained snapshot reader used {d} of {d} bytes\n", .{ bounded.end_index, budget.len });
    var reader = try receiver.openNativeTransfer(bounded.allocator(), group, cut, source.bytes, .{ .retained = evidence });
    defer reader.deinit();
    try std.testing.expectError(error.InvalidSnapshot, reader.reader.verifiedProjection());
    try std.testing.expectEqualDeep(original.stream.identity, reader.reader.expected);
    try expectNativeBytes(reader.reader, native);
    try std.testing.expectError(error.InvalidSnapshot, reader.reader.verifiedProjection());
    try reader.reader.finish(original.stream.footer_digest);
    const state = try reader.reader.verifiedProjection();
    try std.testing.expect(state.native_primary == null and state.hasNative());
    try std.testing.expectEqual(witness.native_offset, state.encoded.len);
    try std.testing.expectEqualDeep(logical.byte_range, state.byte_range);
    try std.testing.expectError(error.InvalidSnapshot, reader.reader.finish(original.stream.footer_digest));

    // Even a freshly sealed witness must describe this exact stream.
    var wrong_digest = witness;
    wrong_digest.stream.footer_digest[0] ^= 1;
    const mismatched = try std.json.Stringify.valueAlloc(a, wrong_digest, .{});
    defer a.free(mismatched);
    const sealed_false = try authority.sealWitness(a, io, group, cut, sealed.materialization, mismatched);
    defer a.free(sealed_false);
    var false_evidence = evidence;
    false_evidence.retained.application_manifest = sealed_false;
    var payload_hash = consensus.logicalHasher(cut, term, source.bytes.len, sealed_false);
    payload_hash.update(source.bytes);
    false_evidence.retained.digest = payload_hash.finalResult();
    var rejected = try receiver.openNativeTransfer(a, group, cut, source.bytes, .{ .retained = false_evidence });
    defer rejected.deinit();
    try expectNativeBytes(rejected.reader, native);
    try std.testing.expectError(error.InvalidSnapshot, rejected.reader.finish(original.stream.footer_digest));
    try std.testing.expectError(error.InvalidSnapshot, rejected.reader.verifiedProjection());
    try std.testing.expectError(error.InvalidSnapshot, rejected.reader.finish(wrong_digest.stream.footer_digest));

    // The native bytes are intact, but an invalid final outer tag must
    // never authorize a projection or admit a retry on this reader.
    const damaged = try a.dupe(u8, source.bytes);
    defer a.free(damaged);
    damaged[damaged.len - 1] ^= 1;
    var live = try receiver.openNativeTransfer(a, group, cut, damaged, .live);
    defer live.deinit();
    try expectNativeBytes(live.reader, native);
    try std.testing.expectError(error.InvalidEncryptedBackup, live.reader.finish(original.stream.footer_digest));
    try std.testing.expectError(error.InvalidSnapshot, live.reader.verifiedProjection());
    try std.testing.expectError(error.InvalidGroupStateSnapshot, authority.verifyRetainedWitness(a, group, .{ .start = "foreign", .end = "" }, evidence, &pinned, .{}));
    var wrong = authority;
    wrong.scope[0] ^= 1;
    try std.testing.expectError(error.CorruptInput, wrong.verifyRetainedWitness(a, group, logical.byte_range, evidence, &pinned, .{}));
    evidence.expected_term += 1;
    try std.testing.expectError(error.InvalidSnapshotRetention, authority.verifyRetainedWitness(a, group, logical.byte_range, evidence, &pinned, .{}));
}

test "data raft apply store authenticates a QuePaxa plaintext enrollment witness at the committed cut" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(base);
    try tmp.dir.writeFile(io, .{ .sub_path = "ring.json", .data =
        \\{"active":"k","keys":[{"id":"k","key":"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"}]}
    });
    const ring_path = try tmp.dir.realPathFileAlloc(io, "ring.json", a);
    defer a.free(ring_path);
    var ring: @import("antfly_local_sources").common_secret_keyring.Keyring = .{ .alloc = a, .io = io, .path = ring_path };
    const authority: apply_snapshot.Authority = .{ .scope = @splat(0x43), .provider = ring.provider() };
    const root = try std.fs.path.join(a, &.{ base, "target" });
    defer a.free(root);
    var target = try ApplyStore.initNodeWithSnapshot(a, .{ .root_dir = root, .io = io, .native_source_delegate = true }, ring_path, .{ .scope = authority.scope, .keyring_path = ring_path });
    defer target.deinit();
    const native_root = try std.fs.path.join(a, &.{ base, "native" });
    defer a.free(native_root);
    var primary = try lsm_backend.Backend.open(a, native_root, .{});
    defer primary.close();
    try primary.ingestSortedTableEntries(&.{.{ .key = "document", .value = "sensitive" }});
    const native = @import("../../raft/storage/native_snapshot.zig");
    const group = 31;
    const cut = 5;
    const term = 2;
    const required = @import("../../common/data_raft_protocol.zig").native_managed_snapshot_protocol_version;
    var capture: native.Capture = .{
        .alloc = a,
        .io = io,
        .identity = .{ .group_id = group, .namespace = @splat(0), .through_index = cut, .native_term = term, .native_index = cut, .origin = .{
            .physical_root_incarnation = 7,
            .namespace = null,
            .authority = null,
            .applied = .{ .term = term, .index = cut },
            .schema_header = null,
            .transaction_directory = null,
            .schema_outcomes = null,
        } },
        .primary = .{ .lsm = try primary.pinNativeCheckpoint() },
        .activated_protocol = required,
    };
    defer capture.deinit();

    const projection_root = try std.fmt.allocPrintSentinel(a, "{s}/source", .{base}, 0);
    defer a.free(projection_root);
    var projection = try docstore.DocStore.open(a, projection_root, .{});
    defer projection.close();
    const protocol_key = try shard_state_store.groupRaftBatchProtocolKeyAlloc(a, group);
    defer a.free(protocol_key);
    var protocol_bytes: [2]u8 = undefined;
    std.mem.writeInt(u16, &protocol_bytes, required, .little);
    try projection.put(protocol_key, &protocol_bytes);
    var tx = try projection.beginReadTxn();
    defer tx.abort();
    var output: std.Io.Writer.Allocating = .init(a);
    defer output.deinit();
    var sealed = try authority.start(a, io, group, cut, &output.writer);
    defer sealed.stream.deinit(a);
    try shard_state_store.writeNativeSnapshotPrefixTxn(&tx, a, group, &sealed.stream.interface, try capture.encodedSize(), null, .{ .start = "", .end = "" });
    const offset = sealed.stream.plaintextSize();
    const stream = try capture.writeWithReceipt(&sealed.stream.interface, .none);
    try sealed.stream.finish();
    const receipt: native.MaterializationWitness = .{ .native_offset = offset, .native_size = sealed.stream.plaintextSize() - offset, .stream = stream };
    const proof = try std.json.Stringify.valueAlloc(a, receipt, .{});
    defer a.free(proof);
    const witness = try authority.sealWitness(a, io, group, cut, sealed.materialization, proof);
    defer a.free(witness);

    var incoming = try target.openSnapshotForInstall(a, group, cut, output.written());
    defer incoming.deinit(a);
    try std.testing.expectError(error.UnsupportedSnapshotFormat, incoming.install(a, null));
    try std.testing.expectError(error.InvalidSnapshot, target.openNativeTransfer(a, group, cut, output.written(), .{ .quepaxa = .{ .witness = witness, .term = term - 1 } }));
    try std.testing.expectError(error.CorruptInput, target.openNativeTransfer(a, group, cut, output.written(), .{ .quepaxa = .{ .witness = "", .term = term } }));
    const other_witness = try authority.sealWitness(a, io, group, cut, @splat(0x91), proof);
    defer a.free(other_witness);
    try std.testing.expectError(error.CorruptInput, target.openNativeTransfer(a, group, cut, output.written(), .{ .quepaxa = .{ .witness = other_witness, .term = term } }));
    var admitted = try target.openNativeTransfer(a, group, cut, output.written(), .{ .quepaxa = .{ .witness = witness, .term = term } });
    defer admitted.deinit();
    try std.testing.expect(admitted.enrollment and !admitted.reader.managed);
    try std.testing.expectError(error.InvalidSnapshot, admitted.reader.verifiedProjection());
    const plain = try shard_state_store.GroupStateSnapshotStream.init(incoming.bytes);
    try expectNativeBytes(admitted.reader, plain.native_primary.?);
    try admitted.reader.finish(stream.footer_digest);
    try std.testing.expect((try admitted.reader.verifiedProjection()).hasNative());
    try std.testing.expectError(error.UnsupportedSnapshotFormat, target.openNativeTransfer(a, group, cut, output.written(), .live));
    try std.testing.expect((try target.latestBatch(group)) == null);
}

test "data raft apply store managed keys protect groups replay and staged installs" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    try tmp.dir.writeFile(io, .{ .sub_path = "keys.json", .data =
        \\{"active":"k","keys":[{"id":"k","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });
    const key_path = try tmp.dir.realPathFileAlloc(io, "keys.json", a);
    defer a.free(key_path);
    var ring = @import("antfly_local_sources").common_secret_keyring.Keyring{ .alloc = a, .io = io, .path = key_path };
    const cfg: ApplyStoreConfig = .{
        .root_dir = root,
        .io = io,
        .managed_keys = .{ .node_scope = @splat(0x37), .io = io, .provider = ring.provider() },
        .max_cached_group_stores_per_shard = 1,
    };
    const marker = "apply-private-value-8162";
    const encoded = try replication_apply.encodeCommittedEntries(a, &.{.{
        .term = 2,
        .index = 14,
        .entry_type = .normal,
        .data = @constCast("put:original=" ++ marker),
    }});
    defer a.free(encoded);
    var previous: [16]u8 = undefined;
    {
        var store = try ApplyStore.init(a, cfg);
        defer store.deinit();
        for ([_]u64{ 31, 95 }) |id| {
            try store.snapshotBuilder().applyBatch(.{ .group_id = id, .commit_index = 14, .entries_bytes = encoded });
            const group = store.batchShard(id).stores.get(id).?;
            const scope = group.backend.backend.options.wal_protection.?.scope_id;
            if (id == 31) {
                previous = scope;
            } else try std.testing.expect(!std.mem.eql(u8, &scope, &previous));
            try std.testing.expect(!std.mem.eql(u8, &scope, &store.backend.backend.options.wal_protection.?.scope_id));
            const wal_path = try std.fs.path.join(a, &.{ group.path, "wal", "00000000000000000001.log" });
            defer a.free(wal_path);
            const wal_bytes = try std.Io.Dir.cwd().readFileAlloc(io, wal_path, a, .limited(1 << 20));
            defer a.free(wal_bytes);
            try std.testing.expect(wal_bytes.len > 60);
            try std.testing.expect(std.mem.indexOf(u8, wal_bytes, marker) == null);
            var cut = try group.backend.backend.pinNativeCheckpoint();
            defer cut.deinit();
            try std.testing.expectEqual(@as(u32, 6), cut.artifactVersion());
            try std.testing.expect(cut.run_paths.len > 0);
            for (cut.run_paths) |run| {
                const bytes = try std.Io.Dir.cwd().readFileAlloc(io, run, a, .limited(1 << 20));
                defer a.free(bytes);
                try std.testing.expect(std.mem.indexOf(u8, bytes, marker) == null);
            }
        }
        try std.testing.expectError(error.ManagedApplySnapshotProtectionRequired, store.prepareSnapshotHandle(31, 14));
        try std.testing.expectError(error.ManagedApplySnapshotProtectionRequired, store.snapshotBuilder().buildSnapshot(a, 31));
        const spool = try tmp.dir.openDir(io, "snapshot-spool", .{ .iterate = true });
        defer spool.close(io);
        var files = spool.iterate();
        try std.testing.expect((try files.next(io)) == null);
        // A mounted group keeps its data key across writes, including when a
        // fresh KMS/keyring request would fail.
        try tmp.dir.rename("keys.json", tmp.dir, "offline.json", io);
        const suffix = try replication_apply.encodeCommittedEntries(a, &.{.{
            .term = 2,
            .index = 15,
            .entry_type = .normal,
            .data = @constCast("put:next=durable"),
        }});
        defer a.free(suffix);
        try store.snapshotBuilder().applyBatch(.{ .group_id = 95, .commit_index = 15, .entries_bytes = suffix });
        try tmp.dir.rename("offline.json", tmp.dir, "keys.json", io);
        try std.testing.expectEqual(@as(u64, 14), (try store.latestBatch(31)).?.commit_index);
    }
    try std.testing.expectError(error.LsmDirectoryKeyRequired, ApplyStore.init(a, .{ .root_dir = root, .io = io }));
    var different = cfg;
    different.managed_keys.?.node_scope[0] ^= 1;
    try std.testing.expectError(error.CorruptInput, ApplyStore.init(a, different));

    const source_root = try std.fs.path.join(a, &.{ root, "source" });
    defer a.free(source_root);
    const snapshot = snapshot: {
        var source = try ApplyStore.init(a, .{ .root_dir = source_root });
        defer source.deinit();
        try std.testing.expect(try source.seedGroupSnapshotIfAbsent(a, 31, 1, .{ .start = "d:", .end = "e:" }, &.{.{ .key = "d:a", .value = marker }}));
        break :snapshot try source.snapshotBuilder().buildSnapshot(a, 31);
    };
    defer a.free(snapshot);
    var legacy_cfg = cfg;
    legacy_cfg.root_dir = source_root;
    try std.testing.expectError(error.LsmDirectoryKeyMissing, ApplyStore.init(a, legacy_cfg));
    {
        var store = try ApplyStore.init(a, cfg);
        defer store.deinit();
        try store.snapshotBuilder().applyBatch(.{ .group_id = 31, .commit_index = 14, .entries_bytes = encoded });
        try store.installSnapshot(a, 31, 50, snapshot);
        try std.testing.expectEqual(@as(u64, 15), (try store.latestBatch(95)).?.commit_index);
    }
    var read = cfg;
    read.read_only = true;
    {
        var store = try ApplyStore.init(a, read);
        defer store.deinit();
        const data = try store.groupState(a, 31);
        defer shard_state_store.freeGroupStateEntries(a, data);
        try std.testing.expectEqual(@as(usize, 1), data.len);
        try std.testing.expectEqualStrings(marker, data[0].value);
        const installed = store.batchShard(31).stores.get(31).?;
        try std.testing.expect(!std.mem.eql(u8, &previous, &installed.backend.backend.options.wal_protection.?.scope_id));
        try std.testing.expectEqual(@as(u64, 50), (try store.latestBatch(31)).?.commit_index);
    }
    const swapped = try tmp.dir.readFileAlloc(io, "data-apply-groups/group-95/directory.key", a, .limited(1 << 20));
    defer a.free(swapped);
    try tmp.dir.writeFile(io, .{ .sub_path = "data-apply-groups/group-31/directory.key", .data = swapped });
    var store = try ApplyStore.init(a, read);
    defer store.deinit();
    try std.testing.expectError(error.CorruptInput, store.latestBatch(31));
}

test "data raft fresh return receipt survives reopen and cannot disappear from snapshots" {
    const return_receipts = ApplyStore.return_receipts;
    const a = std.testing.allocator;
    const identity = @import("../../replication/request_identity.zig");
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    const group = 162;
    const id = 91;
    const cfg: ApplyStoreConfig = .{ .root_dir = root, .native_source_delegate = true };
    const plan: [32]u8 = @splat(55);
    const fingerprint = identity.digest("canonical request");
    const admitted = try data_raft_batch.encode(a, "docs", .{ .writes = &.{.{ .key = "rejected", .value = "{}" }} });
    defer a.free(admitted);
    const encoded = try identity.RaftRequest.encode(a, id, fingerprint, admitted);
    defer a.free(encoded);
    const entry: raft_engine.core.Entry = .{ .term = 1, .index = 2, .data = encoded };
    const rejection = try return_outcome.RowResult.fromRejection(error.IntentConflict);
    const old_snapshot = blk: {
        var store = try ApplyStore.init(a, cfg);
        defer store.deinit();
        const no_op = try replication_apply.encodeCommittedEntries(a, &.{.{ .term = 1, .index = 1 }});
        defer a.free(no_op);
        try store.writeBatch(group, 1, no_op);
        const manifest: return_receipts.Manifest = .{
            .plan = plan,
            .cut = 1,
            .count = 0,
            .digest = return_receipts.Stream.init().finish(),
            .native_floor = .{ .namespace = @splat(29), .index = 0, .term = 0 },
        };
        const shard = store.batchShard(group);
        const owner = (try store.readableGroupStoreLocked(shard, group)).?;
        var buffer: [return_receipts.Manifest.max_encoded_len]u8 = undefined;
        try owner.store.put(return_receipts.manifest_key, manifest.encode(&buffer));
        const previous = try store.snapshotBuilder().buildSnapshot(a, group);
        errdefer a.free(previous);

        const plain = try raft_entries.encodeCommittedEntries(a, &.{entry});
        defer a.free(plain);
        try std.testing.expectError(error.InvalidReplicatedBatch, store.writeBatch(group, entry.index, plain));
        try std.testing.expectEqual(@as(u64, 1), (try store.latestBatch(group)).?.commit_index);
        try store.completeIdentifiedRows(group, entry, rejection);
        try std.testing.expectEqual(@as(u64, entry.index), (try store.latestBatch(group)).?.commit_index);
        break :blk previous;
    };
    defer a.free(old_snapshot);

    var store = try ApplyStore.init(a, cfg);
    defer store.deinit();
    try store.completeIdentifiedRows(group, entry, rejection);
    try std.testing.expectError(error.ConflictingDataApplyBatch, store.completeIdentifiedRows(group, entry, .success));
    var later = entry;
    later.index += 1;
    try std.testing.expectEqualDeep(return_outcome.RowDecision{ .replay = rejection }, try store.inspectIdentifiedRows(group, later));
    try store.completeIdentifiedRows(group, later, rejection);
    try std.testing.expectEqual(@as(u64, later.index), (try store.latestBatch(group)).?.commit_index);
    try std.testing.expectEqualDeep(return_outcome.RowDecision{ .durable = rejection }, try store.inspectIdentifiedRows(group, later));
    const receipt = (try store.raftReturnReceiptMatching(a, group, plan, id, .{ .logical = fingerprint })).?;
    defer receipt.deinit(a);
    try std.testing.expectEqual(entry.index, receipt.index);
    try std.testing.expectEqual(@as(?anyerror, error.IntentConflict), try @import("../../replication/return_outcome.zig").decode(receipt.outcome()));
    try std.testing.expectError(error.RequestConflict, store.raftReturnReceiptMatching(a, group, plan, id, .{ .logical = @splat(44) }));
    const history = (try store.raftReturnReceiptMatching(a, group, plan, id, .history)).?;
    defer history.deinit(a);
    try std.testing.expectEqual(fingerprint, history.fingerprint.?);
    try std.testing.expectEqual(entry.index, history.index);
    try std.testing.expectEqualSlices(u8, receipt.outcome(), history.outcome());

    const shard = store.batchShard(group);
    const owner = (try store.readableGroupStoreLocked(shard, group)).?;
    const rows = try shard_state_store.groupState(&owner.store, a, group);
    defer shard_state_store.freeGroupStateEntries(a, rows);
    try std.testing.expectEqual(@as(usize, 0), rows.len);
    const snapshot = try store.snapshotBuilder().buildSnapshot(a, group);
    defer a.free(snapshot);
    const stream = try shard_state_store.GroupStateSnapshotStream.init(snapshot);
    try shard_state_store.validateGroupStateSnapshotStream(a, group, stream);
    try shard_state_store.verifyRetainedRaftReceipts(&owner.store, stream);
    try std.testing.expectError(error.ConflictingHandoff, shard_state_store.verifyRetainedRaftReceipts(&owner.store, try shard_state_store.GroupStateSnapshotStream.init(old_snapshot)));
    const manifest = try shard_state_store.verifyReturnedReceiptSet(&owner.store, 1, plan);
    var wrong_receipts = manifest.digest;
    wrong_receipts[0] ^= 1;
    try std.testing.expectError(error.ConflictingHandoff, store.verifyRaftReturnReceipts(group, 1, plan, entry.index, wrong_receipts));
    const rejected = (try store.verifyRaftReturnReceipts(group, 1, plan, entry.index, manifest.digest)).?;
    try std.testing.expectEqual(@as(u64, 0), rejected.last_success_index);
    try std.testing.expectError(error.InvalidGroupStateSnapshot, shard_state_store.verifyRaftReceiptJournal(&owner.store, manifest, 1));

    // A rejection and its replay cannot advance the native floor. Conversely
    // a successful delete has no surviving document to use as evidence.
    try std.testing.expectEqualDeep(return_receipts.NativeRequirement{ .floor = manifest.native_floor.?, .last_success_index = 0 }, try store.verifiedReturnRequirement(&owner.store, group, manifest, 1, later.index));
    const removed = try data_raft_batch.encode(a, "docs", .{ .deletes = &.{"deleted"} });
    defer a.free(removed);
    const deletion = try identity.RaftRequest.encode(a, id + 1, identity.digest("delete"), removed);
    defer a.free(deletion);
    var success: raft_engine.core.Entry = .{ .term = 3, .index = later.index + 1, .data = deletion };
    try store.completeIdentifiedRows(group, success, .success);
    const required: return_receipts.NativeFloor = .{ .namespace = manifest.native_floor.?.namespace, .index = success.index, .term = success.term };
    const needed = return_receipts.NativeRequirement{ .floor = required, .last_success_index = required.index };
    success.index += 1;
    try store.completeIdentifiedRows(group, success, .success);
    try std.testing.expectEqualDeep(needed, (try store.verifyRaftReturnReceipts(group, 1, plan, entry.index, manifest.digest)).?);
    try std.testing.expectEqualDeep(needed, try store.verifiedReturnRequirement(&owner.store, group, manifest, 1, success.index));

    // A missing outcome for the original success must never lower the
    // required position, even if its duplicate's success tag is intact.
    var slot_buf: [176]u8 = undefined;
    const slot = try ApplyStore.resolvedRowOutcomeKey(&slot_buf, group, required.index);
    try owner.store.delete(slot);
    try std.testing.expectError(error.ConflictingHandoff, store.verifiedReturnRequirement(&owner.store, group, manifest, 1, success.index));
    try owner.store.put(slot, &.{7});
    try std.testing.expectError(error.ConflictingDataApplyBatch, store.verifiedReturnRequirement(&owner.store, group, manifest, 1, success.index));
    try owner.store.put(slot, RowProjectionOutcome.applied.encoded());

    // Rejections and duplicate requests (even successful duplicates)
    // must preserve the exact tagged result from the keyed receipt.
    for ([_]u64{ entry.index, later.index, success.index }) |tagged_index| {
        const key = try ApplyStore.resolvedRowOutcomeKey(&slot_buf, group, tagged_index);
        const tagged = try owner.store.get(a, key);
        defer a.free(tagged);
        try owner.store.put(key, RowProjectionOutcome.applied.encoded());
        try std.testing.expectError(error.ConflictingHandoff, store.verifiedReturnRequirement(&owner.store, group, manifest, 1, success.index));
        try owner.store.put(key, tagged);
    }
    const missing = try ApplyStore.normalEntryKeyForGroup(&slot_buf, group, later.index);
    try owner.store.delete(missing);
    try std.testing.expectError(error.ConflictingHandoff, store.verifiedReturnRequirement(&owner.store, group, manifest, 1, success.index));
    try owner.store.put(missing, later.data);
    try std.testing.expectEqualDeep(needed, try store.verifiedReturnRequirement(&owner.store, group, manifest, 1, success.index));

    // A validly encoded keyed receipt must still identify the exact
    // originating command at its retained position.
    const keyed = return_receipts.raftKeyFor(id + 1);
    const saved = try owner.store.get(a, &keyed);
    defer a.free(saved);
    // An otherwise well-formed receipt for a second ID at this index
    // has no original command. A command-only scan would never see it.
    const orphan = return_receipts.raftKeyFor(id + 2);
    try owner.store.put(&orphan, saved);
    try std.testing.expectError(error.ConflictingHandoff, store.verifiedReturnRequirement(&owner.store, group, manifest, 1, success.index));
    try owner.store.delete(&orphan);
    try std.testing.expectEqualDeep(needed, try store.verifiedReturnRequirement(&owner.store, group, manifest, later.index, success.index));

    var mismatched = try return_receipts.Record.decode(saved);
    mismatched.value ^= 1;
    var receipt_buffer: [return_receipts.max_record_len]u8 = undefined;
    try owner.store.put(&keyed, mismatched.encode(&receipt_buffer));
    try std.testing.expectError(error.ConflictingHandoff, store.verifiedReturnRequirement(&owner.store, group, manifest, 1, success.index));
    try std.testing.expectError(error.ConflictingHandoff, store.verifyRaftReturnReceipts(group, 1, plan, success.index, null));
    try owner.store.put(&keyed, saved);

    // A compacted command has no remaining per-entry term, but its success
    // must still be present in the primary. Its duplicate did not mutate it.
    try std.testing.expect(!try ApplyStore.pruneReplayPage(&owner.store, a, group, required.index));
    const partial = (try store.verifyRaftReturnReceipts(group, 1, plan, success.index, null)).?;
    try std.testing.expectError(error.IncompleteHandoff, partial.require(required.namespace, required.index - 1, required.term));
    try partial.require(required.namespace, required.index, required.term);
    try std.testing.expect(!try ApplyStore.pruneReplayPage(&owner.store, a, group, success.index));
    const compacted = (try store.verifyRaftReturnReceipts(group, 1, plan, success.index, null)).?;
    try std.testing.expectEqualDeep(partial, compacted);
    try std.testing.expectError(error.ConflictingHandoff, store.verifiedReturnRequirement(&owner.store, group, manifest, 1, success.index));
}

test "data raft resolved row projection records rejects with the original position across reopen" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", a);
    defer a.free(root);
    const cfg: ApplyStoreConfig = .{ .root_dir = root, .native_source_delegate = true };
    const group = 162;
    const conflict = try RowProjectionOutcome.rejected("intent_conflict");
    const put = try data_raft_batch.encode(a, "docs", .{ .writes = &.{.{ .key = "retained", .value = "{}" }} });
    defer a.free(put);
    const rejected_rows: db_types.BatchRequest = .{ .writes = &.{.{ .key = "rejected", .value = "{}" }}, .deletes = &.{"retained"} };
    const rejected = try data_raft_batch.encode(a, "docs", rejected_rows);
    defer a.free(rejected);
    const first: raft_engine.core.Entry = .{ .term = 1, .index = 1, .entry_type = .normal, .data = put };
    const second: raft_engine.core.Entry = .{ .term = 1, .index = 2, .entry_type = .normal, .data = rejected };
    {
        var store = try ApplyStore.init(a, cfg);
        defer store.deinit();
        try std.testing.expectError(error.ConflictingDataApplyBatch, store.rowProjectionBeforeNative(group, second, rejected_rows));
        try std.testing.expectError(error.InvalidResolvedRowProjection, store.projectResolvedRows(group, second, conflict));
        try store.projectResolvedRows(group, first, RowProjectionOutcome.applied);
        try std.testing.expectEqual(null, try store.resolvedRowOutcome(group, second));
        try std.testing.expectEqual(null, try store.rowProjectionBeforeNative(group, second, rejected_rows));
        const control: raft_engine.core.Entry = .{ .term = 1, .index = 2, .entry_type = .normal, .data = @constCast("put:legacy={}") };
        try std.testing.expectError(error.InvalidResolvedRowProjection, store.projectResolvedRows(group, control, conflict));
        try std.testing.expectEqual(null, try store.resolvedRowOutcome(group, second));
        try store.projectResolvedRows(group, second, conflict);
    }
    var store = try ApplyStore.init(a, cfg);
    defer store.deinit();
    try std.testing.expectEqual(@as(?RowProjectionOutcome, RowProjectionOutcome.applied), try store.resolvedRowOutcome(group, first));
    try std.testing.expectEqual(@as(?RowProjectionOutcome, conflict), try store.resolvedRowOutcome(group, second));
    try store.projectResolvedRows(group, second, conflict);
    try std.testing.expectError(error.ConflictingDataApplyBatch, store.projectResolvedRows(group, second, RowProjectionOutcome.applied));
    var foreign = second;
    foreign.data = put;
    try std.testing.expectError(error.ConflictingDataApplyBatch, store.resolvedRowOutcome(group, foreign));
    foreign = second;
    foreign.term += 1;
    try std.testing.expectError(error.ConflictingDataApplyBatch, store.resolvedRowOutcome(group, foreign));
    try std.testing.expectEqual(@as(u64, 2), (try store.latestBatch(group)).?.commit_index);
    const original = try store.committedNormalEntry(a, group, second.term, second.index, rejected.len);
    defer a.free(original);
    try std.testing.expectEqualSlices(u8, rejected, original);
    const rows = try store.groupState(a, group);
    defer shard_state_store.freeGroupStateEntries(a, rows);
    try std.testing.expectEqual(@as(usize, 1), rows.len);
    try std.testing.expectEqualStrings("retained", rows[0].key);

    const legacy_group = group + 1;
    const ordinary = try raft_entries.encodeCommittedEntries(a, &.{first});
    defer a.free(ordinary);
    try store.writeBatch(legacy_group, first.index, ordinary);
    try std.testing.expectError(error.ConflictingDataApplyBatch, store.resolvedRowOutcome(legacy_group, first));

    {
        const shard = store.batchShard(group);
        shard.mutex.lockUncancelable(std.testing.io);
        defer shard.mutex.unlock(std.testing.io);
        const group_store = (try store.writableGroupStoreLocked(shard, group));
        try std.testing.expect(!try ApplyStore.pruneReplayPage(&group_store.store, a, group, first.index));
        var key_buf: [176]u8 = undefined;
        const first_outcome = try ApplyStore.resolvedRowOutcomeKey(&key_buf, group, first.index);
        try std.testing.expectError(error.NotFound, group_store.store.get(a, first_outcome));
    }
    try std.testing.expectEqual(@as(?RowProjectionOutcome, conflict), try store.resolvedRowOutcome(group, second));
}

test "data raft apply store persists batches across reopen" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/data-apply-store", .{tmp.sub_path});
    defer std.testing.allocator.free(root);

    {
        var store = try ApplyStore.init(std.testing.allocator, .{ .root_dir = root });
        defer store.deinit();
        const encoded = try replication_apply.encodeCommittedEntries(std.testing.allocator, &.{
            .{ .term = 3, .index = 14, .entry_type = .normal, .data = @constCast("put:a=") },
            .{ .term = 3, .index = 15, .entry_type = .normal, .data = @constCast("put:b=") },
        });
        defer std.testing.allocator.free(encoded);
        try store.snapshotBuilder().applyBatch(.{
            .group_id = 31,
            .commit_index = 15,
            .entries_bytes = encoded,
        });
    }

    {
        var store = try ApplyStore.init(std.testing.allocator, .{ .root_dir = root });
        defer store.deinit();
        const batch = (try store.latestBatch(31)) orelse return error.MissingDataBatch;
        try std.testing.expectEqual(@as(u64, 15), batch.commit_index);
        try std.testing.expectEqual(@as(usize, 2), batch.entry_count);
        try std.testing.expectEqual(@as(usize, 2), batch.normal_entry_count);
        try std.testing.expectEqual(@as(usize, 0), batch.admin_entry_count);
        try std.testing.expectEqual(@as(u64, 3), batch.last_entry_term);
        try std.testing.expectEqual(@as(u64, 15), batch.last_entry_index);
        const normal_entries = try store.appliedNormalEntries(std.testing.allocator, 31);
        defer {
            for (normal_entries) |entry| std.testing.allocator.free(entry.data);
            std.testing.allocator.free(normal_entries);
        }
        try std.testing.expectEqual(@as(usize, 2), normal_entries.len);
        try std.testing.expectEqual(@as(u64, 14), normal_entries[0].index);
        try std.testing.expectEqualStrings("put:b=", normal_entries[1].data);
        const group_state = try store.groupState(std.testing.allocator, 31);
        defer {
            for (group_state) |entry| {
                std.testing.allocator.free(entry.key);
                std.testing.allocator.free(entry.value);
            }
            std.testing.allocator.free(group_state);
        }
        try std.testing.expectEqual(@as(usize, 2), group_state.len);
        try std.testing.expectEqualStrings("a", group_state[0].key);
        try std.testing.expectEqualStrings("", group_state[0].value);
        try std.testing.expectEqualStrings("b", group_state[1].key);
        try std.testing.expectEqualStrings("", group_state[1].value);
    }
}

pub fn checkStatementSuccessor(store: *docstore.DocStore, route: *const @import("../statement_route.zig").Record, bytes: []const u8) !void {
    const a = std.testing.allocator;
    const prefix = ApplyStore.StatementPrefix{ .store = store, .group = route.fence.route.group_id };
    const entry = replication_apply.DecodedCommittedEntry{ .term = route.installed.term, .index = route.installed.index, .entry_type = .normal, .data = bytes };
    const previous = entry.index - 1;
    try std.testing.expectError(error.StorageKernelOwnerUnavailable, ApplyStore.describeDecodedEntries(prefix, a, &.{entry}, previous, false, null));
    try std.testing.expectError(error.InvalidTimelinePosition, ApplyStore.describeDecodedEntries(prefix, a, &.{ entry, entry }, previous, true, null));
    const decoded = try ApplyStore.describeDecodedEntries(prefix, a, &.{entry}, previous, true, null);
    defer ApplyStore.freeEntryMetadata(a, decoded);
    try ApplyStore.checkHandoffAtPrefix(prefix, a, entry);
    try std.testing.expectEqualDeep(route.*, decoded.install.?.record);
    try std.testing.expect(decoded.install.?.replacement != null);
    try std.testing.expectEqualDeep(route.installed, decoded.statement_effect.?);
}

pub fn checkStatementRetirement(store: *docstore.DocStore, route: *const @import("../statement_route.zig").Record, request: shard_state_store.SplitSealRequest) !void {
    const testing = std.testing;
    const a = testing.allocator;
    const ordered = @import("../statement_entry.zig");
    const prefix = ApplyStore.StatementPrefix{ .store = store, .group = 91 };
    const head = blk: {
        var read = try store.beginReadTxn();
        defer read.abort();
        break :blk try shard_state_store.statementHeadTxn(&read, 91);
    };
    const cmd = ordered.SealCommand{
        .action = .release,
        .prior_cut = request.prior_cut,
        .predecessor = head.position,
        .seal = head.seal.?,
        .split = .{ .transition_id = request.ack.transition_id, .attempt_epoch = request.ack.attempt_epoch, .destination_group_id = request.ack.destination_group_id, .delta_sequence = request.ack.delta_sequence, .destination_bounds = request.destination_bounds },
    };
    const inner = try cmd.encode(a, route.target());
    defer a.free(inner);
    const rollback = ordered.SourceControl{ .transition = request.ack.transition_id, .attempt = request.ack.attempt_epoch, .destination = request.ack.destination_group_id, .prior = request.prior_cut, .boundary = "doc:m" };
    const bytes = try rollback.encode(a, inner);
    defer a.free(bytes);
    const entry = replication_apply.DecodedCommittedEntry{ .term = 3, .index = 32, .entry_type = .normal, .data = bytes };
    try ApplyStore.checkHandoffAtPrefix(prefix, a, entry);
    var wrong = rollback;
    wrong.boundary = "doc:n";
    const invalid = try wrong.encode(a, inner);
    defer a.free(invalid);
    var stale = entry;
    stale.data = invalid;
    try testing.expectError(error.ConflictingSplitTransition, ApplyStore.checkHandoffAtPrefix(prefix, a, stale));
    const folded = try ApplyStore.describeDecodedEntries(prefix, a, &.{entry}, 31, true, null);
    defer ApplyStore.freeEntryMetadata(a, folded);
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    var writes: std.ArrayListUnmanaged(docstore.OwnedKVPair) = .empty;
    var deletes: std.ArrayListUnmanaged([]u8) = .empty;
    try shard_state_store.stageStatementHead(scratch, 91, folded.statement_effect.?, folded.statement_seal, &writes);
    try shard_state_store.appendOperationEffects(store, scratch, 91, folded.operations, &writes, &deletes);
    try testing.expectEqualStrings("doc:m", (try shard_state_store.currentRange(store, scratch, 91)).end);
    try shard_state_store.putOwnedBatch(store, scratch, writes.items, deletes.items);
    try testing.expectEqualStrings("", (try shard_state_store.currentRange(store, scratch, 91)).end);
    try testing.expect(try shard_state_store.currentSplitState(store, scratch, 91) == null);
    try testing.expect((try shard_state_store.currentSplitTerminal(store, scratch, 91)).?.outcome == .rolled_back);
    // A lost reply uses a fresh ordered close on the terminal prefix.
    const close = try ordered.encode(a, route.target(), .{ .close = @fromBackingInt(1 << 90) }, null);
    defer a.free(close);
    const retry = try rollback.encode(a, close);
    defer a.free(retry);
    const repeated = replication_apply.DecodedCommittedEntry{ .term = 4, .index = 33, .entry_type = .normal, .data = retry };
    try ApplyStore.checkHandoffAtPrefix(prefix, a, repeated);
    wrong = rollback;
    wrong.attempt += 1;
    const conflict = try wrong.encode(a, close);
    defer a.free(conflict);
    stale = repeated;
    stale.data = conflict;
    try testing.expectError(error.ConflictingSplitTransition, ApplyStore.checkHandoffAtPrefix(prefix, a, stale));
}

pub fn checkStatementSeal(store: *docstore.DocStore, route: *const @import("../statement_route.zig").Record, request: shard_state_store.SplitSealRequest) !void {
    const a = std.testing.allocator;
    const ordered = @import("../statement_entry.zig");
    const prefix = ApplyStore.StatementPrefix{ .store = store, .group = 91 };
    const seal = blk: {
        var txn = try store.beginReadTxn();
        defer txn.abort();
        break :blk try shard_state_store.splitSealTxn(&txn, a, 91, request);
    };
    var cmd = ordered.SealCommand{
        .action = .freeze,
        .prior_cut = request.prior_cut,
        .predecessor = request.predecessor,
        .seal = seal,
        .split = .{ .transition_id = request.ack.transition_id, .attempt_epoch = request.ack.attempt_epoch, .destination_group_id = request.ack.destination_group_id, .delta_sequence = request.ack.delta_sequence, .destination_bounds = request.destination_bounds },
    };
    const freeze = try cmd.encode(a, route.target());
    defer a.free(freeze);
    const close = try ordered.encode(a, route.target(), .{ .close = @fromBackingInt(1 << 90) }, null);
    defer a.free(close);
    cmd.action = .release;
    cmd.predecessor = .{ .term = 2, .index = 31 };
    const release = try cmd.encode(a, route.target());
    defer a.free(release);
    const batch = [_]replication_apply.DecodedCommittedEntry{
        .{ .term = 2, .index = 31, .entry_type = .normal, .data = freeze },
        .{ .term = 2, .index = 32, .entry_type = .normal, .data = release },
        .{ .term = 3, .index = 34, .entry_type = .normal, .data = close },
    };
    var omitted = cmd;
    omitted.action = .freeze;
    omitted.predecessor = request.predecessor;
    omitted.seal.copy = @splat(0);
    omitted.split = null;
    const incomplete = try omitted.encode(a, route.target());
    defer a.free(incomplete);
    var invalid = batch[0];
    invalid.data = incomplete;
    try std.testing.expectError(error.ConflictingSplitTransition, ApplyStore.describeDecodedEntries(prefix, a, &.{invalid}, 30, true, null));
    try ApplyStore.checkHandoffAtPrefix(prefix, a, batch[0]);
    try std.testing.expectError(error.ConflictingSplitTransition, ApplyStore.checkHandoffAtPrefix(prefix, a, invalid));
    try std.testing.expectError(error.InvalidTimelineRecord, ApplyStore.checkHandoffAtPrefix(prefix, a, batch[2]));
    const frozen = try ApplyStore.describeDecodedEntries(prefix, a, batch[0..1], 30, true, null);
    defer ApplyStore.freeEntryMetadata(a, frozen);
    try std.testing.expectEqualDeep(seal, frozen.statement_seal.?);
    try std.testing.expectError(error.TimelineSealed, ApplyStore.describeDecodedEntries(prefix, a, &.{ batch[0], batch[2] }, 30, true, null));
    const released = try ApplyStore.describeDecodedEntries(prefix, a, &batch, 30, true, null);
    defer ApplyStore.freeEntryMetadata(a, released);
    try std.testing.expect(released.statement_seal == null);
    // Simulate a replacement leader that can only inspect the raw group.
    var head: std.ArrayListUnmanaged(docstore.OwnedKVPair) = .empty;
    defer shard_state_store.freeOwnedWrites(a, &head);
    try shard_state_store.stageStatementHead(a, 91, frozen.statement_effect.?, frozen.statement_seal, &head);
    try shard_state_store.putOwnedBatch(store, a, head.items, &.{});
    try std.testing.expectError(error.TimelineSealed, ApplyStore.describeDecodedEntries(prefix, a, batch[2..], 31, true, null));
    try ApplyStore.checkHandoffAtPrefix(prefix, a, batch[1]);
    const resumed = try ApplyStore.describeDecodedEntries(prefix, a, batch[1..], 31, true, null);
    defer ApplyStore.freeEntryMetadata(a, resumed);
    try std.testing.expectEqualDeep(released.statement_effect, resumed.statement_effect);
}

/// Exercise the real projection fold against a recovered native control.
pub fn checkStatementSuffix(store: *docstore.DocStore, snapshot: []const u8, native: *docstore.DocStore, route: *const @import("../statement_route.zig").Record, intent: @import("../../metadata/storage/statement_activation.zig").Intent) !void {
    const alloc = std.testing.allocator;
    const ordered = @import("../statement_entry.zig");
    const target = route.target();
    const lineage = target.fence.statement_timeline.?.lineage;
    var rows = db_types.BatchRequest{ .writes = &.{.{ .key = "a", .value = "{}" }}, .deletes = &.{"b"}, .timestamp_ns = 19 };
    if (comptime @hasField(db_types.BatchRequest, "source_producer")) rows.source_producer = .ordinary;
    const bytes = try ordered.encode(alloc, target, .{ .rows = .{ .lineage = lineage, .physical = 11 } }, rows);
    defer alloc.free(bytes);
    const close = try ordered.encode(alloc, target, .{ .close = @fromBackingInt(1 << 90) }, null);
    defer alloc.free(close);
    const entries = [_]replication_apply.DecodedCommittedEntry{
        .{ .term = 2, .index = 31, .entry_type = .normal, .data = bytes },
        .{ .term = 2, .index = 32, .entry_type = .normal, .data = close },
    };
    const prefix = ApplyStore.StatementPrefix{ .store = store, .group = 91 };
    try std.testing.expectError(error.StorageKernelOwnerUnavailable, ApplyStore.describeDecodedEntries(prefix, alloc, &entries, 30, false, null));
    try std.testing.expectError(error.MissingTimelineBaseline, ApplyStore.describeDecodedEntries(null, alloc, &entries, 30, true, null));
    const metadata = try ApplyStore.describeDecodedEntries(prefix, alloc, &entries, 30, true, null);
    defer ApplyStore.freeEntryMetadata(alloc, metadata);
    try std.testing.expectEqual(3, metadata.operations.len);
    try std.testing.expectEqualStrings("a", metadata.operations[0].put.key);
    try std.testing.expectEqualStrings("b", metadata.operations[1].delete);
    try std.testing.expectEqual(31, metadata.operations[2].flush_split_delta);
    try std.testing.expect(!metadata.invalidate_projection);
    {
        // A receiver copy consumes the ordered position and retires the
        // projection certificate, but introduces no user row or split delta.
        const prior = @import("antfly_local_sources").storage_db_apply_receipts.visibility.Progress{
            .owner = .{ .lineage = lineage, .incarnation = @splat(5) },
            .position = route.installed,
            .last = @fromBackingInt(1 << 84),
            .closed = @fromBackingInt(1 << 86),
        };
        const ns = route.fence.route.identity_namespace;
        const copy_request = db_types.BatchRequest{
            .merge_replication = .{
                .transition_id = 65,
                .receiver_group_id = 91,
                .donor_group_id = 92,
                .identity_namespace = .{ .table_id = ns.table_id, .shard_id = ns.shard_id, .range_id = ns.range_id },
                .copy_attempt = .{ .donor_term = 4, .sequence = 2 },
            },
            .sync_level = .write,
            .timestamp_ns = 20,
        };
        const donor_rows = [_]@import("antfly_local_sources").storage_db_merge_contract.TimelineDocument{
            .{ .key = "hidden", .value = "{}", .timestamp = null },
        };
        const staged = try ordered.MergeCopy.encodeDocuments(alloc, target, prior, route.bounds, copy_request, &donor_rows);
        defer alloc.free(staged);
        var effect = replication_apply.DecodedCommittedEntry{ .term = 2, .index = 31, .entry_type = .normal, .data = staged };
        try ApplyStore.checkHandoffAtPrefix(prefix, alloc, effect);
        const fresh = try ApplyStore.describeDecodedEntries(prefix, alloc, &.{effect}, 30, true, null);
        defer ApplyStore.freeEntryMetadata(alloc, fresh);
        try std.testing.expect(fresh.invalidate_projection);
        try std.testing.expectEqual(0, fresh.operations.len);
        try std.testing.expectEqual(31, fresh.statement_effect.?.index);
        const wrong = try ordered.MergeCopy.encodeDocuments(alloc, target, prior, @splat(2), copy_request, &donor_rows);
        defer alloc.free(wrong);
        effect.data = wrong;
        try std.testing.expectError(error.InvalidTimelineOwner, ApplyStore.checkHandoffAtPrefix(prefix, alloc, effect));
        effect.data = staged;
        effect.index = 32;
        const late = try ApplyStore.describeDecodedEntries(prefix, alloc, &.{ entries[0], effect }, 30, true, null);
        defer ApplyStore.freeEntryMetadata(alloc, late);
        try std.testing.expect(!late.invalidate_projection);
        try std.testing.expectEqual(32, late.statement_effect.?.index);
        try std.testing.expectEqualDeep(metadata.operations, late.operations);
    }
    const SingleOwner = struct {
        fn prepared(instant: u128) ordered.ParticipantProbe {
            var vote = ordered.ParticipantProbe{ .phase = .prepared, .count = 1, .timestamp = 1 };
            vote.groups[0] = 91;
            std.mem.writeInt(u128, &vote.logical, instant, .big);
            return vote;
        }

        pub fn read(_: @This(), _: u64, _: [16]u8) !ordered.ParticipantProbe {
            return error.UnexpectedParticipantRead;
        }
    };
    {
        const id: [16]u8 = @splat(7);
        for ([_]bool{ false, true }) |committed| {
            const resolution_16 = SingleOwner.prepared(16);
            const plan = try ordered.DecisionPlan.collect(id, committed, 100, resolution_16, SingleOwner{});
            const decision = try plan.encode(alloc, target, &resolution_16);
            defer alloc.free(decision);
            var batch = entries;
            batch[0].data = decision;
            const result = try ApplyStore.describeDecodedEntries(prefix, alloc, &batch, 30, true, null);
            defer ApplyStore.freeEntryMetadata(alloc, result);
            try std.testing.expect(result.invalidate_projection);
            try std.testing.expectEqual(0, result.operations.len);
        }
    }
    {
        const control = @import("../statement_route.zig");
        const install = try control.encodeInstall(alloc, intent, try intent.digest(alloc), target, 0);
        defer alloc.free(install);
        try std.testing.expectError(error.InvalidTimelineRecord, control.decodeInstall(alloc, 92, route.installed, install));
        const first = replication_apply.DecodedCommittedEntry{ .term = 1, .index = 30, .entry_type = .normal, .data = install };
        const stop = try std.json.Stringify.valueAlloc(alloc, control.Drain{ .decoder = @import("../../common/data_raft_protocol.zig").statement_version, .group = 91, .table_id = intent.table, .logical = intent.logicalDigest(), .preparation = try intent.digest(alloc) }, .{});
        defer alloc.free(stop);
        try std.testing.expectError(error.InvalidTimelineRecord, control.decodeDrain(alloc, 92, stop));
        const gate = @TypeOf(first){ .term = 1, .index = 29, .entry_type = .normal, .data = stop };
        const together = [_]replication_apply.DecodedCommittedEntry{ first, entries[0], entries[1] };
        // Use a fresh root with no committed route. Even a duplicate
        // installation in this Ready must unwind the owned decode.
        var scratch = std.testing.tmpDir(.{});
        defer scratch.cleanup();
        const path = try std.fmt.allocPrintSentinel(alloc, ".zig-cache/tmp/{s}/empty-prefix", .{scratch.sub_path}, 0);
        defer alloc.free(path);
        var empty = try docstore.DocStore.open(alloc, path.ptr, .{});
        defer empty.close();
        const fresh = ApplyStore.StatementPrefix{ .store = &empty, .group = 91 };
        try std.testing.expectError(error.InvalidTimelinePosition, ApplyStore.describeDecodedEntries(fresh, alloc, &.{ gate, first }, 28, true, null));
        const fold = try ApplyStore.describeDecodedEntries(fresh, alloc, &together, 29, true, null);
        defer ApplyStore.freeEntryMetadata(alloc, fold);
        try std.testing.expectEqualDeep(intent.logicalDigest(), fold.drain.?);
        try std.testing.expectEqualDeep(route.*, fold.install.?.record);
        try std.testing.expectEqualDeep(metadata.operations, fold.operations[1..]);
        // A follower can apply the floor and the install in a single
        // Ready. A later floor must never authorize an earlier control.
        const versions = @import("../../common/data_raft_protocol.zig");
        const floor = versions.statement_version;
        const wire_floor = try data_raft_batch.encodeProtocolBarrier(alloc, "docs", floor);
        defer alloc.free(wire_floor);
        const upgrade = @TypeOf(first){ .term = 1, .index = 29, .entry_type = .normal, .data = @constCast(wire_floor) };
        const upgraded = try ApplyStore.describeDecodedEntries(fresh, alloc, &.{ upgrade, first }, 28, true, null);
        defer ApplyStore.freeEntryMetadata(alloc, upgraded);
        try std.testing.expectEqual(2, upgraded.operations.len);
        var projection = std.heap.ArenaAllocator.init(alloc);
        defer projection.deinit();
        const a = projection.allocator();
        var staged: std.ArrayListUnmanaged(docstore.OwnedKVPair) = .empty;
        var removed: std.ArrayListUnmanaged([]u8) = .empty;
        try std.testing.expectError(error.UnsupportedBatchProtocolVersion, shard_state_store.appendOperationEffects(&empty, a, 91, &.{ upgraded.operations[1], upgraded.operations[0] }, &staged, &removed));
        for ([_]u16{ versions.batch_split_destination_protocol_version, versions.batch_protocol_version, versions.raft_portable_native_snapshot_protocol_version }) |earlier| {
            var inactive: std.ArrayListUnmanaged(docstore.OwnedKVPair) = .empty;
            try std.testing.expectError(error.UnsupportedBatchProtocolVersion, shard_state_store.appendOperationEffects(&empty, a, 91, &.{
                .{ .set_raft_batch_protocol = earlier },
                upgraded.operations[1],
            }, &inactive, &removed));
        }
        try shard_state_store.stageOrderedStatementDrain(&empty, a, 91, upgraded.drain.?, &staged);
        try shard_state_store.stageOrderedStatementRoute(&empty, a, 91, &upgraded.install.?.record, &staged);
        try shard_state_store.appendOperationEffects(&empty, a, 91, upgraded.operations, &staged, &removed);
        const legacy = @TypeOf(first){ .term = 2, .index = 31, .entry_type = .normal, .data = @constCast("put:a=legacy") };
        try std.testing.expectError(error.MissingTimelineStamp, ApplyStore.describeDecodedEntries(fresh, alloc, &.{ first, legacy }, 29, true, null));
        try std.testing.expectError(error.MissingTimelineStamp, ApplyStore.describeDecodedEntries(prefix, alloc, &.{legacy}, 30, true, null));
        var election = legacy;
        election.data = &.{};
        const empty_command = try ApplyStore.describeDecodedEntries(fresh, alloc, &.{ first, election }, 29, true, null);
        defer ApplyStore.freeEntryMetadata(alloc, empty_command);
        try std.testing.expectEqual(1, empty_command.operations.len);
        try std.testing.expectError(error.InvalidTimelinePosition, ApplyStore.describeDecodedEntries(fresh, alloc, &.{ first, first }, 29, true, null));
        try std.testing.expectError(error.MissingTimelineBaseline, ApplyStore.describeDecodedEntries(fresh, alloc, &together, 30, true, null));
    }

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/installed-apply", .{tmp.sub_path});
    defer alloc.free(root);
    const cfg: ApplyStoreConfig = .{ .root_dir = root, .native_source_delegate = true };
    {
        var owner = try ApplyStore.init(alloc, cfg);
        defer owner.deinit();
        try owner.installSnapshotWithNativeSource(alloc, 91, 30, snapshot, native);
        const suffix = try replication_apply.encodeCommittedEntries(alloc, &.{
            .{ .term = 2, .index = 31, .entry_type = .normal, .data = bytes },
            .{ .term = 2, .index = 32, .entry_type = .normal, .data = close },
        });
        defer alloc.free(suffix);
        try owner.snapshotBuilder().applyBatch(.{ .group_id = 91, .commit_index = 32, .entries_bytes = suffix });
    }
    var reopened = try ApplyStore.init(alloc, cfg);
    defer reopened.deinit();
    try std.testing.expectError(error.ConflictingDataApplyBatch, reopened.statementRouteBytesForEntry(alloc, 91, 3, 31, bytes));
    try std.testing.expectError(error.ConflictingDataApplyBatch, reopened.statementRouteBytesForEntry(alloc, 91, 2, 31, close));
    const admission = try reopened.observeMergeMembership(alloc, 91);
    try std.testing.expect(admission.installed());
    try std.testing.expect(!admission.isSealed());
    try std.testing.expectEqual(32, admission.applied_index);
    const persisted = try reopened.statementRouteBytesForEntry(alloc, 91, 2, 31, bytes);
    defer alloc.free(persisted);
    var recovered = try @import("../statement_route.zig").decode(alloc, 91, persisted);
    defer recovered.deinit();
    // The standalone runtime owns the decoded route after the encoded
    // buffer is released. The linked owner returns the same wire bytes.
    {
        const stripe = reopened.batchShard(91);
        try stripe.generation_preparations.putNoClobber(reopened.alloc, 91, .append);
        defer reopened.finishGenerationPreparationLocked(stripe, 91);
        const during = try reopened.installedStatementRouteBytes(alloc, 91);
        defer alloc.free(during);
        try std.testing.expectEqualSlices(u8, persisted, during);
        stripe.generation_preparations.getPtr(91).?.* = .replace;
        try std.testing.expectError(error.SplitSourceProjectionNotReady, reopened.installedStatementRouteBytes(alloc, 91));
    }
    const direct = try reopened.installedStatementRoute(alloc, 91);
    defer direct.deinit();
    {
        const wire_route = try reopened.installedStatementRouteBytes(alloc, 91);
        defer alloc.free(wire_route);
        try std.testing.expectEqualSlices(u8, persisted, wire_route);
    }
    try std.testing.expectEqualDeep(recovered.value, direct.value);
    const resolved = try recovered.value.forEntry(91, .{ .term = 2, .index = 31 });
    try std.testing.expectEqualStrings(target.table, resolved.table);
    try std.testing.expectEqualDeep(target.descriptor, resolved.descriptor);

    // The follower can receive the close and freeze in a single Ready.
    // Verify the full window again after reopening with only the suffix
    // cached as the latest durable batch.
    {
        const cmd = @import("../statement_entry.zig").SealCommand{
            .action = .freeze,
            .prior_cut = route.logical_digest,
            .predecessor = .{ .term = 2, .index = 31 },
            .seal = .{ .plan = @splat(15), .bounds = route.bounds },
        };
        const freeze = try cmd.encode(alloc, target);
        defer alloc.free(freeze);
        const window = try replication_apply.encodeCommittedEntries(alloc, &.{
            .{ .term = 2, .index = 31, .entry_type = .normal, .data = close },
            .{ .term = 3, .index = 32, .entry_type = .normal, .data = freeze },
        });
        defer alloc.free(window);
        const dir = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/combined-freeze", .{tmp.sub_path});
        defer alloc.free(dir);
        for (0..2) |attempt| {
            var follower = try ApplyStore.init(alloc, .{ .root_dir = dir, .native_source_delegate = true });
            defer follower.deinit();
            if (attempt == 0) {
                try follower.installSnapshotWithNativeSource(alloc, 91, 30, snapshot, native);
            }
            try follower.snapshotBuilder().applyBatch(.{ .group_id = 91, .commit_index = 32, .entries_bytes = window });
            const frozen = try follower.observeMergeMembership(alloc, 91);
            try std.testing.expect(frozen.isSealed());
            try std.testing.expectEqualDeep(cmd.seal, frozen.statement_head.?.seal.?);
            try std.testing.expectEqual(3, frozen.statement_head.?.position.term);
            try std.testing.expectEqual(32, frozen.statement_head.?.position.index);
            try std.testing.expectEqual(32, frozen.applied_index);
        }
    }

    // A raw decision must retire the existing proof. A stale or foreign
    // native root must never reinstate it, even if it still contains "a".
    {
        const local = @import("antfly_local_sources");
        const receipts = local.storage_db_apply_receipts;
        const binding = receipts.visibility.Binding{
            .root = 901,
            .namespace = .{ .table_id = 7, .shard_id = 21, .range_id = 21 },
        };
        const history = receipts.visibility.Owner{ .lineage = lineage, .incarnation = binding.domain().? };
        const physical = try local.storage_internal_keys.documentKeyAlloc(alloc, "a");
        defer alloc.free(physical);
        {
            var txn = try native.beginWriteTxn();
            errdefer txn.abort();
            _ = try receipts.stageVisibility(&txn, .{ .owner = history, .term = 2, .index = 32, .predecessor = 30 }, .{ .close = @fromBackingInt(1 << 90) });
            try txn.put(physical, "{}");
            try txn.commit();
        }
        const before = (try reopened.latestBatchForTransition(91)).?;
        const full = AppliedDataRange{ .start = "", .end = "" };
        try std.testing.expect(try reopened.reconcileGroupSnapshotFromAuthoritativeStoreAtRootIncarnation(alloc, 91, before, binding.root, full, native, 1, 1));
        const id: [16]u8 = @splat(7);
        const instant: u128 = 1 << 91;
        const prepare = try ordered.encodeParticipant(alloc, target, .{ .id = id, .groups = &.{91}, .operation = .{ .prepare = .{
            .physical = 1,
            .dependency = @splat(0),
            .proposed = @bitCast(std.mem.nativeToBig(u128, instant)),
            .writes = &.{},
            .deletes = &.{"a"},
        } } });
        defer alloc.free(prepare);
        const resolution_instant = SingleOwner.prepared(instant);
        const plan = try ordered.DecisionPlan.collect(id, true, 100, resolution_instant, SingleOwner{});
        const decision = try plan.encode(alloc, target, &resolution_instant);
        defer alloc.free(decision);
        const suffix = try replication_apply.encodeCommittedEntries(alloc, &.{
            .{ .term = 2, .index = 33, .entry_type = .normal, .data = prepare },
            .{ .term = 2, .index = 34, .entry_type = .normal, .data = decision },
        });
        defer alloc.free(suffix);
        try reopened.snapshotBuilder().applyBatch(.{ .group_id = 91, .commit_index = 34, .entries_bytes = suffix });
        // A leader change advances raw progress without a native effect.
        // Prune the identities, serialize the actual controls and verify
        // both local reconciliation and installation on a fresh replica.
        const noop = try replication_apply.encodeCommittedEntries(alloc, &.{
            .{ .term = 3, .index = 35, .entry_type = .normal, .data = @constCast("") },
        });
        defer alloc.free(noop);
        try reopened.snapshotBuilder().applyBatch(.{ .group_id = 91, .commit_index = 35, .entries_bytes = noop });
        var output: std.Io.Writer.Allocating = .init(alloc);
        defer output.deinit();
        {
            const prepared = (try reopened.prepareSnapshotHandle(91, 35)).?;
            defer prepared.destroy();
            const checkpoint = "native checkpoint";
            try shard_state_store.writeNativeSnapshotPrefixTxn(&prepared.txn, alloc, 91, &output.writer, checkpoint.len, null, null);
            try output.writer.writeAll(checkpoint);
        }
        const compacted = output.written();
        const stream = try shard_state_store.GroupStateSnapshotStream.init(compacted);
        const cut = (try shard_state_store.snapshotStatementCut(alloc, 91, stream, 35)).?;
        try std.testing.expectEqual(34, cut.effect.index);
        try std.testing.expectEqual(2, cut.effect.term);
        const replica_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/snapshot-replica", .{tmp.sub_path});
        defer alloc.free(replica_path);
        var replica = try ApplyStore.init(alloc, .{ .root_dir = replica_path, .native_source_delegate = true });
        defer replica.deinit();
        try std.testing.expectError(error.InvalidTimelinePosition, replica.installSnapshotWithNativeSource(alloc, 91, 35, compacted, native));
        const after = (try reopened.latestBatchForTransition(91)).?;
        try std.testing.expectError(error.SplitSourceProjectionNotReady, reopened.reconcileGroupSnapshotFromAuthoritativeStoreAtRootIncarnation(alloc, 91, after, binding.root, full, native, 1, 1));
        {
            var txn = try native.beginWriteTxn();
            errdefer txn.abort();
            _ = try receipts.stageVisibility(&txn, .{ .owner = history, .term = 2, .index = 33, .predecessor = 32 }, .{ .prepare = .{
                .id = id,
                .vote = .{ .physical = 1, .dependency = @fromBackingInt(0), .proposed = @fromBackingInt(instant) },
            } });
            try txn.commit();
        }
        {
            var txn = try native.beginWriteTxn();
            errdefer txn.abort();
            _ = try receipts.stageVisibility(&txn, .{ .owner = history, .term = 2, .index = 34, .predecessor = 33 }, .{ .resolve = .{ .id = id, .commit = @as(@FieldType(receipts.visibility.Progress, "closed"), @fromBackingInt(instant)) } });
            try txn.delete(physical);
            try txn.commit();
        }
        try std.testing.expectError(error.IncompatibleTimeline, reopened.reconcileGroupSnapshotFromAuthoritativeStoreAtRootIncarnation(alloc, 91, after, binding.root + 1, full, native, 1, 1));
        // A cold snapshot imports authoritative rows, so it already
        // excludes the delete. The running raw follower has not repaired.
        try replica.installSnapshotWithNativeSource(alloc, 91, 35, compacted, native);
        const restored_after = (try replica.latestBatchForTransition(91)).?;
        try std.testing.expect(try replica.reconcileGroupSnapshotFromAuthoritativeStoreAtRootIncarnation(alloc, 91, restored_after, binding.root, full, native, 1, 1));
        const restored = try replica.groupState(alloc, 91);
        defer shard_state_store.freeGroupStateEntries(alloc, restored);
        try std.testing.expectEqual(0, restored.len);
        const stale_rows = try reopened.groupState(alloc, 91);
        defer shard_state_store.freeGroupStateEntries(alloc, stale_rows);
        try std.testing.expectEqual(1, stale_rows.len);

        const source_floor = blk: {
            var reader = try native.beginReadTxn();
            defer reader.abort();
            break :blk (try receipts.visibility.Progress.load(&reader, history)).closed;
        };
        const source_close = try ordered.encode(alloc, target, .{ .close = source_floor }, null);
        defer alloc.free(source_close);
        // Source steps, like seals, must see the exact preceding raw
        // prefix even if Raft delivers the entire suffix together.
        var control = ordered.SourceControl{ .transition = 77, .attempt = 1, .destination = 92, .prior = route.logical_digest, .boundary = "A\x00\xff", .kind = .prepare };
        // A source can be asked to retire without any projection work.
        // Preflight the same envelope the followers will replay.
        var abort_control = control;
        abort_control.kind = .rollback;
        abort_control.allow_unprepared = true;
        abort_control.original = .{ .start = "", .end = "" };
        const early_cancel = try abort_control.encode(alloc, source_close);
        defer alloc.free(early_cancel);
        try reopened.checkStatementHandoff(alloc, 91, 3, 36, early_cancel);
        abort_control.original = .{ .start = "", .end = "z" };
        const bad_cancel = try abort_control.encode(alloc, source_close);
        defer alloc.free(bad_cancel);
        try std.testing.expectError(error.InvalidTimelineOwner, reopened.checkStatementHandoff(alloc, 91, 3, 36, bad_cancel));
        const begin_copy = try control.encode(alloc, source_close);
        defer alloc.free(begin_copy);
        try reopened.checkStatementHandoff(alloc, 91, 3, 36, begin_copy);
        control.kind = .start;
        const start_copy = try control.encode(alloc, source_close);
        defer alloc.free(start_copy);
        try std.testing.expectError(error.ConflictingSplitTransition, reopened.checkStatementHandoff(alloc, 91, 3, 36, start_copy));
        control.kind = .acknowledge;
        control.sequence = 0;
        const confirm_copy = try control.encode(alloc, source_close);
        defer alloc.free(confirm_copy);
        const steps = try replication_apply.encodeCommittedEntries(alloc, &.{
            .{ .term = 3, .index = 36, .entry_type = .normal, .data = begin_copy },
            .{ .term = 3, .index = 37, .entry_type = .normal, .data = start_copy },
            .{ .term = 3, .index = 38, .entry_type = .normal, .data = confirm_copy },
        });
        defer alloc.free(steps);
        try reopened.snapshotBuilder().applyBatch(.{ .group_id = 91, .commit_index = 38, .entries_bytes = steps });
        const raw_after = (try reopened.latestBatchForTransition(91)).?;
        try std.testing.expectError(error.SplitSourceProjectionNotReady, reopened.reconcileGroupSnapshotFromAuthoritativeStoreAtRootIncarnation(alloc, 91, raw_after, binding.root, full, native, 1, 1));
        try std.testing.expectError(error.SplitSourceProjectionNotReady, reopened.captureSplitHandoff(alloc, 91));
        try std.testing.expect(try reopened.captureVerifiedSplitHandoffAtRootIncarnation(alloc, 91, raw_after, binding.root) == null);
        for (36..39) |n| {
            var txn = try native.beginWriteTxn();
            errdefer txn.abort();
            _ = try receipts.stageVisibility(&txn, .{ .owner = history, .term = 3, .index = n, .predecessor = if (n == 36) 34 else n - 1 }, .{ .close = source_floor });
            try txn.commit();
        }
        try std.testing.expect(try reopened.reconcileGroupSnapshotFromAuthoritativeStoreAtRootIncarnation(alloc, 91, raw_after, binding.root, full, native, 1, 1));
        const verified_copy = (try reopened.captureVerifiedSplitHandoffAtRootIncarnation(alloc, 91, raw_after, binding.root)).?;
        defer shard_state_store.freeHandoff(alloc, verified_copy);
        try std.testing.expectEqualStrings(control.boundary, verified_copy.byte_range.start);
        try std.testing.expectEqual(0, verified_copy.entries.len);
        const repaired_rows = try reopened.groupState(alloc, 91);
        defer shard_state_store.freeGroupStateEntries(alloc, repaired_rows);
        try std.testing.expectEqual(0, repaired_rows.len);
        const narrowed = try reopened.currentRange(alloc, 91);
        defer range_state.freeRange(alloc, narrowed);
        try std.testing.expectEqualStrings(control.boundary, narrowed.end);
        const acked = (try reopened.currentSplitAcknowledgement(alloc, 91)).?;
        try std.testing.expectEqual(control.transition, acked.transition_id);
        var right_rows = rows;
        right_rows.writes = &.{.{ .key = "doc:z", .value = "{}" }};
        right_rows.deletes = &.{};
        right_rows.timestamp_ns = 21;
        const rhs = try ordered.encode(alloc, target, .{ .rows = .{ .lineage = lineage, .physical = 21 } }, right_rows);
        defer alloc.free(rhs);
        right_rows.writes = &.{};
        right_rows.deletes = &.{"doc:z"};
        right_rows.timestamp_ns = 22;
        const remove_rhs = try ordered.encode(alloc, target, .{ .rows = .{ .lineage = lineage, .physical = 22 } }, right_rows);
        defer alloc.free(remove_rhs);
        const sparse = try replication_apply.encodeCommittedEntries(alloc, &.{
            .{ .term = 3, .index = 39, .entry_type = .normal, .data = rhs },
            .{ .term = 3, .index = 40, .entry_type = .normal, .data = source_close },
            .{ .term = 3, .index = 41, .entry_type = .normal, .data = remove_rhs },
        });
        defer alloc.free(sparse);
        try reopened.snapshotBuilder().applyBatch(.{ .group_id = 91, .commit_index = 41, .entries_bytes = sparse });
        try std.testing.expectEqual(@as(u64, 41), try reopened.currentSplitDeltaSequence(alloc, 91));
        for ([_]u64{ 39, 40, 41 }) |through| {
            control.sequence = through;
            const ack_step = try control.encode(alloc, source_close);
            defer alloc.free(ack_step);
            const outcome = reopened.checkStatementHandoff(alloc, 91, 3, 42, ack_step);
            if (through == 40) try std.testing.expectError(error.InvalidSplitDeltaSequence, outcome) else try outcome;
        }
        control.sequence = 42;
        const ahead = try control.encode(alloc, source_close);
        defer alloc.free(ahead);
        try std.testing.expectError(error.InvalidSplitDeltaSequence, reopened.checkStatementHandoff(alloc, 91, 3, 42, ahead));
        control.sequence = null;
        control.kind = .rollback;
        const cancel_copy = try control.encode(alloc, source_close);
        defer alloc.free(cancel_copy);
        try reopened.checkStatementHandoff(alloc, 91, 3, 42, cancel_copy);
        const cancel_batch = try replication_apply.encodeCommittedEntries(alloc, &.{.{ .term = 3, .index = 42, .entry_type = .normal, .data = cancel_copy }});
        defer alloc.free(cancel_batch);
        try reopened.snapshotBuilder().applyBatch(.{ .group_id = 91, .commit_index = 42, .entries_bytes = cancel_batch });
        try std.testing.expect(try reopened.currentSplitAcknowledgement(alloc, 91) == null);
        try std.testing.expectError(error.ConflictingSplitTransition, reopened.checkStatementHandoff(alloc, 91, 3, 43, begin_copy));

        // The restored replica has a certified, empty projection at 35.
        // Replay the same native closes, then project a literal put that
        // conflicts with a prepared delete. ABORT writes no postimage.
        const other_id: [16]u8 = @splat(8);
        const abort_vote: u128 = 1 << 92;
        const reserve = try ordered.encodeParticipant(alloc, target, .{ .id = other_id, .groups = &.{91}, .operation = .{ .prepare = .{
            .physical = 1,
            .dependency = @splat(0),
            .proposed = @bitCast(std.mem.nativeToBig(u128, abort_vote)),
            .writes = &.{},
            .deletes = &.{"doc:z"},
        } } });
        defer alloc.free(reserve);
        const resolution_abort_vote = SingleOwner.prepared(abort_vote);
        const aborted = try ordered.DecisionPlan.collect(other_id, false, 101, resolution_abort_vote, SingleOwner{});
        const abort_bytes = try aborted.encode(alloc, target, &resolution_abort_vote);
        defer alloc.free(abort_bytes);
        const projected = try replication_apply.encodeCommittedEntries(alloc, &.{
            .{ .term = 3, .index = 36, .entry_type = .normal, .data = source_close },
            .{ .term = 3, .index = 37, .entry_type = .normal, .data = source_close },
            .{ .term = 3, .index = 38, .entry_type = .normal, .data = source_close },
            .{ .term = 3, .index = 39, .entry_type = .normal, .data = reserve },
            .{ .term = 3, .index = 40, .entry_type = .normal, .data = rhs },
            .{ .term = 3, .index = 41, .entry_type = .normal, .data = abort_bytes },
        });
        defer alloc.free(projected);
        try replica.snapshotBuilder().applyBatch(.{ .group_id = 91, .commit_index = 41, .entries_bytes = projected });
        const speculative = try replica.groupState(alloc, 91);
        defer shard_state_store.freeGroupStateEntries(alloc, speculative);
        try std.testing.expectEqual(1, speculative.len);
        {
            var txn = try native.beginWriteTxn();
            errdefer txn.abort();
            _ = try receipts.stageVisibility(&txn, .{ .owner = history, .term = 3, .index = 39, .predecessor = 38 }, .{ .prepare = .{
                .id = other_id,
                .vote = .{ .physical = 1, .dependency = @fromBackingInt(0), .proposed = @fromBackingInt(abort_vote) },
            } });
            try txn.commit();
        }
        const conflicted = receipts.OrderedApplyReceipt{ .term = 3, .index = 40 };
        var rejection: receipts.visibility.MetadataReceipt = .{};
        const markers = (try rejection.prepareAt(native, conflicted, .metadata, binding)).?;
        var reason: [17]u8 = undefined;
        try native.tryPutOrderedMarkers(&.{ markers[0], markers[1], .{ .key = &receipts.visibility.rejection_key, .value = receipts.visibility.Rejection.intent_conflict.encode(conflicted, &reason) } });
        const final = (try replica.latestBatchForTransition(91)).?;
        try std.testing.expectError(error.SplitSourceProjectionNotReady, replica.reconcileGroupSnapshotFromAuthoritativeStoreAtRootIncarnation(alloc, 91, final, binding.root, full, native, 1, 1));
        {
            var txn = try native.beginWriteTxn();
            errdefer txn.abort();
            _ = try receipts.stageVisibility(&txn, .{ .owner = history, .term = 3, .index = 41, .predecessor = 40 }, .{ .resolve = .{ .id = other_id, .commit = null } });
            try txn.commit();
        }
        try std.testing.expect(try replica.reconcileGroupSnapshotFromAuthoritativeStoreAtRootIncarnation(alloc, 91, final, binding.root, full, native, 1, 1));
        const repaired = try replica.groupState(alloc, 91);
        defer shard_state_store.freeGroupStateEntries(alloc, repaired);
        try std.testing.expectEqual(0, repaired.len);

        // History admission can reject a literal put without any later
        // participant decision to retire the projection. The exact entry
        // must lose its proof before split handoff can trust this root.
        const refused: receipts.OrderedApplyReceipt = .{ .term = 4, .index = 42 };
        const pending_rows = try replication_apply.encodeCommittedEntries(alloc, &.{
            .{ .term = refused.term, .index = refused.index, .entry_type = .normal, .data = rhs },
        });
        defer alloc.free(pending_rows);
        try replica.snapshotBuilder().applyBatch(.{ .group_id = 91, .commit_index = refused.index, .entries_bytes = pending_rows });
        const projected_rows = try replica.groupState(alloc, 91);
        defer shard_state_store.freeGroupStateEntries(alloc, projected_rows);
        try std.testing.expectEqual(1, projected_rows.len);
        const current = (try replica.latestBatchForTransition(91)).?;
        try std.testing.expectError(error.ConflictingDataApplyBatch, replica.rejectStatementRows(91, 3, refused.index, rhs));
        try std.testing.expectError(error.ConflictingDataApplyBatch, replica.rejectStatementRows(91, refused.term, refused.index, remove_rhs));
        try std.testing.expectError(error.InvalidTimelinePosition, replica.rejectStatementRows(91, refused.term, refused.index + 1, rhs));
        var no_effect: receipts.visibility.MetadataReceipt = .{};
        const progress = (try no_effect.prepareAt(native, refused, .metadata, binding)).?;
        try native.tryPutOrderedMarkers(&.{ progress[0], progress[1], .{ .key = &receipts.visibility.rejection_key, .value = receipts.visibility.Rejection.history_full.encode(refused, &reason) } });
        for (0..2) |_| try replica.rejectStatementRows(91, refused.term, refused.index, rhs);
        try std.testing.expect(try replica.captureVerifiedSplitHandoffAtRootIncarnation(alloc, 91, current, binding.root) == null);
        try std.testing.expect(try replica.reconcileGroupSnapshotFromAuthoritativeStoreAtRootIncarnation(alloc, 91, current, binding.root, full, native, 1, 1));
        const after_refusal = try replica.groupState(alloc, 91);
        defer shard_state_store.freeGroupStateEntries(alloc, after_refusal);
        try std.testing.expectEqual(0, after_refusal.len);
    }
}

test "data raft protocol barrier persists and transfers in snapshots" {
    var source_tmp = std.testing.tmpDir(.{});
    defer source_tmp.cleanup();
    const source_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/protocol-source", .{source_tmp.sub_path});
    defer std.testing.allocator.free(source_root);

    var source = try ApplyStore.init(std.testing.allocator, .{ .root_dir = source_root });
    defer source.deinit();
    const barrier = try data_raft_batch.encodeProtocolBarrier(
        std.testing.allocator,
        "docs",
        data_raft_batch.merge_transition_protocol_version,
    );
    defer std.testing.allocator.free(barrier);
    const entries = try replication_apply.encodeCommittedEntries(std.testing.allocator, &.{.{
        .term = 1,
        .index = 1,
        .entry_type = .normal,
        .data = barrier,
    }});
    defer std.testing.allocator.free(entries);
    try source.snapshotBuilder().applyBatch(.{
        .group_id = 45,
        .commit_index = 1,
        .entries_bytes = entries,
    });
    try std.testing.expectEqual(
        data_raft_batch.merge_transition_protocol_version,
        try source.raftBatchProtocolVersionForRequest(45),
    );

    // A replacement leader can order a lower barrier before observing
    // the old term's activation. Replay must advance without downgrading.
    const lower = try data_raft_batch.encodeProtocolBarrier(std.testing.allocator, "docs", data_raft_batch.timestamp_protocol_version);
    defer std.testing.allocator.free(lower);
    try std.testing.expect(data_raft_batch.timestamp_protocol_version < data_raft_batch.merge_transition_protocol_version);
    const later = try replication_apply.encodeCommittedEntries(std.testing.allocator, &.{.{
        .term = 2,
        .index = 2,
        .entry_type = .normal,
        .data = lower,
    }});
    defer std.testing.allocator.free(later);
    try source.snapshotBuilder().applyBatch(.{ .group_id = 45, .commit_index = 2, .entries_bytes = later });
    try std.testing.expectEqual(data_raft_batch.merge_transition_protocol_version, try source.raftBatchProtocolVersionForRequest(45));

    const snapshot = try source.snapshotBuilder().buildSnapshot(std.testing.allocator, 45);
    defer std.testing.allocator.free(snapshot);
    var target_tmp = std.testing.tmpDir(.{});
    defer target_tmp.cleanup();
    const target_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/protocol-target", .{target_tmp.sub_path});
    defer std.testing.allocator.free(target_root);
    var target = try ApplyStore.init(std.testing.allocator, .{ .root_dir = target_root });
    defer target.deinit();
    try std.testing.expect(try target.snapshotBuilder().installSnapshot(
        std.testing.allocator,
        45,
        2,
        snapshot,
    ));
    try std.testing.expectEqual(
        data_raft_batch.merge_transition_protocol_version,
        try target.raftBatchProtocolVersionForRequest(45),
    );
}

test "data raft protocol request observation never waits for generation preparation" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/protocol-busy", .{tmp.sub_path});
    defer std.testing.allocator.free(root);
    var store = try ApplyStore.init(std.testing.allocator, .{ .root_dir = root });
    defer store.deinit();

    const group_id: u64 = 46;
    const shard = store.batchShard(group_id);
    {
        shard.mutex.lockUncancelable(store.runtimeIo());
        defer shard.mutex.unlock(store.runtimeIo());
        try shard.generation_preparations.put(std.testing.allocator, group_id, .replace);
    }
    defer store.cancelGenerationPreparation(group_id);

    try std.testing.expectError(
        error.SplitSourceProjectionNotReady,
        store.raftBatchProtocolVersionForRequest(group_id),
    );
}

test "data raft apply store accepts equivalent restart replay with different batch boundaries" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/data-apply-replay", .{tmp.sub_path});
    defer std.testing.allocator.free(root);

    {
        var store = try ApplyStore.init(std.testing.allocator, .{ .root_dir = root });
        defer store.deinit();
        const first = try replication_apply.encodeCommittedEntries(std.testing.allocator, &.{
            .{ .term = 1, .index = 1, .entry_type = .normal, .data = @constCast("put:a=1") },
        });
        defer std.testing.allocator.free(first);
        try store.snapshotBuilder().applyBatch(.{
            .group_id = 32,
            .commit_index = 1,
            .entries_bytes = first,
        });

        const second = try replication_apply.encodeCommittedEntries(std.testing.allocator, &.{
            .{ .term = 1, .index = 2, .entry_type = .normal, .data = @constCast("put:b=2") },
            .{ .term = 1, .index = 3, .entry_type = .normal, .data = @constCast("put:c=3") },
        });
        defer std.testing.allocator.free(second);
        try store.snapshotBuilder().applyBatch(.{
            .group_id = 32,
            .commit_index = 3,
            .entries_bytes = second,
        });
    }

    {
        var store = try ApplyStore.init(std.testing.allocator, .{ .root_dir = root });
        defer store.deinit();
        const replay = try replication_apply.encodeCommittedEntries(std.testing.allocator, &.{
            .{ .term = 1, .index = 1, .entry_type = .normal, .data = @constCast("put:a=1") },
            .{ .term = 1, .index = 2, .entry_type = .normal, .data = @constCast("put:b=2") },
            .{ .term = 1, .index = 3, .entry_type = .normal, .data = @constCast("put:c=3") },
        });
        defer std.testing.allocator.free(replay);
        try store.snapshotBuilder().applyBatch(.{
            .group_id = 32,
            .commit_index = 3,
            .entries_bytes = replay,
        });

        const suffix = try replication_apply.encodeCommittedEntries(std.testing.allocator, &.{
            .{ .term = 1, .index = 3, .entry_type = .normal, .data = @constCast("put:c=3") },
        });
        defer std.testing.allocator.free(suffix);
        try store.snapshotBuilder().applyBatch(.{
            .group_id = 32,
            .commit_index = 3,
            .entries_bytes = suffix,
        });

        const conflicting_overlap = try replication_apply.encodeCommittedEntries(std.testing.allocator, &.{
            .{ .term = 1, .index = 2, .entry_type = .normal, .data = @constCast("put:b=wrong") },
            .{ .term = 1, .index = 3, .entry_type = .normal, .data = @constCast("put:c=3") },
        });
        defer std.testing.allocator.free(conflicting_overlap);
        try std.testing.expectError(error.ConflictingDataApplyBatch, store.snapshotBuilder().applyBatch(.{
            .group_id = 32,
            .commit_index = 3,
            .entries_bytes = conflicting_overlap,
        }));

        const conflicting = try replication_apply.encodeCommittedEntries(std.testing.allocator, &.{
            .{ .term = 1, .index = 3, .entry_type = .normal, .data = @constCast("put:c=wrong") },
        });
        defer std.testing.allocator.free(conflicting);
        try std.testing.expectError(error.ConflictingDataApplyBatch, store.snapshotBuilder().applyBatch(.{
            .group_id = 32,
            .commit_index = 3,
            .entries_bytes = conflicting,
        }));

        const conflicting_term = try replication_apply.encodeCommittedEntries(std.testing.allocator, &.{
            .{ .term = 2, .index = 3, .entry_type = .normal, .data = @constCast("put:c=3") },
        });
        defer std.testing.allocator.free(conflicting_term);
        try std.testing.expectError(error.ConflictingDataApplyBatch, store.snapshotBuilder().applyBatch(.{
            .group_id = 32,
            .commit_index = 3,
            .entries_bytes = conflicting_term,
        }));

        const conflicting_type = try replication_apply.encodeCommittedEntries(std.testing.allocator, &.{
            .{ .term = 1, .index = 3, .entry_type = .conf_change, .data = @constCast("put:c=3") },
        });
        defer std.testing.allocator.free(conflicting_type);
        try std.testing.expectError(error.ConflictingDataApplyBatch, store.snapshotBuilder().applyBatch(.{
            .group_id = 32,
            .commit_index = 3,
            .entries_bytes = conflicting_type,
        }));

        const batch = (try store.latestBatch(32)) orelse return error.MissingDataBatch;
        try std.testing.expectEqual(@as(u64, 3), batch.commit_index);
        try std.testing.expectEqual(@as(usize, 2), batch.entry_count);
        try std.testing.expectEqual(@as(u64, 1), batch.last_entry_term);
        try std.testing.expectEqual(@as(u64, 3), batch.last_entry_index);
        const normal_entries = try store.appliedNormalEntries(std.testing.allocator, 32);
        defer {
            for (normal_entries) |entry| std.testing.allocator.free(entry.data);
            std.testing.allocator.free(normal_entries);
        }
        try std.testing.expectEqual(@as(usize, 3), normal_entries.len);

        const group_state = try store.groupState(std.testing.allocator, 32);
        defer {
            for (group_state) |entry| {
                std.testing.allocator.free(entry.key);
                std.testing.allocator.free(entry.value);
            }
            std.testing.allocator.free(group_state);
        }
        try std.testing.expectEqual(@as(usize, 3), group_state.len);
        try std.testing.expectEqualStrings("1", group_state[0].value);
        try std.testing.expectEqualStrings("2", group_state[1].value);
        try std.testing.expectEqualStrings("3", group_state[2].value);
    }
}

test "data raft apply store rejects conflicting and malformed advancing overlap" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/data-apply-forward-overlap", .{tmp.sub_path});
    defer std.testing.allocator.free(root);
    var store = try ApplyStore.init(std.testing.allocator, .{ .root_dir = root });
    defer store.deinit();

    const initial = try replication_apply.encodeCommittedEntries(std.testing.allocator, &.{
        .{ .term = 1, .index = 1, .entry_type = .normal, .data = @constCast("put:a=1") },
        .{ .term = 1, .index = 2, .entry_type = .normal, .data = @constCast("put:b=2") },
    });
    defer std.testing.allocator.free(initial);
    try store.snapshotBuilder().applyBatch(.{
        .group_id = 36,
        .commit_index = 2,
        .entries_bytes = initial,
    });

    const conflicting_overlap = try replication_apply.encodeCommittedEntries(std.testing.allocator, &.{
        .{ .term = 2, .index = 2, .entry_type = .normal, .data = @constCast("put:b=wrong") },
        .{ .term = 2, .index = 3, .entry_type = .normal, .data = @constCast("put:c=3") },
    });
    defer std.testing.allocator.free(conflicting_overlap);
    try std.testing.expectError(error.ConflictingDataApplyBatch, store.snapshotBuilder().applyBatch(.{
        .group_id = 36,
        .commit_index = 3,
        .entries_bytes = conflicting_overlap,
    }));

    const discontinuous_overlap = try replication_apply.encodeCommittedEntries(std.testing.allocator, &.{
        .{ .term = 1, .index = 2, .entry_type = .normal, .data = @constCast("put:b=2") },
        .{ .term = 2, .index = 4, .entry_type = .normal, .data = @constCast("put:d=4") },
    });
    defer std.testing.allocator.free(discontinuous_overlap);
    try std.testing.expectError(error.ConflictingDataApplyBatch, store.snapshotBuilder().applyBatch(.{
        .group_id = 36,
        .commit_index = 4,
        .entries_bytes = discontinuous_overlap,
    }));

    const wrong_commit = try replication_apply.encodeCommittedEntries(std.testing.allocator, &.{.{
        .term = 2,
        .index = 3,
        .entry_type = .normal,
        .data = @constCast("put:c=3"),
    }});
    defer std.testing.allocator.free(wrong_commit);
    try std.testing.expectError(error.ConflictingDataApplyBatch, store.snapshotBuilder().applyBatch(.{
        .group_id = 36,
        .commit_index = 4,
        .entries_bytes = wrong_commit,
    }));

    const valid_overlap = try replication_apply.encodeCommittedEntries(std.testing.allocator, &.{
        .{ .term = 1, .index = 2, .entry_type = .normal, .data = @constCast("put:b=2") },
        .{ .term = 2, .index = 3, .entry_type = .normal, .data = @constCast("put:c=3") },
    });
    defer std.testing.allocator.free(valid_overlap);
    try store.snapshotBuilder().applyBatch(.{
        .group_id = 36,
        .commit_index = 3,
        .entries_bytes = valid_overlap,
    });

    const batch = (try store.latestBatch(36)) orelse return error.MissingDataBatch;
    try std.testing.expectEqual(@as(u64, 3), batch.commit_index);
    const group_state = try store.groupState(std.testing.allocator, 36);
    defer {
        for (group_state) |entry| {
            std.testing.allocator.free(entry.key);
            std.testing.allocator.free(entry.value);
        }
        std.testing.allocator.free(group_state);
    }
    try std.testing.expectEqual(@as(usize, 3), group_state.len);
    try std.testing.expectEqualStrings("1", group_state[0].value);
    try std.testing.expectEqualStrings("2", group_state[1].value);
    try std.testing.expectEqualStrings("3", group_state[2].value);
}

test "data raft apply store accepts restart replay split below the durable watermark" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/data-apply-replay-split", .{tmp.sub_path});
    defer std.testing.allocator.free(root);

    {
        var store = try ApplyStore.init(std.testing.allocator, .{ .root_dir = root });
        defer store.deinit();
        const entries = try replication_apply.encodeCommittedEntries(std.testing.allocator, &.{
            .{ .term = 1, .index = 1, .entry_type = .normal, .data = @constCast("put:a=1") },
            .{ .term = 1, .index = 2, .entry_type = .normal, .data = @constCast("put:b=2") },
        });
        defer std.testing.allocator.free(entries);
        try store.snapshotBuilder().applyBatch(.{
            .group_id = 33,
            .commit_index = 2,
            .entries_bytes = entries,
        });
        const later = try replication_apply.encodeCommittedEntries(std.testing.allocator, &.{.{
            .term = 1,
            .index = 3,
            .entry_type = .normal,
            .data = @constCast("put:c=3"),
        }});
        defer std.testing.allocator.free(later);
        try store.snapshotBuilder().applyBatch(.{
            .group_id = 33,
            .commit_index = 3,
            .entries_bytes = later,
        });

        const shard = store.batchShard(33);
        shard.mutex.lockUncancelable(store.runtimeIo());
        defer shard.mutex.unlock(store.runtimeIo());
        const group_store = (try store.groupStoreLocked(shard, 33, false)) orelse return error.MissingGroupStore;
        var identity_key_buf: [176]u8 = undefined;
        const identity_key = try ApplyStore.entryIdentityKeyForGroup(&identity_key_buf, 33, 1);
        const identity = try group_store.store.get(std.testing.allocator, identity_key);
        defer std.testing.allocator.free(identity);
        try std.testing.expectEqual(@as(usize, @sizeOf(u64) + 1), identity.len);
        try std.testing.expectEqual(@as(u64, 1), std.mem.readInt(u64, identity[0..8], .little));
        try std.testing.expectEqual(@backingInt(raft_engine.core.types.EntryType.normal), identity[8]);
        var normal_key_buf: [160]u8 = undefined;
        const normal_key = try ApplyStore.normalEntryKeyForGroup(&normal_key_buf, 33, 1);
        const normal_data = try group_store.store.get(std.testing.allocator, normal_key);
        defer std.testing.allocator.free(normal_data);
        try std.testing.expectEqualStrings("put:a=1", normal_data);

        const legacy_payload = "put:b=2";
        var legacy_identity: [@sizeOf(u64) + 1 + legacy_payload.len]u8 = undefined;
        std.mem.writeInt(u64, legacy_identity[0..8], 1, .little);
        legacy_identity[8] = @backingInt(raft_engine.core.types.EntryType.normal);
        @memcpy(legacy_identity[9..], legacy_payload);
        const legacy_identity_key = try ApplyStore.entryIdentityKeyForGroup(&identity_key_buf, 33, 2);
        try group_store.store.put(legacy_identity_key, &legacy_identity);
    }

    {
        var store = try ApplyStore.init(std.testing.allocator, .{ .root_dir = root });
        defer store.deinit();
        const first = try replication_apply.encodeCommittedEntries(std.testing.allocator, &.{.{
            .term = 1,
            .index = 1,
            .entry_type = .normal,
            .data = @constCast("put:a=1"),
        }});
        defer std.testing.allocator.free(first);
        try store.snapshotBuilder().applyBatch(.{
            .group_id = 33,
            .commit_index = 1,
            .entries_bytes = first,
        });

        const conflicting_data = try replication_apply.encodeCommittedEntries(std.testing.allocator, &.{.{
            .term = 1,
            .index = 1,
            .entry_type = .normal,
            .data = @constCast("put:a=wrong"),
        }});
        defer std.testing.allocator.free(conflicting_data);
        try std.testing.expectError(error.ConflictingDataApplyBatch, store.snapshotBuilder().applyBatch(.{
            .group_id = 33,
            .commit_index = 1,
            .entries_bytes = conflicting_data,
        }));

        const conflicting_term = try replication_apply.encodeCommittedEntries(std.testing.allocator, &.{.{
            .term = 2,
            .index = 1,
            .entry_type = .normal,
            .data = @constCast("put:a=1"),
        }});
        defer std.testing.allocator.free(conflicting_term);
        try std.testing.expectError(error.ConflictingDataApplyBatch, store.snapshotBuilder().applyBatch(.{
            .group_id = 33,
            .commit_index = 1,
            .entries_bytes = conflicting_term,
        }));

        const conflicting_type = try replication_apply.encodeCommittedEntries(std.testing.allocator, &.{.{
            .term = 1,
            .index = 1,
            .entry_type = .conf_change,
            .data = @constCast("put:a=1"),
        }});
        defer std.testing.allocator.free(conflicting_type);
        try std.testing.expectError(error.ConflictingDataApplyBatch, store.snapshotBuilder().applyBatch(.{
            .group_id = 33,
            .commit_index = 1,
            .entries_bytes = conflicting_type,
        }));

        const second = try replication_apply.encodeCommittedEntries(std.testing.allocator, &.{.{
            .term = 1,
            .index = 2,
            .entry_type = .normal,
            .data = @constCast("put:b=2"),
        }});
        defer std.testing.allocator.free(second);
        try store.snapshotBuilder().applyBatch(.{
            .group_id = 33,
            .commit_index = 2,
            .entries_bytes = second,
        });

        const state = try store.groupState(std.testing.allocator, 33);
        defer shard_state_store.freeGroupStateEntries(std.testing.allocator, state);
        try std.testing.expectEqual(@as(usize, 3), state.len);
        try std.testing.expectEqualStrings("1", state[0].value);
        try std.testing.expectEqualStrings("2", state[1].value);
        try std.testing.expectEqualStrings("3", state[2].value);
    }
}

test "data raft apply store accepts restart replay split below the durable watermark during identity upgrade" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/data-apply-replay-upgrade", .{tmp.sub_path});
    defer std.testing.allocator.free(root);

    {
        var store = try ApplyStore.init(std.testing.allocator, .{ .root_dir = root });
        defer store.deinit();
        const legacy = try replication_apply.encodeCommittedEntries(std.testing.allocator, &.{.{
            .term = 2,
            .index = 1,
            .entry_type = .conf_change,
            .data = @constCast("legacy-admin"),
        }});
        defer std.testing.allocator.free(legacy);
        try store.snapshotBuilder().applyBatch(.{ .group_id = 34, .commit_index = 1, .entries_bytes = legacy });
        const later = try replication_apply.encodeCommittedEntries(std.testing.allocator, &.{.{
            .term = 2,
            .index = 2,
            .entry_type = .normal,
            .data = @constCast("put:upgrade=1"),
        }});
        defer std.testing.allocator.free(later);
        try store.snapshotBuilder().applyBatch(.{ .group_id = 34, .commit_index = 2, .entries_bytes = later });

        const shard = store.batchShard(34);
        shard.mutex.lockUncancelable(store.runtimeIo());
        defer shard.mutex.unlock(store.runtimeIo());
        const group_store = (try store.groupStoreLocked(shard, 34, false)) orelse return error.MissingGroupStore;
        var identity_key_buf: [176]u8 = undefined;
        const identity_key = try ApplyStore.entryIdentityKeyForGroup(&identity_key_buf, 34, 1);
        try group_store.store.delete(identity_key);
        var coverage_key_buf: [176]u8 = undefined;
        const coverage_key = try ApplyStore.entryIdentityCoverageKeyForGroup(&coverage_key_buf, 34);
        try group_store.store.delete(coverage_key);
    }

    {
        var store = try ApplyStore.init(std.testing.allocator, .{ .root_dir = root });
        defer store.deinit();
        const legacy = try replication_apply.encodeCommittedEntries(std.testing.allocator, &.{.{
            .term = 2,
            .index = 1,
            .entry_type = .conf_change,
            .data = @constCast("legacy-admin"),
        }});
        defer std.testing.allocator.free(legacy);
        try store.snapshotBuilder().applyBatch(.{ .group_id = 34, .commit_index = 1, .entries_bytes = legacy });

        const shard = store.batchShard(34);
        shard.mutex.lockUncancelable(store.runtimeIo());
        {
            defer shard.mutex.unlock(store.runtimeIo());
            const group_store = (try store.groupStoreLocked(shard, 34, false)) orelse return error.MissingGroupStore;
            var coverage_key_buf: [176]u8 = undefined;
            const coverage_key = try ApplyStore.entryIdentityCoverageKeyForGroup(&coverage_key_buf, 34);
            const coverage = try group_store.store.get(std.testing.allocator, coverage_key);
            defer std.testing.allocator.free(coverage);
            try std.testing.expectEqual(@as(usize, @sizeOf(u64)), coverage.len);
            try std.testing.expectEqual(@as(u64, 3), std.mem.readInt(u64, coverage[0..8], .little));
        }

        const covered = try replication_apply.encodeCommittedEntries(std.testing.allocator, &.{.{
            .term = 3,
            .index = 3,
            .entry_type = .conf_change_v2,
            .data = @constCast("covered-admin"),
        }});
        defer std.testing.allocator.free(covered);
        try store.snapshotBuilder().applyBatch(.{ .group_id = 34, .commit_index = 3, .entries_bytes = covered });
        const suffix = try replication_apply.encodeCommittedEntries(std.testing.allocator, &.{.{
            .term = 3,
            .index = 4,
            .entry_type = .normal,
            .data = @constCast("put:covered=1"),
        }});
        defer std.testing.allocator.free(suffix);
        try store.snapshotBuilder().applyBatch(.{ .group_id = 34, .commit_index = 4, .entries_bytes = suffix });
    }

    {
        var store = try ApplyStore.init(std.testing.allocator, .{ .root_dir = root });
        defer store.deinit();
        const conflicting = try replication_apply.encodeCommittedEntries(std.testing.allocator, &.{.{
            .term = 3,
            .index = 3,
            .entry_type = .conf_change_v2,
            .data = @constCast("wrong-covered-admin"),
        }});
        defer std.testing.allocator.free(conflicting);
        try std.testing.expectError(error.ConflictingDataApplyBatch, store.snapshotBuilder().applyBatch(.{
            .group_id = 34,
            .commit_index = 3,
            .entries_bytes = conflicting,
        }));
    }
}

test "data raft apply store accepts restart replay split below the durable watermark after identity pruning" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/data-apply-replay-prune", .{tmp.sub_path});
    defer std.testing.allocator.free(root);
    var store = try ApplyStore.init(std.testing.allocator, .{ .root_dir = root });
    defer store.deinit();

    const prefix = try replication_apply.encodeCommittedEntries(std.testing.allocator, &.{
        .{ .term = 4, .index = 1, .entry_type = .conf_change, .data = @constCast("admin-1") },
        .{ .term = 4, .index = 2, .entry_type = .conf_change_v2, .data = @constCast("admin-2") },
    });
    defer std.testing.allocator.free(prefix);
    try store.snapshotBuilder().applyBatch(.{ .group_id = 35, .commit_index = 2, .entries_bytes = prefix });
    const third = try replication_apply.encodeCommittedEntries(std.testing.allocator, &.{.{
        .term = 4,
        .index = 3,
        .entry_type = .normal,
        .data = @constCast("put:pruned=1"),
    }});
    defer std.testing.allocator.free(third);
    try store.snapshotBuilder().applyBatch(.{ .group_id = 35, .commit_index = 3, .entries_bytes = third });

    try std.testing.expectError(error.AppliedSnapshotIndexMismatch, store.snapshotBuilder().prepareSnapshot(35, 2));
    {
        const shard = store.batchShard(35);
        shard.mutex.lockUncancelable(store.runtimeIo());
        defer shard.mutex.unlock(store.runtimeIo());
        const group_store = (try store.groupStoreLocked(shard, 35, false)) orelse return error.MissingGroupStore;
        var identity_key_buf: [176]u8 = undefined;
        const identity_key = try ApplyStore.entryIdentityKeyForGroup(&identity_key_buf, 35, 1);
        const retained = try group_store.store.get(std.testing.allocator, identity_key);
        defer std.testing.allocator.free(retained);
    }

    const pinned = (try store.pinSnapshotHandle(35, 3)) orelse return error.MissingDataSnapshotSource;
    pinned.destroy();
    const retained = try store.committedNormalEntry(std.testing.allocator, 35, 4, 3, 64);
    defer std.testing.allocator.free(retained);
    try std.testing.expectEqualStrings("put:pruned=1", retained);
    const preserved = (try store.snapshotBuilderWithHistory(.retain).prepareSnapshot(35, 3)) orelse return error.MissingDataSnapshotSource;
    preserved.deinit();
    const retained_entry = try store.committedNormalEntry(std.testing.allocator, 35, 4, 3, 1024);
    defer std.testing.allocator.free(retained_entry);
    try std.testing.expectEqualStrings("put:pruned=1", retained_entry);

    const snapshot = (try store.snapshotBuilder().prepareSnapshot(35, 3)) orelse return error.MissingDataSnapshotSource;
    snapshot.deinit();
    const uncommitted = try store.committedNormalEntry(std.testing.allocator, 35, 4, 3, 1024);
    defer std.testing.allocator.free(uncommitted);
    try std.testing.expectEqualStrings("put:pruned=1", uncommitted);
    try store.snapshotBuilder().snapshotCompacted(35, 3, 3);
    {
        const shard = store.batchShard(35);
        shard.mutex.lockUncancelable(store.runtimeIo());
        defer shard.mutex.unlock(store.runtimeIo());
        const group_store = (try store.groupStoreLocked(shard, 35, false)) orelse return error.MissingGroupStore;
        var identity_key_buf: [176]u8 = undefined;
        for (1..4) |index| {
            const identity_key = try ApplyStore.entryIdentityKeyForGroup(&identity_key_buf, 35, index);
            try std.testing.expectError(error.NotFound, group_store.store.get(std.testing.allocator, identity_key));
        }
        var coverage_key_buf: [176]u8 = undefined;
        const coverage_key = try ApplyStore.entryIdentityCoverageKeyForGroup(&coverage_key_buf, 35);
        const coverage = try group_store.store.get(std.testing.allocator, coverage_key);
        defer std.testing.allocator.free(coverage);
        try std.testing.expectEqual(@as(u64, 4), std.mem.readInt(u64, coverage[0..8], .little));
    }

    const missing_below_coverage = try replication_apply.encodeCommittedEntries(std.testing.allocator, &.{.{
        .term = 99,
        .index = 1,
        .entry_type = .conf_change,
        .data = @constCast("unverifiable-after-prune"),
    }});
    defer std.testing.allocator.free(missing_below_coverage);
    try store.snapshotBuilder().applyBatch(.{
        .group_id = 35,
        .commit_index = 1,
        .entries_bytes = missing_below_coverage,
    });

    const covered = try replication_apply.encodeCommittedEntries(std.testing.allocator, &.{.{
        .term = 5,
        .index = 4,
        .entry_type = .conf_change,
        .data = @constCast("covered-after-prune"),
    }});
    defer std.testing.allocator.free(covered);
    try store.snapshotBuilder().applyBatch(.{ .group_id = 35, .commit_index = 4, .entries_bytes = covered });
    const suffix = try replication_apply.encodeCommittedEntries(std.testing.allocator, &.{.{
        .term = 5,
        .index = 5,
        .entry_type = .normal,
        .data = @constCast("put:after-prune=1"),
    }});
    defer std.testing.allocator.free(suffix);
    try store.snapshotBuilder().applyBatch(.{ .group_id = 35, .commit_index = 5, .entries_bytes = suffix });

    const covered_mismatch = try replication_apply.encodeCommittedEntries(std.testing.allocator, &.{.{
        .term = 5,
        .index = 4,
        .entry_type = .conf_change,
        .data = @constCast("wrong-covered-after-prune"),
    }});
    defer std.testing.allocator.free(covered_mismatch);
    try std.testing.expectError(error.ConflictingDataApplyBatch, store.snapshotBuilder().applyBatch(.{
        .group_id = 35,
        .commit_index = 4,
        .entries_bytes = covered_mismatch,
    }));

    {
        const shard = store.batchShard(35);
        shard.mutex.lockUncancelable(store.runtimeIo());
        defer shard.mutex.unlock(store.runtimeIo());
        const group_store = (try store.groupStoreLocked(shard, 35, false)) orelse return error.MissingGroupStore;
        var identity_key_buf: [176]u8 = undefined;
        const identity_key = try ApplyStore.entryIdentityKeyForGroup(&identity_key_buf, 35, 4);
        try group_store.store.delete(identity_key);
    }
    try std.testing.expectError(error.ConflictingDataApplyBatch, store.snapshotBuilder().applyBatch(.{
        .group_id = 35,
        .commit_index = 4,
        .entries_bytes = covered,
    }));
}

test "data raft apply store accepts equivalent restart replay with different batch boundaries under allocation failure" {
    const Runner = struct {
        fn run(alloc: std.mem.Allocator) !void {
            const encoded = try replication_apply.encodeCommittedEntries(alloc, &.{
                .{ .term = 6, .index = 1, .entry_type = .normal, .data = @constCast("put:a=one") },
                .{ .term = 6, .index = 2, .entry_type = .conf_change, .data = @constCast("admin") },
                .{ .term = 6, .index = 3, .entry_type = .normal, .data = @constCast("put:b=two") },
            });
            defer alloc.free(encoded);
            const metadata = try ApplyStore.describeEntries(alloc, encoded, 0);
            defer {
                for (metadata.normal_entries) |entry| alloc.free(entry.data);
                alloc.free(metadata.normal_entries);
                alloc.free(metadata.entry_identities);
                ApplyStore.freeDataOperations(alloc, metadata.operations);
            }
            try std.testing.expectEqual(@as(usize, 3), metadata.entry_identities.len);
            try std.testing.expectEqual(@as(usize, 2), metadata.normal_entries.len);
            try std.testing.expectEqual(@as(usize, 4), metadata.operations.len);
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Runner.run, .{});
}

test "data raft apply store admits one writable owner per root" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/data-apply-single-writer", .{tmp.sub_path});
    defer std.testing.allocator.free(root);

    var owner = try ApplyStore.init(std.testing.allocator, .{ .root_dir = root });
    defer owner.deinit();
    try std.testing.expectError(
        error.LsmRootWriterAlreadyOpen,
        ApplyStore.init(std.testing.allocator, .{ .root_dir = root }),
    );
}

test "data raft apply store separates normal and admin entries" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/data-apply-mixed", .{tmp.sub_path});
    defer std.testing.allocator.free(root);

    var store = try ApplyStore.init(std.testing.allocator, .{ .root_dir = root });
    defer store.deinit();

    const encoded = try replication_apply.encodeCommittedEntries(std.testing.allocator, &.{
        .{ .term = 8, .index = 40, .entry_type = .normal, .data = @constCast("put:x=1") },
        .{ .term = 8, .index = 41, .entry_type = .conf_change, .data = @constCast("admin-1") },
        .{ .term = 8, .index = 42, .entry_type = .conf_change_v2, .data = @constCast("admin-2") },
        .{ .term = 8, .index = 43, .entry_type = .normal, .data = @constCast("put:y=2") },
    });
    defer std.testing.allocator.free(encoded);

    try store.snapshotBuilder().applyBatch(.{
        .group_id = 44,
        .commit_index = 43,
        .entries_bytes = encoded,
    });

    const batch = (try store.latestBatch(44)) orelse return error.MissingDataBatch;
    try std.testing.expectEqual(@as(usize, 4), batch.entry_count);
    try std.testing.expectEqual(@as(usize, 2), batch.normal_entry_count);
    try std.testing.expectEqual(@as(usize, 2), batch.admin_entry_count);
    const normal_entries = try store.appliedNormalEntries(std.testing.allocator, 44);
    defer {
        for (normal_entries) |entry| std.testing.allocator.free(entry.data);
        std.testing.allocator.free(normal_entries);
    }
    try std.testing.expectEqual(@as(usize, 2), normal_entries.len);
    try std.testing.expectEqual(@as(u64, 40), normal_entries[0].index);
    try std.testing.expectEqual(@as(u64, 43), normal_entries[1].index);
    try std.testing.expectEqualStrings("put:y=2", normal_entries[1].data);

    const group_state = try store.groupState(std.testing.allocator, 44);
    defer {
        for (group_state) |entry| {
            std.testing.allocator.free(entry.key);
            std.testing.allocator.free(entry.value);
        }
        std.testing.allocator.free(group_state);
    }
    try std.testing.expectEqual(@as(usize, 2), group_state.len);
    try std.testing.expectEqualStrings("x", group_state[0].key);
    try std.testing.expectEqualStrings("1", group_state[0].value);
    try std.testing.expectEqualStrings("y", group_state[1].key);
    try std.testing.expectEqualStrings("2", group_state[1].value);

    const snapshot = try store.snapshotBuilder().buildSnapshot(std.testing.allocator, 44);
    defer std.testing.allocator.free(snapshot);
    try std.testing.expect(snapshot.len > 4);
}

test "data raft apply store applies delete operations into group state" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/data-apply-delete", .{tmp.sub_path});
    defer std.testing.allocator.free(root);

    var store = try ApplyStore.init(std.testing.allocator, .{ .root_dir = root });
    defer store.deinit();

    const first = try replication_apply.encodeCommittedEntries(std.testing.allocator, &.{
        .{ .term = 1, .index = 1, .entry_type = .normal, .data = @constCast("put:k=1") },
        .{ .term = 1, .index = 2, .entry_type = .normal, .data = @constCast("put:z=9") },
    });
    defer std.testing.allocator.free(first);
    try store.snapshotBuilder().applyBatch(.{
        .group_id = 77,
        .commit_index = 2,
        .entries_bytes = first,
    });
    const first_snapshot = (try store.latestBatch(77)) orelse return error.MissingDataBatch;

    const second = try replication_apply.encodeCommittedEntries(std.testing.allocator, &.{
        .{ .term = 2, .index = 3, .entry_type = .normal, .data = @constCast("del:k") },
    });
    defer std.testing.allocator.free(second);
    try store.snapshotBuilder().applyBatch(.{
        .group_id = 77,
        .commit_index = 3,
        .entries_bytes = second,
    });
    try std.testing.expectEqual(@as(u64, 2), first_snapshot.commit_index);
    const second_snapshot = (try store.latestBatch(77)) orelse return error.MissingDataBatch;
    try std.testing.expectEqual(@as(u64, 3), second_snapshot.commit_index);
    try store.snapshotBuilder().applyBatch(.{
        .group_id = 77,
        .commit_index = 3,
        .entries_bytes = second,
    });
    const conflicting = try replication_apply.encodeCommittedEntries(std.testing.allocator, &.{
        .{ .term = 2, .index = 3, .entry_type = .normal, .data = @constCast("put:z=10") },
    });
    defer std.testing.allocator.free(conflicting);
    try std.testing.expectError(error.ConflictingDataApplyBatch, store.snapshotBuilder().applyBatch(.{
        .group_id = 77,
        .commit_index = 3,
        .entries_bytes = conflicting,
    }));
    try store.snapshotBuilder().applyBatch(.{
        .group_id = 77,
        .commit_index = 2,
        .entries_bytes = first,
    });

    const group_state = try store.groupState(std.testing.allocator, 77);
    defer {
        for (group_state) |entry| {
            std.testing.allocator.free(entry.key);
            std.testing.allocator.free(entry.value);
        }
        std.testing.allocator.free(group_state);
    }
    try std.testing.expectEqual(@as(usize, 1), group_state.len);
    try std.testing.expectEqualStrings("z", group_state[0].key);
    try std.testing.expectEqualStrings("9", group_state[0].value);
}

test "data raft apply store prepared snapshot retains its MVCC view across later writes" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/data-prepared-snapshot", .{tmp.sub_path});
    defer std.testing.allocator.free(root);

    var store = try ApplyStore.init(std.testing.allocator, .{ .root_dir = root });
    defer store.deinit();
    const first = try replication_apply.encodeCommittedEntries(std.testing.allocator, &.{.{
        .term = 1,
        .index = 1,
        .entry_type = .normal,
        .data = @constCast("put:k=old"),
    }});
    defer std.testing.allocator.free(first);
    try store.snapshotBuilder().applyBatch(.{ .group_id = 78, .commit_index = 1, .entries_bytes = first });
    const source = (try store.snapshotBuilder().prepareSnapshot(78, 1)) orelse return error.MissingDataSnapshotSource;

    const second = try replication_apply.encodeCommittedEntries(std.testing.allocator, &.{
        .{ .term = 1, .index = 2, .entry_type = .normal, .data = @constCast("put:k=new") },
        .{ .term = 1, .index = 3, .entry_type = .normal, .data = @constCast("put:z=later") },
    });
    defer std.testing.allocator.free(second);
    try store.snapshotBuilder().applyBatch(.{ .group_id = 78, .commit_index = 3, .entries_bytes = second });

    const Worker = struct {
        source: checkpoint_storage.Pin,
        snapshot: ?checkpoint_storage.Materialization = null,
        failure: ?anyerror = null,

        fn run(self: *@This()) void {
            defer self.source.deinit();
            self.snapshot = self.source.materialize(std.heap.page_allocator) catch |err| {
                self.failure = err;
                return;
            };
        }
    };
    var worker = Worker{ .source = source };
    var thread = try std.testing.io.concurrent(Worker.run, .{&worker});
    thread.await(std.testing.io);
    if (worker.failure) |err| return err;
    var materialized = worker.snapshot orelse return error.MissingDataSnapshot;
    defer materialized.deinit(std.heap.page_allocator);
    const artifact_bytes = switch (materialized) {
        .bytes => null,
        .artifact => |artifact| try artifact.readAll(std.heap.page_allocator),
    };
    defer if (artifact_bytes) |bytes| std.heap.page_allocator.free(bytes);
    const encoded = switch (materialized) {
        .bytes => |bytes| bytes,
        .artifact => artifact_bytes.?,
    };
    var snapshot = try shard_state_store.decodeGroupStateSnapshotAlloc(std.testing.allocator, encoded);
    defer snapshot.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(usize, 1), snapshot.entries.len);
    try std.testing.expectEqualStrings("k", snapshot.entries[0].key);
    try std.testing.expectEqualStrings("old", snapshot.entries[0].value);
}

test "data raft apply store orders independent groups through separate shards" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/data-apply-concurrent-groups", .{tmp.sub_path});
    defer std.testing.allocator.free(root);

    var store = try ApplyStore.init(std.heap.page_allocator, .{ .root_dir = root });
    defer store.deinit();
    try std.testing.expect(store.batchShard(1) != store.batchShard(2));
    try std.testing.expect(store.batchShard(1) == store.batchShard(1 + batch_shard_count));

    const Worker = struct {
        store: *ApplyStore,
        group_id: u64,
        result: ?anyerror = null,

        fn run(self: *@This()) void {
            const entry = replication_apply.encodeCommittedEntries(std.heap.page_allocator, &.{.{
                .term = 1,
                .index = 1,
                .entry_type = .normal,
                .data = @constCast("put:k=1"),
            }}) catch |err| {
                self.result = err;
                return;
            };
            defer std.heap.page_allocator.free(entry);
            self.store.snapshotBuilder().applyBatch(.{
                .group_id = self.group_id,
                .commit_index = 1,
                .entries_bytes = entry,
            }) catch |err| {
                self.result = err;
            };
        }
    };

    var first = Worker{ .store = &store, .group_id = 1 };
    var second = Worker{ .store = &store, .group_id = 2 };
    var first_thread = try std.testing.io.concurrent(Worker.run, .{&first});
    defer first_thread.await(std.testing.io);
    var second_thread = try std.testing.io.concurrent(Worker.run, .{&second});
    first_thread.await(std.testing.io);
    second_thread.await(std.testing.io);
    if (first.result) |err| return err;
    if (second.result) |err| return err;
    try std.testing.expectEqual(@as(u64, 1), (try store.latestBatch(1)).?.commit_index);
    try std.testing.expectEqual(@as(u64, 1), (try store.latestBatch(2)).?.commit_index);
}

test "data raft apply store persists and enforces group range" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/data-apply-range", .{tmp.sub_path});
    defer std.testing.allocator.free(root);

    {
        var store = try ApplyStore.init(std.testing.allocator, .{ .root_dir = root });
        defer store.deinit();

        const set_range = try replication_apply.encodeCommittedEntries(std.testing.allocator, &.{
            .{ .term = 1, .index = 1, .entry_type = .normal, .data = @constCast("range:b:d") },
            .{ .term = 1, .index = 2, .entry_type = .normal, .data = @constCast("put:c=3") },
        });
        defer std.testing.allocator.free(set_range);
        try store.snapshotBuilder().applyBatch(.{
            .group_id = 88,
            .commit_index = 2,
            .entries_bytes = set_range,
        });

        const byte_range = try store.currentRange(std.testing.allocator, 88);
        defer {
            if (byte_range.start.len > 0) std.testing.allocator.free(@constCast(byte_range.start));
            if (byte_range.end.len > 0) std.testing.allocator.free(@constCast(byte_range.end));
        }
        try std.testing.expectEqualStrings("b", byte_range.start);
        try std.testing.expectEqualStrings("d", byte_range.end);

        const out_of_range = try replication_apply.encodeCommittedEntries(std.testing.allocator, &.{
            .{ .term = 1, .index = 3, .entry_type = .normal, .data = @constCast("put:a=1") },
        });
        defer std.testing.allocator.free(out_of_range);
        try std.testing.expectError(error.KeyOutOfRange, store.snapshotBuilder().applyBatch(.{
            .group_id = 88,
            .commit_index = 3,
            .entries_bytes = out_of_range,
        }));
    }

    {
        var store = try ApplyStore.init(std.testing.allocator, .{ .root_dir = root });
        defer store.deinit();

        const byte_range = try store.currentRange(std.testing.allocator, 88);
        defer {
            if (byte_range.start.len > 0) std.testing.allocator.free(@constCast(byte_range.start));
            if (byte_range.end.len > 0) std.testing.allocator.free(@constCast(byte_range.end));
        }
        try std.testing.expectEqualStrings("b", byte_range.start);
        try std.testing.expectEqualStrings("d", byte_range.end);

        const group_state = try store.groupState(std.testing.allocator, 88);
        defer {
            for (group_state) |entry| {
                std.testing.allocator.free(entry.key);
                std.testing.allocator.free(entry.value);
            }
            std.testing.allocator.free(group_state);
        }
        try std.testing.expectEqual(@as(usize, 1), group_state.len);
        try std.testing.expectEqualStrings("c", group_state[0].key);
        try std.testing.expectEqualStrings("3", group_state[0].value);
    }
}

test "data raft apply store parses empty-start colon range" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/data-apply-empty-start-range", .{tmp.sub_path});
    defer std.testing.allocator.free(root);

    var store = try ApplyStore.init(std.testing.allocator, .{ .root_dir = root });
    defer store.deinit();

    const set_range = try replication_apply.encodeCommittedEntries(std.testing.allocator, &.{
        .{ .term = 1, .index = 1, .entry_type = .normal, .data = @constCast("range::doc:024") },
    });
    defer std.testing.allocator.free(set_range);
    try store.snapshotBuilder().applyBatch(.{
        .group_id = 89,
        .commit_index = 1,
        .entries_bytes = set_range,
    });

    const byte_range = try store.currentRange(std.testing.allocator, 89);
    defer {
        if (byte_range.start.len > 0) std.testing.allocator.free(@constCast(byte_range.start));
        if (byte_range.end.len > 0) std.testing.allocator.free(@constCast(byte_range.end));
    }
    try std.testing.expectEqualStrings("", byte_range.start);
    try std.testing.expectEqualStrings("doc:024", byte_range.end);
}

test "data raft apply store captures split handoff and replays destination deltas" {
    const setup_commit_index: u64 = 6;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const src_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/data-apply-split-src", .{tmp.sub_path});
    defer std.testing.allocator.free(src_root);
    const dst_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/data-apply-split-dst", .{tmp.sub_path});
    defer std.testing.allocator.free(dst_root);

    var src = try ApplyStore.init(std.testing.allocator, .{ .root_dir = src_root });
    defer src.deinit();
    var dst = try ApplyStore.init(std.testing.allocator, .{ .root_dir = dst_root });
    defer dst.deinit();

    const setup = try replication_apply.encodeCommittedEntries(std.testing.allocator, &.{
        .{ .term = 1, .index = 1, .entry_type = .normal, .data = @constCast("range:doc:a:doc:z") },
        .{ .term = 1, .index = 2, .entry_type = .normal, .data = @constCast("put:doc:b=left-0") },
        .{ .term = 1, .index = 3, .entry_type = .normal, .data = @constCast("put:doc:t=right-0") },
        .{ .term = 1, .index = 4, .entry_type = .normal, .data = @constCast("split_prepare:90:1:92:doc:m") },
        .{ .term = 1, .index = 5, .entry_type = .normal, .data = @constCast("split_start:90:1:92:doc:m") },
        .{ .term = 1, .index = 6, .entry_type = .normal, .data = @constCast("put:doc:u=right-1") },
    });
    defer std.testing.allocator.free(setup);
    try src.snapshotBuilder().applyBatch(.{
        .group_id = 91,
        .commit_index = setup_commit_index,
        .entries_bytes = setup,
    });

    const handoff = try src.captureSplitHandoff(std.testing.allocator, 91);
    defer shard_state_store.freeHandoff(std.testing.allocator, handoff);
    try std.testing.expectEqual(setup_commit_index, handoff.base_delta_sequence);
    try dst.applySplitHandoff(std.testing.allocator, 92, handoff);

    const alloc = std.testing.allocator;
    const ack = db_types.SplitReplicationCheckpoint{
        .kind = .source_ack,
        .transition_id = 90,
        .attempt_epoch = 1,
        .source_group_id = 91,
        .destination_group_id = 92,
        .delta_sequence = handoff.base_delta_sequence,
    };
    const base_ack = try data_raft_batch.encode(alloc, "docs", .{ .split_checkpoint = ack });
    defer alloc.free(base_ack);
    const barrier = try data_raft_batch.encodeProtocolBarrier(alloc, "docs", @import("../../common/data_raft_protocol.zig").batch_split_finalize_ack_protocol_version);
    defer alloc.free(barrier);
    const finalize = try data_raft_batch.encode(alloc, "docs", .{ .split_transition = .{ .kind = .finalize, .transition_id = 90, .attempt_epoch = 1, .destination_group_id = 92, .split_key = "doc:m" } });
    defer alloc.free(finalize);
    const catchup_batch = try replication_apply.encodeCommittedEntries(std.testing.allocator, &.{
        .{ .term = 1, .index = 7, .entry_type = .normal, .data = barrier },
        .{ .term = 1, .index = 8, .entry_type = .normal, .data = base_ack },
        .{ .term = 1, .index = 9, .entry_type = .normal, .data = @constCast("put:doc:c=left-1") },
        .{ .term = 1, .index = 10, .entry_type = .normal, .data = @constCast("put:doc:x=right-2") },
        .{ .term = 1, .index = 11, .entry_type = .normal, .data = @constCast("del:doc:t") },
        .{ .term = 1, .index = 12, .entry_type = .normal, .data = finalize },
    });
    defer std.testing.allocator.free(catchup_batch);
    try src.snapshotBuilder().applyBatch(.{
        .group_id = 91,
        .commit_index = 12,
        .entries_bytes = catchup_batch,
    });

    try std.testing.expectEqual(.busy, (try src.topologyRejection(alloc, 91, 12)).?);
    try std.testing.expect((try src.currentSplitTerminal(alloc, 91)) == null);
    const deltas = try src.listSplitDeltasAfter(std.testing.allocator, 91, handoff.base_delta_sequence);
    defer shard_mod.freeDeltas(std.testing.allocator, deltas);
    // Split replication preserves the Raft-entry watermark, including source-
    // side writes that the destination range filter discards during apply.
    try std.testing.expectEqual(@as(usize, 3), deltas.len);
    try std.testing.expectEqual(@as(u64, 9), deltas[0].sequence);
    try std.testing.expectEqual(@as(u64, 10), deltas[1].sequence);
    try std.testing.expectEqual(@as(u64, 11), deltas[2].sequence);
    try dst.applySplitDeltas(std.testing.allocator, 92, deltas);

    var latest_ack = ack;
    // Repeat a destination-visible value in the same Ready as its receipt
    // and finalization. The source must reclaim the staged write as well.
    latest_ack.delta_sequence = 13;
    const caught_up = try data_raft_batch.encode(alloc, "docs", .{ .split_checkpoint = latest_ack });
    defer alloc.free(caught_up);
    const retry = try replication_apply.encodeCommittedEntries(alloc, &.{
        .{ .term = 1, .index = 13, .entry_type = .normal, .data = @constCast("put:doc:x=right-2") },
        .{ .term = 1, .index = 14, .entry_type = .normal, .data = caught_up },
        .{ .term = 1, .index = 15, .entry_type = .normal, .data = finalize },
    });
    defer alloc.free(retry);
    try src.snapshotBuilder().applyBatch(.{ .group_id = 91, .commit_index = 15, .entries_bytes = retry });
    const terminal = (try src.currentSplitTerminal(alloc, 91)).?;
    defer shard_state_store.freeSplitTerminal(alloc, terminal);
    try std.testing.expectEqual(.finalized, terminal.outcome);

    const source_rows = try src.groupState(alloc, 91);
    defer shard_state_store.freeGroupStateEntries(alloc, source_rows);
    try std.testing.expectEqual(@as(usize, 2), source_rows.len);
    try std.testing.expectEqualStrings("doc:b", source_rows[0].key);
    try std.testing.expectEqualStrings("doc:c", source_rows[1].key);

    const byte_range = try dst.currentRange(std.testing.allocator, 92);
    defer {
        if (byte_range.start.len > 0) std.testing.allocator.free(@constCast(byte_range.start));
        if (byte_range.end.len > 0) std.testing.allocator.free(@constCast(byte_range.end));
    }
    try std.testing.expectEqualStrings("doc:m", byte_range.start);
    try std.testing.expectEqualStrings("doc:z", byte_range.end);

    const state = try dst.groupState(std.testing.allocator, 92);
    defer shard_state_store.freeGroupStateEntries(std.testing.allocator, state);
    try std.testing.expectEqual(@as(usize, 2), state.len);
    try std.testing.expectEqualStrings("doc:u", state[0].key);
    try std.testing.expectEqualStrings("right-1", state[0].value);
    try std.testing.expectEqualStrings("doc:x", state[1].key);
    try std.testing.expectEqualStrings("right-2", state[1].value);
}

test "data raft apply store parses colon-delimited range keys correctly" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/data-apply-range-colons", .{tmp.sub_path});
    defer std.testing.allocator.free(root);

    var store = try ApplyStore.init(std.testing.allocator, .{ .root_dir = root });
    defer store.deinit();

    const encoded = try replication_apply.encodeCommittedEntries(std.testing.allocator, &.{
        .{ .term = 1, .index = 1, .entry_type = .normal, .data = @constCast("range:doc:a:doc:z") },
        .{ .term = 1, .index = 2, .entry_type = .normal, .data = @constCast("put:doc:m={\"v\":1}") },
        .{ .term = 1, .index = 3, .entry_type = .normal, .data = @constCast("split_prepare:192:1:192:doc:n") },
    });
    defer std.testing.allocator.free(encoded);

    try store.snapshotBuilder().applyBatch(.{
        .group_id = 191,
        .commit_index = 3,
        .entries_bytes = encoded,
    });

    const byte_range = try store.currentRange(std.testing.allocator, 191);
    defer {
        if (byte_range.start.len > 0) std.testing.allocator.free(@constCast(byte_range.start));
        if (byte_range.end.len > 0) std.testing.allocator.free(@constCast(byte_range.end));
    }
    try std.testing.expectEqualStrings("doc:a", byte_range.start);
    try std.testing.expectEqualStrings("doc:z", byte_range.end);

    const split_state = (try store.currentSplitState(std.testing.allocator, 191)) orelse return error.MissingSplitState;
    defer shard_state_store.freeSplitState(std.testing.allocator, split_state);
    try std.testing.expectEqualStrings("doc:n", split_state.split_key);
}

test "data raft apply store persists split destination acknowledgements" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/data-apply-split-ack", .{tmp.sub_path});
    defer std.testing.allocator.free(root);
    var store = try ApplyStore.init(std.testing.allocator, .{ .root_dir = root });
    defer store.deinit();

    const setup = try replication_apply.encodeCommittedEntries(std.testing.allocator, &.{
        .{ .term = 1, .index = 1, .entry_type = .normal, .data = @constCast("range:doc:a:doc:z") },
        .{ .term = 1, .index = 2, .entry_type = .normal, .data = @constCast("split_prepare:201:1:202:doc:m") },
        .{ .term = 1, .index = 3, .entry_type = .normal, .data = @constCast("split_start:201:1:202:doc:m") },
        .{ .term = 1, .index = 4, .entry_type = .normal, .data = @constCast("put:doc:x={}") },
        .{ .term = 1, .index = 5, .entry_type = .normal, .data = @constCast("put:doc:y={}") },
    });
    defer std.testing.allocator.free(setup);
    try store.snapshotBuilder().applyBatch(.{
        .group_id = 201,
        .commit_index = 5,
        .entries_bytes = setup,
    });

    const batch = try data_raft_batch.encode(std.testing.allocator, "docs", .{
        .split_checkpoint = .{
            .kind = .source_ack,
            .transition_id = 201,
            .attempt_epoch = 1,
            .source_group_id = 201,
            .destination_group_id = 202,
            .delta_sequence = 1,
        },
    });
    defer std.testing.allocator.free(batch);
    const stale_batch = try data_raft_batch.encode(std.testing.allocator, "docs", .{
        .split_checkpoint = .{
            .kind = .source_ack,
            .transition_id = 201,
            .attempt_epoch = 1,
            .source_group_id = 201,
            .destination_group_id = 202,
            .delta_sequence = 0,
        },
    });
    defer std.testing.allocator.free(stale_batch);
    const entries = try replication_apply.encodeCommittedEntries(std.testing.allocator, &.{
        .{ .term = 1, .index = 6, .entry_type = .normal, .data = batch },
        .{ .term = 1, .index = 7, .entry_type = .normal, .data = stale_batch },
    });
    defer std.testing.allocator.free(entries);

    try store.snapshotBuilder().applyBatch(.{
        .group_id = 201,
        .commit_index = 7,
        .entries_bytes = entries,
    });
    const acknowledgement = (try store.currentSplitAcknowledgement(std.testing.allocator, 201)) orelse
        return error.MissingSplitAcknowledgement;
    try std.testing.expectEqual(@as(u64, 201), acknowledgement.transition_id);
    try std.testing.expectEqual(@as(u64, 202), acknowledgement.destination_group_id);
    try std.testing.expectEqual(@as(u64, 1), acknowledgement.delta_sequence);
}

test "data raft apply store projects split destination checkpoint range" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/data-apply-split-destination-range", .{tmp.sub_path});
    defer std.testing.allocator.free(root);
    var store = try ApplyStore.init(std.testing.allocator, .{ .root_dir = root });
    defer store.deinit();

    const namespace: @FieldType(db_types.SplitReplicationContext, "identity_namespace") = .{
        .table_id = 7,
        .shard_id = 202,
        .range_id = 2020,
    };
    const begin = try data_raft_batch.encode(std.testing.allocator, "docs", .{
        .split_replication = .{
            .transition_id = 201,
            .attempt_epoch = 1,
            .source_group_id = 201,
            .destination_group_id = 202,
            .identity_namespace = namespace,
            .operation = .checkpoint,
            .sequence = 0,
            .bootstrap_sequence = 0,
        },
        .split_checkpoint = .{
            .kind = .destination_begin,
            .transition_id = 201,
            .attempt_epoch = 1,
            .source_group_id = 201,
            .destination_group_id = 202,
            .range_start = "doc:m",
            .range_end = "doc:z",
            .delta_sequence = 0,
        },
    });
    defer std.testing.allocator.free(begin);
    const complete = try data_raft_batch.encode(std.testing.allocator, "docs", .{
        .split_replication = .{
            .transition_id = 201,
            .attempt_epoch = 1,
            .source_group_id = 201,
            .destination_group_id = 202,
            .identity_namespace = namespace,
            .operation = .checkpoint,
            .sequence = 0,
        },
        .split_checkpoint = .{
            .kind = .destination_complete,
            .transition_id = 201,
            .attempt_epoch = 1,
            .source_group_id = 201,
            .destination_group_id = 202,
            .range_start = "doc:m",
            .range_end = "doc:z",
            .delta_sequence = 0,
        },
    });
    defer std.testing.allocator.free(complete);
    const entries = try replication_apply.encodeCommittedEntries(std.testing.allocator, &.{
        .{ .term = 1, .index = 1, .entry_type = .normal, .data = begin },
        .{ .term = 1, .index = 2, .entry_type = .normal, .data = complete },
    });
    defer std.testing.allocator.free(entries);
    try store.snapshotBuilder().applyBatch(.{
        .group_id = 202,
        .commit_index = 2,
        .entries_bytes = entries,
    });

    const byte_range = try store.currentRange(std.testing.allocator, 202);
    defer range_state.freeRange(std.testing.allocator, byte_range);
    try std.testing.expectEqualStrings("doc:m", byte_range.start);
    try std.testing.expectEqualStrings("doc:z", byte_range.end);
}

test "data raft merge source fence persists and transfers in snapshots" {
    const alloc = std.testing.allocator;
    const group_id: u64 = 401;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const source_root = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/merge-source", .{tmp.sub_path});
    defer alloc.free(source_root);
    const target_root = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/merge-target", .{tmp.sub_path});
    defer alloc.free(target_root);

    const Apply = struct {
        fn barrier(
            allocator: std.mem.Allocator,
            store: *ApplyStore,
            group: u64,
            index: u64,
        ) !void {
            const payload = try data_raft_batch.encodeProtocolBarrier(
                allocator,
                "docs",
                data_raft_batch.merge_transition_protocol_version,
            );
            defer allocator.free(payload);
            const entries = try replication_apply.encodeCommittedEntries(allocator, &.{.{
                .term = 1,
                .index = index,
                .entry_type = .normal,
                .data = payload,
            }});
            defer allocator.free(entries);
            try store.snapshotBuilder().applyBatch(.{
                .group_id = group,
                .commit_index = index,
                .entries_bytes = entries,
            });
        }

        fn command(
            allocator: std.mem.Allocator,
            store: *ApplyStore,
            group: u64,
            index: u64,
            req: db_types.BatchRequest,
        ) !void {
            const batch = try data_raft_batch.encode(allocator, "docs", req);
            defer allocator.free(batch);
            const entries = try replication_apply.encodeCommittedEntries(allocator, &.{.{
                .term = 1,
                .index = index,
                .entry_type = .normal,
                .data = batch,
            }});
            defer allocator.free(entries);
            try store.snapshotBuilder().applyBatch(.{
                .group_id = group,
                .commit_index = index,
                .entries_bytes = entries,
            });
        }
    };

    var source = try ApplyStore.init(alloc, .{ .root_dir = source_root });
    defer source.deinit();
    try std.testing.expectError(error.RaftBatchMergeProtocolNotActivated, Apply.command(alloc, &source, group_id, 1, .{
        .merge_source_transition = .{
            .kind = .prepare,
            .transition_id = 400,
            .receiver_group_id = 402,
        },
    }));
    try Apply.barrier(alloc, &source, group_id, 1);
    try Apply.command(alloc, &source, group_id, 2, .{
        .merge_source_transition = .{
            .kind = .prepare,
            .transition_id = 400,
            .receiver_group_id = 402,
        },
    });
    try Apply.command(alloc, &source, group_id, 3, .{
        .writes = &.{.{ .key = "doc:a", .value = "{\"v\":1}" }},
    });
    try Apply.command(alloc, &source, group_id, 4, .{
        .merge_source_transition = .{
            .kind = .finalize,
            .transition_id = 400,
            .receiver_group_id = 402,
        },
    });
    const finalized = (try source.currentMergeSourceState(alloc, group_id)) orelse
        return error.MissingMergeSourceState;
    try std.testing.expectEqual(shard_state_store.MergeSourcePhase.finalized, finalized.phase);
    try std.testing.expectEqual(@as(u64, 4), finalized.applied_index);
    try std.testing.expectError(error.MergeSourceFenced, Apply.command(alloc, &source, group_id, 5, .{
        .writes = &.{.{ .key = "doc:b", .value = "{}" }},
    }));

    const snapshot = try source.snapshotBuilder().buildSnapshot(alloc, group_id);
    defer alloc.free(snapshot);
    var target = try ApplyStore.init(alloc, .{ .root_dir = target_root });
    defer target.deinit();
    try target.installSnapshot(alloc, group_id, 4, snapshot);
    const restored = (try target.currentMergeSourceState(alloc, group_id)) orelse
        return error.MissingMergeSourceState;
    try std.testing.expectEqual(shard_state_store.MergeSourcePhase.finalized, restored.phase);
    try std.testing.expectEqual(@as(u64, 4), restored.applied_index);
    for ([_]db_types.MergeSourceTransitionMutation.Kind{ .prepare, .rollback, .finalize }, 5..) |kind, index| {
        try Apply.command(alloc, &target, group_id, index, .{ .merge_source_transition = .{
            .kind = kind,
            .transition_id = 400,
            .receiver_group_id = 402,
        } });
    }
    try std.testing.expectEqual(@as(u64, 7), (try target.latestBatchForTransition(group_id)).?.last_entry_index);
    try std.testing.expectEqual(@as(u64, 4), (try target.currentMergeSourceState(alloc, group_id)).?.applied_index);
    try std.testing.expectError(error.ConflictingMergeTransition, Apply.command(alloc, &target, group_id, 8, .{
        .merge_source_transition = .{ .kind = .prepare, .transition_id = 400, .receiver_group_id = 999 },
    }));

    // Rollback keeps the donor live: delayed controls must not prevent an
    // ordinary document command at a later Raft index from applying.
    const rollback_group = group_id + 10;
    try Apply.barrier(alloc, &target, rollback_group, 1);
    try Apply.command(alloc, &target, rollback_group, 2, .{
        .merge_source_transition = .{ .kind = .prepare, .transition_id = 410, .receiver_group_id = 412 },
    });
    try Apply.command(alloc, &target, rollback_group, 3, .{
        .merge_source_transition = .{ .kind = .rollback, .transition_id = 410, .receiver_group_id = 412 },
    });
    for ([_]db_types.MergeSourceTransitionMutation.Kind{ .prepare, .finalize, .rollback }, 4..) |kind, index| {
        try Apply.command(alloc, &target, rollback_group, index, .{ .merge_source_transition = .{
            .kind = kind,
            .transition_id = 410,
            .receiver_group_id = 412,
        } });
    }
    try Apply.command(alloc, &target, rollback_group, 7, .{ .writes = &.{.{ .key = "doc:c", .value = "{}" }} });
    try std.testing.expectEqual(@as(u64, 7), (try target.latestBatchForTransition(rollback_group)).?.last_entry_index);
    const rolled_back = (try target.currentMergeSourceState(alloc, rollback_group)).?;
    try std.testing.expectEqual(shard_state_store.MergeSourcePhase.rolled_back, rolled_back.phase);
    try std.testing.expectEqual(@as(u64, 3), rolled_back.applied_index);
    const receiver_group = rollback_group + 1;
    try Apply.barrier(alloc, &target, receiver_group, 1);
    var checkpoint: db_types.MergeReplicationCheckpoint = .{
        .kind = .accept,
        .transition_id = 410,
        .donor_group_id = rollback_group,
        .receiver_group_id = receiver_group,
        .receiver_base_start = "doc:m",
        .receiver_base_end = "doc:z",
        .merged_start = "doc:a",
        .merged_end = "doc:z",
    };
    try Apply.command(alloc, &target, receiver_group, 2, .{ .merge_checkpoint = checkpoint });
    checkpoint.kind = .rollback;
    try Apply.command(alloc, &target, receiver_group, 3, .{ .merge_checkpoint = checkpoint });
    for ([_]db_types.MergeReplicationCheckpoint.Kind{ .accept, .bootstrap_complete, .finalize, .rollback }, 4..) |kind, index| {
        checkpoint.kind = kind;
        checkpoint.bootstrap_applied_index = if (kind == .bootstrap_complete or kind == .finalize) 100 else 0;
        try Apply.command(alloc, &target, receiver_group, index, .{ .merge_checkpoint = checkpoint });
    }
    try Apply.command(alloc, &target, receiver_group, 8, .{ .writes = &.{.{ .key = "doc:n", .value = "{}" }} });
    var receiver_terminal = (try target.currentMergeReceiverState(alloc, receiver_group)).?;
    defer receiver_terminal.deinit(alloc);
    try std.testing.expectEqual(merge_state.Phase.rolled_back, receiver_terminal.phase);
    try std.testing.expectEqual(@as(u64, 8), (try target.latestBatchForTransition(receiver_group)).?.last_entry_index);
}

test "data raft merge receiver checkpoint expands monotonically and snapshots" {
    const alloc = std.testing.allocator;
    const group_id: u64 = 502;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const source_root = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/merge-receiver", .{tmp.sub_path});
    defer alloc.free(source_root);
    const target_root = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/merge-receiver-target", .{tmp.sub_path});
    defer alloc.free(target_root);

    const Apply = struct {
        fn barrier(
            allocator: std.mem.Allocator,
            store: *ApplyStore,
            group: u64,
            index: u64,
        ) !void {
            const payload = try data_raft_batch.encodeProtocolBarrier(
                allocator,
                "docs",
                data_raft_batch.merge_copy_attempt_protocol_version,
            );
            defer allocator.free(payload);
            const entries = try replication_apply.encodeCommittedEntries(allocator, &.{.{
                .term = 1,
                .index = index,
                .entry_type = .normal,
                .data = payload,
            }});
            defer allocator.free(entries);
            try store.snapshotBuilder().applyBatch(.{
                .group_id = group,
                .commit_index = index,
                .entries_bytes = entries,
            });
        }

        fn command(
            allocator: std.mem.Allocator,
            store: *ApplyStore,
            group: u64,
            index: u64,
            req: db_types.BatchRequest,
        ) !void {
            const batch = try data_raft_batch.encode(allocator, "docs", req);
            defer allocator.free(batch);
            const entries = try replication_apply.encodeCommittedEntries(allocator, &.{.{
                .term = 1,
                .index = index,
                .entry_type = .normal,
                .data = batch,
            }});
            defer allocator.free(entries);
            try store.snapshotBuilder().applyBatch(.{
                .group_id = group,
                .commit_index = index,
                .entries_bytes = entries,
            });
        }
    };
    const base_range: AppliedDataRange = .{ .start = "doc:m", .end = "" };
    const checkpoint: db_types.MergeReplicationCheckpoint = .{
        .kind = .accept,
        .transition_id = 500,
        .donor_group_id = 501,
        .receiver_group_id = group_id,
        .receiver_base_start = base_range.start,
        .receiver_base_end = base_range.end,
        .merged_start = "doc:a",
        .merged_end = "",
    };

    var source = try ApplyStore.init(alloc, .{ .root_dir = source_root });
    defer source.deinit();
    try std.testing.expect(try source.seedGroupSnapshotIfAbsent(
        alloc,
        group_id,
        1,
        base_range,
        &.{.{ .key = "doc:z", .value = "{\"side\":\"receiver\"}" }},
    ));
    try Apply.barrier(alloc, &source, group_id, 1);
    try Apply.command(alloc, &source, group_id, 2, .{ .merge_checkpoint = checkpoint });
    var current_range = try source.currentRange(alloc, group_id);
    try std.testing.expectEqualStrings("doc:a", current_range.start);
    range_state.freeRange(alloc, current_range);
    const old_copy: db_types.MergeReplicationContext = .{
        .transition_id = 500,
        .donor_group_id = 501,
        .receiver_group_id = group_id,
        .identity_namespace = .{ .table_id = 1, .shard_id = 2, .range_id = 3 },
    };
    const donor_row: db_types.BatchRequest = .{
        .writes = &.{.{ .key = "doc:b", .value = "{\"side\":\"donor\"}" }},
    };
    try std.testing.expectError(error.KeyOutOfRange, Apply.command(alloc, &source, group_id, 3, donor_row));
    var copied = donor_row;
    copied.merge_replication = old_copy;
    try Apply.command(alloc, &source, group_id, 3, copied);
    try std.testing.expectError(error.KeyOutOfRange, Apply.command(alloc, &source, group_id, 4, .{ .deletes = &.{"doc:b"} }));
    var complete = checkpoint;
    complete.kind = .bootstrap_complete;
    complete.bootstrap_applied_index = 3;
    try Apply.command(alloc, &source, group_id, 4, .{ .merge_checkpoint = complete });
    var finalized = complete;
    finalized.kind = .finalize;
    try Apply.command(alloc, &source, group_id, 5, .{ .merge_checkpoint = finalized });
    try Apply.command(alloc, &source, group_id, 6, .{ .merge_checkpoint = checkpoint });

    var receiver_state = (try source.currentMergeReceiverState(alloc, group_id)) orelse
        return error.MissingMergeReceiverState;
    defer receiver_state.deinit(alloc);
    try std.testing.expectEqual(merge_state.Phase.finalized, receiver_state.phase);
    try std.testing.expectEqual(@as(u64, 3), receiver_state.bootstrap_applied_index);

    // An old coordinator can deliver a delete or snapshot page after cutover.
    try Apply.command(alloc, &source, group_id, 7, .{
        .merge_replication = old_copy,
        .deletes = &.{"doc:b"},
        .writes = &.{.{ .key = "doc:z", .value = "{\"stale\":true}" }},
    });
    const second: db_types.MergeReplicationCheckpoint = .{
        .kind = .accept,
        .transition_id = 600,
        .donor_group_id = 601,
        .receiver_group_id = group_id,
        .receiver_base_start = "doc:a",
        .receiver_base_end = "",
        .merged_start = "",
        .merged_end = "",
    };
    try Apply.command(alloc, &source, group_id, 8, .{ .merge_checkpoint = second });
    // Neither an old accept nor an old copy can replace the fresh transition.
    try Apply.command(alloc, &source, group_id, 9, .{ .merge_checkpoint = checkpoint });
    try Apply.command(alloc, &source, group_id, 10, .{
        .merge_replication = old_copy,
        .deletes = &.{"doc:b"},
    });
    var new_copy = old_copy;
    new_copy.transition_id = 600;
    new_copy.donor_group_id = 601;
    var first_attempt = second;
    first_attempt.kind = .begin_copy;
    first_attempt.copy_attempt = .{ .donor_term = 1, .sequence = 100 };
    try Apply.command(alloc, &source, group_id, 11, .{ .merge_checkpoint = first_attempt });
    var next_attempt = first_attempt;
    next_attempt.copy_attempt = .{ .donor_term = 2, .sequence = 1 };
    try Apply.command(alloc, &source, group_id, 12, .{ .merge_checkpoint = next_attempt });
    new_copy.copy_attempt = next_attempt.copy_attempt;
    try Apply.command(alloc, &source, group_id, 13, .{
        .merge_replication = new_copy,
        .writes = &.{.{ .key = "doc:0", .value = "{\"side\":\"new donor\"}" }},
    });
    try Apply.command(alloc, &source, group_id, 14, .{ .merge_checkpoint = first_attempt });
    var stale_complete = first_attempt;
    stale_complete.kind = .bootstrap_complete;
    stale_complete.bootstrap_applied_index = 100;
    try Apply.command(alloc, &source, group_id, 15, .{ .merge_checkpoint = stale_complete });
    stale_complete.kind = .finalize;
    try Apply.command(alloc, &source, group_id, 16, .{ .merge_checkpoint = stale_complete });
    var second_complete = next_attempt;
    second_complete.kind = .bootstrap_complete;
    second_complete.bootstrap_applied_index = 13;
    try Apply.command(alloc, &source, group_id, 17, .{ .merge_checkpoint = second_complete });

    const snapshot = try source.snapshotBuilder().buildSnapshot(alloc, group_id);
    defer alloc.free(snapshot);
    var target = try ApplyStore.init(alloc, .{ .root_dir = target_root });
    defer target.deinit();
    try target.installSnapshot(alloc, group_id, 17, snapshot);
    current_range = try target.currentRange(alloc, group_id);
    defer range_state.freeRange(alloc, current_range);
    try std.testing.expectEqualStrings("", current_range.start);
    var restored = (try target.currentMergeReceiverState(alloc, group_id)) orelse
        return error.MissingMergeReceiverState;
    defer restored.deinit(alloc);
    try std.testing.expectEqual(merge_state.Phase.accepting, restored.phase);
    try std.testing.expect(restored.bootstrap_complete);
    try std.testing.expectEqual(std.math.Order.eq, restored.copy_attempt.order(next_attempt.copy_attempt));
    try std.testing.expectEqual(@as(u64, 600), restored.transition_id);
    try std.testing.expectEqualSlices(u64, &.{500}, restored.retired_transition_ids);
    try Apply.command(alloc, &target, group_id, 18, .{ .merge_checkpoint = checkpoint });
    try Apply.command(alloc, &target, group_id, 19, .{ .merge_replication = old_copy, .deletes = &.{"doc:b"} });
    var stale_copy = new_copy;
    stale_copy.copy_attempt = first_attempt.copy_attempt;
    try Apply.command(alloc, &target, group_id, 20, .{ .merge_replication = stale_copy, .deletes = &.{"doc:0"} });
    try Apply.command(alloc, &target, group_id, 21, .{ .merge_replication = new_copy, .deletes = &.{"doc:0"} });
    second_complete.kind = .finalize;
    try Apply.command(alloc, &target, group_id, 22, .{ .merge_checkpoint = second_complete });
    var final_state = (try target.currentMergeReceiverState(alloc, group_id)).?;
    defer final_state.deinit(alloc);
    try std.testing.expectEqual(merge_state.Phase.finalized, final_state.phase);
    try std.testing.expectEqual(@as(u64, 13), final_state.bootstrap_applied_index);
    const entries = try target.groupState(alloc, group_id);
    defer shard_state_store.freeGroupStateEntries(alloc, entries);
    try std.testing.expectEqual(@as(usize, 3), entries.len);
    try std.testing.expectEqualStrings("doc:b", entries[1].key);
    try std.testing.expectEqualStrings("{\"side\":\"receiver\"}", entries[2].value);

    // Terminal receipts outlive later topology changes. A delayed merge
    // control must preserve a subsequent split's range, including on a
    // replacement replica restored from the split-start snapshot.
    for ([_]db_types.MergeReplicationCheckpoint.Kind{ .finalize, .rollback }, 0..) |terminal, ordinal| {
        const receiver_group: u64 = 702 + @as(u64, @intCast(ordinal)) * 10;
        var delayed = checkpoint;
        delayed.transition_id = receiver_group - 2;
        delayed.donor_group_id = receiver_group - 1;
        delayed.receiver_group_id = receiver_group;
        try Apply.barrier(alloc, &source, receiver_group, 1);
        try Apply.command(alloc, &source, receiver_group, 2, .{ .merge_checkpoint = delayed });
        delayed.kind = .bootstrap_complete;
        delayed.bootstrap_applied_index = 2;
        try Apply.command(alloc, &source, receiver_group, 3, .{ .merge_checkpoint = delayed });
        delayed.kind = terminal;
        delayed.bootstrap_applied_index = if (terminal == .finalize) 2 else 0;
        try Apply.command(alloc, &source, receiver_group, 4, .{ .merge_checkpoint = delayed });
        for ([_]db_types.SplitTransitionMutation.Kind{ .prepare, .start }, 5..) |kind, index| {
            try Apply.command(alloc, &source, receiver_group, index, .{ .split_transition = .{
                .kind = kind,
                .transition_id = receiver_group + 1,
                .attempt_epoch = 1,
                .destination_group_id = receiver_group + 2,
                .split_key = "doc:t",
            } });
        }
        const split_snapshot = try source.snapshotBuilder().buildSnapshot(alloc, receiver_group);
        defer alloc.free(split_snapshot);
        try target.installSnapshot(alloc, receiver_group, 6, split_snapshot);
        for ([_]db_types.MergeReplicationCheckpoint.Kind{ .accept, .begin_copy, .bootstrap_complete, .finalize, .rollback }, 7..) |kind, index| {
            delayed.kind = kind;
            delayed.copy_attempt = .{ .donor_term = 2, .sequence = 1 };
            delayed.bootstrap_applied_index = if (kind == .bootstrap_complete or kind == .finalize) 100 else 0;
            try Apply.command(alloc, &target, receiver_group, index, .{ .merge_checkpoint = delayed });
            const split_range = try target.currentRange(alloc, receiver_group);
            defer range_state.freeRange(alloc, split_range);
            try std.testing.expectEqualStrings(if (terminal == .finalize) "doc:a" else "doc:m", split_range.start);
            try std.testing.expectEqualStrings("doc:t", split_range.end);
        }
        var conflicting = delayed;
        conflicting.merged_start = "doc:b";
        try std.testing.expectError(error.ConflictingMergeTransition, Apply.command(alloc, &target, receiver_group, 12, .{ .merge_checkpoint = conflicting }));
        try Apply.command(alloc, &target, receiver_group, 12, .{ .writes = &.{.{ .key = "doc:n", .value = "{\"live\":true}" }} });
        var receipt = (try target.currentMergeReceiverState(alloc, receiver_group)).?;
        defer receipt.deinit(alloc);
        try std.testing.expectEqual(if (terminal == .finalize) merge_state.Phase.finalized else .rolled_back, receipt.phase);
        try std.testing.expectEqual(terminal == .finalize, receipt.bootstrap_complete);
        try std.testing.expectEqual(@as(u64, if (terminal == .finalize) 2 else 0), receipt.bootstrap_applied_index);
        try std.testing.expectEqualStrings("", receipt.merged_range.?.end);
        try std.testing.expectEqual(@as(u64, 12), (try target.latestBatchForTransition(receiver_group)).?.last_entry_index);
        const live_entries = try target.groupState(alloc, receiver_group);
        defer shard_state_store.freeGroupStateEntries(alloc, live_entries);
        try std.testing.expectEqual(@as(usize, 1), live_entries.len);
        try std.testing.expectEqualStrings("doc:n", live_entries[0].key);
        try std.testing.expectEqualStrings("{\"live\":true}", live_entries[0].value);
    }
}

test "data raft merge accept initializes a pristine replica projection" {
    const alloc = std.testing.allocator;
    const group_id: u64 = 503;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/merge-pristine-receiver", .{tmp.sub_path});
    defer alloc.free(root);
    var store = try ApplyStore.init(alloc, .{ .root_dir = root });
    defer store.deinit();

    const barrier = try data_raft_batch.encodeProtocolBarrier(
        alloc,
        "docs",
        data_raft_batch.merge_transition_protocol_version,
    );
    defer alloc.free(barrier);
    const checkpoint = try data_raft_batch.encode(alloc, "docs", .{ .merge_checkpoint = .{
        .kind = .accept,
        .transition_id = 500,
        .donor_group_id = 501,
        .receiver_group_id = group_id,
        .receiver_base_start = "doc:m",
        .receiver_base_end = "",
        .merged_start = "doc:a",
        .merged_end = "",
    } });
    defer alloc.free(checkpoint);
    const entries = try replication_apply.encodeCommittedEntries(alloc, &.{
        .{ .term = 1, .index = 1, .entry_type = .normal, .data = barrier },
        .{ .term = 1, .index = 2, .entry_type = .normal, .data = checkpoint },
    });
    defer alloc.free(entries);
    try store.snapshotBuilder().applyBatch(.{
        .group_id = group_id,
        .commit_index = 2,
        .entries_bytes = entries,
    });

    const current = try store.currentRange(alloc, group_id);
    defer range_state.freeRange(alloc, current);
    try std.testing.expectEqualStrings("doc:a", current.start);
    try std.testing.expectEqualStrings("", current.end);
    var state = (try store.currentMergeReceiverState(alloc, group_id)) orelse
        return error.MissingMergeReceiverState;
    defer state.deinit(alloc);
    try std.testing.expectEqual(merge_state.Phase.accepting, state.phase);
}

test "data raft merge controls converge across three replicas" {
    const alloc = std.testing.allocator;
    const donor_group_id: u64 = 601;
    const receiver_group_id: u64 = 602;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var roots: [3][]u8 = undefined;
    var roots_initialized: usize = 0;
    defer for (roots[0..roots_initialized]) |root| alloc.free(root);
    for (&roots, 0..) |*root, i| {
        root.* = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/merge-replica-{d}", .{ tmp.sub_path, i });
        roots_initialized += 1;
    }
    var stores = [3]ApplyStore{
        try ApplyStore.init(alloc, .{ .root_dir = roots[0] }),
        try ApplyStore.init(alloc, .{ .root_dir = roots[1] }),
        try ApplyStore.init(alloc, .{ .root_dir = roots[2] }),
    };
    defer for (&stores) |*store| store.deinit();
    for (&stores) |*store| {
        try std.testing.expect(try store.seedGroupSnapshotIfAbsent(
            alloc,
            donor_group_id,
            1,
            .{ .start = "doc:a", .end = "doc:m" },
            &.{.{ .key = "doc:b", .value = "{\"owner\":\"donor\"}" }},
        ));
        try std.testing.expect(try store.seedGroupSnapshotIfAbsent(
            alloc,
            receiver_group_id,
            1,
            .{ .start = "doc:m", .end = "" },
            &.{.{ .key = "doc:z", .value = "{\"owner\":\"receiver\"}" }},
        ));
    }
    const Apply = struct {
        fn barrier(
            allocator: std.mem.Allocator,
            replicas: *[3]ApplyStore,
            group_id: u64,
            index: u64,
        ) !void {
            const payload = try data_raft_batch.encodeProtocolBarrier(
                allocator,
                "docs",
                data_raft_batch.merge_transition_protocol_version,
            );
            defer allocator.free(payload);
            const entries = try replication_apply.encodeCommittedEntries(allocator, &.{.{
                .term = 2,
                .index = index,
                .entry_type = .normal,
                .data = payload,
            }});
            defer allocator.free(entries);
            for (replicas) |*store| try store.snapshotBuilder().applyBatch(.{
                .group_id = group_id,
                .commit_index = index,
                .entries_bytes = entries,
            });
        }

        fn all(
            allocator: std.mem.Allocator,
            replicas: *[3]ApplyStore,
            group_id: u64,
            index: u64,
            req: db_types.BatchRequest,
        ) !void {
            const batch = try data_raft_batch.encode(allocator, "docs", req);
            defer allocator.free(batch);
            const entries = try replication_apply.encodeCommittedEntries(allocator, &.{.{
                .term = 2,
                .index = index,
                .entry_type = .normal,
                .data = batch,
            }});
            defer allocator.free(entries);
            for (replicas) |*store| try store.snapshotBuilder().applyBatch(.{
                .group_id = group_id,
                .commit_index = index,
                .entries_bytes = entries,
            });
        }
    };
    try Apply.barrier(alloc, &stores, donor_group_id, 1);
    try Apply.barrier(alloc, &stores, receiver_group_id, 1);
    try Apply.all(alloc, &stores, donor_group_id, 2, .{
        .merge_source_transition = .{
            .kind = .prepare,
            .transition_id = 600,
            .receiver_group_id = receiver_group_id,
        },
    });
    const accept: db_types.MergeReplicationCheckpoint = .{
        .kind = .accept,
        .transition_id = 600,
        .donor_group_id = donor_group_id,
        .receiver_group_id = receiver_group_id,
        .receiver_base_start = "doc:m",
        .receiver_base_end = "",
        .merged_start = "doc:a",
        .merged_end = "",
    };
    try Apply.all(alloc, &stores, receiver_group_id, 2, .{ .merge_checkpoint = accept });
    try Apply.all(alloc, &stores, donor_group_id, 3, .{
        .writes = &.{.{ .key = "doc:c", .value = "{\"generation\":2}" }},
    });
    try Apply.all(alloc, &stores, receiver_group_id, 3, .{
        .merge_replication = .{
            .transition_id = accept.transition_id,
            .donor_group_id = donor_group_id,
            .receiver_group_id = receiver_group_id,
            .identity_namespace = .{ .table_id = 1, .shard_id = receiver_group_id, .range_id = receiver_group_id },
        },
        .writes = &.{
            .{ .key = "doc:b", .value = "{\"owner\":\"donor\"}" },
            .{ .key = "doc:c", .value = "{\"generation\":2}" },
        },
    });
    var complete = accept;
    complete.kind = .bootstrap_complete;
    complete.bootstrap_applied_index = 3;
    try Apply.all(alloc, &stores, receiver_group_id, 4, .{ .merge_checkpoint = complete });
    try Apply.all(alloc, &stores, donor_group_id, 4, .{
        .merge_source_transition = .{
            .kind = .finalize,
            .transition_id = 600,
            .receiver_group_id = receiver_group_id,
        },
    });
    var finalized = complete;
    finalized.kind = .finalize;
    finalized.bootstrap_applied_index = 4;
    try Apply.all(alloc, &stores, receiver_group_id, 5, .{ .merge_checkpoint = finalized });

    for (&stores) |*store| {
        const source = (try store.currentMergeSourceState(alloc, donor_group_id)) orelse
            return error.MissingMergeSourceState;
        try std.testing.expectEqual(shard_state_store.MergeSourcePhase.finalized, source.phase);
        try std.testing.expectEqual(@as(u64, 4), source.applied_index);
        var receiver = (try store.currentMergeReceiverState(alloc, receiver_group_id)) orelse
            return error.MissingMergeReceiverState;
        defer receiver.deinit(alloc);
        try std.testing.expectEqual(merge_state.Phase.finalized, receiver.phase);
        try std.testing.expectEqual(@as(u64, 4), receiver.bootstrap_applied_index);
        const byte_range = try store.currentRange(alloc, receiver_group_id);
        defer range_state.freeRange(alloc, byte_range);
        try std.testing.expectEqualStrings("doc:a", byte_range.start);
        const documents = try store.groupState(alloc, receiver_group_id);
        defer shard_state_store.freeGroupStateEntries(alloc, documents);
        try std.testing.expectEqual(@as(usize, 3), documents.len);
        try std.testing.expectEqualStrings("doc:b", documents[0].key);
        try std.testing.expectEqualStrings("doc:c", documents[1].key);
        try std.testing.expectEqualStrings("doc:z", documents[2].key);
    }
}

test "data raft apply store skips persisted split commands in overlapping replay" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/data-apply-split-overlap", .{tmp.sub_path});
    defer std.testing.allocator.free(root);
    var store = try ApplyStore.init(std.testing.allocator, .{ .root_dir = root });
    defer store.deinit();

    const prepare = try data_raft_batch.encode(std.testing.allocator, "docs", .{
        .split_transition = .{
            .kind = .prepare,
            .transition_id = 211,
            .attempt_epoch = 1,
            .destination_group_id = 212,
            .split_key = "doc:m",
        },
    });
    defer std.testing.allocator.free(prepare);
    const start = try data_raft_batch.encode(std.testing.allocator, "docs", .{
        .split_transition = .{
            .kind = .start,
            .transition_id = 211,
            .attempt_epoch = 1,
            .destination_group_id = 212,
            .split_key = "doc:m",
        },
    });
    defer std.testing.allocator.free(start);

    const initial = try replication_apply.encodeCommittedEntries(std.testing.allocator, &.{
        .{ .term = 1, .index = 1, .entry_type = .normal, .data = @constCast("range:doc:a:doc:z") },
        .{ .term = 1, .index = 2, .entry_type = .normal, .data = prepare },
    });
    defer std.testing.allocator.free(initial);
    try store.snapshotBuilder().applyBatch(.{
        .group_id = 211,
        .commit_index = 2,
        .entries_bytes = initial,
    });

    const overlapping = try replication_apply.encodeCommittedEntries(std.testing.allocator, &.{
        .{ .term = 1, .index = 2, .entry_type = .normal, .data = prepare },
        .{ .term = 1, .index = 3, .entry_type = .normal, .data = start },
    });
    defer std.testing.allocator.free(overlapping);
    try store.snapshotBuilder().applyBatch(.{
        .group_id = 211,
        .commit_index = 3,
        .entries_bytes = overlapping,
    });

    const split_state = (try store.currentSplitState(std.testing.allocator, 211)) orelse
        return error.MissingSplitState;
    defer shard_state_store.freeSplitState(std.testing.allocator, split_state);
    try std.testing.expectEqual(shard_mod.SplitPhase.splitting, split_state.phase);
    try std.testing.expectEqual(@as(u64, 212), split_state.new_shard_id);
    try std.testing.expectEqualStrings("doc:m", split_state.split_key);
}

test "data raft apply store recovers committed split start after projection generation gap" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/data-apply-split-generation-gap", .{tmp.sub_path});
    defer std.testing.allocator.free(root);
    var store = try ApplyStore.init(std.testing.allocator, .{ .root_dir = root });
    defer store.deinit();

    const initial = try replication_apply.encodeCommittedEntries(std.testing.allocator, &.{
        .{ .term = 1, .index = 1, .entry_type = .normal, .data = @constCast("range:doc:a:doc:z") },
        .{ .term = 1, .index = 2, .entry_type = .normal, .data = @constCast("put:doc:t={}") },
    });
    defer std.testing.allocator.free(initial);
    try store.snapshotBuilder().applyBatch(.{
        .group_id = 231,
        .commit_index = 2,
        .entries_bytes = initial,
    });

    const start = try data_raft_batch.encode(std.testing.allocator, "docs", .{
        .split_transition = .{
            .kind = .start,
            .transition_id = 231,
            .attempt_epoch = 1,
            .destination_group_id = 232,
            .split_key = "doc:m",
        },
    });
    defer std.testing.allocator.free(start);
    const suffix = try replication_apply.encodeCommittedEntries(std.testing.allocator, &.{.{
        .term = 1,
        .index = 4,
        .entry_type = .normal,
        .data = start,
    }});
    defer std.testing.allocator.free(suffix);
    try store.snapshotBuilder().applyBatch(.{
        .group_id = 231,
        .commit_index = 4,
        .entries_bytes = suffix,
    });

    const state = (try store.currentSplitState(std.testing.allocator, 231)) orelse
        return error.MissingSplitState;
    defer shard_state_store.freeSplitState(std.testing.allocator, state);
    try std.testing.expectEqual(shard_mod.SplitPhase.splitting, state.phase);
    try std.testing.expectEqual(@as(u64, 231), state.transition_id);
    try std.testing.expectEqual(@as(u64, 232), state.new_shard_id);
    try std.testing.expectEqualStrings("doc:m", state.split_key);
    try std.testing.expectEqualStrings("doc:z", state.original_range_end);
    const byte_range = try store.currentRange(std.testing.allocator, 231);
    defer range_state.freeRange(std.testing.allocator, byte_range);
    try std.testing.expectEqualStrings("doc:a", byte_range.start);
    try std.testing.expectEqualStrings("doc:m", byte_range.end);
    const batch = (try store.latestBatch(231)) orelse return error.MissingDataBatch;
    try std.testing.expectEqual(@as(u64, 4), batch.last_entry_index);
}

test "data raft split cursors are stable across apply batching and acknowledge same-batch writes" {
    var combined_tmp = std.testing.tmpDir(.{});
    defer combined_tmp.cleanup();
    var partitioned_tmp = std.testing.tmpDir(.{});
    defer partitioned_tmp.cleanup();
    const combined_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/combined", .{combined_tmp.sub_path});
    defer std.testing.allocator.free(combined_root);
    const partitioned_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/partitioned", .{partitioned_tmp.sub_path});
    defer std.testing.allocator.free(partitioned_root);

    const prepare = try data_raft_batch.encode(std.testing.allocator, "docs", .{
        .split_transition = .{
            .kind = .prepare,
            .transition_id = 401,
            .attempt_epoch = 1,
            .destination_group_id = 402,
            .split_key = "doc:m",
        },
    });
    defer std.testing.allocator.free(prepare);
    const start = try data_raft_batch.encode(std.testing.allocator, "docs", .{
        .split_transition = .{
            .kind = .start,
            .transition_id = 401,
            .attempt_epoch = 1,
            .destination_group_id = 402,
            .split_key = "doc:m",
        },
    });
    defer std.testing.allocator.free(start);
    const acknowledgement = try data_raft_batch.encode(std.testing.allocator, "docs", .{
        .split_checkpoint = .{
            .kind = .source_ack,
            .transition_id = 401,
            .attempt_epoch = 1,
            .source_group_id = 401,
            .destination_group_id = 402,
            .delta_sequence = 4,
        },
    });
    defer std.testing.allocator.free(acknowledgement);

    const entries = [_]replication_apply.DecodedCommittedEntry{
        .{ .term = 1, .index = 1, .entry_type = .normal, .data = @constCast("range:doc:a:doc:z") },
        .{ .term = 1, .index = 2, .entry_type = .normal, .data = prepare },
        .{ .term = 1, .index = 3, .entry_type = .normal, .data = start },
        .{ .term = 1, .index = 4, .entry_type = .normal, .data = @constCast("put:doc:t=right") },
        .{ .term = 1, .index = 5, .entry_type = .normal, .data = acknowledgement },
    };

    var combined = try ApplyStore.init(std.testing.allocator, .{ .root_dir = combined_root });
    defer combined.deinit();
    const combined_batch = try replication_apply.encodeCommittedEntries(std.testing.allocator, &entries);
    defer std.testing.allocator.free(combined_batch);
    try combined.snapshotBuilder().applyBatch(.{ .group_id = 401, .commit_index = 5, .entries_bytes = combined_batch });

    var partitioned = try ApplyStore.init(std.testing.allocator, .{ .root_dir = partitioned_root });
    defer partitioned.deinit();
    const prefix = try replication_apply.encodeCommittedEntries(std.testing.allocator, entries[0..3]);
    defer std.testing.allocator.free(prefix);
    try partitioned.snapshotBuilder().applyBatch(.{ .group_id = 401, .commit_index = 3, .entries_bytes = prefix });
    const write_batch = try replication_apply.encodeCommittedEntries(std.testing.allocator, entries[3..4]);
    defer std.testing.allocator.free(write_batch);
    try partitioned.snapshotBuilder().applyBatch(.{ .group_id = 401, .commit_index = 4, .entries_bytes = write_batch });
    const acknowledgement_batch = try replication_apply.encodeCommittedEntries(std.testing.allocator, entries[4..5]);
    defer std.testing.allocator.free(acknowledgement_batch);
    try partitioned.snapshotBuilder().applyBatch(.{ .group_id = 401, .commit_index = 5, .entries_bytes = acknowledgement_batch });

    for ([_]*ApplyStore{ &combined, &partitioned }) |store| {
        try std.testing.expectEqual(@as(u64, 4), try store.currentSplitDeltaSequence(std.testing.allocator, 401));
        const ack = (try store.currentSplitAcknowledgement(std.testing.allocator, 401)) orelse
            return error.MissingSplitAcknowledgement;
        try std.testing.expectEqual(@as(u64, 4), ack.delta_sequence);
        const deltas = try store.listSplitDeltasAfter(std.testing.allocator, 401, 0);
        defer shard_mod.freeDeltas(std.testing.allocator, deltas);
        try std.testing.expectEqual(@as(usize, 1), deltas.len);
        try std.testing.expectEqual(@as(u64, 4), deltas[0].sequence);
    }
}

test "data raft apply store recovers exact split replay after injected projection corruption" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/data-apply-split-watermark-lag", .{tmp.sub_path});
    defer std.testing.allocator.free(root);

    const prepare = try data_raft_batch.encode(std.testing.allocator, "docs", .{
        .split_transition = .{
            .kind = .prepare,
            .transition_id = 221,
            .attempt_epoch = 1,
            .destination_group_id = 222,
            .split_key = "doc:m",
        },
    });
    defer std.testing.allocator.free(prepare);
    const range_entry = replication_apply.DecodedCommittedEntry{
        .term = 1,
        .index = 1,
        .entry_type = .normal,
        .data = @constCast("range:doc:a:doc:z"),
    };
    const prepare_entry = replication_apply.DecodedCommittedEntry{
        .term = 1,
        .index = 2,
        .entry_type = .normal,
        .data = prepare,
    };

    {
        var store = try ApplyStore.init(std.testing.allocator, .{ .root_dir = root });
        defer store.deinit();

        const applied = try replication_apply.encodeCommittedEntries(std.testing.allocator, &.{ range_entry, prepare_entry });
        defer std.testing.allocator.free(applied);
        try store.snapshotBuilder().applyBatch(.{
            .group_id = 221,
            .commit_index = 2,
            .entries_bytes = applied,
        });

        // Fault-inject a marker regression that the atomic putBatch path cannot
        // produce. Split operations remain exactly idempotent as a final line
        // of defense if storage is externally corrupted or restored unevenly.
        const lagging = try replication_apply.encodeCommittedEntries(std.testing.allocator, &.{range_entry});
        defer std.testing.allocator.free(lagging);
        var key_buf: [128]u8 = undefined;
        const key = try ApplyStore.keyForGroup(&key_buf, 221);
        const value = try std.testing.allocator.alloc(u8, @sizeOf(u64) + lagging.len);
        defer std.testing.allocator.free(value);
        std.mem.writeInt(u64, value[0..8], 1, .little);
        @memcpy(value[8..], lagging);
        const io = store.runtimeIo();
        const shard = store.batchShard(221);
        shard.mutex.lockUncancelable(io);
        defer shard.mutex.unlock(io);
        const group_store = try store.writableGroupStoreLocked(shard, 221);
        try group_store.store.put(key, value);
    }

    var store = try ApplyStore.init(std.testing.allocator, .{ .root_dir = root });
    defer store.deinit();
    const replay = try replication_apply.encodeCommittedEntries(std.testing.allocator, &.{prepare_entry});
    defer std.testing.allocator.free(replay);
    try store.snapshotBuilder().applyBatch(.{
        .group_id = 221,
        .commit_index = 2,
        .entries_bytes = replay,
    });

    const batch = (try store.latestBatch(221)) orelse return error.MissingDataBatch;
    try std.testing.expectEqual(@as(u64, 2), batch.commit_index);
    try std.testing.expectEqual(@as(u64, 2), batch.last_entry_index);
    const split_state = (try store.currentSplitState(std.testing.allocator, 221)) orelse
        return error.MissingSplitState;
    defer shard_state_store.freeSplitState(std.testing.allocator, split_state);
    try std.testing.expectEqual(shard_mod.SplitPhase.prepare, split_state.phase);
    try std.testing.expectEqualStrings("doc:m", split_state.split_key);
}

test "data raft apply store rejects mismatched terminal split identity" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/data-apply-terminal-identity", .{tmp.sub_path});
    defer std.testing.allocator.free(root);

    var store = try ApplyStore.init(std.testing.allocator, .{ .root_dir = root });
    defer store.deinit();

    const prepare = try data_raft_batch.encode(std.testing.allocator, "docs", .{
        .split_transition = .{ .kind = .prepare, .transition_id = 221, .attempt_epoch = 1, .destination_group_id = 222, .split_key = "doc:m" },
    });
    defer std.testing.allocator.free(prepare);
    const start = try data_raft_batch.encode(std.testing.allocator, "docs", .{
        .split_transition = .{ .kind = .start, .transition_id = 221, .attempt_epoch = 1, .destination_group_id = 222, .split_key = "doc:m" },
    });
    defer std.testing.allocator.free(start);
    const setup = try replication_apply.encodeCommittedEntries(std.testing.allocator, &.{
        .{ .term = 1, .index = 1, .entry_type = .normal, .data = @constCast("range:doc:a:doc:z") },
        .{ .term = 1, .index = 2, .entry_type = .normal, .data = prepare },
        .{ .term = 1, .index = 3, .entry_type = .normal, .data = start },
    });
    defer std.testing.allocator.free(setup);
    try store.snapshotBuilder().applyBatch(.{
        .group_id = 221,
        .commit_index = 3,
        .entries_bytes = setup,
    });

    const wrong_rollback = try data_raft_batch.encode(std.testing.allocator, "docs", .{
        .split_transition = .{ .kind = .rollback, .transition_id = 221, .attempt_epoch = 1, .destination_group_id = 223, .split_key = "doc:m" },
    });
    defer std.testing.allocator.free(wrong_rollback);
    const wrong_rollback_entry = try replication_apply.encodeCommittedEntries(std.testing.allocator, &.{
        .{ .term = 1, .index = 4, .entry_type = .normal, .data = wrong_rollback },
    });
    defer std.testing.allocator.free(wrong_rollback_entry);
    try std.testing.expectError(error.ConflictingSplitTransition, store.snapshotBuilder().applyBatch(.{
        .group_id = 221,
        .commit_index = 4,
        .entries_bytes = wrong_rollback_entry,
    }));

    const wrong_ack = try data_raft_batch.encode(std.testing.allocator, "docs", .{
        .split_checkpoint = .{
            .kind = .source_ack,
            .transition_id = 221,
            .attempt_epoch = 1,
            .source_group_id = 221,
            .destination_group_id = 223,
            .delta_sequence = 0,
        },
    });
    defer std.testing.allocator.free(wrong_ack);
    const wrong_ack_entry = try replication_apply.encodeCommittedEntries(std.testing.allocator, &.{
        .{ .term = 1, .index = 4, .entry_type = .normal, .data = wrong_ack },
    });
    defer std.testing.allocator.free(wrong_ack_entry);
    try std.testing.expectError(error.ConflictingSplitTransition, store.snapshotBuilder().applyBatch(.{
        .group_id = 221,
        .commit_index = 4,
        .entries_bytes = wrong_ack_entry,
    }));

    const state = (try store.currentSplitState(std.testing.allocator, 221)) orelse return error.MissingSplitState;
    defer shard_state_store.freeSplitState(std.testing.allocator, state);
    try std.testing.expectEqual(shard_mod.SplitPhase.splitting, state.phase);
    try std.testing.expectEqual(@as(u64, 222), state.new_shard_id);
}

test "data raft apply store seeds pre-raft snapshots once at reserved index zero" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/data-apply-seed", .{tmp.sub_path});
    defer std.testing.allocator.free(root);
    {
        var store = try ApplyStore.init(std.testing.allocator, .{ .root_dir = root });
        defer store.deinit();

        try std.testing.expect(try store.seedGroupSnapshotIfAbsent(
            std.testing.allocator,
            311,
            1,
            .{ .start = "doc:a", .end = "doc:z" },
            &.{.{ .key = "doc:a", .value = "{\"v\":1}" }},
        ));
        const baseline = (try store.latestBatch(311)) orelse return error.MissingDataBatch;
        try std.testing.expectEqual(@as(u64, 0), baseline.commit_index);
        try std.testing.expectEqual(@as(u64, 0), baseline.last_entry_index);

        try std.testing.expect(!try store.seedGroupSnapshotIfAbsent(
            std.testing.allocator,
            311,
            1,
            .{ .start = "doc:m", .end = "" },
            &.{.{ .key = "doc:replacement", .value = "{}" }},
        ));
    }

    var store = try ApplyStore.init(std.testing.allocator, .{ .root_dir = root });
    defer store.deinit();
    const restored_baseline = (try store.latestBatch(311)) orelse return error.MissingDataBatch;
    try std.testing.expectEqual(@as(u64, 0), restored_baseline.commit_index);
    try std.testing.expectEqual(@as(u64, 0), restored_baseline.last_entry_index);

    const real = try replication_apply.encodeCommittedEntries(std.testing.allocator, &.{.{
        .term = 1,
        .index = 1,
        .entry_type = .normal,
        .data = @constCast("put:doc:b={\"v\":2}"),
    }});
    defer std.testing.allocator.free(real);
    try store.snapshotBuilder().applyBatch(.{
        .group_id = 311,
        .commit_index = 1,
        .entries_bytes = real,
    });

    const state = try store.groupState(std.testing.allocator, 311);
    defer shard_state_store.freeGroupStateEntries(std.testing.allocator, state);
    try std.testing.expectEqual(@as(usize, 2), state.len);
    try std.testing.expectEqualStrings("doc:a", state[0].key);
    try std.testing.expectEqualStrings("doc:b", state[1].key);
}

test "data raft apply store reconciles an inherited document root at an exact watermark" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/data-apply-reconcile", .{tmp.sub_path});
    defer std.testing.allocator.free(root);
    var store = try ApplyStore.init(std.testing.allocator, .{ .root_dir = root });
    defer store.deinit();

    const bootstrap = try replication_apply.encodeCommittedEntries(std.testing.allocator, &.{.{
        .term = 1,
        .index = 1,
        .entry_type = .normal,
        .data = @constCast(""),
    }});
    defer std.testing.allocator.free(bootstrap);
    try store.snapshotBuilder().applyBatch(.{
        .group_id = 312,
        .commit_index = 1,
        .entries_bytes = bootstrap,
    });
    const bootstrap_watermark = (try store.latestBatch(312)) orelse return error.MissingDataBatch;
    try std.testing.expectError(error.DurableRootIncarnationUnavailable, store.reconcileGroupSnapshotAtRootIncarnation(
        std.testing.allocator,
        312,
        bootstrap_watermark,
        0,
        .{ .start = "doc:a", .end = "doc:z" },
        &.{},
    ));
    try std.testing.expect(try store.reconcileGroupSnapshotAtRootIncarnation(
        std.testing.allocator,
        312,
        bootstrap_watermark,
        (@as(u128, 1) << 96) | 1,
        .{ .start = "doc:a", .end = "doc:z" },
        &.{
            .{ .key = "doc:a", .value = "{\"v\":1}" },
            .{ .key = "doc:t", .value = "{\"v\":2}" },
        },
    ));

    const reconciled = try store.groupState(std.testing.allocator, 312);
    defer shard_state_store.freeGroupStateEntries(std.testing.allocator, reconciled);
    try std.testing.expectEqual(@as(usize, 2), reconciled.len);
    try std.testing.expectEqualStrings("doc:t", reconciled[1].key);
    try std.testing.expectEqual(bootstrap_watermark, (try store.latestBatch(312)).?);

    const advanced = try replication_apply.encodeCommittedEntries(std.testing.allocator, &.{.{
        .term = 1,
        .index = 2,
        .entry_type = .normal,
        .data = @constCast("put:doc:u={\"v\":3}"),
    }});
    defer std.testing.allocator.free(advanced);
    try store.snapshotBuilder().applyBatch(.{
        .group_id = 312,
        .commit_index = 2,
        .entries_bytes = advanced,
    });
    try std.testing.expect(!try store.reconcileGroupSnapshotAtRootIncarnation(
        std.testing.allocator,
        312,
        bootstrap_watermark,
        (@as(u128, 1) << 96) | 1,
        .{ .start = "doc:a", .end = "doc:z" },
        &.{.{ .key = "doc:stale", .value = "{}" }},
    ));
    const after_stale_attempt = try store.groupState(std.testing.allocator, 312);
    defer shard_state_store.freeGroupStateEntries(std.testing.allocator, after_stale_attempt);
    try std.testing.expectEqual(@as(usize, 3), after_stale_attempt.len);
    try std.testing.expectEqualStrings("doc:u", after_stale_attempt[2].key);
}

test "data raft apply store reconciles inherited documents while preserving active split control" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/data-apply-active-split-reconcile", .{tmp.sub_path});
    defer std.testing.allocator.free(root);
    var store = try ApplyStore.init(std.testing.allocator, .{ .root_dir = root });
    defer store.deinit();

    const setup = try replication_apply.encodeCommittedEntries(std.testing.allocator, &.{
        .{ .term = 1, .index = 1, .entry_type = .normal, .data = @constCast("range::") },
        .{ .term = 1, .index = 2, .entry_type = .normal, .data = @constCast("split_prepare:314:1:315:doc:024") },
        .{ .term = 1, .index = 3, .entry_type = .normal, .data = @constCast("split_start:314:1:315:doc:024") },
    });
    defer std.testing.allocator.free(setup);
    try store.snapshotBuilder().applyBatch(.{
        .group_id = 314,
        .commit_index = 3,
        .entries_bytes = setup,
    });
    const watermark = (try store.latestBatch(314)) orelse return error.MissingDataBatch;

    const handoff = (try store.reconcileAndCaptureSplitHandoffAtRootIncarnation(
        std.testing.allocator,
        314,
        watermark,
        (@as(u128, 17) << 96) | 17,
        .{ .start = "", .end = "" },
        &.{
            .{ .key = "doc:000", .value = "left" },
            .{ .key = "doc:024", .value = "boundary" },
            .{ .key = "doc:047", .value = "right" },
        },
    )) orelse return error.TestExpectedEqual;
    defer shard_state_store.freeHandoff(std.testing.allocator, handoff);

    const state = (try store.currentSplitState(std.testing.allocator, 314)) orelse
        return error.MissingSplitState;
    defer shard_state_store.freeSplitState(std.testing.allocator, state);
    try std.testing.expectEqual(shard_mod.SplitPhase.splitting, state.phase);
    try std.testing.expectEqualStrings("doc:024", state.split_key);
    try std.testing.expectEqual(watermark, (try store.latestBatch(314)).?);
    const source_range = try store.currentRange(std.testing.allocator, 314);
    defer range_state.freeRange(std.testing.allocator, source_range);
    try std.testing.expectEqualStrings("", source_range.start);
    try std.testing.expectEqualStrings("doc:024", source_range.end);

    try std.testing.expectEqual(@as(usize, 2), handoff.entries.len);
    try std.testing.expectEqualStrings("doc:024", handoff.entries[0].key);
    try std.testing.expectEqualStrings("doc:047", handoff.entries[1].key);

    try std.testing.expect((try store.captureVerifiedSplitHandoffAtRootIncarnation(
        std.testing.allocator,
        314,
        watermark,
        (@as(u128, 18) << 96) | 18,
    )) == null);
    const verified = (try store.captureVerifiedSplitHandoffAtRootIncarnation(
        std.testing.allocator,
        314,
        watermark,
        (@as(u128, 17) << 96) | 17,
    )) orelse return error.TestExpectedEqual;
    defer shard_state_store.freeHandoff(std.testing.allocator, verified);
    try std.testing.expectEqual(@as(usize, 2), verified.entries.len);
}

test "data raft apply store rejects a regressing source generation during active split" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/data-apply-active-split-regression", .{tmp.sub_path});
    defer std.testing.allocator.free(root);
    var store = try ApplyStore.init(std.testing.allocator, .{ .root_dir = root });
    defer store.deinit();

    const setup = try replication_apply.encodeCommittedEntries(std.testing.allocator, &.{
        .{ .term = 1, .index = 1, .entry_type = .normal, .data = @constCast("range::") },
        .{ .term = 1, .index = 2, .entry_type = .normal, .data = @constCast("put:doc:000=left") },
        .{ .term = 1, .index = 3, .entry_type = .normal, .data = @constCast("put:doc:024=boundary") },
        .{ .term = 1, .index = 4, .entry_type = .normal, .data = @constCast("split_prepare:316:1:317:doc:024") },
        .{ .term = 1, .index = 5, .entry_type = .normal, .data = @constCast("split_start:316:1:317:doc:024") },
    });
    defer std.testing.allocator.free(setup);
    try store.snapshotBuilder().applyBatch(.{
        .group_id = 316,
        .commit_index = 5,
        .entries_bytes = setup,
    });
    const watermark = (try store.latestBatch(316)) orelse return error.MissingDataBatch;

    try std.testing.expectError(error.SplitSourceProjectionNotReady, store.reconcileGroupSnapshotAtRootIncarnation(
        std.testing.allocator,
        316,
        watermark,
        1,
        .{ .start = "", .end = "" },
        &.{.{ .key = "doc:000", .value = "newer-left" }},
    ));

    const handoff = try store.captureSplitHandoff(std.testing.allocator, 316);
    defer shard_state_store.freeHandoff(std.testing.allocator, handoff);
    try std.testing.expectEqual(@as(usize, 1), handoff.entries.len);
    try std.testing.expectEqualStrings("doc:024", handoff.entries[0].key);
    try std.testing.expectEqualStrings("boundary", handoff.entries[0].value);
}

test "data raft apply store transition reads fail fast during generation staging" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/data-apply-transition-ready", .{tmp.sub_path});
    defer std.testing.allocator.free(root);
    var store = try ApplyStore.init(std.testing.allocator, .{ .root_dir = root });
    defer store.deinit();

    const bootstrap = try replication_apply.encodeCommittedEntries(std.testing.allocator, &.{.{
        .term = 1,
        .index = 1,
        .entry_type = .normal,
        .data = @constCast(""),
    }});
    defer std.testing.allocator.free(bootstrap);
    try store.snapshotBuilder().applyBatch(.{
        .group_id = 313,
        .commit_index = 1,
        .entries_bytes = bootstrap,
    });
    const watermark = (try store.latestBatch(313)) orelse return error.MissingDataBatch;

    const committed = try replication_apply.encodeCommittedEntries(std.testing.allocator, &.{.{
        .term = 1,
        .index = 2,
        .entry_type = .normal,
        .data = @constCast(""),
    }});
    defer std.testing.allocator.free(committed);
    const next: replication_apply.ApplyBatch = .{ .group_id = 313, .commit_index = 2, .entries_bytes = committed };

    try store.beginGenerationPreparation(313);
    var preparation_active = true;
    defer if (preparation_active) store.cancelGenerationPreparation(313);
    try std.testing.expectError(error.RaftApplyWriterUnavailable, store.snapshotBuilder().applyBatch(next));
    try std.testing.expectError(error.SplitSourceProjectionNotReady, store.latestBatchForTransition(313));
    try std.testing.expectError(error.SplitSourceProjectionNotReady, store.observeSplitControl(std.testing.allocator, 313));
    try std.testing.expectError(error.SplitSourceProjectionNotReady, store.reconcileGroupSnapshotAtRootIncarnation(
        std.testing.allocator,
        313,
        watermark,
        1,
        .{ .start = "doc:a", .end = "doc:z" },
        &.{},
    ));
    store.cancelGenerationPreparation(313);
    preparation_active = false;
    try store.snapshotBuilder().applyBatch(next);
    try std.testing.expectEqual(@as(u64, 2), (try store.latestBatch(313)).?.commit_index);

    var observation = try store.observeSplitControl(std.testing.allocator, 313);
    defer observation.deinit(std.testing.allocator);
    try std.testing.expect(observation.state == null);
    try std.testing.expectEqual(@as(u64, 0), observation.delta_sequence);
}

test "data raft apply store installs snapshot watermark atomically" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const source_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/snapshot-watermark-source", .{tmp.sub_path});
    defer std.testing.allocator.free(source_root);
    const target_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/snapshot-watermark-target", .{tmp.sub_path});
    defer std.testing.allocator.free(target_root);

    var source = try ApplyStore.init(std.testing.allocator, .{ .root_dir = source_root });
    defer source.deinit();
    const entry_count = 513;
    const entries = try std.testing.allocator.alloc(AppliedDataKV, entry_count);
    defer std.testing.allocator.free(entries);
    var initialized: usize = 0;
    defer for (entries[0..initialized]) |entry| std.testing.allocator.free(entry.key);
    for (entries, 0..) |*entry, i| {
        entry.* = .{
            .key = try std.fmt.allocPrint(std.testing.allocator, "doc:{d:0>4}", .{i}),
            .value = "{}",
        };
        initialized += 1;
    }
    try std.testing.expect(try source.seedGroupSnapshotIfAbsent(
        std.testing.allocator,
        301,
        1,
        .{ .start = "doc:0000", .end = "doc:9999" },
        entries,
    ));
    const snapshot = try source.snapshotBuilder().buildSnapshot(std.testing.allocator, 301);
    defer std.testing.allocator.free(snapshot);

    {
        var target = try ApplyStore.init(std.testing.allocator, .{ .root_dir = target_root });
        defer target.deinit();
        try std.testing.expect(try target.seedGroupSnapshotIfAbsent(
            std.testing.allocator,
            302,
            1,
            .{ .start = "other:", .end = "other;" },
            &.{.{ .key = "other:a", .value = "preserved" }},
        ));
        try target.installSnapshot(std.testing.allocator, 301, 50, snapshot);
        const batch = (try target.latestBatch(301)) orelse return error.MissingAppliedBatch;
        try std.testing.expectEqual(@as(u64, 50), batch.commit_index);
        try std.testing.expectEqual(@as(u64, 50), batch.last_entry_index);
        const installed = try target.groupState(std.testing.allocator, 301);
        defer shard_state_store.freeGroupStateEntries(std.testing.allocator, installed);
        try std.testing.expectEqual(@as(usize, entry_count), installed.len);
        const preserved = try target.groupState(std.testing.allocator, 302);
        defer shard_state_store.freeGroupStateEntries(std.testing.allocator, preserved);
        try std.testing.expectEqual(@as(usize, 1), preserved.len);
        try std.testing.expectEqualStrings("preserved", preserved[0].value);
    }

    {
        var target = try ApplyStore.init(std.testing.allocator, .{ .root_dir = target_root });
        defer target.deinit();
        const restored = (try target.latestBatch(301)) orelse return error.MissingAppliedBatch;
        try std.testing.expectEqual(@as(u64, 50), restored.commit_index);
        try std.testing.expectEqual(@as(u64, 50), restored.last_entry_index);

        const replay_at_snapshot = try replication_apply.encodeCommittedEntries(std.testing.allocator, &.{.{
            .term = 7,
            .index = 50,
            .entry_type = .normal,
            .data = @constCast("put:doc:0513=ignored"),
        }});
        defer std.testing.allocator.free(replay_at_snapshot);
        try target.snapshotBuilder().applyBatch(.{
            .group_id = 301,
            .commit_index = 50,
            .entries_bytes = replay_at_snapshot,
        });
        const unchanged = try target.groupState(std.testing.allocator, 301);
        defer shard_state_store.freeGroupStateEntries(std.testing.allocator, unchanged);
        try std.testing.expectEqual(@as(usize, entry_count), unchanged.len);

        const suffix = try replication_apply.encodeCommittedEntries(std.testing.allocator, &.{.{
            .term = 7,
            .index = 51,
            .entry_type = .normal,
            .data = @constCast("put:doc:0513=two"),
        }});
        defer std.testing.allocator.free(suffix);
        try target.snapshotBuilder().applyBatch(.{
            .group_id = 301,
            .commit_index = 51,
            .entries_bytes = suffix,
        });
        const advanced = (try target.latestBatch(301)) orelse return error.MissingAppliedBatch;
        try std.testing.expectEqual(@as(u64, 51), advanced.commit_index);
        try std.testing.expectEqual(@as(u64, 51), advanced.last_entry_index);
    }
}

test "data raft apply store refuses stale snapshot projection regression" {
    var source_tmp = std.testing.tmpDir(.{});
    defer source_tmp.cleanup();
    var target_tmp = std.testing.tmpDir(.{});
    defer target_tmp.cleanup();
    const source_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/stale-snapshot-source", .{source_tmp.sub_path});
    defer std.testing.allocator.free(source_root);
    const target_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/stale-snapshot-target", .{target_tmp.sub_path});
    defer std.testing.allocator.free(target_root);

    const initial = try replication_apply.encodeCommittedEntries(std.testing.allocator, &.{
        .{ .term = 1, .index = 1, .entry_type = .normal, .data = @constCast("range:doc:a:doc:z") },
        .{ .term = 1, .index = 2, .entry_type = .normal, .data = @constCast("put:doc:t={}") },
    });
    defer std.testing.allocator.free(initial);
    var source = try ApplyStore.init(std.testing.allocator, .{ .root_dir = source_root });
    defer source.deinit();
    try source.snapshotBuilder().applyBatch(.{ .group_id = 241, .commit_index = 2, .entries_bytes = initial });
    const stale_snapshot = try source.snapshotBuilder().buildSnapshot(std.testing.allocator, 241);
    defer std.testing.allocator.free(stale_snapshot);

    var target = try ApplyStore.init(std.testing.allocator, .{ .root_dir = target_root });
    defer target.deinit();
    try target.snapshotBuilder().applyBatch(.{ .group_id = 241, .commit_index = 2, .entries_bytes = initial });
    const prepare = try data_raft_batch.encode(std.testing.allocator, "docs", .{
        .split_transition = .{
            .kind = .prepare,
            .transition_id = 241,
            .attempt_epoch = 1,
            .destination_group_id = 242,
            .split_key = "doc:m",
        },
    });
    defer std.testing.allocator.free(prepare);
    const prepare_entry = try replication_apply.encodeCommittedEntries(std.testing.allocator, &.{.{
        .term = 1,
        .index = 3,
        .entry_type = .normal,
        .data = prepare,
    }});
    defer std.testing.allocator.free(prepare_entry);
    try target.snapshotBuilder().applyBatch(.{ .group_id = 241, .commit_index = 3, .entries_bytes = prepare_entry });

    try target.installSnapshot(std.testing.allocator, 241, 2, stale_snapshot);
    const batch = (try target.latestBatch(241)) orelse return error.MissingDataBatch;
    try std.testing.expectEqual(@as(u64, 3), batch.commit_index);
    try std.testing.expectEqual(@as(u64, 3), batch.last_entry_index);
    const state = (try target.currentSplitState(std.testing.allocator, 241)) orelse
        return error.MissingSplitState;
    defer shard_state_store.freeSplitState(std.testing.allocator, state);
    try std.testing.expectEqual(shard_mod.SplitPhase.prepare, state.phase);
    try std.testing.expectEqualStrings("doc:m", state.split_key);
}

test "data raft durable projection does not monopolize a colliding group stripe" {
    try testProjectionIsolation(false);
}

test "data raft cold store open reserves its slot without blocking a colliding group" {
    try testProjectionIsolation(true);
}

test "data raft cold protocol observation keeps a sibling writable and fences the opening path" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const a = std.testing.allocator;
    const root = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/protocol-isolation", .{tmp.sub_path});
    defer a.free(root);
    var store = try ApplyStore.init(std.heap.smp_allocator, .{ .root_dir = root });
    defer store.deinit();
    store.max_cached_group_stores_per_shard = 2;
    const entry = try replication_apply.encodeCommittedEntries(a, &.{.{ .term = 1, .index = 1, .entry_type = .normal, .data = @constCast("put:a=") }});
    defer a.free(entry);
    var park = ApplyStore.ProjectionPark{ .group = 1, .cold_open = true };
    store.test_park_projection = &park;
    var reader = try std.testing.io.concurrent(ApplyStore.raftBatchProtocolVersionForRequest, .{ &store, 1 });
    var joined = false;
    defer if (!joined) {
        park.release.store(true, .release);
        _ = reader.await(std.testing.io) catch {};
    };
    var attempts: usize = 0;
    while (!park.started.load(.acquire) and attempts < 100_000) : (attempts += 1) platform.time.yieldBriefly();
    try std.testing.expect(park.started.load(.acquire));
    const stripe = store.batchShard(1);
    try std.testing.expect(stripe.mutex.tryLock());
    stripe.mutex.unlock(store.runtimeIo());
    try std.testing.expectError(error.RaftApplyWriterUnavailable, store.workAssignment(1));
    try std.testing.expectError(error.RaftApplyWriterUnavailable, store.writeBatch(1, 1, entry));
    const sibling = 1 + batch_shard_count;
    try store.writeBatch(sibling, 1, entry);
    try std.testing.expectEqual(@as(u64, 1), (try store.observeMergeMembership(a, sibling)).applied_index);
    park.release.store(true, .release);
    joined = true;
    _ = try reader.await(std.testing.io);
    try std.testing.expectEqual(0, stripe.snapshot_readers.count());
    try std.testing.expectEqual(0, stripe.generation_preparations.count());
    try std.testing.expectEqual(0, stripe.opening_stores);
    try store.writeBatch(1, 1, entry);

    // Simulate a reduction in the pressure target with no new writes.
    store.max_cached_group_stores_per_shard = 1;
    _ = try store.workAssignment(1);
    try std.testing.expectEqual(1, stripe.stores.count());
    try std.testing.expect(stripe.stores.contains(1));
    store.max_cached_group_stores_per_shard = 2;
    _ = try store.workAssignment(sibling);
    try store.retainActiveGroups(&.{ 1, sibling });
    _ = (try store.pinPublishedGroup(1)) orelse return error.MissingDataBatch;
    try store.retainActiveGroups(&.{sibling});
    try std.testing.expect(stripe.stores.contains(1));
    park = .{ .group = 1, .park_close = true };
    var closer = try std.testing.io.concurrent(ApplyStore.releaseSnapshotReader, .{ &store, 1 });
    defer {
        park.release.store(true, .release);
        closer.await(std.testing.io);
    }
    attempts = 0;
    while (!park.started.load(.acquire) and attempts < 100_000) : (attempts += 1) platform.time.yieldBriefly();
    try std.testing.expect(park.started.load(.acquire));
    try std.testing.expect(stripe.mutex.tryLock());
    stripe.mutex.unlock(store.runtimeIo());
    try store.retainActiveGroups(&.{ 1, sibling });
    try std.testing.expectError(error.RaftApplyWriterUnavailable, store.workAssignment(1));
    const next = try replication_apply.encodeCommittedEntries(a, &.{.{ .term = 1, .index = 2, .entry_type = .normal, .data = @constCast("put:b=") }});
    defer a.free(next);
    try store.writeBatch(sibling, 2, next);
    try std.testing.expectEqual(@as(u64, 2), (try store.observeMergeMembership(a, sibling)).applied_index);
}

fn testProjectionIsolation(cold_open: bool) !void {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const a = std.testing.allocator;
    const root = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/projection-isolation", .{tmp.sub_path});
    defer a.free(root);
    var store = try ApplyStore.init(std.heap.smp_allocator, .{ .root_dir = root });
    defer store.deinit();
    const first = try replication_apply.encodeCommittedEntries(a, &.{.{ .term = 1, .index = 1, .entry_type = .normal, .data = @constCast("put:a=") }});
    defer a.free(first);
    const second = try replication_apply.encodeCommittedEntries(a, &.{.{ .term = 1, .index = 2, .entry_type = .normal, .data = @constCast("put:b=") }});
    defer a.free(second);
    const sibling = 1 + batch_shard_count;
    const victim = 1 + 12 * batch_shard_count;
    if (cold_open) {
        store.max_cached_group_stores_per_shard = 2;
        try store.writeBatch(victim, 1, first);
    }
    try store.writeBatch(sibling, 1, first);
    for ([_][]const u8{ first, second }, 1..) |bytes_to_write, index| {
        var park = ApplyStore.ProjectionPark{ .group = 1, .cold_open = cold_open };
        store.test_park_projection = &park;
        const Writer = struct {
            fn run(owner: *ApplyStore, position: u64, bytes: []const u8) anyerror!void {
                try owner.writeBatch(1, position, bytes);
            }
        };
        var writer = try std.testing.io.concurrent(Writer.run, .{ &store, index, bytes_to_write });
        var joined = false;
        defer if (!joined) {
            park.release.store(true, .release);
            writer.await(std.testing.io) catch {};
        };
        var attempts: usize = 0;
        while (!park.started.load(.acquire) and attempts < 100_000) : (attempts += 1) platform.time.yieldBriefly();
        try std.testing.expect(park.started.load(.acquire));
        // Fail promptly on a regression, before a blocking sibling operation.
        const stripe = store.batchShard(sibling);
        try std.testing.expect(stripe.mutex.tryLock());
        stripe.mutex.unlock(store.runtimeIo());
        try std.testing.expectError(error.RaftApplyWriterUnavailable, store.writeBatch(1, index, bytes_to_write));
        if (cold_open) {
            try std.testing.expectError(error.RaftApplyWriterUnavailable, store.workAssignment(1));
            try std.testing.expectError(error.RaftApplyWriterUnavailable, store.workAssignment(victim));
            try std.testing.expectEqual(@as(u32, 1), stripe.opening_stores);
        } else {
            _ = try store.raftBatchProtocolVersionForRequest(1);
            _ = try store.workAssignment(1);
            const membership = try store.observeMergeMembership(a, 1);
            try std.testing.expectEqual(@as(u64, index - 1), membership.applied_index);
            try std.testing.expect(try store.currentMergeSourceState(a, 1) == null);
            try std.testing.expect(try store.currentMergeReceiverState(a, 1) == null);
            var split = try store.observeSplitControl(a, 1);
            defer split.deinit(a);
            try std.testing.expect(split.state == null);
            try std.testing.expectError(error.SplitSourceProjectionNotReady, store.latestBatchForTransition(1));
            if (index == 2) {
                const previous = try store.committedNormalEntry(a, 1, 1, 1, 1024);
                defer a.free(previous);
                try std.testing.expectEqualStrings("put:a=", previous);
            }
        }
        if (index == 1) {
            // Force a cache rehash while the first summary is outstanding.
            for (2..10) |n| try store.writeBatch(1 + n * batch_shard_count, 1, first);
        }
        try store.writeBatch(sibling, 2, second);
        try std.testing.expectEqual(@as(u64, 2), (try store.latestBatch(sibling)).?.commit_index);
        park.release.store(true, .release);
        joined = true;
        try writer.await(std.testing.io);
        try std.testing.expectEqual(@as(u64, index), (try store.latestBatch(1)).?.commit_index);
        try store.writeBatch(1, index, bytes_to_write);
        if (cold_open) {
            try std.testing.expectEqual(@as(u32, 0), stripe.opening_stores);
            try std.testing.expectEqual(@as(u32, 0), stripe.generation_preparations.count());
            _ = try store.workAssignment(victim);
            try std.testing.expectEqual(@as(u32, 2), stripe.stores.count());

            // Deny both the initial open and the one bounded relief retry.
            // Neither group may retain a reservation or a phantom cache slot.
            const denied = 1 + 13 * batch_shard_count;
            park.group = denied;
            park.deny_open = true;
            try std.testing.expectError(error.RaftApplyWriterUnavailable, store.writeBatch(denied, 1, first));
            try std.testing.expectEqual(@as(u32, 0), stripe.opening_stores);
            try std.testing.expectEqual(@as(u32, 0), stripe.generation_preparations.count());
            try std.testing.expectEqual(@as(u32, 0), stripe.stores.count());
            try std.testing.expect(!stripe.batches.contains(denied));
            store.test_park_projection = null;
            _ = try store.workAssignment(victim);
            try store.writeBatch(denied, 1, first);
            try std.testing.expectEqual(@as(u64, 1), (try store.latestBatch(denied)).?.commit_index);
            break;
        }
    }
}

test "data raft snapshot staging blocks only the target group" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const source_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/snapshot-concurrency-source", .{tmp.sub_path});
    defer std.testing.allocator.free(source_root);
    const target_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/snapshot-concurrency-target", .{tmp.sub_path});
    defer std.testing.allocator.free(target_root);

    var source = try ApplyStore.init(std.testing.allocator, .{ .root_dir = source_root });
    defer source.deinit();
    try std.testing.expect(try source.seedGroupSnapshotIfAbsent(
        std.testing.allocator,
        1,
        1,
        .{ .start = "doc:a", .end = "doc:z" },
        &.{.{ .key = "doc:a", .value = "snapshot" }},
    ));
    const snapshot = try source.snapshotBuilder().buildSnapshot(std.testing.allocator, 1);
    defer std.testing.allocator.free(snapshot);

    var target = try ApplyStore.init(std.heap.smp_allocator, .{ .root_dir = target_root });
    defer target.deinit();
    try std.testing.expect(try target.seedGroupSnapshotIfAbsent(
        std.heap.smp_allocator,
        1 + batch_shard_count,
        1,
        .{ .start = "other:a", .end = "other:z" },
        &.{.{ .key = "other:a", .value = "available" }},
    ));

    const InstallContext = struct {
        store: *ApplyStore,
        snapshot: []const u8,
        failure: ?anyerror = null,

        fn run(ctx: *@This()) void {
            ctx.store.installSnapshot(std.heap.smp_allocator, 1, 10, ctx.snapshot) catch |err| {
                ctx.failure = err;
            };
        }
    };
    const ReadContext = struct {
        store: *ApplyStore,
        completed: std.atomic.Value(bool) = .init(false),
        failure: ?anyerror = null,

        fn run(ctx: *@This()) void {
            const batch = ctx.store.latestBatch(1 + batch_shard_count) catch |err| {
                ctx.failure = err;
                ctx.completed.store(true, .release);
                return;
            };
            if (batch == null) ctx.failure = error.MissingDataBatch;
            ctx.completed.store(true, .release);
        }
    };

    test_snapshot_staging_started.store(false, .release);
    test_block_snapshot_staging.store(true, .release);
    defer test_block_snapshot_staging.store(false, .release);
    var install_ctx = InstallContext{ .store = &target, .snapshot = snapshot };
    var install_thread = try std.testing.io.concurrent(InstallContext.run, .{&install_ctx});
    var install_joined = false;
    defer if (!install_joined) {
        test_block_snapshot_staging.store(false, .release);
        install_thread.await(std.testing.io);
    };

    var attempts: usize = 0;
    while (!test_snapshot_staging_started.load(.acquire) and attempts < 100_000) : (attempts += 1) platform.time.yieldBriefly();
    try std.testing.expect(test_snapshot_staging_started.load(.acquire));

    // Consume and repeatedly grow the colliding shard map while installation
    // has released its mutex. Publication must re-reserve under the lock; a
    // reservation made before staging is not a valid putAssumeCapacity lease.
    for (2..40) |ordinal| {
        try std.testing.expect(try target.seedGroupSnapshotIfAbsent(
            std.heap.smp_allocator,
            @intCast(1 + ordinal * batch_shard_count),
            1,
            .{ .start = "other:a", .end = "other:z" },
            &.{.{ .key = "other:a", .value = "capacity" }},
        ));
    }

    var read_ctx = ReadContext{ .store = &target };
    var read_thread = try std.testing.io.concurrent(ReadContext.run, .{&read_ctx});
    var read_joined = false;
    defer if (!read_joined) read_thread.await(std.testing.io);
    attempts = 0;
    while (!read_ctx.completed.load(.acquire) and attempts < 100_000) : (attempts += 1) platform.time.yieldBriefly();
    const colliding_group_completed_during_staging = read_ctx.completed.load(.acquire);

    test_block_snapshot_staging.store(false, .release);
    read_thread.await(std.testing.io);
    read_joined = true;
    install_thread.await(std.testing.io);
    install_joined = true;
    if (read_ctx.failure) |err| return err;
    if (install_ctx.failure) |err| return err;
    try std.testing.expect(colliding_group_completed_during_staging);
}

test "data raft apply store bounds and retires resource-managed group owners" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/bounded-group-owners", .{tmp.sub_path});
    defer std.testing.allocator.free(root);

    var manager = resource_manager_mod.ResourceManager.init(.{});
    var store = try ApplyStore.init(std.testing.allocator, .{
        .root_dir = root,
        .resource_manager = &manager,
        .max_cached_group_stores_per_shard = 1,
    });
    defer store.deinit();

    try std.testing.expect(try store.seedGroupSnapshotIfAbsent(
        std.testing.allocator,
        1,
        1,
        .{ .start = "a", .end = "m" },
        &.{.{ .key = "a", .value = "one" }},
    ));
    try std.testing.expect(manager.sliceStats(.lsm_in_memory_state).used_bytes >= group_store_owner_accounting_bytes);
    {
        const stripe = store.batchShard(1);
        try stripe.generation_preparations.putNoClobber(store.alloc, 1, .append);
        defer store.finishGenerationPreparationLocked(stripe, 1);
        const sibling = 1 + batch_shard_count;
        const entries = try replication_apply.encodeCommittedEntries(std.testing.allocator, &.{.{ .term = 1, .index = 1, .entry_type = .normal, .data = @constCast("put:b=") }});
        defer std.testing.allocator.free(entries);
        try std.testing.expectError(error.RaftApplyWriterUnavailable, store.writeBatch(sibling, 1, entries));
        try std.testing.expect(!stripe.batches.contains(sibling));
        try std.testing.expect(!stripe.generation_preparations.contains(sibling));
        try std.testing.expect(stripe.stores.contains(1));
    }
    try std.testing.expect(try store.seedGroupSnapshotIfAbsent(
        std.testing.allocator,
        1 + batch_shard_count,
        1,
        .{ .start = "m", .end = "z" },
        &.{.{ .key = "m", .value = "two" }},
    ));
    try std.testing.expectEqual(@as(usize, 1), store.cachedGroupStoreCount());

    const restored = try store.groupState(std.testing.allocator, 1);
    defer shard_state_store.freeGroupStateEntries(std.testing.allocator, restored);
    try std.testing.expectEqual(@as(usize, 1), restored.len);
    try std.testing.expectEqualStrings("one", restored[0].value);
    try std.testing.expectEqual(@as(usize, 1), store.cachedGroupStoreCount());

    const prepared = (try store.snapshotBuilder().prepareSnapshot(1, 0)) orelse return error.MissingDataSnapshotSource;
    try store.retainActiveGroups(&.{});
    try std.testing.expectEqual(@as(usize, 1), store.cachedGroupStoreCount());
    try std.testing.expectError(error.ApplyStoreGroupRetired, store.latestBatch(1));
    prepared.deinit();
    try std.testing.expectEqual(@as(usize, 0), store.cachedGroupStoreCount());
    try std.testing.expectEqual(@as(u64, 0), manager.sliceStats(.lsm_in_memory_state).used_bytes);

    try store.retainActiveGroups(&.{1});
    const reassigned = (try store.latestBatch(1)) orelse return error.MissingDataBatch;
    try std.testing.expectEqual(@as(u64, 0), reassigned.commit_index);
    try std.testing.expectEqual(@as(usize, 1), store.cachedGroupStoreCount());

    const staged_id = 1 + batch_shard_count;
    try std.testing.expectError(error.ApplyStoreGroupRetired, store.latestBatch(staged_id));
    {
        var admission = try store.beginStagedGroup(staged_id);
        defer admission.deinit();
        try std.testing.expect((try store.latestBatch(staged_id)) != null);
        try std.testing.expect((try store.latestBatch(1)) != null);
    }
    try std.testing.expectError(error.ApplyStoreGroupRetired, store.latestBatch(staged_id));
    try std.testing.expect((try store.latestBatch(1)) != null);
}

test "data raft apply placement transition retains union on abort and retires without allocation" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/placement-transition", .{tmp.sub_path});
    defer std.testing.allocator.free(root);

    var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{});
    var store = try ApplyStore.init(failing.allocator(), .{ .root_dir = root });
    defer store.deinit();
    try std.testing.expect(try store.seedGroupSnapshotIfAbsent(
        std.testing.allocator,
        1,
        1,
        .{ .start = "a", .end = "z" },
        &.{.{ .key = "a", .value = "one" }},
    ));
    try store.retainActiveGroups(&.{1});

    var aborted = try store.beginActiveGroupTransition(&.{1 + batch_shard_count});
    aborted.abort();
    const shard = store.batchShard(1);
    shard.mutex.lockUncancelable(store.runtimeIo());
    try std.testing.expect(shard.active_groups.contains(1));
    try std.testing.expect(shard.active_groups.contains(1 + batch_shard_count));
    shard.mutex.unlock(store.runtimeIo());

    var committed = try store.beginActiveGroupTransition(&.{1 + batch_shard_count});
    failing.fail_index = failing.alloc_index;
    failing.resize_fail_index = failing.resize_index;
    // Retirement itself remains allocation-free. Best-effort SST finalization
    // can fail under the injected OOM; the acknowledged WAL must recover it.
    @import("antfly_test_error_logs").expectErrorLogs(1);
    committed.commit();
    failing.fail_index = std.math.maxInt(usize);
    failing.resize_fail_index = std.math.maxInt(usize);

    shard.mutex.lockUncancelable(store.runtimeIo());
    try std.testing.expect(!shard.active_groups.contains(1));
    try std.testing.expect(shard.active_groups.contains(1 + batch_shard_count));
    try std.testing.expect(!shard.stores.contains(1));
    shard.mutex.unlock(store.runtimeIo());

    var observer = try ApplyStore.init(std.testing.allocator, .{ .root_dir = root, .read_only = true });
    defer observer.deinit();
    try std.testing.expectEqual(@as(u64, 0), (try observer.latestBatch(1)).?.commit_index);
    const recovered = try observer.groupState(std.testing.allocator, 1);
    defer {
        for (recovered) |entry| {
            std.testing.allocator.free(entry.key);
            std.testing.allocator.free(entry.value);
        }
        std.testing.allocator.free(recovered);
    }
    try std.testing.expectEqual(@as(usize, 1), recovered.len);
    try std.testing.expectEqualStrings("a", recovered[0].key);
    try std.testing.expectEqualStrings("one", recovered[0].value);
}

test "data raft apply placement transition retires high cardinality summaries in one pass" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/placement-transition-scale", .{tmp.sub_path});
    defer std.testing.allocator.free(root);

    var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{});
    var store = try ApplyStore.init(failing.allocator(), .{ .root_dir = root });
    defer store.deinit();

    var group_ids: [2048]u64 = undefined;
    for (&group_ids, 1..) |*group_id, value| {
        group_id.* = value;
        const shard = store.batchShard(group_id.*);
        shard.mutex.lockUncancelable(store.runtimeIo());
        shard.batches.put(store.alloc, group_id.*, .{
            .commit_index = 0,
            .entry_count = 0,
            .normal_entry_count = 0,
            .admin_entry_count = 0,
            .last_entry_term = 0,
            .last_entry_index = 0,
        }) catch |err| {
            shard.mutex.unlock(store.runtimeIo());
            return err;
        };
        shard.mutex.unlock(store.runtimeIo());
    }
    try store.retainActiveGroups(&group_ids);

    var transition = try store.beginActiveGroupTransition(&.{});
    var candidate_count: usize = 0;
    for (&transition.retire_candidates) |*candidates| candidate_count += @intCast(candidates.count());
    try std.testing.expectEqual(group_ids.len, candidate_count);

    failing.fail_index = failing.alloc_index;
    failing.resize_fail_index = failing.resize_index;
    transition.commit();
    failing.fail_index = std.math.maxInt(usize);
    failing.resize_fail_index = std.math.maxInt(usize);

    for (&store.batch_shards) |*shard| {
        shard.mutex.lockUncancelable(store.runtimeIo());
        const remaining = shard.batches.count();
        shard.mutex.unlock(store.runtimeIo());
        try std.testing.expectEqual(@as(usize, 0), remaining);
    }
}

test "data apply store replay is idempotent when applied watermark lags WAL state" {
    const state_machine = @import("../../raft/state_machine/mod.zig");
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/data-apply-replay-idempotent", .{tmp.sub_path});
    defer std.testing.allocator.free(root);

    var layout = try raft_storage_mod.ReplicaPathLayout.initForReplica(std.testing.allocator, root, 201, 1);
    defer layout.deinit(std.testing.allocator);

    const first_data = try std.testing.allocator.dupe(u8, "put:doc:a=1");
    defer std.testing.allocator.free(first_data);
    const second_data = try std.testing.allocator.dupe(u8, "put:doc:b=2");
    defer std.testing.allocator.free(second_data);

    {
        var wal_state = try wal_replica_state_mod.WalReplicaState.init(std.testing.allocator, layout, .{});
        defer wal_state.deinit();

        const entries = try std.testing.allocator.dupe(raft_engine.core.Entry, &[_]raft_engine.core.Entry{
            .{ .term = 4, .index = 1, .entry_type = .normal, .data = first_data },
            .{ .term = 4, .index = 2, .entry_type = .normal, .data = second_data },
        });
        defer std.testing.allocator.free(entries);

        try wal_state.groupStorage().persistReady(201, .{
            .hard_state = .{ .current_term = 4, .voted_for = 1, .commit_index = 2 },
            .entries = entries,
        });
    }

    {
        var store = try ApplyStore.init(std.testing.allocator, .{ .root_dir = root });
        defer store.deinit();

        var sm = state_machine.DataStateMachine{
            .alloc = std.testing.allocator,
            .applied_sink = state_machine.noopAppliedIndexSink(),
            .snapshot_builder = store.snapshotBuilder(),
        };

        try sm.stateMachine().applyReady(201, null, &.{.{
            .term = 4,
            .index = 1,
            .entry_type = .normal,
            .data = @constCast("put:doc:a=1"),
        }}, &.{});
        try sm.stateMachine().applyReady(201, null, &.{.{
            .term = 4,
            .index = 2,
            .entry_type = .normal,
            .data = @constCast("put:doc:b=2"),
        }}, &.{});
    }

    {
        var wal_state = try wal_replica_state_mod.WalReplicaState.init(std.testing.allocator, layout, .{});
        defer wal_state.deinit();
        try std.testing.expectEqual(@as(u64, 0), wal_state.appliedIndex());

        var raw = try raft_engine.core.RawNode.init(std.testing.allocator, .{
            .id = 1,
            .group_id = 201,
            .peers = &.{1},
            .election_tick = 5,
            .heartbeat_tick = 1,
            .pre_vote = false,
            .check_quorum = true,
            .applied = wal_state.appliedIndex(),
        }, wal_state.storage());
        defer raw.deinit();

        try std.testing.expect(raw.hasReady());
        const rd = raw.ready();
        try std.testing.expectEqual(@as(usize, 2), rd.committed_entries.len);

        var store = try ApplyStore.init(std.testing.allocator, .{ .root_dir = root });
        defer store.deinit();

        var sm = state_machine.DataStateMachine{
            .alloc = std.testing.allocator,
            .applied_sink = state_machine.noopAppliedIndexSink(),
            .snapshot_builder = store.snapshotBuilder(),
        };
        try sm.stateMachine().applyReady(201, rd.snapshot, rd.committed_entries, &.{});

        const batch = (try store.latestBatch(201)) orelse return error.MissingDataBatch;
        try std.testing.expectEqual(@as(u64, 2), batch.commit_index);
        try std.testing.expectEqual(@as(usize, 1), batch.entry_count);
        try std.testing.expectEqual(@as(u64, 2), batch.last_entry_index);

        const state = try store.groupState(std.testing.allocator, 201);
        defer shard_state_store.freeGroupStateEntries(std.testing.allocator, state);
        try std.testing.expectEqual(@as(usize, 2), state.len);
        try std.testing.expectEqualStrings("doc:a", state[0].key);
        try std.testing.expectEqualStrings("1", state[0].value);
        try std.testing.expectEqualStrings("doc:b", state[1].key);
        try std.testing.expectEqualStrings("2", state[1].value);

        const normal_entries = try store.appliedNormalEntries(std.testing.allocator, 201);
        defer {
            for (normal_entries) |entry| std.testing.allocator.free(entry.data);
            std.testing.allocator.free(normal_entries);
        }
        try std.testing.expectEqual(@as(usize, 2), normal_entries.len);
        try std.testing.expectEqual(@as(u64, 1), normal_entries[0].index);
        try std.testing.expectEqual(@as(u64, 2), normal_entries[1].index);
    }
}

test "privacy data raft apply batches WAL-durable commands without one SST per entry" {
    const alloc = std.testing.allocator;
    var runtime = try background_runtime.BackendRuntimeHandle.init(alloc, .{ .backend = .io_threaded });
    defer runtime.deinit();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/privacy-apply-wal", .{tmp.sub_path});
    defer alloc.free(root);
    const payload = try alloc.alloc(u8, 256 * 1024);
    defer alloc.free(payload);
    @memset(payload, 'x');
    @memcpy(payload[0..6], "put:a=");
    {
        var store = try ApplyStore.init(alloc, .{ .root_dir = root, .backend_runtime = runtime.ptr() });
        defer store.deinit();
        for (1..41) |index| {
            const encoded = try replication_apply.encodeCommittedEntries(alloc, &.{.{ .term = 1, .index = index, .entry_type = .normal, .data = payload }});
            defer alloc.free(encoded);
            if (index == 2) {
                // Another publication owns the store. Redelivery must
                // observe the old prefix, then commit this exact entry once.
                const group = store.batchShard(91).stores.get(91).?;
                var publication = try group.store.beginWriteBatchWithOptions(.{
                    .try_write_gate = true,
                    .write_domain = .primary,
                    .reserve_publication_at_open = true,
                });
                defer publication.abort();
                try std.testing.expectError(error.RaftApplyWriterUnavailable, store.snapshotBuilder().applyBatch(.{ .group_id = 91, .commit_index = index, .entries_bytes = encoded }));
                try std.testing.expectEqual(@as(u64, 1), (try store.latestBatch(91)).?.commit_index);
            }
            try store.snapshotBuilder().applyBatch(.{ .group_id = 91, .commit_index = index, .entries_bytes = encoded });
        }
        {
            const shard = store.batchShard(91);
            shard.mutex.lockUncancelable(store.runtimeIo());
            defer shard.mutex.unlock(store.runtimeIo());
            const group = (try store.groupStoreLocked(shard, 91, false)).?;
            try std.testing.expect(group.backend.backend.options.wal_sync_on_commit);
            try std.testing.expect(group.backend.backend.background_executor.jobs != null);
            try std.testing.expect(group.backend.backend.background_executor.canRunDetached());
            try std.testing.expect(group.backend.backend.snapshotWriteStats().flushes < 10);
        }
        // A separate read-only owner must see WAL-backed state before the
        // writer closes or checkpoints its partial immutable generation.
        var observer = try ApplyStore.init(alloc, .{ .root_dir = root, .read_only = true });
        defer observer.deinit();
        try std.testing.expectEqual(@as(u64, 40), (try observer.latestBatch(91)).?.commit_index);
        const entries = try observer.appliedNormalEntries(alloc, 91);
        defer {
            for (entries) |entry| alloc.free(entry.data);
            alloc.free(entries);
        }
        try std.testing.expectEqual(@as(usize, 40), entries.len);
        try std.testing.expectEqualStrings(payload, entries[0].data);
        try std.testing.expectEqualStrings(payload, entries[39].data);
    }
    var reopened = try ApplyStore.init(alloc, .{ .root_dir = root, .backend_runtime = runtime.ptr() });
    defer reopened.deinit();
    const replay = try replication_apply.encodeCommittedEntries(alloc, &.{.{ .term = 1, .index = 1, .entry_type = .normal, .data = payload }});
    defer alloc.free(replay);
    try reopened.snapshotBuilder().applyBatch(.{ .group_id = 91, .commit_index = 1, .entries_bytes = replay });
    payload[payload.len - 1] = 'y';
    const conflict = try replication_apply.encodeCommittedEntries(alloc, &.{.{ .term = 1, .index = 1, .entry_type = .normal, .data = payload }});
    defer alloc.free(conflict);
    try std.testing.expectError(error.ConflictingDataApplyBatch, reopened.snapshotBuilder().applyBatch(.{ .group_id = 91, .commit_index = 1, .entries_bytes = conflict }));
}

test "privacy data raft apply compaction families are contiguous and separate hot metadata from history" {
    const keys = [_][]const u8{ "", "a", "a:b", "a:b:", "a:b:1", "a:b:2", "a:c:1", "g:1:a", "g:1:b", "g:2:a", "\x00\x00__metadata__:data_raft_apply:1", "\x00\x00__metadata__:data_raft_normal:1:1", "\x00\x00__metadata__:data_raft_normal:1:2" };
    for (keys) |left| for (keys) |right| {
        if (std.mem.eql(u8, applyRunPartition(left), applyRunPartition(right))) {
            for (keys) |middle| if (std.mem.order(u8, left, middle) == .lt and std.mem.order(u8, middle, right) == .lt) {
                try std.testing.expectEqualStrings(applyRunPartition(left), applyRunPartition(middle));
            };
        }
    };
    try std.testing.expect(!std.mem.eql(u8, applyRunPartition(keys[10]), applyRunPartition(keys[11])));
    try std.testing.expectEqualStrings(applyRunPartition(keys[11]), applyRunPartition(keys[12]));
}

pub const RaftApplyStore = ApplyStore;
pub const RaftApplyStoreConfig = ApplyStoreConfig;
