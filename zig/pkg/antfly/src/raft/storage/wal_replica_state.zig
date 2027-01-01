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
const fs_paths = @import("antfly_runtime_fs").fs_paths;
const threaded_io_limits = @import("antfly_runtime_fs").threaded_io_limits;
const raft_engine = @import("raft_engine");
const platform_time = @import("antfly_platform").time;
const protection = @import("../../storage/replica_protection.zig");
const Journal = protection.Journal;
const Trigger = enum { records, size, time, snapshot, flush };

const wal_mod = @import("../../storage/wal_runtime.zig");
const storage_mod = @import("mod.zig");
const snapshot_payload_store = @import("snapshot_payload_store.zig");
const snapshot_files = @import("../../storage/snapshot_files.zig");
const handoff = @import("../../replication/handoff.zig");
const returned = @import("../return_admission.zig");
const storage_iface = raft_engine.runtime.storage_iface;

const magic: u32 = 0x41524654; // ARFT
const legacy_inline_snapshot_version: u32 = 2;
const legacy_external_snapshot_version: u32 = 3;
// Version 5 also persists state-machine completion separately from snapshot
// persistence. Older checkpoints have no completion proof.
const version: u32 = 5;
const conditional_row_checkpoint_version: u32 = 6;
const managed_operation_checkpoint_version: u32 = 8;
const managed_no_match_checkpoint_version: u32 = 9;
// Opt-in encrypted handoff checkpoints carry the row decoder floor and
// a pinned joint observation before the regular checkpoint fields.
const managed_joint_checkpoint_version: u32 = 10;
const delta_magic: u32 = 0x4152444c; // ARDL
// Delta versions 1 and 2 embed snapshot payloads. Version 1 predates the
// optional ready-level ConfState tail; version 3 externalizes payloads.
const legacy_inline_delta_version: u32 = 2;
const delta_version: u32 = 3;
const conditional_row_delta_version: u32 = 4;
const managed_operation_delta_version: u32 = 6;
const managed_no_match_delta_version: u32 = 7;
const applied_watermark_magic: u32 = 0x4152574d; // ARWM
const applied_watermark_version: u32 = 3;
const applied_watermark_payload_len = 28;
const max_conf_state_nodes: usize = 1024;
const min_encoded_entry_len = 8 + 8 + 1 + 4;

pub const NodeWalProtection = struct {
    root_incarnation: u128,
    keyring_path: []const u8,
};

pub const WalReplicaStateConfig = struct {
    pub const OwnerBuffer = protection.OwnerBuffer;

    wal: wal_mod.WalOptions = wal_mod.replica_options,
    managed_row_log: bool = false,
    // Transport and pending Ready budgets both count the entire frame.
    // Include its witness before dropping any history needed by a follower.
    max_directory_transfer_bytes: usize = snapshot_payload_store.max_payload_bytes,
    // Ready frames and the completion watermark are incremental durable
    // checkpoints. Only fold them into a new full image at a replay limit.
    checkpoint_replay_records_threshold: usize = 2048,
    checkpoint_replay_max_bytes: usize = 8 << 20,
    // A routine fold is one WAL mutation, including every retained entry.
    // Leave room for checkpoint metadata within the default 64 MiB task.
    checkpoint_fold_entry_budget: usize = 63 << 20,
    checkpoint_replay_target_ns: u64 = 25 * std.time.ns_per_ms,
    checkpoint_replay_bytes_threshold: usize = 256 * 1024,
    applied_watermark_persist_interval: u64 = 64,

    fn requireDirectoryCapacity(self: WalReplicaStateConfig, body: u64, manifest: u64) !void {
        const transfer = @import("../../replication/return_image.zig").Transfer;
        if (body > snapshot_payload_store.max_payload_bytes or
            try transfer.size(body, manifest) > self.max_directory_transfer_bytes)
            return error.SnapshotPayloadTooLarge;
    }

    /// The caller owns the buffer through open. The journal and its snapshot
    /// directory copy the same stable identity before returning to the host.
    pub fn forNode(self: WalReplicaStateConfig, keys: ?NodeWalProtection, owner: *protection.OwnerBuffer, group: u64, node: u64, access: protection.Access) !WalReplicaStateConfig {
        var config = self;
        if (keys) |binding| {
            const journal: Journal = .{ .raft = .{
                .root_incarnation = binding.root_incarnation,
                .group = group,
                .node = node,
            } };
            try journal.bind(&config.wal, owner, binding.keyring_path, access);
        }
        return config;
    }

    /// Only ordinary per-node WALs can carry this handoff. Catalog and
    /// controlled table owners have separate application admission rules.
    /// Recovery of an existing source or return must never enroll a new key.
    fn forHandoff(self: WalReplicaStateConfig, access: protection.Access) !WalReplicaStateConfig {
        if (self.managed_row_log or self.wal.no_sync or self.wal.read_only) return error.InvalidConfiguration;
        var config = self;
        if (config.wal.directory_keyring) |*keys| {
            _ = protection.Raft.parse(keys.owner) catch return error.InvalidReplicaEnrollment;
            if (access == .recover) keys.create_if_missing = false;
        }
        return config;
    }
};

pub const WalReplicaStateStats = struct {
    persist_ready_calls: u64 = 0,
    commit_only_ready_calls: u64 = 0,
    applied_index_updates: u64 = 0,
    conf_state_updates: u64 = 0,
    ready_persist_calls: u64 = 0,
    applied_index_persist_calls: u64 = 0,
    conf_state_persist_calls: u64 = 0,
    checkpoint_persist_calls: u64 = 0,
    persist_ns: u64 = 0,
    encode_ns: u64 = 0,
    wal_append_ns: u64 = 0,
    wal_truncate_ns: u64 = 0,
    encoded_bytes: u64 = 0,
    applied_watermark_persist_ns: u64 = 0,
    applied_watermark_bytes: u64 = 0,
    replay_debt_records: u64 = 0,
    replay_debt_bytes: u64 = 0,
    replayed_delta_records: u64 = 0,
    replayed_delta_bytes: u64 = 0,
    storage_compactions: u64 = 0,
    storage_compaction_ns: u64 = 0,
    max_storage_compaction_ns: u64 = 0,
    last_compacted_index: u64 = 0,
};

const PersistReason = enum {
    ready,
    applied_index,
    conf_state,
    checkpoint,
};

const DeltaRecordKind = enum(u8) {
    ready = 1,
    conf_state = 2,
    managed_joint = 3,
};

const SnapshotIdentity = snapshot_payload_store.SnapshotIdentity;

fn snapshotIdentity(metadata: raft_engine.core.types.SnapshotMetadata) SnapshotIdentity {
    return .{ .index = metadata.index, .term = metadata.term };
}

fn metadataOnlySnapshot(snapshot: raft_engine.core.types.Snapshot) raft_engine.core.types.Snapshot {
    return .{ .metadata = snapshot.metadata, .data = &.{} };
}

pub const WalReplicaState = struct {
    pub const PlacementOwner = struct { group_id: u64, node: u64, replica: u64, generation: u64 };

    pub const CommittedPlacement = struct {
        group_id: u64,
        node_id: u64,
        relocation_generation: u64,
        voters: []const u64,
        outgoing: []const u64,
        membership_index: u64,
        applied_index: u64,
    };

    /// Both voter lists borrow the locked replica. A caller retaining the
    /// evidence must copy or authenticate it before the owner can advance.
    pub const MembershipPair = struct {
        joint: CommittedPlacement,
        stable: CommittedPlacement,
        joint_term: u64,
        exit_term: u64,
    };
    const JointObservation = struct {
        conf: raft_engine.core.ConfState,
        applied: u64,
    };
    const ManagedJoint = struct {
        owner: PlacementOwner,
        index: u64,
        term: u64,
        observation: JointObservation,
    };

    pub const BootstrapPin = struct { generation: [32]u8, group: u64, from: u64, term: u64 };
    alloc: std.mem.Allocator,
    cfg: WalReplicaStateConfig,
    io_impl: std.Io.Threaded,
    root_lock: std.Io.File,
    layout: storage_mod.ReplicaPathLayout,
    wal_dir: []u8,
    wal_dir_z: [:0]u8,
    applied_watermark_path: []u8,
    wal: wal_mod.WAL,
    managed_wal: bool,
    row_decoder_floor: RowDecoderFloor = .ordinary,
    /// A requested pin only supplies a comparison target. Its exact image
    /// must be committed to the local encrypted WAL before it is reusable.
    requested_bootstrap: ?BootstrapPin = null,
    verified_bootstrap: ?BootstrapPin = null,
    bootstrap_proof_mutex: std.Io.Mutex = .init,
    snapshot_keyring: ?snapshot_payload_store.Keyring,
    store: raft_engine.core.MemoryStorage,
    // One live observation per encrypted owner. Never reconstructed from
    // catalog intent, a snapshot, or the stable configuration on reopen.
    placement_owner: ?PlacementOwner = null,
    placement_removed: bool = false,
    observed_joint: ?JointObservation = null,
    // Only pinManagedJoint can persist a live observation. Ordinary placement
    // reports continue using the transient observation above, even on replay.
    managed_joint: ?ManagedJoint = null,
    applied_index: raft_engine.core.types.Index = 0,
    durable_applied_index: raft_engine.core.types.Index = 0,
    completed_applied_index: raft_engine.core.types.Index = 0,
    durable_completed_applied_index: raft_engine.core.types.Index = 0,
    durable_hard_state: raft_engine.core.types.HardState = .{},
    durable_last_index: raft_engine.core.types.Index = 0,
    durable_snapshot: snapshot_payload_store.SnapshotIdentity = .{},
    durable_snapshot_receipt: ?snapshot_payload_store.PayloadReceipt = null,
    prepared_snapshot_receipt: ?snapshot_payload_store.PayloadReceipt = null,
    append_in_progress: bool = false,
    async_enabled: bool = false,
    cleanup_snapshot: ?SnapshotIdentity = null,
    asynchronous_failure: ?anyerror = null,
    last_compacted_index: raft_engine.core.types.Index = 0,
    delta_records_since_checkpoint: usize = 0,
    delta_bytes_since_checkpoint: usize = 0,
    checkpoint_encoded_bytes: usize = 0,
    oversized_fold_base: ?u64 = null,
    timed_record_limit: usize = 0,
    reclaim_through: u64 = 0,
    return_guard: ?ReturnGuard = null,
    return_admission: ?returned.Guard = null,
    directory_admission: ?DirectoryAdmission = null,
    stats: WalReplicaStateStats = .{},

    pub fn init(
        alloc: std.mem.Allocator,
        layout: storage_mod.ReplicaPathLayout,
        cfg: WalReplicaStateConfig,
    ) !WalReplicaState {
        return initWithBootstrap(alloc, layout, cfg, null);
    }

    pub fn initWithBootstrap(alloc: std.mem.Allocator, layout: storage_mod.ReplicaPathLayout, cfg: WalReplicaStateConfig, pin: ?BootstrapPin) !WalReplicaState {
        return initForGroup(alloc, layout, cfg, pin, null);
    }

    const DirectoryAdmission = @import("../../replication/native_snapshot_delegate.zig").DirectoryVerifier.Bound;

    pub fn initForGroup(alloc: std.mem.Allocator, layout: storage_mod.ReplicaPathLayout, cfg: WalReplicaStateConfig, pin: ?BootstrapPin, admission: ?DirectoryAdmission) !WalReplicaState {
        if (admission != null and (cfg.managed_row_log or pin != null)) return error.ManagedSnapshotPeerRejected;
        if (pin != null and cfg.wal.directory_keyring == null) return error.ManagedPrimaryKeyPolicyUnavailable;
        var self = try openOwner(alloc, layout, cfg);
        errdefer self.deinit();
        self.requested_bootstrap = pin;
        self.directory_admission = admission;
        try self.recoverState();
        return self;
    }

    // Old readers interpret any ARQ1 record as a permanent source seal.
    // Keeping that prefix also prevents them from skipping the guard when
    // they find the newer Raft checkpoint later in the WAL.
    const return_guard_magic = handoff.Receipt.magic ++ "QRR1";
    const image_return_guard_magic = handoff.Receipt.magic ++ "QRN1";
    // Only the original prefix is persisted. Rebuild the roster exclusively
    // from the independently approved plan on each open, before WAL replay.
    const ReturnPrefix = [return_guard_magic.len + 32]u8;
    const ReturnGuard = struct {
        prefix: ReturnPrefix,
        roster: returned.FixedRoster,
        transfer: ?struct { cut: u64, receipts: [32]u8 } = null,
    };

    fn pinReturn(self: *WalReplicaState, prefix: ReturnPrefix, plan: handoff.ReturnPlan) !void {
        self.return_guard = .{
            .prefix = prefix,
            .roster = .{ .group = plan.target_group, .voters = try self.alloc.dupe(u64, plan.target_voters) },
            .transfer = if (plan.protected_native) .{ .cut = plan.cut, .receipts = plan.receipts_sha256 } else null,
        };
    }

    pub fn returnRoster(self: *const WalReplicaState) !*const returned.FixedRoster {
        const guard = if (self.return_guard) |*bound| bound else return error.ConflictingHandoff;
        return &guard.roster;
    }

    fn requireReturnSnapshot(self: *const WalReplicaState, group: u64, metadata: raft_engine.core.types.SnapshotMetadata) !void {
        if (self.directory_admission) |admission| if (admission.group != group) return error.InvalidSnapshot;
        if (self.return_guard) |guard| {
            if (!guard.roster.matches(group, metadata.conf_state)) return error.ConflictingHandoff;
        }
    }

    /// Prepare fresh Raft storage and its application image behind an
    /// admission guard. The application stages its image and replay records
    /// atomically, and accepts retries only for the same plan and cut.
    /// Ordinary Raft open still rejects this root.
    pub fn stageRaftReturn(
        alloc: std.mem.Allocator,
        base_dir: []const u8,
        node: u64,
        cfg: WalReplicaStateConfig,
        plan: handoff.ReturnPlan,
        authorization: handoff.Authorization,
        seals: []const handoff.Receipt,
        snapshot: []const u8,
        receipts: []const handoff.ReplayReceipt,
        application: anytype,
    ) !void {
        try plan.verify(authorization, seals, snapshot, receipts);
        try application.requireRaftReturnStaging();
        var self = try openReturnStaging(alloc, base_dir, node, cfg, plan, authorization.plan_digest, null);
        defer self.deinit();

        // Raft disseminates the staged image, including the replay controls.
        const staged = try application.stageRaftReturn(alloc, plan, authorization, seals, snapshot, receipts);
        defer alloc.free(staged);
        try self.persistReturnSnapshot(plan, 1, .{ .bytes = staged });
    }

    /// Install a derived application image while the WAL excludes every
    /// ordinary Raft opener. The application binds derivation and installation
    /// to the same replica root.
    pub fn stageRaftReturnImage(
        alloc: std.mem.Allocator,
        base_dir: []const u8,
        node: u64,
        cfg: WalReplicaStateConfig,
        plan: handoff.ReturnPlan,
        authorization: handoff.Authorization,
        seals: []const handoff.Receipt,
        snapshot: ReturnImage,
        receipts: []const handoff.ReplayReceipt,
        application: anytype,
    ) !void {
        try plan.verifyImage(authorization, seals, snapshot, receipts);
        if (plan.protected_native and cfg.wal.directory_keyring == null) return error.UnsupportedRaftReturnHost;
        const prepared = try application.deriveRaftReturnImage(alloc, plan, authorization.plan_digest, snapshot, receipts);
        defer prepared.deinit(alloc);
        if (prepared.image.len() > snapshot_payload_store.max_payload_bytes or
            prepared.image.manifest.len > snapshot_payload_store.max_application_manifest_bytes)
            return error.SnapshotPayloadTooLarge;
        if (plan.protected_native and prepared.image.len() > max_protected_return_bytes) return error.SnapshotPayloadTooLarge;
        if (plan.protected_native) try cfg.requireDirectoryCapacity(prepared.image.len(), prepared.image.manifest.len);
        var self = try openReturnStaging(alloc, base_dir, node, cfg, plan, authorization.plan_digest, application);
        defer self.deinit();
        if (plan.protected_native) {
            const directory = self.snapshotDirectory();
            const id: snapshot_payload_store.SnapshotIdentity = .{ .index = plan.cut, .term = prepared.term };
            // Each transfer creates fresh ciphertext. Before publishing either
            // half of the application, durably pin the exact bytes that Raft
            // will publish. Retry the original image after an interrupted install.
            if (try directory.readProtectedIfPresent(alloc, id, max_protected_return_bytes)) |retained| {
                defer retained.deinit(alloc);
                const image: ReturnImage = .{ .bytes = retained.payload, .manifest = retained.manifest };
                try cfg.requireDirectoryCapacity(image.len(), image.manifest.len);
                try application.verifyStagedNativeReturn(plan.target_group, plan.cut, prepared.term, authorization.plan_digest, image, plan.receipts_sha256);
                if (self.wal.lastLsn() == 1) {
                    self.prepared_snapshot_receipt = retained.receipt;
                    try application.installRaftReturnImage(alloc, plan, image.bytes);
                }
                return self.persistReturnSnapshot(plan, prepared.term, image);
            }
            if (self.wal.lastLsn() != 1) return error.IncompleteHandoff;
            try application.verifyStagedNativeReturn(plan.target_group, plan.cut, prepared.term, authorization.plan_digest, prepared.image, plan.receipts_sha256);
            self.prepared_snapshot_receipt = try directory.publish(alloc, id, prepared.image);
        }
        if (self.wal.lastLsn() == 1) {
            try application.installRaftReturnImage(alloc, plan, prepared.image.bytes);
        }
        try self.persistReturnSnapshot(plan, prepared.term, prepared.image);
    }

    const ReturnImage = @import("../../replication/return_image.zig").Image;
    const max_protected_return_bytes = @import("../../replication/return_image.zig").max_staged_snapshot_bytes;

    fn openReturnStaging(
        alloc: std.mem.Allocator,
        base_dir: []const u8,
        node: u64,
        cfg: WalReplicaStateConfig,
        plan: handoff.ReturnPlan,
        authorized: [32]u8,
        image_application: anytype,
    ) !WalReplicaState {
        if (std.mem.indexOfScalar(u64, plan.target_voters, node) == null) return error.UnknownTargetVoter;
        // A guard written by the raw installer cannot authorize resuming a
        // native installation that skipped its empty-destination check.
        const image_return = @TypeOf(image_application) != @TypeOf(null);
        const magic_prefix = if (image_return) image_return_guard_magic else return_guard_magic;
        const guard: ReturnPrefix = magic_prefix.* ++ authorized;
        var layout = try storage_mod.ReplicaPathLayout.initForLocalNode(alloc, base_dir, plan.target_group, node);
        defer layout.deinit(alloc);
        var self = try openOwner(alloc, layout, try cfg.forHandoff(.provision));
        errdefer self.deinit();
        try self.pinReturn(guard, plan);
        if (self.wal.lastLsn() == 0) {
            if (image_return) try image_application.validateFreshRaftReturn(alloc, plan.target_group);
            if (try self.wal.append(&guard) != 1) return error.InvalidReplicaState;
        } else {
            const first = try self.wal.readAt(alloc, 1) orelse return error.ConflictingHandoff;
            defer alloc.free(first.data);
            if (!std.mem.eql(u8, first.data, &guard)) return error.ConflictingHandoff;
        }
        try self.wal.sync(true);
        return self;
    }

    fn persistReturnSnapshot(self: *WalReplicaState, plan: handoff.ReturnPlan, term: u64, image: ReturnImage) !void {
        if (self.wal.lastLsn() > 1) {
            if (self.return_guard == null) return error.ConflictingHandoff;
            try self.recoverRecords();
            if (self.completed_applied_index != plan.cut or self.durable_last_index != plan.cut or
                self.durable_hard_state.current_term != term or self.durable_hard_state.commit_index != plan.cut or
                self.durable_snapshot.index != plan.cut or self.durable_snapshot.term != term)
                return error.ConflictingHandoff;
            const snapshot_receipt = try self.publishedSnapshotReceipt(self.durable_snapshot);
            if (!snapshot_receipt.matchesImage(image.bytes, image.manifest)) return error.ConflictingHandoff;
            self.cleanupOrphanSnapshotPayloads();
            return;
        }
        const snapshot: raft_engine.core.types.Snapshot = .{
            .metadata = .{ .index = plan.cut, .term = term, .conf_state = .{ .voters = @constCast(plan.target_voters) } },
            .data = &.{},
        };
        const id: snapshot_payload_store.SnapshotIdentity = .{ .index = plan.cut, .term = term };
        if (self.prepared_snapshot_receipt) |prepared| {
            if (!std.meta.eql(prepared.identity, id) or !prepared.matchesImage(image.bytes, image.manifest))
                return error.ConflictingHandoff;
        } else {
            self.prepared_snapshot_receipt = try self.snapshotDirectory().publish(self.alloc, id, image);
        }
        try self.store.applySnapshot(snapshot);
        self.store.setHardState(.{ .commit_index = plan.cut, .current_term = term });
        self.applied_index = plan.cut;
        self.completed_applied_index = plan.cut;
        try self.persist(.ready);
        try self.wal.sync(true);
    }

    /// Open a previously staged return only for a host that reads imported
    /// replay receipts on admission. The operator supplies the plan digest
    /// independently, and the projection verifies its own retained origin.
    pub fn initReturning(
        alloc: std.mem.Allocator,
        base_dir: []const u8,
        node: u64,
        cfg: WalReplicaStateConfig,
        plan: handoff.ReturnPlan,
        authorized: [32]u8,
        application: anytype,
    ) !WalReplicaState {
        return initReturningFormat(alloc, base_dir, node, cfg, plan, authorized, application, .raw, .recover);
    }

    pub fn initReturningImage(
        alloc: std.mem.Allocator,
        base_dir: []const u8,
        node: u64,
        cfg: WalReplicaStateConfig,
        plan: handoff.ReturnPlan,
        authorized: [32]u8,
        application: @import("../return_admission.zig").Application,
    ) !WalReplicaState {
        if (application.format != .native) return error.WrongHandoffApplication;
        return initReturningFormat(alloc, base_dir, node, cfg, plan, authorized, application, .native, .recover);
    }

    /// The staging controller has already verified the bundle, catalog and
    /// projection. It may encounter a fresh journal before writing the guard.
    /// A missing guard still reports IncompleteHandoff, never a usable voter.
    pub fn probeNativeReturnStaging(
        alloc: std.mem.Allocator,
        base_dir: []const u8,
        node: u64,
        cfg: WalReplicaStateConfig,
        plan: handoff.ReturnPlan,
        authorized: [32]u8,
        application: @import("../return_admission.zig").Application,
    ) !WalReplicaState {
        if (application.format != .native) return error.WrongHandoffApplication;
        return initReturningFormat(alloc, base_dir, node, cfg, plan, authorized, application, .native, .provision);
    }

    fn initReturningFormat(
        alloc: std.mem.Allocator,
        base_dir: []const u8,
        node: u64,
        cfg: WalReplicaStateConfig,
        plan: handoff.ReturnPlan,
        authorized: [32]u8,
        application: anytype,
        comptime format: @import("../return_admission.zig").Format,
        access: protection.Access,
    ) !WalReplicaState {
        if (format == .native) {
            try application.requireProtection(plan.protected_native);
            if (plan.protected_native and cfg.wal.directory_keyring == null) return error.UnsupportedRaftReturnHost;
        } else if (plan.protected_native) return error.UnsupportedRaftReturnHost;
        if (cfg.wal.no_sync or !std.mem.eql(u8, &try plan.digest(), &authorized) or
            std.mem.indexOfScalar(u64, plan.target_voters, node) == null)
            return error.ConflictingHandoff;
        var layout = try storage_mod.ReplicaPathLayout.initForLocalNode(alloc, base_dir, plan.target_group, node);
        defer layout.deinit(alloc);
        var self = try openOwner(alloc, layout, try cfg.forHandoff(access));
        errdefer self.deinit();
        const magic_prefix = switch (format) {
            .raw => return_guard_magic,
            .native => image_return_guard_magic,
        };
        try self.pinReturn(magic_prefix.* ++ authorized, plan);
        try self.recoverRecords();
        if (self.durable_snapshot.index < plan.cut or self.completed_applied_index < plan.cut)
            return error.IncompleteHandoff;
        if (format == .native and plan.protected_native and self.durable_snapshot.index == plan.cut) {
            const id = self.durable_snapshot;
            const retained = (try self.snapshotDirectory().readProtectedIfPresent(alloc, id, max_protected_return_bytes)) orelse return error.IncompleteHandoff;
            defer retained.deinit(alloc);
            if (!std.meta.eql(retained.receipt, try self.publishedSnapshotReceipt(id))) return error.ConflictingHandoff;
            try application.verifyStagedNativeReturn(plan.target_group, plan.cut, id.term, authorized, .{ .bytes = retained.payload, .manifest = retained.manifest }, plan.receipts_sha256);
        } else if (format == .native and plan.protected_native) {
            const receipt = try self.publishedSnapshotReceipt(self.durable_snapshot);
            try self.snapshotDirectory().verifyReturnCheckpoint(alloc, receipt, plan.target_group, plan.cut, authorized, application, plan.receipts_sha256);
        }
        if (format == .native) {
            try application.verifyNativeRaftReturn(plan.target_group, plan.cut, authorized, self.completed_applied_index, if (plan.protected_native) plan.receipts_sha256 else null);
        } else {
            try application.verifyRaftReturn(plan.target_group, plan.cut, authorized, self.completed_applied_index);
        }
        self.cleanupOrphanSnapshotPayloads();
        return self;
    }

    /// A verified return owner may issue readiness only before the new
    /// history has participated in an election or accepted another entry.
    pub fn atNativeReturnCut(self: *const WalReplicaState, cut: u64) bool {
        return cut != 0 and self.durable_snapshot.index == cut and self.completed_applied_index == cut and
            self.durable_last_index == cut and self.durable_hard_state.commit_index == cut and
            self.durable_hard_state.current_term == self.durable_snapshot.term and self.durable_hard_state.voted_for == null;
    }

    pub const PreparedHandoff = struct {
        owner: WalReplicaState,
        record: handoff.Receipt,
        state: enum { prepared, sealed, uncertain },

        pub fn deinit(self: *PreparedHandoff) void {
            self.owner.deinit();
            self.* = undefined;
        }

        pub fn seal(self: *PreparedHandoff) !handoff.Receipt {
            if (self.state == .uncertain) return error.RecoveryRequired;
            if (self.state == .prepared) {
                const next = try std.math.add(u64, self.owner.wal.lastLsn(), 1);
                self.state = .uncertain;
                if (try self.owner.wal.append(&self.record.frame()) != next) return error.InvalidReplicaState;
                try self.owner.wal.sync(true);
                self.state = .sealed;
            }
            return self.record;
        }
    };

    /// Acquire the same exclusive writer lock as Raft. The coordinator can
    /// hold all source preparations before publishing the first seal. Dropping
    /// an unsealed preparation releases the owner for an ordinary Raft restart.
    pub fn prepareQuePaxaHandoff(alloc: std.mem.Allocator, base_dir: []const u8, node: u64, cfg: WalReplicaStateConfig, plan: handoff.Plan, signing_key: [32]u8, application: anytype) !PreparedHandoff {
        if (plan.native != null) return error.WrongHandoffApplication;
        return prepareHandoff(alloc, base_dir, node, cfg, plan, signing_key, application);
    }

    pub const NativeHandoffSource = struct {
        binding: handoff.NativeSource,
        /// Only the named producer needs an offline, native snapshot builder.
        snapshot: ?@import("../../replication/application.zig").SnapshotBuilder = null,
    };

    /// Seal a native source using the catalog binding already verified by the
    /// offline controller. All voters check the same completed Raft prefix.
    /// The image producer also validates the approved physical payload.
    pub fn prepareNativeQuePaxaHandoff(alloc: std.mem.Allocator, base_dir: []const u8, node: u64, cfg: WalReplicaStateConfig, plan: handoff.Plan, authorization: handoff.Authorization, source: NativeHandoffSource) !PreparedHandoff {
        const native = plan.native orelse return error.WrongHandoffApplication;
        const identity = @import("../../replication/quepaxa_table_identity.zig");
        if (!native.eql(source.binding) or
            plan.application != try identity.routed(native.metadata_group, native.metadata_incarnation, native.table_id, native.table_name))
            return error.WrongHandoffApplication;
        if (!std.mem.eql(u8, &try plan.digest(), &authorization.plan_digest)) return error.UnauthorizedHandoff;
        const verifier: NativeHandoffVerifier = .{ .node = node, .snapshot = source.snapshot };
        return prepareHandoff(alloc, base_dir, node, cfg, plan, handoff.voterKey(authorization.verification_root, plan.group, node), verifier);
    }

    const NativeHandoffVerifier = struct {
        node: u64,
        snapshot: ?@import("../../replication/application.zig").SnapshotBuilder,

        pub fn verifySourceSnapshot(self: NativeHandoffVerifier, alloc: std.mem.Allocator, plan: handoff.Plan) !void {
            const native = plan.native orelse return error.WrongHandoffApplication;
            if (self.node != native.image_source) return;
            const builder = self.snapshot orelse return error.HandoffSnapshotUnavailable;
            const source = (try builder.prepareSnapshot(plan.group, plan.index)) orelse return error.HandoffSnapshotUnavailable;
            defer source.deinit();
            var image = try source.materialize(alloc);
            defer image.deinit(alloc);
            switch (image) {
                .bytes => |bytes| try plan.verifyNativeImage(.{ .bytes = bytes }),
                .artifact => |artifact| {
                    if (artifact.len() > handoff.Plan.max_native_image_bytes or
                        artifact.applicationManifest().len > handoff.Plan.max_native_image_bytes - artifact.len())
                        return error.HandoffSnapshotTooLarge;
                    const bytes = try artifact.readAll(alloc);
                    defer alloc.free(bytes);
                    if (bytes.len != artifact.len()) return error.HandoffSnapshotMismatch;
                    try plan.verifyNativeImage(.{ .bytes = bytes, .manifest = artifact.applicationManifest() });
                },
            }
        }
    };

    fn prepareHandoff(alloc: std.mem.Allocator, base_dir: []const u8, node: u64, cfg: WalReplicaStateConfig, plan: handoff.Plan, signing_key: [32]u8, application: anytype) !PreparedHandoff {
        const receipt = try plan.receipt(node, signing_key);
        var layout = try storage_mod.ReplicaPathLayout.initForLocalNode(alloc, base_dir, plan.group, node);
        defer layout.deinit(alloc);
        var self = try openOwner(alloc, layout, try cfg.forHandoff(.recover));
        errdefer self.deinit();
        const expected = receipt.frame();
        const last = self.wal.lastLsn();
        if (last == 0) return error.MissingSourceReplica;
        const tail = try self.wal.readAt(alloc, last) orelse return error.InvalidReplicaState;
        defer alloc.free(tail.data);
        if (std.mem.startsWith(u8, tail.data, handoff.Receipt.magic)) {
            if (!std.mem.eql(u8, tail.data, &expected)) return error.ConflictingHandoff;
            try self.wal.sync(true);
            return .{ .owner = self, .record = receipt, .state = .sealed };
        }

        try self.recoverState();
        const raft_store = self.storage();
        var state = try raft_store.initialState(alloc);
        defer state.deinit(alloc);
        const conf = state.conf_state;
        if (conf.auto_leave or conf.voters_outgoing.len != 0 or conf.learners_next.len != 0 or conf.learners.len != 0 or
            conf.voters.len != plan.source_voters.len) return error.SourceConfigurationChanged;
        for (plan.source_voters) |voter| {
            if (std.mem.indexOfScalar(u64, conf.voters, voter) == null) return error.SourceConfigurationChanged;
        }
        if (state.hard_state.commit_index != plan.index or self.completedAppliedIndex() != plan.index or
            try raft_store.lastIndex() != plan.index or try raft_store.term(plan.index) != plan.term) return error.SourcePrefixChanged;

        try application.verifySourceSnapshot(alloc, plan);

        return .{ .owner = self, .record = receipt, .state = .prepared };
    }

    fn openOwner(alloc: std.mem.Allocator, layout: storage_mod.ReplicaPathLayout, cfg: WalReplicaStateConfig) !WalReplicaState {
        const managed_wal = cfg.wal.directory_keyring != null;
        if (cfg.managed_row_log and !managed_wal) return error.InvalidReplicaState;
        if (managed_wal) try Journal.validateRaftWriter(&cfg.wal, layout.root_dir);

        var io_impl = threaded_io_limits.initService(alloc);
        errdefer io_impl.deinit();

        const root_lock = @import("../../replication/replica_root.zig").lockRaftRoot(io_impl.io(), layout.root_dir) catch |err| {
            // Keep the persistent WAL contention contract used by the
            // handoff controller and ordinary Raft recovery.
            if (err == error.ReplicaAlreadyOpen and cfg.wal.resolvedBackend() == .lsm)
                return error.LsmRootWriterAlreadyOpen;
            return err;
        };
        errdefer root_lock.close(io_impl.io());
        try layout.requireBackend(io_impl.io(), .wal);
        try fs_paths.createDirPathPortable(io_impl.io(), layout.log_dir);
        try fs_paths.createDirPathPortable(io_impl.io(), layout.snapshot_dir);
        const wal_dir = try std.fmt.allocPrint(alloc, "{s}/state-wal", .{layout.log_dir});
        errdefer alloc.free(wal_dir);
        try fs_paths.createDirPathPortable(io_impl.io(), wal_dir);
        const wal_dir_z = try alloc.dupeSentinel(u8, wal_dir, 0);
        errdefer alloc.free(wal_dir_z);
        const applied_watermark_path = try std.fmt.allocPrint(alloc, "{s}/applied-watermark.bin", .{layout.log_dir});
        errdefer alloc.free(applied_watermark_path);
        const root_dir = try alloc.dupe(u8, layout.root_dir);
        errdefer alloc.free(root_dir);
        const log_dir = try alloc.dupe(u8, layout.log_dir);
        errdefer alloc.free(log_dir);
        const snapshot_dir = try alloc.dupe(u8, layout.snapshot_dir);
        errdefer alloc.free(snapshot_dir);
        const enrolled = try Journal.inspectWriter(io_impl.io(), wal_dir, &cfg.wal);
        if (managed_wal) {
            if (!enrolled) try snapshot_payload_store.requireManagedDirectory(io_impl.io(), layout.snapshot_dir, false);
            if (std.Io.Dir.cwd().openFile(io_impl.io(), applied_watermark_path, .{})) |f| {
                f.close(io_impl.io());
                return error.InvalidReplicaState;
            } else |err| if (err != error.FileNotFound) return err;
        }
        var wal = try wal_mod.WAL.open(wal_dir_z.ptr, cfg.wal);
        errdefer wal.close();
        // A concurrent publisher may have finished since enrollment preflight.
        // Admit the external directory while holding the WAL writer lease.
        if (managed_wal) try snapshot_payload_store.requireManagedDirectory(io_impl.io(), layout.snapshot_dir, enrolled);

        var stored_cfg = cfg;
        stored_cfg.wal.directory_keyring = null;
        return .{
            .alloc = alloc,
            .cfg = stored_cfg,
            .io_impl = io_impl,
            .root_lock = root_lock,
            .layout = .{
                .root_dir = root_dir,
                .log_dir = log_dir,
                .snapshot_dir = snapshot_dir,
            },
            .wal_dir = wal_dir,
            .wal_dir_z = wal_dir_z,
            .applied_watermark_path = applied_watermark_path,
            .wal = wal,
            .managed_wal = managed_wal,
            .snapshot_keyring = if (cfg.wal.directory_keyring) |keys| try (snapshot_payload_store.Keyring{ .owner = keys.owner, .keyring_path = keys.keyring_path, .wrapping_key_id = keys.wrapping_key_id }).clone(alloc) else null,
            .store = raft_engine.core.MemoryStorage.init(alloc),
        };
    }

    fn recoverState(self: *WalReplicaState) !void {
        try self.recoverRecords();
        self.cleanupOrphanSnapshotPayloads();
    }

    // An incomplete return can have a staged payload the WAL does not yet
    // reference. Callers clean up after accepting the recovered checkpoint.
    fn recoverRecords(self: *WalReplicaState) !void {
        try self.load();
        try self.store.validate();
        try self.validateDurableSnapshotPayload();
        self.durable_snapshot = snapshotIdentity(self.store.snapshot_state.metadata);
        self.durable_snapshot_receipt = self.prepared_snapshot_receipt;
        if (self.needsWitness()) {
            if (self.durable_snapshot_receipt) |receipt| try self.cfg.requireDirectoryCapacity(receipt.payload_len, receipt.manifest_len);
        }
        if (self.requested_bootstrap != null and self.verified_bootstrap == null and !self.emptyForManagedBootstrap()) return error.ManagedSnapshotPeerRejected;
    }

    pub fn snapshotDirectory(self: *WalReplicaState) snapshot_payload_store.Directory {
        return .{ .io = self.io_impl.io(), .path = self.layout.snapshot_dir, .keyring = self.snapshot_keyring };
    }

    pub fn retainPublishedSnapshot(self: *WalReplicaState, expected: snapshot_payload_store.SnapshotIdentity, reference: [32]u8) !snapshot_payload_store.RetainedSnapshot {
        return self.retainPublishedSnapshotAlloc(self.alloc, expected, reference);
    }

    /// Caller serializes checkpoint publication; this is a small owned value,
    /// never a reference into a provider that may retire after unlock.
    pub fn publishedSnapshotReceipt(self: *WalReplicaState, expected: snapshot_payload_store.SnapshotIdentity) !snapshot_payload_store.PayloadReceipt {
        if (self.append_in_progress) return error.ReplicaPersistenceBusy;
        if (expected.index == 0 or expected.index != self.durable_snapshot.index or expected.term != self.durable_snapshot.term) return error.SnapshotNotPublished;
        const receipt = self.durable_snapshot_receipt orelse return error.SnapshotNotPublished;
        if (!std.meta.eql(receipt.identity, expected)) return error.SnapshotNotPublished;
        return receipt;
    }

    pub fn requireSnapshotMetadata(self: *WalReplicaState, group: u64, expected: snapshot_payload_store.SnapshotIdentity, digest: ?[32]u8) !void {
        _ = try self.publishedSnapshotReceipt(expected);
        if (digest) |value| {
            const metadata = self.store.snapshot_state.metadata;
            if (metadata.index != expected.index or metadata.term != expected.term or
                !std.mem.eql(u8, &value, &try @import("snapshot_metadata.zig").digest(group, metadata))) return error.SnapshotPayloadIdentityConflict;
        }
    }

    pub fn retainPublishedSnapshotAlloc(self: *WalReplicaState, alloc: std.mem.Allocator, expected: snapshot_payload_store.SnapshotIdentity, reference: [32]u8) !snapshot_payload_store.RetainedSnapshot {
        return self.snapshotDirectory().retain(alloc, try self.publishedSnapshotReceipt(expected), reference);
    }

    pub fn bindPlacement(self: *WalReplicaState, owner: ?PlacementOwner) void {
        if (!self.managed_wal or std.meta.eql(self.placement_owner, owner)) return;
        self.clearJoint();
        self.placement_owner = owner;
        self.observeJoint();
    }

    /// Ordinary placement reporting also permits the outgoing voter and
    /// retained learners. The caller holds the Raft owner lock throughout.
    pub fn committedPlacementAt(self: *const WalReplicaState, status: raft_engine.core.Status, owner: PlacementOwner, prior_to_exit: u64) !CommittedPlacement {
        return self.readPlacement(status, owner, prior_to_exit, false);
    }

    /// Borrow the complete suffix of an authorized managed cut while
    /// holding the owner lock. Never infer an operation from snapshot
    /// membership after consolidation has already discarded its entries.
    pub fn managedMembershipSuffix(self: *WalReplicaState, status: raft_engine.core.Status, owner: PlacementOwner, index: u64, term: u64) ![]const raft_engine.core.Entry {
        if (!self.managed_wal or !self.cfg.managed_row_log or owner.group_id != status.group_id or owner.node != status.id or
            !std.meta.eql(self.placement_owner orelse return error.MembershipEntryUnavailable, owner))
            return error.PlacementIdentityMismatch;
        const end = status.applied_index;
        if (index == 0 or term == 0 or end < index or self.append_in_progress or self.asynchronous_failure != null or
            status.hard.commit_index != end or status.last_index != end or self.durable_last_index != end or
            self.completedAppliedIndex() != end or self.appliedIndex() != end or
            !self.store.hard_state.eql(status.hard) or !self.store.conf_state.eql(status.conf_state) or
            !try self.ensureDurablyAppliedThrough(status.hard.current_term, end)) return error.PlacementNotReady;

        const entries = self.store.entries_state.items;
        if (end - index > entries.len or !try self.confirmsCommit(index, term)) return error.MembershipEntryUnavailable;
        const suffix = entries[entries.len - @as(usize, @intCast(end - index)) ..];
        var previous_term = term;
        for (suffix, 1..) |entry, offset| {
            if (entry.index != index + offset or entry.term < previous_term or entry.term > status.hard.current_term)
                return error.MembershipEntryUnavailable;
            previous_term = entry.term;
        }
        return suffix;
    }

    /// Capture a completed voter replacement under the mounted owner lock.
    /// The owner must be bound before leaving joint consensus. The caller
    /// supplies the expected identity and exit index, never the voter sets.
    pub fn committedMembershipPair(self: *const WalReplicaState, status: raft_engine.core.Status, owner: PlacementOwner, exit_index: u64) !MembershipPair {
        if (owner.replica == 0) return error.PlacementIdentityMismatch;
        if (exit_index == 0) return error.MembershipEntryUnavailable;
        return self.readPlacement(status, owner, exit_index, true);
    }

    /// Call under the owner lock before proposing the exit. A durable joint
    /// observation can be recovered by this exact managed owner only while
    /// the original membership entry remains in the authenticated WAL.
    pub fn pinManagedJoint(self: *WalReplicaState, status: raft_engine.core.Status, owner: PlacementOwner) !void {
        if (!self.managed_wal or !self.cfg.managed_row_log) return error.MembershipEntryUnavailable;
        if (owner.generation == 0 or owner.replica == 0 or owner.group_id != status.group_id or owner.node != status.id or
            !std.meta.eql(self.placement_owner orelse return error.MembershipEntryUnavailable, owner))
            return error.PlacementIdentityMismatch;
        const observed = self.observed_joint orelse return error.MembershipEntryUnavailable;
        if (status.conf_state.voters_outgoing.len == 0 or !observed.conf.eql(status.conf_state)) return error.MembershipEntryUnavailable;
        if (self.append_in_progress or self.asynchronous_failure != null or !self.store.hard_state.eql(status.hard) or
            !self.store.conf_state.eql(status.conf_state) or status.applied_index != status.hard.commit_index or
            observed.applied != status.applied_index or status.last_index != status.applied_index or
            self.durable_last_index != status.last_index or
            !try self.ensureDurablyAppliedThrough(status.hard.current_term, status.applied_index))
            return error.PlacementNotReady;
        const placement = try self.committedPlacementAt(status, owner, 0);
        const entry = try self.jointEntry(placement.membership_index);
        var pin = ManagedJoint{ .owner = owner, .index = entry.index, .term = entry.term, .observation = observed };
        try self.validateManagedJoint(pin);
        if (self.managed_joint) |prior| {
            if (prior.index > pin.index) return error.MembershipEntryUnavailable;
            if (prior.index == pin.index) {
                if (!std.meta.eql(prior.owner, owner)) return error.PlacementIdentityMismatch;
                if (prior.term != pin.term or !prior.observation.conf.eql(observed.conf) or prior.observation.applied > observed.applied)
                    return error.MembershipEntryUnavailable;
                return;
            }
        }

        // Finish every fallible allocation before appending. Retrying a
        // completed pin preserves its original applied watermark.
        const started = nowNs();
        var encoded = std.ArrayListUnmanaged(u8).empty;
        defer encoded.deinit(self.alloc);
        try appendInt(u32, self.alloc, &encoded, delta_magic);
        try appendInt(u32, self.alloc, &encoded, self.row_decoder_floor.deltaVersion());
        try encoded.append(self.alloc, @backingInt(DeltaRecordKind.managed_joint));
        try self.encodeManagedJoint(&encoded, pin);
        pin.observation.conf = try observed.conf.clone(self.alloc);
        errdefer pin.observation.conf.deinit(self.alloc);
        self.stats.encode_ns += elapsedSince(started);
        self.stats.encoded_bytes += encoded.items.len;
        const append_started = nowNs();
        // The exit may be proposed as soon as this returns, including on
        // replicas whose ordinary WAL appends use asynchronous durability.
        _ = try self.wal.appendSynced(encoded.items);
        self.replaceManagedJoint(pin);
        wal_mod.recordRaft(encoded.items.len, false);
        self.stats.wal_append_ns += elapsedSince(append_started);
        self.stats.persist_ns += elapsedSince(started);
        self.deltaRecordsPersisted(encoded.items.len);
    }

    fn replaceManagedJoint(self: *WalReplicaState, pin: ?ManagedJoint) void {
        if (self.managed_joint) |*prior| prior.observation.conf.deinit(self.alloc);
        self.managed_joint = pin;
    }

    fn jointEntry(self: *const WalReplicaState, index: u64) !raft_engine.core.Entry {
        const base = self.store.compactedIndex();
        if (index <= base or index <= self.store.snapshot_state.metadata.index or index - base > self.store.entries_state.items.len)
            return error.MembershipEntryUnavailable;
        const entry = self.store.entries_state.items[@intCast(index - base - 1)];
        if (entry.index != index or entry.entry_type != .conf_change_v2) return error.MembershipEntryUnavailable;
        return entry;
    }

    fn validateManagedJoint(self: *const WalReplicaState, pin: ManagedJoint) !void {
        const conf = pin.observation.conf;
        if (!self.managed_wal or !self.cfg.managed_row_log or pin.owner.group_id == 0 or pin.owner.node == 0 or
            pin.owner.replica == 0 or pin.owner.generation == 0 or pin.term == 0 or pin.term > self.store.hard_state.current_term or
            pin.index > pin.observation.applied or pin.observation.applied > self.completed_applied_index or
            conf.voters.len > max_conf_state_nodes or std.mem.indexOfScalar(u64, conf.voters, pin.owner.node) == null)
            return error.MembershipEntryUnavailable;
        const entry = try self.jointEntry(pin.index);
        if (entry.term != pin.term) return error.MembershipEntryUnavailable;
        var change = try raft_engine.core.ConfChangeV2.decode(entry.data, self.alloc);
        defer change.deinit(self.alloc);
        try requireJointReplacement(conf, change);
    }

    fn readPlacement(self: *const WalReplicaState, status: raft_engine.core.Status, expected: PlacementOwner, prior_to_exit: u64, comptime pair: bool) !(if (pair) MembershipPair else CommittedPlacement) {
        if (status.id == 0 or status.group_id == 0 or expected.node != status.id or expected.group_id != status.group_id)
            return error.PlacementIdentityMismatch;
        const conf = status.conf_state;
        if (!self.managed_wal or self.append_in_progress or self.asynchronous_failure != null or
            !self.store.conf_state.eql(conf) or status.applied_index > status.hard.commit_index or
            self.store.hard_state.commit_index != status.hard.commit_index or
            self.store.hard_state.current_term != status.hard.current_term)
            return error.PlacementNotReady;
        const owner = self.placement_owner orelse return error.MembershipEntryUnavailable;
        if (!std.meta.eql(owner, expected)) return error.PlacementIdentityMismatch;
        if (pair) {
            if (status.applied_index != status.hard.commit_index or self.durableCompletedAppliedIndex() < status.applied_index or
                self.durable_hard_state.current_term != status.hard.current_term or status.last_index > self.durable_last_index)
                return error.PlacementNotReady;
            if (conf.auto_leave or conf.learners.len != 0 or conf.learners_next.len != 0)
                return error.MembershipEntryUnavailable;
            if (std.mem.indexOfScalar(u64, conf.voters, status.id) == null) return error.PlacementNotVoter;
        }
        const pin: ?ManagedJoint = if (pair) self.managed_joint else null;
        const observation = if (pin) |saved| blk: {
            if (!self.cfg.managed_row_log or owner.generation == 0 or !std.meta.eql(saved.owner, owner))
                return error.PlacementIdentityMismatch;
            break :blk saved.observation;
        } else self.observed_joint;
        const observed = if (prior_to_exit != 0) blk: {
            const joint = observation orelse return error.MembershipEntryUnavailable;
            if (conf.voters_outgoing.len != 0 or joint.applied >= prior_to_exit or
                !std.mem.eql(u64, joint.conf.voters, conf.voters)) return error.MembershipEntryUnavailable;
            break :blk joint.conf;
        } else conf;
        if (std.mem.indexOfScalar(u64, observed.voters, status.id) == null and
            std.mem.indexOfScalar(u64, observed.voters_outgoing, status.id) == null)
            return error.PlacementNotVoter;

        // A commit-only Ready can leave the persisted HardState behind.
        // Use the completed durable watermark, never the last log index.
        const applied = @min(status.applied_index, self.durableCompletedAppliedIndex());
        const entries = self.store.entries_state.items;
        var cursor = entries.len;
        var exit_term: ?u64 = null;
        while (cursor > 0) {
            cursor -= 1;
            const entry = entries[cursor];
            if (entry.index <= self.store.snapshot_state.metadata.index) break;
            if (entry.entry_type != .conf_change and entry.entry_type != .conf_change_v2) continue;
            if (entry.index > status.hard.commit_index) {
                if (pair) return error.PlacementNotReady;
                continue;
            }
            if (entry.index > applied or entry.index > self.durable_last_index) return error.PlacementNotReady;
            if (prior_to_exit != 0) {
                if (entry.entry_type != .conf_change_v2) return error.MembershipEntryUnavailable;
                var change = try raft_engine.core.ConfChangeV2.decode(entry.data, self.alloc);
                defer change.deinit(self.alloc);
                if (exit_term == null) {
                    if (entry.index != prior_to_exit or change.changes.len != 0) return error.MembershipEntryUnavailable;
                    exit_term = entry.term;
                    continue;
                }
                // The automatic single-change form never enters joint
                // consensus. Only a joint entry can precede the named exit.
                if (change.changes.len == 0 or (change.transition == .auto and change.changes.len == 1) or
                    entry.index > observation.?.applied)
                    return error.MembershipEntryUnavailable;
                if (pin) |saved| if (entry.index != saved.index or entry.term != saved.term)
                    return error.MembershipEntryUnavailable;
                if (pair) try requireJointReplacement(observed, change);
            }
            const receipt: CommittedPlacement = .{
                .group_id = status.group_id,
                .node_id = status.id,
                .relocation_generation = owner.generation,
                .voters = observed.voters,
                .outgoing = observed.voters_outgoing,
                .membership_index = entry.index,
                .applied_index = if (prior_to_exit == 0) applied else observation.?.applied,
            };
            if (!pair) return receipt;
            const term = exit_term orelse return error.MembershipEntryUnavailable;
            if (entry.term == 0 or entry.term > term or term > status.hard.current_term)
                return error.MembershipEntryUnavailable;
            var stable = receipt;
            stable.voters = conf.voters;
            stable.outgoing = conf.voters_outgoing;
            stable.membership_index = prior_to_exit;
            stable.applied_index = applied;
            return .{ .joint = receipt, .stable = stable, .joint_term = entry.term, .exit_term = term };
        }
        // Snapshot metadata records the cut, not the configuration entry.
        return error.MembershipEntryUnavailable;
    }

    fn requireJointReplacement(joint: raft_engine.core.ConfState, change: raft_engine.core.ConfChangeV2) !void {
        if (joint.learners.len != 0 or joint.learners_next.len != 0 or joint.auto_leave != (change.transition == .joint_implicit) or
            joint.voters.len != joint.voters_outgoing.len or change.changes.len != 2)
            return error.MembershipEntryUnavailable;
        const first_is_add = change.changes[0].change_type == .add_node;
        const add = change.changes[if (first_is_add) 0 else 1];
        const remove = change.changes[if (first_is_add) 1 else 0];
        if (add.change_type != .add_node or remove.change_type != .remove_node) return error.MembershipEntryUnavailable;
        try requireOnlyDifference(joint.voters, joint.voters_outgoing, add.node_id);
        try requireOnlyDifference(joint.voters_outgoing, joint.voters, remove.node_id);
    }

    // Raft normalizes each voter set by node ID. Check both directions so
    // the decoded changes describe exactly the captured configurations.
    fn requireOnlyDifference(voters: []const u64, other: []const u64, expected: u64) !void {
        var cursor: usize = 0;
        var previous: u64 = 0;
        var found = false;
        for (voters) |id| {
            if (id <= previous) return error.MembershipEntryUnavailable;
            previous = id;
            while (cursor < other.len and other[cursor] < id) cursor += 1;
            const shared = cursor < other.len and other[cursor] == id;
            if (id == expected) {
                if (shared) return error.MembershipEntryUnavailable;
                found = true;
            } else if (!shared) return error.MembershipEntryUnavailable;
        }
        if (!found) return error.MembershipEntryUnavailable;
    }

    fn clearJoint(self: *WalReplicaState) void {
        if (self.observed_joint) |*joint| joint.conf.deinit(self.alloc);
        self.observed_joint = null;
    }

    fn observeJoint(self: *WalReplicaState) void {
        const conf = self.store.conf_state;
        if (self.placement_owner == null or conf.voters_outgoing.len == 0 or self.completed_applied_index == 0) return;
        if (self.observed_joint) |*joint| {
            if (joint.conf.eql(conf)) {
                joint.applied = self.completed_applied_index;
                return;
            }
            self.clearJoint();
        }
        // Evidence collection must not interrupt consensus on allocation
        // failure. A missing observation blocks the operator handoff.
        self.observed_joint = .{ .conf = conf.clone(self.alloc) catch return, .applied = self.completed_applied_index };
    }

    pub fn deinit(self: *WalReplicaState) void {
        if (self.return_guard) |guard| self.alloc.free(guard.roster.voters);
        self.clearJoint();
        self.replaceManagedJoint(null);
        if (self.snapshot_keyring) |keys| keys.free(self.alloc);
        self.store.deinit();
        self.wal.close();
        self.root_lock.close(self.io_impl.io());
        self.alloc.free(self.wal_dir_z);
        self.alloc.free(self.wal_dir);
        self.alloc.free(self.applied_watermark_path);
        self.layout.deinit(self.alloc);
        self.io_impl.deinit();
        self.* = undefined;
    }

    /// Query under the mounted Raft owner's lock after Ready publication.
    /// A commit-only Ready can advance the store's commit cursor without
    /// another fsync when all entries through that cursor are already durable.
    pub fn confirmsCommit(self: *WalReplicaState, index: u64, term: u64) !bool {
        const committed = try self.committedTerm(index) orelse return false;
        return committed == term;
    }

    /// The caller holds the same mounted owner's lock that assigned the
    /// proposal. A later election alone cannot rule out its commitment.
    /// Only an applied, durable entry from a higher term at this exact
    /// position excludes the proposal from the committed history.
    pub fn confirmsProposalSuperseded(self: *WalReplicaState, index: u64, term: u64) bool {
        if (term == 0 or self.append_in_progress or index > self.completed_applied_index) return false;
        const replacement = (self.committedTerm(index) catch return false) orelse return false;
        return replacement > term and replacement <= self.store.hard_state.current_term;
    }

    fn committedTerm(self: *WalReplicaState, index: u64) !?u64 {
        if (index == 0 or index > self.durable_last_index or index > self.store.hard_state.commit_index) return null;
        return try self.storage().term(index);
    }

    pub fn storage(self: *WalReplicaState) raft_engine.core.Storage {
        return .{
            .ptr = self,
            .vtable = &.{
                .initial_state = storageInitialState,
                .entries = storageEntries,
                .term = storageTerm,
                .first_index = storageFirstIndex,
                .last_index = storageLastIndex,
                .snapshot = storageSnapshot,
                .snapshot_metadata = storageSnapshotMetadata,
            },
        };
    }

    pub fn groupStorage(self: *WalReplicaState) raft_engine.runtime.storage_iface.GroupStorage {
        return .{
            .ptr = self,
            .vtable = &.{
                .persist_ready = persistReady,
                .compact_snapshot = compactSnapshot,
                .compact_snapshot_artifact = compactSnapshotArtifact,
                .persist_ready_diagnostics = persistReadyWithDiagnostics,
                .begin_ready = beginReady,
                .begin_maintenance = beginMaintenance,
                .begin_compact_snapshot = beginCompactSnapshot,
            },
        };
    }

    pub fn setConfState(self: *WalReplicaState, conf_state: raft_engine.core.ConfState) !void {
        if (self.return_guard) |*guard| {
            if (!guard.roster.matches(guard.roster.group, conf_state)) return error.ConflictingHandoff;
        }
        if (self.append_in_progress) return error.ReplicaPersistenceBusy;
        try self.store.setConfState(conf_state);
        self.stats.conf_state_updates += 1;
        try self.persistConfStateDelta();
    }

    pub fn seedConfStateIfEmpty(self: *WalReplicaState, peers: []const raft_engine.core.types.NodeId) !void {
        return self.seedMembershipIfEmpty(peers, &.{});
    }

    pub fn seedMembershipIfEmpty(self: *WalReplicaState, peers: []const raft_engine.core.types.NodeId, learners: []const raft_engine.core.types.NodeId) !void {
        if (peers.len == 0) return;
        var initial_state = try self.store.storage().initialState(self.alloc);
        defer initial_state.deinit(self.alloc);
        if (initial_state.conf_state.voters.len > 0 or
            initial_state.conf_state.voters_outgoing.len > 0 or
            initial_state.conf_state.learners.len > 0 or
            initial_state.conf_state.learners_next.len > 0 or
            initial_state.conf_state.auto_leave)
        {
            return;
        }
        const conf_state = raft_engine.core.ConfState{
            .voters = @constCast(peers),
            .learners = @constCast(learners),
        };
        try self.setConfState(conf_state);
    }

    pub fn appliedIndex(self: *const WalReplicaState) raft_engine.core.types.Index {
        return self.applied_index;
    }

    /// Snapshot persistence is deliberately not state-machine completion.
    /// Only a WAL without a committed, appended or applied history can borrow
    /// bootstrap authority from the current enrolled donor.
    pub fn emptyForManagedBootstrap(self: *WalReplicaState) bool {
        return self.managed_wal and self.snapshot_keyring != null and !self.append_in_progress and
            self.durable_last_index == 0 and self.durable_hard_state.commit_index == 0 and
            self.durable_snapshot.index == 0 and self.durable_snapshot_receipt == null and
            self.prepared_snapshot_receipt == null and self.applied_index == 0 and
            self.completed_applied_index == 0 and self.durable_applied_index == 0 and
            self.durable_completed_applied_index == 0 and (self.storage().lastIndex() catch return false) == 0;
    }

    /// Seed the WAL of a private cohort recovery generation after the
    /// installer has staged the authenticated primary and apply projection.
    /// The caller discards the generation on error. This path does not
    /// replace or trim a live WAL.
    pub fn seedCohortCheckpoint(self: *WalReplicaState, metadata: raft_engine.core.types.SnapshotMetadata, current: raft_engine.core.types.HardState, artifact: anytype) !void {
        if (!self.cfg.managed_row_log or !self.emptyForManagedBootstrap() or metadata.index == 0 or metadata.term == 0 or
            current.commit_index > metadata.index or metadata.conf_state.voters.len == 0 or
            metadata.conf_state.voters_outgoing.len != 0 or metadata.conf_state.learners.len != 0 or
            metadata.conf_state.learners_next.len != 0 or metadata.conf_state.auto_leave or
            artifact.len() == 0 or artifact.applicationManifest().len == 0) return error.InvalidReplicaState;
        self.prepared_snapshot_receipt = try self.snapshotDirectory().publish(self.alloc, snapshotIdentity(metadata), artifact);
        try self.store.applySnapshot(.{ .metadata = metadata, .data = &.{} });
        self.store.setHardState(.{
            .current_term = @max(current.current_term, metadata.term),
            .voted_for = if (current.current_term >= metadata.term) current.voted_for else null,
            .commit_index = metadata.index,
        });
        self.applied_index = metadata.index;
        self.completed_applied_index = metadata.index;
        try self.persistCheckpoint();
        try self.wal.sync(true);
    }

    pub fn resumeManagedBootstrap(self: *WalReplicaState, pin: BootstrapPin) !bool {
        if (self.directory_admission != null) return error.ManagedSnapshotPeerRejected;
        self.bootstrap_proof_mutex.lockUncancelable(self.io_impl.io());
        defer self.bootstrap_proof_mutex.unlock(self.io_impl.io());
        if (self.emptyForManagedBootstrap()) {
            self.requested_bootstrap = pin;
            return false;
        }
        const verified = self.verified_bootstrap orelse return error.ManagedSnapshotPeerRejected;
        if (!std.meta.eql(pin, verified)) return error.ManagedSnapshotPeerRejected;
        return true;
    }

    fn matchesRequestedBootstrap(self: *WalReplicaState, snapshot: raft_engine.core.types.Snapshot) ?BootstrapPin {
        if (!self.managed_wal) return null;
        const pin = requested: {
            self.bootstrap_proof_mutex.lockUncancelable(self.io_impl.io());
            defer self.bootstrap_proof_mutex.unlock(self.io_impl.io());
            break :requested self.requested_bootstrap orelse return null;
        };
        const peer = @import("../transport/managed_snapshot_peer.zig");
        if (snapshot.metadata.term > pin.term or !peer.protected(snapshot.data)) return null;
        var hash: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(snapshot.data, &hash, .{});
        const cut = peer.checkpointManifest(self.alloc, pin.group, pin.from, snapshot.metadata, snapshot.data.len, hash) catch return null;
        return if (std.mem.eql(u8, &pin.generation, &cut.id)) pin else null;
    }

    fn confirmBootstrap(self: *WalReplicaState, pin: BootstrapPin, index: u64) void {
        self.bootstrap_proof_mutex.lockUncancelable(self.io_impl.io());
        defer self.bootstrap_proof_mutex.unlock(self.io_impl.io());
        if (self.requested_bootstrap == null or !std.meta.eql(self.requested_bootstrap.?, pin)) return;
        if (self.durable_hard_state.current_term < pin.term or self.durable_hard_state.commit_index < index) return;
        self.verified_bootstrap = pin;
        self.requested_bootstrap = null;
    }

    pub fn completedAppliedIndex(self: *const WalReplicaState) u64 {
        return self.completed_applied_index;
    }

    pub fn durableCompletedAppliedIndex(self: *const WalReplicaState) u64 {
        return self.durable_completed_applied_index;
    }

    /// Certify an applied prefix for a control operation that cannot wait
    /// for the next batched watermark. A commit-only Ready can leave the
    /// durable HardState's commit cursor behind the applied watermark.
    pub fn ensureDurablyAppliedThrough(self: *WalReplicaState, term: u64, index: u64) !bool {
        if (term == 0 or index == 0 or self.durable_hard_state.current_term != term or self.durable_last_index < index)
            return false;
        if (self.durable_completed_applied_index >= index) return true;
        if (self.append_in_progress or self.completed_applied_index < index or self.applied_index > self.durable_last_index)
            return false;
        try self.persistAppliedWatermark();
        return true;
    }

    /// The Raft owner is quiescent. Its durable applied watermark proves
    /// the commit cursor on WAL replay, including a commit-only Ready.
    pub fn certifyManagedRotationCut(self: *WalReplicaState, expected: raft_engine.core.types.HardState) !void {
        const index = expected.commit_index;
        const durable = self.durable_hard_state;
        if (!self.cfg.managed_row_log or self.append_in_progress or
            !self.store.hard_state.eql(expected) or durable.current_term != expected.current_term or
            durable.voted_for != expected.voted_for or durable.commit_index > index or
            self.applied_index != index or self.completed_applied_index != index or self.durable_last_index != index or
            try self.store.storage().lastIndex() != index) return error.InvalidManagedApplyIdentity;
        if (!try self.ensureDurablyAppliedThrough(expected.current_term, index)) return error.InvalidManagedApplyIdentity;
        try self.wal.sync(true);
    }

    pub fn statsSnapshot(self: *const WalReplicaState) WalReplicaStateStats {
        var stats = self.stats;
        stats.replay_debt_records = self.delta_records_since_checkpoint;
        stats.replay_debt_bytes = self.delta_bytes_since_checkpoint;
        stats.last_compacted_index = self.last_compacted_index;
        return stats;
    }

    pub fn flushForShutdown(self: *WalReplicaState) !void {
        if (self.append_in_progress) return error.ReplicaPersistenceBusy;
        if (self.asynchronous_failure) |err| return err;
        if ((self.delta_records_since_checkpoint > 0 or self.delta_bytes_since_checkpoint > 0) and self.routineFoldFits()) {
            try self.persistCheckpoint();
            self.delta_records_since_checkpoint = 0;
            self.delta_bytes_since_checkpoint = 0;
        }
        if (self.reclaim_through != 0) {
            try self.wal.truncate(self.reclaim_through);
            self.reclaim_through = 0;
        }
        try self.persistAppliedWatermark();
        try self.wal.sync(true);
    }

    pub fn setAppliedIndex(self: *WalReplicaState, index: raft_engine.core.types.Index) !void {
        if (index <= self.completed_applied_index) return;
        const previous_completed = self.completed_applied_index;
        errdefer self.completed_applied_index = previous_completed;
        self.completed_applied_index = index;
        self.applied_index = @max(self.applied_index, index);
        self.stats.applied_index_updates += 1;
        // The next host pass admits deferred maintenance even when no new
        // Ready exists. Application never competes with the WAL worker.
        if (!self.async_enabled) {
            if (self.shouldPersistAppliedWatermark(index)) try self.persistAppliedWatermark();
            if (!self.append_in_progress) try self.persistCheckpointIfNeeded();
        }
        if (self.store.conf_state.voters_outgoing.len != 0) self.observeJoint();
    }

    fn persistReady(ptr: *anyopaque, group_id: u64, ready: raft_engine.core.Ready) !void {
        const self: *WalReplicaState = @ptrCast(@alignCast(ptr));
        try self.persistReadyInternal(group_id, ready, null);
    }

    fn persistReadyWithDiagnostics(
        ptr: *anyopaque,
        group_id: u64,
        ready: raft_engine.core.Ready,
        diagnostics: *storage_iface.ReadyPersistenceDiagnostics,
    ) !void {
        const self: *WalReplicaState = @ptrCast(@alignCast(ptr));
        try self.persistReadyInternal(group_id, ready, diagnostics);
    }

    const AppendTask = struct {
        const trace = @hasDecl(@import("root"), "statement_terminal_trace") and @import("root").statement_terminal_trace;
        group_id: u64,
        wal_phases: if (trace) storage_iface.ReadyPersistenceDiagnostics else void = if (trace) .{} else {},
        owner: *WalReplicaState,
        encoded: []u8,
        has_conf_state: bool = false,
        checkpoint: bool = false,
        trigger: Trigger = .snapshot,
        retained_bytes: usize = 0,
        through: u64 = 0,
        snapshot: ?raft_engine.core.types.Snapshot = null,
        compact_index: ?u64 = null,
        artifact: ?storage_iface.SnapshotArtifact = null,
        borrowed_snapshot: bool = false,
        cleanup: ?SnapshotIdentity = null,
        watermark: bool = false,
        applied: u64 = 0,
        completed_applied: u64 = 0,
        future: ?std.Io.Future(void) = null,
        done: std.atomic.Value(bool) = .init(false),
        failure: ?anyerror = null,
        elapsed_ns: u64 = 0,
        snapshot_ns: u64 = 0,
        append_ns: u64 = 0,
        truncate_ns: u64 = 0,
        watermark_ns: u64 = 0,
        published: bool = false,
        payload_receipt: ?snapshot_payload_store.PayloadReceipt = null,
        matches_bootstrap: ?BootstrapPin = null,
        wake: ?storage_iface.PersistenceWake,

        fn run(task: *@This()) void {
            defer if (task.wake) |wake| wake.notify(wake.ptr);
            const started = nowNs();
            task.persist() catch |err| {
                task.failure = err;
            };
            task.elapsed_ns = elapsedSince(started);
            task.done.store(true, .release);
        }

        fn persist(task: *@This()) !void {
            const owner = task.owner;
            if (task.snapshot != null and task.payload_receipt == null) {
                const snapshot = task.snapshot.?;
                const started = nowNs();
                defer task.snapshot_ns = elapsedSince(started);
                if (task.artifact) |artifact| {
                    task.payload_receipt = try owner.publishPreparedArtifact(snapshotIdentity(snapshot.metadata), artifact);
                } else {
                    task.payload_receipt = try owner.publishReceivedSnapshot(snapshot);
                    task.matches_bootstrap = owner.matchesRequestedBootstrap(snapshot);
                }
            }
            if (task.encoded.len != 0) {
                const lsn = blk: {
                    const started = nowNs();
                    const before = if (trace) owner.wal.statsSnapshot() else {};
                    defer {
                        task.append_ns = elapsedSince(started);
                        if (trace) addWalStatsDelta(&task.wal_phases, before, owner.wal.statsSnapshot());
                    }
                    break :blk try owner.wal.append(task.encoded);
                };
                wal_mod.recordRaft(task.encoded.len, task.checkpoint);
                if (task.checkpoint) task.through = lsn - 1;
            } else if (task.through != 0) {
                const started = nowNs();
                defer task.truncate_ns = elapsedSince(started);
                try owner.wal.truncate(task.through);
            }
            if (task.watermark) {
                const started = nowNs();
                defer task.watermark_ns = elapsedSince(started);
                try owner.writeAppliedWatermark(task.applied, task.completed_applied);
            }
            if (task.cleanup) |previous| {
                snapshot_payload_store.delete(owner.alloc, owner.io_impl.io(), owner.layout.snapshot_dir, previous.index, previous.term);
            }
        }

        fn isComplete(ptr: *anyopaque) bool {
            const task: *@This() = @ptrCast(@alignCast(ptr));
            return task.done.load(.acquire);
        }

        fn complete(ptr: *anyopaque) !void {
            const task: *@This() = @ptrCast(@alignCast(ptr));
            if (!task.done.load(.acquire)) return error.PersistenceNotComplete;
            if (task.failure) |err| return err;
            if (task.published) return;
            const owner = task.owner;
            const previous_snapshot = snapshotIdentity(owner.store.snapshot_state.metadata);
            if (task.checkpoint) {
                if (task.compact_index) |index| {
                    try owner.store.compactToSnapshot(metadataOnlySnapshot(task.snapshot.?), index);
                    if (owner.managed_joint) |pin| {
                        if (pin.index <= task.snapshot.?.metadata.index) owner.replaceManagedJoint(null);
                    }
                    owner.last_compacted_index = index;
                    owner.stats.storage_compactions += 1;
                }
                // Do not decode an older applied cursor over application that
                // completed while this immutable checkpoint was being written.
                owner.recordFold(task.trigger, task.retained_bytes);
                owner.reclaim_through = task.through;
                owner.stats.checkpoint_persist_calls += 1;
                owner.checkpoint_encoded_bytes = task.encoded.len;
                owner.delta_records_since_checkpoint = 0;
                owner.delta_bytes_since_checkpoint = 0;
                owner.durable_applied_index = task.applied;
                owner.durable_completed_applied_index = task.completed_applied;
            } else if (task.encoded.len != 0) {
                try owner.decodeDeltaIntoStore(task.encoded);
                owner.stats.persist_ready_calls += 1;
                owner.stats.ready_persist_calls += 1;
                owner.deltaRecordsPersisted(task.encoded.len);
            }
            if (task.watermark) {
                if (owner.managed_wal) owner.deltaRecordsPersisted(applied_watermark_payload_len);
                owner.durable_applied_index = @max(owner.durable_applied_index, task.applied);
                owner.durable_completed_applied_index = @max(owner.durable_completed_applied_index, task.completed_applied);
                owner.stats.applied_index_persist_calls += 1;
                owner.stats.applied_watermark_bytes += applied_watermark_payload_len;
            }
            if (!task.checkpoint and task.through != 0) owner.reclaim_through = 0;
            if (task.cleanup != null) owner.cleanup_snapshot = null;
            if (task.snapshot) |snapshot| {
                const current = snapshotIdentity(snapshot.metadata);
                if (previous_snapshot.index != 0 and (previous_snapshot.index != current.index or previous_snapshot.term != current.term)) owner.cleanup_snapshot = previous_snapshot;
            }
            owner.durable_hard_state = owner.store.hard_state;
            owner.durable_last_index = try owner.store.storage().lastIndex();
            if (task.snapshot) |snapshot| {
                owner.durable_snapshot = snapshotIdentity(snapshot.metadata);
                owner.prepared_snapshot_receipt = task.payload_receipt;
                owner.durable_snapshot_receipt = task.payload_receipt;
                if (task.matches_bootstrap) |pin| owner.confirmBootstrap(pin, snapshot.metadata.index);
            }
            owner.stats.encoded_bytes += task.encoded.len;
            owner.stats.wal_append_ns += task.append_ns;
            owner.stats.wal_truncate_ns += task.truncate_ns;
            owner.stats.applied_watermark_persist_ns += task.watermark_ns;
            if (task.compact_index != null) {
                owner.stats.storage_compaction_ns += task.snapshot_ns;
                owner.stats.max_storage_compaction_ns = @max(owner.stats.max_storage_compaction_ns, task.snapshot_ns);
            }
            owner.stats.persist_ns += task.elapsed_ns;
            if (task.elapsed_ns >= 500 * std.time.ns_per_ms) {
                std.log.warn("raft persistence slow async=true checkpoint={} snapshot={} elapsed_ms={d} snapshot_ms={d} append_ms={d} truncate_ms={d} watermark_ms={d} encoded_bytes={d} group_id={d} durable_index={d}", .{
                    task.checkpoint, task.snapshot != null, task.elapsed_ns / std.time.ns_per_ms, task.snapshot_ns / std.time.ns_per_ms, task.append_ns / std.time.ns_per_ms, task.truncate_ns / std.time.ns_per_ms, task.watermark_ns / std.time.ns_per_ms, task.encoded.len, task.group_id, owner.durable_last_index,
                });
                if (trace) {
                    const diag = &task.wal_phases;
                    std.log.warn("raft append phases group_id={d} durable_index={d} wait_us={d} coalesce_us={d} open_us={d} put_us={d} commit_us={d} commits={d}", .{
                        task.group_id, owner.durable_last_index, diag.wal_wait_elapsed_ns / std.time.ns_per_us, diag.wal_coalesce_elapsed_ns / std.time.ns_per_us, diag.wal_txn_open_elapsed_ns / std.time.ns_per_us, diag.wal_put_elapsed_ns / std.time.ns_per_us, diag.wal_commit_elapsed_ns / std.time.ns_per_us, diag.wal_physical_commits,
                    });
                }
            }
            if (task.has_conf_state) {
                owner.stats.conf_state_updates += 1;
                owner.stats.conf_state_persist_calls += 1;
            }
            task.published = true;
            owner.append_in_progress = false;
        }

        fn start(task: *@This()) !storage_iface.PendingReadyPersistence {
            task.future = try task.owner.io_impl.io().concurrent(run, .{task});
            task.owner.append_in_progress = true;
            return .{ .ptr = task, .durable_term = task.owner.durable_hard_state.current_term, .durable_vote = task.owner.durable_hard_state.voted_for, .durable_index = task.owner.durable_last_index, .owned_bytes = task.encoded.len +| @sizeOf(AppendTask), .vtable = &.{ .is_complete = isComplete, .complete = complete, .deinit = AppendTask.deinit } };
        }

        pub fn deinit(ptr: *anyopaque) void {
            const task: *@This() = @ptrCast(@alignCast(ptr));
            const owner = task.owner;
            if (task.future) |*future| future.await(owner.io_impl.io());
            if (task.future != null) {
                complete(task) catch |err| {
                    owner.asynchronous_failure = err;
                };
                owner.append_in_progress = false;
            }
            if (!task.borrowed_snapshot) if (task.snapshot) |*snapshot| snapshot.deinit(owner.alloc);
            owner.alloc.free(task.encoded);
            owner.alloc.destroy(task);
        }
    };

    fn beginReady(ptr: *anyopaque, group_id: u64, ready: raft_engine.core.Ready, wake: ?storage_iface.PersistenceWake) !?storage_iface.PendingReadyPersistence {
        const self: *WalReplicaState = @ptrCast(@alignCast(ptr));
        if (self.return_guard) |*guard| try guard.roster.requireReady(group_id, ready);
        if (self.cfg.managed_row_log and ready.snapshot != null) return error.ManagedApplySnapshotProtectionRequired;
        self.async_enabled = true;
        if (self.asynchronous_failure) |err| return err;
        if (self.append_in_progress) return error.ReplicaPersistenceBusy;
        if (ready.snapshot == null and ready.entries.len == 0 and ready.conf_state == null) {
            const hard_state = ready.hard_state orelse return null;
            if (hard_state.current_term == self.durable_hard_state.current_term and hard_state.voted_for == self.durable_hard_state.voted_for) return null;
        }
        const task = try self.alloc.create(AppendTask);
        task.* = .{ .group_id = group_id, .owner = self, .encoded = &.{}, .has_conf_state = ready.conf_state != null, .cleanup = self.cleanup_snapshot, .wake = wake };
        errdefer AppendTask.deinit(task);
        task.encoded = try self.encodeReadyDelta(ready);
        if (ready.snapshot) |snapshot| task.snapshot = try snapshot.clone(self.alloc);
        return try task.start();
    }

    fn beginMaintenance(ptr: *anyopaque, group_id: u64, admission: *storage_iface.PersistenceAdmission, wake: ?storage_iface.PersistenceWake) !?storage_iface.PendingReadyPersistence {
        const self: *WalReplicaState = @ptrCast(@alignCast(ptr));
        self.async_enabled = true;
        if (self.asynchronous_failure) |err| return err;
        if (self.append_in_progress) return error.ReplicaPersistenceBusy;
        const trigger = self.checkpointTrigger();
        const checkpoint = trigger != null;
        const watermark = !(self.managed_wal and checkpoint) and self.shouldPersistAppliedWatermark(self.completed_applied_index);
        if (!checkpoint and !watermark and self.cleanup_snapshot == null and self.reclaim_through == 0) return null;
        const task = try self.alloc.create(AppendTask);
        task.* = .{ .group_id = group_id, .owner = self, .encoded = &.{}, .checkpoint = checkpoint, .watermark = watermark, .applied = self.applied_index, .completed_applied = self.completed_applied_index, .cleanup = self.cleanup_snapshot, .wake = wake };
        errdefer AppendTask.deinit(task);
        if (trigger) |cause| {
            if (try self.encodeCheckpoint(null, null, admission)) |image| {
                task.trigger = cause;
                task.encoded = image.bytes;
                task.retained_bytes = image.retained_bytes;
                return try task.start();
            }
            // Keep the measured size on transient queue pressure so the host
            // defers this group for another round even when it has no Ready.
            // Only a prefix exceeding the single-task ceiling can be skipped,
            // and only until the replay suffix itself exhausts admission.
            const ceiling = admission.max_single_bytes orelse admission.max_bytes;
            if (admission.observed_bytes <= ceiling or self.delta_bytes_since_checkpoint >= admission.max_bytes) {
                AppendTask.deinit(task);
                return null;
            }
            task.checkpoint = false;
            admission.observed_bytes = 0;
        }
        if ((!watermark and self.cleanup_snapshot == null and self.reclaim_through == 0) or !admission.admits(@sizeOf(AppendTask))) {
            AppendTask.deinit(task);
            return null;
        }
        task.through = self.reclaim_through;
        return try task.start();
    }

    fn beginCompactSnapshot(ptr: *anyopaque, group_id: u64, metadata: raft_engine.core.types.SnapshotMetadata, payload: storage_iface.SnapshotMaterialization, compact_index: u64, admission: *storage_iface.PersistenceAdmission, wake: ?storage_iface.PersistenceWake) !?storage_iface.PendingReadyPersistence {
        const self: *WalReplicaState = @ptrCast(@alignCast(ptr));
        try self.requireReturnSnapshot(group_id, metadata);
        if (self.cfg.managed_row_log) return error.ManagedApplySnapshotProtectionRequired;
        if (!self.async_enabled) return null;
        if (self.asynchronous_failure) |err| return err;
        if (self.append_in_progress) return error.ReplicaPersistenceBusy;
        if (metadata.index < self.store.snapshot_state.metadata.index) return error.SnapshotOutOfDate;
        if (compact_index > metadata.index or compact_index < self.store.compactedIndex()) return error.InvalidCompactionBoundary;
        if (try self.store.storage().term(metadata.index) != metadata.term) return error.SnapshotTermMismatch;
        const task = try self.alloc.create(AppendTask);
        task.* = .{ .group_id = group_id, .owner = self, .encoded = &.{}, .checkpoint = true, .borrowed_snapshot = true, .compact_index = compact_index, .snapshot = .{ .metadata = metadata, .data = switch (payload) {
            .bytes => |bytes| bytes,
            .artifact => &.{},
        } }, .artifact = switch (payload) {
            .artifact => |artifact| artifact,
            .bytes => null,
        }, .applied = self.applied_index, .completed_applied = self.completed_applied_index, .cleanup = self.cleanup_snapshot, .wake = wake };
        errdefer AppendTask.deinit(task);
        const image = try self.encodeCheckpoint(metadata, compact_index, admission) orelse {
            AppendTask.deinit(task);
            return null;
        };
        task.encoded = image.bytes;
        task.retained_bytes = image.retained_bytes;
        return try task.start();
    }

    /// Commit a paired artifact already sealed and streamed to the local WAL
    /// snapshot directory. The cohort owner must verify the manifest and its
    /// rollout authority before calling, and adopt the new decoder base before
    /// resuming apply. Regular snapshot writers cannot use this path.
    pub fn beginCohortCompaction(self: *WalReplicaState, group_id: u64, metadata: raft_engine.core.types.SnapshotMetadata, receipt: snapshot_payload_store.PayloadReceipt, admission: *storage_iface.PersistenceAdmission, wake: ?storage_iface.PersistenceWake) !?storage_iface.PendingReadyPersistence {
        if (!self.cfg.managed_row_log or !self.managed_wal) return error.ManagedApplySnapshotProtectionRequired;
        if (self.asynchronous_failure) |err| return err;
        if (self.append_in_progress) return error.ReplicaPersistenceBusy;
        const conf = metadata.conf_state;
        if (metadata.index <= self.store.compactedIndex() or metadata.index <= self.durable_snapshot.index or
            metadata.index > self.durable_completed_applied_index or metadata.index > self.store.hard_state.commit_index or
            metadata.term == 0 or try self.store.storage().term(metadata.index) != metadata.term or
            conf.voters.len == 0 or conf.voters_outgoing.len != 0 or conf.learners.len != 0 or conf.learners_next.len != 0 or
            conf.auto_leave or !conf.eql(self.store.conf_state) or
            !std.meta.eql(receipt.identity, snapshotIdentity(metadata)) or receipt.payload_len == 0 or receipt.manifest_len == 0)
            return error.InvalidCompactionBoundary;
        const keys = self.snapshot_keyring orelse return error.ManagedApplySnapshotProtectionRequired;
        const sealed = try snapshot_payload_store.readBoundApplicationManifest(self.alloc, self.io_impl.io(), self.layout.snapshot_dir, receipt, keys);
        defer self.alloc.free(sealed);
        var digest: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(sealed, &digest, .{});
        if (sealed.len != receipt.manifest_len or !std.crypto.timing_safe.eql([32]u8, digest, receipt.manifest_digest))
            return error.SnapshotPayloadIdentityConflict;
        const task = try self.alloc.create(AppendTask);
        task.* = .{
            .group_id = group_id,
            .owner = self,
            .encoded = &.{},
            .checkpoint = true,
            .compact_index = metadata.index,
            .payload_receipt = receipt,
            .applied = self.applied_index,
            .completed_applied = self.completed_applied_index,
            .cleanup = self.cleanup_snapshot,
            .wake = wake,
        };
        errdefer AppendTask.deinit(task);
        task.snapshot = try (raft_engine.core.types.Snapshot{ .metadata = metadata, .data = &.{} }).clone(self.alloc);
        const image = try self.encodeCheckpoint(metadata, metadata.index, admission) orelse {
            AppendTask.deinit(task);
            return null;
        };
        task.encoded = image.bytes;
        task.retained_bytes = image.retained_bytes;
        return try task.start();
    }

    fn compactSnapshot(ptr: *anyopaque, group_id: u64, snapshot: raft_engine.core.types.Snapshot, compact_index: u64) !void {
        const self: *WalReplicaState = @ptrCast(@alignCast(ptr));
        try self.requireReturnSnapshot(group_id, snapshot.metadata);
        if (self.cfg.managed_row_log) return error.ManagedApplySnapshotProtectionRequired;
        if (self.append_in_progress) return error.ReplicaPersistenceBusy;
        const started_ns = nowNs();
        const previous = snapshotIdentity(self.store.snapshot_state.metadata);
        try self.publishSnapshotPayload(snapshot);
        try self.store.compactToSnapshot(metadataOnlySnapshot(snapshot), compact_index);
        self.last_compacted_index = compact_index;
        self.stats.storage_compactions += 1;
        const elapsed = elapsedSince(started_ns);
        self.stats.storage_compaction_ns += elapsed;
        self.stats.max_storage_compaction_ns = @max(self.stats.max_storage_compaction_ns, elapsed);
        try self.persistCheckpoint();
        self.deleteSupersededSnapshotPayload(previous, snapshotIdentity(snapshot.metadata));
        self.delta_records_since_checkpoint = 0;
        self.delta_bytes_since_checkpoint = 0;
    }

    fn compactSnapshotArtifact(
        ptr: *anyopaque,
        group_id: u64,
        metadata: raft_engine.core.types.SnapshotMetadata,
        artifact: storage_iface.SnapshotArtifact,
        compact_index: u64,
    ) !void {
        const self: *WalReplicaState = @ptrCast(@alignCast(ptr));
        try self.requireReturnSnapshot(group_id, metadata);
        if (self.cfg.managed_row_log) return error.ManagedApplySnapshotProtectionRequired;
        if (self.append_in_progress) return error.ReplicaPersistenceBusy;
        const previous = snapshotIdentity(self.store.snapshot_state.metadata);
        const started_ns = nowNs();
        self.prepared_snapshot_receipt = try self.publishPreparedArtifact(snapshotIdentity(metadata), artifact);
        try self.store.compactToSnapshot(.{ .metadata = metadata, .data = &.{} }, compact_index);
        self.last_compacted_index = compact_index;
        self.stats.storage_compactions += 1;
        const elapsed = elapsedSince(started_ns);
        self.stats.storage_compaction_ns += elapsed;
        self.stats.max_storage_compaction_ns = @max(self.stats.max_storage_compaction_ns, elapsed);
        try self.persistCheckpoint();
        self.deleteSupersededSnapshotPayload(previous, snapshotIdentity(metadata));
        self.delta_records_since_checkpoint = 0;
        self.delta_bytes_since_checkpoint = 0;
    }

    fn persistReadyInternal(
        self: *WalReplicaState,
        group_id: u64,
        ready: raft_engine.core.Ready,
        diagnostics: ?*storage_iface.ReadyPersistenceDiagnostics,
    ) !void {
        if (self.return_guard) |*guard| try guard.roster.requireReady(group_id, ready);
        if (self.cfg.managed_row_log and ready.snapshot != null) return error.ManagedApplySnapshotProtectionRequired;
        if (self.append_in_progress) return error.ReplicaPersistenceBusy;
        self.stats.persist_ready_calls += 1;
        // Commit is a quorum observation, not a new local durability promise.
        // Entries and term/vote must reach the WAL before Raft acknowledges
        // them; moving commit across those already durable entries needs no
        // second fsync. A later log record/checkpoint folds in the cursor, and
        // a durable applied watermark proves the minimum commit on recovery.
        // Configuration and snapshot changes always retain their own barrier.
        if (ready.hard_state) |hard_state| {
            const previous = self.store.hard_state;
            if (ready.entries.len == 0 and ready.snapshot == null and
                ready.conf_state == null and
                hard_state.current_term == self.durable_hard_state.current_term and
                hard_state.voted_for == self.durable_hard_state.voted_for and
                hard_state.commit_index >= previous.commit_index and
                hard_state.commit_index <= self.durable_last_index)
            {
                self.store.setHardState(hard_state);
                self.stats.commit_only_ready_calls += 1;
                if (diagnostics) |diag| diag.skipped_no_durable_state = true;
                return;
            }
        }
        var previous_snapshot: ?SnapshotIdentity = null;

        const storage_apply_started_ns = if (diagnostics != null) nowNs() else 0;
        if (ready.snapshot) |snapshot| {
            previous_snapshot = snapshotIdentity(self.store.snapshot_state.metadata);
            try self.publishSnapshotPayload(snapshot);
            try self.store.applySnapshot(metadataOnlySnapshot(snapshot));
            if (snapshot.metadata.index > self.applied_index) self.applied_index = snapshot.metadata.index;
        }
        if (ready.hard_state) |hard_state| self.store.setHardState(hard_state);
        if (ready.conf_state) |conf_state| {
            try self.store.setConfState(conf_state);
            self.stats.conf_state_updates += 1;
            self.stats.conf_state_persist_calls += 1;
        }
        if (ready.entries.len > 0) try self.store.append(ready.entries);
        if (diagnostics) |diag| diag.storage_apply_elapsed_ns += elapsedSince(storage_apply_started_ns);

        try self.persistReadyDelta(ready, diagnostics);
        self.durable_hard_state = self.store.hard_state;
        self.durable_last_index = try self.store.storage().lastIndex();
        if (previous_snapshot) |previous| {
            self.durable_snapshot = snapshotIdentity(ready.snapshot.?.metadata);
            self.durable_snapshot_receipt = self.prepared_snapshot_receipt;
            if (self.matchesRequestedBootstrap(ready.snapshot.?)) |pin| self.confirmBootstrap(pin, self.durable_snapshot.index);
            self.deleteSupersededSnapshotPayload(previous, snapshotIdentity(ready.snapshot.?.metadata));
        }
    }

    // Resolve seals and the last complete image before decoding legacy
    // payloads. A failed reclamation can leave several superseded images.
    // Both passes borrow one native entry or one bounded ABI scan page.
    const Replay = struct {
        guard: ?*const ReturnGuard,
        owner: *WalReplicaState,
        first: u64 = 0,
        start: u64 = 0,
        last: u64 = 0,
        receive: u64 = 0,
        migrate: bool = false,
        delta_ns: u64 = 0,

        fn locate(scan: *@This(), entry: wal_mod.WalEntry) !wal_mod.WAL.ScanAction {
            const first = scan.first == 0;
            if (first) {
                scan.first = entry.lsn;
                scan.start = entry.lsn;
            }
            scan.last = entry.lsn;
            if (scan.guard) |expected| {
                if (std.mem.startsWith(u8, entry.data, &expected.prefix)) {
                    const body = entry.data[@sizeOf(ReturnPrefix)..];
                    if (first and body.len == 0) {
                        scan.start = try std.math.add(u64, entry.lsn, 1);
                        return .@"continue";
                    }
                    if (try peekRecordMagic(body) != magic) return error.InvalidReplicaState;
                    scan.start = entry.lsn;
                    return .@"continue";
                } else if (first) return error.ConflictingHandoff;
            }
            if (std.mem.startsWith(u8, entry.data, handoff.Receipt.magic)) return error.RaftReplicaSealed;
            if ((peekRecordMagic(entry.data) catch 0) == magic) {
                if (scan.guard != null) return error.ConflictingHandoff;
                scan.start = entry.lsn;
            }
            return .@"continue";
        }

        fn apply(scan: *@This(), entry: wal_mod.WalEntry) !wal_mod.WAL.ScanAction {
            if (entry.lsn != scan.receive) return error.InvalidReplicaState;
            scan.receive +|= 1;
            const bytes = if (scan.guard) |expected|
                if (std.mem.startsWith(u8, entry.data, &expected.prefix)) entry.data[@sizeOf(ReturnPrefix)..] else entry.data
            else
                entry.data;
            var cursor: usize = @sizeOf(u32);
            const tag = try peekRecordMagic(bytes);
            // A pristine log can start with a delta at LSN 1. Any later
            // suffix must start with a complete image, even if the WAL
            // cursor skipped unreadable records before its first result.
            if (entry.lsn == scan.start and entry.lsn != 1 and tag != magic) return error.InvalidReplicaState;
            const v = try readInt(u32, bytes, &cursor);
            scan.migrate = scan.migrate or (tag == magic and v < version) or (tag == delta_magic and v < delta_version);
            const started = nowNs();
            try scan.owner.decodeWalRecord(bytes);
            if (tag == delta_magic) scan.delta_ns +|= elapsedSince(started);
            return .@"continue";
        }
    };

    fn load(self: *WalReplicaState) !void {
        var scan = Replay{ .owner = self, .guard = if (self.return_guard) |*bound| bound else null };
        try self.wal.iterateFromStreamingWithContext(1, &scan, Replay.locate);
        if (scan.last != self.wal.lastLsn()) return error.InvalidReplicaState;
        if (scan.first == 0) {
            if (self.return_guard != null) return error.IncompleteHandoff;
            return;
        }
        scan.receive = scan.start;
        if (scan.start <= scan.last) {
            try self.wal.iterateFromStreamingWithContext(scan.start, &scan, Replay.apply);
            if (self.return_guard) |guard| {
                // A retained configuration proposal could commit under a
                // later leader. Check the entire suffix before any migration.
                try guard.roster.requireReady(guard.roster.group, .{
                    .conf_state = self.store.conf_state,
                    .snapshot = self.store.snapshot_state,
                    .entries = self.store.entries_state.items,
                });
            }
        }
        if (scan.receive != scan.last +| 1) return error.InvalidReplicaState;
        if (scan.start > scan.first and self.checkpoint_encoded_bytes != 0) self.reclaim_through = scan.start - 1;
        wal_mod.recordRaftEvent(.raft_replay_ns, scan.delta_ns);
        wal_mod.recordRaftEvent(.raft_replay_bytes, self.delta_bytes_since_checkpoint);
        const records = self.delta_records_since_checkpoint;
        if (records >= 16 and scan.delta_ns != 0 and self.cfg.checkpoint_replay_target_ns != 0 and self.cfg.checkpoint_replay_records_threshold != 0) {
            // Estimate a local decode budget from the recovered delta suffix.
            // A small sample or cold spike must not force a fold per write.
            self.timed_record_limit = @max(64, self.cfg.checkpoint_replay_target_ns *| records / scan.delta_ns);
        }
        const requires_migration = scan.migrate;
        if (!self.managed_wal) try self.loadAppliedWatermark();
        // Application completion and an installed snapshot each prove a
        // committed prefix even if the last commit-only Ready was not logged.
        // Reject an unbound/corrupt watermark instead of manufacturing log
        // entries or acknowledging a prefix that is absent from durable WAL.
        const proven_commit = @max(self.completed_applied_index, self.store.snapshot_state.metadata.index);
        if (self.applied_index > try self.store.storage().lastIndex()) return error.InvalidReplicaState;
        self.store.hard_state.commit_index = @max(self.store.hard_state.commit_index, proven_commit);
        self.durable_hard_state = self.store.hard_state;
        self.durable_last_index = try self.store.storage().lastIndex();
        self.durable_applied_index = self.applied_index;
        self.durable_completed_applied_index = self.completed_applied_index;
        try self.refreshLastCompactedIndex();
        if (requires_migration) {
            // Validate the sidecar before retiring any self-contained legacy
            // checkpoint. Inline v1/v2 payloads have already been published by
            // the decoders; v3 records must already have a durable sidecar.
            try self.validateDurableSnapshotPayload();
            try self.persistCheckpoint();
            self.delta_records_since_checkpoint = 0;
            self.delta_bytes_since_checkpoint = 0;
            try self.wal.sync(true);
        }
    }

    fn publishSnapshotPayload(self: *WalReplicaState, snapshot: raft_engine.core.types.Snapshot) !void {
        // Legacy inline replay can publish a sidecar before the final scan.
        if (self.return_guard) |*guard| try self.requireReturnSnapshot(guard.roster.group, snapshot.metadata);
        self.prepared_snapshot_receipt = try self.publishReceivedSnapshot(snapshot);
    }

    /// Run on the persistence owner before appending a Ready that would
    /// make this snapshot recoverable. Local compaction publishes an
    /// artifact directly and never synthesizes a receipt from this frame.
    fn publishReceivedSnapshot(self: *WalReplicaState, snapshot: raft_engine.core.types.Snapshot) !snapshot_payload_store.PayloadReceipt {
        const wire = @import("../../replication/return_image.zig").Transfer;
        const id = snapshotIdentity(snapshot.metadata);
        if (self.needsWitness()) {
            const image = try wire.decode(snapshot.data);
            try self.cfg.requireDirectoryCapacity(image.len(), image.manifest.len);
            var input = std.Io.Reader.fixed(image.bytes);
            try (CheckpointVerifier{ .owner = self }).verifyDirectoryCheckpoint(id, image.len(), image.manifest, &input);
            if (input.bufferedLen() != 0) return error.SnapshotPayloadSizeMismatch;
            return self.snapshotDirectory().publish(self.alloc, id, image);
        }
        if (wire.framed(snapshot.data)) return error.UnsupportedRaftReturnHost;
        return self.snapshotDirectory().publishBytes(self.alloc, id, snapshot.data);
    }

    fn needsWitness(self: *const WalReplicaState) bool {
        return self.directory_admission != null or (self.return_guard != null and self.return_guard.?.transfer != null);
    }

    /// Received frames and local compactions bind the same group, generation
    /// and application witness. Returned groups also bind the approved history.
    const CheckpointVerifier = struct {
        owner: *const WalReplicaState,

        pub fn verifyDirectoryCheckpoint(self: @This(), id: SnapshotIdentity, len: u64, manifest: []const u8, input: *std.Io.Reader) !void {
            if (self.owner.return_guard) |*guard| {
                const binding = guard.transfer orelse return error.ConflictingHandoff;
                if (id.index <= binding.cut) return error.InvalidSnapshot;
                const admission = self.owner.return_admission orelse return error.UnsupportedRaftReturnHost;
                try admission.application.verifyReturnCheckpoint(guard.roster.group, binding.cut, admission.plan, id.index, id.term, len, manifest, input, binding.receipts);
            } else {
                const admission = self.owner.directory_admission orelse return error.ManagedApplySnapshotProtectionRequired;
                try admission.verifyDirectoryCheckpoint(id, len, manifest, input);
            }
        }
    };

    /// The manifest header only selects the format. Authenticate it against
    /// the staged bytes before advancing the WAL or retiring the previous cut.
    fn publishPreparedArtifact(self: *WalReplicaState, id: SnapshotIdentity, artifact: storage_iface.SnapshotArtifact) !snapshot_payload_store.PayloadReceipt {
        if (self.needsWitness()) {
            const manifest = artifact.applicationManifest();
            if (@import("../../replication/native_snapshot_delegate.zig").Image.nativeForManifest(manifest) != .protected_native)
                return error.ManagedApplySnapshotProtectionRequired;
            try self.cfg.requireDirectoryCapacity(artifact.len(), manifest.len);
            return self.snapshotDirectory().publishVerified(self.alloc, id, artifact, CheckpointVerifier{ .owner = self });
        }
        return self.snapshotDirectory().publish(self.alloc, id, artifact);
    }

    fn deleteSupersededSnapshotPayload(
        self: *WalReplicaState,
        previous: SnapshotIdentity,
        current: SnapshotIdentity,
    ) void {
        if (previous.index == 0 or (previous.index == current.index and previous.term == current.term)) return;
        snapshot_payload_store.delete(self.alloc, self.io_impl.io(), self.layout.snapshot_dir, previous.index, previous.term);
    }

    fn cleanupOrphanSnapshotPayloads(self: *WalReplicaState) void {
        const current = snapshotIdentity(self.store.snapshot_state.metadata);
        snapshot_payload_store.cleanupOrphans(
            self.alloc,
            self.io_impl.io(),
            self.layout.snapshot_dir,
            current.index,
            current.term,
        ) catch |err| std.log.warn("raft snapshot payload startup cleanup failed path={s} error={s}", .{
            self.layout.snapshot_dir,
            @errorName(err),
        });
    }

    fn validateDurableSnapshotPayload(self: *WalReplicaState) !void {
        const snapshot = self.store.snapshot_state;
        if (snapshot.metadata.index == 0) {
            if (snapshot.data.len != 0) return error.InvalidReplicaState;
            return;
        }
        if (snapshot.data.len != 0) return error.InvalidReplicaState;
        if (self.directory_admission) |admission| {
            self.prepared_snapshot_receipt = try self.snapshotDirectory().verifyPublishedTransfer(self.alloc, snapshotIdentity(snapshot.metadata), null, admission);
            return;
        }
        var digest: snapshot_payload_store.ManagedPayloadDigest = .{};
        self.prepared_snapshot_receipt = try self.snapshotDirectory().verify(self.alloc, snapshotIdentity(snapshot.metadata), if (self.requested_bootstrap != null) &digest else null);
        if (self.requested_bootstrap) |pin| {
            const h = self.store.hard_state;
            if (!digest.is_portable or h.commit_index < snapshot.metadata.index or h.current_term < pin.term or snapshot.metadata.term > pin.term)
                return error.ManagedSnapshotPeerRejected;
            const cut = try @import("../transport/managed_snapshot_peer.zig").checkpointManifest(self.alloc, pin.group, pin.from, snapshot.metadata, self.prepared_snapshot_receipt.?.payload_len, digest.hasher.finalResult());
            if (!std.mem.eql(u8, &pin.generation, &cut.id)) return error.ManagedSnapshotPeerRejected;
            self.verified_bootstrap = pin;
            self.requested_bootstrap = null;
        }
    }

    fn storageInitialState(ptr: *anyopaque, alloc: std.mem.Allocator) !raft_engine.core.Storage.InitialState {
        const self: *WalReplicaState = @ptrCast(@alignCast(ptr));
        return try self.store.storage().initialState(alloc);
    }

    fn storageEntries(ptr: *anyopaque, alloc: std.mem.Allocator, low: u64, high: u64, max_bytes: usize) ![]raft_engine.core.Entry {
        const self: *WalReplicaState = @ptrCast(@alignCast(ptr));
        return try self.store.storage().entries(alloc, low, high, max_bytes);
    }

    fn storageTerm(ptr: *anyopaque, index: u64) !u64 {
        const self: *WalReplicaState = @ptrCast(@alignCast(ptr));
        return try self.store.storage().term(index);
    }

    fn storageFirstIndex(ptr: *anyopaque) !u64 {
        const self: *WalReplicaState = @ptrCast(@alignCast(ptr));
        return try self.store.storage().firstIndex();
    }

    fn storageLastIndex(ptr: *anyopaque) !u64 {
        const self: *WalReplicaState = @ptrCast(@alignCast(ptr));
        return try self.store.storage().lastIndex();
    }

    fn requireManagedBoundary(self: *const WalReplicaState, snapshot: raft_engine.core.types.Snapshot) !void {
        const receipt = self.durable_snapshot_receipt orelse return error.SnapshotNotPublished;
        if (!std.meta.eql(receipt.identity, snapshotIdentity(snapshot.metadata)) or receipt.manifest_len == 0 or snapshot.data.len != 0)
            return error.ManagedApplySnapshotProtectionRequired;
    }

    fn storageSnapshotMetadata(ptr: *anyopaque, alloc: std.mem.Allocator) !raft_engine.core.types.SnapshotMetadata {
        const self: *WalReplicaState = @ptrCast(@alignCast(ptr));
        if (self.append_in_progress) return error.ReplicaPersistenceBusy;
        const snapshot = self.store.snapshot_state;
        // Recovery validates the entire file before publishing its receipt.
        // A later, uncommitted cut must never borrow the preceding receipt.
        if (snapshot.metadata.index != 0) {
            if (self.cfg.managed_row_log) {
                try self.requireManagedBoundary(snapshot);
            } else {
                const receipt = try self.publishedSnapshotReceipt(snapshotIdentity(snapshot.metadata));
                if (self.needsWitness() and (receipt.manifest_len == 0 or receipt.payload_len == 0)) return error.InvalidSnapshot;
            }
        }
        if (snapshot.data.len != 0) return error.InvalidReplicaState;
        return snapshot.metadata.clone(alloc);
    }

    fn storageSnapshot(ptr: *anyopaque, alloc: std.mem.Allocator) !raft_engine.core.types.Snapshot {
        const self: *WalReplicaState = @ptrCast(@alignCast(ptr));
        // An asynchronous Ready owns publication until its completion is
        // observed. Defer the read before cloning either the metadata or
        // the payload. Never substitute an older receipt for this cut.
        if (self.append_in_progress) return error.SnapshotTemporarilyUnavailable;
        var snapshot = try self.store.storage().snapshot(alloc);
        errdefer snapshot.deinit(alloc);
        if (self.cfg.managed_row_log and snapshot.metadata.index != 0) {
            // Raft needs only the authenticated boundary. The cohort sender
            // publishes the paired checkpoint through its bounded artifact
            // path, so startup and retries never allocate the transfer body.
            try self.requireManagedBoundary(snapshot);
            return snapshot;
        }
        if (snapshot.data.len == 0 and snapshot.metadata.index != 0) {
            if (self.needsWitness()) {
                const id = snapshotIdentity(snapshot.metadata);
                const receipt = try self.publishedSnapshotReceipt(id);
                snapshot.data = try self.snapshotDirectory().readDirectoryTransfer(alloc, receipt);
                return snapshot;
            }
            snapshot.data = try self.snapshotDirectory().read(alloc, snapshotIdentity(snapshot.metadata));
        }
        return snapshot;
    }

    fn persist(self: *WalReplicaState, reason: PersistReason) !void {
        const started_ns = nowNs();
        switch (reason) {
            .ready => self.stats.ready_persist_calls += 1,
            .applied_index => self.stats.applied_index_persist_calls += 1,
            .conf_state => self.stats.conf_state_persist_calls += 1,
            .checkpoint => self.stats.checkpoint_persist_calls += 1,
        }

        const encode_started_ns = nowNs();
        const image = (try self.encodeCheckpoint(null, null, null)).?;
        const encoded = image.bytes;
        self.stats.encode_ns += elapsedSince(encode_started_ns);
        defer self.alloc.free(encoded);
        self.stats.encoded_bytes += encoded.len;

        const append_started_ns = nowNs();
        const lsn = try self.wal.append(encoded);
        wal_mod.recordRaft(encoded.len, reason == .checkpoint);
        self.stats.wal_append_ns += elapsedSince(append_started_ns);
        if (reason == .checkpoint) {
            self.recordFold(if (self.last_compacted_index > self.durable_snapshot.index) .snapshot else self.checkpointTrigger() orelse .flush, image.retained_bytes);
        }
        if (reason == .checkpoint and lsn > 1) {
            const truncate_started_ns = nowNs();
            try self.wal.truncate(lsn - 1);
            self.reclaim_through = 0;
            self.stats.wal_truncate_ns += elapsedSince(truncate_started_ns);
        }
        self.stats.persist_ns += elapsedSince(started_ns);
        if (reason == .checkpoint) self.checkpoint_encoded_bytes = encoded.len;
    }

    const Checkpoint = struct { bytes: []u8, retained_bytes: usize };

    fn encodeCheckpoint(
        self: *WalReplicaState,
        snapshot_override: ?raft_engine.core.types.SnapshotMetadata,
        compact_override: ?u64,
        admission: ?*storage_iface.PersistenceAdmission,
    ) !?Checkpoint {
        var buffer = std.ArrayListUnmanaged(u8).empty;
        errdefer buffer.deinit(self.alloc);

        if (self.return_guard) |guard| try buffer.appendSlice(self.alloc, &guard.prefix);
        try appendInt(u32, self.alloc, &buffer, magic);
        const boundary = @max(compact_override orelse self.store.compactedIndex(), if (snapshot_override) |snap| snap.index else self.store.snapshot_state.metadata.index);
        const pin: ?ManagedJoint = if (self.managed_joint) |saved| (if (saved.index > boundary) saved else null) else null;
        if (pin != null) try appendInt(u32, self.alloc, &buffer, managed_joint_checkpoint_version);
        try appendInt(u32, self.alloc, &buffer, self.row_decoder_floor.checkpointVersion());
        if (pin) |saved| try self.encodeManagedJoint(&buffer, saved);

        // The owner serializes mutation through encode. Borrow the small
        // header fields and membership lists until their bytes are copied.
        const hard_state = self.store.hard_state;
        try appendInt(u64, self.alloc, &buffer, hard_state.current_term);
        try appendBool(self.alloc, &buffer, hard_state.voted_for != null);
        if (hard_state.voted_for) |voted_for| try appendInt(u64, self.alloc, &buffer, voted_for);
        try appendInt(u64, self.alloc, &buffer, hard_state.commit_index);
        try appendInt(u64, self.alloc, &buffer, self.applied_index);
        try appendInt(u64, self.alloc, &buffer, self.completed_applied_index);
        try encodeConfState(self.alloc, &buffer, self.store.conf_state);

        // Snapshot data lives in the payload store, including on legacy replay.
        const snapshot = raft_engine.core.types.Snapshot{ .metadata = snapshot_override orelse self.store.snapshot_state.metadata, .data = &.{} };
        const has_snapshot = snapshot.metadata.index != 0 or snapshot.metadata.term != 0 or snapshot.metadata.conf_state.voters.len > 0;
        try appendBool(self.alloc, &buffer, has_snapshot);
        if (has_snapshot) try encodeSnapshot(self.alloc, &buffer, snapshot);
        try appendInt(u64, self.alloc, &buffer, compact_override orelse self.store.compactedIndex());
        try appendInt(u64, self.alloc, &buffer, if (compact_override) |index| try self.store.storage().term(index) else self.store.compactedTerm());

        const entries = self.store.entries_state.items;
        const offset = (compact_override orelse self.store.compactedIndex()) -| self.store.compactedIndex();
        if (offset > entries.len or entries.len - offset > std.math.maxInt(u32)) return error.InvalidReplicaState;
        const retained = entries[@intCast(offset)..];
        try appendInt(u32, self.alloc, &buffer, @intCast(retained.len));

        // Measure from the entry descriptors before reserving or copying any
        // payload. A deferred task reports the same size as an accepted one.
        var payload_bytes: usize = 0;
        for (retained) |entry| {
            if (entry.data.len > std.math.maxInt(u32)) return error.InvalidReplicaState;
            payload_bytes = try std.math.add(usize, payload_bytes, entry.data.len);
        }
        const headers = try std.math.mul(usize, retained.len, min_encoded_entry_len);
        const total = try std.math.add(usize, try std.math.add(usize, buffer.items.len, headers), payload_bytes);
        if (admission) |gate| {
            if (!gate.admits(total +| @sizeOf(AppendTask))) {
                buffer.deinit(self.alloc);
                return null;
            }
        }
        try buffer.ensureTotalCapacityPrecise(self.alloc, total);
        for (retained) |entry| try encodeEntry(self.alloc, &buffer, entry);
        std.debug.assert(buffer.items.len == total);
        return .{ .bytes = try buffer.toOwnedSlice(self.alloc), .retained_bytes = payload_bytes };
    }

    fn persistReadyDelta(
        self: *WalReplicaState,
        ready: raft_engine.core.Ready,
        diagnostics: ?*storage_iface.ReadyPersistenceDiagnostics,
    ) !void {
        const started_ns = nowNs();
        self.stats.ready_persist_calls += 1;

        const encode_started_ns = nowNs();
        const encoded = try self.encodeReadyDelta(ready);
        const encode_elapsed_ns = elapsedSince(encode_started_ns);
        self.stats.encode_ns += encode_elapsed_ns;
        if (diagnostics) |diag| diag.encode_elapsed_ns += encode_elapsed_ns;
        defer self.alloc.free(encoded);
        self.stats.encoded_bytes += encoded.len;
        if (diagnostics) |diag| diag.encoded_bytes += encoded.len;

        const wal_stats_before = if (diagnostics != null) self.wal.statsSnapshot() else null;
        const append_started_ns = nowNs();
        _ = try self.wal.append(encoded);
        self.row_decoder_floor = RowDecoderFloor.fromHeader(delta_magic, std.mem.readInt(u32, encoded[4..8], .little));
        wal_mod.recordRaft(encoded.len, false);
        const wal_append_elapsed_ns = elapsedSince(append_started_ns);
        self.stats.wal_append_ns += wal_append_elapsed_ns;
        if (diagnostics) |diag| {
            diag.wal_append_elapsed_ns += wal_append_elapsed_ns;
            if (wal_stats_before) |before| {
                const after = self.wal.statsSnapshot();
                addWalStatsDelta(diag, before, after);
            }
        }
        self.stats.persist_ns += elapsedSince(started_ns);
        self.deltaRecordsPersisted(encoded.len);
        if (diagnostics) |diag| {
            diag.delta_records_since_checkpoint = self.delta_records_since_checkpoint;
            diag.delta_bytes_since_checkpoint = self.delta_bytes_since_checkpoint;
        }
    }

    fn persistConfStateDelta(self: *WalReplicaState) !void {
        const started_ns = nowNs();
        self.stats.conf_state_persist_calls += 1;

        const encode_started_ns = nowNs();
        const encoded = try self.encodeConfStateDelta();
        self.stats.encode_ns += elapsedSince(encode_started_ns);
        defer self.alloc.free(encoded);
        self.stats.encoded_bytes += encoded.len;

        const append_started_ns = nowNs();
        _ = try self.wal.append(encoded);
        wal_mod.recordRaft(encoded.len, false);
        self.stats.wal_append_ns += elapsedSince(append_started_ns);
        self.stats.persist_ns += elapsedSince(started_ns);
        self.deltaRecordsPersisted(encoded.len);
        try self.persistCheckpointIfNeeded();
    }

    fn deltaRecordsPersisted(self: *WalReplicaState, encoded_len: usize) void {
        self.delta_records_since_checkpoint +|= 1;
        self.delta_bytes_since_checkpoint +|= encoded_len;
    }

    // Until snapshot compaction is safe for every voter, the retained
    // log can exceed the LSM single-commit budget. Keep the existing base
    // and durable deltas intact in that case. A later compaction can shrink
    // the suffix. Mandatory snapshot publication still has its own gate.
    fn routineFoldFits(self: *WalReplicaState) bool {
        const base = self.store.compactedIndex();
        if (self.oversized_fold_base == base) return false;
        var remaining = self.cfg.checkpoint_fold_entry_budget;
        for (self.store.entries_state.items) |entry| {
            if (remaining < min_encoded_entry_len or entry.data.len > remaining - min_encoded_entry_len) {
                // An applied prefix cannot shrink until the compaction base
                // moves. Avoid a full scan on every subsequent write. Never
                // cache a decision based on a replaceable uncommitted suffix.
                if (entry.index <= self.completed_applied_index) self.oversized_fold_base = base;
                return false;
            }
            remaining -= min_encoded_entry_len + entry.data.len;
        }
        return true;
    }

    fn checkpointTrigger(self: *WalReplicaState) ?Trigger {
        const cause = self.replayTrigger() orelse return null;
        return if (self.routineFoldFits()) cause else null;
    }

    fn replayTrigger(self: *const WalReplicaState) ?Trigger {
        const cfg = self.cfg;
        if (cfg.checkpoint_replay_records_threshold != 0 and self.delta_records_since_checkpoint >= cfg.checkpoint_replay_records_threshold) return .records;
        if (self.timed_record_limit != 0 and self.delta_records_since_checkpoint >= self.timed_record_limit) return .time;
        if (cfg.checkpoint_replay_bytes_threshold == 0) return null;
        // Amortize the retained prefix, subject to the independent replay cap.
        const target = @max(cfg.checkpoint_replay_bytes_threshold, self.checkpoint_encoded_bytes);
        const limit = if (cfg.checkpoint_replay_max_bytes == 0) target else @min(cfg.checkpoint_replay_max_bytes, target);
        return if (self.delta_bytes_since_checkpoint >= limit) .size else null;
    }

    fn recordFold(self: *const WalReplicaState, trigger: Trigger, retained_bytes: usize) void {
        switch (trigger) {
            .records => wal_mod.recordRaftEvent(.raft_checkpoint_records, 1),
            .size => wal_mod.recordRaftEvent(.raft_checkpoint_size, 1),
            .time => wal_mod.recordRaftEvent(.raft_checkpoint_time, 1),
            .snapshot => wal_mod.recordRaftEvent(.raft_checkpoint_snapshot, 1),
            .flush => wal_mod.recordRaftEvent(.raft_checkpoint_flush, 1),
        }
        wal_mod.recordRaftEvent(.raft_retained_bytes, retained_bytes);
        wal_mod.recordRaftEvent(.raft_retained_entries, self.store.entries_state.items.len);
        wal_mod.recordRaftEvent(.raft_folded_records, self.delta_records_since_checkpoint);
    }

    fn persistCheckpointIfNeeded(self: *WalReplicaState) !void {
        if (self.checkpointTrigger() == null) return;
        try self.persistCheckpoint();
        self.delta_records_since_checkpoint = 0;
        self.delta_bytes_since_checkpoint = 0;
    }

    fn persistCheckpoint(self: *WalReplicaState) !void {
        try self.persist(.checkpoint);
        self.durable_snapshot = snapshotIdentity(self.store.snapshot_state.metadata);
        if (self.prepared_snapshot_receipt) |receipt| {
            if (std.meta.eql(receipt.identity, self.durable_snapshot)) self.durable_snapshot_receipt = receipt;
        }
        self.durable_hard_state = self.store.hard_state;
        self.durable_last_index = try self.store.storage().lastIndex();
        self.durable_applied_index = self.applied_index;
        self.durable_completed_applied_index = self.completed_applied_index;
    }

    fn persistAppliedWatermark(self: *WalReplicaState) !void {
        if (self.managed_wal and self.applied_index == self.durable_applied_index and
            self.completed_applied_index == self.durable_completed_applied_index) return;
        self.stats.applied_index_persist_calls += 1;
        const started_ns = nowNs();
        try self.writeAppliedWatermark(self.applied_index, self.completed_applied_index);
        if (self.managed_wal) self.deltaRecordsPersisted(applied_watermark_payload_len);
        self.durable_applied_index = self.applied_index;
        self.durable_completed_applied_index = self.completed_applied_index;
        self.stats.applied_watermark_persist_ns += elapsedSince(started_ns);
        self.stats.applied_watermark_bytes += applied_watermark_payload_len;
    }

    fn writeAppliedWatermark(self: *WalReplicaState, applied: u64, completed: u64) !void {
        var payload: [applied_watermark_payload_len]u8 = undefined;
        std.mem.writeInt(u32, payload[0..4], applied_watermark_magic, .little);
        std.mem.writeInt(u32, payload[4..8], applied_watermark_version, .little);
        std.mem.writeInt(u64, payload[8..16], applied, .little);
        std.mem.writeInt(u64, payload[16..24], completed, .little);
        std.mem.writeInt(u32, payload[24..28], Crc32.hash(payload[0..24]), .little);
        if (self.managed_wal) {
            _ = try self.wal.append(&payload);
        } else try snapshot_files.replaceControl(self.io_impl.io(), .cwd(), self.applied_watermark_path, &payload, null);
        wal_mod.recordRaftEvent(.raft_incremental_syncs, 1);
    }

    fn shouldPersistAppliedWatermark(self: *const WalReplicaState, index: raft_engine.core.types.Index) bool {
        if (index <= self.durable_completed_applied_index) return false;
        if (self.durable_completed_applied_index == 0) return true;
        // A persisted snapshot may already have advanced the general cursor.
        // Certify its separate installation at this existing completion-write
        // boundary; ordinary log progress retains the configured batching.
        const snapshot_index = self.store.snapshot_state.metadata.index;
        if (self.durable_completed_applied_index < snapshot_index and index >= snapshot_index) return true;
        const interval = self.cfg.applied_watermark_persist_interval;
        if (interval == 0) return false;
        return index - self.durable_completed_applied_index >= interval;
    }

    fn loadAppliedWatermark(self: *WalReplicaState) !void {
        var file = std.Io.Dir.cwd().openFile(self.io_impl.io(), self.applied_watermark_path, .{}) catch |err| switch (err) {
            error.FileNotFound => return,
            else => return err,
        };
        defer file.close(self.io_impl.io());
        const payload_len = try file.length(self.io_impl.io());
        if (payload_len != applied_watermark_payload_len and payload_len != 20)
            return error.InvalidReplicaState;

        var reader = file.reader(self.io_impl.io(), &.{});
        var payload: [applied_watermark_payload_len]u8 = undefined;
        try reader.interface.readSliceAll(payload[0..@intCast(payload_len)]);

        try self.applyWatermark(payload[0..@intCast(payload_len)]);
    }

    fn applyWatermark(self: *WalReplicaState, payload: []const u8) !void {
        const payload_len = payload.len;
        if (payload_len != 20 and payload_len != applied_watermark_payload_len) return error.InvalidReplicaState;
        const file_magic = std.mem.readInt(u32, payload[0..4], .little);
        if (file_magic != applied_watermark_magic) return error.InvalidReplicaState;
        const file_version = std.mem.readInt(u32, payload[4..8], .little);
        if (file_version != 2 and file_version != applied_watermark_version) return error.UnsupportedReplicaStateVersion;
        if (payload_len != (if (file_version == 2) @as(u64, 20) else applied_watermark_payload_len))
            return error.InvalidReplicaState;
        const checksum_offset: usize = @intCast(payload_len - 4);
        if (std.mem.readInt(u32, payload[checksum_offset..][0..4], .little) != Crc32.hash(payload[0..checksum_offset]))
            return error.InvalidReplicaState;
        const watermark = std.mem.readInt(u64, payload[8..16], .little);
        const completed = if (file_version >= 3) std.mem.readInt(u64, payload[16..24], .little) else 0;
        if (completed > watermark) return error.InvalidReplicaState;
        if (watermark > self.applied_index) self.applied_index = watermark;
        self.completed_applied_index = @max(completed, self.completed_applied_index);
    }

    fn refreshLastCompactedIndex(self: *WalReplicaState) !void {
        self.last_compacted_index = self.store.compactedIndex();
    }

    fn decodeWalRecord(self: *WalReplicaState, bytes: []const u8) !void {
        const record_magic = try peekRecordMagic(bytes);
        switch (record_magic) {
            magic => {
                try self.decodeIntoStore(bytes);
                self.checkpoint_encoded_bytes = bytes.len;
            },
            applied_watermark_magic => {
                if (!self.managed_wal) return error.InvalidReplicaState;
                try self.applyWatermark(bytes);
                self.deltaRecordsPersisted(bytes.len);
            },
            delta_magic => {
                try self.decodeDeltaIntoStore(bytes);
                self.stats.replayed_delta_records += 1;
                self.stats.replayed_delta_bytes += bytes.len;
                self.delta_records_since_checkpoint +|= 1;
                self.delta_bytes_since_checkpoint +|= bytes.len;
            },
            else => return error.InvalidReplicaState,
        }
    }

    fn peekRecordMagic(bytes: []const u8) !u32 {
        if (bytes.len < @sizeOf(u32)) return error.InvalidReplicaState;
        var buf: [4]u8 = undefined;
        @memcpy(&buf, bytes[0..4]);
        return std.mem.readInt(u32, &buf, .little);
    }

    fn decodeIntoStore(self: *WalReplicaState, bytes: []const u8) !void {
        var cursor: usize = 0;
        if (try readInt(u32, bytes, &cursor) != magic) return error.InvalidReplicaState;
        const header = try readInt(u32, bytes, &cursor);
        const has_pin = header == managed_joint_checkpoint_version;
        const file_version = if (has_pin) try readInt(u32, bytes, &cursor) else header;
        const floor = RowDecoderFloor.fromHeader(magic, file_version);
        if (file_version == 0 or (file_version > version and floor == .ordinary)) return error.UnsupportedReplicaStateVersion;
        if (floor != .ordinary and !self.cfg.managed_row_log) return error.InvalidReplicaState;
        if (has_pin and file_version != floor.checkpointVersion()) return error.InvalidReplicaState;
        var pin: ?ManagedJoint = if (has_pin) try self.decodeManagedJoint(bytes, &cursor) else null;
        errdefer if (pin) |*saved| saved.observation.conf.deinit(self.alloc);

        self.store.setHardState(.{
            .current_term = try readInt(u64, bytes, &cursor),
            .voted_for = if (try readBool(bytes, &cursor)) try readInt(u64, bytes, &cursor) else null,
            .commit_index = try readInt(u64, bytes, &cursor),
        });
        self.applied_index = if (file_version >= legacy_inline_snapshot_version)
            try readInt(u64, bytes, &cursor)
        else
            self.store.hard_state.commit_index;
        self.completed_applied_index = if (file_version >= 5) try readInt(u64, bytes, &cursor) else 0;
        if (self.completed_applied_index > self.applied_index) return error.InvalidReplicaState;

        var conf_state = try decodeConfState(self.alloc, bytes, &cursor);
        defer conf_state.deinit(self.alloc);
        const has_snapshot = try readBool(bytes, &cursor);
        if (has_snapshot) {
            const snapshot = try decodeSnapshot(self.alloc, bytes, &cursor);
            defer {
                var owned = snapshot;
                owned.deinit(self.alloc);
            }
            if (file_version <= legacy_inline_snapshot_version and snapshot.metadata.index != 0) {
                try self.publishSnapshotPayload(snapshot);
            }
            try self.store.applySnapshot(metadataOnlySnapshot(snapshot));
        }
        // Installing the snapshot also installs its older membership.
        // Restore the separately persisted live configuration last.
        if (!has_snapshot or conf_state.voters.len != 0) try self.store.setConfState(conf_state);

        if (file_version > legacy_external_snapshot_version) {
            const compacted_index = try readInt(u64, bytes, &cursor);
            const compacted_term = try readInt(u64, bytes, &cursor);
            try self.store.restoreCompactionBoundary(compacted_index, compacted_term);
        }

        const entry_count: usize = try readInt(u32, bytes, &cursor);
        if (entry_count > 0) {
            if (entry_count > (bytes.len - cursor) / min_encoded_entry_len)
                return error.InvalidReplicaState;
            const entries = try decodeEntriesAlloc(self.alloc, bytes, &cursor, entry_count);
            defer raft_engine.core.types.freeEntries(self.alloc, entries);
            try self.store.append(entries);
        }
        if (cursor != bytes.len) return error.InvalidReplicaState;
        if (self.requiredDecoderFloor(floor, self.store.entries_state.items) != floor) return error.InvalidReplicaState;
        if (pin) |saved| try self.validateManagedJoint(saved);
        self.replaceManagedJoint(pin);
        self.row_decoder_floor = floor;
    }

    const RowDecoderFloor = enum {
        ordinary,
        conditional,
        operation,
        no_match,

        fn merge(a: RowDecoderFloor, b: RowDecoderFloor) RowDecoderFloor {
            return @fromBackingInt(@intCast(@max(@backingInt(a), @backingInt(b))));
        }

        fn fromHeader(record_magic: u32, record_version: u32) RowDecoderFloor {
            return switch (record_magic) {
                magic => switch (record_version) {
                    conditional_row_checkpoint_version => .conditional,
                    managed_operation_checkpoint_version => .operation,
                    managed_no_match_checkpoint_version => .no_match,
                    else => .ordinary,
                },
                delta_magic => switch (record_version) {
                    conditional_row_delta_version => .conditional,
                    managed_operation_delta_version => .operation,
                    managed_no_match_delta_version => .no_match,
                    else => .ordinary,
                },
                else => .ordinary,
            };
        }

        fn checkpointVersion(self: RowDecoderFloor) u32 {
            return switch (self) {
                .ordinary => version,
                .conditional => conditional_row_checkpoint_version,
                .operation => managed_operation_checkpoint_version,
                .no_match => managed_no_match_checkpoint_version,
            };
        }

        fn deltaVersion(self: RowDecoderFloor) u32 {
            return switch (self) {
                .ordinary => delta_version,
                .conditional => conditional_row_delta_version,
                .operation => managed_operation_delta_version,
                .no_match => managed_no_match_delta_version,
            };
        }
    };

    fn requiredDecoderFloor(self: *const WalReplicaState, existing: RowDecoderFloor, entries: []const raft_engine.core.Entry) RowDecoderFloor {
        if (!self.cfg.managed_row_log or existing == .no_match) return existing;
        const row_log = @import("../../data/managed_row_log.zig");
        var floor = existing;
        for (entries) |entry| {
            if (entry.entry_type != .normal) continue;
            if (row_log.Activation.isNoMatchActivation(entry.data) or row_log.hasNoMatch(entry.data)) return .no_match;
            if (row_log.Activation.isOperationActivation(entry.data) or row_log.hasOperation(entry.data)) floor = .operation;
            if (floor == .ordinary and (row_log.Activation.hasPrefix(entry.data) or row_log.hasConditions(entry.data)))
                floor = .conditional;
        }
        return floor;
    }

    fn encodeReadyDelta(self: *WalReplicaState, ready: raft_engine.core.Ready) ![]u8 {
        var buffer = std.ArrayListUnmanaged(u8).empty;
        errdefer buffer.deinit(self.alloc);

        try appendInt(u32, self.alloc, &buffer, delta_magic);
        const floor = self.requiredDecoderFloor(self.row_decoder_floor, ready.entries);
        try appendInt(u32, self.alloc, &buffer, floor.deltaVersion());
        try buffer.append(self.alloc, @backingInt(DeltaRecordKind.ready));

        // Carry a deferred commit cursor even when this Ready changes only
        // entries or configuration and RawNode omits its unchanged HardState.
        try appendBool(self.alloc, &buffer, true);
        {
            const hard_state = ready.hard_state orelse self.store.hard_state;
            try appendInt(u64, self.alloc, &buffer, hard_state.current_term);
            try appendBool(self.alloc, &buffer, hard_state.voted_for != null);
            if (hard_state.voted_for) |voted_for| try appendInt(u64, self.alloc, &buffer, voted_for);
            try appendInt(u64, self.alloc, &buffer, hard_state.commit_index);
        }

        try appendBool(self.alloc, &buffer, ready.snapshot != null);
        if (ready.snapshot) |snapshot| try encodeSnapshot(self.alloc, &buffer, metadataOnlySnapshot(snapshot));

        try appendInt(u32, self.alloc, &buffer, @intCast(ready.entries.len));
        for (ready.entries) |entry| try encodeEntry(self.alloc, &buffer, entry);

        try appendBool(self.alloc, &buffer, ready.conf_state != null);
        if (ready.conf_state) |conf_state| try encodeConfState(self.alloc, &buffer, conf_state);

        return try buffer.toOwnedSlice(self.alloc);
    }

    fn encodeConfStateDelta(self: *WalReplicaState) ![]u8 {
        var buffer = std.ArrayListUnmanaged(u8).empty;
        errdefer buffer.deinit(self.alloc);

        try appendInt(u32, self.alloc, &buffer, delta_magic);
        try appendInt(u32, self.alloc, &buffer, self.row_decoder_floor.deltaVersion());
        try buffer.append(self.alloc, @backingInt(DeltaRecordKind.conf_state));

        var initial_state = try self.store.storage().initialState(self.alloc);
        defer initial_state.deinit(self.alloc);
        try encodeConfState(self.alloc, &buffer, initial_state.conf_state);

        return try buffer.toOwnedSlice(self.alloc);
    }

    fn decodeDeltaIntoStore(self: *WalReplicaState, bytes: []const u8) !void {
        var cursor: usize = 0;
        if (try readInt(u32, bytes, &cursor) != delta_magic) return error.InvalidReplicaState;
        const file_version = try readInt(u32, bytes, &cursor);
        const floor = RowDecoderFloor.fromHeader(delta_magic, file_version);
        if (file_version == 0 or (file_version > delta_version and floor == .ordinary)) return error.UnsupportedReplicaStateVersion;
        if (floor != .ordinary and !self.cfg.managed_row_log) return error.InvalidReplicaState;
        if (self.row_decoder_floor.merge(floor) != floor) return error.InvalidReplicaState;

        const kind_tag = if (cursor < bytes.len) bytes[cursor] else return error.InvalidReplicaState;
        cursor += 1;
        const kind: DeltaRecordKind = switch (kind_tag) {
            @backingInt(DeltaRecordKind.ready) => .ready,
            @backingInt(DeltaRecordKind.conf_state) => .conf_state,
            @backingInt(DeltaRecordKind.managed_joint) => .managed_joint,
            else => return error.InvalidReplicaState,
        };

        switch (kind) {
            .ready => {
                const has_hard_state = try readBool(bytes, &cursor);
                if (has_hard_state) {
                    self.store.setHardState(.{
                        .current_term = try readInt(u64, bytes, &cursor),
                        .voted_for = if (try readBool(bytes, &cursor)) try readInt(u64, bytes, &cursor) else null,
                        .commit_index = try readInt(u64, bytes, &cursor),
                    });
                }

                const has_snapshot = try readBool(bytes, &cursor);
                if (has_snapshot) {
                    const snapshot = try decodeSnapshot(self.alloc, bytes, &cursor);
                    defer {
                        var owned = snapshot;
                        owned.deinit(self.alloc);
                    }
                    if (file_version <= legacy_inline_delta_version and snapshot.metadata.index != 0) {
                        try self.publishSnapshotPayload(snapshot);
                    }
                    try self.store.applySnapshot(metadataOnlySnapshot(snapshot));
                    if (snapshot.metadata.index > self.applied_index) self.applied_index = snapshot.metadata.index;
                }

                const entry_count: usize = try readInt(u32, bytes, &cursor);
                if (entry_count > 0) {
                    if (entry_count > (bytes.len - cursor) / min_encoded_entry_len)
                        return error.InvalidReplicaState;
                    const entries = try decodeEntriesAlloc(self.alloc, bytes, &cursor, entry_count);
                    defer raft_engine.core.types.freeEntries(self.alloc, entries);
                    // The writer records its decoder requirement before any
                    // subsequent Ready can replace these entries.
                    if (self.requiredDecoderFloor(floor, entries) != floor) return error.InvalidReplicaState;
                    try self.store.append(entries);
                }
                // Delta v1 ended after entries. Delta v2 added this optional
                // ConfState tail, which remains present in current records.
                if (file_version >= 2 and try readBool(bytes, &cursor)) {
                    var conf_state = try decodeConfState(self.alloc, bytes, &cursor);
                    defer conf_state.deinit(self.alloc);
                    try self.store.setConfState(conf_state);
                }
            },
            .conf_state => {
                var conf_state = try decodeConfState(self.alloc, bytes, &cursor);
                defer conf_state.deinit(self.alloc);
                try self.store.setConfState(conf_state);
            },
            .managed_joint => {
                if (file_version != self.row_decoder_floor.deltaVersion()) return error.InvalidReplicaState;
                var pin = try self.decodeManagedJoint(bytes, &cursor);
                errdefer pin.observation.conf.deinit(self.alloc);
                if (cursor != bytes.len or pin.observation.applied != self.completed_applied_index or
                    !pin.observation.conf.eql(self.store.conf_state))
                    return error.InvalidReplicaState;
                try self.validateManagedJoint(pin);
                self.replaceManagedJoint(pin);
            },
        }
        if (cursor != bytes.len) return error.InvalidReplicaState;
        self.row_decoder_floor = floor;
    }

    fn appendInt(comptime T: type, alloc: std.mem.Allocator, out: *std.ArrayListUnmanaged(u8), value: T) !void {
        var bytes: [@sizeOf(T)]u8 = undefined;
        std.mem.writeInt(T, &bytes, value, .little);
        try out.appendSlice(alloc, &bytes);
    }

    fn appendBool(alloc: std.mem.Allocator, out: *std.ArrayListUnmanaged(u8), value: bool) !void {
        try out.append(alloc, @intFromBool(value));
    }

    fn appendBytes(alloc: std.mem.Allocator, out: *std.ArrayListUnmanaged(u8), bytes: []const u8) !void {
        try appendInt(u32, alloc, out, @intCast(bytes.len));
        try out.appendSlice(alloc, bytes);
    }

    fn readInt(comptime T: type, bytes: []const u8, cursor: *usize) !T {
        if (cursor.* + @sizeOf(T) > bytes.len) return error.InvalidReplicaState;
        var buf: [@sizeOf(T)]u8 = undefined;
        @memcpy(&buf, bytes[cursor.* .. cursor.* + @sizeOf(T)]);
        cursor.* += @sizeOf(T);
        return std.mem.readInt(T, &buf, .little);
    }

    fn readBool(bytes: []const u8, cursor: *usize) !bool {
        if (cursor.* >= bytes.len) return error.InvalidReplicaState;
        const raw = bytes[cursor.*];
        cursor.* += 1;
        return switch (raw) {
            0 => false,
            1 => true,
            else => error.InvalidReplicaState,
        };
    }

    fn readBytes(alloc: std.mem.Allocator, bytes: []const u8, cursor: *usize) ![]u8 {
        const len: usize = try readInt(u32, bytes, cursor);
        if (len > bytes.len - cursor.*) return error.InvalidReplicaState;
        defer cursor.* += len;
        return try alloc.dupe(u8, bytes[cursor.* .. cursor.* + len]);
    }

    fn encodeManagedJoint(self: *const WalReplicaState, out: *std.ArrayListUnmanaged(u8), pin: ManagedJoint) !void {
        for ([_]u64{ pin.owner.group_id, pin.owner.node, pin.owner.replica, pin.owner.generation, pin.index, pin.term, pin.observation.applied }) |value|
            try appendInt(u64, self.alloc, out, value);
        try encodeConfState(self.alloc, out, pin.observation.conf);
    }

    fn decodeManagedJoint(self: *const WalReplicaState, bytes: []const u8, cursor: *usize) !ManagedJoint {
        if (!self.managed_wal or !self.cfg.managed_row_log) return error.InvalidReplicaState;
        return .{
            .owner = .{
                .group_id = try readInt(u64, bytes, cursor),
                .node = try readInt(u64, bytes, cursor),
                .replica = try readInt(u64, bytes, cursor),
                .generation = try readInt(u64, bytes, cursor),
            },
            .index = try readInt(u64, bytes, cursor),
            .term = try readInt(u64, bytes, cursor),
            .observation = .{
                .applied = try readInt(u64, bytes, cursor),
                .conf = try decodeConfState(self.alloc, bytes, cursor),
            },
        };
    }

    fn encodeNodeList(alloc: std.mem.Allocator, out: *std.ArrayListUnmanaged(u8), nodes: []const u64) !void {
        try appendInt(u32, alloc, out, @intCast(nodes.len));
        for (nodes) |node_id| try appendInt(u64, alloc, out, node_id);
    }

    fn decodeNodeList(alloc: std.mem.Allocator, bytes: []const u8, cursor: *usize) ![]u64 {
        const len: usize = try readInt(u32, bytes, cursor);
        if (len > max_conf_state_nodes or len > (bytes.len - cursor.*) / @sizeOf(u64))
            return error.InvalidReplicaState;
        const out = try alloc.alloc(u64, len);
        errdefer alloc.free(out);
        for (out) |*node_id| node_id.* = try readInt(u64, bytes, cursor);
        return out;
    }

    fn encodeConfState(alloc: std.mem.Allocator, out: *std.ArrayListUnmanaged(u8), conf_state: raft_engine.core.ConfState) !void {
        try encodeNodeList(alloc, out, conf_state.voters);
        try encodeNodeList(alloc, out, conf_state.voters_outgoing);
        try encodeNodeList(alloc, out, conf_state.learners);
        try encodeNodeList(alloc, out, conf_state.learners_next);
        try appendBool(alloc, out, conf_state.auto_leave);
    }

    fn addWalStatsDelta(
        diagnostics: *storage_iface.ReadyPersistenceDiagnostics,
        before: wal_mod.WalStats,
        after: wal_mod.WalStats,
    ) void {
        diagnostics.wal_wait_elapsed_ns += counterDelta(before.total_wait_ns, after.total_wait_ns);
        diagnostics.wal_coalesce_elapsed_ns += counterDelta(before.total_coalesce_ns, after.total_coalesce_ns);
        diagnostics.wal_txn_open_elapsed_ns += counterDelta(before.total_txn_open_ns, after.total_txn_open_ns);
        diagnostics.wal_put_elapsed_ns += counterDelta(before.total_put_ns, after.total_put_ns);
        diagnostics.wal_commit_elapsed_ns += counterDelta(before.total_commit_ns, after.total_commit_ns);
        diagnostics.wal_physical_commits += counterDelta(before.physical_commits, after.physical_commits);
        diagnostics.wal_inner_segment_syncs += counterDelta(before.inner_segment_syncs, after.inner_segment_syncs);
        diagnostics.wal_inner_index_syncs += counterDelta(before.inner_index_syncs, after.inner_index_syncs);
        diagnostics.wal_post_commit_segment_syncs += counterDelta(before.post_commit_segment_syncs, after.post_commit_segment_syncs);
        diagnostics.wal_post_commit_index_syncs += counterDelta(before.post_commit_index_syncs, after.post_commit_index_syncs);
    }

    fn counterDelta(before: u64, after: u64) u64 {
        if (after < before) return 0;
        return after - before;
    }

    fn nowNs() u64 {
        return platform_time.monotonicNs();
    }

    fn elapsedSince(started_ns: u64) u64 {
        return nowNs() - started_ns;
    }

    fn decodeConfState(alloc: std.mem.Allocator, bytes: []const u8, cursor: *usize) !raft_engine.core.ConfState {
        const voters = try decodeNodeList(alloc, bytes, cursor);
        errdefer alloc.free(voters);
        const voters_outgoing = try decodeNodeList(alloc, bytes, cursor);
        errdefer alloc.free(voters_outgoing);
        const learners = try decodeNodeList(alloc, bytes, cursor);
        errdefer alloc.free(learners);
        const learners_next = try decodeNodeList(alloc, bytes, cursor);
        errdefer alloc.free(learners_next);
        const auto_leave = try readBool(bytes, cursor);
        return .{
            .voters = voters,
            .voters_outgoing = voters_outgoing,
            .learners = learners,
            .learners_next = learners_next,
            .auto_leave = auto_leave,
        };
    }

    fn encodeSnapshot(alloc: std.mem.Allocator, out: *std.ArrayListUnmanaged(u8), snapshot: raft_engine.core.types.Snapshot) !void {
        try appendInt(u64, alloc, out, snapshot.metadata.index);
        try appendInt(u64, alloc, out, snapshot.metadata.term);
        try encodeConfState(alloc, out, snapshot.metadata.conf_state);
        try appendBytes(alloc, out, snapshot.data);
    }

    fn decodeSnapshot(alloc: std.mem.Allocator, bytes: []const u8, cursor: *usize) !raft_engine.core.types.Snapshot {
        const index = try readInt(u64, bytes, cursor);
        const term = try readInt(u64, bytes, cursor);
        var conf_state = try decodeConfState(alloc, bytes, cursor);
        errdefer conf_state.deinit(alloc);
        const data = try readBytes(alloc, bytes, cursor);
        return .{
            .metadata = .{
                .index = index,
                .term = term,
                .conf_state = conf_state,
            },
            .data = data,
        };
    }

    fn decodeEntriesAlloc(
        alloc: std.mem.Allocator,
        bytes: []const u8,
        cursor: *usize,
        entry_count: usize,
    ) ![]raft_engine.core.Entry {
        const entries = try alloc.alloc(raft_engine.core.Entry, entry_count);
        var initialized: usize = 0;
        errdefer {
            for (entries[0..initialized]) |*entry| entry.deinit(alloc);
            alloc.free(entries);
        }
        for (entries) |*entry| {
            entry.* = try decodeEntry(alloc, bytes, cursor);
            initialized += 1;
        }
        return entries;
    }

    fn encodeEntry(alloc: std.mem.Allocator, out: *std.ArrayListUnmanaged(u8), entry: raft_engine.core.Entry) !void {
        try appendInt(u64, alloc, out, entry.term);
        try appendInt(u64, alloc, out, entry.index);
        try out.append(alloc, @backingInt(entry.entry_type));
        try appendBytes(alloc, out, entry.data);
    }

    fn decodeEntry(alloc: std.mem.Allocator, bytes: []const u8, cursor: *usize) !raft_engine.core.Entry {
        const term = try readInt(u64, bytes, cursor);
        const index = try readInt(u64, bytes, cursor);
        const entry_type_tag = if (cursor.* < bytes.len) bytes[cursor.*] else return error.InvalidReplicaState;
        cursor.* += 1;
        const entry_type: raft_engine.core.types.EntryType = switch (entry_type_tag) {
            @backingInt(raft_engine.core.types.EntryType.normal) => .normal,
            @backingInt(raft_engine.core.types.EntryType.conf_change) => .conf_change,
            @backingInt(raft_engine.core.types.EntryType.conf_change_v2) => .conf_change_v2,
            else => return error.InvalidReplicaState,
        };
        const data = try readBytes(alloc, bytes, cursor);
        return .{
            .term = term,
            .index = index,
            .entry_type = entry_type,
            .data = data,
        };
    }
};

test "wal replica state decoder frees partially decoded ownership" {
    var bytes: [@sizeOf(u32) + @sizeOf(u64) + @sizeOf(u32)]u8 = undefined;
    std.mem.writeInt(u32, bytes[0..4], 1, .little);
    std.mem.writeInt(u64, bytes[4..12], 7, .little);
    std.mem.writeInt(u32, bytes[12..16], 1, .little);
    var cursor: usize = 0;
    try std.testing.expectError(
        error.InvalidReplicaState,
        WalReplicaState.decodeConfState(std.testing.allocator, &bytes, &cursor),
    );
}

fn encodeLegacyWalCheckpointForTest(
    alloc: std.mem.Allocator,
    file_version: u32,
    snapshot_data: []const u8,
) ![]u8 {
    std.debug.assert(file_version >= 1 and file_version <= legacy_external_snapshot_version);
    var buffer = std.ArrayListUnmanaged(u8).empty;
    errdefer buffer.deinit(alloc);

    try WalReplicaState.appendInt(u32, alloc, &buffer, magic);
    try WalReplicaState.appendInt(u32, alloc, &buffer, file_version);
    try WalReplicaState.appendInt(u64, alloc, &buffer, 6);
    try WalReplicaState.appendBool(alloc, &buffer, true);
    try WalReplicaState.appendInt(u64, alloc, &buffer, 2);
    try WalReplicaState.appendInt(u64, alloc, &buffer, 6);
    if (file_version >= legacy_inline_snapshot_version)
        try WalReplicaState.appendInt(u64, alloc, &buffer, 5);
    try WalReplicaState.encodeConfState(alloc, &buffer, .{ .voters = @constCast((&[_]u64{ 1, 2 })[0..]) });
    try WalReplicaState.appendBool(alloc, &buffer, true);
    try WalReplicaState.encodeSnapshot(alloc, &buffer, .{
        .metadata = .{
            .index = 5,
            .term = 4,
            .conf_state = .{ .voters = @constCast((&[_]u64{ 1, 2 })[0..]) },
        },
        .data = @constCast(snapshot_data),
    });
    try WalReplicaState.appendInt(u32, alloc, &buffer, 1);
    try WalReplicaState.encodeEntry(alloc, &buffer, .{
        .term = 6,
        .index = 6,
        .data = @constCast("checkpoint-entry"),
    });
    return try buffer.toOwnedSlice(alloc);
}

fn encodeLegacyWalReadyDeltaForTest(alloc: std.mem.Allocator, file_version: u32) ![]u8 {
    std.debug.assert(file_version >= 1 and file_version <= delta_version);
    var buffer = std.ArrayListUnmanaged(u8).empty;
    errdefer buffer.deinit(alloc);

    try WalReplicaState.appendInt(u32, alloc, &buffer, delta_magic);
    try WalReplicaState.appendInt(u32, alloc, &buffer, file_version);
    try buffer.append(alloc, @backingInt(DeltaRecordKind.ready));
    try WalReplicaState.appendBool(alloc, &buffer, true);
    try WalReplicaState.appendInt(u64, alloc, &buffer, 7);
    try WalReplicaState.appendBool(alloc, &buffer, true);
    try WalReplicaState.appendInt(u64, alloc, &buffer, 2);
    try WalReplicaState.appendInt(u64, alloc, &buffer, 7);
    try WalReplicaState.appendBool(alloc, &buffer, true);
    try WalReplicaState.encodeSnapshot(alloc, &buffer, .{
        .metadata = .{
            .index = 6,
            .term = 6,
            .conf_state = .{ .voters = @constCast((&[_]u64{ 1, 2 })[0..]) },
        },
        .data = if (file_version <= legacy_inline_delta_version) @constCast("delta-snapshot") else &.{},
    });
    try WalReplicaState.appendInt(u32, alloc, &buffer, 1);
    try WalReplicaState.encodeEntry(alloc, &buffer, .{
        .term = 7,
        .index = 7,
        .data = @constCast("delta-entry"),
    });
    if (file_version >= 2) try WalReplicaState.appendBool(alloc, &buffer, false);
    return try buffer.toOwnedSlice(alloc);
}

test "wal replica state migrates legacy checkpoints and delta tails" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    for ([_]u32{ 1, 2, 3 }) |file_version| {
        const root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/legacy-wal-v{d}", .{ tmp.sub_path, file_version });
        defer std.testing.allocator.free(root);
        var layout = try storage_mod.ReplicaPathLayout.initForReplica(std.testing.allocator, root, 170 + file_version, 3);
        defer layout.deinit(std.testing.allocator);
        try fs_paths.createDirPathPortable(std.testing.io, layout.log_dir);
        try fs_paths.createDirPathPortable(std.testing.io, layout.snapshot_dir);
        const wal_dir = try std.fmt.allocPrint(std.testing.allocator, "{s}/state-wal", .{layout.log_dir});
        defer std.testing.allocator.free(wal_dir);
        try fs_paths.createDirPathPortable(std.testing.io, wal_dir);
        const wal_dir_z = try std.testing.allocator.dupeSentinel(u8, wal_dir, 0);
        defer std.testing.allocator.free(wal_dir_z);

        const inline_payload = if (file_version <= legacy_inline_snapshot_version) "checkpoint-snapshot" else "";
        const checkpoint = try encodeLegacyWalCheckpointForTest(std.testing.allocator, file_version, inline_payload);
        defer std.testing.allocator.free(checkpoint);
        const delta = try encodeLegacyWalReadyDeltaForTest(std.testing.allocator, file_version);
        defer std.testing.allocator.free(delta);
        if (file_version == legacy_external_snapshot_version) {
            try snapshot_payload_store.writeAtomically(
                std.testing.allocator,
                std.testing.io,
                layout.snapshot_dir,
                5,
                4,
                "checkpoint-snapshot",
            );
            try snapshot_payload_store.writeAtomically(
                std.testing.allocator,
                std.testing.io,
                layout.snapshot_dir,
                6,
                6,
                "delta-snapshot",
            );
        }
        {
            var seed_wal = try wal_mod.WAL.open(wal_dir_z.ptr, .{ .backend = .lsm });
            defer seed_wal.close();
            _ = try seed_wal.append(checkpoint);
            _ = try seed_wal.append(delta);
            try seed_wal.sync(true);
        }

        {
            var state = try WalReplicaState.init(std.testing.allocator, layout, .{});
            defer state.deinit();
            try std.testing.expectEqual(@as(u64, 6), state.appliedIndex());
            try std.testing.expectEqual(@as(u64, 0), state.completedAppliedIndex());
            try std.testing.expectEqual(@as(u64, 7), try state.storage().firstIndex());
            try std.testing.expectEqual(@as(u64, 7), try state.storage().lastIndex());
            var snapshot = try state.storage().snapshot(std.testing.allocator);
            defer snapshot.deinit(std.testing.allocator);
            try std.testing.expectEqualStrings("delta-snapshot", snapshot.data);

            const wal_entries = try state.wal.iterateFrom(std.testing.allocator, 1);
            defer {
                for (wal_entries) |entry| std.testing.allocator.free(@constCast(entry.data));
                std.testing.allocator.free(wal_entries);
            }
            try std.testing.expectEqual(@as(usize, 1), wal_entries.len);
            try std.testing.expectEqual(version, std.mem.readInt(u32, wal_entries[0].data[4..8], .little));
        }

        var reopened = try WalReplicaState.init(std.testing.allocator, layout, .{});
        defer reopened.deinit();
        try std.testing.expectEqual(@as(u64, 7), try reopened.storage().firstIndex());
        var snapshot = try reopened.storage().snapshot(std.testing.allocator);
        defer snapshot.deinit(std.testing.allocator);
        try std.testing.expectEqualStrings("delta-snapshot", snapshot.data);
    }
}

test "managed replica WAL authenticates consensus entries and applied progress across checkpoints" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "wrap.json", .data =
        \\{"active":"a","keys":[{"id":"a","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });
    const key_path = try tmp.dir.realPathFileAlloc(io, "wrap.json", a);
    defer a.free(key_path);
    var layout = try storage_mod.ReplicaPathLayout.initForReplica(a, std.fs.path.dirname(key_path).?, 197, 3);
    defer layout.deinit(a);
    const options: WalReplicaStateConfig = .{
        .wal = .{ .directory_keyring = .{ .owner = "fixture-group197-replica3-consensus", .keyring_path = key_path } },
        .managed_row_log = true,
        .checkpoint_replay_records_threshold = 0,
        .checkpoint_replay_bytes_threshold = 0,
        .applied_watermark_persist_interval = 1,
    };
    {
        var invalid = options;
        invalid.wal.read_only = true;
        try std.testing.expectError(error.InvalidConfiguration, WalReplicaState.init(a, layout, invalid));
        invalid.wal.read_only = false;
        invalid.wal.no_sync = true;
        try std.testing.expectError(error.InvalidConfiguration, WalReplicaState.init(a, layout, invalid));
        invalid.wal.no_sync = false;
        invalid.wal.directory_keyring.?.owner = "quepaxa-wal/foreign";
        try std.testing.expectError(error.InvalidReplicaEnrollment, WalReplicaState.init(a, layout, invalid));
        // Catalog owners bind stable node IDs. A placement ordinal with
        // the same number cannot take ownership of a catalog voter.
        invalid.wal.directory_keyring.?.owner = "antfly/metadata-raft/wal/v1/197/3";
        try std.testing.expectError(error.InvalidReplicaEnrollment, WalReplicaState.init(a, layout, invalid));
        invalid.wal.directory_keyring.?.owner = "";
        try std.testing.expectError(error.InvalidReplicaEnrollment, WalReplicaState.init(a, layout, invalid));
        try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().access(io, layout.root_dir, .{}));
    }
    const marker = "patient-record-39447-with-private-lab-results";
    {
        var state = try WalReplicaState.init(a, layout, options);
        defer state.deinit();
        try std.testing.expect(state.emptyForManagedBootstrap());
        try state.groupStorage().persistReady(197, .{
            .hard_state = .{ .current_term = 2, .voted_for = 3, .commit_index = 1 },
            .entries = &.{.{ .term = 2, .index = 1, .data = @constCast(marker) }},
        });
        try std.testing.expect(!state.emptyForManagedBootstrap());
        try state.setAppliedIndex(1);
        const raw: raft_engine.core.types.Snapshot = .{ .metadata = .{ .index = 1, .term = 2 }, .data = @constCast("projection-only") };
        try std.testing.expectError(error.ManagedApplySnapshotProtectionRequired, state.groupStorage().persistReady(197, .{ .snapshot = raw }));
        try std.testing.expectError(error.ManagedApplySnapshotProtectionRequired, state.groupStorage().compactSnapshot(197, raw, 1));
        try std.testing.expectEqual(@as(u64, 0), state.store.compactedIndex());
    }
    {
        var log_dir = try std.Io.Dir.cwd().openDir(io, layout.log_dir, .{ .iterate = true });
        defer log_dir.close(io);
        var files = try log_dir.walk(a);
        defer files.deinit();
        var saw_key = false;
        while (try files.next(io)) |entry| {
            if (entry.kind != .file) continue;
            if (std.mem.eql(u8, entry.basename, "directory.key")) saw_key = true;
            try std.testing.expect(!std.mem.eql(u8, entry.basename, "applied-watermark.bin"));
            const data = try log_dir.readFileAlloc(io, entry.path, a, .limited(16 * 1024 * 1024));
            defer a.free(data);
            try std.testing.expect(std.mem.indexOf(u8, data, marker) == null);
        }
        try std.testing.expect(saw_key);
    }
    // Dropping the managed options at restart must not open an ordinary
    // writer or create an unprotected applied watermark.
    try std.testing.expectError(error.LsmDirectoryKeyRequired, WalReplicaState.init(a, layout, .{}));
    for (0..3) |i| {
        var state = try WalReplicaState.init(a, layout, options);
        defer state.deinit();
        try std.testing.expect(state.row_decoder_floor == .ordinary);
        try std.testing.expectEqual(@as(u64, if (i == 0) 1 else 2), state.completed_applied_index);
        const entries = try state.storage().entries(a, 1, 2, 0);
        defer raft_engine.core.types.freeEntries(a, entries);
        try std.testing.expectEqualStrings(marker, entries[0].data);
        if (i == 0) {
            const task = (try WalReplicaState.beginReady(&state, 197, .{
                .hard_state = .{ .current_term = 2, .voted_for = 3, .commit_index = 2 },
                .entries = &.{.{ .term = 2, .index = 2, .data = @constCast(marker) }},
            }, null)).?;
            defer task.deinit();
            try awaitPersistence(task);
            try state.setAppliedIndex(2);
            var admission: storage_iface.PersistenceAdmission = .{ .max_bytes = 1024 * 1024 };
            const maintenance = (try WalReplicaState.beginMaintenance(&state, 197, &admission, null)).?;
            defer maintenance.deinit();
            try awaitPersistence(maintenance);
        } else if (i == 1) try state.flushForShutdown();
    }
    {
        var state = try WalReplicaState.init(a, layout, options);
        defer state.deinit();
        const activation = (try WalReplicaState.beginReady(&state, 197, .{
            .entries = &.{.{ .term = 2, .index = 3, .data = @constCast("AFMLACT2") }},
        }, null)).?;
        defer activation.deinit();
        try awaitPersistence(activation);
        try std.testing.expect(state.row_decoder_floor == .conditional);
        const persisted = try state.wal.iterateFrom(a, 1);
        defer {
            for (persisted) |entry| a.free(@constCast(entry.data));
            a.free(persisted);
        }
        try std.testing.expectEqual(conditional_row_delta_version, std.mem.readInt(u32, persisted[persisted.len - 1].data[4..8], .little));
    }
    {
        var state = try WalReplicaState.init(a, layout, options);
        defer state.deinit();
        try std.testing.expect(state.row_decoder_floor == .conditional);
        // A new leader may replace the uncommitted activation. The durable
        // format floor must survive the overwrite and delta truncation.
        try state.groupStorage().persistReady(197, .{
            .hard_state = .{ .current_term = 3, .voted_for = 3, .commit_index = 2 },
            .entries = &.{.{ .term = 3, .index = 3, .data = @constCast(marker) }},
        });
        try state.flushForShutdown();
        const persisted = try state.wal.iterateFrom(a, 1);
        defer {
            for (persisted) |entry| a.free(@constCast(entry.data));
            a.free(persisted);
        }
        try std.testing.expectEqual(@as(usize, 1), persisted.len);
        try std.testing.expectEqual(conditional_row_checkpoint_version, std.mem.readInt(u32, persisted[0].data[4..8], .little));
    }
    {
        var state = try WalReplicaState.init(a, layout, options);
        defer state.deinit();
        try std.testing.expect(state.row_decoder_floor == .conditional);
        const entries = try state.storage().entries(a, 3, 4, 0);
        defer raft_engine.core.types.freeEntries(a, entries);
        try std.testing.expectEqualStrings(marker, entries[0].data);
        try state.groupStorage().persistReady(197, .{
            .hard_state = .{ .current_term = 4, .voted_for = 3, .commit_index = 2 },
            .entries = &.{.{ .term = 4, .index = 4 }},
        });
        try state.flushForShutdown();
        const persisted = try state.wal.iterateFrom(a, 1);
        defer {
            for (persisted) |entry| a.free(@constCast(entry.data));
            a.free(persisted);
        }
        try std.testing.expectEqual(@as(usize, 1), persisted.len);
        try std.testing.expectEqual(conditional_row_checkpoint_version, std.mem.readInt(u32, persisted[0].data[4..8], .little));
    }
    {
        var state = try WalReplicaState.init(a, layout, options);
        defer state.deinit();
        try std.testing.expectEqual(.conditional, state.row_decoder_floor);
        try state.groupStorage().persistReady(197, .{
            .entries = &.{.{ .term = 4, .index = 5, .data = @constCast("AFMLACT4") }},
        });
        try std.testing.expectEqual(.operation, state.row_decoder_floor);
        const persisted = try state.wal.iterateFrom(a, 1);
        defer {
            for (persisted) |entry| a.free(@constCast(entry.data));
            a.free(persisted);
        }
        try std.testing.expectEqual(managed_operation_delta_version, std.mem.readInt(u32, persisted[persisted.len - 1].data[4..8], .little));
        try state.flushForShutdown();
    }
    {
        var state = try WalReplicaState.init(a, layout, options);
        defer state.deinit();
        try std.testing.expectEqual(.operation, state.row_decoder_floor);
        const persisted = try state.wal.iterateFrom(a, 1);
        defer {
            for (persisted) |entry| a.free(@constCast(entry.data));
            a.free(persisted);
        }
        try std.testing.expectEqual(@as(usize, 1), persisted.len);
        try std.testing.expectEqual(managed_operation_checkpoint_version, std.mem.readInt(u32, persisted[0].data[4..8], .little));
        try state.groupStorage().persistReady(197, .{
            .entries = &.{.{ .term = 4, .index = 6, .data = @constCast("AFMLACT5") }},
        });
        try std.testing.expectEqual(.no_match, state.row_decoder_floor);
        const advanced = try state.wal.iterateFrom(a, 1);
        defer {
            for (advanced) |entry| a.free(@constCast(entry.data));
            a.free(advanced);
        }
        try std.testing.expectEqual(managed_no_match_delta_version, std.mem.readInt(u32, advanced[advanced.len - 1].data[4..8], .little));
        // A newer term can replace the uncommitted proof. Reopening the
        // checkpoint still requires the same decoder.
        try state.groupStorage().persistReady(197, .{
            .hard_state = .{ .current_term = 5, .voted_for = 3, .commit_index = 2 },
            .entries = &.{.{ .term = 5, .index = 6 }},
        });
        try state.flushForShutdown();
    }
    {
        var state = try WalReplicaState.init(a, layout, options);
        defer state.deinit();
        try std.testing.expectEqual(.no_match, state.row_decoder_floor);
        const persisted = try state.wal.iterateFrom(a, 1);
        defer {
            for (persisted) |entry| a.free(@constCast(entry.data));
            a.free(persisted);
        }
        try std.testing.expectEqual(@as(usize, 1), persisted.len);
        try std.testing.expectEqual(managed_no_match_checkpoint_version, std.mem.readInt(u32, persisted[0].data[4..8], .little));
    }
    const sidecar = try std.fs.path.join(a, &.{ layout.log_dir, "applied-watermark.bin" });
    defer a.free(sidecar);
    try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = sidecar, .data = "untrusted" });
    try std.testing.expectError(error.InvalidReplicaState, WalReplicaState.init(a, layout, options));
}

test "managed replica WAL pairs a durably applied joint replacement with its exact exit" {
    try exerciseMembershipPair(false);
}

test "managed replica WAL pairs resume only from an owner-bound joint pin across cold checkpoint folds" {
    try exerciseMembershipPair(true);
}

fn exerciseMembershipPair(recover: bool) !void {
    const t = std.testing;
    const a = t.allocator;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(t.io, .{ .sub_path = "wrap.json", .data =
        \\{"active":"a","keys":[{"id":"a","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });
    const key = try tmp.dir.realPathFileAlloc(t.io, "wrap.json", a);
    defer a.free(key);
    const owner: WalReplicaState.PlacementOwner = .{ .group_id = 197, .node = 4, .replica = 3, .generation = 9 };
    var layout = try storage_mod.ReplicaPathLayout.initForReplica(a, std.fs.path.dirname(key).?, owner.group_id, owner.replica);
    defer layout.deinit(a);
    const options: WalReplicaStateConfig = .{
        .wal = .{ .directory_keyring = .{ .owner = "fixture-group197-replica3-consensus", .keyring_path = key } },
        .managed_row_log = true,
        .applied_watermark_persist_interval = 0,
    };
    const Fixture = struct {
        fn status(wal: *const WalReplicaState) raft_engine.core.Status {
            return .{
                .id = owner.node,
                .group_id = owner.group_id,
                .hard = wal.store.hard_state,
                .soft = .{ .leader_id = 1 },
                .conf_state = wal.store.conf_state,
                .last_index = wal.durable_last_index,
                .applied_index = wal.completedAppliedIndex(),
            };
        }

        fn enterJoint(wal: *WalReplicaState, old: []u64, next: []u64, enter: []u8) !void {
            try wal.seedMembershipIfEmpty(old, &.{4});
            try wal.groupStorage().persistReady(owner.group_id, .{
                .hard_state = .{ .current_term = 7, .commit_index = 2 },
                .entries = &.{ .{ .term = 7, .index = 1, .entry_type = .conf_change_v2, .data = enter }, .{ .term = 7, .index = 2 } },
                .conf_state = .{ .voters = next, .voters_outgoing = old },
            });
            try wal.setAppliedIndex(2);
        }

        fn leaveJoint(wal: *WalReplicaState, next: []u64, leave: []u8) !void {
            try wal.groupStorage().persistReady(owner.group_id, .{
                .hard_state = .{ .current_term = 8, .commit_index = 4 },
                .entries = &.{ .{ .term = 8, .index = 3, .entry_type = .conf_change_v2, .data = leave }, .{ .term = 8, .index = 4 } },
                .conf_state = .{ .voters = next },
            });
            try wal.setAppliedIndex(4);
        }
    };
    var old = [_]u64{ 1, 2, 3 };
    var next = [_]u64{ 1, 2, 4 };
    var changes = [_]raft_engine.core.ConfChangeSingle{
        .{ .change_type = .add_node, .node_id = 4 },
        .{ .change_type = .remove_node, .node_id = 3 },
    };
    const enter = try (raft_engine.core.ConfChangeV2{ .transition = .joint_explicit, .changes = &changes }).encode(a);
    defer a.free(enter);
    const leave = try (raft_engine.core.ConfChangeV2{}).encode(a);
    defer a.free(leave);
    if (recover) {
        {
            var wal = try WalReplicaState.init(a, layout, options);
            defer wal.deinit();
            wal.bindPlacement(owner);
            try Fixture.enterJoint(&wal, &old, &next, enter);
            var unbound = owner;
            unbound.generation = 0;
            wal.bindPlacement(unbound);
            try t.expectError(error.PlacementIdentityMismatch, wal.pinManagedJoint(Fixture.status(&wal), unbound));
            wal.bindPlacement(owner);
            try wal.pinManagedJoint(Fixture.status(&wal), owner);
            const lsn = wal.wal.lastLsn();
            try wal.pinManagedJoint(Fixture.status(&wal), owner);
            try t.expectEqual(lsn, wal.wal.lastLsn());
        }
        {
            // Replay just the encrypted deltas, resume while joint, and
            // leave under the next term without taking a checkpoint.
            var wal = try WalReplicaState.init(a, layout, options);
            defer wal.deinit();
            try t.expect(wal.managed_joint != null);
            wal.bindPlacement(owner);
            const lsn = wal.wal.lastLsn();
            try wal.pinManagedJoint(Fixture.status(&wal), owner);
            try t.expectEqual(lsn, wal.wal.lastLsn());
            try Fixture.leaveJoint(&wal, &next, leave);
            try t.expect(try wal.ensureDurablyAppliedThrough(8, 4));
            try t.expectError(error.MembershipEntryUnavailable, wal.pinManagedJoint(Fixture.status(&wal), owner));
        }
        // The first pass reads the delta. Each following pass reads only
        // the latest folded image, after older WAL records were truncated.
        for (0..3) |pass| {
            var wal = try WalReplicaState.init(a, layout, options);
            defer wal.deinit();
            const status = Fixture.status(&wal);
            var stale = owner;
            stale.generation += 1;
            wal.bindPlacement(stale);
            try t.expectError(error.PlacementIdentityMismatch, wal.committedMembershipPair(status, stale, 3));
            stale = owner;
            stale.replica += 1;
            wal.bindPlacement(stale);
            try t.expectError(error.PlacementIdentityMismatch, wal.committedMembershipPair(status, stale, 3));
            wal.bindPlacement(owner);
            try t.expect(wal.observed_joint == null);
            try t.expectError(error.MembershipEntryUnavailable, wal.committedPlacementAt(status, owner, 3));
            try t.expectError(error.MembershipEntryUnavailable, wal.committedMembershipPair(status, owner, 4));
            const pair = try wal.committedMembershipPair(status, owner, 3);
            try t.expectEqualSlices(u64, &old, pair.joint.outgoing);
            try t.expectEqualSlices(u64, &next, pair.stable.voters);
            try t.expectEqual(@as(u64, 1), pair.joint.membership_index);
            try t.expectEqual(@as(u64, 2), pair.joint.applied_index);
            try t.expectEqual(@as(u64, 3), pair.stable.membership_index);
            try t.expectEqual(@as(u64, 7), pair.joint_term);
            try t.expectEqual(@as(u64, 8), pair.exit_term);
            var changed = wal.managed_joint.?;
            changed.term += 1;
            try t.expectError(error.MembershipEntryUnavailable, wal.validateManagedJoint(changed));
            if (pass < 2) {
                try wal.persistCheckpoint();
            } else {
                const image = (try wal.encodeCheckpoint(.{ .index = 4, .term = 8, .conf_state = status.conf_state }, 4, null)).?;
                defer a.free(image.bytes);
                try t.expectEqual(wal.row_decoder_floor.checkpointVersion(), std.mem.readInt(u32, image.bytes[4..8], .little));
            }
        }
        var ordinary = options;
        ordinary.managed_row_log = false;
        try t.expectError(error.InvalidReplicaState, WalReplicaState.init(a, layout, ordinary));
        return;
    }
    {
        // The observed rosters alone can also come from a seed. Even with
        // completed, durable progress they cannot stand in for log entries.
        const root = try std.fs.path.join(a, &.{ std.fs.path.dirname(key).?, "seeded" });
        defer a.free(root);
        var seeded = try storage_mod.ReplicaPathLayout.initForReplica(a, root, owner.group_id, owner.replica);
        defer seeded.deinit(a);
        var wal = try WalReplicaState.init(a, seeded, options);
        defer wal.deinit();
        wal.bindPlacement(owner);
        try wal.groupStorage().persistReady(owner.group_id, .{
            .hard_state = .{ .current_term = 7, .commit_index = 1 },
            .entries = &.{.{ .term = 7, .index = 1 }},
            .conf_state = .{ .voters = &next, .voters_outgoing = &old },
        });
        try wal.setAppliedIndex(1);
        try t.expect(wal.observed_joint != null);
        try t.expectError(error.MembershipEntryUnavailable, wal.pinManagedJoint(Fixture.status(&wal), owner));
        try wal.groupStorage().persistReady(owner.group_id, .{
            .hard_state = .{ .current_term = 7, .commit_index = 2 },
            .entries = &.{.{ .term = 7, .index = 2 }},
            .conf_state = .{ .voters = &next },
        });
        try wal.setAppliedIndex(2);
        try t.expect(try wal.ensureDurablyAppliedThrough(7, 2));
        try t.expectError(error.MembershipEntryUnavailable, wal.committedMembershipPair(Fixture.status(&wal), owner, 2));
    }
    {
        var wal = try WalReplicaState.init(a, layout, options);
        defer wal.deinit();
        wal.bindPlacement(owner);
        try Fixture.enterJoint(&wal, &old, &next, enter);
        try Fixture.leaveJoint(&wal, &next, leave);
        try t.expectError(error.PlacementNotReady, wal.committedMembershipPair(Fixture.status(&wal), owner, 3));
        try t.expect(try wal.ensureDurablyAppliedThrough(8, 4));
        const status = Fixture.status(&wal);
        const pair = try wal.committedMembershipPair(status, owner, 3);
        try t.expectEqualDeep(try wal.committedPlacementAt(status, owner, 3), pair.joint);
        try t.expectEqualDeep(try wal.committedPlacementAt(status, owner, 0), pair.stable);
        try t.expectEqualSlices(u64, &old, pair.joint.outgoing);
        try t.expectEqualSlices(u64, &next, pair.joint.voters);
        try t.expectEqualSlices(u64, &next, pair.stable.voters);
        try t.expectEqual(@as(usize, 0), pair.stable.outgoing.len);
        try t.expectEqual(@as(u64, 7), pair.joint_term);
        try t.expectEqual(@as(u64, 8), pair.exit_term);
        try t.expectEqual(@as(u64, 1), pair.joint.membership_index);
        try t.expectEqual(@as(u64, 2), pair.joint.applied_index);
        try t.expectEqual(@as(u64, 3), pair.stable.membership_index);
        try t.expectEqual(@as(u64, 4), pair.stable.applied_index);
        try t.expectError(error.MembershipEntryUnavailable, wal.committedMembershipPair(status, owner, 4));
        try t.expectError(error.MembershipEntryUnavailable, wal.committedMembershipPair(status, owner, 0));
        var stale = owner;
        stale.generation += 1;
        try t.expectError(error.PlacementIdentityMismatch, wal.committedMembershipPair(status, stale, 3));
        stale = owner;
        stale.group_id += 1;
        try t.expectError(error.PlacementIdentityMismatch, wal.committedMembershipPair(status, stale, 3));

        // Ordinary placement still reports the last committed entry. A
        // pending change prevents the stronger handoff from proceeding.
        try wal.groupStorage().persistReady(owner.group_id, .{
            .entries = &.{.{ .term = 8, .index = 5, .entry_type = .conf_change_v2, .data = enter }},
        });
        const pending = Fixture.status(&wal);
        try t.expectEqual(@as(u64, 3), (try wal.committedPlacementAt(pending, owner, 0)).membership_index);
        try t.expectError(error.PlacementNotReady, wal.committedMembershipPair(pending, owner, 3));
        try wal.flushForShutdown();
    }
    // A stable roster and the original log are insufficient after restart.
    var reopened = try WalReplicaState.init(a, layout, options);
    defer reopened.deinit();
    reopened.bindPlacement(owner);
    const cold = Fixture.status(&reopened);
    try t.expectEqualSlices(u64, &next, cold.conf_state.voters);
    try t.expectError(error.MembershipEntryUnavailable, reopened.committedMembershipPair(cold, owner, 3));
}

test "managed replica WAL requires the committed change to match both observed voter sets" {
    const t = std.testing;
    var old = [_]u64{ 1, 2, 3 };
    var next = [_]u64{ 1, 2, 4 };
    var joint: raft_engine.core.ConfState = .{ .voters = &next, .voters_outgoing = &old };
    var changes = [_]raft_engine.core.ConfChangeSingle{
        .{ .change_type = .remove_node, .node_id = 3 },
        .{ .change_type = .add_node, .node_id = 4 },
    };
    const change: raft_engine.core.ConfChangeV2 = .{ .transition = .joint_explicit, .changes = &changes };
    try WalReplicaState.requireJointReplacement(joint, change);
    changes[1].node_id = 5;
    try t.expectError(error.MembershipEntryUnavailable, WalReplicaState.requireJointReplacement(joint, change));
    changes[1].node_id = 4;
    changes[0].node_id = 2;
    try t.expectError(error.MembershipEntryUnavailable, WalReplicaState.requireJointReplacement(joint, change));
    changes[0].node_id = 3;
    joint.learners_next = old[2..];
    try t.expectError(error.MembershipEntryUnavailable, WalReplicaState.requireJointReplacement(joint, change));
    joint.learners_next = &.{};
    joint.voters_outgoing = &next;
    try t.expectError(error.MembershipEntryUnavailable, WalReplicaState.requireJointReplacement(joint, change));
}

test "managed replica WAL rejects an understated decoder floor even after entry replacement" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "wrap.json", .data =
        \\{"active":"a","keys":[{"id":"a","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });
    const key = try tmp.dir.realPathFileAlloc(io, "wrap.json", a);
    defer a.free(key);
    var layout = try storage_mod.ReplicaPathLayout.initForReplica(a, std.fs.path.dirname(key).?, 197, 3);
    defer layout.deinit(a);
    var config: WalReplicaStateConfig = .{
        .wal = .{ .directory_keyring = .{ .owner = "understated-conditional-consensus", .keyring_path = key } },
        .checkpoint_replay_records_threshold = 0,
        .checkpoint_replay_bytes_threshold = 0,
    };
    {
        var old = try WalReplicaState.init(a, layout, config);
        defer old.deinit();
        try old.groupStorage().persistReady(197, .{
            .hard_state = .{ .current_term = 2, .voted_for = 3, .commit_index = 0 },
            .entries = &.{.{ .term = 2, .index = 1, .data = @constCast("AFMLACT2") }},
        });
        try old.groupStorage().persistReady(197, .{
            .hard_state = .{ .current_term = 3, .voted_for = 3, .commit_index = 0 },
            .entries = &.{.{ .term = 3, .index = 1 }},
        });
        try std.testing.expect(old.row_decoder_floor == .ordinary);
    }
    config.managed_row_log = true;
    for (0..2) |_| try std.testing.expectError(error.InvalidReplicaState, WalReplicaState.init(a, layout, config));
}

test "wal replica state defaults to lsm backend" {
    try std.testing.expectEqual(wal_mod.StorageBackend.lsm, ((WalReplicaStateConfig{}).wal).resolvedBackend());
}

test "wal replica state streaming replay keeps return guards and seals authoritative" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/wal-return", .{tmp.sub_path});
    defer alloc.free(root);
    var layout = try storage_mod.ReplicaPathLayout.initForReplica(alloc, root, 177, 3);
    defer layout.deinit(alloc);
    var state = try WalReplicaState.init(alloc, layout, .{});
    defer state.deinit();
    const guard: WalReplicaState.ReturnPrefix = WalReplicaState.return_guard_magic.* ++ @as([32]u8, @splat(1));
    var voters = [_]u64{ 3, 4, 5 };
    state.return_guard = .{
        .prefix = guard,
        .roster = .{ .group = 177, .voters = try alloc.dupe(u64, &voters) },
    };
    try std.testing.expectError(error.IncompleteHandoff, state.load());
    _ = try state.wal.append(&guard);
    try state.load();
    {
        const bound = state.return_guard;
        defer state.return_guard = bound;
        state.return_guard = null;
        try std.testing.expectError(error.RaftReplicaSealed, state.load());
        state.return_guard = bound;
        state.return_guard.?.prefix[guard.len - 1] = 2;
        try std.testing.expectError(error.ConflictingHandoff, state.load());
    }

    try state.store.applySnapshot(.{ .metadata = .{ .index = 1, .term = 9, .conf_state = .{ .voters = &voters } } });
    state.store.setHardState(.{ .current_term = 9, .commit_index = 1 });
    state.applied_index = 1;
    state.completed_applied_index = 1;
    const image = (try state.encodeCheckpoint(null, null, null)).?.bytes;
    defer alloc.free(image);
    _ = try state.wal.append(image);
    state.store.deinit();
    state.store = raft_engine.core.MemoryStorage.init(alloc);
    try state.load();
    try std.testing.expectEqual(@as(u64, 9), state.store.hard_state.current_term);

    // A later matching image must not hide an intervening unguarded one.
    _ = try state.wal.append(image[guard.len..]);
    _ = try state.wal.append(image);
    try std.testing.expectError(error.ConflictingHandoff, state.load());
}

test "wal replica state streams past a superseded log before truncation" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/wal-stream", .{tmp.sub_path});
    defer alloc.free(root);
    var layout = try storage_mod.ReplicaPathLayout.initForReplica(alloc, root, 177, 3);
    defer layout.deinit(alloc);
    var state = try WalReplicaState.init(alloc, layout, .{});
    defer state.deinit();
    const obsolete = try alloc.alloc(u8, 128 * 1024);
    defer alloc.free(obsolete);
    @memset(obsolete, 0);
    _ = try state.wal.append(obsolete);
    state.store.setHardState(.{ .current_term = 13 });
    const image = (try state.encodeCheckpoint(null, null, null)).?.bytes;
    defer alloc.free(image);
    _ = try state.wal.append(image);
    state.store.setHardState(.{});
    // The previous full-log allocation would fail before seeing the image.
    var scratch: [16384]u8 = undefined;
    var small = std.heap.FixedBufferAllocator.init(&scratch);
    const original = state.alloc;
    state.alloc = small.allocator();
    defer state.alloc = original;
    try state.load();
    try std.testing.expectEqual(@as(u64, 13), state.store.hard_state.current_term);
    try std.testing.expectEqual(@as(usize, 0), state.stats.replayed_delta_records);
}

test "wal replica state admits the exact checkpoint suffix before copying payloads" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/wal-budget", .{tmp.sub_path});
    defer alloc.free(root);
    var layout = try storage_mod.ReplicaPathLayout.initForReplica(alloc, root, 177, 3);
    defer layout.deinit(alloc);
    var state = try WalReplicaState.init(alloc, layout, .{});
    defer state.deinit();
    const payload = try alloc.alloc(u8, 65536);
    defer alloc.free(payload);
    @memset(payload, 7);
    try state.store.append(&.{
        .{ .term = 1, .index = 1, .entry_type = .normal, .data = payload },
        .{ .term = 1, .index = 2, .entry_type = .normal, .data = @constCast("suffix") },
    });
    const bytes = (try state.encodeCheckpoint(null, null, null)).?.bytes;
    defer alloc.free(bytes);
    const need = bytes.len + @sizeOf(WalReplicaState.AppendTask);
    var admission = storage_iface.PersistenceAdmission{ .max_bytes = need - 1 };
    {
        // A payload clone or full checkpoint allocation would exhaust this.
        var scratch: [4096]u8 = undefined;
        var small = std.heap.FixedBufferAllocator.init(&scratch);
        const original = state.alloc;
        state.alloc = small.allocator();
        defer state.alloc = original;
        try std.testing.expect(try state.encodeCheckpoint(null, null, &admission) == null);
    }
    try std.testing.expectEqual(need, admission.observed_bytes);
    admission.max_bytes = need;
    const admitted = (try state.encodeCheckpoint(null, null, &admission)).?.bytes;
    defer alloc.free(admitted);
    try std.testing.expectEqualSlices(u8, bytes, admitted);
    const suffix = (try state.encodeCheckpoint(.{ .index = 1, .term = 1 }, 1, &admission)).?.bytes;
    defer alloc.free(suffix);
    try std.testing.expectEqual(suffix.len + @sizeOf(WalReplicaState.AppendTask), admission.observed_bytes);
    try std.testing.expect(suffix.len < 4096);
}

test "wal replica state persists ready updates across reopen" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/wal-replica", .{tmp.sub_path});
    defer std.testing.allocator.free(root);

    var layout = try storage_mod.ReplicaPathLayout.initForReplica(std.testing.allocator, root, 177, 3);
    defer layout.deinit(std.testing.allocator);

    {
        var state = try WalReplicaState.init(std.testing.allocator, layout, .{});
        defer state.deinit();

        var ready = raft_engine.core.Ready{};
        defer {
            raft_engine.core.types.freeEntries(std.testing.allocator, @constCast(ready.entries));
        }
        ready.hard_state = .{ .current_term = 2, .voted_for = 3, .commit_index = 1 };
        ready.conf_state = .{ .voters = @constCast((&[_]u64{ 1, 2, 3 })[0..]) };
        ready.entries = try std.testing.allocator.dupe(raft_engine.core.Entry, &[_]raft_engine.core.Entry{
            .{ .term = 2, .index = 1, .entry_type = .normal, .data = try std.testing.allocator.dupe(u8, "wal") },
        });
        try state.groupStorage().persistReady(177, ready);
    }

    {
        var reopened = try WalReplicaState.init(std.testing.allocator, layout, .{});
        defer reopened.deinit();
        var initial = try reopened.storage().initialState(std.testing.allocator);
        defer initial.deinit(std.testing.allocator);
        try std.testing.expectEqual(@as(u64, 2), initial.hard_state.current_term);
        try std.testing.expectEqual(@as(?u64, 3), initial.hard_state.voted_for);
        try std.testing.expectEqualSlices(u64, &.{ 1, 2, 3 }, initial.conf_state.voters);
        try std.testing.expectEqual(@as(u64, 1), try reopened.storage().lastIndex());
    }
}

test "wal replica state replays committed entries when append persisted before applied watermark" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/wal-append-before-apply", .{tmp.sub_path});
    defer std.testing.allocator.free(root);

    var layout = try storage_mod.ReplicaPathLayout.initForReplica(std.testing.allocator, root, 178, 3);
    defer layout.deinit(std.testing.allocator);

    {
        var state = try WalReplicaState.init(std.testing.allocator, layout, .{});
        defer state.deinit();

        var ready = raft_engine.core.Ready{};
        defer {
            raft_engine.core.types.freeEntries(std.testing.allocator, @constCast(ready.entries));
        }
        ready.hard_state = .{ .current_term = 3, .voted_for = 1, .commit_index = 2 };
        ready.entries = try std.testing.allocator.dupe(raft_engine.core.Entry, &[_]raft_engine.core.Entry{
            .{ .term = 3, .index = 1, .data = try std.testing.allocator.dupe(u8, "one") },
            .{ .term = 3, .index = 2, .data = try std.testing.allocator.dupe(u8, "two") },
        });
        try state.groupStorage().persistReady(178, ready);
    }

    {
        var reopened = try WalReplicaState.init(std.testing.allocator, layout, .{});
        defer reopened.deinit();
        try std.testing.expectEqual(@as(u64, 0), reopened.appliedIndex());

        var raw = try raft_engine.core.RawNode.init(std.testing.allocator, .{
            .id = 1,
            .group_id = 178,
            .peers = &.{1},
            .election_tick = 5,
            .heartbeat_tick = 1,
            .pre_vote = false,
            .check_quorum = true,
            .applied = reopened.appliedIndex(),
        }, reopened.storage());
        defer raw.deinit();

        try std.testing.expect(raw.hasReady());
        const rd = raw.ready();
        try std.testing.expectEqual(@as(usize, 2), rd.committed_entries.len);
        try std.testing.expectEqual(@as(u64, 1), rd.committed_entries[0].index);
        try std.testing.expectEqual(@as(u64, 2), rd.committed_entries[1].index);
    }
}

test "wal replica state persists snapshots across reopen" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/wal-replica", .{tmp.sub_path});
    defer std.testing.allocator.free(root);

    var layout = try storage_mod.ReplicaPathLayout.initForReplica(std.testing.allocator, root, 188, 4);
    defer layout.deinit(std.testing.allocator);

    {
        var state = try WalReplicaState.init(std.testing.allocator, layout, .{});
        defer state.deinit();

        var ready = raft_engine.core.Ready{};
        defer {
            if (ready.snapshot) |*snapshot| snapshot.deinit(std.testing.allocator);
        }
        ready.snapshot = .{
            .metadata = .{
                .index = 11,
                .term = 4,
                .conf_state = .{
                    .voters = try std.testing.allocator.dupe(u64, &.{ 1, 2 }),
                },
            },
            .data = try std.testing.allocator.dupe(u8, "snap"),
        };
        try state.groupStorage().persistReady(188, ready);
        try state.setConfState(.{ .voters = @constCast(&[_]u64{ 1, 4 }) });
        try state.persistCheckpoint();
    }

    {
        var reopened = try WalReplicaState.init(std.testing.allocator, layout, .{});
        defer reopened.deinit();
        const snapshot = try reopened.storage().snapshot(std.testing.allocator);
        defer {
            var owned = snapshot;
            owned.deinit(std.testing.allocator);
        }
        try std.testing.expectEqualSlices(u64, &.{ 1, 2 }, snapshot.metadata.conf_state.voters);
        try std.testing.expectEqualSlices(u64, &.{ 1, 4 }, reopened.store.conf_state.voters);
        try std.testing.expectEqual(@as(u64, 11), snapshot.metadata.index);
        try std.testing.expectEqualStrings("snap", snapshot.data);
    }
}

test "wal replica state starts Raft from bounded snapshot metadata after encrypted recovery" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "wrap", .data =
        \\{"active":"a","keys":[{"id":"a","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });
    const key_path = try tmp.dir.realPathFileAlloc(io, "wrap", a);
    defer a.free(key_path);
    const root = std.fs.path.dirname(key_path).?;
    var layout = try storage_mod.ReplicaPathLayout.initForReplica(a, root, 241, 2);
    defer layout.deinit(a);
    const owner = "raft/group241/replica2/consensus";
    const options: WalReplicaStateConfig = .{ .wal = .{ .directory_keyring = .{ .owner = owner, .keyring_path = key_path } } };
    const body = try a.alloc(u8, 256 << 10);
    defer a.free(body);
    @memset(body, 0x5a);
    {
        var state = try WalReplicaState.init(a, layout, options);
        defer state.deinit();
        try state.groupStorage().persistReady(241, .{
            .hard_state = .{ .current_term = 4, .commit_index = 7 },
            .snapshot = .{
                .metadata = .{ .index = 7, .term = 4, .conf_state = .{ .voters = @constCast(&[_]u64{ 1, 2 }) } },
                .data = body,
            },
        });
        try state.setAppliedIndex(7);
    }
    {
        var recovered = try WalReplicaState.init(a, layout, options);
        defer recovered.deinit();
        const storage = recovered.storage();
        // The WAL owner has already authenticated the image. Neither log
        // initialization nor membership replay should ask for its bytes.
        var bounded = storage.vtable.*;
        bounded.snapshot = struct {
            fn reject(_: *anyopaque, _: std.mem.Allocator) anyerror!raft_engine.core.types.Snapshot {
                return error.UnexpectedSnapshotRead;
            }
        }.reject;
        var room: [16 << 10]u8 = undefined;
        var small = std.heap.FixedBufferAllocator.init(&room);
        var raw = try raft_engine.core.RawNode.init(small.allocator(), .{
            .id = 2,
            .group_id = 241,
            .peers = &.{ 1, 2 },
            .election_tick = 5,
            .heartbeat_tick = 1,
            .applied = recovered.appliedIndex(),
        }, .{ .ptr = storage.ptr, .vtable = &bounded });
        defer raw.deinit();
        try std.testing.expectEqual(7, raw.raft.log.applied);
        try std.testing.expectEqual(7, raw.raft.log.committed);
        try std.testing.expectEqual(4, raw.raft.log.snapshot_term);
        try std.testing.expectEqualSlices(u64, &.{ 1, 2 }, raw.raft.conf_state.voters);

        // Explicit payload readers still receive the complete decrypted image.
        var full = try storage.snapshot(a);
        defer full.deinit(a);
        try std.testing.expectEqualSlices(u8, body, full.data);
    }
    // Metadata cannot substitute for a missing file on the next cold open.
    snapshot_payload_store.delete(a, io, layout.snapshot_dir, 7, 4);
    try std.testing.expectError(error.FileNotFound, WalReplicaState.init(a, layout, options));
}

test "wal replica snapshot retention requires checkpoint publication and survives supersession" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/wal-retained", .{tmp.sub_path});
    defer alloc.free(root);
    var layout = try storage_mod.ReplicaPathLayout.initForReplica(alloc, root, 194, 4);
    defer layout.deinit(alloc);
    const old: SnapshotIdentity = .{ .index = 5, .term = 2 };
    const next: SnapshotIdentity = .{ .index = 6, .term = 3 };
    const reference: [32]u8 = @splat(7);
    {
        var state = try WalReplicaState.init(alloc, layout, .{});
        defer state.deinit();
        try std.testing.expectError(error.SnapshotNotPublished, state.retainPublishedSnapshot(old, reference));
        try state.groupStorage().persistReady(194, .{ .snapshot = .{ .metadata = .{ .index = old.index, .term = old.term }, .data = @constCast("old") } });
        state.prepared_snapshot_receipt = try snapshot_payload_store.writeWithReceipt(alloc, std.testing.io, layout.snapshot_dir, next.index, next.term, "next");
        try state.store.applySnapshot(.{ .metadata = .{ .index = next.index, .term = next.term } });
        {
            var failing = std.testing.FailingAllocator.init(alloc, .{ .fail_index = 0 });
            state.alloc = failing.allocator();
            defer state.alloc = alloc;
            try std.testing.expectError(error.OutOfMemory, state.persistCheckpoint());
        }
        try std.testing.expectError(error.SnapshotNotPublished, state.retainPublishedSnapshot(next, @splat(8)));
        try std.testing.expectError(error.SnapshotNotPublished, state.storage().snapshotMetadata(alloc));
        var retained = try state.retainPublishedSnapshot(old, reference);
        defer retained.deinit(alloc);
        // Maintenance publication never overlaps a pending async append.
        state.append_in_progress = true;
        try std.testing.expectError(error.ReplicaPersistenceBusy, state.retainPublishedSnapshot(old, reference));
        try std.testing.expectError(error.ReplicaPersistenceBusy, state.storage().snapshotMetadata(alloc));
        try std.testing.expectError(error.SnapshotTemporarilyUnavailable, state.storage().snapshot(alloc));
        state.append_in_progress = false;
        try state.persistCheckpoint();
        try std.testing.expectError(error.SnapshotNotPublished, state.retainPublishedSnapshot(old, @splat(9)));
        try std.testing.expectError(error.SnapshotPayloadIdentityMismatch, state.retainPublishedSnapshot(next, reference));
        snapshot_payload_store.delete(alloc, std.testing.io, layout.snapshot_dir, old.index, old.term);
    }
    var reopened = try WalReplicaState.init(alloc, layout, .{});
    defer reopened.deinit();
    var current = try reopened.retainPublishedSnapshot(next, @splat(8));
    defer current.deinit(alloc);
    var recovered = try snapshot_payload_store.readRetained(alloc, std.testing.io, layout.snapshot_dir, reference, old);
    defer recovered.deinit(alloc);
    try snapshot_payload_store.releaseRetained(alloc, std.testing.io, layout.snapshot_dir, recovered);
    try snapshot_payload_store.releaseRetained(alloc, std.testing.io, layout.snapshot_dir, recovered);
    try snapshot_payload_store.releaseRetained(alloc, std.testing.io, layout.snapshot_dir, current);
}

test "wal replica state shares tracked durable cursor replacement with snapshot recovery" {
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();
    var attempted = false;
    try std.testing.expectError(error.FileNotFound, snapshot_files.replaceControl(io, tmp.dir, "generation/control", "first", &attempted));
    try std.testing.expect(!attempted);

    // A failed rename can have an uncertain outcome. A generation owner must
    // observe the selected generation before it can discard a prepared WAL.
    try tmp.dir.createDirPath(io, "generation");
    if (snapshot_files.replaceControl(io, tmp.dir, "generation", "first", &attempted)) |_| {
        return error.ExpectedReplacementFailure;
    } else |_| {}
    try std.testing.expect(attempted);
    var iter = tmp.dir.iterate();
    try std.testing.expectEqualStrings("generation", (try iter.next(io)).?.name);
    try std.testing.expect(try iter.next(io) == null);

    attempted = false;
    try snapshot_files.replaceControl(io, tmp.dir, "generation/control", "first", &attempted);
    try std.testing.expect(attempted);
    try snapshot_files.replaceControl(io, tmp.dir, "generation/control", "next", null);
    var buf: [16]u8 = undefined;
    try std.testing.expectEqualStrings("next", try tmp.dir.readFile(io, "generation/control", &buf));
    if (@import("builtin").os.tag != .windows) {
        const stat = try tmp.dir.statFile(io, "generation/control", .{ .follow_symlinks = false });
        try std.testing.expect(stat.permissions.toMode() & 0o077 == 0);
    }
}

test "wal replica state persists applied watermark in sidecar and replays only unapplied suffix" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/wal-applied-replay", .{tmp.sub_path});
    defer std.testing.allocator.free(root);

    var layout = try storage_mod.ReplicaPathLayout.initForReplica(std.testing.allocator, root, 189, 5);
    defer layout.deinit(std.testing.allocator);

    {
        var state = try WalReplicaState.init(std.testing.allocator, layout, .{});
        defer state.deinit();

        const snapshot_voters = try std.testing.allocator.dupe(u64, &.{1});
        defer std.testing.allocator.free(snapshot_voters);
        const snapshot_data = try std.testing.allocator.dupe(u8, "wal-snap");
        defer std.testing.allocator.free(snapshot_data);
        const ten_data = try std.testing.allocator.dupe(u8, "ten");
        defer std.testing.allocator.free(ten_data);
        const eleven_data = try std.testing.allocator.dupe(u8, "eleven");
        defer std.testing.allocator.free(eleven_data);

        try state.groupStorage().persistReady(189, .{
            .hard_state = .{ .current_term = 4, .voted_for = 1, .commit_index = 11 },
            .snapshot = .{
                .metadata = .{
                    .index = 9,
                    .term = 4,
                    .conf_state = .{ .voters = snapshot_voters },
                },
                .data = snapshot_data,
            },
            .entries = &.{
                .{ .term = 4, .index = 10, .data = ten_data },
                .{ .term = 4, .index = 11, .data = eleven_data },
            },
        });
        try state.setAppliedIndex(10);
        if (@import("builtin").os.tag != .windows) {
            const stat = try std.Io.Dir.cwd().statFile(std.testing.io, state.applied_watermark_path, .{ .follow_symlinks = false });
            try std.testing.expect(stat.permissions.toMode() & 0o077 == 0);
        }
    }

    {
        var reopened = try WalReplicaState.init(std.testing.allocator, layout, .{});
        defer reopened.deinit();
        try std.testing.expectEqual(@as(u64, 10), reopened.appliedIndex());

        var raw = try raft_engine.core.RawNode.init(std.testing.allocator, .{
            .id = 1,
            .group_id = 189,
            .peers = &.{1},
            .election_tick = 5,
            .heartbeat_tick = 1,
            .pre_vote = false,
            .check_quorum = true,
            .applied = reopened.appliedIndex(),
        }, reopened.storage());
        defer raw.deinit();

        try std.testing.expect(raw.hasReady());
        const rd = raw.ready();
        try std.testing.expectEqual(@as(usize, 1), rd.committed_entries.len);
        try std.testing.expectEqual(@as(u64, 11), rd.committed_entries[0].index);
        try std.testing.expectEqualStrings("eleven", rd.committed_entries[0].data);
    }
}

test "wal replica completion survives checkpoint and pending snapshot reopen" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/completed-wal", .{tmp.sub_path});
    defer alloc.free(root);
    var layout = try storage_mod.ReplicaPathLayout.initForReplica(alloc, root, 79, 4);
    defer layout.deinit(alloc);
    const cfg = WalReplicaStateConfig{ .checkpoint_replay_records_threshold = 1 };
    {
        var state = try WalReplicaState.init(alloc, layout, cfg);
        defer state.deinit();
        try state.groupStorage().persistReady(79, .{
            .hard_state = .{ .current_term = 2, .commit_index = 5 },
            .snapshot = .{ .metadata = .{ .index = 5, .term = 2 }, .data = @constCast("five") },
        });
        try state.setAppliedIndex(5);
        try state.groupStorage().persistReady(79, .{
            .hard_state = .{ .current_term = 2, .commit_index = 10 },
            .snapshot = .{ .metadata = .{ .index = 10, .term = 2 }, .data = @constCast("ten") },
        });
        try std.testing.expectEqual(@as(u64, 10), state.appliedIndex());
        try std.testing.expectEqual(@as(u64, 5), state.completedAppliedIndex());
    }
    {
        var state = try WalReplicaState.init(alloc, layout, cfg);
        defer state.deinit();
        try std.testing.expectEqual(@as(u64, 5), state.completedAppliedIndex());
        const writes = state.statsSnapshot().applied_index_persist_calls;
        try state.setAppliedIndex(10);
        try std.testing.expectEqual(writes + 1, state.statsSnapshot().applied_index_persist_calls);
    }
    {
        var state = try WalReplicaState.init(alloc, layout, cfg);
        defer state.deinit();
        try std.testing.expectEqual(@as(u64, 10), state.completedAppliedIndex());
        try state.persistCheckpoint();
        // Checkpoint remains authoritative even without the optional batched
        // watermark file, as after WAL compaction or a stale sidecar.
        try std.Io.Dir.cwd().deleteFile(std.testing.io, state.applied_watermark_path);
    }
    var state = try WalReplicaState.init(alloc, layout, cfg);
    defer state.deinit();
    try std.testing.expectEqual(@as(u64, 10), state.completedAppliedIndex());
}

test "wal replica completion never infers native completion from legacy watermark" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/legacy-completed-wal", .{tmp.sub_path});
    defer alloc.free(root);
    var layout = try storage_mod.ReplicaPathLayout.initForReplica(alloc, root, 79, 4);
    defer layout.deinit(alloc);
    {
        var state = try WalReplicaState.init(alloc, layout, .{});
        defer state.deinit();
        try state.groupStorage().persistReady(79, .{
            .hard_state = .{ .current_term = 2, .commit_index = 1 },
            .entries = &.{.{ .term = 2, .index = 1, .data = @constCast("one") }},
        });
        var legacy: [20]u8 = undefined;
        std.mem.writeInt(u32, legacy[0..4], applied_watermark_magic, .little);
        std.mem.writeInt(u32, legacy[4..8], 2, .little);
        std.mem.writeInt(u64, legacy[8..16], 1, .little);
        std.mem.writeInt(u32, legacy[16..20], Crc32.hash(legacy[0..16]), .little);
        try snapshot_files.replaceControl(std.testing.io, .cwd(), state.applied_watermark_path, &legacy, null);
    }
    var state = try WalReplicaState.init(alloc, layout, .{});
    defer state.deinit();
    try std.testing.expectEqual(@as(u64, 1), state.appliedIndex());
    try std.testing.expectEqual(@as(u64, 0), state.completedAppliedIndex());
}

test "wal replica state tracks persist reasons separately" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/wal-stats", .{tmp.sub_path});
    defer std.testing.allocator.free(root);

    var layout = try storage_mod.ReplicaPathLayout.initForReplica(std.testing.allocator, root, 190, 6);
    defer layout.deinit(std.testing.allocator);

    var state = try WalReplicaState.init(std.testing.allocator, layout, .{});
    defer state.deinit();

    const one_data = try std.testing.allocator.dupe(u8, "one");
    defer std.testing.allocator.free(one_data);
    try state.groupStorage().persistReady(190, .{
        .hard_state = .{ .current_term = 2, .voted_for = 1, .commit_index = 1 },
        .entries = &.{
            .{ .term = 2, .index = 1, .data = one_data },
        },
    });
    try state.setAppliedIndex(1);

    const stats = state.statsSnapshot();
    try std.testing.expectEqual(@as(u64, 1), stats.persist_ready_calls);
    try std.testing.expectEqual(@as(u64, 1), stats.ready_persist_calls);
    try std.testing.expectEqual(@as(u64, 1), stats.applied_index_updates);
    try std.testing.expectEqual(@as(u64, 1), stats.applied_index_persist_calls);
    try std.testing.expect(stats.persist_ns > 0);
    try std.testing.expect(stats.encode_ns > 0);
    try std.testing.expect(stats.wal_append_ns > 0);
    try std.testing.expect(stats.encoded_bytes > 0);
    try std.testing.expect(stats.applied_watermark_persist_ns > 0);
    try std.testing.expectEqual(@as(u64, applied_watermark_payload_len), stats.applied_watermark_bytes);
}

test "wal replica state rejects corrupt or oversized applied watermark sidecars" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/wal-watermark-integrity", .{tmp.sub_path});
    defer std.testing.allocator.free(root);
    var layout = try storage_mod.ReplicaPathLayout.initForReplica(std.testing.allocator, root, 208, 14);
    defer layout.deinit(std.testing.allocator);

    {
        var state = try WalReplicaState.init(std.testing.allocator, layout, .{
            .applied_watermark_persist_interval = 1,
        });
        defer state.deinit();
        const data = try std.testing.allocator.dupe(u8, "one");
        defer std.testing.allocator.free(data);
        try state.groupStorage().persistReady(208, .{
            .hard_state = .{ .current_term = 2, .voted_for = 1, .commit_index = 1 },
            .entries = &.{.{ .term = 2, .index = 1, .data = data }},
        });
        try state.setAppliedIndex(1);
    }

    const path = try std.fmt.allocPrint(std.testing.allocator, "{s}/applied-watermark.bin", .{layout.log_dir});
    defer std.testing.allocator.free(path);
    const payload = try std.Io.Dir.cwd().readFileAlloc(
        std.testing.io,
        path,
        std.testing.allocator,
        .limited(applied_watermark_payload_len + 1),
    );
    defer std.testing.allocator.free(payload);
    payload[8] ^= 0x40;
    try std.Io.Dir.cwd().writeFile(std.testing.io, .{ .sub_path = path, .data = payload });
    try std.testing.expectError(
        error.InvalidReplicaState,
        WalReplicaState.init(std.testing.allocator, layout, .{}),
    );

    payload[8] ^= 0x40;
    const oversized = try std.testing.allocator.alloc(u8, payload.len + 1);
    defer std.testing.allocator.free(oversized);
    @memcpy(oversized[0..payload.len], payload);
    oversized[payload.len] = 0;
    try std.Io.Dir.cwd().writeFile(std.testing.io, .{ .sub_path = path, .data = oversized });
    try std.testing.expectError(
        error.InvalidReplicaState,
        WalReplicaState.init(std.testing.allocator, layout, .{}),
    );
}

test "wal replica state checkpoints and compacts delta records when replay debt crosses threshold" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/wal-checkpoint-compact", .{tmp.sub_path});
    defer std.testing.allocator.free(root);

    var layout = try storage_mod.ReplicaPathLayout.initForReplica(std.testing.allocator, root, 191, 7);
    defer layout.deinit(std.testing.allocator);

    {
        var state = try WalReplicaState.init(std.testing.allocator, layout, .{
            .checkpoint_replay_records_threshold = 2,
            .checkpoint_replay_bytes_threshold = 0,
        });
        defer state.deinit();

        const one_data = try std.testing.allocator.dupe(u8, "one");
        defer std.testing.allocator.free(one_data);
        try state.groupStorage().persistReady(191, .{
            .hard_state = .{ .current_term = 2, .voted_for = 1, .commit_index = 1 },
            .entries = &.{.{ .term = 2, .index = 1, .data = one_data }},
        });
        try state.setAppliedIndex(1);

        const two_data = try std.testing.allocator.dupe(u8, "two");
        defer std.testing.allocator.free(two_data);
        try state.groupStorage().persistReady(191, .{
            .hard_state = .{ .current_term = 2, .voted_for = 1, .commit_index = 2 },
            .entries = &.{.{ .term = 2, .index = 2, .data = two_data }},
        });
        try state.setAppliedIndex(2);

        const stats = state.statsSnapshot();
        try std.testing.expectEqual(@as(u64, 1), stats.checkpoint_persist_calls);
        try std.testing.expectEqual(@as(u64, 0), stats.replay_debt_records);
        try std.testing.expectEqual(@as(u64, 0), stats.replay_debt_bytes);

        const wal_entries = try state.wal.iterateFrom(std.testing.allocator, 1);
        defer {
            for (wal_entries) |entry| std.testing.allocator.free(@constCast(entry.data));
            std.testing.allocator.free(wal_entries);
        }
        try std.testing.expectEqual(@as(usize, 1), wal_entries.len);
    }

    {
        var reopened = try WalReplicaState.init(std.testing.allocator, layout, .{
            .checkpoint_replay_records_threshold = 2,
            .checkpoint_replay_bytes_threshold = 0,
        });
        defer reopened.deinit();
        try std.testing.expectEqual(@as(u64, 2), reopened.appliedIndex());
        try std.testing.expectEqual(@as(u64, 2), try reopened.storage().lastIndex());

        var raw = try raft_engine.core.RawNode.init(std.testing.allocator, .{
            .id = 1,
            .group_id = 191,
            .peers = &.{1},
            .election_tick = 5,
            .heartbeat_tick = 1,
            .pre_vote = false,
            .check_quorum = true,
            .applied = reopened.appliedIndex(),
        }, reopened.storage());
        defer raw.deinit();

        try std.testing.expect(!raw.hasReady());
    }
}

test "wal replica state async append publishes on completion and retirement preserves durable log" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/wal-async-append", .{tmp.sub_path});
    defer std.testing.allocator.free(root);
    var layout = try storage_mod.ReplicaPathLayout.initForReplica(std.testing.allocator, root, 192, 1);
    defer layout.deinit(std.testing.allocator);
    {
        var state = try WalReplicaState.init(std.testing.allocator, layout, .{
            .wal = .{ .backend = .lsm, .artificial_sync_delay_ns = 25 * std.time.ns_per_ms },
        });
        defer state.deinit();
        const begin = state.groupStorage().vtable.begin_ready.?;
        const operation = (try begin(&state, 192, .{
            .hard_state = .{ .current_term = 2, .voted_for = 1 },
            .entries = &.{.{ .term = 2, .index = 1, .data = @constCast("immutable") }},
        }, null)).?;
        try std.testing.expectEqual(@as(u64, 0), try state.storage().lastIndex());
        try std.testing.expectError(error.ReplicaPersistenceBusy, state.flushForShutdown());
        // Retirement joins I/O and publishes a completed append to the owner
        // before its shutdown checkpoint can supersede the WAL tail.
        operation.deinit();
        try std.testing.expectEqual(@as(u64, 1), try state.storage().lastIndex());
        try state.flushForShutdown();
    }
    {
        var state = try WalReplicaState.init(std.testing.allocator, layout, .{});
        defer state.deinit();
        try std.testing.expectEqual(@as(u64, 1), try state.storage().lastIndex());
        const entries = try state.storage().entries(std.testing.allocator, 1, 2, 0);
        defer raft_engine.core.types.freeEntries(std.testing.allocator, entries);
        try std.testing.expectEqualStrings("immutable", entries[0].data);
        const begin = state.groupStorage().vtable.begin_ready.?;
        const operation = (try begin(&state, 192, .{ .entries = &.{.{ .term = 2, .index = 2 }} }, null)).?;
        defer operation.deinit();
        const deadline = WalReplicaState.nowNs() + 5 * std.time.ns_per_s;
        while (!operation.isComplete() and WalReplicaState.nowNs() < deadline) {
            try std.testing.io.sleep(.fromNanoseconds(std.time.ns_per_ms), .awake);
        }
        try std.testing.expect(operation.isComplete());
        try std.testing.expectEqual(@as(u64, 1), try state.storage().lastIndex());
        try operation.complete();
        try operation.complete();
        try std.testing.expectEqual(@as(u64, 2), try state.storage().lastIndex());
    }
}

test "wal replica state proves supersession only for a committed replacement at the exact index" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const a = std.testing.allocator;
    const root = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/wal-replacement", .{tmp.sub_path});
    defer a.free(root);
    var layout = try storage_mod.ReplicaPathLayout.initForReplica(a, root, 193, 1);
    defer layout.deinit(a);
    const cfg = WalReplicaStateConfig{
        .checkpoint_replay_records_threshold = 0,
        .checkpoint_replay_bytes_threshold = 0,
        .applied_watermark_persist_interval = 1,
    };
    {
        var state = try WalReplicaState.init(a, layout, cfg);
        defer state.deinit();
        try state.groupStorage().persistReady(193, .{
            .hard_state = .{ .current_term = 4, .voted_for = 1, .commit_index = 1 },
            .entries = &.{ .{ .term = 4, .index = 1 }, .{ .term = 4, .index = 2, .data = @constCast("first") } },
        });
        try state.setAppliedIndex(1);
        try state.groupStorage().persistReady(193, .{
            .hard_state = .{ .current_term = 6, .voted_for = 2, .commit_index = 1 },
            .entries = &.{.{ .term = 6, .index = 2, .data = @constCast("replacement") }},
        });
        // A new term alone proves nothing about slot one. Even a durable
        // replacement at slot two could itself be overwritten before commit.
        try std.testing.expect(!state.confirmsProposalSuperseded(1, 4));
        try std.testing.expect(!state.confirmsProposalSuperseded(2, 4));
        try state.groupStorage().persistReady(193, .{
            .hard_state = .{ .current_term = 6, .voted_for = 2, .commit_index = 2 },
        });
        try std.testing.expect(!state.confirmsProposalSuperseded(2, 4));
        try state.setAppliedIndex(2);
        try std.testing.expect(state.confirmsProposalSuperseded(2, 4));
        try std.testing.expect(!state.confirmsProposalSuperseded(2, 6));
        try std.testing.expect(!state.confirmsProposalSuperseded(2, 7));
        try std.testing.expect(!state.confirmsProposalSuperseded(2, 0));
        try std.testing.expect(!state.confirmsProposalSuperseded(0, 4));
        try std.testing.expect(!state.confirmsProposalSuperseded(3, 4));
    }
    var recovered = try WalReplicaState.init(a, layout, cfg);
    defer recovered.deinit();
    try std.testing.expect(recovered.confirmsProposalSuperseded(2, 4));
    try std.testing.expect(!recovered.confirmsProposalSuperseded(1, 4));
    try std.testing.expect(try recovered.confirmsCommit(2, 6));
}

test "wal replica state commit-only Ready avoids sync and recovers only proven commit" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/wal-commit-only", .{tmp.sub_path});
    defer std.testing.allocator.free(root);
    var layout = try storage_mod.ReplicaPathLayout.initForReplica(std.testing.allocator, root, 193, 1);
    defer layout.deinit(std.testing.allocator);
    const cfg = WalReplicaStateConfig{
        .checkpoint_replay_records_threshold = 0,
        .checkpoint_replay_bytes_threshold = 0,
        .applied_watermark_persist_interval = 1,
    };
    {
        var state = try WalReplicaState.init(std.testing.allocator, layout, cfg);
        defer state.deinit();
        try state.groupStorage().persistReady(193, .{
            .hard_state = .{ .current_term = 3, .voted_for = 1 },
            .entries = &.{ .{ .term = 3, .index = 1 }, .{ .term = 3, .index = 2 } },
        });
        try std.testing.expect(!try state.confirmsCommit(1, 3));
        const before = state.wal.statsSnapshot();
        var diagnostics = storage_iface.ReadyPersistenceDiagnostics{};
        try state.groupStorage().persistReadyWithDiagnostics(193, .{
            .hard_state = .{ .current_term = 3, .voted_for = 1, .commit_index = 1 },
        }, &diagnostics);
        try std.testing.expect(diagnostics.skipped_no_durable_state);
        try std.testing.expectEqual(before.physical_commits, state.wal.statsSnapshot().physical_commits);
        try std.testing.expectEqual(@as(u64, 1), state.stats.commit_only_ready_calls);
        try std.testing.expect(!try state.ensureDurablyAppliedThrough(3, 1));
        try std.testing.expect(try state.confirmsCommit(1, 3));
        try std.testing.expect(!try state.confirmsCommit(1, 2));
        try std.testing.expect(!try state.confirmsCommit(2, 3));
        try state.setAppliedIndex(1);
        try std.testing.expectEqual(@as(u64, 0), state.durable_hard_state.commit_index);
        try std.testing.expect(try state.ensureDurablyAppliedThrough(3, 1));
        try std.testing.expect(!try state.ensureDurablyAppliedThrough(3, 2));
        try std.testing.expect(!try state.ensureDurablyAppliedThrough(4, 1));
        // A crash loses an un-applied commit observation, but not application
        // completion. Neither mutation invokes graceful shutdown/checkpoint.
        try state.groupStorage().persistReady(193, .{
            .hard_state = .{ .current_term = 3, .voted_for = 1, .commit_index = 2 },
        });
    }
    {
        var state = try WalReplicaState.init(std.testing.allocator, layout, cfg);
        defer state.deinit();
        try std.testing.expect(try state.confirmsCommit(1, 3));
        try std.testing.expect(!try state.confirmsCommit(2, 3));
        try std.testing.expectEqual(@as(u64, 1), state.appliedIndex());
        try std.testing.expectEqual(@as(u64, 1), state.store.hard_state.commit_index);
        try std.testing.expectEqual(@as(u64, 2), try state.storage().lastIndex());
        var raw = try raft_engine.core.RawNode.init(std.testing.allocator, .{
            .id = 1,
            .group_id = 193,
            .peers = &.{1},
            .election_tick = 5,
            .heartbeat_tick = 1,
            .applied = state.appliedIndex(),
        }, state.storage());
        defer raw.deinit();
        try std.testing.expect(!raw.hasReady());
        // A new entry folds in the deferred cursor even without HardState in
        // the Ready; term and vote changes still require physical commits.
        try state.groupStorage().persistReady(193, .{ .entries = &.{.{ .term = 3, .index = 3 }} });
        const before = state.wal.statsSnapshot();
        try state.groupStorage().persistReady(193, .{ .hard_state = .{ .current_term = 4, .voted_for = 2, .commit_index = 1 } });
        try std.testing.expectEqual(before.physical_commits + 1, state.wal.statsSnapshot().physical_commits);
    }
    {
        var state = try WalReplicaState.init(std.testing.allocator, layout, cfg);
        defer state.deinit();
        try std.testing.expectEqual(@as(u64, 4), state.store.hard_state.current_term);
        try std.testing.expectEqual(@as(?u64, 2), state.store.hard_state.voted_for);
        try std.testing.expectEqual(@as(u64, 1), state.store.hard_state.commit_index);
        try std.testing.expectEqual(@as(u64, 3), try state.storage().lastIndex());
    }
}

test "wal replica state checkpoints when replay debt crosses byte threshold" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/wal-checkpoint-bytes", .{tmp.sub_path});
    defer std.testing.allocator.free(root);

    var layout = try storage_mod.ReplicaPathLayout.initForReplica(std.testing.allocator, root, 195, 11);
    defer layout.deinit(std.testing.allocator);

    var state = try WalReplicaState.init(std.testing.allocator, layout, .{
        .checkpoint_replay_records_threshold = 0,
        .checkpoint_replay_bytes_threshold = 1,
    });
    defer state.deinit();

    const payload = try std.testing.allocator.dupe(u8, "payload-large-enough-for-threshold");
    defer std.testing.allocator.free(payload);
    try state.groupStorage().persistReady(195, .{
        .hard_state = .{ .current_term = 2, .voted_for = 1, .commit_index = 1 },
        .entries = &.{.{ .term = 2, .index = 1, .data = payload }},
    });
    try state.setAppliedIndex(1);

    const stats = state.statsSnapshot();
    try std.testing.expectEqual(@as(u64, 1), stats.checkpoint_persist_calls);
    try std.testing.expectEqual(@as(u64, 0), stats.replay_debt_records);
    try std.testing.expectEqual(@as(u64, 0), stats.replay_debt_bytes);
}

test "wal replica state keeps replay debt bounded across repeated checkpoints" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/wal-bounded-replay-debt", .{tmp.sub_path});
    defer std.testing.allocator.free(root);

    var layout = try storage_mod.ReplicaPathLayout.initForReplica(std.testing.allocator, root, 197, 13);
    defer layout.deinit(std.testing.allocator);

    const cfg = WalReplicaStateConfig{
        .checkpoint_replay_records_threshold = 4,
        .checkpoint_replay_bytes_threshold = 0,
    };

    {
        var state = try WalReplicaState.init(std.testing.allocator, layout, cfg);
        defer state.deinit();

        var index: u64 = 1;
        while (index <= 20) : (index += 1) {
            const payload = try std.fmt.allocPrint(std.testing.allocator, "entry-{d}", .{index});
            defer std.testing.allocator.free(payload);
            try state.groupStorage().persistReady(197, .{
                .hard_state = .{ .current_term = 7, .voted_for = 1, .commit_index = index },
                .entries = &.{.{ .term = 7, .index = index, .data = payload }},
            });
            try state.setAppliedIndex(index);
        }

        const stats = state.statsSnapshot();
        try std.testing.expectEqual(@as(u64, 5), stats.checkpoint_persist_calls);
        try std.testing.expectEqual(@as(u64, 0), stats.replay_debt_records);
        try std.testing.expectEqual(@as(u64, 0), stats.replay_debt_bytes);

        const wal_entries = try state.wal.iterateFrom(std.testing.allocator, 1);
        defer {
            for (wal_entries) |entry| std.testing.allocator.free(@constCast(entry.data));
            std.testing.allocator.free(wal_entries);
        }
        try std.testing.expect(wal_entries.len <= 2);
    }

    {
        var reopened = try WalReplicaState.init(std.testing.allocator, layout, cfg);
        defer reopened.deinit();

        try std.testing.expectEqual(@as(u64, 20), reopened.appliedIndex());
        try std.testing.expectEqual(@as(u64, 20), try reopened.storage().lastIndex());

        const stats = reopened.statsSnapshot();
        try std.testing.expect(stats.replayed_delta_records <= 1);
        try std.testing.expect(stats.replay_debt_records <= 1);
    }
}

test "wal replica state batches applied watermark persistence between durable checkpoints" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const baseline = wal_mod.processWriteTotals().raft_incremental_syncs;
    const root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/wal-batched-watermark", .{tmp.sub_path});
    defer std.testing.allocator.free(root);

    var layout = try storage_mod.ReplicaPathLayout.initForReplica(std.testing.allocator, root, 199, 15);
    defer layout.deinit(std.testing.allocator);

    const cfg = WalReplicaStateConfig{
        .checkpoint_replay_records_threshold = 0,
        .checkpoint_replay_bytes_threshold = 0,
        .applied_watermark_persist_interval = 4,
    };

    {
        var state = try WalReplicaState.init(std.testing.allocator, layout, cfg);
        defer state.deinit();

        var index: u64 = 1;
        while (index <= 3) : (index += 1) {
            const payload = try std.fmt.allocPrint(std.testing.allocator, "entry-{d}", .{index});
            defer std.testing.allocator.free(payload);
            try state.groupStorage().persistReady(199, .{
                .hard_state = .{ .current_term = 9, .voted_for = 1, .commit_index = index },
                .entries = &.{.{ .term = 9, .index = index, .data = payload }},
            });
            try state.setAppliedIndex(index);
        }

        const stats = state.statsSnapshot();
        try std.testing.expectEqual(@as(u64, 3), stats.applied_index_updates);
        try std.testing.expectEqual(@as(u64, 1), stats.applied_index_persist_calls);
        try std.testing.expect(wal_mod.processWriteTotals().raft_incremental_syncs > baseline);
    }

    {
        var reopened = try WalReplicaState.init(std.testing.allocator, layout, cfg);
        defer reopened.deinit();

        try std.testing.expectEqual(@as(u64, 1), reopened.appliedIndex());
        try std.testing.expectEqual(@as(u64, 3), try reopened.storage().lastIndex());

        var raw = try raft_engine.core.RawNode.init(std.testing.allocator, .{
            .id = 1,
            .group_id = 199,
            .peers = &.{1},
            .election_tick = 5,
            .heartbeat_tick = 1,
            .pre_vote = false,
            .check_quorum = true,
            .applied = reopened.appliedIndex(),
        }, reopened.storage());
        defer raw.deinit();

        try std.testing.expect(raw.hasReady());
        const rd = raw.ready();
        try std.testing.expectEqual(@as(usize, 2), rd.committed_entries.len);
        try std.testing.expectEqual(@as(u64, 2), rd.committed_entries[0].index);
        try std.testing.expectEqual(@as(u64, 3), rd.committed_entries[1].index);

        try reopened.setAppliedIndex(3);
        try std.testing.expectEqual(@as(u64, 1), reopened.durableCompletedAppliedIndex());
        try std.testing.expect(try reopened.ensureDurablyAppliedThrough(9, 3));
        try std.testing.expectEqual(@as(u64, 3), reopened.durableCompletedAppliedIndex());
        const writes = reopened.statsSnapshot().applied_index_persist_calls;
        try std.testing.expect(try reopened.ensureDurablyAppliedThrough(9, 3));
        try std.testing.expectEqual(writes, reopened.statsSnapshot().applied_index_persist_calls);
    }

    {
        var reopened = try WalReplicaState.init(std.testing.allocator, layout, cfg);
        defer reopened.deinit();
        try std.testing.expectEqual(@as(u64, 3), reopened.durableCompletedAppliedIndex());
    }
}

test "wal replica state persists semantic compaction snapshot and preserves suffix" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/wal-applied-compaction", .{tmp.sub_path});
    defer std.testing.allocator.free(root);

    var layout = try storage_mod.ReplicaPathLayout.initForReplica(std.testing.allocator, root, 200, 16);
    defer layout.deinit(std.testing.allocator);

    const cfg = WalReplicaStateConfig{
        .checkpoint_replay_records_threshold = 0,
        .checkpoint_replay_bytes_threshold = 0,
        .applied_watermark_persist_interval = 64,
    };

    {
        var state = try WalReplicaState.init(std.testing.allocator, layout, cfg);
        defer state.deinit();

        var index: u64 = 1;
        while (index <= 8) : (index += 1) {
            const payload = try std.fmt.allocPrint(std.testing.allocator, "entry-{d}", .{index});
            defer std.testing.allocator.free(payload);
            try state.groupStorage().persistReady(200, .{
                .hard_state = .{ .current_term = 10, .voted_for = 1, .commit_index = index },
                .entries = &.{.{ .term = 10, .index = index, .data = payload }},
            });
            try state.setAppliedIndex(index);
        }

        try std.testing.expectEqual(@as(u64, 1), try state.storage().firstIndex());
        const snapshot_data = try std.testing.allocator.dupe(u8, "state-machine-8");
        defer std.testing.allocator.free(snapshot_data);
        try state.groupStorage().compactSnapshot(200, .{
            .metadata = .{
                .index = 8,
                .term = 10,
            },
            .data = snapshot_data,
        }, 6);

        const stats = state.statsSnapshot();
        try std.testing.expectEqual(@as(u64, 1), stats.storage_compactions);
        try std.testing.expectEqual(@as(u64, 6), stats.last_compacted_index);
        try std.testing.expectEqual(@as(u64, 1), stats.checkpoint_persist_calls);
        try std.testing.expectEqual(@as(u64, 0), stats.replay_debt_records);
        try std.testing.expectEqual(@as(u64, 7), try state.storage().firstIndex());
        try std.testing.expectEqual(@as(u64, 8), try state.storage().lastIndex());
        try std.testing.expectEqual(@as(usize, 0), state.store.snapshot_state.data.len);
        var snapshot = try state.storage().snapshot(std.testing.allocator);
        defer snapshot.deinit(std.testing.allocator);
        try std.testing.expectEqual(@as(u64, 8), snapshot.metadata.index);
        try std.testing.expectEqualStrings("state-machine-8", snapshot.data);
    }

    {
        var reopened = try WalReplicaState.init(std.testing.allocator, layout, cfg);
        defer reopened.deinit();

        try std.testing.expectEqual(@as(u64, 8), reopened.appliedIndex());
        try std.testing.expectEqual(@as(u64, 7), try reopened.storage().firstIndex());
        try std.testing.expectEqual(@as(u64, 8), try reopened.storage().lastIndex());
        try std.testing.expectEqual(@as(usize, 0), reopened.store.snapshot_state.data.len);
        var snapshot = try reopened.storage().snapshot(std.testing.allocator);
        defer snapshot.deinit(std.testing.allocator);
        try std.testing.expectEqual(@as(u64, 8), snapshot.metadata.index);
        try std.testing.expectEqualStrings("state-machine-8", snapshot.data);

        const stats = reopened.statsSnapshot();
        try std.testing.expectEqual(@as(u64, 6), stats.last_compacted_index);
        try std.testing.expectEqual(@as(u64, 0), stats.replayed_delta_records);
        try std.testing.expectEqual(@as(u64, 0), stats.replay_debt_records);
    }
}

test "wal replica state refuses a missing durable snapshot payload on reopen" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/missing-wal-snapshot", .{tmp.sub_path});
    defer std.testing.allocator.free(root);
    var layout = try storage_mod.ReplicaPathLayout.initForReplica(std.testing.allocator, root, 201, 16);
    defer layout.deinit(std.testing.allocator);
    const cfg = WalReplicaStateConfig{
        .checkpoint_replay_records_threshold = 0,
        .checkpoint_replay_bytes_threshold = 0,
    };

    {
        var state = try WalReplicaState.init(std.testing.allocator, layout, cfg);
        defer state.deinit();
        try state.groupStorage().persistReady(201, .{
            .snapshot = .{
                .metadata = .{ .index = 6, .term = 10 },
                .data = @constCast("durable-state"),
            },
        });
    }

    snapshot_payload_store.delete(std.testing.allocator, std.testing.io, layout.snapshot_dir, 6, 10);
    try std.testing.expectError(error.FileNotFound, WalReplicaState.init(std.testing.allocator, layout, cfg));
}

test "wal replica state reopens from full-image checkpoint plus newer delta tail" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/wal-mixed-checkpoint-tail", .{tmp.sub_path});
    defer std.testing.allocator.free(root);

    var layout = try storage_mod.ReplicaPathLayout.initForReplica(std.testing.allocator, root, 192, 8);
    defer layout.deinit(std.testing.allocator);

    {
        var state = try WalReplicaState.init(std.testing.allocator, layout, .{
            .checkpoint_replay_records_threshold = 0,
            .checkpoint_replay_bytes_threshold = 0,
        });
        defer state.deinit();

        const one_data = try std.testing.allocator.dupe(u8, "one");
        defer std.testing.allocator.free(one_data);
        try state.groupStorage().persistReady(192, .{
            .hard_state = .{ .current_term = 3, .voted_for = 1, .commit_index = 1 },
            .entries = &.{.{ .term = 3, .index = 1, .data = one_data }},
        });
        try state.setAppliedIndex(1);

        // Simulate an older full-image checkpoint written before the newer delta tail.
        try state.persist(.checkpoint);
        state.delta_records_since_checkpoint = 0;
        state.delta_bytes_since_checkpoint = 0;

        const two_data = try std.testing.allocator.dupe(u8, "two");
        defer std.testing.allocator.free(two_data);
        try state.groupStorage().persistReady(192, .{
            .hard_state = .{ .current_term = 3, .voted_for = 1, .commit_index = 2 },
            .entries = &.{.{ .term = 3, .index = 2, .data = two_data }},
        });
    }

    {
        var reopened = try WalReplicaState.init(std.testing.allocator, layout, .{
            .checkpoint_replay_records_threshold = 0,
            .checkpoint_replay_bytes_threshold = 0,
        });
        defer reopened.deinit();

        try std.testing.expectEqual(@as(u64, 1), reopened.appliedIndex());
        try std.testing.expectEqual(@as(u64, 2), try reopened.storage().lastIndex());

        const stats = reopened.statsSnapshot();
        try std.testing.expectEqual(@as(u64, 1), stats.replayed_delta_records);
        try std.testing.expect(stats.replayed_delta_bytes > 0);
        try std.testing.expectEqual(@as(u64, 1), stats.replay_debt_records);

        var raw = try raft_engine.core.RawNode.init(std.testing.allocator, .{
            .id = 1,
            .group_id = 192,
            .peers = &.{1},
            .election_tick = 5,
            .heartbeat_tick = 1,
            .pre_vote = false,
            .check_quorum = true,
            .applied = reopened.appliedIndex(),
        }, reopened.storage());
        defer raw.deinit();

        try std.testing.expect(raw.hasReady());
        const rd = raw.ready();
        try std.testing.expectEqual(@as(usize, 1), rd.committed_entries.len);
        try std.testing.expectEqual(@as(u64, 2), rd.committed_entries[0].index);
        try std.testing.expectEqualStrings("two", rd.committed_entries[0].data);
    }
}

test "wal replica state reopens from checkpoint when applied watermark sidecar is missing" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/wal-checkpoint-without-watermark", .{tmp.sub_path});
    defer std.testing.allocator.free(root);

    var layout = try storage_mod.ReplicaPathLayout.initForReplica(std.testing.allocator, root, 198, 14);
    defer layout.deinit(std.testing.allocator);

    {
        var state = try WalReplicaState.init(std.testing.allocator, layout, .{
            .checkpoint_replay_records_threshold = 0,
            .checkpoint_replay_bytes_threshold = 0,
        });
        defer state.deinit();

        const one_data = try std.testing.allocator.dupe(u8, "one");
        defer std.testing.allocator.free(one_data);
        const two_data = try std.testing.allocator.dupe(u8, "two");
        defer std.testing.allocator.free(two_data);

        try state.groupStorage().persistReady(198, .{
            .hard_state = .{ .current_term = 8, .voted_for = 1, .commit_index = 2 },
            .entries = &.{
                .{ .term = 8, .index = 1, .data = one_data },
                .{ .term = 8, .index = 2, .data = two_data },
            },
        });
        try state.setAppliedIndex(2);
        try state.persist(.checkpoint);
        state.delta_records_since_checkpoint = 0;
        state.delta_bytes_since_checkpoint = 0;
        try std.Io.Dir.cwd().deleteFile(state.io_impl.io(), state.applied_watermark_path);
    }

    {
        var reopened = try WalReplicaState.init(std.testing.allocator, layout, .{
            .checkpoint_replay_records_threshold = 0,
            .checkpoint_replay_bytes_threshold = 0,
        });
        defer reopened.deinit();

        try std.testing.expectEqual(@as(u64, 2), reopened.appliedIndex());
        try std.testing.expectEqual(@as(u64, 2), try reopened.storage().lastIndex());

        var raw = try raft_engine.core.RawNode.init(std.testing.allocator, .{
            .id = 1,
            .group_id = 198,
            .peers = &.{1},
            .election_tick = 5,
            .heartbeat_tick = 1,
            .pre_vote = false,
            .check_quorum = true,
            .applied = reopened.appliedIndex(),
        }, reopened.storage());
        defer raw.deinit();

        try std.testing.expect(!raw.hasReady());
    }
}

test "wal replica state reopens with applied watermark newer than checkpoint" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/wal-watermark-newer-than-checkpoint", .{tmp.sub_path});
    defer std.testing.allocator.free(root);

    var layout = try storage_mod.ReplicaPathLayout.initForReplica(std.testing.allocator, root, 196, 12);
    defer layout.deinit(std.testing.allocator);

    const cfg = WalReplicaStateConfig{
        .checkpoint_replay_records_threshold = 0,
        .checkpoint_replay_bytes_threshold = 0,
        .applied_watermark_persist_interval = 1,
    };

    {
        var state = try WalReplicaState.init(std.testing.allocator, layout, cfg);
        defer state.deinit();

        const one_data = try std.testing.allocator.dupe(u8, "one");
        defer std.testing.allocator.free(one_data);
        const two_data = try std.testing.allocator.dupe(u8, "two");
        defer std.testing.allocator.free(two_data);

        try state.groupStorage().persistReady(196, .{
            .hard_state = .{ .current_term = 6, .voted_for = 1, .commit_index = 2 },
            .entries = &.{
                .{ .term = 6, .index = 1, .data = one_data },
                .{ .term = 6, .index = 2, .data = two_data },
            },
        });
        try state.setAppliedIndex(1);
        try state.persist(.checkpoint);
        state.delta_records_since_checkpoint = 0;
        state.delta_bytes_since_checkpoint = 0;

        try state.setAppliedIndex(2);
    }

    {
        var reopened = try WalReplicaState.init(std.testing.allocator, layout, cfg);
        defer reopened.deinit();

        try std.testing.expectEqual(@as(u64, 2), reopened.appliedIndex());
        try std.testing.expectEqual(@as(u64, 2), try reopened.storage().lastIndex());

        const stats = reopened.statsSnapshot();
        try std.testing.expectEqual(@as(u64, 0), stats.replayed_delta_records);
        try std.testing.expectEqual(@as(u64, 0), stats.replay_debt_records);

        var raw = try raft_engine.core.RawNode.init(std.testing.allocator, .{
            .id = 1,
            .group_id = 196,
            .peers = &.{1},
            .election_tick = 5,
            .heartbeat_tick = 1,
            .pre_vote = false,
            .check_quorum = true,
            .applied = reopened.appliedIndex(),
        }, reopened.storage());
        defer raw.deinit();

        try std.testing.expect(!raw.hasReady());
    }
}

test "wal replica state stats report replay debt without checkpoint" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/wal-replay-debt-stats", .{tmp.sub_path});
    defer std.testing.allocator.free(root);

    var layout = try storage_mod.ReplicaPathLayout.initForReplica(std.testing.allocator, root, 193, 9);
    defer layout.deinit(std.testing.allocator);

    {
        var state = try WalReplicaState.init(std.testing.allocator, layout, .{
            .checkpoint_replay_records_threshold = 0,
            .checkpoint_replay_bytes_threshold = 0,
        });
        defer state.deinit();

        const one_data = try std.testing.allocator.dupe(u8, "one");
        defer std.testing.allocator.free(one_data);
        try state.groupStorage().persistReady(193, .{
            .hard_state = .{ .current_term = 4, .voted_for = 1, .commit_index = 1 },
            .entries = &.{.{ .term = 4, .index = 1, .data = one_data }},
        });

        const two_data = try std.testing.allocator.dupe(u8, "two");
        defer std.testing.allocator.free(two_data);
        try state.groupStorage().persistReady(193, .{
            .hard_state = .{ .current_term = 4, .voted_for = 1, .commit_index = 2 },
            .entries = &.{.{ .term = 4, .index = 2, .data = two_data }},
        });

        const live_stats = state.statsSnapshot();
        try std.testing.expectEqual(@as(u64, 2), live_stats.replay_debt_records);
        try std.testing.expect(live_stats.replay_debt_bytes > 0);
    }

    {
        var reopened = try WalReplicaState.init(std.testing.allocator, layout, .{
            .checkpoint_replay_records_threshold = 0,
            .checkpoint_replay_bytes_threshold = 0,
        });
        defer reopened.deinit();

        const stats = reopened.statsSnapshot();
        try std.testing.expectEqual(@as(u64, 2), stats.replayed_delta_records);
        try std.testing.expect(stats.replayed_delta_bytes > 0);
        try std.testing.expectEqual(@as(u64, 2), stats.replay_debt_records);
        try std.testing.expect(stats.replay_debt_bytes > 0);
    }
}

test "wal replica state keeps oversized retained entries as durable deltas through shutdown" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/wal-bounded-fold", .{tmp.sub_path});
    defer a.free(root);
    var layout = try storage_mod.ReplicaPathLayout.initForReplica(a, root, 194, 10);
    defer layout.deinit(a);
    const cfg = WalReplicaStateConfig{
        .checkpoint_replay_records_threshold = 1,
        .checkpoint_fold_entry_budget = min_encoded_entry_len + 3,
    };
    {
        var state = try WalReplicaState.init(a, layout, cfg);
        defer state.deinit();
        for ([_][]const u8{ "one", "two", "three" }, 1..) |body, index| {
            try state.groupStorage().persistReady(194, .{
                .hard_state = .{ .current_term = 5, .voted_for = 1, .commit_index = index },
                .entries = &.{.{ .term = 5, .index = index, .data = @constCast(body) }},
            });
            try state.setAppliedIndex(index);
            try std.testing.expectEqual(1, state.statsSnapshot().checkpoint_persist_calls);
        }
        try state.flushForShutdown();
        try std.testing.expectEqual(2, state.statsSnapshot().replay_debt_records);
        try std.testing.expectEqual(1, state.statsSnapshot().checkpoint_persist_calls);
    }
    var recovered = try WalReplicaState.init(a, layout, cfg);
    defer recovered.deinit();
    try std.testing.expectEqual(3, recovered.appliedIndex());
    try std.testing.expectEqual(3, try recovered.storage().lastIndex());
    try std.testing.expectEqual(2, recovered.statsSnapshot().replayed_delta_records);
    const entries = try recovered.storage().entries(a, 1, 4, 0);
    defer raft_engine.core.types.freeEntries(a, entries);
    try std.testing.expectEqual(3, entries.len);
    for (entries, [_][]const u8{ "one", "two", "three" }) |entry, body| try std.testing.expectEqualStrings(body, entry.data);
    try std.testing.expect(!recovered.routineFoldFits());
    try std.testing.expectEqual(@as(?u64, 0), recovered.oversized_fold_base);
    try recovered.groupStorage().compactSnapshot(194, .{
        .metadata = .{ .index = 3, .term = 5, .conf_state = .{ .voters = @constCast(&[_]u64{1}) } },
        .data = @constCast("checkpoint"),
    }, 3);
    try std.testing.expect(recovered.routineFoldFits());
}

test "wal replica state flush for shutdown checkpoints outstanding replay debt" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/wal-shutdown-flush", .{tmp.sub_path});
    defer std.testing.allocator.free(root);

    var layout = try storage_mod.ReplicaPathLayout.initForReplica(std.testing.allocator, root, 194, 10);
    defer layout.deinit(std.testing.allocator);

    {
        var state = try WalReplicaState.init(std.testing.allocator, layout, .{
            .checkpoint_replay_records_threshold = 0,
            .checkpoint_replay_bytes_threshold = 0,
        });
        defer state.deinit();

        const one_data = try std.testing.allocator.dupe(u8, "one");
        defer std.testing.allocator.free(one_data);
        try state.groupStorage().persistReady(194, .{
            .hard_state = .{ .current_term = 5, .voted_for = 1, .commit_index = 1 },
            .entries = &.{.{ .term = 5, .index = 1, .data = one_data }},
        });
        try state.setAppliedIndex(1);

        const two_data = try std.testing.allocator.dupe(u8, "two");
        defer std.testing.allocator.free(two_data);
        try state.groupStorage().persistReady(194, .{
            .hard_state = .{ .current_term = 5, .voted_for = 1, .commit_index = 2 },
            .entries = &.{.{ .term = 5, .index = 2, .data = two_data }},
        });
        try state.setAppliedIndex(2);

        const before = state.statsSnapshot();
        try std.testing.expectEqual(@as(u64, 2), before.replay_debt_records);

        try state.flushForShutdown();

        const after = state.statsSnapshot();
        try std.testing.expectEqual(@as(u64, 0), after.replay_debt_records);
        try std.testing.expect(after.checkpoint_persist_calls >= 1);
    }

    {
        var reopened = try WalReplicaState.init(std.testing.allocator, layout, .{
            .checkpoint_replay_records_threshold = 0,
            .checkpoint_replay_bytes_threshold = 0,
        });
        defer reopened.deinit();

        try std.testing.expectEqual(@as(u64, 2), reopened.appliedIndex());
        try std.testing.expectEqual(@as(u64, 2), try reopened.storage().lastIndex());

        const stats = reopened.statsSnapshot();
        try std.testing.expectEqual(@as(u64, 0), stats.replayed_delta_records);

        var raw = try raft_engine.core.RawNode.init(std.testing.allocator, .{
            .id = 1,
            .group_id = 194,
            .peers = &.{1},
            .election_tick = 5,
            .heartbeat_tick = 1,
            .pre_vote = false,
            .check_quorum = true,
            .applied = reopened.appliedIndex(),
        }, reopened.storage());
        defer raw.deinit();

        try std.testing.expect(!raw.hasReady());
    }
}
fn awaitPersistence(operation: storage_iface.PendingReadyPersistence) !void {
    const deadline = WalReplicaState.nowNs() + 5 * std.time.ns_per_s;
    while (!operation.isComplete() and WalReplicaState.nowNs() < deadline) try std.testing.io.sleep(.fromNanoseconds(std.time.ns_per_ms), .awake);
    try std.testing.expect(operation.isComplete());
    try operation.complete();
}

test "wal replica state reports idle checkpoint pressure until sibling persistence drains" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/wal-transient-maintenance", .{tmp.sub_path});
    defer alloc.free(root);
    var layout = try storage_mod.ReplicaPathLayout.initForReplica(alloc, root, 922, 1);
    defer layout.deinit(alloc);
    var state = try WalReplicaState.init(alloc, layout, .{ .checkpoint_replay_records_threshold = 1 });
    defer state.deinit();
    const storage = state.groupStorage();
    var bytes: [16384]u8 = @splat(7);
    try storage.persistReady(922, .{
        .hard_state = .{ .current_term = 1, .voted_for = 1, .commit_index = 1 },
        .entries = &.{.{ .term = 1, .index = 1, .data = &bytes }},
        .conf_state = .{ .voters = @constCast(&[_]u64{1}) },
    });
    try state.flushForShutdown();
    {
        const append = (try storage.vtable.begin_ready.?(&state, 922, .{ .entries = &.{.{ .term = 1, .index = 2 }} }, null)).?;
        defer append.deinit();
        try awaitPersistence(append);
    }

    // The suffix fits now, but the full checkpoint only fits when a sibling
    // frees its reservation. No watermark or new Ready will wake this owner.
    const maintain = storage.vtable.begin_maintenance.?;
    var busy = storage_iface.PersistenceAdmission{ .max_bytes = 4096, .max_single_bytes = 32768 };
    try std.testing.expect(state.delta_bytes_since_checkpoint < busy.max_bytes);
    try std.testing.expect(try maintain(&state, 922, &busy, null) == null);
    try std.testing.expect(busy.observed_bytes > busy.max_bytes);
    try std.testing.expect(busy.observed_bytes <= busy.max_single_bytes.?);
    try std.testing.expect(!state.append_in_progress);
    try std.testing.expect(state.checkpointTrigger() != null);

    var drained = storage_iface.PersistenceAdmission{ .max_bytes = busy.max_single_bytes.? };
    const fold = (try maintain(&state, 922, &drained, null)).?;
    defer fold.deinit();
    try std.testing.expectEqual(busy.observed_bytes, fold.owned_bytes);
    try awaitPersistence(fold);
    try std.testing.expect(state.checkpointTrigger() == null);
}

test "wal replica state oversized optional checkpoint preserves progress and recovers before compaction" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/wal-oversized-maintenance", .{tmp.sub_path});
    defer alloc.free(root);
    var layout = try storage_mod.ReplicaPathLayout.initForReplica(alloc, root, 921, 1);
    defer layout.deinit(alloc);
    const cfg = WalReplicaStateConfig{ .checkpoint_replay_records_threshold = 1 };
    var admission = storage_iface.PersistenceAdmission{ .max_bytes = @sizeOf(WalReplicaState.AppendTask) + 4096 };
    var bytes: [16384]u8 = @splat(7);
    const voters = @constCast(&[_]u64{1});
    {
        var state = try WalReplicaState.init(alloc, layout, cfg);
        defer state.deinit();
        const storage = state.groupStorage();
        // An existing checkpoint can be larger than the current queue
        // budget after a configuration change or a restart.
        try storage.persistReady(921, .{
            .hard_state = .{ .current_term = 1, .voted_for = 1, .commit_index = 1 },
            .entries = &.{.{ .term = 1, .index = 1, .data = &bytes }},
            .conf_state = .{ .voters = voters },
        });
        try state.flushForShutdown();
        {
            const append = (try storage.vtable.begin_ready.?(&state, 921, .{ .entries = &.{.{ .term = 1, .index = 2 }} }, null)).?;
            defer append.deinit();
            try awaitPersistence(append);
        }
        try state.setAppliedIndex(1);
        try std.testing.expect(state.checkpointTrigger() != null);
        const maintain = storage.vtable.begin_maintenance.?;
        {
            const pending = try maintain(&state, 921, &admission, null);
            try std.testing.expect(pending != null);
            defer pending.?.deinit();
            try awaitPersistence(pending.?);
        }
        try std.testing.expectEqual(@as(u64, 1), state.durable_completed_applied_index);
        try std.testing.expect(state.checkpointTrigger() != null);
        try std.testing.expect(try maintain(&state, 921, &admission, null) == null);
        // A mandatory oversized operation would quarantine the group here.
        try std.testing.expect(admission.observed_bytes <= admission.max_bytes);
        const append = (try storage.vtable.begin_ready.?(&state, 921, .{ .entries = &.{.{ .term = 1, .index = 3, .data = @constCast("tail") }} }, null)).?;
        defer append.deinit();
        try awaitPersistence(append);
    }
    {
        var state = try WalReplicaState.init(alloc, layout, cfg);
        defer state.deinit();
        try std.testing.expectEqual(@as(u64, 1), state.completedAppliedIndex());
        try std.testing.expectEqual(@as(u64, 3), try state.storage().lastIndex());
        try std.testing.expect(try state.groupStorage().vtable.begin_maintenance.?(&state, 921, &admission, null) == null);
        try std.testing.expect(admission.observed_bytes <= admission.max_bytes);
        // Deferral must stop if the replay suffix itself fills the budget.
        var full = storage_iface.PersistenceAdmission{ .max_bytes = state.delta_bytes_since_checkpoint };
        try std.testing.expect(try state.groupStorage().vtable.begin_maintenance.?(&state, 921, &full, null) == null);
        try std.testing.expect(full.observed_bytes > full.max_bytes);
        const compact = state.groupStorage().vtable.begin_compact_snapshot.?;
        const metadata = raft_engine.core.types.SnapshotMetadata{ .index = 1, .term = 1, .conf_state = .{ .voters = voters } };
        const payload = storage_iface.SnapshotMaterialization{ .bytes = @constCast("snapshot") };
        try std.testing.expect(try compact(&state, 921, metadata, payload, 0, &admission, null) == null);
        try std.testing.expect(admission.observed_bytes > admission.max_bytes);
        const op = (try compact(&state, 921, metadata, payload, 1, &admission, null)).?;
        defer op.deinit();
        try awaitPersistence(op);
        try std.testing.expect(state.checkpointTrigger() == null);
    }
    var reopened = try WalReplicaState.init(alloc, layout, cfg);
    defer reopened.deinit();
    try std.testing.expectEqual(@as(u64, 1), reopened.store.compactedIndex());
    const entries = try reopened.storage().entries(alloc, 3, 4, 0);
    defer raft_engine.core.types.freeEntries(alloc, entries);
    try std.testing.expectEqualStrings("tail", entries[0].data);
}

test "wal replica state async maintenance bounds debt and preserves newer application across checkpoint completion" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/wal-async-maintenance", .{tmp.sub_path});
    defer std.testing.allocator.free(root);
    var layout = try storage_mod.ReplicaPathLayout.initForReplica(std.testing.allocator, root, 919, 1);
    defer layout.deinit(std.testing.allocator);
    {
        var state = try WalReplicaState.init(std.testing.allocator, layout, .{
            .wal = .{ .backend = .lsm, .artificial_sync_delay_ns = 25 * std.time.ns_per_ms },
            .checkpoint_replay_records_threshold = 1,
            .applied_watermark_persist_interval = 1,
        });
        defer state.deinit();
        const storage = state.groupStorage();
        var admission = storage_iface.PersistenceAdmission{ .max_bytes = 1024 * 1024 };
        try storage.persistReady(919, .{ .hard_state = .{ .current_term = 1, .voted_for = 1, .commit_index = 2 }, .entries = &.{ .{ .term = 1, .index = 1 }, .{ .term = 1, .index = 2 } }, .conf_state = .{ .voters = @constCast(&[_]u64{1}) } });
        const append = (try storage.vtable.begin_ready.?(&state, 919, .{ .entries = &.{.{ .term = 1, .index = 3 }} }, null)).?;
        try state.setAppliedIndex(1);
        try std.testing.expectEqual(@as(u64, 0), state.durable_completed_applied_index);
        try awaitPersistence(append);
        append.deinit();
        // There is no further committed Ready to trigger a checkpoint. The
        // explicit idle maintenance hook must discharge the deferred debt.
        const checkpoint = (try storage.vtable.begin_maintenance.?(&state, 919, &admission, null)).?;
        try state.setAppliedIndex(2);
        try awaitPersistence(checkpoint);
        checkpoint.deinit();
        try std.testing.expectEqual(@as(u64, 2), state.completedAppliedIndex());
        try std.testing.expectEqual(@as(u64, 1), state.durable_completed_applied_index);
        try std.testing.expectEqual(@as(u64, 0), state.statsSnapshot().replay_debt_records);
        const watermark = (try storage.vtable.begin_maintenance.?(&state, 919, &admission, null)).?;
        try awaitPersistence(watermark);
        watermark.deinit();
        try std.testing.expectEqual(@as(u64, 2), state.durable_completed_applied_index);
        var payload = storage_iface.SnapshotMaterialization{ .bytes = @constCast("immutable-snapshot") };
        const compaction = (try storage.vtable.begin_compact_snapshot.?(&state, 919, .{ .index = 2, .term = 1, .conf_state = .{ .voters = @constCast(&[_]u64{1}) } }, payload, 1, &admission, null)).?;
        try std.testing.expectEqual(@as(u64, 0), state.store.snapshot_state.metadata.index);
        try std.testing.expectError(error.ReplicaPersistenceBusy, state.flushForShutdown());
        // Retirement must join and publish before the payload owner is released.
        compaction.deinit();
        payload = undefined;
        try std.testing.expectEqual(@as(u64, 2), state.store.snapshot_state.metadata.index);
        try std.testing.expectEqual(@as(u64, 1), state.store.compactedIndex());
    }
    var reopened = try WalReplicaState.init(std.testing.allocator, layout, .{});
    defer reopened.deinit();
    try std.testing.expectEqual(@as(u64, 2), reopened.completedAppliedIndex());
    try std.testing.expectEqual(@as(u64, 3), try reopened.storage().lastIndex());
    var snapshot = try reopened.storage().snapshot(std.testing.allocator);
    defer snapshot.deinit(std.testing.allocator);
    try std.testing.expectEqualStrings("immutable-snapshot", snapshot.data);
}

test "wal replica state refuses a retained suffix without its base checkpoint" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/wal-prefix", .{tmp.sub_path});
    defer a.free(root);
    var layout = try storage_mod.ReplicaPathLayout.initForReplica(a, root, 921, 1);
    defer layout.deinit(a);
    {
        var state = try WalReplicaState.init(a, layout, .{});
        defer state.deinit();
        try state.groupStorage().persistReady(921, .{ .hard_state = .{ .current_term = 9, .voted_for = 1, .commit_index = 0 } });
        try state.setConfState(.{ .voters = @constCast(&[_]u64{ 1, 2, 3 }) });
        try std.testing.expectEqual(2, state.wal.lastLsn());
        // Simulate the streaming cursor skipping a damaged first record.
        // The remaining membership delta carries neither the term nor vote.
        try state.wal.truncate(1);
    }
    if (WalReplicaState.init(a, layout, .{})) |accepted| {
        var state = accepted;
        defer state.deinit();
        return error.ExpectedInvalidReplicaState;
    } else |err| try std.testing.expectEqual(error.InvalidReplicaState, err);
}

test "wal replica state gates checkpoint and snapshot tails before copying payloads" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/wal-admission", .{tmp.sub_path});
    defer a.free(root);
    var layout = try storage_mod.ReplicaPathLayout.initForReplica(a, root, 919, 1);
    defer layout.deinit(a);
    var state = try WalReplicaState.init(a, layout, .{ .checkpoint_replay_records_threshold = 1 });
    defer state.deinit();
    const storage = state.groupStorage();
    const data = try a.alloc(u8, 128 << 10);
    defer a.free(data);
    @memset(data, 0xab);
    {
        const append = (try storage.vtable.begin_ready.?(&state, 919, .{
            .hard_state = .{ .current_term = 1, .voted_for = 1, .commit_index = 2 },
            .entries = &.{ .{ .term = 1, .index = 1 }, .{ .term = 1, .index = 2, .data = data } },
        }, null)).?;
        defer append.deinit();
        try awaitPersistence(append);
    }
    var fold = storage_iface.PersistenceAdmission{ .max_bytes = 8192 };
    var compact = fold;
    const metadata = raft_engine.core.types.SnapshotMetadata{ .index = 1, .term = 1, .conf_state = .{ .voters = @constCast(&[_]u64{1}) } };
    const payload = storage_iface.SnapshotMaterialization{ .bytes = @constCast("immutable-snapshot") };
    {
        // Allow task and metadata bookkeeping but no copy of the retained entry.
        var room: [16 << 10]u8 = undefined;
        var small = std.heap.FixedBufferAllocator.init(&room);
        state.alloc = small.allocator();
        defer state.alloc = a;
        try std.testing.expect(try storage.vtable.begin_maintenance.?(&state, 919, &fold, null) == null);
        try std.testing.expect(try storage.vtable.begin_compact_snapshot.?(&state, 919, metadata, payload, 1, &compact, null) == null);
        try std.testing.expect(fold.observed_bytes > data.len);
        try std.testing.expect(compact.observed_bytes > data.len);
        try std.testing.expect(!state.append_in_progress);
        try std.testing.expectEqual(0, state.store.compactedIndex());
    }
    fold.max_bytes = fold.observed_bytes;
    {
        const op = (try storage.vtable.begin_maintenance.?(&state, 919, &fold, null)).?;
        defer op.deinit();
        try std.testing.expectEqual(fold.max_bytes, op.owned_bytes);
        try awaitPersistence(op);
    }
    compact.max_bytes = compact.observed_bytes;
    const op = (try storage.vtable.begin_compact_snapshot.?(&state, 919, metadata, payload, 1, &compact, null)).?;
    defer op.deinit();
    try std.testing.expectEqual(compact.max_bytes, op.owned_bytes);
    try awaitPersistence(op);
    try std.testing.expectEqual(1, state.store.compactedIndex());
    try std.testing.expectEqualSlices(u8, data, state.store.entries_state.items[0].data);
}

test "wal replica state resumes deferred reclamation after a crash without losing the next append" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/wal-deferred", .{tmp.sub_path});
    defer a.free(root);
    var layout = try storage_mod.ReplicaPathLayout.initForReplica(a, root, 919, 1);
    defer layout.deinit(a);
    var admission = storage_iface.PersistenceAdmission{ .max_bytes = 1024 * 1024 };
    {
        var state = try WalReplicaState.init(a, layout, .{ .checkpoint_replay_records_threshold = 1 });
        defer state.deinit();
        const storage = state.groupStorage();
        const append = (try storage.vtable.begin_ready.?(&state, 919, .{ .hard_state = .{ .current_term = 1, .voted_for = 1, .commit_index = 1 }, .entries = &.{.{ .term = 1, .index = 1 }} }, null)).?;
        defer append.deinit();
        try awaitPersistence(append);
        const fold = (try storage.vtable.begin_maintenance.?(&state, 919, &admission, null)).?;
        defer fold.deinit();
        try awaitPersistence(fold);
        try std.testing.expect(state.reclaim_through != 0);
    }
    {
        var state = try WalReplicaState.init(a, layout, .{});
        defer state.deinit();
        try std.testing.expect(state.reclaim_through != 0);
        const storage = state.groupStorage();
        const append = (try storage.vtable.begin_ready.?(&state, 919, .{ .entries = &.{.{ .term = 1, .index = 2 }} }, null)).?;
        defer append.deinit();
        try awaitPersistence(append);
        const trim = (try storage.vtable.begin_maintenance.?(&state, 919, &admission, null)).?;
        defer trim.deinit();
        try awaitPersistence(trim);
        try std.testing.expectEqual(0, state.reclaim_through);
    }
    var recovered = try WalReplicaState.init(a, layout, .{});
    defer recovered.deinit();
    try std.testing.expectEqual(2, try recovered.storage().lastIndex());
    try std.testing.expectEqual(1, recovered.delta_records_since_checkpoint);
    try std.testing.expectEqual(0, recovered.reclaim_through);
}

test "wal replica state async incoming snapshot owns payload and gates installation proof" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/wal-async-snapshot", .{tmp.sub_path});
    defer std.testing.allocator.free(root);
    var layout = try storage_mod.ReplicaPathLayout.initForReplica(std.testing.allocator, root, 920, 1);
    defer layout.deinit(std.testing.allocator);
    {
        var state = try WalReplicaState.init(std.testing.allocator, layout, .{});
        defer state.deinit();
        var bytes = "snapshot".*;
        const operation = (try state.groupStorage().vtable.begin_ready.?(&state, 920, .{
            .hard_state = .{ .current_term = 2, .voted_for = 1, .commit_index = 5 },
            .snapshot = .{ .metadata = .{ .index = 5, .term = 2, .conf_state = .{ .voters = @constCast(&[_]u64{1}) } }, .data = &bytes },
        }, null)).?;
        bytes[0] = 'X';
        try std.testing.expectEqual(@as(u64, 0), try state.storage().lastIndex());
        try std.testing.expectError(error.ReplicaPersistenceBusy, state.retainPublishedSnapshot(.{ .index = 5, .term = 2 }, @splat(11)));
        try std.testing.expectError(error.ReplicaPersistenceBusy, state.storage().snapshotMetadata(std.testing.allocator));
        try std.testing.expectError(error.SnapshotTemporarilyUnavailable, state.storage().snapshot(std.testing.allocator));
        try awaitPersistence(operation);
        operation.deinit();
        var published = try state.storage().snapshot(std.testing.allocator);
        defer published.deinit(std.testing.allocator);
        try std.testing.expectEqual(5, published.metadata.index);
        try std.testing.expectEqualStrings("snapshot", published.data);
        var retained = try state.retainPublishedSnapshot(.{ .index = 5, .term = 2 }, @splat(11));
        defer retained.deinit(std.testing.allocator);
        try snapshot_payload_store.releaseRetained(std.testing.allocator, std.testing.io, layout.snapshot_dir, retained);
        try std.testing.expectEqual(@as(u64, 5), try state.storage().lastIndex());
        try std.testing.expectEqual(@as(u64, 0), state.completedAppliedIndex());
    }
    var reopened = try WalReplicaState.init(std.testing.allocator, layout, .{});
    defer reopened.deinit();
    var snapshot = try reopened.storage().snapshot(std.testing.allocator);
    defer snapshot.deinit(std.testing.allocator);
    try std.testing.expectEqualStrings("snapshot", snapshot.data);
    try std.testing.expectEqual(@as(u64, 0), reopened.completedAppliedIndex());
}

test "wal replica state amortizes large privacy publications and preserves replay bounds after reopen" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/privacy-wal-amortized", .{tmp.sub_path});
    defer a.free(root);
    var layout = try storage_mod.ReplicaPathLayout.initForReplica(a, root, 199, 15);
    defer layout.deinit(a);
    const cfg: WalReplicaStateConfig = .{ .checkpoint_replay_records_threshold = 4, .checkpoint_replay_bytes_threshold = 1 };
    const payload = try a.alloc(u8, 64 * 1024);
    defer a.free(payload);
    @memset(payload, 'x');
    {
        var state = try WalReplicaState.init(a, layout, cfg);
        defer state.deinit();
        for (1..9) |index| {
            try state.groupStorage().persistReady(199, .{ .hard_state = .{ .current_term = 2, .voted_for = 1, .commit_index = index }, .entries = &.{.{ .term = 2, .index = index, .data = payload }} });
            try state.setAppliedIndex(index);
            try std.testing.expect(state.delta_records_since_checkpoint < cfg.checkpoint_replay_records_threshold);
        }
        const stats = state.statsSnapshot();
        try std.testing.expect(stats.checkpoint_persist_calls >= 2 and stats.checkpoint_persist_calls <= 4);
        try std.testing.expect(stats.encoded_bytes < 30 * payload.len);
        try state.flushForShutdown();
    }
    {
        var state = try WalReplicaState.init(a, layout, cfg);
        defer state.deinit();
        try std.testing.expectEqual(@as(u64, 8), state.appliedIndex());
        try std.testing.expect(state.checkpoint_encoded_bytes >= 8 * payload.len);
        for (9..13) |index| {
            try state.groupStorage().persistReady(199, .{ .hard_state = .{ .current_term = 2, .voted_for = 1, .commit_index = index }, .entries = &.{.{ .term = 2, .index = index, .data = @constCast("small") }} });
            try state.setAppliedIndex(index);
            if (index == 9) try std.testing.expectEqual(@as(u64, 0), state.statsSnapshot().checkpoint_persist_calls);
        }
        try std.testing.expectEqual(@as(u64, 1), state.statsSnapshot().checkpoint_persist_calls);
        try std.testing.expectEqual(@as(usize, 0), state.delta_records_since_checkpoint);
    }
}

test "wal replica replays compressed checkpoints and raw successors across codec changes" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/wal-codec", .{tmp.sub_path});
    defer a.free(root);
    var layout = try storage_mod.ReplicaPathLayout.initForReplica(a, root, 199, 15);
    defer layout.deinit(a);
    var compressed: WalReplicaStateConfig = .{};
    compressed.wal.disable_compression = false;
    const payload = try a.alloc(u8, 64 * 1024);
    defer a.free(payload);
    @memset(payload, 'x');

    for ([_]WalReplicaStateConfig{ compressed, .{}, compressed }, 0..) |cfg, previous| {
        var state = try WalReplicaState.init(a, layout, cfg);
        defer state.deinit();
        try std.testing.expectEqual(previous, state.completedAppliedIndex());
        try std.testing.expectEqual(previous, state.store.entries_state.items.len);
        for (state.store.entries_state.items) |entry| try std.testing.expectEqualSlices(u8, payload, entry.data);
        if (previous == 2) break;
        const index = previous + 1;
        try state.groupStorage().persistReady(199, .{
            .hard_state = .{ .current_term = 2, .voted_for = 1, .commit_index = index },
            .entries = &.{.{ .term = 2, .index = index, .data = payload }},
        });
        try state.setAppliedIndex(index);
        try state.flushForShutdown();
        if (comptime !@hasField(wal_mod.WAL, "store_owner")) continue;
        const stats = state.wal.store_owner.lsm.backend.snapshotWriteStats();
        if (previous == 0) {
            try std.testing.expect(stats.table_file_compressed_blocks > 0);
        } else {
            try std.testing.expect(stats.table_file_raw_blocks > 0);
            try std.testing.expectEqual(@as(u64, 0), stats.table_file_compressed_blocks);
        }
    }
}

test "managed consensus snapshot admission preserves a file image when the backend changes" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/file-owner", .{tmp.sub_path});
    defer a.free(root);
    var layout = try storage_mod.ReplicaPathLayout.initForLocalNode(a, root, 250, 3);
    defer layout.deinit(a);
    {
        var state = try storage_mod.PersistentReplicaState.init(a, layout);
        defer state.deinit();
        try state.groupStorage().persistReady(250, .{
            .hard_state = .{ .current_term = 3, .commit_index = 5 },
            .snapshot = .{ .metadata = .{ .index = 5, .term = 3 }, .data = @constCast("file-owner-image") },
        });
    }
    try std.testing.expectError(error.ReplicaStateBackendMismatch, WalReplicaState.init(a, layout, .{}));
    const log = try std.Io.Dir.cwd().openDir(io, layout.log_dir, .{});
    defer log.close(io);
    try std.testing.expectError(error.FileNotFound, log.statFile(io, "state-wal", .{ .follow_symlinks = false }));
    var recovered = try storage_mod.PersistentReplicaState.init(a, layout);
    defer recovered.deinit();
    var snap = try recovered.storage().snapshot(a);
    defer snap.deinit(a);
    try std.testing.expectEqualStrings("file-owner-image", snap.data);
}

test "managed consensus snapshot survives async publication supersession restart and retained recovery" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "wrap", .data =
        \\{"active":"a","keys":[{"id":"a","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });
    const key_path = try tmp.dir.realPathFileAlloc(io, "wrap", a);
    defer a.free(key_path);
    const root = std.fs.path.dirname(key_path).?;
    var layout = try storage_mod.ReplicaPathLayout.initForReplica(a, root, 241, 2);
    defer layout.deinit(a);
    const owner = "raft/group241/replica2/consensus";
    const options: WalReplicaStateConfig = .{ .wal = .{ .directory_keyring = .{ .owner = owner, .keyring_path = key_path } } };
    const keys: snapshot_payload_store.Keyring = .{ .owner = owner, .keyring_path = key_path };
    const cut: SnapshotIdentity = .{ .index = 5, .term = 3 };
    const ref: [32]u8 = @splat(25);
    {
        var state = try WalReplicaState.init(a, layout, options);
        defer state.deinit();
        try state.groupStorage().persistReady(241, .{ .snapshot = .{ .metadata = .{ .index = cut.index, .term = cut.term }, .data = @constCast("private-application-snapshot-first") } });
        var retained = try state.retainPublishedSnapshot(cut, ref);
        defer retained.deinit(a);
        const pending = (try WalReplicaState.beginReady(&state, 241, .{
            .hard_state = .{ .current_term = 4, .commit_index = 7 },
            .snapshot = .{ .metadata = .{ .index = 7, .term = 4 }, .data = @constCast("private-application-snapshot-second") },
        }, null)).?;
        defer pending.deinit();
        try awaitPersistence(pending);
        try state.setAppliedIndex(7);
    }
    try std.testing.expectError(error.ReplicaStateBackendMismatch, storage_mod.PersistentReplicaState.init(a, layout));
    {
        var state = try WalReplicaState.init(a, layout, options);
        defer state.deinit();
        var snap = try state.storage().snapshot(a);
        defer snap.deinit(a);
        try std.testing.expectEqual(@as(u64, 7), snap.metadata.index);
        try std.testing.expectEqualStrings("private-application-snapshot-second", snap.data);
        var reader = try snapshot_payload_store.openRetainedWithKeyring(a, io, layout.snapshot_dir, ref, cut, keys);
        defer reader.deinit();
        var old = try reader.read(a);
        defer old.deinit(a);
        try std.testing.expectEqual(@as(u64, "private-application-snapshot-first".len), old.payload_len);
        try std.testing.expectEqual(@as(u64, 7), state.appliedIndex());
    }
    var legacy = try storage_mod.ReplicaPathLayout.initForReplica(a, root, 242, 2);
    defer legacy.deinit(a);
    try snapshot_payload_store.writeAtomically(a, io, legacy.snapshot_dir, 5, 3, "preexisting-clear-snapshot");
    try std.testing.expectError(error.UnsupportedSnapshotFormat, WalReplicaState.init(a, legacy, options));
    const preserved = try snapshot_payload_store.readAlloc(a, io, legacy.snapshot_dir, 5, 3);
    defer a.free(preserved);
    try std.testing.expectEqualStrings("preexisting-clear-snapshot", preserved);
}

/// Reproduce an uncommitted membership entry left by an older writer so
/// both return codecs exercise cold replay independently of live admission.
pub const ReturnTestFixture = if (@import("builtin").is_test) struct {
    pub fn appendLegacyChange(state: *WalReplicaState, change: raft_engine.core.Entry) !void {
        try std.testing.expect(state.return_guard != null and change.entry_type != .normal);
        try std.testing.expectEqual((try state.storage().lastIndex()) + 1, change.index);
        const legacy = try state.encodeReadyDelta(.{ .entries = &.{change} });
        defer state.alloc.free(legacy);
        _ = try state.wal.append(legacy);
        try state.wal.sync(true);
    }
} else struct {};

test "wal replica state authenticates directory artifacts before compaction and preserves the prior checkpoint on rejection" {
    const t = std.testing;
    const a = t.allocator;
    const io = t.io;
    const local = @import("antfly_local_sources");
    const Authority = @import("../../data/storage/managed_apply_snapshot.zig").Authority;
    const wire = @import("../../replication/return_image.zig").Transfer;
    const Verifier = @import("../../replication/native_snapshot_delegate.zig").DirectoryVerifier;
    const group = 42;
    const term = 5;
    const Owner = struct {
        authority: Authority,
        checks: usize = 0,
        materialization: [16]u8 = undefined,

        fn frame(self: *@This(), index: u64) ![]u8 {
            var output: std.Io.Writer.Allocating = .init(t.allocator);
            defer output.deinit();
            var sealed = try self.authority.start(t.allocator, t.io, group, index, &output.writer);
            defer sealed.stream.deinit(t.allocator);
            try sealed.stream.interface.writeAll("checkpoint");
            try sealed.stream.finish();
            self.materialization = sealed.materialization;
            const witness = try self.authority.sealWitness(t.allocator, t.io, group, index, sealed.materialization, "witness");
            defer t.allocator.free(witness);
            const data = try t.allocator.alloc(u8, try wire.size(output.written().len, witness.len));
            errdefer t.allocator.free(data);
            @memcpy(try wire.payload(data, witness.len), output.written());
            try wire.finish(data, witness);
            return data;
        }

        pub fn verifyDirectoryCheckpoint(self: *@This(), shard: u64, index: u64, epoch: u64, size: u64, manifest: []const u8, reader: *std.Io.Reader) !void {
            self.checks += 1;
            try t.expectEqual(group, shard);
            try t.expectEqual(term, epoch);
            var scratch: [4096]u8 = undefined;
            if (size > scratch.len) return error.InvalidSnapshot;
            const bytes = scratch[0..@as(usize, @intCast(size))];
            try reader.readSliceAll(bytes);
            var body = try self.authority.open(t.allocator, shard, index, bytes);
            defer body.deinit(t.allocator);
            var witness = try body.openWitness(t.allocator, manifest);
            defer witness.deinit(t.allocator);
            try t.expectEqualStrings("checkpoint", body.bytes);
            try t.expectEqualStrings("witness", witness.bytes);
        }
    };

    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "transfer.json", .data =
        \\{"active":"k","keys":[{"id":"k","key":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}]}
    });
    const key_path = try tmp.dir.realPathFileAlloc(io, "transfer.json", a);
    defer a.free(key_path);
    var ring: local.common_secret_keyring.Keyring = .{ .alloc = a, .io = io, .path = key_path };
    var owner: Owner = .{ .authority = .{ .provider = ring.provider(), .scope = @splat(20) } };
    const admission = Verifier.init(&owner, null).bind(group).?;
    var layout = try storage_mod.ReplicaPathLayout.initForReplica(a, std.fs.path.dirname(key_path).?, group, 16);
    defer layout.deinit(a);

    const first = try owner.frame(1);
    defer a.free(first);
    const next = try owner.frame(2);
    defer a.free(next);
    const second = try wire.decode(next);
    // Both witnesses belong to the same group and cut, but only one
    // authenticates the exact encrypted body captured by this compaction.
    var different = owner.materialization;
    different[0] ^= 1;
    const crossed = try owner.authority.sealWitness(a, io, group, 2, different, "witness");
    defer a.free(crossed);
    const bad = try testDirectoryArtifact(tmp.dir, "bad", second.bytes, crossed);
    defer bad.deinit();
    const good = try testDirectoryArtifact(tmp.dir, "good", second.bytes, second.manifest);
    defer good.deinit();
    const prior: SnapshotIdentity = .{ .index = 1, .term = term };
    const id: SnapshotIdentity = .{ .index = 2, .term = term };
    const metadata: raft_engine.core.types.SnapshotMetadata = .{ .index = 2, .term = term };
    {
        var state = try WalReplicaState.initForGroup(a, layout, .{}, null, admission);
        defer state.deinit();
        const journal = state.groupStorage();
        try journal.persistReady(group, .{
            .snapshot = .{ .metadata = .{ .index = 1, .term = term }, .data = first },
            .hard_state = .{ .current_term = term, .voted_for = 1, .commit_index = 2 },
            .entries = &.{.{ .term = term, .index = 2, .data = @constCast("tail") }},
        });
        try state.setAppliedIndex(2);
        try t.expectEqual(1, owner.checks);
        const current = try state.publishedSnapshotReceipt(prior);
        const lsn = state.wal.lastLsn();
        try t.expectError(error.CorruptInput, journal.compactSnapshotArtifact(a, group, metadata, bad, 2));
        try t.expectEqual(2, owner.checks);
        try t.expectEqual(lsn, state.wal.lastLsn());
        try t.expectEqual(current, try state.publishedSnapshotReceipt(prior));
        try t.expectEqual(current, try state.snapshotDirectory().verify(a, prior, null));
        try t.expectError(error.FileNotFound, state.snapshotDirectory().verify(a, id, null));
        try t.expectEqual(2, try state.storage().firstIndex());
    }
    {
        var state = try WalReplicaState.initForGroup(a, layout, .{}, null, admission);
        defer state.deinit();
        var before = try state.storage().snapshot(a);
        defer before.deinit(a);
        try t.expectEqualSlices(u8, first, before.data);
        try t.expectEqual(3, owner.checks);
        // Simulate a completed publication followed by a crash before WAL
        // admission. A failed retry must not remove the existing candidate.
        const existing = try state.snapshotDirectory().publish(a, id, second);
        const journal = state.groupStorage();
        try t.expectError(error.CorruptInput, journal.compactSnapshotArtifact(a, group, metadata, bad, 2));
        try t.expectEqual(existing, try state.snapshotDirectory().verify(a, id, null));
        try state.setAppliedIndex(2);
        try journal.compactSnapshotArtifact(a, group, metadata, good, 2);
        try t.expectEqual(5, owner.checks);
        try t.expectEqual(existing, try state.publishedSnapshotReceipt(id));
    }
    {
        var state = try WalReplicaState.initForGroup(a, layout, .{}, null, admission);
        defer state.deinit();
        var after = try state.storage().snapshot(a);
        defer after.deinit(a);
        try t.expectEqualSlices(u8, next, after.data);
        try t.expectEqual(6, owner.checks);
    }
}

fn testDirectoryArtifact(dir: std.Io.Dir, name: []const u8, body: []const u8, manifest: []const u8) !storage_iface.SnapshotArtifact {
    const a = std.testing.allocator;
    const io = std.testing.io;
    try dir.writeFile(io, .{ .sub_path = name, .data = body });
    const path = try dir.realPathFileAlloc(io, name, a);
    defer a.free(path);
    return storage_mod.file_snapshot_artifact.FileSnapshotArtifact.createWithApplicationManifest(a, io, path, body.len, manifest);
}

test "wal replica state protected native return resumes the original ciphertext and rejects crossed recovery" {
    const t = std.testing;
    const a = t.allocator;
    const io = t.io;
    const local = @import("antfly_local_sources");
    const admission = @import("../return_admission.zig");
    const Image = @import("../../replication/return_image.zig").Image;
    const Authority = @import("../../data/storage/managed_apply_snapshot.zig").Authority;
    const qp = @import("quepaxa");
    const Log = qp.ReplicaLog(1, qp.testing.MemoryWal);
    const group = 41;
    const source_node = 3;
    const target_node = 7;
    const cut = 2;
    const term = 5;
    const position: SnapshotIdentity = .{ .index = cut, .term = term };

    // Instrument only the native application boundary. The producer receipt,
    // protected payloads, witnesses, WAL and snapshot directory use real codecs.
    const Application = struct {
        authority: Authority,
        approved: [32]u8,
        approved_receipts: [32]u8,
        fault: enum { guard, install, none } = .none,
        fresh_checks: usize = 0,
        installed: bool = false,
        installs: usize = 0,
        activations: usize = 0,
        derived: ?[32]u8 = null,
        retained: ?[32]u8 = null,
        verified_payload: [32]u8 = @splat(0),
        const marker = "AFDS\x04protected return WAL private fixture";
        const Prepared = struct {
            image: Image,
            term: u64,

            pub fn deinit(self: @This(), alloc: std.mem.Allocator) void {
                alloc.free(self.image.bytes);
                alloc.free(self.image.manifest);
            }
        };

        fn makeImage(alloc: std.mem.Allocator, authority: Authority, index: u64, binding: [32]u8) !Prepared {
            var output: std.Io.Writer.Allocating = .init(alloc);
            defer output.deinit();
            var sealed = try authority.start(alloc, t.io, group, index, &output.writer);
            defer sealed.stream.deinit(alloc);
            try sealed.stream.interface.writeAll(marker);
            try sealed.stream.interface.writeAll(&binding);
            try sealed.stream.finish();
            const witness = try authority.sealWitness(alloc, t.io, group, index, sealed.materialization, &binding);
            errdefer alloc.free(witness);
            return .{ .term = term, .image = .{ .bytes = try output.toOwnedSlice(), .manifest = witness } };
        }

        fn authenticate(alloc: std.mem.Allocator, authority: Authority, index: u64, binding: [32]u8, image: Image) !void {
            var body = try authority.open(alloc, group, index, image.bytes);
            defer body.deinit(alloc);
            var witness = try body.openWitness(alloc, image.manifest);
            defer witness.deinit(alloc);
            try t.expectEqualSlices(u8, &binding, witness.bytes);
            try t.expect(std.mem.startsWith(u8, body.bytes, marker));
            try t.expectEqualSlices(u8, &binding, body.bytes[marker.len..]);
        }

        pub fn deriveRaftReturnImage(self: *@This(), alloc: std.mem.Allocator, plan: handoff.ReturnPlan, digest: [32]u8, source: Image, rows: []const handoff.ReplayReceipt) !Prepared {
            try t.expectEqual(self.approved, digest);
            try t.expectEqual(digest, try plan.digest());
            try t.expectEqual(plan.receipts_sha256, try handoff.protectedReceiptHash(rows, cut));
            try authenticate(alloc, self.authority, cut - 1, @splat(0), source);
            const next = try makeImage(alloc, self.authority, cut, digest);
            errdefer next.deinit(alloc);
            self.derived = try next.image.digest();
            return next;
        }

        pub fn validateFreshRaftReturn(self: *@This(), _: std.mem.Allocator, shard: u64) !void {
            try t.expectEqual(group, shard);
            self.fresh_checks += 1;
            try t.expectEqual(1, self.fresh_checks);
        }

        pub fn verifyStagedNativeReturn(self: *@This(), shard: u64, index: u64, epoch: u64, digest: [32]u8, image: Image, expected_receipts: [32]u8) !void {
            try t.expectEqual(group, shard);
            try t.expectEqual(cut, index);
            try t.expectEqual(term, epoch);
            try t.expectEqual(self.approved, digest);
            try t.expectEqual(self.approved_receipts, expected_receipts);
            try authenticate(t.allocator, self.authority, index, digest, image);
            if (self.fault == .guard) return error.InterruptedAfterGuard;
            const image_digest = try image.digest();
            if (self.retained) |original| try t.expectEqual(original, image_digest);
            self.retained = image_digest;
            std.crypto.hash.sha2.Sha256.hash(image.bytes, &self.verified_payload, .{});
        }

        pub fn installRaftReturnImage(self: *@This(), _: std.mem.Allocator, plan: handoff.ReturnPlan, bytes: []const u8) !void {
            try t.expectEqual(self.approved, try plan.digest());
            var digest: [32]u8 = undefined;
            std.crypto.hash.sha2.Sha256.hash(bytes, &digest, .{});
            try t.expectEqual(self.verified_payload, digest);
            self.installs += 1;
            if (self.fault == .install) return error.InterruptedApplicationInstall;
            self.installed = true;
        }

        fn checkStaged(ptr: *anyopaque, shard: u64, index: u64, epoch: u64, digest: [32]u8, image: Image, expected_receipts: [32]u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try self.verifyStagedNativeReturn(shard, index, epoch, digest, image, expected_receipts);
        }

        fn checkTransfer(ptr: *anyopaque, shard: u64, boundary: u64, plan_id: [32]u8, through: u64, epoch: u64, size: u64, manifest: []const u8, reader: *std.Io.Reader, imported: [32]u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try t.expectEqual(group, shard);
            try t.expectEqual(cut, boundary);
            try t.expectEqual(self.approved, plan_id);
            try t.expectEqual(self.approved_receipts, imported);
            try t.expectEqual(cut + 1, through);
            try t.expectEqual(term, epoch);
            try t.expect(manifest.len != 0 and size != 0);
            var buf: [4096]u8 = undefined;
            if (size > buf.len) return error.InvalidSnapshot;
            const bytes = buf[0..@as(usize, @intCast(size))];
            try reader.readSliceAll(bytes);
            try authenticate(t.allocator, self.authority, cut, plan_id, .{ .bytes = bytes, .manifest = manifest });
            // This fixture captured the original cut, never a later one.
            return error.SnapshotTermMismatch;
        }

        fn checkReady(ptr: *anyopaque, shard: u64, index: u64, digest: [32]u8, applied: u64, expected_receipts: ?[32]u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try t.expectEqual(group, shard);
            try t.expectEqual(cut, index);
            try t.expectEqual(cut, applied);
            try t.expectEqual(self.approved, digest);
            try t.expectEqual(self.approved_receipts, expected_receipts orelse return error.ConflictingHandoff);
            if (!self.installed) return error.IncompleteHandoff;
            self.activations += 1;
        }

        fn lookup(_: *anyopaque, _: std.mem.Allocator, _: u64, _: [32]u8, _: u128, _: admission.Invocation) !?admission.ReturnedRequest {
            unreachable;
        }

        fn verifier(self: *@This()) admission.Application {
            return .{ .format = .native, .protected_native = true, .ptr = self, .vtable = &.{
                .verify = checkReady,
                .verify_staged = checkStaged,
                .verify_checkpoint = checkTransfer,
                .lookup = lookup,
            } };
        }
    };

    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "journal.json", .data =
        \\{"active":"k","keys":[{"id":"k","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });
    try tmp.dir.writeFile(io, .{ .sub_path = "transfer.json", .data =
        \\{"active":"k","keys":[{"id":"k","key":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}]}
    });
    const key_path = try tmp.dir.realPathFileAlloc(io, "journal.json", a);
    defer a.free(key_path);
    const transfer_path = try tmp.dir.realPathFileAlloc(io, "transfer.json", a);
    defer a.free(transfer_path);
    const root = std.fs.path.dirname(key_path).?;
    var ring: local.common_secret_keyring.Keyring = .{ .alloc = a, .io = io, .path = transfer_path };
    const authority: Authority = .{ .provider = ring.provider(), .scope = @splat(20) };
    const source = try Application.makeImage(a, authority, cut - 1, @splat(0));
    defer source.deinit(a);
    const verification_root: [32]u8 = @splat(27);
    const producer = handoff.voterKey(verification_root, group, source_node);
    const incarnation = "11111111111111111111111111111111".*;
    const command = try @import("../../replication/request_identity.zig").addToBatch(a, @splat(8), "{\"table\":\"docs\"}");
    defer a.free(command);
    const value = Log.digest(5, command);
    const rows = [_]handoff.ReplayReceipt{.{ .index = 1, .request = 5, .value = value, .request_digest = @as([32]u8, @splat(8)), .outcome = &.{ 0, 0, 0, 0 } }};
    var plan: handoff.ReturnPlan = .{
        .migration = 91,
        .source_group = group,
        .source_epoch = 1,
        .source_application = 5,
        .source_incarnation = incarnation,
        .prefix_hash = undefined,
        .cut = cut,
        .target_group = group,
        .target_incarnation = "22222222222222222222222222222222".*,
        .source_voters = &.{source_node},
        .target_voters = &.{target_node},
        .image_source = source_node,
        .identified_rows = true,
        .protected_native = true,
        .snapshot_sha256 = try source.image.digest(),
        .receipts_sha256 = try handoff.protectedReceiptHash(&rows, cut),
    };
    const receipt = blk: {
        const Source = struct {
            prefix: [32]u8,
            pub fn raftReturnProtected(_: @This()) !bool {
                return true;
            }
            pub fn raftReturnAppliedCut(self: @This(), _: u64, _: u64) !handoff.AppliedCut {
                return .{ .index = cut - 1, .hash = self.prefix };
            }
            pub fn raftReturnOutcome(_: @This(), _: u64, _: u64, _: u256, _: [32]u8) ![4]u8 {
                return @splat(0);
            }
            pub fn raftReturnSnapshotHash(_: @This(), _: std.mem.Allocator, _: u64, _: u64) ![32]u8 {
                return error.UnexpectedSnapshotRecapture;
            }
        };
        var wal: qp.testing.MemoryWal = .{ .allocator = a };
        defer wal.deinit();
        var log = try Log.create(a, &wal, .{ .node = source_node, .group = group, .epoch = 1, .application = 5, .members = .{source_node}, .incarnation = incarnation, .ordered_membership = true });
        defer log.deinit();
        try log.retain(value, 5, command);
        try log.learnFrom(source_node, try log.slot(1), value);
        plan.prefix_hash = try log.prefixHash(cut - 1);
        plan.capture_pin = try plan.captureAuthenticator(producer);
        const terminal = try (Log.RaftReturn{ .cut = cut, .plan_digest = try plan.digest() }).encode(2);
        const seal = Log.sealDigest(&terminal);
        try log.retain(seal, 0, &terminal);
        try log.learnFrom(source_node, try log.slot(cut), seal);
        break :blk try plan.attestImage(a, &log, Source{ .prefix = plan.prefix_hash }, source.image, &rows, producer);
    };
    const auth: handoff.Authorization = .{ .plan_digest = try plan.digest(), .verification_root = verification_root };
    const defaults: WalReplicaStateConfig = .{};
    var owner: protection.OwnerBuffer = undefined;
    const cfg = try defaults.forNode(.{ .root_incarnation = 88, .keyring_path = key_path }, &owner, group, target_node, .provision);
    var layout = try storage_mod.ReplicaPathLayout.initForLocalNode(a, root, group, target_node);
    defer layout.deinit(a);
    const path = try snapshot_payload_store.pathAlloc(a, layout.snapshot_dir, cut, term);
    defer a.free(path);
    const cwd = std.Io.Dir.cwd();
    var app: Application = .{ .authority = authority, .approved = auth.plan_digest, .approved_receipts = plan.receipts_sha256, .fault = .guard };
    try t.expectError(error.UnsupportedRaftReturnHost, WalReplicaState.stageRaftReturnImage(a, root, target_node, .{}, plan, auth, &.{receipt}, source.image, &rows, &app));
    try t.expectError(error.FileNotFound, cwd.access(io, layout.root_dir, .{}));

    // A body that fits without its sealed witness cannot be staged.
    var small = cfg;
    small.max_directory_transfer_bytes = source.image.bytes.len;
    var limited = app;
    try t.expectError(error.SnapshotPayloadTooLarge, WalReplicaState.stageRaftReturnImage(a, root, target_node, small, plan, auth, &.{receipt}, source.image, &rows, &limited));
    try t.expectError(error.FileNotFound, cwd.access(io, layout.root_dir, .{}));

    // Interrupt immediately after the guard. Neither ordinary Raft nor a
    // native return probe may serve the voter or activate its application.
    try t.expectError(error.InterruptedAfterGuard, WalReplicaState.stageRaftReturnImage(a, root, target_node, cfg, plan, auth, &.{receipt}, source.image, &rows, &app));
    try t.expectError(error.FileNotFound, cwd.access(io, path, .{}));
    try t.expectError(error.RaftReplicaSealed, WalReplicaState.init(a, layout, cfg));
    try t.expectError(error.IncompleteHandoff, WalReplicaState.probeNativeReturnStaging(a, root, target_node, cfg, plan, auth.plan_digest, app.verifier()));
    try t.expectError(error.IncompleteHandoff, WalReplicaState.initReturningImage(a, root, target_node, cfg, plan, auth.plan_digest, app.verifier()));
    try t.expectEqual(0, app.installs);
    try t.expectEqual(0, app.activations);

    // The next attempt crashes during install. The original, authenticated
    // ciphertext and witness must survive reopening an incomplete voter.
    app.fault = .install;
    try t.expectError(error.InterruptedApplicationInstall, WalReplicaState.stageRaftReturnImage(a, root, target_node, cfg, plan, auth, &.{receipt}, source.image, &rows, &app));
    const pinned = app.retained.?;
    try t.expectEqual(pinned, app.derived.?);
    const original = try cwd.readFileAlloc(io, path, a, .limited(1 << 20));
    defer a.free(original);
    try t.expect(std.mem.indexOf(u8, original, Application.marker) == null);
    try t.expectError(error.IncompleteHandoff, WalReplicaState.initReturningImage(a, root, target_node, cfg, plan, auth.plan_digest, app.verifier()));
    try t.expectEqual(0, app.activations);
    try t.expectEqual(1, app.installs);
    app.fault = .none;
    {
        const f = try cwd.openFile(io, path, .{ .mode = .read_write });
        defer f.close(io);
        const last = original.len - 1;
        try f.writePositionalAll(io, &.{original[last] ^ 1}, last);
        try f.sync(io);
        try t.expectError(error.AuthenticationFailed, WalReplicaState.stageRaftReturnImage(a, root, target_node, cfg, plan, auth, &.{receipt}, source.image, &rows, &app));
        try t.expectEqual(1, app.installs);
        try f.writePositionalAll(io, original[last..], last);
        try f.sync(io);
    }
    try WalReplicaState.stageRaftReturnImage(a, root, target_node, cfg, plan, auth, &.{receipt}, source.image, &rows, &app);
    try t.expect(!std.mem.eql(u8, &pinned, &app.derived.?));
    try t.expectEqual(2, app.installs);
    try t.expect(app.installed);
    // A lost reply after publication is idempotent and must not reinstall.
    try WalReplicaState.stageRaftReturnImage(a, root, target_node, cfg, plan, auth, &.{receipt}, source.image, &rows, &app);
    try t.expectEqual(2, app.installs);
    try t.expectEqual(1, app.fresh_checks);
    const resumed = try cwd.readFileAlloc(io, path, a, .limited(1 << 20));
    defer a.free(resumed);
    try t.expectEqualSlices(u8, original, resumed);

    var cold: Application = .{ .authority = authority, .approved = auth.plan_digest, .approved_receipts = plan.receipts_sha256, .installed = true, .retained = pinned };
    var unprotected = cold.verifier();
    unprotected.protected_native = false;
    try t.expectError(error.UnsupportedRaftReturnHost, WalReplicaState.initReturningImage(a, root, target_node, cfg, plan, auth.plan_digest, unprotected));
    var missing_verifier = cold.verifier();
    var callbacks = missing_verifier.vtable.*;
    callbacks.verify_staged = null;
    missing_verifier.vtable = &callbacks;
    try t.expectError(error.UnsupportedRaftReturnHost, WalReplicaState.initReturningImage(a, root, target_node, cfg, plan, auth.plan_digest, missing_verifier));
    callbacks = cold.verifier().vtable.*;
    callbacks.verify_checkpoint = null;
    try t.expectError(error.UnsupportedRaftReturnHost, WalReplicaState.initReturningImage(a, root, target_node, cfg, plan, auth.plan_digest, missing_verifier));
    try t.expectError(error.UnsupportedRaftReturnHost, admission.validateBindings(&.{.{ .plan = plan, .authorized = auth.plan_digest, .application = missing_verifier }}));
    try t.expectError(error.UnsupportedRaftReturnHost, WalReplicaState.initReturningImage(a, root, target_node, .{}, plan, auth.plan_digest, cold.verifier()));
    var crossed = plan;
    crossed.migration += 1;
    crossed.capture_pin = try crossed.captureAuthenticator(producer);
    try t.expectError(error.ConflictingHandoff, WalReplicaState.initReturningImage(a, root, target_node, cfg, crossed, try crossed.digest(), cold.verifier()));
    var wrong_owner: protection.OwnerBuffer = undefined;
    const wrong = try defaults.forNode(.{ .root_incarnation = 89, .keyring_path = key_path }, &wrong_owner, group, target_node, .recover);
    try t.expectError(error.CorruptInput, WalReplicaState.initReturningImage(a, root, target_node, wrong, plan, auth.plan_digest, cold.verifier()));
    var wrong_keys = cfg;
    wrong_keys.wal.directory_keyring.?.keyring_path = transfer_path;
    try t.expectError(error.CorruptInput, WalReplicaState.initReturningImage(a, root, target_node, wrong_keys, plan, auth.plan_digest, cold.verifier()));
    cold.authority.scope[0] ^= 1;
    try t.expectError(error.CorruptInput, WalReplicaState.initReturningImage(a, root, target_node, cfg, plan, auth.plan_digest, cold.verifier()));
    cold.authority = authority;
    const directory_key = try std.fs.path.join(a, &.{ layout.log_dir, "state-wal", "directory.key" });
    defer a.free(directory_key);
    try std.Io.Dir.renamePreserve(cwd, directory_key, tmp.dir, "saved.key", io);
    try t.expectError(error.InvalidReplicaEnrollment, WalReplicaState.initReturningImage(a, root, target_node, cfg, plan, auth.plan_digest, cold.verifier()));
    try t.expectError(error.FileNotFound, cwd.access(io, directory_key, .{}));
    try std.Io.Dir.renamePreserve(tmp.dir, "saved.key", cwd, directory_key, io);
    cold.installed = false;
    try t.expectError(error.IncompleteHandoff, WalReplicaState.initReturningImage(a, root, target_node, cfg, plan, auth.plan_digest, cold.verifier()));
    cold.installed = true;
    try t.expectEqual(0, cold.activations);
    {
        var recovered = try WalReplicaState.initReturningImage(a, root, target_node, cfg, plan, auth.plan_digest, cold.verifier());
        defer recovered.deinit();
        try t.expect(recovered.atNativeReturnCut(cut));
        try t.expectEqual(1, cold.activations);
        try t.expectEqual(0, cold.installs);
        const directory = recovered.snapshotDirectory();
        try t.expectError(error.SnapshotPayloadTooLarge, directory.readProtectedIfPresent(a, position, 1));
        const stored = (try directory.readProtectedIfPresent(a, position, 1 << 20)).?;
        defer stored.deinit(a);
        try t.expectEqual(pinned, try (Image{ .bytes = stored.payload, .manifest = stored.manifest }).digest());
        try t.expectEqualDeep(try recovered.publishedSnapshotReceipt(position), stored.receipt);

        // Check that the actual Raft storage callback sends the exact
        // encrypted witness and body, including after a cold reopen.
        const wire = @import("../../replication/return_image.zig").Transfer;
        var outbound = try recovered.storage().snapshot(a);
        defer outbound.deinit(a);
        const pair = try wire.decode(outbound.data);
        try t.expectEqualSlices(u8, stored.payload, pair.bytes);
        try t.expectEqualSlices(u8, stored.manifest, pair.manifest);
        try t.expectEqual(pinned, try pair.digest());
        recovered.return_admission = .{
            .alloc = a,
            .roster = try recovered.returnRoster(),
            .plan = auth.plan_digest,
            .application = cold.verifier(),
            .downstream = null,
            .identified_rows = true,
        };
        var received = outbound;
        received.metadata.index += 1;
        try t.expectError(error.SnapshotTermMismatch, recovered.publishReceivedSnapshot(received));
        const stale = try testDirectoryArtifact(tmp.dir, "stale", stored.payload, stored.manifest);
        defer stale.deinit();
        try t.expectError(error.SnapshotTermMismatch, recovered.publishPreparedArtifact(snapshotIdentity(received.metadata), stale));
        try t.expectEqual(stored.receipt, try recovered.publishedSnapshotReceipt(position));
        received.data = stored.payload;
        try t.expectError(error.InvalidSnapshot, recovered.publishReceivedSnapshot(received));
        try t.expect(try directory.readProtectedIfPresent(a, .{ .index = cut + 1, .term = term }, 1 << 20) == null);
        try t.expectError(error.InvalidSnapshot, wire.decode(stored.payload));
        try t.expectError(error.InvalidSnapshot, wire.decode(outbound.data[0..wire.magic.len]));
        try t.expectError(error.InvalidSnapshot, wire.decode(outbound.data[0 .. outbound.data.len - pair.bytes.len]));
        var crossed_receipt = stored.receipt;
        crossed_receipt.manifest_digest[0] ^= 1;
        try t.expectError(error.SnapshotPayloadIdentityConflict, directory.readDirectoryTransfer(a, crossed_receipt));
        try t.expectError(error.InvalidSnapshot, wire.size(12, 0));
        try t.expectError(error.InvalidSnapshot, wire.size(12, @import("../../replication/return_image.zig").max_manifest_bytes + 1));
        for ([_]u32{ 0, std.math.maxInt(u32) }) |bad| {
            std.mem.writeInt(u32, outbound.data[wire.magic.len..][0..4], bad, .little);
            try t.expectError(error.InvalidSnapshot, wire.decode(outbound.data));
        }

        const roster = try recovered.returnRoster();
        try t.expect(roster.voters.ptr != plan.target_voters.ptr);
        const approved = recovered.store.conf_state;
        const journal = recovered.groupStorage();
        const lsn = recovered.wal.lastLsn();
        const calls = recovered.stats.persist_ready_calls;
        const valid: raft_engine.core.types.SnapshotMetadata = .{ .index = cut + 1, .term = term, .conf_state = approved };
        try roster.requireReady(group, .{ .conf_state = approved, .snapshot = .{ .metadata = valid } });
        try t.expectError(error.ConflictingHandoff, journal.persistReady(group + 1, .{ .conf_state = approved }));

        var other = [_]u64{target_node + 1};
        for ([_]raft_engine.core.ConfState{
            .{},
            .{ .voters = &other },
            .{ .voters = approved.voters, .learners = &other },
            .{ .voters = approved.voters, .learners_next = &other },
            .{ .voters = approved.voters, .voters_outgoing = &other },
            .{ .voters = approved.voters, .auto_leave = true },
        }) |invalid| {
            var foreign = valid;
            foreign.conf_state = invalid;
            try t.expectError(error.ConflictingHandoff, recovered.setConfState(invalid));
            const snapshot: raft_engine.core.types.Snapshot = .{ .metadata = foreign };
            for ([_]raft_engine.core.Ready{ .{ .conf_state = invalid }, .{ .snapshot = snapshot } }) |ready| {
                try t.expectError(error.ConflictingHandoff, journal.persistReady(group, ready));
                try t.expectError(error.ConflictingHandoff, WalReplicaState.beginReady(&recovered, group, ready, null));
            }
            var budget: storage_iface.PersistenceAdmission = .{ .max_bytes = 4096 };
            try t.expectError(error.ConflictingHandoff, journal.compactSnapshot(group, snapshot, cut));
            try t.expectError(error.ConflictingHandoff, WalReplicaState.beginCompactSnapshot(&recovered, group, foreign, .{ .bytes = &.{} }, cut, &budget, null));
            try t.expectEqual(0, budget.observed_bytes);
        }

        const noop: raft_engine.core.Entry = .{ .index = cut + 1, .term = term };
        var change = noop;
        inline for (.{ .conf_change, .conf_change_v2 }) |kind| {
            change.entry_type = kind;
            for ([_]raft_engine.core.Ready{ .{ .entries = &.{change} }, .{ .committed_entries = &.{change} } }) |ready| {
                try t.expectError(error.ConflictingHandoff, journal.persistReady(group, ready));
                try t.expectError(error.ConflictingHandoff, WalReplicaState.beginReady(&recovered, group, ready, null));
            }
        }
        try t.expectEqual(lsn, recovered.wal.lastLsn());
        try t.expectEqual(calls, recovered.stats.persist_ready_calls);
        try t.expect(!recovered.async_enabled and !recovered.append_in_progress);
        try t.expect(recovered.atNativeReturnCut(cut));
        try t.expectEqualDeep(stored.receipt, try recovered.publishedSnapshotReceipt(position));
        try journal.persistReady(group, .{ .entries = &.{noop} });
        try t.expectEqual(cut + 1, try recovered.storage().lastIndex());

        // A previous writer could have left an uncommitted change in the
        // retained suffix. Reopening must reject it before invoking the app.
        change.index = cut + 2;
        try ReturnTestFixture.appendLegacyChange(&recovered, change);
    }
    try t.expectError(error.ConflictingHandoff, WalReplicaState.initReturningImage(a, root, target_node, cfg, plan, auth.plan_digest, cold.verifier()));
    try t.expectEqual(1, cold.activations);
}

test "wal replica state reserves the witness and transfer header before compaction" {
    const cfg: WalReplicaStateConfig = .{ .max_directory_transfer_bytes = 4096 };
    const transfer = @import("../../replication/return_image.zig").Transfer;
    const overhead = try transfer.size(1, 512) - 1;
    try cfg.requireDirectoryCapacity(4096 - overhead, 512);
    try std.testing.expectError(error.SnapshotPayloadTooLarge, cfg.requireDirectoryCapacity(4097 - overhead, 512));
    try std.testing.expectError(error.InvalidSnapshot, cfg.requireDirectoryCapacity(1, 0));
    try std.testing.expectError(error.SnapshotPayloadTooLarge, (WalReplicaStateConfig{}).requireDirectoryCapacity(snapshot_payload_store.max_payload_bytes, 1));
}
