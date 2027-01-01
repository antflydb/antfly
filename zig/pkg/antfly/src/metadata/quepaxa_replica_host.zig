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

//! Owns the storage and peer registration of one QuePaxa metadata replica.
const std = @import("std");
const stable_sort = @import("antfly_local_sources").common_stable_sort;
const snapshot_files = @import("../storage/snapshot_files.zig");
const qp = @import("quepaxa");
const quepaxa = @import("../quepaxa/mod.zig");
const transport = @import("../common/http/mod.zig");
const wal = @import("../storage/wal_runtime.zig");
const protection = @import("../storage/replica_protection.zig");
const replica_wal = @import("../quepaxa/replica_wal.zig");
const storage = @import("storage/mod.zig");
const fs = @import("antfly_runtime_fs").fs_paths;
const incarnation = @import("antfly_local_sources").metadata_incarnation;
const voter_wal = @import("../quepaxa/voter_wal.zig");
const metadata_snapshot = @import("quepaxa_snapshot.zig");

/// Both normal enrollment and offline voter replacement must resolve
/// the owner from the destination replica, including its node ID.
pub fn openProjection(a: std.mem.Allocator, projection: []const u8, cfg: anytype, context: ?*anyopaque, pending: bool) !storage.ApplyStore {
    return openProjectionMode(a, projection, cfg, context, pending, false);
}

pub fn openProjectionMode(a: std.mem.Allocator, projection: []const u8, cfg: anytype, context: ?*anyopaque, pending: bool, read_only: bool) !storage.ApplyStore {
    var store_cfg: storage.ApplyStoreConfig = .{ .root_dir = projection, .read_only = read_only };
    if (@hasField(storage.ApplyStoreConfig, "context")) store_cfg.context = context;
    var projection_owner: protection.OwnerBuffer = undefined;
    try bindLocalProjection(&store_cfg, &projection_owner, cfg, pending);
    return storage.ApplyStore.init(a, store_cfg);
}

/// The voter projection and the accepting gateway derive their local
/// workflow owner from the same certified catalog identity and keyring.
pub fn bindLocalProjection(store_cfg: *storage.ApplyStoreConfig, projection_owner: *protection.OwnerBuffer, cfg: anytype, pending: bool) !void {
    if (try wal.keyringPath("ANTFLY_QUEPAXA_METADATA_KEYRING")) |keyring_path| {
        const identity: protection.MetadataProjection = .{ .quepaxa = try protection.QuePaxa.fromConfig(cfg) };
        try identity.bindProjection(store_cfg, projection_owner, keyring_path, pending, null);
    }
}

pub fn Host(comptime voters: usize, comptime Application: type) type {
    const Log = qp.ReplicaLog(voters, wal.WAL);
    const Peer = quepaxa.Peer(Log);
    const Voter = Application.Voter(Peer);
    const Profile = Application.Profile;
    const Genesis = quepaxa.Genesis(Log);
    const Router = quepaxa.Router(qp.wire);
    const RecoveryTarget = if (@hasDecl(Application, "RecoveryTarget")) Application.RecoveryTarget else void;
    return struct {
        const Self = @This();
        pub const activate = Application.activate;
        a: std.mem.Allocator,
        profile: Profile,
        genesis: Genesis,
        journal: wal.WAL,
        journal_path: [:0]u8,
        // The catalog and router keep their original addresses while the
        // poisoned WAL is closed and replayed into a private replacement.
        journal_open: bool,
        log: Log,
        store: storage.ApplyStore,
        http: transport.StdHttpExecutor,
        resolver: @import("../replication/peer_resolver.zig").MemoryPeerResolver,
        voter: Voter,
        router: *Router,
        owns_router: bool,
        registration: Router.Registration,
        // WAL maintenance needs the selected directory. Donor reads use
        // the verified file held by the peer.
        snapshot_dir: ?std.Io.Dir,

        pub fn open(a: std.mem.Allocator, io: std.Io, profile: Profile, node: u64, peers: anytype, root: []const u8, key: [32]u8, context: ?*anyopaque) !*Self {
            return openOnRouter(a, io, profile, node, peers, root, key, context, null);
        }

        /// A shared listener keeps its router alive until this host drains.
        pub fn openOnRouter(a: std.mem.Allocator, io: std.Io, profile: Profile, node: u64, peers: anytype, root: []const u8, key: [32]u8, context: ?*anyopaque, shared: ?*Router) !*Self {
            return openInternal(a, io, profile, node, peers, root, key, context, shared, null);
        }

        pub fn openRestoring(a: std.mem.Allocator, io: std.Io, profile: Profile, node: u64, peers: anytype, root: []const u8, key: [32]u8, context: ?*anyopaque, target: RecoveryTarget) !*Self {
            return openInternal(a, io, profile, node, peers, root, key, context, null, target);
        }

        fn openInternal(a: std.mem.Allocator, io: std.Io, profile: Profile, node: u64, peers: anytype, root: []const u8, key: [32]u8, context: ?*anyopaque, shared: ?*Router, target: ?RecoveryTarget) !*Self {
            if (peers.len != voters or profile.group == 0 or !incarnation.isValid(profile.incarnation)) return Application.invalid_profile;
            const self = try a.create(Self);
            errdefer a.destroy(self);
            self.a = a;
            self.profile = profile;
            self.resolver = .init(a);
            errdefer self.resolver.deinit();
            var members: [voters]u64 = undefined;
            for (peers, &members) |peer, *member| {
                if (peer.node_id == 0) return error.InvalidConfiguration;
                member.* = peer.node_id;
                try self.resolver.upsert(profile.group, peer.node_id, &.{.{ .protocol = .http, .address = peer.raft_url }});
            }
            stable_sort.sort(u64, &members, {}, comptime std.sort.asc(u64));
            const cfg: Log.Config = .{ .node = node, .group = profile.group, .members = members, .epoch = 1, .ordered_membership = true, .incarnation = profile.incarnation, .application = Application.id };
            const parent_path = std.fs.path.dirname(root) orelse ".";
            if (profile.mode == .provision) try fs.createDirPathPortable(io, parent_path);
            const parent = try std.Io.Dir.cwd().openDir(io, parent_path, .{});
            defer parent.close(io);
            self.genesis = try Voter.openDirectory(io, parent, std.fs.path.basename(root), cfg, if (profile.mode == .provision) .provision else .recover);
            errdefer self.genesis.deinit();
            const migration = @import("../replication/replica_root.zig").metadata_migration_pending;
            if (self.genesis.dir.access(io, migration, .{})) |_| {
                return error.MetadataEncryptionMigrationPending;
            } else |err| if (err != error.FileNotFound) return err;
            const catalog_checkpoints = comptime @hasField(Profile, "compact_after_entries");
            var generation: ?voter_wal.Generation = if (catalog_checkpoints) try voter_wal.Generation.read(io, self.genesis.dir) else null;
            if (self.genesis.pending and generation != null) return error.InvalidReplicaEnrollment;
            self.journal_open = false;
            try self.openWal(root, generation, key);
            var wal_open = true;
            errdefer if (wal_open) self.closeWal();
            const projection = try std.fs.path.join(a, &.{ root, "metadata" });
            defer a.free(projection);
            self.store = try openProjection(a, projection, cfg, context, self.genesis.pending);
            errdefer self.store.deinit();
            if (@hasDecl(Application, "restoreProjection")) try Application.restoreProjection(self, key, target);
            const peer_frame_bytes = if (@hasDecl(Application, "max_frame_bytes")) Application.max_frame_bytes else 1 << 20;
            try @import("../replication/transport/mod.zig").initPeerExecutor(&self.http, a, peer_frame_bytes);
            errdefer self.http.deinit();
            try self.voter.init(a, &self.genesis, &self.log, &self.store, self.http.executor(), .{
                .key = key,
                .peer_resolver = self.resolver.resolver(),
                .max_frame_bytes = peer_frame_bytes,
                .request_timeout_ms = 2000,
                .decoder_version = if (@hasDecl(Application, "decoder_version")) Application.decoder_version else 0,
            });
            errdefer if (@hasDecl(Voter, "deinit")) self.voter.deinit();
            self.snapshot_dir = null;
            errdefer if (self.snapshot_dir) |dir| dir.close(io);
            errdefer self.voter.peer.selectCatalogSnapshot(null);
            if (catalog_checkpoints) {
                if (generation) |selected| try self.recoverCatalogCheckpoint(selected, key);
                if (profile.compact_after_entries) |threshold| {
                    if (threshold == 0) return error.InvalidConfiguration;
                    if (!self.genesis.pending) {
                        if (try self.prepareStartupCatalogCheckpoint(root, key, threshold)) |next| {
                            self.closeWal();
                            wal_open = false;
                            try self.openWal(root, next, key);
                            wal_open = true;
                            try self.recoverCatalogCheckpoint(next, key);
                            generation = next;
                        }
                    }
                }
                try voter_wal.Generation.reclaimSuperseded(generation, io, self.genesis.dir);
            }
            self.owns_router = shared == null;
            self.router = shared orelse blk: {
                const router = try a.create(Router);
                router.* = .{ .io = io, .alloc = a };
                break :blk router;
            };
            errdefer self.deinitOwnedRouter();
            self.registration = try self.voter.mount(&self.genesis, self.router);
            return self;
        }

        pub fn deinit(self: *Self) void {
            self.registration.unmount() catch unreachable;
            self.voter.peer.closeVoterSnapshotTransfers();
            self.voter.peer.selectCatalogSnapshot(null);
            self.deinitOwnedRouter();
            if (@hasDecl(Voter, "deinit")) self.voter.deinit();
            self.http.deinit();
            self.store.deinit();
            if (self.snapshot_dir) |dir| dir.close(self.genesis.io);
            self.closeWal();
            self.genesis.deinit();
            self.resolver.deinit();
            self.a.destroy(self);
        }

        fn walPath(self: *Self, root: []const u8, generation: ?voter_wal.Generation) ![:0]u8 {
            return if (generation) |selected|
                selected.walPath(self.a, root)
            else
                std.fmt.allocPrintSentinel(self.a, "{s}/" ++ voter_wal.wal_name, .{root}, 0);
        }

        fn openWal(self: *Self, root: []const u8, generation: ?voter_wal.Generation, key: [32]u8) !void {
            const path = try self.walPath(root, generation);
            errdefer self.a.free(path);
            self.log = try self.replayWal(&self.journal, path, generation, key);
            self.journal_path = path;
            self.log.store.capacity_observer = .{ .ptr = self, .freeBytes = walFreeBytes };
            self.journal_open = true;
        }

        fn walFreeBytes(ptr: *anyopaque) ?u64 {
            const self: *Self = @ptrCast(@alignCast(ptr));
            const fs_capacity = @import("antfly_platform").filesystem;
            const capacity = fs_capacity.capacity(self.journal_path) catch return null;
            return capacity.available_bytes;
        }

        fn replayWal(self: *Self, journal: *wal.WAL, path: [:0]const u8, generation: ?voter_wal.Generation, key: [32]u8) !Log {
            if (generation) |selected| {
                const dir = try selected.openForReplay(self.genesis.io, self.genesis.dir);
                dir.close(self.genesis.io);
            } else try voter_wal.checkInitialWal(self.genesis.io, self.genesis.dir, self.genesis.pending);
            journal.* = try replica_wal.open(self.genesis.io, path.ptr, self.genesis.config, self.genesis.pending);
            errdefer journal.abandonAfterCrash();
            const cfg = self.genesis.config;
            return if (generation) |selected|
                Log.recoverCompactedVoter(self.a, journal, cfg, selected.cut, .{
                    .snapshot = selected.snapshot,
                    .key = cfg.peerKey(key),
                })
            else
                self.genesis.openLog(self.a, journal);
        }

        fn closeWal(self: *Self) void {
            const poisoned = self.log.store.poisoned;
            self.log.deinit();
            if (self.journal_open) {
                if (poisoned) self.journal.abandonAfterCrash() else self.journal.close();
                self.journal_open = false;
            }
            self.a.free(self.journal_path);
        }

        pub const WalRecovery = enum { healthy, waiting, reopened };

        /// Slot zero is the selected file, followed by one transfer slot
        /// per voter. Match the sender's transfer-before-peer lock order.
        /// No descriptor borrows an opener or outlives its copied member.
        pub fn catalogSnapshotEnvelopes(self: *Self) ![voters + 1]?metadata_snapshot.FileReceipt {
            const peer = &self.voter.peer;
            const io = self.genesis.io;
            var locked: usize = 0;
            defer for (peer.voter_snapshot_transfers[0..locked]) |*transfer| transfer.mutex.unlock(io);
            for (&peer.voter_snapshot_transfers) |*transfer| {
                try transfer.mutex.lock(io);
                locked += 1;
            }
            try peer.mutex.lock(io);
            defer peer.mutex.unlock(io);
            if (!self.journal_open or self.log.store.poisoned or
                (self.snapshot_dir != null) != (peer.catalog_snapshot != null))
                return error.CatalogWalSelectionUncertain;
            var receipts: [voters + 1]?metadata_snapshot.FileReceipt = @splat(null);
            if (peer.catalog_snapshot) |file| receipts[0] = file.envelope;
            for (&peer.voter_snapshot_transfers, 1..) |*transfer, i| {
                if (transfer.image) |image| switch (image.source) {
                    .catalog => |file| receipts[i] = file.envelope,
                    .data => return error.CatalogWalSelectionUncertain,
                };
            }
            return receipts;
        }

        /// Only the catalog maintenance worker can replace the journal.
        /// Keep the old log fenced throughout replay, including failures.
        pub fn recoverDiskFullCatalog(self: *Self, root: []const u8, key: [32]u8) !WalRecovery {
            const peer = &self.voter.peer;
            const io = self.genesis.io;
            const failure = pressure: {
                try peer.mutex.lock(io);
                defer peer.mutex.unlock(io);
                break :pressure self.log.store.capacity_failure orelse return .healthy;
            };
            const fs_capacity = @import("antfly_platform").filesystem;
            if (!fs_capacity.capacity_supported) return .waiting;
            const generation = try voter_wal.Generation.read(io, self.genesis.dir);
            const path = try self.walPath(root, generation);
            defer self.a.free(path);
            if (!std.mem.eql(u8, path, self.journal_path)) return error.CatalogWalSelectionUncertain;
            if (!try voter_wal.canAttemptRecovery(io, path, (try fs_capacity.capacity(path)).available_bytes, failure))
                return .waiting;

            const prior = position: {
                try peer.mutex.lock(io);
                defer peer.mutex.unlock(io);
                std.debug.assert(self.log.store.poisoned);
                if (self.journal_open) {
                    self.journal.abandonAfterCrash();
                    self.journal_open = false;
                }
                break :position .{
                    self.log.store.last_lsn,
                    self.log.committed,
                    self.log.prefix_hash,
                };
            };
            var journal: wal.WAL = undefined;
            var replayed = try self.replayWal(&journal, path, generation, key);
            errdefer journal.abandonAfterCrash();
            defer replayed.deinit();
            const prior_lsn, const prior_commit, const prior_prefix = prior;
            if (replayed.store.last_lsn < prior_lsn or
                !std.mem.eql(u8, &prior_prefix, &try replayed.prefixHash(prior_commit)))
                return error.WrongApplicationHistory;
            var source: ?*metadata_snapshot.SnapshotFile = null;
            defer if (source) |file| file.release();
            if (generation) |selected| {
                const dir = try selected.openDir(io, self.genesis.dir);
                defer dir.close(io);
                var image = try self.loadCatalogCheckpoint(dir, selected, key);
                defer image.deinit();
                source = image.source.retain();
            }

            try peer.mutex.lock(io);
            defer peer.mutex.unlock(io);
            const cfg = replayed.config;
            const applied = try @import("quepaxa_catalog.zig").verifiedAppliedIndex(&replayed, &self.store, cfg.group);
            try self.store.requireMetadataIncarnation(cfg.group, cfg.incarnation);
            if (generation != null)
                try replayed.confirmCompactedApplication(.{ .index = applied, .hash = try replayed.prefixHash(applied) });

            if ((generation != null) != (peer.catalog_snapshot != null) or
                (generation != null) != (self.snapshot_dir != null))
                return error.CatalogWalSelectionUncertain;
            peer.selectCatalogSnapshot(source);
            self.journal = journal;
            self.journal_open = true;
            self.log.exchangeVoterHistory(&replayed);
            self.log.store.wal = &self.journal;
            self.log.store.capacity_observer = .{ .ptr = self, .freeBytes = walFreeBytes };
            return .reopened;
        }

        fn loadCatalogCheckpoint(self: *Self, dir: std.Io.Dir, generation: voter_wal.Generation, key: [32]u8) !metadata_snapshot.Snapshot.FileImage {
            const cfg = self.genesis.config;
            var owner: [128]u8 = undefined;
            var image = try metadata_snapshot.Snapshot.openGeneration(self.a, self.genesis.io, dir, voter_wal.snapshot_name, cfg.group, generation.snapshot.index, cfg.epoch, cfg.peerKey(key), Log.PeerProtocol.max_handoff_snapshot_bytes, try metadata_snapshot.protection(&owner, cfg));
            errdefer image.deinit();
            if (image.snapshot.index != generation.snapshot.index or !std.meta.eql(image.snapshot.prefix, generation.snapshot.hash))
                return error.InvalidMetadataSnapshot;
            return image;
        }

        /// Take the directory and retain the authenticated file together.
        /// Only called before router admission or under the peer mutex.
        fn selectCatalogSnapshot(self: *Self, dir: std.Io.Dir, source: *metadata_snapshot.SnapshotFile) void {
            self.voter.peer.selectCatalogSnapshot(source);
            if (self.snapshot_dir) |prior| prior.close(self.genesis.io);
            self.snapshot_dir = dir;
        }

        /// The selector is synced before replacing the projection. A crash
        /// between them reopens the same candidate and retries the exact install.
        fn recoverCatalogCheckpoint(self: *Self, generation: voter_wal.Generation, key: [32]u8) !void {
            const dir = try generation.openDir(self.genesis.io, self.genesis.dir);
            errdefer dir.close(self.genesis.io);
            var image = try self.loadCatalogCheckpoint(dir, generation, key);
            defer image.deinit();
            const group = self.log.config.group;
            if (try self.voter.catalog.appliedIndex(group) < generation.snapshot.index)
                try metadata_snapshot.installVerifiedSnapshot(&self.voter.catalog, image.snapshot);
            try self.store.requireMetadataIncarnation(group, self.log.config.incarnation);
            const applied = try self.voter.catalog.appliedIndex(group);
            try self.log.confirmCompactedApplication(.{ .index = applied, .hash = try self.log.prefixHash(applied) });
            self.selectCatalogSnapshot(dir, image.source);
        }

        /// Stage an online checkpoint from the applied catalog cut. Live
        /// pruning requires every other voter to have learned that cut, so
        /// a serving voter never needs to restart to cross the new floor.
        pub fn compactLiveCatalog(self: *Self, root: []const u8, key: [32]u8, threshold: u64) !bool {
            const io = self.genesis.io;
            const peer = &self.voter.peer;
            const cfg = self.log.config;
            {
                try peer.mutex.lock(io);
                defer peer.mutex.unlock(io);
                const applied = try self.voter.catalog.appliedIndex(cfg.group);
                const previous = if (self.log.compacted_snapshot) |snapshot| snapshot.index else 0;
                if (applied -| previous < threshold) return false;
            }
            try peer.checkMaintenanceQuorum();
            var captured: ?metadata_snapshot.Pinned = try metadata_snapshot.pinSnapshot(&self.voter.catalog);
            defer if (captured) |pin| pin.deinit();
            const signing_key = cfg.peerKey(key);
            const anchor: @FieldType(Log.Compaction, "snapshot") = .{ .index = captured.?.index, .hash = captured.?.prefix };
            const pinned, const value = cut: {
                try peer.mutex.lock(io);
                defer peer.mutex.unlock(io);
                if (!std.meta.eql(try self.log.prefixHash(anchor.index), anchor.hash)) return error.WrongApplicationHistory;
                const prior: ?Log.Compaction = if (self.log.compacted_snapshot) |selected|
                    .{ .snapshot = selected, .key = signing_key }
                else
                    null;
                if (anchor.index -| (if (prior) |previous| previous.snapshot.index else 0) < threshold) return false;
                const decision = (try self.log.decision(try self.log.slot(anchor.index))) orelse return error.WrongApplicationHistory;
                break :cut .{ try self.log.pinVoterRewrite(prior), decision };
            };
            for (cfg.members) |node| {
                if (node == cfg.node) continue;
                const donor = try peer.voterHistoryClient(node, anchor.index, .{
                    .deadline_ns = @import("antfly_platform").time.monotonicNs() +| 2 * std.time.ns_per_s,
                });
                const entry = donor.compactedVoterHistoryEntry(self.a, anchor.index) catch |err| switch (err) {
                    error.Canceled, error.OutOfMemory => return err,
                    else => return false,
                };
                defer entry.deinit(self.a);
                if (entry.value != value or entry.slot.configuration != cfg.epoch) return error.WrongApplicationHistory;
            }
            const root_dir = self.genesis.dir;
            const generation = try voter_wal.Generation.stage(io, root_dir, pinned.cut, anchor);
            var publishing = false;
            var installed = false;
            defer if (installed) {
                voter_wal.Generation.reclaimSuperseded(generation, io, root_dir) catch |err|
                    std.log.warn("QuePaxa catalog WAL cleanup deferred err={s}", .{@errorName(err)});
            } else if (!publishing) {
                root_dir.deleteTree(io, &generation.name()) catch {};
            };
            const dir = try generation.openDir(io, root_dir);
            defer if (!installed) dir.close(io);
            {
                const file = try snapshot_files.create(io, dir, voter_wal.snapshot_name, .exclusive);
                defer file.close(io);
                var owner: [128]u8 = undefined;
                try captured.?.writeGeneration(self.a, io, file, cfg.epoch, signing_key, Log.PeerProtocol.max_handoff_snapshot_bytes, try metadata_snapshot.protection(&owner, cfg));
                captured.?.deinit();
                captured = null;
                try file.sync(io);
            }
            // Verify the staged file before it can replace the recovery root.
            var verified = try self.loadCatalogCheckpoint(dir, generation, key);
            var files: voter_wal.StagedFiles = .{ .snapshot = verified.verified_stat, .journal = undefined };
            const source = verified.source.retain();
            defer source.release();
            verified.deinit();
            const path = try generation.walPath(self.a, root);
            defer if (!installed) self.a.free(path);
            var candidate = try replica_wal.openStaged(io, dir, path.ptr, cfg, &files.journal);
            defer candidate.close();
            var rewrite = try pinned.prepare(self.a, &candidate, .{ .snapshot = anchor, .key = signing_key });
            defer rewrite.deinit();
            try files.requireCurrent(io, dir);
            try peer.beginMaintenanceDrain();
            defer peer.endMaintenanceDrain();

            try peer.mutex.lock(io);
            defer peer.mutex.unlock(io);
            try rewrite.finish(&self.log);
            const applied = try self.voter.catalog.appliedIndex(cfg.group);
            try rewrite.log.confirmCompactedApplication(.{ .index = applied, .hash = try self.log.prefixHash(applied) });
            try candidate.sync(true);
            try self.publishLiveGenerationLocked(&publishing, generation, &files, dir, source, path, &candidate, &rewrite.log, null);
            installed = true;
            return true;
        }

        const ProjectionInstall = struct { bytes: []const u8, prior: ?[32]u8 };

        fn publishLiveGenerationLocked(self: *Self, publishing: *bool, generation: voter_wal.Generation, files: *const voter_wal.StagedFiles, dir: std.Io.Dir, source: *metadata_snapshot.SnapshotFile, path: [:0]u8, candidate: *wal.WAL, replacement: *Log, projection: ?ProjectionInstall) !void {
            // Rename or projection application may already be durable when
            // an operation fails. Keep both generations and stop voting.
            self.selectLiveGenerationLocked(publishing, generation, files, projection, replacement) catch |err| {
                // No selector replacement or projection change was attempted.
                // The worker can release the private stage and retry later.
                if (!publishing.*) return err;
                std.log.err("QuePaxa catalog WAL selection failed err={s}", .{@errorName(err)});
                self.log.store.poisoned = true;
                return error.CatalogWalSelectionUncertain;
            };
            std.mem.swap(wal.WAL, &self.journal, candidate);
            self.a.free(self.journal_path);
            self.journal_path = path;
            self.log.exchangeVoterHistory(replacement);
            self.log.store.wal = &self.journal;
            replacement.store.wal = candidate;
            self.log.store.capacity_observer = .{ .ptr = self, .freeBytes = walFreeBytes };
            self.selectCatalogSnapshot(dir, source);
        }

        fn selectLiveGenerationLocked(self: *Self, publishing: *bool, generation: voter_wal.Generation, files: *const voter_wal.StagedFiles, projection: ?ProjectionInstall, replacement: *Log) !void {
            try generation.publishTracked(self.genesis.io, self.genesis.dir, files, publishing);
            if (projection) |input| {
                const cfg = self.log.config;
                try self.store.installQuePaxaSnapshot(self.a, cfg.group, generation.snapshot.index, input.bytes, input.prior, generation.snapshot.hash);
                try self.store.requireMetadataIncarnation(cfg.group, cfg.incarnation);
                const applied = try @import("quepaxa_catalog.zig").verifiedAppliedIndex(replacement, &self.store, cfg.group);
                try replacement.confirmCompactedApplication(.{ .index = applied, .hash = try replacement.prefixHash(applied) });
            }
        }

        /// Fetch a donor checkpoint while the existing voter remains live.
        /// Finish against the recipient's live WAL before publication.
        pub fn recoverLiveCatalog(self: *Self, root: []const u8, key: [32]u8, stop: @import("antfly_local_sources").api_operation.CancellationToken) !bool {
            const peer = &self.voter.peer;
            const io = self.genesis.io;
            const cfg = self.log.config;
            const committed = cut: {
                try peer.mutex.lock(io);
                defer peer.mutex.unlock(io);
                break :cut self.log.committed;
            };
            for (cfg.members) |node| {
                if (node == cfg.node) continue;
                var donor = (peer.voterSnapshotDonor(self.a, node, .{
                    .deadline_ns = @import("antfly_platform").time.monotonicNs() +| 2 * std.time.ns_per_s,
                    .cancellation = stop,
                }) catch |err| switch (err) {
                    error.Canceled, error.OutOfMemory => return err,
                    else => continue,
                }) orelse continue;
                if (donor.snapshot.index <= committed) continue;
                // Discovery is over. As for a mounted data voter, bound each
                // RPC and honor shutdown across the whole repair. Applying a
                // fixed wall-clock limit to the snapshot and all its history
                // can prevent a healthy, slow link from ever catching up.
                donor.history.transfer.context = .{ .cancellation = stop };
                if (self.installLiveDonor(root, key, donor)) |installed| {
                    if (installed) return true;
                } else |err| switch (err) {
                    error.HandoffUnavailable, error.IncompleteApplicationSnapshot, error.ApplicationSnapshotUnavailable, error.ConnectionRefused, error.DeadlineExceeded, error.Timeout => continue,
                    else => return err,
                }
            }
            return false;
        }

        fn stageCatalogSnapshot(self: *Self, donor: Peer.VoterSnapshotDonor, dir: std.Io.Dir) !void {
            var source = donor;
            source.history.transfer.required_snapshot_prefix = try metadata_snapshot.requiredPrefix(self.log.config);
            try source.stageSnapshot(self.a, self.genesis.io, self.genesis.dir, dir);
        }

        fn installLiveDonor(self: *Self, root: []const u8, key: [32]u8, donor: Peer.VoterSnapshotDonor) !bool {
            const io = self.genesis.io;
            const peer = &self.voter.peer;
            const cfg = self.log.config;
            const signing_key = cfg.peerKey(key);
            const anchor = donor.snapshot;
            const root_dir = self.genesis.dir;
            const generation = try voter_wal.Generation.stageSnapshotInstall(io, root_dir, anchor);
            var publishing = false;
            var installed = false;
            defer if (installed) {
                voter_wal.Generation.reclaimSuperseded(generation, io, root_dir) catch |err|
                    std.log.warn("QuePaxa catalog WAL cleanup deferred err={s}", .{@errorName(err)});
            } else if (!publishing) {
                root_dir.deleteTree(io, &generation.name()) catch {};
            };
            const dir = try generation.openDir(io, root_dir);
            defer if (!installed) dir.close(io);
            try self.stageCatalogSnapshot(donor, dir);
            var image = try self.loadCatalogCheckpoint(dir, generation, key);
            defer image.deinit();
            const pinned = cut: {
                try peer.mutex.lock(io);
                defer peer.mutex.unlock(io);
                if (anchor.index <= self.log.committed or anchor.index < self.log.highest_observed) return false;
                const prior: ?Log.Compaction = if (self.log.compacted_snapshot) |selected|
                    .{ .snapshot = selected, .key = signing_key }
                else
                    null;
                break :cut try self.log.pinVoterRewrite(prior);
            };
            const path = try generation.walPath(self.a, root);
            defer if (!installed) self.a.free(path);
            var files: voter_wal.StagedFiles = .{ .snapshot = image.verified_stat, .journal = undefined };
            var candidate = try replica_wal.openStaged(io, dir, path.ptr, cfg, &files.journal);
            defer candidate.close();
            var history = donor.history.stream();
            defer history.deinit(self.a);
            var replacement = try pinned.prepareCatchUp(self.a, &candidate, &history, .{ .snapshot = anchor, .key = signing_key });
            defer replacement.deinit();
            try candidate.sync(true);

            try peer.mutex.lock(io);
            defer peer.mutex.unlock(io);
            try donor.history.transfer.context.ensureActive();
            if (!try pinned.finishCatchUp(&self.log, &replacement)) return false;
            const applied = try self.voter.catalog.appliedIndex(cfg.group);
            const prior = if (applied == 0) null else try self.log.prefixHash(applied);
            try self.publishLiveGenerationLocked(&publishing, generation, &files, dir, image.source, path, &candidate, &replacement, .{ .bytes = image.snapshot.payload, .prior = prior });
            installed = true;
            return true;
        }

        fn prepareStartupCatalogCheckpoint(self: *Self, root: []const u8, key: [32]u8, threshold: u64) !?voter_wal.Generation {
            const group = self.log.config.group;
            // The replica has not registered its peer or public routes. A
            // current voter can supply a newer checkpoint before we vote.
            for (self.log.config.members) |node| {
                if (node == self.log.config.node) continue;
                const context: @import("antfly_local_sources").api_operation.RequestContext = .{
                    .deadline_ns = @import("antfly_platform").time.monotonicNs() +| 2 * std.time.ns_per_s,
                };
                var donor = (self.voter.peer.voterSnapshotDonor(self.a, node, context) catch |err| switch (err) {
                    error.Canceled, error.OutOfMemory => return err,
                    else => continue,
                }) orelse continue;
                if (donor.snapshot.index <= self.log.committed or donor.snapshot.index < self.log.highest_observed) continue;
                donor.history.transfer.context.deadline_ns = @import("antfly_platform").time.monotonicNs() +| 60 * std.time.ns_per_s;
                return self.writeCatalogGeneration(root, key, donor.snapshot, donor) catch |err| switch (err) {
                    error.HandoffUnavailable,
                    error.IncompleteApplicationSnapshot,
                    error.ApplicationSnapshotUnavailable,
                    error.ConnectionRefused,
                    error.DeadlineExceeded,
                    error.Timeout,
                    => continue,
                    else => return err,
                };
            }
            const applied = try self.voter.catalog.appliedIndex(group);
            const prior = if (self.log.compacted_snapshot) |snapshot| snapshot.index else 0;
            if (applied -| prior < threshold) return null;
            return try self.writeCatalogGeneration(root, key, .{ .index = applied, .hash = try self.log.prefixHash(applied) }, null);
        }

        fn writeCatalogGeneration(self: *Self, root: []const u8, key: [32]u8, anchor: @FieldType(Log.Compaction, "snapshot"), donor: ?Peer.VoterSnapshotDonor) !voter_wal.Generation {
            const io = self.genesis.io;
            const root_dir = self.genesis.dir;
            const cfg = self.log.config;
            const cut = if (donor == null) @TypeOf(anchor){ .index = self.log.committed, .hash = self.log.prefix_hash } else anchor;
            const generation = if (donor == null)
                try voter_wal.Generation.stage(io, root_dir, cut, anchor)
            else
                try voter_wal.Generation.stageSnapshotInstall(io, root_dir, anchor);
            var publishing = false;
            errdefer if (!publishing) root_dir.deleteTree(io, &generation.name()) catch {};
            const dir = try generation.openDir(io, root_dir);
            defer dir.close(io);
            if (donor) |source| {
                try self.stageCatalogSnapshot(source, dir);
            } else {
                const file = try snapshot_files.create(io, dir, voter_wal.snapshot_name, .exclusive);
                defer file.close(io);
                const captured = try metadata_snapshot.pinSnapshot(&self.voter.catalog);
                defer captured.deinit();
                var owner: [128]u8 = undefined;
                try captured.writeGeneration(self.a, io, file, cfg.epoch, cfg.peerKey(key), Log.PeerProtocol.max_handoff_snapshot_bytes, try metadata_snapshot.protection(&owner, cfg));
                try file.sync(io);
            }
            var snapshot = try self.loadCatalogCheckpoint(dir, generation, key);
            defer snapshot.deinit();
            const path = try generation.walPath(self.a, root);
            defer self.a.free(path);
            const compaction: Log.Compaction = .{ .snapshot = anchor, .key = cfg.peerKey(key) };
            var files: voter_wal.StagedFiles = .{ .snapshot = snapshot.verified_stat, .journal = undefined };
            {
                var candidate = try replica_wal.openStaged(io, dir, path.ptr, cfg, &files.journal);
                defer candidate.close();
                if (donor) |source| {
                    var history = source.history.stream();
                    defer history.deinit(self.a);
                    try self.log.writeCaughtUpVoter(self.a, &candidate, &history, compaction);
                } else {
                    const staged = try self.voter.catalog.stageCompactedWal(&candidate, snapshot.encoded());
                    if (!std.meta.eql(staged.cut, cut) or staged.source_lsn != self.journal.lastLsn()) return error.WrongApplicationHistory;
                }
                try candidate.sync(true);
            }
            {
                try files.requireCurrent(io, dir);
                var candidate = try replica_wal.readRetained(io, path.ptr, cfg, .wal);
                defer candidate.close();
                var recovered = try Log.recoverCompactedVoter(self.a, &candidate, cfg, cut, compaction);
                defer recovered.deinit();
                try recovered.confirmCompactedApplication(anchor);
            }
            try generation.publishTracked(io, root_dir, &files, &publishing);
            return generation;
        }

        fn deinitOwnedRouter(self: *Self) void {
            if (!self.owns_router) return;
            self.router.deinit();
            self.a.destroy(self.router);
        }
    };
}
