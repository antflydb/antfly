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

//! Local lifecycle of a table voter. The data server owns the listener,
//! placement authority, and the shared application and storage owners.
const std = @import("std");
const replica = @import("quepaxa_replica.zig");
const table = @import("quepaxa_table.zig");
const transport = @import("../common/http/mod.zig");
const resolver = @import("../replication/peer_resolver.zig");
const history = @import("quepaxa_history_archives.zig");
const ReadyCut = @import("../metadata/quepaxa_successor_plan.zig").ReadyCut;
const CatalogIdentity = @import("../metadata/api.zig").CatalogIdentity;
const Checkpoint = @import("../quepaxa/checkpoint.zig").CheckpointedApply;

const operation = @import("antfly_local_sources").api_operation;

pub fn successorReplicaPath(a: std.mem.Allocator, genesis_path: []const u8, epoch: u64) ![]const u8 {
    return std.fmt.allocPrint(a, "{s}-quepaxa-epoch-{d}", .{ genesis_path, epoch });
}

pub fn learnerCheckpointPath(a: std.mem.Allocator, genesis_path: []const u8, plan_digest: [32]u8) ![]const u8 {
    return std.fmt.allocPrint(a, "{s}-learner-{s}.snapshot", .{ genesis_path, &std.fmt.bytesToHex(plan_digest, .lower) });
}

test "QuePaxa automatic compaction backs off and wakes on apply progress" {
    var retry: Host.CompactionRetry = .{};
    const jitter_ms = 999;
    for ([_]i96{ 1_000, 2_000, 4_000, 8_000, 10_000, 10_000 }) |delay_ms| {
        const now = retry.at;
        retry.schedule(now, jitter_ms, true, .preflight_quorum_unavailable);
        try std.testing.expectEqual(now + (delay_ms + jitter_ms) * std.time.ns_per_ms, retry.at);
    }
    retry.schedule(0, 0, true, .cooldown);
    try std.testing.expectEqual(@as(i96, 10 * std.time.ns_per_s), retry.at);
    retry.schedule(0, 0, true, .preflight_quorum_unavailable);
    try std.testing.expectEqual(@as(i96, std.time.ns_per_s), retry.at);

    retry.schedule(0, jitter_ms, false, .cooldown);
    try std.testing.expectEqual(@as(i96, 1_999 * std.time.ns_per_ms), retry.at);

    retry.schedule(0, 0, true, .{ .application_checkpoint = 7 });
    try std.testing.expect(!retry.ready(0, null));
    try std.testing.expect(!retry.ready(0, 7));
    try std.testing.expect(retry.ready(0, 8));
    try std.testing.expect(retry.ready(retry.at, 7));
    retry.schedule(0, 0, true, .cooldown);
    try std.testing.expect(!retry.ready(0, 8));
}

pub const Host = struct {
    const peer_frame_bytes = 16 * 1024 * 1024;

    pub const Roster = @import("../metadata/initial_placement.zig").HostedRoster;
    pub fn ReplicaFor(comptime roster: Roster) type {
        return replica.Replica(@backingInt(roster));
    }

    pub const Replica = ReplicaFor(.three);
    const SingleVoterReplica = ReplicaFor(.one);
    pub const FiveVoterReplica = ReplicaFor(.five);
    const HistoryArchive = union(Roster) {
        one: *history.Archive(SingleVoterReplica),
        three: *history.Archive(Replica),
        five: *history.Archive(FiveVoterReplica),

        fn deinit(self: HistoryArchive, a: std.mem.Allocator) void {
            switch (self) {
                inline else => |archive| archive.deinit(a),
            }
        }
    };

    pub const MountedReplica = union(Roster) {
        one: *SingleVoterReplica,
        three: *Replica,
        five: *FiveVoterReplica,

        pub fn deinit(self: MountedReplica) void {
            switch (self) {
                inline else => |opened| opened.deinit(),
            }
        }

        pub fn as(self: MountedReplica, comptime R: type) ?*R {
            return switch (self) {
                inline else => |opened| if (@TypeOf(opened) == *R) opened else null,
            };
        }

        pub fn placementVersion(self: MountedReplica) u64 {
            return switch (self) {
                inline else => |opened| opened.placement_version,
            };
        }

        pub fn publicServing(self: MountedReplica) bool {
            return switch (self) {
                inline else => |opened| opened.mount.publicServing(),
            };
        }

        pub fn diskSpaceAllowsWalRecovery(self: MountedReplica) bool {
            return switch (self) {
                inline else => |opened| opened.diskSpaceAllowsWalRecovery(),
            };
        }

        pub fn hasSnapshotHint(self: MountedReplica) bool {
            return switch (self) {
                inline else => |opened| opened.hasSnapshotHint(),
            };
        }
    };

    pub const VoterSet = struct {
        members: [5]u64 = @splat(0),
        count: u16,

        pub fn nodes(self: *const VoterSet) []const u64 {
            return self.members[0..self.count];
        }
    };
    pub const default_compaction_slots: u64 = 4096;
    const follower_workers = 4;

    alloc: std.mem.Allocator,
    io: std.Io,
    key: [32]u8,
    router: replica.Router,
    endpoints: resolver.MemoryPeerResolver,
    executor: transport.StdHttpExecutor,
    followers: Replica.FollowerScheduler,
    five_voter_followers: ?FiveVoterReplica.FollowerScheduler = null,
    mutex: std.Io.Mutex = .init,
    table_host: ?*table.TableHost = null,
    // Retain classification after draining a QuePaxa assignment. Native
    // Raft return targets also reserve a route before the listener starts.
    groups: std.AutoHashMapUnmanaged(u64, Mount) = .empty,
    next_mount_generation: u64 = 1,
    history_archives: std.ArrayList(HistoryArchive) = .empty,
    history_catalog: ?CatalogIdentity = null,
    history_probe_index: usize = 0,
    history_probe_at: i96 = 0,
    // Reconciliation owns the slot. The worker only writes its result.
    snapshot_repair: ?SnapshotRepair = null,
    snapshot_tasks: std.Io.Group = .init,

    compaction_requested: ?u64 = null,
    compaction_after_slots: u64 = 0,
    compaction: ?CompactionJob = null,
    compaction_tasks: std.Io.Group = .init,

    const CompactionStage = union(Roster) {
        one: *SingleVoterReplica.MountedCompaction,
        three: *Replica.MountedCompaction,
        five: *FiveVoterReplica.MountedCompaction,

        fn deinit(self: CompactionStage) void {
            switch (self) {
                inline else => |stage| stage.deinit(),
            }
        }
    };

    const CompactionJob = struct {
        group: u64,
        source: MountedReplica,
        automatic: bool,
        ready: std.atomic.Value(bool) = .init(false),
        result: anyerror!?CompactionStage = null,
        retry: CompactionRetryReason = .cooldown,

        fn prepare(self: *CompactionJob) void {
            self.result = self.stage();
            self.ready.store(true, .release);
        }

        fn stage(self: *CompactionJob) anyerror!?CompactionStage {
            if (self.automatic) switch (self.source) {
                inline else => |opened| opened.peer.checkMaintenanceQuorum() catch |err| {
                    if (err == error.ApplicationDecoderUnavailable) self.retry = .preflight_quorum_unavailable;
                    return err;
                },
            };
            var blocked_at: ?u64 = null;
            errdefer if (blocked_at) |index| {
                self.retry = .{ .application_checkpoint = index };
            };
            return switch (self.source) {
                inline else => |opened, kind| @unionInit(CompactionStage, @tagName(kind), try opened.captureMountedCompaction(&blocked_at)),
            };
        }
    };

    pub const SnapshotRepairTarget = struct {
        group: u64,
        placement_version: u64,
        catalog: CatalogIdentity,
    };

    const SnapshotRepairStage = union(Roster) {
        one: *SingleVoterReplica.MountedSnapshotCatchUp,
        three: *Replica.MountedSnapshotCatchUp,
        five: *FiveVoterReplica.MountedSnapshotCatchUp,

        fn deinit(self: SnapshotRepairStage) void {
            switch (self) {
                inline else => |stage| stage.deinit(),
            }
        }
    };

    const SnapshotRepair = struct {
        target: SnapshotRepairTarget,
        root_path: []const u8,
        mounted: MountedReplica,
        canceled: std.atomic.Value(bool) = .init(false),
        ready: std.atomic.Value(bool) = .init(false),
        result: anyerror!?SnapshotRepairStage = null,

        fn prepare(self: *SnapshotRepair, donor: u64) void {
            self.result = self.stage(donor);
            self.ready.store(true, .release);
        }

        fn stage(self: *SnapshotRepair, donor: u64) !?SnapshotRepairStage {
            const context: operation.RequestContext = .{ .cancellation = .fromAtomic(&self.canceled) };
            return switch (self.mounted) {
                inline else => |opened, kind| if (try opened.prepareSnapshotCatchUp(self.root_path, donor, context)) |candidate|
                    @unionInit(SnapshotRepairStage, @tagName(kind), candidate)
                else
                    null,
            };
        }
    };

    const Mount = struct {
        replica: ?MountedReplica = null,
        generation: u64 = 0,
        missing_log_reported: bool = false,
        retained_merge: ?u64 = null,
        compaction_retry: CompactionRetry = .{},
        open_retry: ?OpenRetry = null,
    };

    const OpenRetry = struct {
        wal_recovery: bool,
        placement_version: u64,
        retry_at: i96,
    };

    const CompactionRetryReason = union(enum) {
        cooldown,
        preflight_quorum_unavailable,
        application_checkpoint: u64,
    };

    const CompactionRetry = struct {
        at: i96 = 0,
        quorum_failures: u3 = 0,
        apply_after: ?u64 = null,

        fn schedule(self: *CompactionRetry, now: i96, jitter_ms: u16, automatic: bool, reason: CompactionRetryReason) void {
            self.apply_after = if (reason == .application_checkpoint) reason.application_checkpoint else null;
            const automatic_delay_ms = 10_000;
            const delay_ms: i96 = if (automatic and reason == .preflight_quorum_unavailable) retry: {
                // This check precedes snapshot I/O. Probe a returning voter
                // promptly while limiting traffic during sustained outages.
                const backoff = @min(automatic_delay_ms, @as(i96, 1_000) << self.quorum_failures);
                self.quorum_failures = @min(self.quorum_failures + 1, 4);
                break :retry backoff;
            } else cooldown: {
                self.quorum_failures = 0;
                break :cooldown if (automatic) automatic_delay_ms else 1_000;
            };
            self.at = now +| ((delay_ms + jitter_ms) * std.time.ns_per_ms);
        }

        fn ready(self: CompactionRetry, now: i96, applied: ?u64) bool {
            if (now >= self.at) return true;
            const blocked_at = self.apply_after orelse return false;
            return if (applied) |index| index > blocked_at else false;
        }
    };

    pub fn init(a: std.mem.Allocator, io: std.Io, key: [32]u8) !*Host {
        const host = try a.create(Host);
        errdefer a.destroy(host);
        host.* = .{
            .alloc = a,
            .io = io,
            .key = key,
            .router = .{ .alloc = a, .io = io },
            .endpoints = .init(a),
            .executor = undefined,
            .followers = .{ .io = io },
        };
        try @import("../replication/transport/mod.zig").initPeerExecutor(&host.executor, a, peer_frame_bytes);
        errdefer host.executor.deinit();
        try host.followers.start(follower_workers);
        return host;
    }

    pub fn bind(self: *Host, node: u64, catalog: CatalogIdentity) !*table.TableHost {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        if (self.table_host) |host| {
            if (host.node != node or host.metadata_group != catalog.metadata_group_id or
                !std.mem.eql(u8, &host.metadata_incarnation, &catalog.metadata_incarnation))
                return error.CatalogGenerationChanged;
            return host;
        }
        const host = try self.alloc.create(table.TableHost);
        host.* = .{
            .alloc = self.alloc,
            .io = self.io,
            .node = node,
            .metadata_group = catalog.metadata_group_id,
            .metadata_incarnation = catalog.metadata_incarnation,
        };
        self.table_host = host;
        return host;
    }

    pub const Route = union(enum) {
        raft,
        unavailable,
        mounted: *table.TableHost,
    };

    pub fn route(self: *Host, group: u64) Route {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        const entry = self.groups.get(group) orelse return .raft;
        const mounted = entry.replica orelse return .unavailable;
        if (entry.retained_merge != null or !mounted.publicServing()) return .unavailable;
        return .{ .mounted = self.table_host.? };
    }

    /// Changes on every mount, including a reopen of the same storage root.
    pub fn localMountGeneration(self: *Host, group: u64) ?u64 {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        const mount = self.groups.get(group) orelse return null;
        return if (mount.replica != null) mount.generation else null;
    }

    pub fn mountedPlacementVersion(self: *Host, group: u64) ?u64 {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        const entry = self.groups.get(group) orelse return null;
        const mounted = entry.replica orelse return null;
        return mounted.placementVersion();
    }

    /// Membership from the mounted manifest at the observed catalog placement.
    /// The report uses only this roster, so ordinary Raft role fields stay empty.
    pub fn publicVoters(self: *Host, group: u64, placement_version: u64) ?VoterSet {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        const entry = self.groups.get(group) orelse return null;
        const mounted = entry.replica orelse return null;
        if (entry.retained_merge != null or !mounted.publicServing()) return null;
        return switch (mounted) {
            inline else => |opened| set: {
                if (opened.placement_version != placement_version) return null;
                const members = opened.log.config.members;
                var set: VoterSet = .{ .count = members.len };
                @memcpy(set.members[0..members.len], &members);
                break :set set;
            },
        };
    }

    pub fn splitCutoverReady(self: *Host, group: u64, request: @import("../metadata/quepaxa_split_cutover.zig").Readiness) bool {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        const entry = self.groups.get(group) orelse return false;
        const mounted = entry.replica orelse return false;
        return switch (mounted) {
            inline else => |opened| ready: {
                const binding = opened.mount.binding;
                const cfg = opened.log.config;
                break :ready cfg.node == request.node_id and cfg.epoch == request.epoch and
                    binding.table_id == request.table_id and binding.metadata_group == request.metadata_group and
                    std.meta.eql(binding.metadata_incarnation, request.metadata_incarnation);
            },
        };
    }

    pub fn hasMergeArtifactOwner(self: *Host, group: u64, table_name: []const u8, table_id: u64) bool {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        const entry = self.groups.get(group) orelse return false;
        const mounted = entry.replica orelse return false;
        return switch (mounted) {
            inline else => |opened| entry.retained_merge == null and opened.mount.publicServing() and opened.mount.binding.table_id == table_id and
                std.mem.eql(u8, opened.mount.binding.table, table_name),
        };
    }

    pub fn workRoutingMount(self: *Host, group: u64, request: @import("../replication/shard_work_routing.zig").Request, work: ?table.WorkToken) ?*table.TableHost {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        const entry = self.groups.get(group) orelse return null;
        const mounted = entry.replica orelse return null;
        switch (mounted) {
            inline else => |opened| {
                const binding = opened.mount.binding;
                const cfg = opened.log.config;
                if (entry.retained_merge != request.retained_merge or
                    (entry.retained_merge == null and !opened.mount.publicServing()) or
                    opened.placement_version != request.placement_version or
                    cfg.node != request.node or binding.table_id != request.table_id or
                    binding.metadata_group != request.metadata_group or !std.meta.eql(binding.metadata_incarnation, request.metadata_incarnation))
                    return null;
                if (work) |token| {
                    if (token.group != group or token.node != cfg.node or token.application != cfg.application or
                        token.configuration != cfg.epoch or !std.meta.eql(@as(?[32]u8, token.incarnation), cfg.incarnation))
                        return null;
                }
            },
        }
        return self.table_host;
    }

    pub fn splitDestination(self: *Host, group: u64, table_name: []const u8) !*table.TableHost {
        return self.successorReceiver(group, table_name, true);
    }

    /// A sealed decision can recover an installed successor before an old
    /// split child is public again. Ordinary routes still require publicServing.
    pub fn successorReceiver(self: *Host, group: u64, table_name: []const u8, child: bool) !*table.TableHost {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        const entry = self.groups.get(group) orelse return error.GroupLeaderUnavailable;
        if (entry.retained_merge != null) return error.TopologyChanged;
        const mounted = entry.replica orelse return error.GroupLeaderUnavailable;
        switch (mounted) {
            inline else => |opened| {
                const binding = opened.mount.binding;
                if ((child and binding.split_binding == null) or !std.mem.eql(u8, binding.table, table_name))
                    return error.TopologyChanged;
            },
        }
        return self.table_host.?;
    }

    pub fn mountedSplitReservation(self: *Host, group: u64) ?@import("../metadata/initial_placement.zig").SplitReservation {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        const mounted = (self.groups.get(group) orelse return null).replica orelse return null;
        return switch (mounted) {
            inline else => |opened| if (opened.mount.binding.split_binding) |binding| binding.reservation else null,
        };
    }

    /// Caller holds the data server's reconciliation lock for the borrow.
    pub fn mountedReplica(self: *Host, group: u64) ?MountedReplica {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        const entry = self.groups.get(group) orelse return null;
        return entry.replica;
    }

    pub fn peerConfig(self: *Host) @FieldType(Replica.Options, "peer") {
        return self.peerConfigFor(Replica);
    }

    pub fn peerConfigFor(self: *Host, comptime R: type) @FieldType(R.Options, "peer") {
        return .{
            .key = self.key,
            .peer_resolver = self.endpoints.resolver(),
            .max_frame_bytes = peer_frame_bytes,
            .request_timeout_ms = 1000,
            // Only readers queued before a fresh probe share its upper bound.
            // Each still repairs and captures its own application snapshot.
            .batch_read_probes = true,
            .decoder_version = table.decoder_version,
            .statement_decoder = @import("../common/data_raft_protocol.zig").statement_decoder_version,
        };
    }

    pub fn replicaOptions(self: *Host, comptime R: type, options: Replica.Options) R.Options {
        if (R == Replica) return options;
        return .{
            .root = options.root,
            .mode = @fromBackingInt(@intCast(@backingInt(options.mode))),
            .admission_root = options.admission_root,
            .authority = options.authority,
            .binding = options.binding,
            .executor = options.executor,
            .peer = self.peerConfigFor(R),
            .apply = options.apply,
            .projection = options.projection,
            .restore_descriptor = options.restore_descriptor,
            .max_local_batch = options.max_local_batch,
            .sql_lock_authorizer = options.sql_lock_authorizer,
            .replicated_transaction_authorizer = options.replicated_transaction_authorizer,
            .split_authority = options.split_authority,
        };
    }

    pub fn openInitialReplica(self: *Host, host: *table.TableHost, options: Replica.Options) !MountedReplica {
        const roster = Roster.fromCount(options.authority.assignment.genesis.members.len) orelse return error.WrongReplicaPlacement;
        return switch (roster) {
            inline else => |width| blk: {
                const R = ReplicaFor(width);
                const opened = try R.open(host, &self.router, self.replicaOptions(R, options));
                break :blk @unionInit(MountedReplica, @tagName(width), opened);
            },
        };
    }

    /// Reconciliation owns the repair slot and the borrowed mount. The
    /// worker writes a private generation while the existing routes serve.
    pub fn scheduleSnapshotRepair(self: *Host, group: u64, options: Replica.Options) !void {
        if (self.snapshot_repair != null) return;
        const mounted = self.mountedReplica(group) orelse return;
        if (!mounted.publicServing() or mounted.placementVersion() != options.authority.assignment.intent.record.metadata_version)
            return error.WrongReplicaPlacement;
        if (options.projection.no_sync or !options.projection.native_source_delegate)
            return error.DurableCompactionRequired;
        const donor = switch (mounted) {
            inline else => |opened| (try opened.snapshotRepairDonor(.{})) orelse return,
        };
        const root_path = try self.alloc.dupe(u8, options.root);
        errdefer self.alloc.free(root_path);
        if (self.compaction) |*job| if (job.group == group) self.drainCompaction();
        self.snapshot_repair = .{
            .target = .{ .group = group, .placement_version = mounted.placementVersion(), .catalog = options.authority.catalog },
            .root_path = root_path,
            .mounted = mounted,
        };
        errdefer self.snapshot_repair = null;
        try self.snapshot_tasks.concurrent(self.io, SnapshotRepair.prepare, .{ &self.snapshot_repair.?, donor });
    }

    pub fn snapshotRepairTarget(self: *const Host) ?SnapshotRepairTarget {
        return if (self.snapshot_repair) |*repair| repair.target else null;
    }

    pub fn snapshotRepairRunning(self: *const Host, group: u64) bool {
        const repair = if (self.snapshot_repair) |*repair| repair else return false;
        return repair.target.group == group and !repair.ready.load(.acquire);
    }

    /// Signal a revoked placement without holding up reconciliation on IO.
    pub fn cancelSnapshotRepair(self: *Host, group: u64) void {
        const repair = if (self.snapshot_repair) |*repair| repair else return;
        if (repair.target.group != group) return;
        repair.canceled.store(true, .release);
        if (repair.ready.load(.acquire)) self.drainSnapshotRepair();
    }

    /// Publish only while the caller holds freshly checked placement admission.
    /// A selector error may occur after replacement and requires normal open.
    pub fn finishSnapshotRepair(self: *Host, group: u64, options: Replica.Options) !bool {
        const repair = if (self.snapshot_repair) |*repair| repair else return true;
        if (repair.target.group != group) return true;
        if (!repair.ready.load(.acquire)) return false;
        defer self.drainSnapshotRepair();
        if (repair.canceled.load(.acquire)) return true;
        if (repair.target.placement_version != options.authority.assignment.intent.record.metadata_version or
            !std.meta.eql(repair.target.catalog, options.authority.catalog) or
            !std.mem.eql(u8, repair.root_path, options.root))
            return error.WrongReplicaPlacement;
        if (options.projection.no_sync or !options.projection.native_source_delegate)
            return error.DurableCompactionRequired;
        const stage = (try repair.result) orelse return true;
        const mounted = self.mountedReplica(group) orelse return error.WrongReplicaPlacement;
        if (self.retainedMerge(group) != null) return error.WrongReplicaPlacement;
        switch (stage) {
            inline else => |candidate| {
                const R = @typeInfo(@TypeOf(candidate.source)).pointer.child;
                if (mounted.as(R) != candidate.source or !mounted.publicServing()) return error.WrongReplicaPlacement;
                if (!try candidate.stillNeeded()) return true;
            },
        }
        repair.result = null;
        self.drainSnapshotRepair();
        const detached = self.takeReplica(group).?;
        defer detached.deinit();
        defer stage.deinit();
        switch (stage) {
            inline else => |candidate| {
                candidate.source.drainRoutes();
                try candidate.publish();
            },
        }
        return true;
    }

    /// Join the repair before tearing down its transport or storage owner.
    pub fn drainSnapshotRepair(self: *Host) void {
        const repair = if (self.snapshot_repair) |*repair| repair else return;
        repair.canceled.store(true, .release);
        self.snapshot_tasks.cancel(self.io);
        if (repair.result catch null) |stage| stage.deinit();
        self.alloc.free(repair.root_path);
        self.snapshot_repair = null;
    }

    fn compactionRetry(self: *Host, group: u64) CompactionRetry {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        return if (self.groups.get(group)) |mount| mount.compaction_retry else .{};
    }

    fn deferCompaction(self: *Host, group: u64, automatic: bool, reason: CompactionRetryReason) void {
        // Retry independently per shard so a deferred candidate cannot keep
        // other mounted shards from taking the one staging slot.
        var draw: u16 = undefined;
        self.io.random(std.mem.asBytes(&draw));
        const now = std.Io.Clock.now(.awake, self.io).nanoseconds;
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        if (self.groups.getPtr(group)) |mount| mount.compaction_retry.schedule(now, draw % 1000, automatic, reason);
    }

    /// Reconciliation owns the staging slot. Poll without waiting on a busy
    /// application, and keep staging off the reconciliation and request paths.
    pub fn compactionNeedsReconciliation(self: *Host, group: u64, mounted: MountedReplica) bool {
        if (self.snapshotRepairTarget()) |repair| if (repair.group == group) return false;
        const requested = self.compaction_requested == @as(?u64, group);
        if (self.compaction) |*job| {
            if (job.group != group or !job.ready.load(.acquire)) return false;
        } else if (!requested and (self.compaction_after_slots == 0 or self.snapshot_repair != null)) return false;
        const retry = self.compactionRetry(group);
        const now = std.Io.Clock.now(.awake, self.io).nanoseconds;
        const applied = if (now < retry.at and retry.apply_after != null) switch (mounted) {
            inline else => |opened| opened.tryCompactionAppliedIndex(),
        } else null;
        if (!retry.ready(now, applied)) return false;
        if (self.compaction != null or requested) return true;
        return switch (mounted) {
            inline else => |opened| opened.needsWalCompaction(self.compaction_after_slots),
        };
    }

    /// Cut over under fresh placement admission. A deferred automatic
    /// candidate releases the staging slot. An explicit request keeps its
    /// staged WAL while a peer is temporarily unavailable.
    pub fn reconcileCompaction(self: *Host, group: u64, authority: replica.PlacementAuthority) !bool {
        const mounted = self.mountedReplica(group) orelse return false;
        if (!self.compactionNeedsReconciliation(group, mounted)) return false;
        const automatic = self.compaction_requested != @as(?u64, group);
        var retry: CompactionRetryReason = .cooldown;
        errdefer self.deferCompaction(group, automatic, retry);
        if (self.compaction) |*job| {
            const staged = job.result catch |err| {
                retry = job.retry;
                self.drainCompaction();
                return err;
            } orelse unreachable;
            switch (staged) {
                inline else => |stage| self.admitMountedCompaction(stage, authority) catch |err| {
                    if (automatic or err == error.InvalidApplicationSnapshot) self.drainCompaction();
                    return err;
                },
            }
            // Consume the manual request before detach. Ordinary startup
            // settles a selection whose publication could not be confirmed.
            job.result = null;
            self.drainCompaction();
            if (!automatic) self.compaction_requested = null;
            switch (staged) {
                inline else => |stage| try self.cutoverMountedCompaction(stage),
            }
            if (automatic) self.deferCompaction(group, true, .cooldown);
            return true;
        }
        self.compaction = .{ .group = group, .source = mounted, .automatic = automatic };
        errdefer self.compaction = null;
        try self.compaction_tasks.concurrent(self.io, CompactionJob.prepare, .{&self.compaction.?});
        return false;
    }

    /// Join before deinitializing the borrowed source replica.
    pub fn drainCompaction(self: *Host) void {
        const job = if (self.compaction) |*job| job else return;
        self.compaction_tasks.cancel(self.io);
        if (job.result catch null) |stage| stage.deinit();
        self.compaction = null;
    }

    /// Consumes the private stage under fresh placement admission.
    pub fn publishMountedCompaction(self: *Host, stage: anytype, authority: replica.PlacementAuthority) !void {
        self.admitMountedCompaction(stage, authority) catch |err| {
            stage.deinit();
            return err;
        };
        try self.cutoverMountedCompaction(stage);
    }

    fn admitMountedCompaction(self: *Host, stage: anytype, authority: replica.PlacementAuthority) !void {
        const pinned = stage.source;
        const R = @typeInfo(@TypeOf(pinned)).pointer.child;
        const group = pinned.log.config.group;
        const mounted = self.mountedReplica(group) orelse return error.WrongReplicaPlacement;
        if (mounted.as(R) != pinned or !mounted.publicServing() or pinned.application_quiesced or pinned.registration == null or
            mounted.placementVersion() != authority.assignment.intent.record.metadata_version or
            group != authority.assignment.genesis.group_id or
            pinned.mount.binding.metadata_group != authority.catalog.metadata_group_id or
            !std.meta.eql(pinned.mount.binding.metadata_incarnation, authority.catalog.metadata_incarnation))
            return error.WrongReplicaPlacement;
        try authority.requireLocalRoot(pinned.log.config.node);
        try stage.requireSnapshotUnchanged();
        try pinned.peer.beginMaintenanceDrain();
    }

    fn cutoverMountedCompaction(self: *Host, stage: anytype) !void {
        const source = stage.source;
        const group = source.log.config.group;
        const router = source.registration.?.peer.router;
        const following = source.follower.started;
        const started = std.Io.Clock.now(.awake, self.io).nanoseconds;
        const detached = self.takeReplica(group).?;
        var remounted = false;
        defer if (!remounted) detached.deinit();
        var selected: ?struct { generation: @TypeOf(stage.generation), archived: bool } = null;
        defer if (selected) |active| source.reclaimSuperseded(active.generation, active.archived) catch |err| {
            std.log.warn("QuePaxa superseded WAL cleanup deferred group_id={d} err={s}", .{ group, @errorName(err) });
        };
        defer stage.deinit();
        source.drainRoutes();
        // Capacity failures in the private rewrite leave the drained
        // source authoritative. Once selector replacement starts, only
        // startup can determine which generation is safe to serve.
        var deferred: ?anyerror = null;
        stage.publish() catch |err| switch (err) {
            error.NoSpaceLeft, error.DiskQuota => {
                if (stage.publishing or source.log.store.poisoned) return err;
                deferred = err;
            },
            else => return err,
        };
        const archived = source.checkpoint.results.?.archive != null;

        try source.remountAfterCompaction(router);
        if (following) try self.scheduleFollowing(detached);
        self.publish(group, detached, null);
        remounted = true;
        // Preserve the failure for reconciliation backoff. Only a newly
        // selected generation may reclaim the old WAL and its receipts.
        if (deferred) |err| return err;
        selected = .{ .generation = stage.generation, .archived = archived };
        const elapsed = std.Io.Clock.now(.awake, self.io).nanoseconds - started;
        std.log.info("QuePaxa compaction reopened group_id={d} cutover_ms={d}", .{ group, @divTrunc(elapsed, std.time.ns_per_ms) });
    }

    pub fn scheduleFollowing(self: *Host, mounted: MountedReplica) !void {
        switch (mounted) {
            // No other proposer can create a prefix on a one-voter shard.
            .one => {},
            .three => |opened| try opened.scheduleFollowing(&self.followers),
            .five => |opened| {
                if (self.five_voter_followers == null) {
                    self.five_voter_followers = .{ .io = self.io };
                    self.five_voter_followers.?.start(follower_workers) catch |err| {
                        self.five_voter_followers = null;
                        return err;
                    };
                }
                try opened.scheduleFollowing(&self.five_voter_followers.?);
            },
        }
    }

    pub fn initialChildReplicaId(self: *Host, group: u64, generation: u64) !u64 {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        const mount = self.groups.get(group) orelse return error.GenerationAdmissionPending;
        if (mount.generation != generation) return error.GenerationAdmissionPending;
        const replica_mount = mount.replica orelse return error.GenerationAdmissionPending;
        switch (replica_mount) {
            inline else => |opened| {
                if (opened.mount.binding.fk_reservation == null) return error.InitialChildPublicationChanged;
                return @as(u64, @intCast(opened.log.local)) + 1;
            },
        }
    }

    pub fn remember(self: *Host, group: u64) !void {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        const entry = try self.groups.getOrPut(self.alloc, group);
        if (!entry.found_existing) entry.value_ptr.* = .{};
    }

    pub fn reportMissingLog(self: *Host, group: u64) bool {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        const mount = self.groups.getPtr(group).?;
        if (mount.missing_log_reported) return false;
        mount.missing_log_reported = true;
        return true;
    }

    pub fn retainedMerge(self: *Host, group: u64) ?u64 {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        return (self.groups.get(group) orelse return null).retained_merge;
    }

    pub fn retainMerge(self: *Host, group: u64, transition: u64) void {
        if (self.compaction) |*job| if (job.group == group) self.drainCompaction();
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        const entry = self.groups.getPtr(group).?;
        std.debug.assert(entry.replica != null);
        entry.retained_merge = transition;
    }

    pub fn publish(self: *Host, group: u64, opened: MountedReplica, retained_merge: ?u64) void {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        const entry = self.groups.getPtr(group).?;
        std.debug.assert(entry.replica == null);
        entry.* = .{
            .replica = opened,
            .generation = self.next_mount_generation,
            .retained_merge = retained_merge,
            .compaction_retry = entry.compaction_retry,
        };
        self.next_mount_generation += 1;
    }

    pub fn mountedGroups(self: *Host, a: std.mem.Allocator) ![]u64 {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        var groups: std.ArrayListUnmanaged(u64) = .empty;
        errdefer groups.deinit(a);
        var entries = self.groups.iterator();
        while (entries.next()) |entry| {
            if (entry.value_ptr.replica != null) try groups.append(a, entry.key_ptr.*);
        }
        return groups.toOwnedSlice(a);
    }

    fn takeReplica(self: *Host, group: u64) ?MountedReplica {
        if (self.snapshot_repair) |*repair| if (repair.target.group == group) self.drainSnapshotRepair();
        if (self.compaction) |*job| if (job.group == group) self.drainCompaction();
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        const entry = self.groups.getPtr(group) orelse return null;
        const opened = entry.replica;
        entry.* = .{};
        return opened;
    }

    pub fn openRetry(self: *Host, group: u64, placement_version: u64) ?OpenRetry {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        const recovery = (self.groups.get(group) orelse return null).open_retry orelse return null;
        return if (recovery.placement_version == placement_version) recovery else null;
    }

    pub fn deferOpen(self: *Host, group: u64, placement_version: u64, wal_recovery: bool) void {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        self.groups.getPtr(group).?.open_retry = .{
            .wal_recovery = wal_recovery,
            .placement_version = placement_version,
            .retry_at = std.Io.Clock.now(.awake, self.io).nanoseconds + std.time.ns_per_s,
        };
    }

    pub fn retire(self: *Host, group: u64) void {
        if (self.takeReplica(group)) |opened| opened.deinit();
    }

    /// Called under the data server's reconciliation lock after the catalog
    /// has retired this placement. Old application routes drain before the
    /// read-only history route opens.
    pub fn retireWithHistory(self: *Host, group: u64, root: []const u8, catalog: CatalogIdentity) void {
        const replica_mount = self.takeReplica(group) orelse return;
        self.archivePredecessor(replica_mount, root, catalog, .mounted);
    }

    pub const DetachedPredecessor = struct {
        replica: MountedReplica,
        snapshot: ?Checkpoint.NativeSnapshotPin,
    };

    /// Keep the predecessor peer available during publication of an already
    /// staged local successor. Its application route has drained at the seal.
    pub fn detachStagedPredecessor(self: *Host, group: u64, root: []const u8) !?DetachedPredecessor {
        const mounted = self.mountedReplica(group) orelse return null;
        const snapshot = switch (mounted) {
            inline else => |opened| capture: {
                if (!try opened.hasStagedLocalSuccessor(root)) return null;
                try opened.peer.mutex.lock(self.io);
                defer opened.peer.mutex.unlock(self.io);
                // The old projection is still at the seal. Materialize only
                // from its immutable pin after the successor can write.
                break :capture try opened.pinRetiredSnapshot();
            },
        };
        return .{ .replica = self.takeReplica(group).?, .snapshot = snapshot };
    }

    pub fn archiveDetachedPredecessor(self: *Host, predecessor: *const DetachedPredecessor, root: []const u8, catalog: CatalogIdentity) void {
        self.archivePredecessor(predecessor.replica, root, catalog, .{ .pinned = if (predecessor.snapshot) |*pin| pin else null });
    }

    fn archivePredecessor(self: *Host, replica_mount: MountedReplica, root: []const u8, catalog: CatalogIdentity, capture: history.SnapshotSource) void {
        switch (replica_mount) {
            inline else => |opened| self.retireReplicaWithHistory(@TypeOf(opened.*), opened, opened.log.config.group, root, catalog, capture),
        }
    }

    fn retireReplicaWithHistory(self: *Host, comptime R: type, opened: *R, group: u64, root: []const u8, catalog: CatalogIdentity, capture: history.SnapshotSource) void {
        var name_buf: [48]u8 = undefined;
        const node = opened.log.config.node;
        const name = history.Archive(R).publish(self.alloc, self.io, root, opened, catalog, &name_buf, capture) catch |err| blk: {
            std.log.warn("QuePaxa history archive publication failed group_id={d} err={s}", .{ group, @errorName(err) });
            break :blk null;
        };
        if (capture == .pinned) if (capture.pinned) |pin| pin.deinit();
        opened.deinit();
        if (name) |entry| self.mountHistoryFor(R, root, entry, node, catalog) catch |err| {
            std.log.warn("QuePaxa history archive mount failed group_id={d} err={s}", .{ group, @errorName(err) });
        };
    }

    pub fn hasHistory(self: *const Host, group: u64, epoch: u64) bool {
        for (self.history_archives.items) |mounted| {
            switch (mounted) {
                inline else => |archive| {
                    if (archive.log.config.group == group and archive.log.config.epoch == epoch) return true;
                },
            }
        }
        return false;
    }

    pub fn recoverRetiredHistory(self: *Host, comptime R: type, root: []const u8, source: []const u8, catalog: CatalogIdentity, config: R.LogConfig, ready: @import("../metadata/quepaxa_successor_plan.zig").ReadyCut) !void {
        if (self.hasHistory(config.group, config.epoch)) return;
        if (ready.group != config.group or ready.predecessor_epoch != config.epoch) return error.WrongPredecessorHistory;
        var name_buf: [48]u8 = undefined;
        const cut: @import("quepaxa").membership.Anchor = .{ .index = ready.cut.index, .hash = ready.cut.hash };
        const name = (try history.Archive(R).publishRetired(self.alloc, self.io, root, source, catalog, config, cut, ready.plan_digest, self.peerConfigFor(R), self.executor.executor(), &name_buf)) orelse return;
        try self.mountHistoryFor(R, root, name, config.node, catalog);
    }

    fn mountHistory(self: *Host, root: []const u8, name: []const u8, node: u64, catalog: CatalogIdentity) !void {
        const count = try history.voterCount(self.alloc, self.io, root, name, catalog);
        switch (Roster.fromCount(count) orelse return error.InvalidHistoryArchiveManifest) {
            inline else => |width| try self.mountHistoryFor(ReplicaFor(width), root, name, node, catalog),
        }
    }

    fn mountHistoryFor(self: *Host, comptime R: type, root: []const u8, name: []const u8, node: u64, catalog: CatalogIdentity) !void {
        const archive = (try history.Archive(R).open(self.alloc, self.io, root, name, node, catalog, self.peerConfigFor(R), self.executor.executor())) orelse return;
        errdefer archive.deinit(self.alloc);
        try self.history_archives.ensureUnusedCapacity(self.alloc, 1);
        archive.registration = self.router.mount(&archive.peer) catch |err| switch (err) {
            error.PeerAlreadyMounted => {
                archive.deinit(self.alloc);
                return;
            },
            else => return err,
        };
        const tag = comptime @tagName(Roster.fromCount(R.voter_count).?);
        self.history_archives.appendAssumeCapacity(@unionInit(HistoryArchive, tag, archive));
        self.reclaimHistorySource(root, archive) catch |err| {
            std.log.warn("QuePaxa retired recovery file reclamation failed name={s} err={s}", .{ name, @errorName(err) });
        };
    }

    fn reclaimHistorySource(self: *Host, root: []const u8, archive: anytype) !void {
        const cfg = archive.log.config;
        var layout = try @import("../raft/storage/mod.zig").ReplicaPathLayout.initForLocalNode(self.alloc, root, cfg.group, cfg.node);
        defer layout.deinit(self.alloc);
        if (cfg.epoch == 1) return archive.reclaimOriginalRecoveryFiles(self.alloc, layout.root_dir);
        const source = try successorReplicaPath(self.alloc, layout.root_dir, cfg.epoch);
        defer self.alloc.free(source);
        try archive.reclaimOriginalRecoveryFiles(self.alloc, source);
    }

    pub const HistoryProbe = struct { group: u64, predecessor_epoch: u64 };

    /// Reconciliation can run on every observed report. Limit authoritative
    /// history reads to one probe per interval, even for many archived shards.
    pub fn nextHistoryProbe(self: *Host, catalog: CatalogIdentity) ?HistoryProbe {
        if (!std.meta.eql(self.history_catalog, @as(?CatalogIdentity, catalog)) or self.history_archives.items.len == 0) return null;
        const now = std.Io.Clock.now(.awake, self.io).nanoseconds;
        if (now < self.history_probe_at) return null;
        self.history_probe_at = now + 5 * std.time.ns_per_s;
        const index = self.history_probe_index % self.history_archives.items.len;
        self.history_probe_index = index + 1;
        return switch (self.history_archives.items[index]) {
            inline else => |archive| .{
                .group = archive.log.config.group,
                .predecessor_epoch = std.math.add(u64, archive.log.config.epoch, 1) catch return null,
            },
        };
    }

    /// The caller obtains an active cut from a linearizable read in this
    /// catalog incarnation. A sealed epoch is needed only to admit its
    /// immediate successor. That successor's terminal cut now has its own
    /// durably staged successor majority.
    pub fn reclaimSupersededHistory(self: *Host, root: []const u8, catalog: CatalogIdentity, ready: ReadyCut) !void {
        if (!std.meta.eql(self.history_catalog, @as(?CatalogIdentity, catalog)) or ready.predecessor_epoch < 2) return;
        const epoch = ready.predecessor_epoch - 1;
        for (self.history_archives.items, 0..) |entry, index| {
            const matched = switch (entry) {
                inline else => |archive| archive.log.config.group == ready.group and
                    archive.log.config.epoch == epoch and
                    std.meta.eql(archive.log.config.incarnation, @as(?[32]u8, catalog.metadata_incarnation)) and
                    ready.cut.index > archive.log.sealed.?,
            };
            if (!matched) continue;

            const base = try history.catalogPath(self.alloc, root, catalog);
            defer self.alloc.free(base);
            const dir = try std.Io.Dir.cwd().openDir(self.io, base, .{ .follow_symlinks = false });
            defer dir.close(self.io);
            const lock = try @import("../replication/replica_root.zig").lockReplica(self.io, dir);
            defer lock.close(self.io);
            const fs = @import("antfly_runtime_fs").fs_paths;
            var name_buf: [48]u8 = undefined;
            var reclaimed_buf: [64]u8 = undefined;
            const name = try history.nameFor(&name_buf, ready.group, epoch);
            const reclaimed = try std.fmt.bufPrint(&reclaimed_buf, history.reclaimed_prefix ++ "{s}", .{name});
            std.Io.Dir.renamePreserve(dir, name, dir, reclaimed, self.io) catch |err| switch (err) {
                error.FileNotFound => {}, // The previous attempt may have moved it.
                else => return err,
            };
            try fs.syncDirectoryHandlePortable(self.io, dir);
            // Drain admitted reads before unlinking their WAL and image.
            self.history_archives.swapRemove(index).deinit(self.alloc);
            self.history_probe_index = index;
            try dir.deleteTree(self.io, reclaimed);
            try fs.syncDirectoryHandlePortable(self.io, dir);
            return;
        }
    }

    pub fn restoreHistory(self: *Host, root: []const u8, node: u64, catalog: CatalogIdentity) !void {
        if (std.meta.eql(self.history_catalog, @as(?CatalogIdentity, catalog))) return;
        for (self.history_archives.items) |archive| archive.deinit(self.alloc);
        self.history_archives.clearRetainingCapacity();
        self.history_catalog = null;
        self.history_probe_index = 0;
        self.history_probe_at = 0;
        const path = try history.catalogPath(self.alloc, root, catalog);
        defer self.alloc.free(path);
        const dir = std.Io.Dir.cwd().openDir(self.io, path, .{ .iterate = true, .follow_symlinks = false }) catch |err| switch (err) {
            error.FileNotFound => {
                self.history_catalog = catalog;
                return;
            },
            else => return err,
        };
        defer dir.close(self.io);
        try history.settlePublications(self.alloc, self.io, dir);
        var entries = dir.iterate();
        while (try entries.next(self.io)) |entry| {
            if (entry.kind != .directory or std.mem.startsWith(u8, entry.name, ".")) continue;
            self.mountHistory(root, entry.name, node, catalog) catch |err| {
                std.log.warn("QuePaxa history archive recovery failed name={s} err={s}", .{ entry.name, @errorName(err) });
            };
        }
        self.history_catalog = catalog;
    }

    /// Called after the guarded Raft replica has been durably admitted and
    /// published by the data runtime. The previous mount must have drained.
    pub fn publishReturnedRoute(self: *Host, group: u64) void {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        const entry = self.groups.get(group) orelse return;
        if (entry.replica == null) _ = self.groups.remove(group);
    }

    /// Call after stopping reconciliation and draining the listeners.
    pub fn deinit(self: *Host) void {
        self.drainCompaction();
        self.drainSnapshotRepair();
        var entries = self.groups.iterator();
        while (entries.next()) |entry| {
            if (entry.value_ptr.replica) |mounted| mounted.deinit();
        }
        self.followers.stop();
        if (self.five_voter_followers) |*scheduler| scheduler.stop();
        for (self.history_archives.items) |archive| archive.deinit(self.alloc);
        self.history_archives.deinit(self.alloc);
        self.groups.deinit(self.alloc);
        if (self.table_host) |host| {
            host.deinit();
            self.alloc.destroy(host);
        }
        self.router.deinit();
        self.executor.deinit();
        self.endpoints.deinit();
        @memset(&self.key, 0);
        self.alloc.destroy(self);
    }
};
