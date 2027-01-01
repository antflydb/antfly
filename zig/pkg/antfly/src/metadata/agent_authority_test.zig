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
const service = @import("service.zig");
const metadata_storage = @import("storage/mod.zig");
const raft_transport = @import("../raft/transport/mod.zig");

test "Raft metadata agent job rejects a paused worker after leadership returns" {
    try exerciseRaftAgentAuthority(.worker_handoff);
}

test "Raft metadata commits one external agent placement across leader transfer and snapshot" {
    try exerciseRaftAgentAuthority(.external_placement);
}

test "QuePaxa HTTP public metadata server co-locates three voters on the Raft peer listeners" {
    try exerciseRaftAgentAuthority(.hosted_agents);
}

fn exerciseRaftAgentAuthority(scenario: enum { worker_handoff, external_placement, hosted_agents }) !void {
    const runtime = @import("runtime.zig");
    const research = @import("../api/research_jobs.zig");
    const progress = @import("../raft/runtime_loop.zig").ManagedProgressDriver;
    const clock = @import("antfly_platform").clock.Clock.real();
    const group = @import("antfly_local_sources").common_group_ids.main_metadata_group_id;
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    var endpoints: [3]runtime.MetadataClusterPeer = undefined;
    var reservations: [3]?std.Io.net.Server = @splat(null);
    defer for (&reservations) |*entry| if (entry.*) |*listener| listener.deinit(std.testing.io);
    // Reserve all admin addresses until the corresponding real server binds.
    for (&endpoints, &reservations, 1..) |*peer, *entry, node| {
        entry.* = try (std.Io.net.IpAddress{ .ip4 = .loopback(0) }).listen(std.testing.io, .{});
        peer.* = .{ .node_id = node, .raft_url = "", .orchestration_url = try std.fmt.allocPrint(a, "http://127.0.0.1:{d}", .{entry.*.?.socket.address.getPort()}) };
    }
    var peer_ports: [3]?std.Io.net.Server = @splat(null);
    defer for (&peer_ports) |*entry| if (entry.*) |*listener| listener.deinit(std.testing.io);
    if (scenario == .hosted_agents) for (&endpoints, &peer_ports) |*peer, *entry| {
        entry.* = try (std.Io.net.IpAddress{ .ip4 = .loopback(0) }).listen(std.testing.io, .{});
        peer.raft_url = try std.fmt.allocPrint(a, "http://127.0.0.1:{d}", .{entry.*.?.socket.address.getPort()});
    };
    var servers: [3]runtime.Server = undefined;
    var configs: [3]runtime.ServerConfig = undefined;
    var opened: usize = 0;
    defer for (servers[0..opened]) |*server| server.deinit();
    for (&servers, &endpoints, &reservations) |*server, *peer, *entry| {
        const admin_port = entry.*.?.socket.address.getPort();
        entry.*.?.deinit(std.testing.io);
        entry.* = null;
        const root = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/authority-{d}", .{ tmp.sub_path, peer.node_id });
        const bind_port = if (peer_ports[opened]) |*listener| blk: {
            const port = listener.socket.address.getPort();
            listener.deinit(std.testing.io);
            peer_ports[opened] = null;
            break :blk port;
        } else 0;
        configs[opened] = .{
            .bind_port = bind_port,
            .agent_voter = if (scenario == .hosted_agents) .{
                .io = std.testing.io,
                .profile = .{ .group = 901, .incarnation = @splat('2'), .mode = .provision, .claim_from_generation = if (peer.node_id == 2) 0 else null },
                .key = @splat(37),
            } else null,
            .local_node_id = peer.node_id,
            .metadata_group_id = group,
            .metadata_cluster_peers = &endpoints,
            .replica_root_dir = root,
            .replica_catalog_path = try std.fmt.allocPrint(a, "{s}/catalog", .{root}),
            .snapshot_root_dir = try std.fmt.allocPrint(a, "{s}/snapshots", .{root}),
            .admin_bind_port = admin_port,
            .observe_local_replica_root = false,
        };
        server.* = try runtime.Server.init(alloc, configs[opened]);
        opened += 1;
        try server.start();
        peer.raft_url = try server.baseUri(a);
    }
    var drivers: [3]progress = undefined;
    var active: usize = 0;
    defer for (drivers[0..active]) |*driver| driver.deinit();
    for (&servers, &drivers, endpoints) |*server, *driver, peer| {
        try server.bootstrapCluster(group, peer.node_id, &endpoints);
        driver.* = progress.init(std.testing.io, server.raftProgressSource(), 20 * std.time.ns_per_ms);
        try driver.start();
        active += 1;
    }
    const Election = struct {
        fn wait(svc: *service.MetadataHttpService, after: u64) !u64 {
            for (0..1000) |_| {
                if (svc.localMetadataLeadershipTerm()) |term| if (term > after) return term;
                @import("antfly_platform").clock.Clock.real().sleepMs(10);
            }
            return error.ElectionTimedOut;
        }
        fn transfer(svc: *service.MetadataHttpService, target: u64) !void {
            svc.runtime_mutex.lockUncancelable(std.Options.debug_io);
            defer svc.runtime_mutex.unlock(std.Options.debug_io);
            try svc.raft.host.http_host.transferLeader(svc.metadata_group_id, target);
        }
    };
    const first = servers[0].server.svc;
    const other = servers[1].server.svc;
    try first.campaignMetadataGroup();
    const first_term = try Election.wait(first, 0);
    _ = try first.proposeTransitionCommandAndWaitAppliedInTerm(.{ .initialize_metadata_incarnation = "0123456789abcdef0123456789abcdef".* }, first_term);
    for (&servers) |*server| {
        for (0..500) |_| {
            if (try server.server.svc.metadataIncarnation() != null) break;
            clock.sleepMs(10);
        } else return error.MissingMetadataIncarnation;
    }
    if (scenario == .hosted_agents) {
        // A follower cannot dedicate an empty group, even with explicit
        // permission to provision its disk and claim the first generation.
        const worker = servers[1].agent_host.?;
        try std.testing.expectError(error.MissingAgentPlacement, worker.activate(other));
        try servers[0].agent_host.?.activate(first);
        for (0..500) |_| {
            worker.activate(other) catch |err| switch (err) {
                error.MissingAgentPlacement => {
                    clock.sleepMs(10);
                    continue;
                },
                else => return err,
            };
            break;
        } else return error.MissingAgentPlacement;
        const api = servers[1].server.owned_public_http_server.?;
        try std.testing.expect(api.agentJobDriverPermitted());
        try std.testing.expect(!servers[0].server.owned_public_http_server.?.agentJobDriverPermitted());
        const key = "rsj_0123456789abcdef0123456789abcdef";
        _ = try api.research_job_store.create(a, key, "", "shared listener", "{}");
        const started = (try api.research_job_store.begin(a, key, "", std.time.ms_per_day)).?.started;
        const binding = try other.confirmedAgentGroup();
        try std.testing.expectEqual(try binding.workAuthority().acquire(), started.lease_token.?);
        const endpoint = try std.fmt.allocPrint(a, "{s}/db/v1/agents/research/jobs/{s}", .{ try servers[0].adminBaseUri(a), key });
        var http = raft_transport.StdHttpExecutor.init(alloc, .{});
        defer http.deinit();
        var response = try http.executor().execute(alloc, .{ .method = .GET, .uri = endpoint });
        defer response.deinit(alloc);
        try std.testing.expectEqual(200, response.status);

        const agent_backup = @import("agent_backup.zig");
        const cut = try agent_backup.capture(first, &worker.voter.jobs, .{});
        var cut_pinned = true;
        defer if (cut_pinned) cut.deinit();
        const grant = cut.catalog.grant;
        var mismatched = grant;
        mismatched.metadata_incarnation = @splat('3');
        try std.testing.expectError(error.AgentPlacementMismatch, worker.voter.jobs.pinBackup(mismatched));
        const row_key = research.agent_research_prefix ++ key;
        const at_cut = (try binding.persistence.get(a, row_key)) orelse return error.MissingJob;
        const io = std.testing.io;
        const limit = 4 * 1024 * 1024;
        const backup_key = worker.voter.peer.config.key;
        try tmp.dir.writeFile(io, .{ .sub_path = "agent-keyring", .data =
            \\{"active":"backup","keys":[{"id":"backup","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
        });
        agent_backup.TestKeys.path = try tmp.dir.realPathFileAlloc(io, "agent-keyring", a);
        defer agent_backup.TestKeys.path = null;
        try std.testing.expectError(error.SnapshotTooLarge, servers[0].writeAgentBackup(tmp.dir, "agent-backup", 1, .{}));
        try std.testing.expectError(error.FileNotFound, tmp.dir.access(io, "agent-backup", .{}));
        var published = try servers[0].writeAgentBackup(tmp.dir, "agent-backup", limit, .{});
        defer published.deinit();

        const cancel_endpoint = try std.fmt.allocPrint(a, "{s}/cancel", .{endpoint});
        var cancel = try http.executor().execute(alloc, .{ .method = .POST, .uri = cancel_endpoint });
        defer cancel.deinit(alloc);
        try std.testing.expectEqual(200, cancel.status);
        try std.testing.expect((try api.research_job_store.load(a, key, "")).?.cancel_requested);

        _ = try first.proposeTransitionCommandAndWaitApplied(.{ .reserve_agent_placement = grant });
        try std.testing.expectError(error.AgentBackupCatalogChanged, first.verifyAgentBackupCatalog(cut.catalog, .{}));

        const encoded_backup = try tmp.dir.readFileAlloc(io, "agent-backup", a, .limited(limit));
        try std.testing.expectEqualStrings("ANTFLYE\n", encoded_backup[0..8]);
        try std.testing.expect(std.mem.indexOf(u8, encoded_backup, row_key) == null);
        const backup_path = try tmp.dir.realPathFileAlloc(io, "agent-backup", a);
        var image = try agent_backup.Package.openFile(alloc, io, backup_path, grant, backup_key, limit);
        defer image.deinit();
        try std.testing.expect(published.value.eql(image.dependency()));
        try std.testing.expectEqualStrings("backup", image.dependency().key_id);
        const package = image.package;
        // Both pins must still describe the original cut after the live mutation.
        // A failure in the last history entry must leave no published artifact.
        try std.testing.expectError(error.SnapshotTooLarge, cut.write(alloc, io, tmp.dir, "short", backup_key, encoded_backup.len - 1, .{}));
        try std.testing.expectError(error.FileNotFound, tmp.dir.access(io, "short", .{}));
        const CancelDuringReplay = struct {
            fn probe(_: *const anyopaque) bool {
                return true;
            }

            fn checkpoint(_: *const anyopaque) !void {}
        };
        try std.testing.expectError(error.Canceled, cut.write(alloc, io, tmp.dir, "canceled", backup_key, limit, .{
            .cancellation = .{ .ptr = &cut, .is_cancelled_fn = CancelDuringReplay.probe, .check_fn = CancelDuringReplay.checkpoint },
        }));
        try std.testing.expectError(error.FileNotFound, tmp.dir.access(io, "canceled", .{}));
        // Shutdown can race with the final sync. The private file must
        // disappear and the same pinned cut must remain exportable.
        const StopOnSync = struct {
            var stopping: std.atomic.Value(bool) = .init(false);
            fn sync(userdata: ?*anyopaque, file: std.Io.File) std.Io.File.SyncError!void {
                try std.testing.io.vtable.fileSync(userdata, file);
                stopping.store(true, .release);
            }
        };
        StopOnSync.stopping.store(false, .release);
        var vtable = io.vtable.*;
        vtable.fileSync = StopOnSync.sync;
        const stopping_io: std.Io = .{ .userdata = io.userdata, .vtable = &vtable };
        const stopping: @import("antfly_local_sources").api_operation.RequestContext = .{
            .cancellation = .fromAtomic(&StopOnSync.stopping),
        };
        try std.testing.expectError(error.Canceled, cut.write(alloc, stopping_io, tmp.dir, "shutdown", backup_key, limit, stopping));
        try std.testing.expectError(error.FileNotFound, tmp.dir.access(io, "shutdown", .{}));
        try std.testing.expectError(error.Canceled, servers[0].writeAgentBackup(tmp.dir, "stopped", limit, stopping));
        try std.testing.expectError(error.FileNotFound, tmp.dir.access(io, "stopped", .{}));
        var republished = try cut.write(alloc, io, tmp.dir, "exact", backup_key, encoded_backup.len, .{});
        defer republished.deinit();
        try std.testing.expect(!republished.value.eql(published.value));
        const exact = try tmp.dir.readFileAlloc(io, "exact", a, .limited(limit));
        try std.testing.expectEqual(encoded_backup.len, exact.len);
        try std.testing.expect(!std.mem.eql(u8, encoded_backup, exact));
        {
            var duplicate = try agent_backup.Package.openFile(alloc, io, try tmp.dir.realPathFileAlloc(io, "exact", a), grant, backup_key, limit);
            defer duplicate.deinit();
            try std.testing.expect(republished.value.eql(duplicate.dependency()));
            try std.testing.expectEqualSlices(u8, package.catalog_payload, duplicate.package.catalog_payload);
            try std.testing.expectEqualSlices(u8, package.jobs.payload, duplicate.package.jobs.payload);
        }
        try std.testing.expectEqual(cut.catalog.index, package.catalog_index);
        try std.testing.expectEqual(cut.catalog.term, package.catalog_term);
        try std.testing.expectEqual(cut.jobs.index, package.jobs.index);
        try std.testing.expectEqual(cut.jobs.prefix, package.jobs.prefix);
        cut.deinit();
        cut_pinned = false;
        const job_history = package.job_history orelse return error.MissingAgentBackupHistory;
        try std.testing.expectEqual(worker.voter.peer.log.config.members, job_history.members);
        try std.testing.expectEqual(job_history.members, package.catalog_members.?);
        {
            const staged = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/staged-agent-recovery", .{tmp.sub_path});
            try std.testing.expectError(error.AgentPlacementMismatch, agent_backup.stageFreshVoter(alloc, io, &image, staged, 99, @splat(1)));
            try agent_backup.stageFreshVoter(alloc, io, &image, staged, 3, @splat(1));
            try std.testing.expectError(error.PathAlreadyExists, agent_backup.stageFreshVoter(alloc, io, &image, staged, 3, @splat(1)));
            const Wal = @import("../storage/wal_runtime.zig").WAL;
            const Log = @TypeOf(worker.log);
            const wal_path = try std.fmt.allocPrintSentinel(a, "{s}/catalog.quepaxa-agents/wal", .{staged}, 0);
            var journal = try Wal.open(wal_path.ptr, .{ .backend = .lsm });
            defer journal.close();
            var config = worker.log.config;
            config.node = 3;
            var log = try Log.recover(alloc, &journal, config);
            defer log.deinit();
            try std.testing.expectEqual(package.jobs.index, log.committed);
            try std.testing.expectEqual(package.jobs.prefix, try log.prefixHash(log.committed));
            var staged_jobs = try metadata_storage.ApplyStore.init(alloc, .{ .root_dir = try std.fmt.allocPrint(a, "{s}/catalog.quepaxa-agents/metadata", .{staged}) });
            defer staged_jobs.deinit();
            try std.testing.expectEqualSlices(u8, at_cut, (try staged_jobs.getJobState(a, grant.agent_group, row_key)).?);

            const staged_catalog = try std.fmt.allocPrint(a, "{s}/catalog", .{staged});
            const raft_storage = @import("../raft/storage/mod.zig");
            var layout = try raft_storage.ReplicaPathLayout.initForLocalNode(a, staged_catalog, group, 3);
            defer layout.deinit(a);
            var raft_state = try raft_storage.WalReplicaState.init(alloc, layout, .{});
            defer raft_state.deinit();
            try std.testing.expect(try raft_state.confirmsCommit(package.catalog_index, package.catalog_term));
            try std.testing.expectEqual(package.catalog_index, raft_state.completedAppliedIndex());
            var initial = try raft_state.storage().initialState(alloc);
            defer initial.deinit(alloc);
            try std.testing.expectEqualSlices(u64, &job_history.members, initial.conf_state.voters);
            try std.testing.expectError(error.AgentBackupAwaitingAdmission, @import("agent_placement.zig").open(alloc, io, .{
                .root = staged_catalog,
                .catalog = null,
                .snapshots = staged_catalog,
            }, group, null, .recover));
        }
        try std.testing.expectError(error.AgentPlacementMismatch, agent_backup.Package.openFile(alloc, io, backup_path, mismatched, backup_key, limit));
        try std.testing.expectError(error.InvalidAgentBackup, agent_backup.Package.openFile(alloc, io, backup_path, grant, @splat(0), limit));
        encoded_backup[encoded_backup.len - 1] ^= 1;
        try tmp.dir.writeFile(io, .{ .sub_path = "tampered", .data = encoded_backup });
        try std.testing.expectError(error.InvalidEncryptedBackup, agent_backup.Package.openFile(alloc, io, try tmp.dir.realPathFileAlloc(io, "tampered", a), grant, backup_key, limit));
        var restored_catalog = try metadata_storage.ApplyStore.init(alloc, .{
            .root_dir = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/backup-catalog", .{tmp.sub_path}),
        });
        defer restored_catalog.deinit();
        try std.testing.expect(try restored_catalog.snapshotBuilder().installSnapshot(a, group, package.catalog_index, package.catalog_payload));
        const Grant = @import("agent_placement_record.zig").Grant;
        try std.testing.expectEqual(grant, try Grant.decode((try restored_catalog.getJobState(a, group, Grant.key)).?));

        var restored_jobs = try metadata_storage.ApplyStore.init(alloc, .{
            .root_dir = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/backup-jobs", .{tmp.sub_path}),
        });
        defer restored_jobs.deinit();
        try restored_jobs.enrollQuePaxaGroup(grant.agent_group);
        try restored_jobs.installQuePaxaSnapshot(a, grant.agent_group, package.jobs.index, package.jobs.payload, null, package.jobs.prefix);
        try std.testing.expectEqualSlices(u8, at_cut, (try restored_jobs.getJobState(a, grant.agent_group, row_key)).?);
        const successor = servers[2].agent_host.?;
        _ = try successor.voter.jobs.claim(started.lease_token.?.generation);
        try std.testing.expectError(error.JobOwnerChanged, worker.activate(other));
        try std.testing.expectError(error.NotLeader, binding.workAuthority().publish(started.lease_token.?, "documents/agents:research:late", null, "{}"));
        var forwarded = try http.executor().execute(alloc, .{ .method = .POST, .uri = cancel_endpoint });
        defer forwarded.deinit(alloc);
        try std.testing.expectEqual(200, forwarded.status);
        const current = servers[2].server.owned_public_http_server.?;
        try std.testing.expectEqual(.cancelled, (try current.research_job_store.load(a, key, "")).?.state);
        const later_catalog = try first.proposeTransitionCommandAndWaitApplied(.{ .upsert_node = .{ .node_id = 444, .role = "data" } });
        try servers[2].server.svc.ensureLinearizableRead();

        const end_row = (try successor.store.getJobState(a, grant.agent_group, row_key)) orelse return error.MissingJob;
        const job_root = try std.fmt.allocPrint(a, "{s}.quepaxa-agents", .{servers[2].replica_root_dir});
        const projection = try std.fs.path.join(a, &.{ job_root, "metadata" });
        const parked_projection = try std.fs.path.join(a, &.{ job_root, "parked-metadata" });
        drivers[2].deinit();
        active -= 1;
        servers[2].deinit();
        opened -= 1;
        const cwd = std.Io.Dir.cwd();
        try std.Io.Dir.renamePreserve(cwd, projection, cwd, parked_projection, io);

        const agent_host = @import("agent_voter_host.zig");
        const Host = agent_host.Host(3);
        var profile: agent_host.Profile = .{ .group = grant.agent_group, .incarnation = grant.agent_incarnation };
        try std.testing.expectError(error.MissingMetadataCheckpoint, Host.open(alloc, io, profile, 3, &endpoints, job_root, backup_key, null));
        profile.recover_job_projection_from_backup = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/agent-backup", .{tmp.sub_path});
        var wrong_key = backup_key;
        wrong_key[0] ^= 1;
        try std.testing.expectError(error.InvalidAgentBackup, Host.open(alloc, io, profile, 3, &endpoints, job_root, wrong_key, null));
        const end_index = replay: {
            const recovered = try Host.open(alloc, io, profile, 3, &endpoints, job_root, backup_key, null);
            defer recovered.deinit();
            try std.testing.expectEqual(package.jobs.index, try recovered.voter.jobs.appliedIndex(grant.agent_group));
            try std.testing.expectEqualSlices(u8, at_cut, (try recovered.store.getJobState(a, grant.agent_group, row_key)).?);
            const end_index = recovered.log.committed;
            try std.testing.expect(end_index > package.jobs.index);
            try recovered.voter.peer.applyThrough(end_index, &recovered.voter.jobs, 128);
            try std.testing.expectEqualSlices(u8, end_row, (try recovered.store.getJobState(a, grant.agent_group, row_key)).?);
            break :replay end_index;
        };
        {
            const reopened = try Host.open(alloc, io, profile, 3, &endpoints, job_root, backup_key, null);
            defer reopened.deinit();
            try std.testing.expectEqual(end_index, try reopened.voter.jobs.appliedIndex(grant.agent_group));
        }

        const catalog_root = configs[2].replica_root_dir;
        const catalog_projection = try std.fs.path.join(a, &.{ catalog_root, "metadata-apply-store" });
        const parked_catalog = try std.fs.path.join(a, &.{ catalog_root, "parked-metadata-apply-store" });
        try std.Io.Dir.renamePreserve(cwd, projection, cwd, try std.fs.path.join(a, &.{ job_root, "parked-recovered-metadata" }), io);
        try std.Io.Dir.renamePreserve(cwd, catalog_projection, cwd, parked_catalog, io);

        var paired_cfg = configs[2];
        paired_cfg.agent_voter.?.profile = .{
            .group = grant.agent_group,
            .incarnation = grant.agent_incarnation,
            .recover_paired_projections_from_backup = profile.recover_job_projection_from_backup,
        };
        const compacted = restored: {
            var paired = try runtime.Server.init(alloc, paired_cfg);
            defer paired.deinit();
            const paired_store = paired.server.svc.projectedStore().?;
            try std.testing.expect((try paired_store.latestCheckpoint(group)).?.commit_index >= later_catalog.index);
            const nodes = try paired_store.listNodes(a, group);
            try std.testing.expect(for (nodes) |node| {
                if (node.node_id == 444) break true;
            } else false);
            const snapshot_index = (try paired_store.latestCheckpoint(group)).?.commit_index;
            const snapshot_bytes = try paired_store.snapshotBuilder().buildSnapshot(a, group);
            const restored_host = paired.agent_host.?;
            try std.testing.expectEqual(package.jobs.index, try restored_host.voter.jobs.appliedIndex(grant.agent_group));
            try paired.start();
            try paired.bootstrapCluster(group, 3, &endpoints);
            var paired_driver = progress.init(io, paired.raftProgressSource(), 20 * std.time.ns_per_ms);
            defer paired_driver.deinit();
            try paired_driver.start();
            try restored_host.activate(paired.server.svc);
            const restored_api = paired.server.owned_public_http_server.?;
            try std.testing.expectEqual(.cancelled, (try restored_api.research_job_store.load(a, key, "")).?.state);
            break :restored .{ .index = snapshot_index, .bytes = snapshot_bytes };
        };
        const raft_storage = @import("../raft/storage/mod.zig");
        {
            var layout = try raft_storage.ReplicaPathLayout.initForLocalNode(a, catalog_root, group, 3);
            defer layout.deinit(a);
            var wal = try raft_storage.WalReplicaState.init(alloc, layout, .{});
            defer wal.deinit();
            const log = wal.storage();
            var initial = try log.initialState(alloc);
            defer initial.deinit(alloc);
            try std.testing.expect(compacted.index > package.catalog_index);
            try wal.groupStorage().compactSnapshot(group, .{
                .metadata = .{ .index = compacted.index, .term = try log.term(compacted.index), .conf_state = initial.conf_state },
                .data = compacted.bytes,
            }, compacted.index);
            try std.testing.expect((try log.firstIndex()) > package.catalog_index + 1);
        }
        {
            var reopened_pair = try runtime.Server.init(alloc, paired_cfg);
            defer reopened_pair.deinit();
            const catalog = reopened_pair.server.svc.projectedStore().?;
            try std.testing.expect((try catalog.latestCheckpoint(group)).?.commit_index >= compacted.index);
        }
        const parked_compacted = try std.fs.path.join(a, &.{ catalog_root, "parked-compacted-metadata-apply-store" });
        try std.Io.Dir.renamePreserve(cwd, catalog_projection, cwd, parked_compacted, io);
        // Without the live projection the old cut predates the retained WAL.
        @import("antfly_test_error_logs").expectErrorLogs(1);
        try std.testing.expectError(error.WrongApplicationHistory, runtime.Server.init(alloc, paired_cfg));

        // The test owns all original voters and fences them by stopping all
        // listeners and progress drivers before the authority signs.
        while (active > 0) {
            active -= 1;
            drivers[active].deinit();
        }
        while (opened > 0) {
            opened -= 1;
            servers[opened].deinit();
        }
        const signing = @import("antfly_local_sources").storage_db_root_signing_identity;
        const seed: [32]u8 = @splat(41);
        const public_key = (try signing.MLDSA87.KeyPair.generateDeterministic(seed)).public_key.toBytes();
        const authority = signing.PqIdentity{ .seed = seed, .key_id = signing.pqKeyId(&public_key), .root_incarnation = 1 };
        var replacements: [2][]const u8 = undefined;
        for (&replacements, 1..) |*replacement, node| {
            replacement.* = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/admitted-{d}", .{ tmp.sub_path, node });
            try agent_backup.stageFreshVoter(alloc, io, &image, replacement.*, node, authority.key_id);
            const challenge = try agent_backup.admissionChallenge(io, replacement.*);
            const signature = try @import("detached_proof.zig").Family.agent_backup_admission.signRaw(&authority, &challenge);
            var wrong = signature;
            wrong[0] ^= 1;
            try std.testing.expectError(error.InvalidAgentBackupAdmission, agent_backup.admitFreshVoter(alloc, io, &image, replacement.*, node, public_key, wrong));
            try agent_backup.admitFreshVoter(alloc, io, &image, replacement.*, node, public_key, signature);
            try agent_backup.admitFreshVoter(alloc, io, &image, replacement.*, node, public_key, signature);
        }
        for (replacements, 0..) |replacement, index| {
            var config = configs[index];
            config.agent_voter.?.profile.mode = .recover;
            config.agent_voter.?.profile.claim_from_generation = null;
            config.replica_root_dir = try std.fmt.allocPrint(a, "{s}/catalog", .{replacement});
            config.replica_catalog_path = try std.fmt.allocPrint(a, "{s}/catalog.txt", .{replacement});
            config.snapshot_root_dir = try std.fmt.allocPrint(a, "{s}/snapshots", .{replacement});
            servers[index] = try runtime.Server.init(alloc, config);
            opened += 1;
            try servers[index].start();
        }
        for (servers[0..opened], drivers[0..opened], 1..) |*server, *driver, node| {
            try server.bootstrapCluster(group, node, &endpoints);
            driver.* = progress.init(io, server.raftProgressSource(), 20 * std.time.ns_per_ms);
            try driver.start();
            active += 1;
        }
        for (0..1000) |_| {
            if (servers[0].server.svc.localMetadataLeadershipTerm() != null or servers[1].server.svc.localMetadataLeadershipTerm() != null) break;
            clock.sleepMs(10);
        } else return error.ElectionTimedOut;
        for (servers[0..opened]) |*server| try server.agent_host.?.activate(server.server.svc);
        const recovered_api = servers[1].server.owned_public_http_server.?;
        const restored_row = (try recovered_api.research_job_store.load(a, key, "")).?;
        try std.testing.expect(!restored_row.cancel_requested);
        const new_job = "rsj_0123456789abcdef0123456789abcdee";
        _ = try recovered_api.research_job_store.create(a, new_job, "", "committed by replacements", "{}");
        const replica_api = servers[0].server.owned_public_http_server.?;
        try std.testing.expect((try replica_api.research_job_store.load(a, new_job, "")) != null);
        return;
    }
    if (scenario == .external_placement) {
        const Grant = @import("agent_placement_record.zig").Grant;
        const source = try first.metadataIncarnation() orelse return error.MissingMetadataIncarnation;
        const grant: Grant = .{ .metadata_group = group, .metadata_incarnation = source, .agent_group = 901, .agent_incarnation = @splat('2') };
        var different = grant;
        different.agent_group += 1;
        const old = try first.acquireJobWork();
        _ = try first.ensureTableTopologyProtocolReadyWithContext(.{}, @import("topology_protocol.zig").agent_placement_version);
        const initial_snapshot = try first.projectedStore().?.snapshotBuilder().buildSnapshot(a, group);
        const key = "documents/agents:research:occupied";
        const value = "{\"owner\":\"alice\",\"state\":\"succeeded\"}";
        const job: metadata_storage.TransitionCommand = .{ .compare_and_set_job_state = .{ .key = key, .expected_hash = "", .value = value } };
        _ = try first.publishJobCommand(job, old);
        _ = try first.proposeTransitionCommandAndWaitApplied(.{ .reserve_agent_placement = grant });
        const store = first.projectedStore().?;
        try std.testing.expectEqual(null, try store.getJobState(a, group, Grant.key));
        try std.testing.expectEqualStrings(value, (try store.getJobState(a, group, key)).?);
        _ = try first.publishJobCommand(.{ .remove_job_state_if_matches = .{ .key = key, .expected_hash = &@import("job_state.zig").digest(value) } }, old);
        var stale = grant;
        stale.metadata_incarnation = @splat('3');
        _ = try first.proposeTransitionCommandAndWaitApplied(.{ .reserve_agent_placement = stale });
        try std.testing.expectEqual(null, try store.getJobState(a, group, Grant.key));
        _ = try first.proposeTransitionCommandAndWaitApplied(.{ .reserve_agent_placement = grant });
        try Election.transfer(first, 2);
        const term = try Election.wait(other, first_term);
        _ = try other.proposeTransitionCommandAndWaitApplied(.{ .reserve_agent_placement = different });
        const encoded = try grant.encode();
        for (&servers) |*server| {
            const projection = server.server.svc.projectedStore().?;
            for (0..500) |_| {
                if (try projection.getJobState(a, group, Grant.key)) |record| {
                    try std.testing.expectEqualSlices(u8, &encoded, record);
                    break;
                }
                clock.sleepMs(10);
            } else return error.MissingAgentPlacement;
        }
        try std.testing.expectError(error.NotLeader, other.acquireJobWork());
        const api = servers[1].server.owned_public_http_server.?;
        try api.prepareRestoreLeadership(term);
        try std.testing.expect(!api.agentJobDriverPermitted());
        const replayed = try other.proposeTransitionCommandAndWaitApplied(job);
        try std.testing.expectEqual(null, try other.projectedStore().?.getJobState(a, group, key));
        const snapshot = try other.projectedStore().?.snapshotBuilder().buildSnapshot(a, group);
        var restored = try metadata_storage.ApplyStore.init(alloc, .{ .root_dir = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/agent-placement-restored", .{tmp.sub_path}) });
        defer restored.deinit();
        try std.testing.expectEqual(@as(u8, 1), initial_snapshot["AFMS".len]);
        try std.testing.expectEqual(@as(u8, 2), snapshot["AFMS".len]);
        const downgraded = try a.dupe(u8, snapshot);
        downgraded["AFMS".len] = 1;
        try std.testing.expectError(error.InvalidMetadataSnapshot, restored.snapshotBuilder().installSnapshot(a, group, replayed.index, downgraded));
        try std.testing.expect(try restored.snapshotBuilder().installSnapshot(a, group, replayed.index, snapshot));
        try std.testing.expectEqualSlices(u8, &encoded, (try restored.getJobState(a, group, Grant.key)).?);
        try std.testing.expectError(error.InvalidMetadataSnapshot, restored.snapshotBuilder().installSnapshot(a, group, replayed.index + 1, initial_snapshot));
        try restored.applyStandaloneCommand(group, job);
        try std.testing.expectEqual(null, try restored.getJobState(a, group, key));
        return;
    }
    _ = try first.ensureTableTopologyProtocolReadyWithContext(.{}, @import("topology_protocol.zig").job_state_delete_version);
    const public_server = servers[0].server.owned_public_http_server orelse return error.MissingPublicApiServer;
    const binding = public_server.restore_job_store.replicated orelse return error.MissingRestorePersistence;
    const authority = (try binding.workAuthority()).?;
    const worker = &public_server.research_job_store;
    try std.testing.expect(worker.work_authority != null);
    try std.testing.expect(public_server.retrieval_job_store.work_authority != null);
    try worker.prepareReplicatedLeadership(first_term);
    const id = "paused-raft";
    alloc.free(try worker.createDelegated(alloc, id, "alice", "question", "{}", null, .{ .principal = "api-key:1", .username = "alice", .instance = "00", .tables = &.{"docs"} }));
    const claimed = (try worker.begin(a, id, "alice", std.time.ms_per_day)).?.started;
    const token = claimed.lease_token orelse return error.MissingWorkToken;
    try std.testing.expectEqual(try authority.acquire(), token);
    const value = "{\"owner\":\"alice\",\"state\":\"queued\"}";
    const key = "documents/agents:research:late";
    try std.testing.expectError(error.NotLeader, binding.job_state.compareExchange(key, null, value, first_term));
    // Plan a notification cleanup through the mounted catalog, then pause
    // until the same node has lost and regained its leadership.
    const locks = @import("../system_catalog/lock_authority.zig");
    _ = try first.ensureTableTopologyProtocolReadyWithContext(.{}, @import("topology_protocol.zig").sql_notifications_version);
    const selector = public_server.cfg.prepared_transaction_leadership.?;
    const capture = selector.vtable.capture_metadata.?;
    const scheduled = try capture(selector.ptr, group, .{});
    var enrollment: @import("managed_table_coordinator.zig").Sweep = .{};
    enrollment.assign(try first.acquireCatalogWork(.{}));
    enrollment.after_table = 42;
    var stop_enrollment = std.atomic.Value(bool).init(false);
    const actor: locks.prepared.Actor = .{ .session_user = .bootstrap, .credential = "" };
    const probe: @import("../system_catalog/server_call.zig").Call = .{ .sql_lock_read = .{
        .incarnation = @splat(0),
        .standalone = false,
        .actor = actor,
        .database = 0,
        .notification_work = .{},
    } };
    const bytes = try public_server.source.systemCatalog(a, .{ .setting_admin = true, .metadata_work = scheduled }, probe);
    const cut = try std.json.parseFromSliceLeaky(locks.Snapshot, a, bytes, .{});
    try std.testing.expect(cut.notification_capable);
    const cleanup: @import("../system_catalog/server_call.zig").Call = .{ .sql_lock_mutate = .{
        .admission = .{ .head = cut.head, .nonce = @splat(7) },
        .incarnation = cut.incarnation,
        .standalone = false,
        .actor = actor,
        .database = 1,
        .backend = .{ .incarnation = cut.incarnation, .id = @splat(1), .fence = 1 },
        .operation = .{ .notification_gc = .{ .scope = .{ .group = group, .database = 1, .incarnation = cut.incarnation } } },
    } };
    try Election.transfer(first, 2);
    const other_term = try Election.wait(other, first_term);
    const next_server = servers[1].server.owned_public_http_server orelse return error.MissingPublicApiServer;
    const next_binding = next_server.restore_job_store.replicated orelse return error.MissingRestorePersistence;
    const next = (try next_binding.workAuthority()).?;
    try std.testing.expectEqual(other_term, (try next.acquire()).generation);
    try std.testing.expectError(error.NotLeader, next.publish(token, key, null, value));
    try Election.transfer(other, 1);
    const returned = try Election.wait(first, other_term);
    try worker.prepareReplicatedLeadership(returned);
    const current = try authority.acquire();
    try std.testing.expect(current.node == token.node and current.generation > token.generation);
    try std.testing.expectError(error.NotLeader, public_server.source.systemCatalog(a, .{ .setting_admin = true }, cleanup));
    try std.testing.expectError(error.NotLeader, public_server.source.systemCatalog(a, .{ .setting_admin = true, .metadata_work = scheduled }, cleanup));
    // Reject stale scan progress before looking up the table, even though
    // this node can once again accept ordinary table mutations.
    const scan_table = @import("table_manager.zig").TableRecord{ .table_id = 1, .name = "paused-scan" };
    try std.testing.expectError(error.NotLeader, public_server.source.replacePrivacyDefinition(.{ .replicated = scheduled }, scan_table, scan_table));
    var restored = (try public_server.source.privacyAuthority()).?;
    restored.replicated.incarnation[0] ^= 1;
    try std.testing.expectError(error.NotLeader, public_server.source.systemCatalog(a, .{ .setting_admin = true, .metadata_work = scheduled }, probe));
    try std.testing.expectError(error.NotLeader, public_server.source.systemCatalog(a, .{ .setting_admin = true, .metadata_work = restored.replicated }, probe));
    _ = try public_server.source.systemCatalog(a, .{ .setting_admin = true, .metadata_work = current }, probe);
    try std.testing.expectError(error.NotLeader, public_server.source.replacePrivacyDefinition(restored, scan_table, scan_table));
    try std.testing.expectError(error.NotLeader, binding.job_state.compareExchange("privacy/g", null, "cursor", returned));
    try std.testing.expectError(error.NotLeader, authority.publishPrivacyCheckpoint(scheduled, "privacy/g", null, "cursor"));
    try std.testing.expectError(error.NotLeader, authority.publishPrivacyCheckpoint(restored.replicated, "privacy/g", null, "cursor"));
    try std.testing.expect(try authority.publishPrivacyCheckpoint(current, "privacy/g", null, "cursor"));
    // A queued CDC pass can resume with a still-valid lease cache after
    // election. The final proposal must reject the original assignment.
    const cdc_status = @import("table_manager.zig").ReplicationSourceStatusRecord{
        .table_id = 88,
        .source_ordinal = 0,
        .source_kind = "postgres",
        .external_table = "users",
        .phase = "cutover_preparing",
        .slot_name = "new_slot",
        .publication_name = "new_publication",
        .cutover_mode = "exported_snapshot_pending",
        .cutover_config_fingerprint = @splat(3),
        .cutover_intent_id = 1,
        .cutover_authority_id = 2,
        .cutover_provider_identity = @splat(4),
        .retired_cutover_authority_id = 1,
        .retired_slot_name = "old",
        .retired_publication_name = "old",
    };
    // Even a fresh capability probe cannot renew a paused enrollment's
    // assignment. Check both the setup read and the activation append.
    const protocol = @import("topology_protocol.zig");
    const readiness = try first.ensureTableTopologyProtocolReadyWithContext(.{}, protocol.sql_notifications_version);
    const activation = try std.json.Stringify.valueAlloc(a, protocol.Activation{
        .version = readiness.required_version,
        .incarnation = readiness.metadata_incarnation.?,
        .member_count = readiness.protected_member_count,
        .membership_fingerprint = readiness.protected_membership_fingerprint,
    }, .{});
    var previous_incarnation = enrollment;
    previous_incarnation.assign(restored.replicated);
    try std.testing.expectEqual(null, previous_incarnation.after_table);
    try std.testing.expectEqual(scheduled, (try enrollment.workContext(&stop_enrollment)).metadata_work.?);
    for ([_]*const @TypeOf(enrollment){ &enrollment, &previous_incarnation }) |queued| {
        const context = try queued.workContext(&stop_enrollment);
        const stale = context.metadata_work.?;
        try std.testing.expectError(error.NotLeader, @import("catalog_provisioning.zig").advanceManagedTableProgress(first, a, context, .{
            .enrollment = .{ .target = .{ .table = "paused-enrollment" }, .policy_id = @splat(1) },
        }));
        try std.testing.expectError(error.NotLeader, first.proposeTopologyActivationWithContext(activation, readiness, context));
        try std.testing.expectError(error.NotLeader, first.upsertReplicationSourceStatusOwned(stale, cdc_status));
        try std.testing.expectError(error.NotLeader, first.claimReplicationSourceCutoverDurableOwned(stale, "[]", 1, cdc_status));
        try std.testing.expectError(error.NotLeader, first.completeReplicationSourceCutoverRetirementDurableOwned(stale, cdc_status));
    }
    enrollment.assign(current);
    try std.testing.expectEqual(null, enrollment.after_table);
    enrollment.after_table = 17;
    enrollment.assign(current);
    try std.testing.expectEqual(@as(?u64, 17), enrollment.after_table);
    // A lock supervisor uses ordinary catalog mutations too. Its captured
    // term must reach admission even when the operation is not journal GC.
    var close = cleanup;
    close.sql_lock_mutate.admission.nonce = @splat(8);
    close.sql_lock_mutate.operation = .close_step;
    try std.testing.expectError(error.NotLeader, public_server.source.systemCatalog(a, .{ .setting_admin = true, .metadata_work = scheduled }, close));
    var foreign = try capture(selector.ptr, group, .{});
    foreign.incarnation[0] ^= 1;
    try std.testing.expectError(error.NotLeader, public_server.source.systemCatalog(a, .{ .setting_admin = true, .metadata_work = foreign }, cleanup));
    const reply = try public_server.source.systemCatalog(a, .{ .setting_admin = true, .metadata_work = try capture(selector.ptr, group, .{}) }, cleanup);
    const applied = try std.json.parseFromSliceLeaky(locks.outcomes.Outcome, a, reply, .{});
    _ = try applied.result();
    const outcome: research.Outcome = .{ .state = .succeeded, .phase = "done", .request = claimed.request, .result = "\"stale\"" };
    try std.testing.expectError(error.NotLeader, worker.finish(a, claimed, outcome));
    try std.testing.expectError(error.NotLeader, authority.publish(token, key, null, value));
    var wrong = current;
    wrong.incarnation = "00000000000000000000000000000002".*;
    try std.testing.expectError(error.NotLeader, authority.publish(wrong, key, null, value));
    wrong = current;
    wrong.engine = .quepaxa;
    try std.testing.expectError(error.NotLeader, authority.publish(wrong, key, null, value));
    try std.testing.expectEqual(null, try binding.job_state.get(a, key));
    const stored = (try worker.load(a, id, "alice")).?;
    try std.testing.expect(stored.state == .running and stored.result == null);
    const renewed = (try worker.begin(a, id, "alice", std.time.ms_per_day)).?.started;
    try std.testing.expectEqual(current, renewed.lease_token.?);
    _ = try worker.finish(a, renewed, .{ .state = .succeeded, .phase = "done", .request = renewed.request, .result = "\"current\"" });
    try std.testing.expectEqualStrings("\"current\"", (try worker.load(a, id, "alice")).?.result.?);
}

test "QuePaxa HTTP public metadata server requires committed placement before independent agent work" {
    const a = std.testing.allocator;
    const qp = @import("quepaxa");
    const wal = @import("../storage/wal_runtime.zig");
    const transport = raft_transport;
    const Log = qp.ReplicaLog(1, wal.WAL);
    const Voter = @import("quepaxa_jobs.zig").Voter(transport.QuePaxaPeer(Log));
    const cfg = Log.Config{ .group = 901, .node = 11, .members = .{11}, .epoch = 1, .ordered_membership = true, .application = @import("quepaxa_jobs.zig").bound_application_id, .incarnation = "0123456789abcdef0123456789abcdef".* };
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    const root = try std.fmt.allocPrint(scratch, ".zig-cache/tmp/{s}", .{tmp.sub_path});
    var genesis = try Voter.openDirectory(io, tmp.dir, "agents", cfg, .provision);
    defer genesis.deinit();
    var journal = try wal.WAL.open((try std.fmt.allocPrintSentinel(scratch, "{s}/agents/wal", .{root}, 0)).ptr, .{ .backend = .lsm });
    defer journal.close();
    var log = try genesis.openLog(a, &journal);
    defer log.deinit();
    var projection = try metadata_storage.ApplyStore.init(a, .{ .root_dir = try std.fmt.allocPrint(scratch, "{s}/agents/metadata", .{root}) });
    defer projection.deinit();
    var http = transport.StdHttpExecutor.init(a, .{});
    defer http.deinit();
    var voter: Voter = undefined;
    try voter.init(a, &genesis, &log, &projection, http.executor(), .{ .key = @splat(37), .max_frame_bytes = 1 << 20, .request_timeout_ms = 2000 });
    var router = transport.QuePaxaRouter(qp.wire){ .io = io, .alloc = a };
    defer router.deinit();
    const mount = try voter.mount(&genesis, &router);
    defer mount.unmount() catch unreachable;
    try std.testing.expectError(error.AgentSourceBindingRequired, voter.jobs.provisionIncarnation(cfg.incarnation.?));

    const runtime = @import("runtime.zig");
    var host_cfg: runtime.ServerConfig = .{
        .replica_root_dir = try std.fmt.allocPrint(scratch, "{s}/raft", .{root}),
        .replica_catalog_path = try std.fmt.allocPrint(scratch, "{s}/catalog", .{root}),
        .snapshot_root_dir = try std.fmt.allocPrint(scratch, "{s}/snapshots", .{root}),
        .api_server_cfg = .{ .deployment_mode = .distributed },
        .agent_job_group = voter.metadataHostMount(.provision),
        .observe_local_replica_root = false,
    };
    {
        var server = try runtime.Server.init(a, host_cfg);
        defer server.deinit();
        try server.start();
        const api = server.server.owned_public_http_server.?;
        try std.testing.expectEqual(null, server.server.svc.localMetadataLeadershipTerm());
        try std.testing.expect(!api.agentJobDriverPermitted());
        try std.testing.expectError(error.AgentSourceBindingRequired, voter.agentJobGroup());
        const job_id = "rsj_0123456789abcdef0123456789abcdef";
        const uri = try std.fmt.allocPrint(scratch, "{s}/db/v1/agents/research/jobs/{s}", .{ try server.adminBaseUri(scratch), job_id });
        try std.testing.expectError(error.MissingMetadataIncarnation, voter.jobs.claim(0));
        try std.testing.expect(!api.agentJobDriverPermitted());
        var unavailable = try http.executor().execute(a, .{ .method = .GET, .uri = uri });
        defer unavailable.deinit(a);
        try std.testing.expectEqual(503, unavailable.status);
        try std.testing.expect(std.mem.indexOf(u8, unavailable.body, "agent job metadata temporarily unavailable") != null);
        try server.bootstrapLocal(server.server.svc.metadata_group_id, 1);
        var driver = @import("../raft/runtime_loop.zig").ManagedProgressDriver.init(io, server.raftProgressSource(), 20 * std.time.ns_per_ms);
        try driver.start();
        defer driver.deinit();
        _ = try server.server.svc.proposeTransitionCommandAndWaitApplied(.{ .initialize_metadata_incarnation = "123456789abcdef0123456789abcdef0".* });
        const owner = try server.server.svc.requestedAgentPlacement();
        try std.testing.expectError(error.MissingAgentSource, server.server.svc.reserveAgentPlacement());
        const retired = try server.server.svc.acquireJobWork();
        try voter.jobs.provisionSource(owner);
        const prior_key = "documents/agents:research:existing";
        const prior_value = "{\"owner\":\"prior\",\"state\":\"succeeded\"}";
        _ = try server.server.svc.publishJobCommand(.{ .compare_and_set_job_state = .{ .key = prior_key, .expected_hash = "", .value = prior_value } }, retired);
        try std.testing.expectError(error.AgentPlacementRejected, server.server.svc.reserveAgentPlacement());
        _ = try server.server.svc.publishJobCommand(.{ .remove_job_state_if_matches = .{ .key = prior_key, .expected_hash = &@import("job_state.zig").digest(prior_value) } }, retired);
        try std.testing.expectError(error.Conflict, api.attachAgentJobGroup(try voter.metadataHostMount(.recover).resolve(owner)));
        _ = try voter.jobs.claim(0);
        try std.testing.expect(!api.agentJobDriverPermitted());
        try server.server.svc.reserveAgentPlacement();
        try server.server.svc.reserveAgentPlacement();
        try std.testing.expectError(error.NotLeader, server.server.svc.acquireJobWork());
        const late: metadata_storage.TransitionCommand = .{ .compare_and_set_job_state = .{ .key = "documents/agents:research:late", .expected_hash = "", .value = "{\"owner\":\"prior\",\"state\":\"queued\"}" } };
        try std.testing.expectError(error.NotLeader, server.server.svc.publishJobCommand(late, retired));
        // Model a publication admitted before the reservation but applied after it.
        _ = try server.server.svc.proposeTransitionCommandAndWaitApplied(late);
        const projected = server.server.svc.projectedStore().?;
        try std.testing.expectEqual(null, try projected.getJobState(scratch, server.server.svc.metadata_group_id, late.compare_and_set_job_state.key));
        var absent = try http.executor().execute(a, .{ .method = .GET, .uri = uri });
        defer absent.deinit(a);
        try std.testing.expectEqual(404, absent.status);
        try std.testing.expect(api.agentJobDriverPermitted());
        _ = try api.research_job_store.create(scratch, job_id, "", "question", "{}");
        _ = try api.retrieval_job_store.create(scratch, job_id, "", "retrieve", "{}");
        const started = (try api.research_job_store.begin(scratch, job_id, "", std.time.ms_per_day)).?.started;
        try std.testing.expectEqual(try voter.jobs.workAuthority().acquire(), started.lease_token.?);
        // A restore transition on this node must not change the agent's generation.
        const raft_term = server.server.svc.localMetadataLeadershipTerm() orelse return error.ElectionTimedOut;
        try api.prepareRestoreLeadership(raft_term);
        try std.testing.expectEqual(raft_term, api.restore_leadership_term.load(.acquire));
        try std.testing.expect(try api.research_job_store.hasActiveLease(started, 0));
        _ = try api.research_job_store.finish(scratch, started, .{ .state = .succeeded, .phase = "done", .request = started.request, .result = "{}" });
        var response = try http.executor().execute(a, .{ .method = .GET, .uri = uri });
        defer response.deinit(a);
        try std.testing.expectEqual(200, response.status);
        const row = try std.json.parseFromSliceLeaky(std.json.Value, scratch, response.body, .{});
        try std.testing.expectEqualStrings("succeeded", row.object.get("state").?.string);
        const retrieval = (try api.loadAgentJob(.retrieval, scratch, job_id, null)).?;
        try std.testing.expectEqualStrings("retrieve", retrieval.query);
        try std.testing.expectEqual(.queued, retrieval.state);
        const restore_store = server.server.svc.projectedStore() orelse return error.MissingMetadataStore;
        for ([_][]const u8{ "documents/agents:research:" ++ job_id, "documents/agents:retrieval:" ++ job_id }) |key| {
            try std.testing.expect((try projection.getJobState(scratch, cfg.group, key)) != null);
            try std.testing.expectEqual(null, try restore_store.getJobState(scratch, server.server.svc.metadata_group_id, key));
        }
    }

    // The public server is fully drained. Reopening without the assignment
    // must fail before the ordinary Raft job namespace can serve requests.
    host_cfg.agent_job_group = null;
    try std.testing.expectError(error.AgentPlacementMismatch, runtime.Server.init(a, host_cfg));
    host_cfg.agent_job_group = voter.metadataHostMount(.recover);
    host_cfg.metadata_group_id += 1;
    try std.testing.expectError(error.AgentPlacementMismatch, runtime.Server.init(a, host_cfg));
    host_cfg.metadata_group_id -= 1;
    var reopened = try runtime.Server.init(a, host_cfg);
    defer reopened.deinit();
    try reopened.start();
    try std.testing.expectEqual(null, reopened.server.svc.localMetadataLeadershipTerm());
    const resumed = (try reopened.server.owned_public_http_server.?.loadAgentJob(.research, scratch, "rsj_0123456789abcdef0123456789abcdef", null)).?;
    try std.testing.expectEqual(.succeeded, resumed.state);

    // A different metadata host has a valid local binding to this serving
    // voter, but its metadata quorum has a different source incarnation.
    // Even a terminal row present on the mounted voter must be inaccessible.
    var mistaken_cfg = host_cfg;
    mistaken_cfg.agent_job_group = voter.metadataHostMount(.provision);
    mistaken_cfg.replica_root_dir = try std.fmt.allocPrint(scratch, "{s}/other/raft", .{root});
    mistaken_cfg.replica_catalog_path = try std.fmt.allocPrint(scratch, "{s}/other/catalog", .{root});
    mistaken_cfg.snapshot_root_dir = try std.fmt.allocPrint(scratch, "{s}/other/snapshots", .{root});
    var mistaken = try runtime.Server.init(a, mistaken_cfg);
    defer mistaken.deinit();
    try mistaken.start();
    const source = mistaken.server.svc;
    try mistaken.bootstrapLocal(source.metadata_group_id, 1);
    var progress = @import("../raft/runtime_loop.zig").ManagedProgressDriver.init(io, mistaken.raftProgressSource(), 20 * std.time.ns_per_ms);
    try progress.start();
    defer progress.deinit();
    _ = try source.proposeTransitionCommandAndWaitApplied(.{ .initialize_metadata_incarnation = @splat('4') });
    // The ordinary provisioning API must preserve this cluster's Raft jobs
    // when the destination already belongs to the original metadata history.
    try std.testing.expectError(error.AgentPlacementMismatch, source.reserveAgentPlacement());
    _ = try source.acquireJobWork();
    _ = try source.ensureTableTopologyProtocolReadyWithContext(.{}, @import("topology_protocol.zig").agent_placement_version);
    _ = try source.proposeTransitionCommandAndWaitApplied(.{ .reserve_agent_placement = .{
        .metadata_group = source.metadata_group_id,
        .metadata_incarnation = (try source.metadataIncarnation()).?,
        .agent_group = cfg.group,
        .agent_incarnation = cfg.incarnation.?,
    } });
    try std.testing.expectError(error.AgentPlacementMismatch, source.reserveAgentPlacement());
    try std.testing.expect(!mistaken.server.owned_public_http_server.?.agentJobDriverPermitted());
    const wrong_uri = try std.fmt.allocPrint(scratch, "{s}/db/v1/agents/research/jobs/rsj_0123456789abcdef0123456789abcdef", .{try mistaken.adminBaseUri(scratch)});
    var rejected = try http.executor().execute(a, .{ .method = .GET, .uri = wrong_uri });
    defer rejected.deinit(a);
    try std.testing.expectEqual(503, rejected.status);
    try std.testing.expect(std.mem.indexOf(u8, rejected.body, "agent job metadata temporarily unavailable") != null);
}
