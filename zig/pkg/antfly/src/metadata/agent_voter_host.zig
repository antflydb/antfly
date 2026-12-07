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

//! Co-located agent voters use the metadata host's existing peer listener.
//! The server borrows both capabilities until its workers and listener drain.
const std = @import("std");
const qp = @import("quepaxa");
const jobs = @import("quepaxa_jobs.zig");
const placement = @import("agent_placement.zig");
const transport = @import("../raft/transport/mod.zig");
const wal = @import("../storage/wal_runtime.zig");
const storage = @import("storage/mod.zig");
const fs = @import("antfly_runtime_fs").fs_paths;
const incarnation = @import("antfly_local_sources").metadata_incarnation;

pub const Profile = struct {
    group: u64,
    incarnation: incarnation.MetadataClusterIncarnation,
    mode: placement.Mode = .recover,
    /// Set only on a designated worker. The expected generation fences a
    /// delayed restart after a later handoff, including a return to this ID.
    claim_from_generation: ?u64 = null,
};

pub fn Host(comptime voters: usize) type {
    const Log = qp.ReplicaLog(voters, wal.WAL);
    const Peer = transport.QuePaxaPeer(Log);
    const Voter = jobs.Voter(Peer);
    const Genesis = @import("../raft/storage/quepaxa_genesis.zig").Genesis(Log);
    const Router = transport.QuePaxaRouter(qp.wire);
    return struct {
        const Self = @This();
        a: std.mem.Allocator,
        profile: Profile,
        genesis: Genesis,
        journal: wal.WAL,
        log: Log,
        store: storage.ApplyStore,
        http: transport.StdHttpExecutor,
        resolver: @import("../raft/peer_resolver.zig").MemoryPeerResolver,
        voter: Voter,
        router: Router,
        registration: Router.Registration,

        pub fn open(a: std.mem.Allocator, io: std.Io, profile: Profile, node: u64, peers: anytype, root: []const u8, key: [32]u8, context: ?*anyopaque) !*Self {
            if (peers.len != voters or profile.group == 0 or !incarnation.isValid(profile.incarnation)) return error.InvalidAgentPlacement;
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
            std.mem.sort(u64, &members, {}, comptime std.sort.asc(u64));
            const cfg: Log.Config = .{ .node = node, .group = profile.group, .members = members, .epoch = 1, .ordered_membership = true, .incarnation = profile.incarnation, .application = jobs.bound_application_id };
            const parent_path = std.fs.path.dirname(root) orelse ".";
            if (profile.mode == .provision) try fs.createDirPathPortable(io, parent_path);
            const parent = try std.Io.Dir.cwd().openDir(io, parent_path, .{});
            defer parent.close(io);
            self.genesis = try Voter.openDirectory(io, parent, std.fs.path.basename(root), cfg, if (profile.mode == .provision) .provision else .recover);
            errdefer self.genesis.deinit();
            const path = try std.fmt.allocPrintSentinel(a, "{s}/wal", .{root}, 0);
            defer a.free(path);
            self.journal = try wal.WAL.open(path.ptr, wal.WalOptions{ .backend = .lsm });
            errdefer self.journal.close();
            self.log = try self.genesis.openLog(a, &self.journal);
            errdefer self.log.deinit();
            const projection = try std.fs.path.join(a, &.{ root, "metadata" });
            defer a.free(projection);
            var store_cfg: storage.ApplyStoreConfig = .{ .root_dir = projection };
            if (@hasField(storage.ApplyStoreConfig, "context")) store_cfg.context = context;
            self.store = try storage.ApplyStore.init(a, store_cfg);
            errdefer self.store.deinit();
            self.http = transport.StdHttpExecutor.init(a, .{ .resolve_before_connect = true });
            errdefer self.http.deinit();
            try self.voter.init(a, &self.genesis, &self.log, &self.store, self.http.executor(), .{
                .key = key,
                .peer_resolver = self.resolver.resolver(),
                .max_frame_bytes = 1 << 20,
                .request_timeout_ms = 2000,
            });
            self.router = .{ .io = io, .alloc = a };
            errdefer self.router.deinit();
            self.registration = try self.voter.mount(&self.genesis, &self.router);
            return self;
        }

        pub fn deinit(self: *Self) void {
            self.registration.unmount() catch unreachable;
            self.router.deinit();
            self.http.deinit();
            self.store.deinit();
            self.log.deinit();
            self.journal.close();
            self.genesis.deinit();
            self.resolver.deinit();
            self.a.destroy(self);
        }

        /// Idempotent on restart. Only a source leader provisions, and the
        /// optional worker claim follows verification of both durable grants.
        pub fn activate(self: *Self, source: anytype) !void {
            if (source.confirmedAgentGroup()) |_| {} else |err| switch (err) {
                error.MissingAgentPlacement => {
                    if (self.profile.mode == .recover or source.localMetadataLeadershipTerm() == null) return error.MissingAgentPlacement;
                    try self.voter.jobs.provisionSource(try source.requestedAgentPlacement());
                    try source.reserveAgentPlacement();
                },
                else => return err,
            }
            if (self.profile.claim_from_generation) |previous| {
                const owner = try self.voter.jobs.claim(previous);
                std.log.info("agent worker assigned group={d} node={d} generation={d}", .{ self.profile.group, owner.node, owner.generation });
            }
        }
    };
}
