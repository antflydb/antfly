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
const qp = @import("quepaxa");
const quepaxa = @import("../quepaxa/mod.zig");
const transport = @import("../raft/transport/mod.zig");
const wal = @import("../storage/wal_runtime.zig");
const replica_wal = @import("../quepaxa/replica_wal.zig");
const storage = @import("storage/mod.zig");
const fs = @import("antfly_runtime_fs").fs_paths;
const incarnation = @import("antfly_local_sources").metadata_incarnation;

/// Both normal enrollment and offline voter replacement must resolve
/// the owner from the destination replica, including its node ID.
pub fn openProjection(a: std.mem.Allocator, projection: []const u8, cfg: anytype, context: ?*anyopaque, pending: bool) !storage.ApplyStore {
    var store_cfg: storage.ApplyStoreConfig = .{ .root_dir = projection };
    if (@hasField(storage.ApplyStoreConfig, "context")) store_cfg.context = context;
    var projection_owner: [192]u8 = undefined;
    if (try wal.keyringPath("ANTFLY_QUEPAXA_METADATA_KEYRING")) |keyring_path| {
        store_cfg.directory_keyring = .{
            .owner = try replica_wal.directoryOwner(&projection_owner, .metadata, cfg),
            .keyring_path = keyring_path,
            .create_if_missing = pending,
        };
    }
    return storage.ApplyStore.init(a, store_cfg);
}

pub fn Host(comptime voters: usize, comptime Application: type) type {
    const Log = qp.ReplicaLog(voters, wal.WAL);
    const Peer = quepaxa.Peer(Log);
    const Voter = Application.Voter(Peer);
    const Profile = Application.Profile;
    const Genesis = quepaxa.Genesis(Log);
    const Router = quepaxa.Router(qp.wire);
    return struct {
        const Self = @This();
        pub const activate = Application.activate;
        a: std.mem.Allocator,
        profile: Profile,
        genesis: Genesis,
        journal: wal.WAL,
        log: Log,
        store: storage.ApplyStore,
        http: transport.StdHttpExecutor,
        resolver: @import("../replication/peer_resolver.zig").MemoryPeerResolver,
        voter: Voter,
        router: *Router,
        owns_router: bool,
        registration: Router.Registration,

        pub fn open(a: std.mem.Allocator, io: std.Io, profile: Profile, node: u64, peers: anytype, root: []const u8, key: [32]u8, context: ?*anyopaque) !*Self {
            return openOnRouter(a, io, profile, node, peers, root, key, context, null);
        }

        /// A shared listener keeps its router alive until this host drains.
        pub fn openOnRouter(a: std.mem.Allocator, io: std.Io, profile: Profile, node: u64, peers: anytype, root: []const u8, key: [32]u8, context: ?*anyopaque, shared: ?*Router) !*Self {
            if (peers.len != voters or profile.group == 0 or !incarnation.isValid(profile.incarnation)) return Application.invalid_profile;
            const executor_config = try @import("../raft/host.zig").peerHttpExecutorConfig(.{ .resolve_before_connect = true });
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
            const path = try std.fmt.allocPrintSentinel(a, "{s}/wal", .{root}, 0);
            defer a.free(path);
            self.journal = try replica_wal.open(io, path.ptr, cfg, self.genesis.pending);
            errdefer self.journal.close();
            self.log = try self.genesis.openLog(a, &self.journal);
            errdefer self.log.deinit();
            const projection = try std.fs.path.join(a, &.{ root, "metadata" });
            defer a.free(projection);
            self.store = try openProjection(a, projection, cfg, context, self.genesis.pending);
            errdefer self.store.deinit();
            self.http = transport.StdHttpExecutor.init(a, executor_config);
            errdefer self.http.deinit();
            try self.voter.init(a, &self.genesis, &self.log, &self.store, self.http.executor(), .{
                .key = key,
                .peer_resolver = self.resolver.resolver(),
                .max_frame_bytes = if (@hasDecl(Application, "max_frame_bytes")) Application.max_frame_bytes else 1 << 20,
                .request_timeout_ms = 2000,
                .decoder_version = if (@hasDecl(Application, "decoder_version")) Application.decoder_version else 0,
            });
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
            self.deinitOwnedRouter();
            self.http.deinit();
            self.store.deinit();
            self.log.deinit();
            self.journal.close();
            self.genesis.deinit();
            self.resolver.deinit();
            self.a.destroy(self);
        }

        fn deinitOwnedRouter(self: *Self) void {
            if (!self.owns_router) return;
            self.router.deinit();
            self.a.destroy(self.router);
        }
    };
}
