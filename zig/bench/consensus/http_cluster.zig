// SPDX-License-Identifier: Apache-2.0

const std = @import("std");
const antfly = @import("antfly");
const raft = @import("raft_engine");
const qp = @import("quepaxa");
const Wal = antfly.wal.WAL;
const transport = antfly.raft.transport;
pub const Log = qp.ReplicaLog(3, Wal);
pub const Router = antfly.quepaxa.Router(qp.wire);
pub const Group = antfly.quepaxa.Peer(Log);
pub const members = [3]u64{ 11, 12, 13 };
const a = std.testing.allocator;

fn rejectRaft(_: *anyopaque, _: raft.runtime.transport_iface.PeerBatch) !void {
    return error.UnexpectedRaftMessage;
}
pub const Cluster = struct {
    dir: std.testing.TmpDir,
    group_id: u64,
    configs: [3]Log.Config = undefined,
    wal: [3]Wal = undefined,
    logs: [3]Log = undefined,
    peers: [3]Group = undefined,
    routers: [3]Router = undefined,
    shared_host: ?*Cluster = null,
    host_indices: [3]usize = .{ 0, 1, 2 },
    mounts: [3]?Router.Registration = @splat(null),
    servers: [3]transport.HttpServer = undefined,
    listeners: [3]transport.StdHttpListener = undefined,
    endpoints: [3][]u8 = undefined,
    listening: [3]bool = @splat(false),
    ready: [3]bool = @splat(false),
    started: usize = 0,
    http: transport.StdHttpExecutor = undefined,

    pub fn init(self: *Cluster, id: u64) !void {
        return self.initWithApplication(id, 0);
    }

    pub fn initWithApplication(self: *Cluster, id: u64, application: u64) !void {
        return self.initGroups(id, application, false, members, null);
    }

    pub fn initGroups(self: *Cluster, id: u64, application: u64, ordered: bool, voters: [3]u64, parent: ?*Group) !void {
        return self.initOn(id, application, ordered, voters, parent, null);
    }

    fn router(self: *Cluster, i: usize) *Router {
        return &(self.shared_host orelse self).routers[self.host_indices[i]];
    }

    pub fn initOn(self: *Cluster, id: u64, application: u64, ordered: bool, voters: [3]u64, parent: ?*Group, shared_host: ?*Cluster) !void {
        return self.initScoped(id, application, ordered, voters, parent, shared_host, null);
    }

    pub fn initScoped(self: *Cluster, id: u64, application: u64, ordered: bool, voters: [3]u64, parent: ?*Group, shared_host: ?*Cluster, incarnation: ?[32]u8) !void {
        return self.initWithBase(id, application, ordered, voters, parent, shared_host, incarnation, null);
    }

    pub fn initImported(self: *Cluster, id: u64, application: u64, incarnation: [32]u8, base: @import("quepaxa").membership.Anchor) !void {
        return self.initWithBase(id, application, true, members, null, null, incarnation, base);
    }

    fn initWithBase(self: *Cluster, id: u64, application: u64, ordered: bool, voters: [3]u64, parent: ?*Group, shared_host: ?*Cluster, incarnation: ?[32]u8, snapshot_base: ?@import("quepaxa").membership.Anchor) !void {
        self.* = .{ .dir = std.testing.tmpDir(.{}), .group_id = id, .shared_host = shared_host };
        for (&self.routers) |*rt| rt.* = .{ .alloc = a, .io = std.testing.io };
        for (&self.configs, voters) |*cfg, node| cfg.* = .{ .node = node, .group = id, .epoch = 1, .members = voters, .application = application, .ordered_membership = ordered, .incarnation = incarnation, .snapshot_base = snapshot_base };
        self.http.initInPlaceFallible(a, .{ .request_timeout_ms = 2000 }) catch |err| {
            self.dir.cleanup();
            return err;
        };
        errdefer self.deinit();
        for (0..3) |i| {
            try self.open(i, false, parent);
            self.peers[i] = .{
                .io = std.testing.io,
                .alloc = a,
                .log = &self.logs[i],
                .transport = self.http.executor(),
                .config = .{ .key = @splat(71), .endpoints = @splat(""), .max_frame_bytes = 1 << 20, .request_timeout_ms = 2000 },
            };
            if (shared_host) |host| {
                self.host_indices[i] = std.mem.indexOfScalar(u64, &host.configs[0].members, voters[i]) orelse return error.UnknownHost;
            }
            self.mounts[i] = try self.router(i).mount(&self.peers[i]);
            if (shared_host) |host| {
                self.endpoints[i] = try a.dupe(u8, host.endpoints[self.host_indices[i]]);
                self.started += 1;
                continue;
            }
            self.servers[i] = transport.HttpServer.init(a, .{}, raft.runtime.BinaryCodec.codec(), .{ .ptr = &self.peers[i], .vtable = &.{ .handle_peer_batch = rejectRaft } }, null, null);
            self.servers[i].quepaxa_peer = self.routers[i].executor();
            self.listeners[i] = transport.StdHttpListener.init(a, .{}, self.servers[i].executor());
            errdefer self.listeners[i].deinit();
            self.listeners[i].start() catch |err| switch (err) {
                error.SkipZigTest => return error.LoopbackUnavailable,
                else => return err,
            };
            const base = try self.listeners[i].baseUri(a);
            defer a.free(base);
            self.endpoints[i] = try std.mem.concat(a, u8, &.{ base, transport.Routes.quepaxa_peer });
            self.listening[i] = true;
            self.started += 1;
        }
        for (&self.peers) |*peer| for (self.endpoints, 0..) |uri, i| {
            peer.config.endpoints[i] = uri;
        };
    }

    fn open(self: *Cluster, i: usize, recover_log: bool, parent: ?*Group) !void {
        const path = try std.fmt.allocPrintSentinel(a, ".zig-cache/tmp/{s}/wal-{d}", .{ self.dir.sub_path, i }, 0);
        defer a.free(path);
        const cfg = self.configs[i];
        self.wal[i] = try Wal.open(path.ptr, .{ .backend = .lsm });
        errdefer self.wal[i].abandonAfterCrash();
        self.logs[i] = if (recover_log) try Log.recover(a, &self.wal[i], cfg) else if (parent) |old| blk: {
            var transfer = self.source(old, cfg.node);
            break :blk try Log.installSuccessor(a, &self.wal[i], &transfer, cfg.node, cfg.members);
        } else try Log.create(a, &self.wal[i], cfg);
        self.configs[i] = self.logs[i].config;
        self.ready[i] = true;
    }

    pub fn source(self: *Cluster, donor: *Group, node: u64) Group.HandoffClient {
        return .{ .group = donor.log.config.group, .epoch = donor.log.config.epoch, .donor = donor.log.config.node, .receiver = node, .expected_incarnation = donor.log.config.incarnation, .key = donor.log.config.handoffKey(donor.config.key, node), .endpoint = donor.config.endpoints[donor.log.local], .transport = self.http.executor(), .max_bytes = donor.config.max_frame_bytes, .timeout_ms = 2000 };
    }

    fn close(self: *Cluster, i: usize) void {
        self.logs[i].deinit();
        self.wal[i].abandonAfterCrash();
        self.ready[i] = false;
    }

    pub fn stop(self: *Cluster, i: usize) void {
        if (self.listening[i]) self.listeners[i].deinit();
        self.listening[i] = false;
        self.mounts[i].?.unmount() catch unreachable;
        self.mounts[i] = null;
    }

    pub fn recover(self: *Cluster, i: usize) !void {
        std.debug.assert(!self.listening[i] and self.mounts[i] == null);
        self.close(i);
        try self.open(i, true, null);
    }

    pub fn deinit(self: *Cluster) void {
        for (0..self.started) |i| if (self.listening[i]) self.stop(i);
        for (self.mounts, 0..) |mounted, i| {
            if (mounted) |reg| reg.unmount() catch unreachable;
            self.routers[i].deinit();
        }
        for (0..self.started) |i| a.free(self.endpoints[i]);
        for (self.ready, 0..) |ready, i| if (ready) self.close(i);
        self.http.deinit();
        self.dir.cleanup();
    }
};
