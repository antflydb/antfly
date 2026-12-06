// SPDX-License-Identifier: Apache-2.0

const std = @import("std");
const antfly = @import("antfly");
const raft = @import("raft_engine");
const qp = @import("quepaxa");
const Wal = antfly.wal.WAL;
const transport = antfly.raft.transport;
const sm = antfly.raft.state_machine;
const Log = qp.ReplicaLog(3, Wal);
const Group = transport.QuePaxaPeer(Log);
const members = [3]u64{ 11, 12, 13 };
const group_id = 162;
const a = std.testing.allocator;

fn rejectRaft(_: *anyopaque, _: raft.runtime.transport_iface.PeerBatch) !void {
    return error.UnexpectedRaftMessage;
}
fn applied(ctx: *anyopaque, id: u64) !u64 {
    const store: *antfly.data.RaftApplyStore = @ptrCast(@alignCast(ctx));
    return if (try store.latestBatch(id)) |batch| batch.commit_index else 0;
}

fn expectRejected(http: *transport.StdHttpExecutor, endpoint: []const u8, key: [32]u8, from: u64, to: u64, status: u16) !void {
    const wire = Log.PeerProtocol;
    const frame = try wire.encode(a, &key, 4096, .{
        .from = from,
        .to = to,
        .slot = .{ .group = group_id, .configuration = 1, .index = 1 },
        .message = .lookup,
    });
    defer a.free(frame);
    var reply = try http.executor().execute(a, .{ .method = .POST, .uri = endpoint, .body = frame });
    defer reply.deinit(a);
    try std.testing.expectEqual(status, reply.status);
}

test "QuePaxa HTTP transports quorum writes and recovers a shard through Antfly apply" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var wal: [3]Wal = undefined;
    var logs: [3]Log = undefined;
    var peers: [3]Group = undefined;
    var servers: [3]transport.HttpServer = undefined;
    var listeners: [3]transport.StdHttpListener = undefined;
    var endpoints: [3][]u8 = undefined;
    var started: usize = 0;
    var stopped: [3]bool = @splat(false);
    var open_logs: usize = 0;
    var http: transport.StdHttpExecutor = undefined;
    try http.initInPlaceFallible(a, .{ .request_timeout_ms = 2000 });
    defer http.deinit();
    defer {
        for (0..started) |i| {
            if (!stopped[i]) listeners[i].deinit();
            a.free(endpoints[i]);
        }
        for (0..open_logs) |i| {
            logs[i].deinit();
            wal[i].abandonAfterCrash();
        }
    }
    const cfgs: [3]Log.Config = blk: {
        var cfgs: [3]Log.Config = undefined;
        for (&cfgs, members) |*cfg, node| cfg.* = .{ .node = node, .group = group_id, .epoch = 1, .members = members };
        break :blk cfgs;
    };
    for (0..3) |i| {
        const path = try std.fmt.allocPrintSentinel(a, ".zig-cache/tmp/{s}/wal-{d}", .{ tmp.sub_path, i }, 0);
        defer a.free(path);
        wal[i] = try Wal.open(path.ptr, .{ .backend = .lsm });
        logs[i] = Log.create(a, &wal[i], cfgs[i]) catch |err| {
            wal[i].abandonAfterCrash();
            return err;
        };
        open_logs += 1;
        peers[i] = .{
            .io = std.testing.io,
            .alloc = a,
            .log = &logs[i],
            .transport = http.executor(),
            .config = .{ .key = @splat(71), .endpoints = @splat(""), .max_frame_bytes = 1 << 20, .request_timeout_ms = 2000 },
        };
        servers[i] = transport.HttpServer.init(a, .{}, raft.runtime.BinaryCodec.codec(), .{ .ptr = &peers[i], .vtable = &.{ .handle_peer_batch = rejectRaft } }, null, null);
        servers[i].quepaxa_peer = peers[i].executor();
        listeners[i] = transport.StdHttpListener.init(a, .{}, servers[i].executor());
        errdefer listeners[i].deinit();
        listeners[i].start() catch |err| switch (err) {
            error.SkipZigTest => return error.LoopbackUnavailable,
            else => return err,
        };
        const base = try listeners[i].baseUri(a);
        defer a.free(base);
        endpoints[i] = try std.mem.concat(a, u8, &.{ base, transport.Routes.quepaxa_peer });
        started += 1;
    }
    for (&peers) |*peer| for (endpoints, 0..) |uri, i| {
        peer.config.endpoints[i] = uri;
    };
    try expectRejected(&http, endpoints[0], @splat(0), members[1], members[0], 403);
    try expectRejected(&http, endpoints[0], peers[1].config.key, 99, members[0], 403);
    try expectRejected(&http, endpoints[0], peers[1].config.key, members[1], members[2], 409);
    var rng = std.Random.DefaultPrng.init(117);
    const first = "put:doc:a=one";
    const second = "put:doc:b=two";
    try std.testing.expectEqual(@as(u64, 1), try peers[0].submit(5, first, rng.random(), 64));
    // Lose the preferred node before decision dissemination. A backup must
    // recover the first winner while proposing its own next command.
    listeners[0].deinit();
    stopped[0] = true;
    try std.testing.expectEqual(@as(u64, 2), try peers[1].submit(6, second, rng.random(), 64));
    try std.testing.expectEqual(@as(u64, 1), try peers[1].submit(5, first, rng.random(), 64));
    try std.testing.expectError(error.RequestConflict, peers[1].submit(5, second, rng.random(), 64));
    try peers[1].announce(2, 2);
    try std.testing.expectEqual(@as(u64, 0), logs[2].committed);
    try std.testing.expect(try peers[2].catchUp(1, 1));
    try std.testing.expect(!try peers[2].catchUp(1, 3));

    listeners[1].deinit();
    stopped[1] = true;
    try std.testing.expectError(error.QuorumUnavailable, peers[2].submit(7, "put:doc:c=three", rng.random(), 64));
    try std.testing.expectEqual(@as(u64, 2), logs[2].committed);
    try std.testing.expectEqual(null, try logs[2].receipt(7, Log.digest(7, "put:doc:c=three")));

    const root = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/shard", .{tmp.sub_path});
    defer a.free(root);
    listeners[2].deinit();
    stopped[2] = true;
    for (0..3) |pass| {
        if (pass == 1) {
            // Drop replica memory after applying the first command. Recover
            // the consensus WAL and the application cursor independently.
            logs[2].deinit();
            wal[2].abandonAfterCrash();
            open_logs -= 1;
            const path = try std.fmt.allocPrintSentinel(a, ".zig-cache/tmp/{s}/wal-2", .{tmp.sub_path}, 0);
            defer a.free(path);
            wal[2] = try Wal.open(path.ptr, .{ .backend = .lsm });
            logs[2] = Log.recover(a, &wal[2], cfgs[2]) catch |err| {
                wal[2].abandonAfterCrash();
                return err;
            };
            open_logs += 1;
        }
        var store = try antfly.data.RaftApplyStore.init(a, .{ .root_dir = root });
        defer store.deinit();
        var machine = sm.DataStateMachine{ .alloc = a, .applied_sink = sm.noopAppliedIndexSink(), .snapshot_builder = store.snapshotBuilder() };
        var sink = sm.QuePaxaApply{ .machine = machine.stateMachine(), .cursor_ctx = &store, .read_cursor = applied };
        if (pass < 2) try std.testing.expect(try peers[2].applyOne(&sink));
        if (pass > 0) try std.testing.expect(!try peers[2].applyOne(&sink));
        const expected_rows: usize = if (pass == 0) 1 else 2;
        try std.testing.expectEqual(@as(u64, expected_rows), try applied(&store, group_id));
        const rows = try store.groupState(a, group_id);
        defer {
            for (rows) |row| {
                a.free(row.key);
                a.free(row.value);
            }
            a.free(rows);
        }
        try std.testing.expectEqual(expected_rows, rows.len);
        try std.testing.expectEqualStrings("doc:a", rows[0].key);
        try std.testing.expectEqualStrings("one", rows[0].value);
        if (pass > 0) {
            try std.testing.expectEqualStrings("doc:b", rows[1].key);
            try std.testing.expectEqualStrings("two", rows[1].value);
        }
    }
}
