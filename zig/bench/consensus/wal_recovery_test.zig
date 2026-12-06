// SPDX-License-Identifier: Apache-2.0

const std = @import("std");
const WAL = @import("wal").WAL;
const qp = @import("quepaxa");

test "QuePaxa recorder and fast proposal survive Antfly WAL reopen" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrintSentinel(a, ".zig-cache/tmp/{s}/quepaxa", .{tmp.sub_path}, 0);
    defer a.free(path);
    const Q = qp.Slot(u256, 5);
    const Store = qp.WalStore(u256, 5, WAL);
    const id: qp.SlotId = .{ .group = 2, .configuration = 7, .index = 3 };
    const next: qp.SlotId = .{ .group = 2, .configuration = 7, .index = 4 };
    const value: u256 = (@as(u256, 1) << 230) + 15;
    var rng = std.Random.DefaultPrng.init(42);
    {
        var wal = try WAL.open(path.ptr, .{ .backend = .lsm, .no_sync = false });
        defer wal.abandonAfterCrash(); // Drop the owner without a clean-close flush.
        var store = try Store.open(a, &wal, 1001);
        defer store.deinit();
        var p = try Q.Proposer.init(id, 0, value, &store);
        const req = try p.request(1, rng.random());
        _ = try Q.Recorder.record(id, req, &store);
        var later = req;
        later.step += 1;
        _ = try Q.Recorder.record(id, later, &store);
        _ = try store.bind(next, 0);
    }
    var wal = try WAL.open(path.ptr, .{ .backend = .lsm, .no_sync = false });
    defer wal.close();
    try std.testing.expectError(error.WrongReplica, Store.open(a, &wal, 1002));
    var store = try Store.open(a, &wal, 1001);
    defer store.deinit();
    var recovered = try Q.Proposer.init(id, 0, 99, &store);
    const req = try recovered.request(1, rng.random());
    try std.testing.expectEqual(value, req.proposal.value);
    const reply = try Q.Recorder.record(id, req, &store);
    try std.testing.expectEqual(@as(u64, 5), reply.step);
    try std.testing.expectEqual(value, reply.previous.value);
    try std.testing.expectEqual(@as(u256, 0), try store.bind(next, value));
    try std.testing.expectEqual(@as(u64, 4), wal.lastLsn());
}

test "QuePaxa acknowledged slots recover on three surviving replica WALs" {
    const a = std.testing.allocator;
    const Q = qp.Slot(u256, 5);
    const Store = qp.WalStore(u256, 5, WAL);
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var wals: [5]WAL = undefined;
    var stores: [5]Store = undefined;
    var initialized: usize = 0;
    defer for (0..initialized) |node| {
        stores[node].deinit();
        wals[node].abandonAfterCrash();
    };
    for (0..5) |node| {
        const path = try std.fmt.allocPrintSentinel(a, ".zig-cache/tmp/{s}/replica-{d}", .{ tmp.sub_path, node }, 0);
        defer a.free(path);
        wals[node] = try WAL.open(path.ptr, .{ .backend = .lsm });
        errdefer wals[node].abandonAfterCrash();
        stores[node] = try Store.open(a, &wals[node], node + 1);
        initialized += 1;
    }
    var rng = std.Random.DefaultPrng.init(109);
    const slot_count = 8;
    for (1..slot_count + 1) |index| {
        const id: qp.SlotId = .{ .group = 10, .configuration = 1, .index = index };
        var leader = try Q.Proposer.init(id, 0, index * 7, &stores[0]);
        for (0..3) |node| {
            const req = try leader.request(node, rng.random());
            const reply = try Q.Recorder.record(id, req, &stores[node]);
            const action = try leader.receive(node, reply);
            if (node == 2) try std.testing.expectEqual(@as(u256, index * 7), action.decide);
        }
    }
    // The client received its receipts. No decision announcements reached
    // any peer. Discard every process image without running shutdown flushes.
    for (0..5) |node| {
        stores[node].deinit();
        wals[node].abandonAfterCrash();
    }
    initialized = 0;
    for (2..5) |node| {
        const path = try std.fmt.allocPrintSentinel(a, ".zig-cache/tmp/{s}/replica-{d}", .{ tmp.sub_path, node }, 0);
        defer a.free(path);
        // Pack the survivors starting at zero for cleanup. Preserve the
        // durable replica identity and the original voter index on the wire.
        const i = initialized;
        wals[i] = try WAL.open(path.ptr, .{ .backend = .lsm });
        errdefer wals[i].abandonAfterCrash();
        stores[i] = try Store.open(a, &wals[i], node + 1);
        initialized += 1;
    }
    for (1..slot_count + 1) |index| {
        const id: qp.SlotId = .{ .group = 10, .configuration = 1, .index = index };
        var backup = try Q.Proposer.init(id, 3, 0xf00d, &stores[1]);
        for (0..32) |_| {
            for (2..5) |node| {
                const req = try backup.request(node, rng.random());
                const reply = try Q.Recorder.record(id, req, &stores[node - 2]);
                _ = try backup.receive(node, reply);
            }
            if (backup.decided != null) break;
        }
        try std.testing.expectEqual(@as(?u256, index * 7), backup.decided);
    }
}
