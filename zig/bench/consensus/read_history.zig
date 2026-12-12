// SPDX-License-Identifier: Apache-2.0

const std = @import("std");
const antfly = @import("antfly");
const sm = antfly.raft.state_machine;
const a = std.testing.allocator;
const count = 6;

const Operation = struct {
    start: usize,
    finish: usize,
    // A write of version v precedes every read returning v. All such
    // reads precede the write of v+1. The writer submits serially.
    position: usize,
};

fn cursor(raw: *anyopaque, group: u64) !u64 {
    const store: *antfly.data.RaftApplyStore = @ptrCast(@alignCast(raw));
    return if (try store.latestBatch(group)) |batch| batch.commit_index else 0;
}

pub fn run(comptime Group: type, peers: *[3]Group, group: u64, dir: std.testing.TmpDir) !void {
    const History = struct {
        clock: std.atomic.Value(usize) = .init(0),
        writes: [count]Operation = undefined,
        reads: [2][count + 1]Operation = undefined,
        start: std.Io.Event = .unset,
        writer_done: std.Io.Event = .unset,

        fn tick(self: *@This()) usize {
            return self.clock.fetchAdd(1, .seq_cst);
        }

        fn writer(self: *@This(), replicas: *[3]Group) anyerror!void {
            var rng = std.Random.DefaultPrng.init(311);
            defer self.writer_done.set(std.testing.io);
            try self.start.wait(std.testing.io);
            for (&self.writes, 1..) |*op, v| {
                var buf: [32]u8 = undefined;
                const command = try std.fmt.bufPrint(&buf, "put:register={d}", .{v});
                const start = self.tick();
                _ = try replicas[1 + v % 2].submit(v, command, rng.random(), 512);
                op.* = .{ .start = start, .finish = self.tick(), .position = 2 * v };
            }
        }

        fn reader(self: *@This(), replica: *Group, id: u64, reader_index: usize, root: []const u8) anyerror!void {
            var store = try antfly.data.RaftApplyStore.init(a, .{ .root_dir = root });
            defer store.deinit();
            var machine = sm.DataStateMachine{ .alloc = a, .applied_sink = sm.noopAppliedIndexSink(), .snapshot_builder = store.snapshotBuilder() };
            var sink = antfly.quepaxa.Apply{ .machine = machine.stateMachine(), .cursor_ctx = &store, .read_cursor = cursor };
            var rng = std.Random.DefaultPrng.init(212 + reader_index);
            try self.start.wait(std.testing.io);
            for (&self.reads[reader_index], 0..) |*op, i| {
                if (i == count) try self.writer_done.wait(std.testing.io);
                const start = self.tick();
                _ = try replica.readBarrier(&sink, rng.random(), 128, 512);
                const rows = try store.groupState(a, id);
                defer {
                    for (rows) |row| {
                        a.free(row.key);
                        a.free(row.value);
                    }
                    a.free(rows);
                }
                var version: usize = 0;
                if (rows.len != 0) {
                    try std.testing.expectEqual(@as(usize, 1), rows.len);
                    try std.testing.expectEqualStrings("register", rows[0].key);
                    version = try std.fmt.parseInt(usize, rows[0].value, 10);
                    try std.testing.expect(version >= 1 and version <= count);
                }
                op.* = .{ .start = start, .finish = self.tick(), .position = 2 * version + 1 };
            }
        }
    };
    var history = History{};
    const io = std.testing.io;
    var write = try io.concurrent(History.writer, .{ &history, peers });
    defer write.cancel(io) catch {};
    var readers: [2]std.Io.Future(anyerror!void) = undefined;
    var roots: [2][]u8 = undefined;
    var started: usize = 0;
    defer for (readers[0..started], roots[0..started]) |*future, root| {
        future.cancel(io) catch {};
        a.free(root);
    };
    for (&readers, 0..) |*future, i| {
        const root = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/history-{d}", .{ dir.sub_path, i });
        errdefer a.free(root);
        roots[i] = root;
        future.* = try io.concurrent(History.reader, .{ &history, &peers[i + 1], group, i, root });
        started += 1;
    }
    history.start.set(io);
    try write.await(io);
    for (&readers) |*future| try future.await(io);
    // For this single-writer, uniquely versioned register, the prescribed
    // order is a legal linearization iff it respects every real-time edge.
    const operations = history.writes ++ history.reads[0] ++ history.reads[1];
    for (operations) |before| for (operations) |after| {
        if (before.finish < after.start) try std.testing.expect(before.position <= after.position);
    };
}
