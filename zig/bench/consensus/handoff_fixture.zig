// SPDX-License-Identifier: Apache-2.0

const std = @import("std");
const handoff = @import("antfly").raft.storage.quepaxa_handoff;

pub const Package = struct {
    plan: handoff.Plan,
    seals: []const handoff.Receipt = &.{},
};

pub fn read(io: std.Io, alloc: std.mem.Allocator, path: []const u8) !std.json.Parsed(Package) {
    const raw = try std.Io.Dir.cwd().readFileAlloc(io, path, alloc, .limited(64 * 1024));
    defer alloc.free(raw);
    return std.json.parseFromSlice(Package, alloc, raw, .{ .allocate = .alloc_always });
}

pub fn rootKey(env: *const std.process.Environ.Map) ![32]u8 {
    const hex = env.get("ANTFLY_TEST_RECOVERY_KEY") orelse return error.MissingServiceKey;
    var root: [32]u8 = undefined;
    _ = try std.fmt.hexToBytes(&root, hex);
    return root;
}

test "Raft handoff refuses an uncommitted durable suffix" {
    const storage = @import("antfly").raft.storage;
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/raft-tail", .{tmp.sub_path});
    defer alloc.free(root);
    const plan: handoff.Plan = .{
        .migration = 1,
        .group = 2,
        .term = 3,
        .index = 1,
        .application = 1,
        .snapshot_sha256 = @splat(0),
        .source_voters = &.{ 1, 2, 3 },
        .target_voters = &.{ 4, 5, 6 },
    };
    var layout = try storage.ReplicaPathLayout.initForLocalNode(alloc, root, plan.group, 1);
    defer layout.deinit(alloc);
    {
        var state = try storage.WalReplicaState.init(alloc, layout, .{});
        defer state.deinit();
        try state.groupStorage().persistReady(plan.group, .{
            .hard_state = .{ .current_term = plan.term, .commit_index = plan.index },
            .conf_state = .{ .voters = @constCast(plan.source_voters) },
            .entries = &.{
                .{ .term = plan.term, .index = 1, .data = @constCast("committed") },
                .{ .term = plan.term, .index = 2, .data = @constCast("in flight") },
            },
        });
        try state.setAppliedIndex(1);
        try state.flushForShutdown();
    }
    const Application = struct {
        pub fn verifySourceSnapshot(_: @This(), _: std.mem.Allocator, _: handoff.Plan) !void {
            return error.UnexpectedApplicationCheck;
        }
    };
    try std.testing.expectError(error.SourcePrefixChanged, storage.WalReplicaState.prepareQuePaxaHandoff(alloc, root, 1, plan, @splat(7), Application{}));
    var reopened = try storage.WalReplicaState.init(alloc, layout, .{});
    defer reopened.deinit();
    try std.testing.expectEqual(2, try reopened.storage().lastIndex());
    try std.testing.expectEqual(1, reopened.completedAppliedIndex());
}
