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
const raft = @import("raft_engine");
test "ordinary Raft checkpoint round trips through a registered package" {
    const apply = @import("../../data/storage/raft_apply_store.zig");
    const host_mod = @import("../host.zig");
    const routes = @import("../transport/routes.zig").Routes;
    const a = std.testing.allocator;
    const io = std.testing.io;
    var temp = std.testing.tmpDir(.{});
    defer temp.cleanup();
    const path = try temp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(path);
    const group = if (std.c.getenv("ANTFLY_TEST_ORDINARY_RAFT_GROUP")) |id| try std.fmt.parseInt(u64, std.mem.span(id), 10) else 197;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    const donor_root = try std.fs.path.join(scratch, &.{ path, "donor" });
    const follower_root = try std.fs.path.join(scratch, &.{ path, "follower" });
    var donor = try apply.RaftApplyStore.init(a, .{ .root_dir = donor_root });
    defer donor.deinit();
    const Fixture = struct {
        const marker = "ordinary-v2-bootstrap-checkpoint";
        const iface = raft.runtime.snapshot_transport_iface;
        group: u64,
        destination: []const u8,
        receives: usize = 0,

        fn policy(ptr: *anyopaque, group_id: u64) !bool {
            const fixture: *@This() = @ptrCast(@alignCast(ptr));
            if (group_id != fixture.group) return error.UnknownGroup;
            return false;
        }

        fn receive(ptr: *anyopaque, req: iface.SnapshotFetchRequest, received: raft.core.types.Snapshot) !void {
            var owned = received;
            defer owned.deinit(std.testing.allocator);
            const fixture: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqual(fixture.group, req.group_id);
            try std.testing.expectEqual(@as(u64, 7), received.metadata.index);
            var destination = try apply.RaftApplyStore.init(std.testing.allocator, .{ .root_dir = fixture.destination });
            defer destination.deinit();
            try destination.installSnapshot(std.testing.allocator, req.group_id, received.metadata.index, received.data);
            fixture.receives += 1;
        }
    };
    const entries = try @import("../state_machine/mod.zig").encodeCommittedEntries(a, &.{.{ .term = 2, .index = 7, .entry_type = .normal, .data = @constCast("put:doc=" ++ Fixture.marker) }});
    defer a.free(entries);
    try donor.snapshotBuilder().applyBatch(.{ .group_id = group, .commit_index = 7, .entries_bytes = entries });
    const image = try donor.snapshotBuilder().buildSnapshot(a, group);
    defer a.free(image);
    var fixture: Fixture = .{ .group = group, .destination = follower_root };
    const policy: @import("../transport/managed_snapshot_peer.zig").Authority = .{ .ptr = &fixture, .requires_protection = Fixture.policy };
    var host = try host_mod.HttpHost.init(a, .{ .host = .{ .local_node_id = 2 }, .transport = .{ .driver = .{ .async_send_worker_count = 0 }, .snapshot = .{ .root_dir = path, .managed_peer_authority = policy } } }, .{});
    defer host.deinit();
    host.server.cfg.managed_peer_authority = policy;
    try host.start();
    const base = if (std.c.getenv("ANTFLY_TEST_ORDINARY_RAFT_BASE_URI")) |uri| try a.dupe(u8, std.mem.span(uri)) else try host.baseUri(a);
    defer a.free(base);
    const id = "ordinary-v2-release-checkpoint";
    const upload = try routes.join(a, base, "/raft/v2/snapshot/upload/" ++ id);
    defer a.free(upload);
    const fetch = try routes.join(a, base, "/raft/v2/snapshot/fetch/" ++ id);
    defer a.free(fetch);
    const transport = host.transport_stack.snapshot_transport;
    try transport.publishSnapshotAndWait(.{
        .group_id = group,
        .from = 0,
        .to = 2,
        .term = 0,
        .snapshot = .{ .metadata = .{ .index = 7, .term = 2, .conf_state = .{ .voters = @constCast(&[_]u64{2}) } }, .data = image },
        .locator = .{ .snapshot_id = id, .uri = upload, .format = .chunked_manifest_v2 },
    });
    try transport.transport().fetchSnapshot(.{ .group_id = group, .from = 2, .term = 2, .locator = .{ .snapshot_id = id, .uri = fetch, .format = .chunked_manifest_v2 } }, .{ .ptr = &fixture, .vtable = &.{ .receive_snapshot = Fixture.receive } });
    try std.testing.expectEqual(@as(usize, 1), fixture.receives);
    var follower = try apply.RaftApplyStore.init(a, .{ .root_dir = follower_root });
    defer follower.deinit();
    const rows = try follower.groupState(scratch, group);
    try std.testing.expectEqual(@as(usize, 1), rows.len);
    try std.testing.expectEqualStrings(Fixture.marker, rows[0].value);
}
