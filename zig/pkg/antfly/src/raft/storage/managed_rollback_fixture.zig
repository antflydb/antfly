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
const storage = @import("mod.zig");
const raft = @import("raft_engine");
const Activation = @import("../../data/managed_row_log.zig").Activation;

test "build or verify a managed Raft rollback fixture" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const temp_path = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(temp_path);
    const dir: []const u8 = if (std.c.getenv("ANTFLY_TEST_RAFT_ROLLBACK_ROOT")) |external| std.mem.span(external) else temp_path;
    const verify = std.c.getenv("ANTFLY_TEST_RAFT_ROLLBACK_VERIFY") != null;
    const plain = std.c.getenv("ANTFLY_TEST_RAFT_ROLLBACK_PLAIN") != null;
    const fenced = std.c.getenv("ANTFLY_TEST_RAFT_ROLLBACK_FENCED") != null;
    const reaffirmed = std.c.getenv("ANTFLY_TEST_RAFT_ROLLBACK_REAFFIRMED") != null;
    const operation = std.c.getenv("ANTFLY_TEST_RAFT_ROLLBACK_OPERATION") != null;
    const no_match = std.c.getenv("ANTFLY_TEST_RAFT_ROLLBACK_NO_MATCH") != null;
    const checkpoint = std.c.getenv("ANTFLY_TEST_RAFT_ROLLBACK_DELTA") == null;
    const fences = @as(u8, @intFromBool(reaffirmed)) + @intFromBool(operation) + @intFromBool(no_match);
    if ((plain and fenced) or (fences != 0 and !fenced) or fences > 1)
        return error.InvalidArgument;
    const protocol: Activation.Protocol = if (no_match) .no_match_wal else if (operation) .operation_wal else if (reaffirmed) .reaffirmed_wal else .protected_wal;
    const key = try std.fs.path.join(a, &.{ dir, "wrap.json" });
    defer a.free(key);
    const catalog_file = try std.fs.path.join(a, &.{ dir, "replicas.txt" });
    defer a.free(catalog_file);
    var local_catalog = try storage.FileReplicaCatalog.init(a, catalog_file);
    defer local_catalog.deinit();
    const record: storage.ReplicaRecord = .{ .group_id = 31, .replica_id = 2, .local_node_id = 2, .metadata_version = 1 };
    if (!verify) {
        if (!plain) try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = key, .data =
            \\{"active":"fixture","keys":[{"id":"fixture","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
        });
        try local_catalog.catalog().upsertReplica(record);
    }
    try std.testing.expect(local_catalog.catalog().containsReplica(record.group_id));
    var layout = try storage.ReplicaPathLayout.initForLocalNode(a, dir, record.group_id, record.local_node_id);
    defer layout.deinit(a);
    var config: storage.WalReplicaStateConfig = .{
        .wal = .{ .backend = .lsm, .directory_keyring = if (plain) null else .{ .owner = "managed-rollback-fixture", .keyring_path = key, .create_if_missing = !verify } },
        .managed_row_log = fenced,
        .applied_watermark_persist_interval = 1,
    };
    if (fenced) {
        config.checkpoint_replay_records_threshold = 0;
        config.checkpoint_replay_bytes_threshold = 0;
    }
    const marker = "private-committed-voter-checkpoint-for-release-rollback";
    if (!verify) {
        var voter = try storage.WalReplicaState.init(a, layout, config);
        defer voter.deinit();
        try voter.groupStorage().persistReady(record.group_id, .{
            .hard_state = .{ .current_term = 2, .voted_for = 2, .commit_index = 1 },
            .conf_state = .{ .voters = @constCast(&[_]u64{2}) },
            .entries = &.{.{ .term = 2, .index = 1, .data = @constCast(marker) }},
        });
        try voter.setAppliedIndex(1);
        if (fenced) {
            const pair = try std.crypto.sign.Ed25519.KeyPair.generateDeterministic(@splat(2));
            const challenge: Activation.Challenge = .{
                .cohort_digest = @splat(31),
                .term = 2,
                .nonce = @splat(42),
                .protocol = protocol,
            };
            const transcript = try challenge.transcript();
            const signatures = [_][64]u8{(try pair.sign(&transcript, null)).toBytes()};
            const proof: Activation = .{ .challenge = challenge, .signatures = &signatures };
            const encoded = try proof.encode(a);
            defer a.free(encoded);
            try voter.groupStorage().persistReady(record.group_id, .{
                .entries = &.{.{ .term = 2, .index = 2, .data = encoded }},
            });
            if (checkpoint) {
                // Replace the uncommitted activation before compacting the WAL.
                try voter.groupStorage().persistReady(record.group_id, .{
                    .hard_state = .{ .current_term = 3, .voted_for = 2, .commit_index = 1 },
                    .entries = &.{.{ .term = 3, .index = 2 }},
                });
            }
        }
        if (checkpoint) try voter.flushForShutdown();
    }
    if (config.wal.directory_keyring) |*ring| ring.create_if_missing = false;
    var voter = try storage.WalReplicaState.init(a, layout, config);
    defer voter.deinit();
    try std.testing.expectEqual(fenced, voter.row_decoder_floor != .ordinary);
    try std.testing.expectEqual(reaffirmed, voter.row_decoder_floor == .reaffirmed);
    try std.testing.expectEqual(operation, voter.row_decoder_floor == .operation);
    try std.testing.expectEqual(no_match, voter.row_decoder_floor == .no_match);
    try std.testing.expectEqual(@as(u64, 1), voter.completedAppliedIndex());
    const entries = try voter.storage().entries(a, 1, 2, 0);
    defer raft.core.types.freeEntries(a, entries);
    try std.testing.expectEqualStrings(marker, entries[0].data);
    if (fenced) {
        const suffix = try voter.storage().entries(a, 2, 3, 0);
        defer raft.core.types.freeEntries(a, suffix);
        try std.testing.expectEqual(@as(usize, 1), suffix.len);
        try std.testing.expectEqual(@as(u64, if (checkpoint) 3 else 2), suffix[0].term);
        if (checkpoint) {
            try std.testing.expectEqual(@as(usize, 0), suffix[0].data.len);
        } else {
            const proof = try Activation.decode(suffix[0].data);
            try std.testing.expectEqual(protocol, proof.challenge.protocol);
        }
    }
}
