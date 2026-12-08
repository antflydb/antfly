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
const runtime = @import("data/runtime.zig");
const raft_batch = @import("data/raft_batch.zig");
const runtime_status = @import("antfly_local_sources").api_runtime_status;
const indexes = @import("api/indexes.zig");
const table_writes = @import("antfly_source_root").antfly_sources.table_writes;
const private_provisioning = @import("data/private_provisioning.zig");

// The auth storage adapter deliberately receives storage through an injected
// module to avoid a production import cycle. Focused runtime tests expose the
// same narrow surface as root.zig.
pub const storage_backend_erased = @import("antfly_local_sources").storage_backend_erased;
pub const lsm_backend = @import("antfly_local_sources").storage_lsm_backend;

test {
    _ = runtime;
    _ = @import("data/runtime_status_group_index_test.zig");
    _ = raft_batch;
    _ = runtime_status;
    _ = indexes;
    _ = table_writes;
    _ = private_provisioning;
    _ = @import("data/managed_replica.zig");
}

/// Implementation source choices for this compilation root.
pub const antfly_sources = @import("source_owner_control.zig");

// Match the distributed runtime's inline lake owner. This test root owns
// the coordinator's source implementation without adding physical storage
// implementations to the control catalog shared by native consumers.
pub const lake_execution_backend = @import("api/lake_execution_build_impl.zig");

pub const consumer_tests_only = true;

pub const linked_owner_fixture = @import("api/linked_owner_test_fixture.zig");

/// Server fixtures retain this compilation root's source and type identity.
pub const local_test_sources = if (@import("builtin").is_test) @import("local_test_sources.zig") else struct {};

test "data runtime commit requirements activate prepared effects before source admission" {
    const protocol = @import("common/data_raft_protocol.zig");
    const direct: @import("antfly_local_sources").storage_db_selected_root.db.types.BatchRequest = .{ .commit_requires = .direct_enrichments };
    try std.testing.expectEqual(protocol.batch_prepared_enrichments_protocol_version, try runtime.DataServer.requiredRaftBatchProtocolVersion(std.testing.allocator, direct));
    const a = std.testing.allocator;
    try std.testing.expectError(error.InvalidBatchRequest, raft_batch.encode(a, "docs", direct));
    var prepared = direct;
    prepared.prepared_enrichments_json = "{}";
    const encoded = try raft_batch.encode(a, "docs", prepared);
    defer a.free(encoded);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "prepared-enrichments-batch-v1") != null);
    try std.testing.expectEqual(protocol.batch_prepared_enrichments_protocol_version, try runtime.DataServer.requiredRaftBatchProtocolVersion(std.testing.allocator, prepared));
}

test "document reader provenance catalog requires the v10 decoder on every replica" {
    const protocol = @import("common/data_raft_protocol.zig");
    const sources = @import("antfly_local_sources");
    const inventory = sources.storage_db_artifact_inventory;
    var request: sources.storage_db_selected_root.db.types.BatchRequest = .{ .artifact_catalog = .{
        .namespace = @splat(1),
        .catalogs = .{},
        .binding = .{ .epoch = 1, .digest = @splat(2), .semantic_digest = @splat(3), .effect_protocol = inventory.artifact_seed_protocol },
    } };
    try std.testing.expectEqual(protocol.batch_seed_preparation_protocol_version, try runtime.DataServer.requiredRaftBatchProtocolVersion(std.testing.allocator, request));
    request.artifact_catalog.?.binding.effect_protocol = inventory.document_reader_provenance_protocol;
    try std.testing.expectEqual(protocol.batch_document_reader_provenance_protocol_version, try runtime.DataServer.requiredRaftBatchProtocolVersion(std.testing.allocator, request));
}

test "data runtime commit requirements prepare seeds only where a packet is safe" {
    const Request = @import("antfly_local_sources").storage_db_selected_root.db.types.BatchRequest;
    const Server = runtime.DataServer;
    const seeded: Request = .{ .writes = &.{.{ .key = "doc", .value = "{\"n\":1,\"_artifacts\":{\"notes\":{\"value\":\"x\"}}}" }} };
    const plain: Request = .{ .writes = &.{.{ .key = "doc", .value = "{\"n\":1}" }} };
    try std.testing.expect(try Server.seedPreparationEligible(std.testing.allocator, seeded));
    // A mapped table's plain write is a candidate; only its owner can tell.
    try std.testing.expect(!try Server.seedPreparationEligible(std.testing.allocator, plain));
    try std.testing.expect(Server.seedPreparationCandidate(plain));
    try std.testing.expect(!Server.seedPreparationCandidate(.{ .deletes = &.{"doc"} }));
    inline for (.{ .write, .full_text, .enrichments, .full_index }) |level| {
        var leveled = seeded;
        leveled.sync_level = level;
        try std.testing.expect(try Server.seedPreparationEligible(std.testing.allocator, leveled));
    }
    // `propose` acknowledges before a packet's guards are checked.
    var proposed = seeded;
    proposed.sync_level = .propose;
    try std.testing.expect(!try Server.seedPreparationEligible(std.testing.allocator, proposed));
    const seed_floor = @import("common/data_raft_protocol.zig").batch_seed_preparation_protocol_version;
    try std.testing.expectEqual(seed_floor, try Server.requiredRaftBatchProtocolVersion(std.testing.allocator, proposed));
    const escaped: Request = .{ .writes = &.{.{ .key = "doc", .value = "{\"\\u005fchunks\":{}}" }} };
    try std.testing.expectEqual(seed_floor, try Server.requiredRaftBatchProtocolVersion(std.testing.allocator, escaped));
    const nested: Request = .{ .writes = &.{.{ .key = "doc", .value = "{\"other\":{\"_chunks\":{}}}" }} };
    try std.testing.expectEqual(try Server.requiredRaftBatchProtocolVersion(std.testing.allocator, plain), try Server.requiredRaftBatchProtocolVersion(std.testing.allocator, nested));
    var direct = seeded;
    direct.commit_requires = .direct_enrichments;
    try std.testing.expect(!try Server.seedPreparationEligible(std.testing.allocator, direct));
    var prepared = seeded;
    prepared.prepared_enrichments_json = "{}";
    try std.testing.expect(!try Server.seedPreparationEligible(std.testing.allocator, prepared));
    var vote = seeded;
    vote.transaction = .{ .prepare = .{ .txn_id = @splat(1), .topology_epoch = 1 } };
    try std.testing.expect(try Server.seedPreparationEligible(std.testing.allocator, vote));
    vote.transaction.?.prepare.source_purpose = @splat(2);
    try std.testing.expect(!try Server.seedPreparationEligible(std.testing.allocator, vote));
    vote.transaction = .{ .resolve = .{ .txn_id = @splat(1), .status = .committed, .commit_version = 1 } };
    try std.testing.expect(!try Server.seedPreparationEligible(std.testing.allocator, vote));
}
