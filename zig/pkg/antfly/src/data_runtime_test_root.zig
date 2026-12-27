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
    _ = raft_batch;
    _ = runtime_status;
    _ = indexes;
    _ = table_writes;
    _ = private_provisioning;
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
    try std.testing.expectEqual(protocol.batch_prepared_enrichments_protocol_version, runtime.DataServer.requiredRaftBatchProtocolVersion(direct));
    const a = std.testing.allocator;
    try std.testing.expectError(error.InvalidBatchRequest, raft_batch.encode(a, "docs", direct));
    var prepared = direct;
    prepared.prepared_enrichments_json = "{}";
    const encoded = try raft_batch.encode(a, "docs", prepared);
    defer a.free(encoded);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "prepared-enrichments-batch-v1") != null);
    try std.testing.expectEqual(protocol.batch_prepared_enrichments_protocol_version, runtime.DataServer.requiredRaftBatchProtocolVersion(prepared));
}

test "OCR recovery catalog requires every replica to decode duf11" {
    const protocol = @import("common/data_raft_protocol.zig");
    const sources = @import("antfly_local_sources");
    const inventory = sources.storage_db_artifact_inventory;
    var request: sources.storage_db_selected_root.db.types.BatchRequest = .{ .artifact_catalog = .{
        .namespace = @splat(1),
        .catalogs = .{},
        .binding = .{ .epoch = 1, .digest = @splat(2), .semantic_digest = @splat(3), .effect_protocol = inventory.scalar_window_retirement_protocol },
    } };
    try std.testing.expect((runtime.DataServer.requiredRaftBatchProtocolVersion(request)) < protocol.batch_ocr_recovery_protocol_version);
    request.artifact_catalog.?.binding.effect_protocol = inventory.ocr_recovery_protocol;
    try std.testing.expectEqual(protocol.batch_ocr_recovery_protocol_version, runtime.DataServer.requiredRaftBatchProtocolVersion(request));
    const a = std.testing.allocator;
    const catalog = @import("antfly_local_sources").storage_db_catalog_enrichment_catalog;
    const recipe =
        \\{"type":"document_extraction","config":{"ocr":{"mode":"visual_descriptions"}}}
    ;
    const raw = try catalog.serializeCatalog(a, &.{.{ .name = "pictures", .kind = .asset, .source_field = "pdf", .producer_json = recipe }});
    defer a.free(raw);
    const catalogs: inventory.Catalogs = .{ .enrichments = raw };
    var cache = inventory.SemanticDigestCache{};
    const previous = request.artifact_catalog.?.binding;
    try std.testing.expectEqual(inventory.visual_description_protocol, try catalogs.effectProtocolFor(a, previous, 15));
    try std.testing.expectEqual(inventory.visual_description_protocol, try cache.effectProtocolFor(a, catalogs, previous, 15));
    try std.testing.expectEqual(inventory.visual_description_protocol, try cache.effectProtocolFor(std.testing.failing_allocator, catalogs, previous, 15));
    request.artifact_catalog.?.binding.effect_protocol = inventory.visual_description_protocol;
    try std.testing.expect(request.artifact_catalog.?.binding.valid());
    try std.testing.expectEqual(protocol.batch_visual_description_protocol_version, runtime.DataServer.requiredRaftBatchProtocolVersion(request));
    const selected =
        \\{"type":"document_extraction","config":{"ocr":{"mode":"visual_descriptions","caption_selection":"all"}}}
    ;
    const mixed = try catalog.serializeCatalog(a, &.{ .{ .name = "pictures", .kind = .asset, .source_field = "pdf", .producer_json = recipe }, .{ .name = "all_pictures", .kind = .asset, .source_field = "pdf", .producer_json = selected } });
    defer a.free(mixed);
    const next: inventory.Catalogs = .{ .enrichments = mixed };
    request.artifact_catalog.?.binding.effect_protocol = try cache.effectProtocolFor(a, next, previous, 15);
    try std.testing.expectEqual(inventory.caption_selection_protocol, request.artifact_catalog.?.binding.effect_protocol);
    try std.testing.expectEqual(protocol.batch_caption_selection_protocol_version, runtime.DataServer.requiredRaftBatchProtocolVersion(request));
    const routed =
        \\{"type":"document_extraction","config":{"ocr":{"content_aware":true}}}
    ;
    const both = try catalog.serializeCatalog(a, &.{ .{ .name = "pictures", .kind = .asset, .source_field = "pdf", .producer_json = selected }, .{ .name = "literal", .kind = .asset, .source_field = "pdf", .producer_json = routed } });
    defer a.free(both);
    request.artifact_catalog.?.binding.effect_protocol = try cache.effectProtocolFor(a, .{ .enrichments = both }, previous, 15);
    try std.testing.expectEqual(inventory.content_aware_ocr_protocol, request.artifact_catalog.?.binding.effect_protocol);
    try std.testing.expectEqual(protocol.batch_content_aware_ocr_protocol_version, runtime.DataServer.requiredRaftBatchProtocolVersion(request));
    const preserved =
        \\{"type":"document_extraction","config":{"ocr":{"content_aware":true,"preserve_from":"units_v1"}}}
    ;
    const migrating = try catalog.serializeCatalog(a, &.{.{ .name = "literal", .kind = .asset, .source_field = "pdf", .producer_json = preserved }});
    defer a.free(migrating);
    request.artifact_catalog.?.binding.effect_protocol = try cache.effectProtocolFor(a, .{ .enrichments = migrating }, previous, 15);
    try std.testing.expectEqual(inventory.retained_literal_protocol, request.artifact_catalog.?.binding.effect_protocol);
    try std.testing.expectEqual(protocol.batch_retained_literal_protocol_version, runtime.DataServer.requiredRaftBatchProtocolVersion(request));
    const multi =
        \\{"type":"document_extraction","config":{"ocr":{"content_aware":true,"preserve_from":"units_v1","compare_with":["units_v2"]}}}
    ;
    const parallel_refs = try catalog.serializeCatalog(a, &.{.{ .name = "literal", .kind = .asset, .source_field = "pdf", .producer_json = multi }});
    defer a.free(parallel_refs);
    request.artifact_catalog.?.binding.effect_protocol = try cache.effectProtocolFor(a, .{ .enrichments = parallel_refs }, previous, 15);
    try std.testing.expectEqual(inventory.multi_literal_protocol, request.artifact_catalog.?.binding.effect_protocol);
    try std.testing.expectEqual(protocol.batch_multi_literal_protocol_version, runtime.DataServer.requiredRaftBatchProtocolVersion(request));
    // Batch 38 identifies source checkpoint receipts on main. Keep
    // the artifact reader independent of that capability.
    try std.testing.expectEqual(protocol.batch_multi_literal_protocol_version, protocol.batch_protocol_version);
    request.artifact_catalog.?.binding.effect_protocol = inventory.model_rotation_protocol;
    const types = sources.storage_db_selected_root.db.types;
    try std.testing.expectEqual(inventory.model_rotation_protocol, protocol.artifact_effect_protocol);
    try std.testing.expect(types.installsCatalogEffectProtocol(request, protocol.artifact_effect_protocol));
    try std.testing.expectEqual(protocol.batch_multi_literal_protocol_version, runtime.DataServer.requiredRaftBatchProtocolVersion(request));
    const direct = @TypeOf(request){ .artifact_publication = .{
        .namespace = @splat(1),
        .authority_epoch = 1,
        .catalog_digest = @splat(2),
        .producer_name = "model",
        .producer_generation = 1,
        .sources = &.{},
        .mutations = &.{},
        .invocation_digest = @splat(3),
        .publication_digest = @splat(0),
    } };
    try std.testing.expect(types.requiresModelRotationReader(direct));
    try std.testing.expect(!types.installsCatalogEffectProtocol(direct, protocol.artifact_effect_protocol));
    try std.testing.expectEqual(protocol.batch_multi_literal_protocol_version, runtime.DataServer.requiredRaftBatchProtocolVersion(direct));
    const fragmented = @TypeOf(request){ .artifact_publication_transport = .{ .action = .begin, .model_reader = true } };
    try std.testing.expect(types.requiresModelRotationReader(fragmented));
    try std.testing.expect(!types.installsCatalogEffectProtocol(fragmented, protocol.artifact_effect_protocol));
    try std.testing.expectEqual(protocol.batch_multi_literal_protocol_version, runtime.DataServer.requiredRaftBatchProtocolVersion(fragmented));
}
