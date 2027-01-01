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

//! Focused discovery root for API HTTP runtime and linked-boundary contracts.
//! Keeping these tests out of the monolithic library root prevents transport
//! changes from forcing code generation for every storage and search test.

const http_server = @import("api/http_server.zig");
comptime {
    _ = @import("api/sql/execution/execution.zig");
    _ = @import("api/sql/transport/pgwire.zig");
}
test {
    _ = @import("storage/auth_directory.zig");
    _ = @import("system_catalog/sql_notifications.zig");
    _ = @import("api/sql/notifications/hub.zig");
    _ = @import("api/sql/notifications/execution.zig");
    _ = @import("api/sql/notifications/maintenance.zig");
    _ = @import("api/relational_expression_contract.zig");
    _ = @import("api/row_policy_publication_coordinator.zig");
    _ = @import("api/retained_read_rpc.zig");
    _ = @import("api/context_host.zig");
    _ = @import("api/sort_strings.zig");
    _ = @import("api/context_statement_transport.zig");
    _ = @import("api/replication_subscription_apply.zig");
    _ = @import("antfly_local_sources").api_batch;
}
const httpx_handler = @import("api/httpx_handler.zig");
const indexes = @import("api/indexes.zig");
const kernel_abi = @import("api/kernel_abi.zig");
const kernel_bridge = @import("api/kernel_bridge.zig");
const kernel_exports = @import("api/kernel_exports.zig");
const openapi_contract = @import("api/openapi_contract.zig");
const runtime_http_abi = @import("antfly_runtime_abi").http_abi;
const runtime_http_bridge = @import("antfly_runtime_abi").http_bridge;
const table_contract = @import("api/table_contract.zig");
const table_read_source = @import("antfly_local_sources").api_table_read_source;

// Some API storage adapters deliberately resolve these declarations through
// the discovery root to avoid production import cycles.
pub const storage_backend_erased = @import("antfly_local_sources").storage_backend_erased;
pub const lsm_backend = @import("antfly_local_sources").storage_lsm_backend;

test {
    _ = @import("api/resolvers.zig");
    _ = @import("api/fk_initial_create_plan_builder.zig");
    _ = @import("api/managed_sources.zig");
    _ = @import("api/protected_future.zig");
    _ = @import("api/sql/testing/graph_overlay_test.zig");
    _ = @import("api/graph_execution.zig");
    _ = @import("api/mutation_constraints.zig");
    _ = @import("api/generated_graph_publication.zig");
    _ = @import("api/sql/session/prepared_coordinator.zig");
    _ = @import("api/graph_statement_source.zig");
    _ = @import("api/retained_read_client.zig").consumer_tests;
    _ = @import("api/sql/session/connection_record.zig");
    _ = @import("api/sql/session/connections.zig");
    _ = @import("metadata/remote_transaction_sessions.zig");
    _ = @import("metadata/catalog_sessions.zig");
    _ = @import("metadata/quepaxa_sessions.zig");
    _ = @import("api/sql/testing/command_producer_test.zig");
    _ = @import("api/native_sql_lock_read.zig");
    _ = @import("api/sql/session/data_locks.zig");
    _ = @import("api/sql/testing/ordinary_catalog_test.zig");
    _ = @import("api/sql/execution/execution.zig");
    _ = @import("api/kernel_owner_source.zig");
    _ = @import("api/sql/execution/managed_relation.zig");
    _ = @import("api/managed_point_client.zig");
    _ = @import("api/managed_range_operations.zig");
    _ = @import("api/lake_row_payloads.zig");
    _ = @import("api/lake_expiring_objects.zig");
    _ = @import("api/sql/testing/catalog_campaign_test.zig");
    _ = @import("api/sql/testing/conflict_scope_test.zig");
    _ = @import("api/table_catalog.zig");
    _ = @import("api/public_table_http.zig");
    _ = @import("api/table_reads.zig");
    _ = @import("api/table_reads.zig").document_hydration_tests;
    _ = @import("api/tables.zig");
    _ = @import("antfly_local_sources").storage_db_resolution_runtime;
    _ = @import("api/distributed_candidate_source.zig");
    _ = @import("api/distributed_entity_sink.zig");
    _ = @import("api/http_client.zig");
    _ = @import("api/internal_group_operations.zig");
    _ = @import("antfly_local_sources").api_batch;
    _ = @import("api/distributed_join.zig");
    _ = @import("api/distributed_graph.zig");
    _ = @import("antfly_inference_query_embedding_cache");
    _ = @import("api/agent_tools.zig");
    _ = @import("api/protocol_adapters.zig");
    _ = @import("antfly_local_sources").generating_mod;
    _ = @import("api/query_builder_agent.zig");
    _ = @import("api/retrieval_agent.zig");
    _ = http_server;
    _ = httpx_handler;
    _ = indexes;
    _ = kernel_abi;
    _ = kernel_bridge;
    _ = kernel_exports;
    _ = openapi_contract;
    _ = runtime_http_abi;
    _ = runtime_http_bridge;
    _ = table_contract;
    _ = table_read_source;
}

test "admission routing preserves placement, shard work, split and windowed key failures across runtime archives" {
    const std = @import("std");
    const abi = @import("antfly_runtime_abi");
    const operation = @import("antfly_local_sources").api_operation;
    const work = @import("replication/shard_work_routing.zig");
    const cutover = @import("metadata/quepaxa_split_cutover.zig");
    const split = @import("replication/split_import.zig");
    const placement = @import("internal/raft_placement.zig");
    const Context = operation.RequestContext;
    const Fixture = struct {
        var placeholder: u8 = 0;

        // Exercise the foreign path with the supplying runtime's own
        // dispatcher, including the native argument and result contracts.
        fn mounted(comptime port: anytype) @TypeOf(port) {
            const Relay = struct {
                fn dispatch(call: *const abi.native_abi.CallContract, callback: *const anyopaque, args: *const anyopaque, output: ?*anyopaque) callconv(.c) abi.error_abi.Status {
                    return port.boundary_dispatch(call, callback, args, output);
                }
            };
            var result = port;
            result.boundary_dispatch = Relay.dispatch;
            return result;
        }

        fn resolve(_: *anyopaque, _: u64, _: work.Request, _: Context) !work.Token.Encoded {
            return error.Timeout;
        }
        const placement_failures = [_]anyerror{ error.PlacementIdentityMismatch, error.PlacementNotVoter, error.MembershipEntryUnavailable, error.UnknownGroup, error.PlacementNotReady };
        fn read(_: *anyopaque, _: std.mem.Allocator, request: placement.Request) ![]u8 {
            return placement_failures[@intCast(request.node_id - 1)];
        }
        fn capture(_: *anyopaque, _: std.mem.Allocator, _: u64, _: cutover.Request, _: Context) !cutover.Observation {
            return error.PrefixChanged;
        }
        fn apply(_: *anyopaque, _: std.mem.Allocator, _: u64, _: split.Request, _: Context) !void {
            return error.SplitReplicationSequenceGap;
        }
        fn issue(_: *anyopaque, group: u64, _: []const u8, _: Context) !operation.ShardWriteIdentity {
            return if (group == 7) error.IdentifiedBatchUnsupported else error.PrivateIssuerFailure;
        }
    };
    const router = Fixture.mounted(work.Port{ .ptr = &Fixture.placeholder, .resolve_fn = Fixture.resolve });
    const reader = Fixture.mounted(placement.Reader{ .ptr = &Fixture.placeholder, .read_fn = Fixture.read });
    const receipt = Fixture.mounted(cutover.Port{ .ptr = &Fixture.placeholder, .capture_fn = Fixture.capture });
    const importer = Fixture.mounted(split.Port{ .ptr = &Fixture.placeholder, .apply_fn = Fixture.apply });
    const issuer = Fixture.mounted(http_server.WindowedBatchKeyIssuer{ .ptr = &Fixture.placeholder, .issue_fn = Fixture.issue });

    for (Fixture.placement_failures, 1..) |failure, node| {
        try std.testing.expectError(failure, reader.read(std.testing.allocator, .{ .group_id = 7, .node_id = node }));
    }
    try std.testing.expectError(error.Timeout, router.resolve(7, .{
        .metadata_group = 1,
        .metadata_incarnation = @splat(2),
        .table_id = 3,
        .node = 4,
        .placement_version = 5,
    }, .{}));
    try std.testing.expectError(error.PrefixChanged, receipt.capture(std.testing.allocator, 7, .{
        .scope = .{
            .metadata_group = 1,
            .metadata_incarnation = @splat(2),
            .table_id = 3,
            .reservation = .{ .transition_id = 6, .attempt_epoch = 1, .source_group_id = 7 },
            .destination_group = 8,
            .sequence = 9,
        },
        .role = .source,
    }, .{}));
    try std.testing.expectError(error.SplitReplicationSequenceGap, importer.apply(std.testing.allocator, 8, .{
        .table = "docs",
        .catalog = .{ .metadata_group_id = 1, .metadata_incarnation = @splat(2) },
        .replication = .{
            .transition_id = 6,
            .attempt_epoch = 1,
            .source_group_id = 7,
            .destination_group_id = 8,
            .identity_namespace = .{ .table_id = 3, .shard_id = 7, .range_id = 7 },
            .operation = .delta,
            .sequence = 9,
        },
    }, .{}));
    try std.testing.expectError(error.IdentifiedBatchUnsupported, issuer.issue(7, "docs", .{}));
    @import("antfly_test_error_logs").expectErrorLogs(1);
    try std.testing.expectError(error.RuntimeBoundaryFailure, issuer.issue(8, "docs", .{}));
}

test "storage artifact inspection carries the reprocess intent across the owner boundary" {
    const std = @import("std");
    const a = std.testing.allocator;
    var manifest = try @import("api/table_reads.zig").parseStorageKernelDocumentArtifactManifestResponse(a,
        \\{"document_id":"doc","artifact_name":"ocr","artifact_id":"asset","manifest_json":"{}","generation":1,"reprocess":{"requested_generation":2,"status":"published","last_retry":{"reason":"provider_retry_after","stage":"ocr","error_code":"ReadRateLimited","retry_at_ms":10000},"worker":{"scanned_sequence":9,"applied_sequence":8,"target_sequence":10,"retry_queue_full":true,"backlog":{"active_tickets":127,"sleeping_tickets":4096,"oldest_unresolved_sequence":9,"admission_blocked_by":"backlog_ticket_limit"},"retrying":true,"last_error_code":"ArtifactPublicationPending","last_progress_at_ms":9000,"failed":false,"background_running":true}}}
    );
    defer manifest.deinit(a);
    try std.testing.expectEqual(@as(u64, 1), manifest.generation);
    try std.testing.expectEqual(@as(u64, 2), manifest.reprocess.?.requested_generation);
    try std.testing.expectEqual(.published, manifest.reprocess.?.status);
    const retry = manifest.reprocess.?.last_retry.?;
    try std.testing.expectEqual(.ocr, retry.stage.?);
    try std.testing.expectEqualStrings("ReadRateLimited", retry.error_code.?.slice());
    const worker = manifest.reprocess.?.worker.?;
    try std.testing.expectEqualStrings("ArtifactPublicationPending", worker.last_error_code.?.slice());
    try std.testing.expectEqual(@as(?u64, 9000), worker.last_progress_at_ms);
    const backlog = worker.backlog.?;
    try std.testing.expectEqual(@as(u32, 4096), backlog.sleeping_tickets);
    try std.testing.expectEqual(.backlog_ticket_limit, backlog.admission_blocked_by.?);
    try std.testing.expectEqual(@as(u64, 10), manifest.reprocess.?.worker.?.target_sequence);
    try std.testing.expect(manifest.reprocess.?.worker.?.next_retry_at_ms == null);
}

/// Implementation source choices for this compilation root.
pub const antfly_sources = @import("source_owner_physical.zig");

test "system catalog routing and transport discovery" {
    _ = @import("api/raft_catalog_forwarding.zig");
    _ = @import("api/table_reads.zig").consumer_tests;
    _ = @import("api/table_catalog.zig");
    _ = @import("api/distributed_candidate_source.zig");
    _ = @import("api/distributed_entity_sink.zig");
}

test "system catalog schema validation submission discovery" {
    _ = @import("api/schema_validation/recovery.zig");
    _ = @import("api/schema_validation/admission.zig");
    _ = @import("metadata/http_client.zig");
    _ = @import("metadata/http_server.zig");
    _ = @import("system_catalog/operations.zig");
    _ = @import("system_catalog/server_call.zig");
}

/// Server fixtures retain this compilation root's source and type identity.
pub const local_test_sources = if (@import("builtin").is_test) @import("local_test_sources.zig") else struct {};
test {
    _ = @import("antfly_local_sources").section_source_capture;
    _ = @import("api/lake_sql_cursor.zig");
    _ = @import("api/native_query_repository.zig");
    _ = @import("api/lake_query_metrics.zig");
    _ = @import("api/lake_index_native_text.zig");
    _ = @import("api/lake_index_native_files.zig");
    _ = @import("antfly_local_sources").serverless_query_lake_parquet_cursor;
    _ = @import("api/lake_index_text_query.zig");
    _ = @import("api/lake_index_ordered_rows.zig");
    _ = @import("api/lake_index_sort_stream.zig");
    _ = @import("serverless/build/lake_build_limits.zig");
    _ = @import("api/lake_index_coordinator.zig");
    _ = @import("api/lake_index_sql_rows.zig");
    _ = @import("api/sql/execution/memory_owner.zig");
    _ = @import("api/lake_artifact_ranges.zig");
    _ = @import("api/lake_index_text_statistics.zig");
    _ = @import("api/lake_index_page_mutations.zig");
    _ = @import("api/lake_row_identity_delta.zig");
    _ = @import("api/lake_index_text_directory.zig");
    _ = @import("api/lake_index_navigation_warming.zig");
    _ = @import("api/lake_index_artifact_recovery.zig");
    _ = @import("api/lake_index_navigation_pages.zig");
    _ = @import("api/lake_source_navigation.zig");
    _ = @import("api/lake_index_seekable_text.zig");
    _ = @import("api/lake_index_text_opening_pack.zig");
}

test {
    _ = @import("api/lake_sql_integration_test.zig");
}

// Schema admission is part of the public lake SQL binding contract.
test "external lake SQL schema cache discovery" {
    _ = @import("api/sql/execution/schema_cache.zig");
}

// Filtered roots must reach the mounted transport tests through a named anchor.
test "api HTTP runtime discovery" {
    _ = http_server;
    _ = httpx_handler;
    _ = @import("api/artifact_history_operations.zig");
    _ = @import("api/backup_cohort_driver.zig");
    _ = @import("metadata/catalog_readiness.zig");
    _ = @import("metadata/catalog_convergence.zig");
}

test "httpx inference gateway source discovery" {
    _ = @import("api/inference_gateway.zig");
    _ = @import("api/inference_media.zig");
    _ = @import("api/inference_source.zig");
}

// Keep bounded merge storage contracts reachable in focused test builds.
test "linear merge discovery" {
    _ = @import("api/linear_merge.zig");
}

test "completion begin wire discovery" {
    _ = @import("antfly_local_sources").api_internal_batch;
}

test "completion live owner discovery" {
    _ = @import("api/completion_owner_admission.zig");
}

test "completion begin wire executes retained owner validation across the private boundary" {
    const std = @import("std");
    const a = std.testing.allocator;
    const local = @import("antfly_local_sources");
    const batch = local.api_internal_batch;
    const completion = local.api_local_table_writes.table_write_source.history_resolution_wire.completion;
    const types = local.storage_db_selected_root.db.types;
    const owner: completion.RoutedOwner = .{ .metadata_group_id = 1, .metadata_incarnation = "0123456789abcdef0123456789abcdef".*, .namespace = @splat(1), .table_binding = @splat(2), .root_generation = 7, .group_id = 9, .topology_epoch = 4 };
    const members = [_]completion.Participant{.{ .namespace = owner.namespace, .owner_fence = owner.digest(), .input_digest = @splat(3), .roles = completion.Roles.guards | completion.Roles.checkpoint, .locator = "table2:00000004:docs:9", .routed_owner = owner }};
    const admission: completion.Admission = .{ .version = 3, .transaction_id = @splat(4), .admission_digest = @splat(5), .coordinator_namespace = owner.namespace, .coordinator_fence = owner.digest(), .participants = &members };
    const raw = try completion.encodeAdmission(a, admission);
    defer a.free(raw);
    var request: types.BatchRequest = .{ .sync_level = .write, .transaction = .{ .begin = .{ .txn_id = admission.transaction_id, .begin_timestamp = 10, .created_at_ns = 11, .topology_epoch = owner.topology_epoch, .participants = &.{members[0].locator}, .completion_admission = raw, .completion_owner = owner } } };
    const encoded = try batch.encodeBatchRequest(a, request);
    defer a.free(encoded);
    var decoded = try batch.parseInternalBatchRequest(a, encoded);
    defer decoded.deinit(a);
    try std.testing.expectEqualStrings(raw, decoded.req.transaction.?.begin.completion_admission.?);
    try std.testing.expectError(error.InvalidBatchRequest, batch.parseBatchRequest(a, encoded));
    request.transaction.?.begin.completion_owner = null;
    try std.testing.expectError(error.InvalidBatchRequest, batch.encodeBatchRequest(a, request));
    var replaced = owner;
    replaced.root_generation += 1;
    try std.testing.expectError(error.TopologyChanged, batch.validateCompletionBegin(a, raw, admission.transaction_id, &.{members[0].locator}, replaced, owner.topology_epoch));
    try std.testing.expectError(error.InvalidBatchRequest, batch.validateCompletionBegin(a, raw, admission.transaction_id, &.{"substituted"}, owner, owner.topology_epoch));
    try std.testing.expectError(error.InvalidBatchRequest, batch.validateCompletionBegin(a, raw, admission.transaction_id, &.{members[0].locator}, owner, owner.topology_epoch + 1));
}

test "source plan HTTP discovery" {
    _ = @import("api/source_plan_operations.zig");
    _ = @import("api/source_plan_delivery.zig");
    _ = @import("data/source_plan_http_wire.zig");
}

test "source checkpoint authority discovery" {
    _ = @import("metadata/source_control.zig");
    _ = @import("metadata/source_delivery.zig");
}

test "source checkpoint observation discovery" {
    _ = @import("api/source_checkpoint_operations.zig");
}

test "index alias object runtime discovery" {
    _ = @import("api/sql/execution/execution.zig");
    _ = @import("api/object_table_runtime.zig");
}
