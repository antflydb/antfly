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
const document_mapper = @import("antfly_local_sources").storage_db_document_mapper;

pub const cluster = @import("cluster.zig");
pub const operation = @import("antfly_local_sources").api_operation;
const sql_execution = @import("sql/execution/execution.zig");
const sql_pgwire = @import("sql/transport/pgwire.zig");
const sql_session = @import("sql/session/session.zig");
pub const probe_operations = @import("probe_operations.zig");
pub const storage_maintenance_operations = @import("storage_maintenance_operations.zig");
pub const batch = @import("antfly_local_sources").api_batch;
pub const backups = @import("backups.zig");
pub const restore_owner = @import("restore_owner.zig");
pub const restore_parent_activation = @import("restore_parent_activation.zig");
pub const relational_fk_generation_publication = @import("relational_fk_generation_publication.zig");
pub const relational_index_owner_execution = @import("relational_index/owner_execution.zig");
pub const schema_validation_preparation = @import("schema_validation/preparation.zig");
pub const table_retirement_preparation = @import("table_retirement_preparation.zig");
pub const native_relation_maintenance = @import("native_relation_maintenance.zig");
pub const row_policy_install = @import("row_policy_install.zig");
pub const row_policy_publication_coordinator = @import("row_policy_publication_coordinator.zig");
pub const fk_generation_publication_coordinator = @import("fk_generation_publication_coordinator.zig");
pub const linear_merge = @import("linear_merge.zig");
pub const query = @import("antfly_local_sources").api_query;
pub const query_contract = @import("antfly_local_sources").api_query_contract;
pub const runtime_status = @import("antfly_local_sources").api_runtime_status;
pub const cluster_api_http = @import("cluster_api_http.zig");
pub const agent_context = @import("agent_context.zig");
pub const agent_policy = @import("agent_policy.zig");
pub const agent_usage = @import("agent_usage.zig");
pub const query_stats = @import("query_stats.zig");
pub const policy_admin = @import("policy_admin.zig");
pub const policy_optimizer = @import("policy_optimizer.zig");
pub const policy_store = @import("policy_store.zig");
pub const extension_policies = @import("extension_policies.zig");
pub const policy_evidence = @import("policy_evidence.zig");
pub const policy_automation = @import("policy_automation.zig");
pub const retrieval_agent = @import("retrieval_agent.zig");
pub const research_agent = @import("research_agent.zig");
pub const research_jobs = @import("research_jobs.zig");
pub const web_fetch = @import("web_fetch.zig");
pub const document_renderer = @import("document_renderer.zig");
pub const public_table_http = @import("public_table_http.zig");
pub const public_embedding_query = @import("antfly_local_sources").api_public_embedding_query;
pub const public_graph_query = @import("public_graph_query.zig");
pub const public_search_request = @import("antfly_local_sources").api_public_search_request;
pub const public_query_string = @import("antfly_local_sources").api_public_query_string;
pub const public_text_query = @import("antfly_local_sources").api_public_text_query;
pub const query_builder_agent = @import("query_builder_agent.zig");
pub const distributed_txn = @import("distributed_txn.zig");
pub const transactions = @import("transactions.zig");
const integration_tests = @import("integration_test.zig");
const multi_node_integration_test = @import("multi_node_integration_test.zig");
pub const table_catalog = @import("table_catalog.zig");
pub const table_router = @import("table_router.zig");
pub const tables = @import("tables.zig");
pub const relational_contract = @import("relational_contract.zig");
pub const table_contract = @import("table_contract.zig");
pub const indexes = @import("indexes.zig");
const openapi_contract = @import("openapi_contract.zig");
pub const http_routes = @import("http_routes.zig");
pub const internal_batch_forwarding = @import("internal_batch_forwarding.zig");
pub const raft_mutation_forwarding = @import("raft_mutation_forwarding.zig");
pub const provisioned_storage = @import("provisioned_storage.zig");
pub const table_reads = @import("antfly_source_root").antfly_sources.table_reads;
pub const table_writes = @import("antfly_source_root").antfly_sources.table_writes;
pub const kernel_owner_source = @import("kernel_owner_source.zig");
pub const storage_maintenance_source = @import("storage_maintenance_source.zig");
pub const distributed_candidate_source = @import("distributed_candidate_source.zig");
pub const context_host = @import("context_host.zig");
pub const distributed_entity_sink = @import("distributed_entity_sink.zig");
pub const join_planning = @import("join_planning.zig");
pub const distributed_join = @import("distributed_join.zig");
pub const distributed_graph = @import("distributed_graph.zig");
pub const artifact_reprocess_jobs = @import("artifact_reprocess_jobs.zig");
pub const repair_jobs = @import("repair_jobs.zig");
pub const internal_group_operations = @import("internal_group_operations.zig");
pub const contextual_operations = @import("contextual_operations.zig");
pub const internal_join_operations = @import("internal_join_operations.zig");
pub const internal_repair_operations = @import("internal_repair_operations.zig");
pub const restore_jobs = @import("restore_jobs.zig");
pub const relational_rewrite_driver = @import("relational_rewrite_driver.zig");
pub const internal_query_operations = @import("internal_query_operations.zig");
pub const internal_transition_wire = @import("internal_transition_wire.zig");
pub const http_server = @import("http_server.zig");
pub const kernel_bridge = @import("kernel_bridge.zig");
const kernel_abi = @import("kernel_abi.zig");
pub const http_client = @import("http_client.zig");
pub const httpx_handler = @import("httpx_handler.zig");
pub const store_root_enrollment_http = @import("store_root_enrollment_http.zig");
pub const connections = @import("connections.zig");
const protocol_adapters = @import("protocol_adapters.zig");

pub const ClusterHealth = cluster.ClusterHealth;
pub const ClusterStatus = cluster.ClusterStatus;
pub const clusterStatusFromMetadata = cluster.fromMetadataStatus;
pub const BatchResult = batch.BatchResult;
pub const QueryResponse = query.QueryResponse;
pub const TableReadSource = table_reads.TableReadSource;
pub const BoundTableReadSource = table_reads.BoundTableReadSource;
pub const ProvisionedGroupStorage = provisioned_storage.ProvisionedGroupStorage;
pub const MemoryLimitSource = provisioned_storage.MemoryLimitSource;
pub const ProvisionedTableReadCache = table_reads.ProvisionedTableReadCache;
pub const ProvisionedTableReadSource = table_reads.ProvisionedTableReadSource;
pub const GroupVisibleRootGenerationSource = table_reads.GroupVisibleRootGenerationSource;
pub const HotStandbyReadGate = table_reads.HotStandbyReadGate;
pub const backend_current_root_generation = table_reads.backend_current_root_generation;
pub const HostedProvisionedTableReadSource = table_reads.HostedProvisionedTableReadSource;
pub const DistributedCandidateSource = distributed_candidate_source.DistributedCandidateSource;
pub const DistributedEntitySink = distributed_entity_sink.DistributedEntitySink;
pub const TableWriteSource = table_writes.TableWriteSource;
pub const BoundTableWriteSource = table_writes.BoundTableWriteSource;
pub const ProvisionedTableWriteCache = table_writes.ProvisionedTableWriteCache;
pub const ProvisionedTableWriteSource = table_writes.ProvisionedTableWriteSource;
pub const InitialChildRetirementObservation = table_writes.InitialChildRetirementObservation;
pub const ProvisionedKernelOwnerSource = kernel_owner_source.ProvisionedKernelOwnerSource;
pub const HostedProvisionedTableWriteSource = table_writes.HostedProvisionedTableWriteSource;
pub const HostedGroupRouter = table_router.HostedGroupRouter;
pub const ApiHttpServer = kernel_bridge.ApiHttpServer;
pub const ApiHttpClient = http_client.ApiHttpClient;

test "api restore jobs module compiles" {
    _ = restore_jobs;
    _ = relational_rewrite_driver;
}

test "api query contract preserves filter-only query string filters" {
    try query_contract.testing.expectFilterOnlyQueryStringFilterPreserved();
}

test "protocol adapters require extension runtime package digest identity" {
    try protocol_adapters.testExtensionRuntimeBindingRequiresInstalledPackageDigestMatch();
}

test "protocol adapters carry matched extension runtime package digest" {
    try protocol_adapters.testExtensionRuntimeBindingCarriesMatchedInstalledPackageDigest();
}

test "api table runtime schema debug emits sort capabilities" {
    try tables.testRuntimeSchemaDebugEmitsSortCapabilities();
}

test "api table runtime schema debug emits observed dynamic capabilities" {
    try tables.testRuntimeSchemaDebugEmitsObservedDynamicCapabilities();
}

test "api query builder preflight describes missing physical sort coverage with public sortable wording" {
    try query_builder_agent.testPreflightDescribesMissingPhysicalSortCoverageWithPublicSortableWording();
}

test "api query builder prompt exposes native sort capabilities" {
    try query_builder_agent.testQueryBuilderUsesGeneratedFullTextSpecialistWhenRunnerProvided();
}

test "public batch default schema accepts docsaf doc_type row and rejects reserved _type" {
    const alloc = std.testing.allocator;

    var reserved_type = try batch.parseBatchRequest(alloc,
        \\{"inserts":{"sample.pdf:page:1":{"id":"sample.pdf:page:1","file_path":"sample.pdf","title":"sample.pdf - Page 1","content":"Montessori classroom notes","_type":"pdf_page","metadata":{"page_number":1,"total_pages":14,"source_pdf":"sample.pdf","extraction_method":"text_stream"},"url":"https://example.com/sample.pdf#page=1"}},"sync_level":"write"}
    );
    defer reserved_type.deinit(alloc);

    var parsed_schema = try tables.parseValidatedTableSchema(alloc, tables.default_schema_json);
    defer parsed_schema.deinit(alloc);
    try std.testing.expectError(error.InvalidBatchRequest, tables.validateWritesAgainstTableSchema(alloc, parsed_schema, reserved_type.req.writes));

    var docsaf_row = try batch.parseBatchRequest(alloc,
        \\{"inserts":{"sample.pdf:page:1":{"id":"sample.pdf:page:1","file_path":"sample.pdf","title":"sample.pdf - Page 1","content":"Montessori classroom notes","doc_type":"pdf_page","metadata":{"page_number":1,"total_pages":14,"source_pdf":"sample.pdf","extraction_method":"text_stream"},"url":"https://example.com/sample.pdf#page=1"}},"sync_level":"write"}
    );
    defer docsaf_row.deinit(alloc);

    try tables.validateWritesAgainstTableSchema(alloc, parsed_schema, docsaf_row.req.writes);

    var extracted = try document_mapper.extractWrite(alloc, docsaf_row.writes[0].key, docsaf_row.writes[0].value);
    defer extracted.deinit(alloc);

    try std.testing.expectEqual(@as(usize, 0), extracted.dense_embeddings.len);
    try std.testing.expectEqual(@as(usize, 0), extracted.sparse_embeddings.len);
    try std.testing.expectEqual(@as(usize, 0), extracted.graph_writes.len);
    try std.testing.expect(extracted.cleaned_value != null);
    try std.testing.expect(std.mem.indexOf(u8, extracted.cleaned_value.?, "\"doc_type\":\"pdf_page\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, extracted.cleaned_value.?, "\"_type\"") == null);
}

test "join inequality: jsonValuesCompare all six operators on integers" {
    const three: std.json.Value = .{ .integer = 3 };
    const five: std.json.Value = .{ .integer = 5 };

    try std.testing.expect(distributed_join.jsonValuesCompare(three, five, .eq) == false);
    try std.testing.expect(distributed_join.jsonValuesCompare(three, three, .eq) == true);

    try std.testing.expect(distributed_join.jsonValuesCompare(three, five, .neq) == true);
    try std.testing.expect(distributed_join.jsonValuesCompare(three, three, .neq) == false);

    try std.testing.expect(distributed_join.jsonValuesCompare(three, five, .lt) == true);
    try std.testing.expect(distributed_join.jsonValuesCompare(five, three, .lt) == false);
    try std.testing.expect(distributed_join.jsonValuesCompare(three, three, .lt) == false);

    try std.testing.expect(distributed_join.jsonValuesCompare(three, five, .lte) == true);
    try std.testing.expect(distributed_join.jsonValuesCompare(three, three, .lte) == true);
    try std.testing.expect(distributed_join.jsonValuesCompare(five, three, .lte) == false);

    try std.testing.expect(distributed_join.jsonValuesCompare(five, three, .gt) == true);
    try std.testing.expect(distributed_join.jsonValuesCompare(three, five, .gt) == false);

    try std.testing.expect(distributed_join.jsonValuesCompare(five, three, .gte) == true);
    try std.testing.expect(distributed_join.jsonValuesCompare(five, five, .gte) == true);
    try std.testing.expect(distributed_join.jsonValuesCompare(three, five, .gte) == false);
}

test "join inequality: cross-type int/float coercion" {
    const int_three: std.json.Value = .{ .integer = 3 };
    const float_three: std.json.Value = .{ .float = 3.0 };
    const float_four: std.json.Value = .{ .float = 4.5 };

    try std.testing.expect(distributed_join.jsonValuesOrdered(int_three, float_three) == 0);
    try std.testing.expect(distributed_join.jsonValuesOrdered(int_three, float_four) < 0);
    try std.testing.expect(distributed_join.jsonValuesOrdered(float_four, int_three) > 0);

    try std.testing.expect(distributed_join.jsonValuesCompare(int_three, float_four, .lt) == true);
    try std.testing.expect(distributed_join.jsonValuesCompare(float_four, int_three, .gt) == true);
}

test "join inequality: string lexicographic ordering" {
    const apple: std.json.Value = .{ .string = "apple" };
    const banana: std.json.Value = .{ .string = "banana" };

    try std.testing.expect(distributed_join.jsonValuesCompare(apple, banana, .lt) == true);
    try std.testing.expect(distributed_join.jsonValuesCompare(banana, apple, .gt) == true);
    try std.testing.expect(distributed_join.jsonValuesCompare(apple, apple, .eq) == true);
    try std.testing.expect(distributed_join.jsonValuesCompare(apple, banana, .gte) == false);
}

test "join inequality: incomparable types return 0" {
    const null_val: std.json.Value = .null;
    const bool_val: std.json.Value = .{ .bool = true };
    const int_val: std.json.Value = .{ .integer = 42 };

    try std.testing.expectEqual(@as(i8, 0), distributed_join.jsonValuesOrdered(null_val, int_val));
    try std.testing.expectEqual(@as(i8, 0), distributed_join.jsonValuesOrdered(bool_val, int_val));
    try std.testing.expectEqual(@as(i8, 0), distributed_join.jsonValuesOrdered(null_val, bool_val));
}

test "api module compiles" {
    _ = @import("sql/session/session_overlay.zig");
    _ = @import("relational_integrity_errors.zig");
    _ = @import("sql/testing/catalog_campaign_test.zig");
    _ = @import("sql/testing/name_resolution_test.zig");
    _ = @import("sql/testing/document_root_test.zig");
    _ = @import("sql/testing/conflict_scope_test.zig");
    _ = @import("sql/testing/join_campaign_test.zig");
    _ = @import("sql/testing/text_campaign_test.zig");
    _ = @import("sql/testing/array_expansion_test.zig");
    _ = @import("sql/testing/array_mutation_test.zig");
    _ = @import("online_merge_io.zig");
    _ = @import("sql/catalog/truncate.zig");
    _ = @import("sql/catalog/policy_ddl.zig");
    _ = sql_execution;
    _ = @import("sql/execution/schema_cache.zig");
    _ = @import("sql/execution/retained_snapshot.zig");
    _ = sql_pgwire;
    _ = sql_session;
    _ = @import("sql/session/prepared.zig");
    _ = @import("sql/session/connection_record.zig");
    _ = @import("sql/session/connections.zig");
    _ = cluster;
    _ = batch;
    _ = backups;
    _ = linear_merge;
    _ = query;
    _ = query_contract;
    _ = cluster_api_http;
    _ = agent_context;
    _ = agent_policy;
    _ = agent_usage;
    _ = query_stats;
    _ = policy_admin;
    _ = policy_optimizer;
    _ = policy_store;
    _ = extension_policies;
    _ = policy_evidence;
    _ = policy_automation;
    _ = retrieval_agent;
    _ = research_agent;
    _ = research_jobs;
    _ = web_fetch;
    _ = public_table_http;
    _ = public_graph_query;
    _ = public_query_string;
    _ = public_search_request;
    _ = public_text_query;
    _ = query_builder_agent;
    _ = distributed_txn;
    _ = internal_group_operations;
    _ = contextual_operations;
    _ = internal_join_operations;
    _ = internal_repair_operations;
    _ = transactions;
    _ = integration_tests;
    _ = multi_node_integration_test;
    _ = table_catalog;
    _ = table_router;
    _ = tables;
    _ = relational_contract;
    _ = table_contract;
    _ = indexes;
    _ = openapi_contract;
    _ = http_routes;
    _ = provisioned_storage;
    _ = table_reads;
    _ = table_writes;
    _ = distributed_candidate_source;
    _ = context_host;
    _ = distributed_entity_sink;
    _ = distributed_join;
    _ = distributed_graph;
    _ = internal_query_operations;
    _ = internal_transition_wire;
    _ = http_server;
    _ = kernel_abi;
    _ = kernel_bridge;
    _ = http_client;
    _ = httpx_handler;
    _ = @import("index_aliases.zig");
    _ = store_root_enrollment_http;
    _ = connections;
    _ = ClusterHealth;
    _ = ClusterStatus;
    _ = clusterStatusFromMetadata;
    _ = BatchResult;
    _ = QueryResponse;
    _ = TableReadSource;
    _ = BoundTableReadSource;
    _ = ProvisionedGroupStorage;
    _ = ProvisionedTableReadCache;
    _ = ProvisionedTableReadSource;
    _ = HostedProvisionedTableReadSource;
    _ = TableWriteSource;
    _ = BoundTableWriteSource;
    _ = ProvisionedTableWriteCache;
    _ = ProvisionedTableWriteSource;
    _ = HostedProvisionedTableWriteSource;
    _ = HostedGroupRouter;
    _ = ApiHttpServer;
    _ = ApiHttpClient;

    try std.testing.expectError(error.UnsupportedQueryRequest, query_contract.parseQueryRequest(std.testing.allocator, null, "docs",
        \\{
        \\  "full_text_search": {"match":"raft","field":"body"},
        \\  "order_by": [{"field":"_id"},{"field":"created_at"}]
        \\}
    ));
    try std.testing.expectError(error.UnsupportedQueryRequest, query_contract.parseQueryRequest(std.testing.allocator, null, "docs",
        \\{
        \\  "full_text_search": {"match":"raft","field":"body"},
        \\  "order_by": [{"field":"created_at"},{"field":"_id","desc":true}]
        \\}
    ));
}

test "artifact enrichment request permits asset full text routing" {
    const config_json = try table_contract.parseArtifactEnrichmentRequest(
        std.testing.allocator,
        "image_caption_v1",
        "{\"kind\":\"asset\",\"field\":\"caption_json\",\"full_text_index\":true}",
    );
    defer std.testing.allocator.free(config_json);

    try std.testing.expect(std.mem.indexOf(u8, config_json, "\"kind\":\"asset\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, config_json, "\"full_text_index\":true") != null);
}

test "distributed graph result_ref fail-closed guards are covered" {
    try distributed_graph.testResultRefFailClosedGuards(std.testing.allocator);
}

test "api distributed graph hydrate carries identity generation and clears cross-range ordinals" {
    try distributed_graph.testHydrateIdentityGenerationAndCrossRangeOrdinalBoundary(std.testing.allocator);
}

test "api distributed graph preserves per-shard snapshots across result refs expansion and hydration" {
    try distributed_graph.testPerShardSnapshotsAcrossGraphPhases(std.testing.allocator);
}

test "api distributed graph cross-table hydrate enforces target authorization" {
    try distributed_graph.testCrossTableHydrateAppliesTargetAuthorizationAndClearsOrdinals(std.testing.allocator);
}

test "public graph result_ref fail-closed guards are covered" {
    try public_graph_query.testResolveGraphSelectorFailClosedGuard(std.testing.allocator);
}

test "api table reads reject distributed resolved doc filters" {
    const db_mod = @import("antfly_source_root").antfly_sources.selected_db;

    var sentinel: u8 = 0;
    var req: db_mod.types.SearchRequest = .{
        .resolved_doc_filter = &sentinel,
    };

    try std.testing.expectError(error.UnsupportedQueryRequest, table_reads.testing.rejectResolvedDocFilterForCrossGroup(req, 2));
    try table_reads.testing.rejectResolvedDocFilterForCrossGroup(req, 1);
    try table_reads.testing.rejectResolvedDocFilterForRemoteRoute(req, .local);
    var remote_uri_buf = [_]u8{'h'};
    try std.testing.expectError(error.UnsupportedQueryRequest, table_reads.testing.rejectResolvedDocFilterForRemoteRoute(req, .{ .remote = .{ .node_id = 2, .base_uri = remote_uri_buf[0..] } }));
    req.resolved_doc_filter = null;
    try table_reads.testing.rejectResolvedDocFilterForCrossGroup(req, 2);
    try table_reads.testing.rejectResolvedDocFilterForRemoteRoute(req, .{ .remote = .{ .node_id = 2, .base_uri = remote_uri_buf[0..] } });
}

test "api table reads reject stale doc identity before multigroup fanout" {
    const alloc = std.testing.allocator;
    const metadata_api = @import("../metadata/api.zig");
    const metadata_table_manager = @import("../metadata/table_manager.zig");
    const metadata_reconciler = @import("../metadata/reconciler.zig");
    const metadata_transition_state = @import("../metadata/transition_state.zig");
    const raft_reconciler = @import("../raft/reconciler.zig");

    const FakeCatalog = struct {
        statuses: []const metadata_reconciler.MergedGroupStatus,

        fn iface(self: *@This()) table_catalog.CatalogSource {
            return .{
                .ptr = self,
                .vtable = &.{
                    .admin_snapshot = adminSnapshot,
                    .free_admin_snapshot = freeAdminSnapshot,
                },
            };
        }

        fn adminSnapshot(ptr: *anyopaque) !metadata_api.AdminSnapshot {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return .{
                .status = .{ .metadata_group_id = 1, .metrics = .{} },
                .tables = @constCast((&[_]metadata_table_manager.TableRecord{.{
                    .table_id = 7,
                    .name = "docs",
                    .placement_role = "data",
                    .indexes_json = "{}",
                }})[0..]),
                .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{
                    .{ .group_id = 7001, .table_id = 7, .start_key = "", .end_key = "doc:m" },
                    .{ .group_id = 7002, .table_id = 7, .start_key = "doc:m", .end_key = null },
                })[0..]),
                .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
                .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
                .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
                .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
                .merged_group_statuses = @constCast(self.statuses),
            };
        }

        fn freeAdminSnapshot(_: *anyopaque, _: *metadata_api.AdminSnapshot) void {}
    };

    const healthy_statuses = [_]metadata_reconciler.MergedGroupStatus{
        .{ .group_id = 7001, .doc_identity = .{ .namespace_table_id = 7, .namespace_shard_id = 7001, .namespace_range_id = 7001, .allocated_ordinals = 1 } },
        .{ .group_id = 7002, .doc_identity = .{ .namespace_table_id = 7, .namespace_shard_id = 7002, .namespace_range_id = 7002, .allocated_ordinals = 1 } },
    };
    var healthy_catalog = FakeCatalog{ .statuses = healthy_statuses[0..] };
    try table_reads.testing.validateDocIdentityReadyForMultiGroupRead(alloc, healthy_catalog.iface(), "docs", 2);
    try table_reads.testing.validateDocIdentityReadyForMultiGroupRead(alloc, healthy_catalog.iface(), "docs", 1);

    const rebuild_required = [_]metadata_reconciler.MergedGroupStatus{
        .{ .group_id = 7001, .doc_identity = .{ .namespace_table_id = 7, .namespace_shard_id = 7001, .namespace_range_id = 7001, .allocated_ordinals = 1 } },
        .{ .group_id = 7002, .doc_identity = .{ .rebuild_required = true } },
    };
    var rebuild_catalog = FakeCatalog{ .statuses = rebuild_required[0..] };
    try std.testing.expectError(error.DocIdentityNamespaceMismatch, table_reads.testing.validateDocIdentityReadyForMultiGroupRead(alloc, rebuild_catalog.iface(), "docs", 2));
}

test "api public table query rejects only top-level internal fields" {
    const alloc = std.testing.allocator;

    try std.testing.expect(try public_table_http.testing.hasInternalShardQueryFields(alloc,
        \\{"query":{"match_all":{}},"_identity_read_generation":1}
    ));
    try std.testing.expect(try public_table_http.testing.hasInternalShardQueryFields(alloc,
        \\{"query":{"match_all":{}},"allow_doc_identity_reassignment":true}
    ));
    try std.testing.expect(!try public_table_http.testing.hasInternalShardQueryFields(alloc,
        \\{"full_text_search":{"query":"mentions \"_identity_read_generation\" and \"native_doc_id_constraints\""}}
    ));
    try std.testing.expect(try query_contract.testing.bodyHasInternalShardFields(alloc,
        \\{"query":{"match_all":{}},"native_doc_id_constraints":{"include_doc_ids":["doc:a"]}}
    ));
    try std.testing.expect(!try query_contract.testing.bodyHasInternalShardFields(alloc,
        \\{"full_text_search":{"query":"mentions \"native_doc_id_constraints\""}}
    ));
    try std.testing.expect(!try query_contract.testing.bodyHasPublicDocFilterBindings(alloc,
        \\{"full_text_search":{"query":"mentions \"with\""}}
    ));
    try std.testing.expectError(error.InvalidQueryRequest, query_contract.parseQueryRequest(alloc, null, "docs",
        \\{"with":{"visible":{"match_all":{}}},"identity_read_generation":1,"query":{"match_all":{}}}
    ));
    try std.testing.expectError(error.InvalidQueryRequest, query_contract.parseQueryRequest(alloc, null, "docs",
        \\{"with":{"visible":{"match_all":{}}},"allow_doc_identity_reassignment":true,"query":{"match_all":{}}}
    ));
    try std.testing.expectError(error.InvalidQueryRequest, query_contract.parseQueryRequest(alloc, null, "docs",
        \\{"embeddings":{"dense_idx":"AACAPwAAAEAAAEBA"},"indexes":["dense_idx"],"identity_read_generation":1}
    ));
    try std.testing.expectError(error.InvalidQueryRequest, query_contract.parseQueryRequest(alloc, null, "docs",
        \\{"embeddings":{"dense_idx":"AACAPwAAAEAAAEBA"},"indexes":["dense_idx"],"allow_doc_identity_reassignment":true}
    ));
    var hierarchy_query = try query_contract.parseQueryRequest(alloc, null, "docs",
        \\{"full_text_search":{"match":"needle","field":"content"},"hierarchy":{"return_level":"source","include":["unit","chunk"],"max_children_per_parent":2}}
    );
    defer hierarchy_query.deinit(alloc);
    try std.testing.expectEqual(@as(@TypeOf(hierarchy_query.req.return_mode), .parent_with_chunks), hierarchy_query.req.return_mode);
    try std.testing.expectEqual(@as(u32, 2), hierarchy_query.req.max_chunks_per_parent);
    try public_graph_query.rejectInternalDocIdentityFields(alloc,
        \\{"graph_queries":{"g":{"index":"graph","traverse":{"start":{"keys":["doc:a"]},"max_depth":1}}}}
    );
    try std.testing.expectError(error.InvalidQueryRequest, public_graph_query.rejectInternalDocIdentityFields(alloc,
        \\{"graph_queries":{"g":{"index":"graph","traverse":{"start":{"keys":["doc:a"]},"max_depth":1}}},"identity_read_generation":1}
    ));
    try std.testing.expectError(error.InvalidQueryRequest, public_graph_query.rejectInternalDocIdentityFields(alloc,
        \\{"graph_queries":{"g":{"index":"graph","traverse":{"start":{"keys":["doc:a"]},"max_depth":1}}},"allow_doc_identity_reassignment":true}
    ));
    try std.testing.expectError(error.InvalidQueryRequest, public_graph_query.rejectInternalDocIdentityFields(alloc,
        \\{"graph_queries":{"g":{"index":"graph","traverse":{"start":{"keys":["doc:a"]},"max_depth":1}}},"native_doc_id_constraints":{"include_doc_ids":["doc:a"]}}
    ));
}

test "api query contract tensor program envelope preserves dictionary identity" {
    const alloc = std.testing.allocator;
    const algebraic = @import("antfly_source_root").antfly_sources.selected_db.algebraic;
    const dictionary = algebraic.lexical.DictionaryIdentity.analyzedText("docs", "body", "default");
    const input_expr = algebraic.ir.TensorExpr{
        .fragment = .automaton_select,
        .output_dims = &.{.doc},
        .dictionary = dictionary,
    };
    const step = algebraic.ir.TensorProgramStep{
        .expr = .{
            .fragment = .reduce,
            .input_dims = &.{.doc},
            .output_dims = &.{.bucket},
            .law_id = .count,
        },
        .inputs = &.{.{ .input = 0 }},
    };
    const program = algebraic.ir.TensorProgram{
        .inputs = &.{input_expr},
        .steps = &.{step},
        .output = .{ .step = 0 },
        .outputs = &.{ .{ .input = 0 }, .{ .step = 0 } },
    };

    const encoded = try query_contract.encodeAlgebraicTensorProgramEnvelopeAlloc(alloc, program);
    defer alloc.free(encoded);
    var parsed = try query_contract.parseAlgebraicTensorProgramEnvelopeAlloc(alloc, encoded);
    defer parsed.deinit(alloc);
    var view = try parsed.asProgramAlloc(alloc);
    defer view.deinit(alloc);

    const expected_id = try algebraic.ir.tensorProgramIdAlloc(alloc, program);
    defer alloc.free(expected_id);
    try std.testing.expectEqualStrings(expected_id, parsed.program_id);
    try std.testing.expect(view.program.inputs[0].dictionary != null);
    try std.testing.expect(dictionary.eql(view.program.inputs[0].dictionary.?));
    try std.testing.expectEqual(@as(usize, 2), view.program.outputs.len);
    try std.testing.expectEqual(@as(?usize, 0), view.program.outputs[0].input);
    try std.testing.expectEqual(@as(?usize, 0), view.program.outputs[1].step);
}

comptime {
    if (@import("builtin").is_test) _ = @import("sql/testing/text_campaign_test.zig");
}
