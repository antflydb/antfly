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

//! Production API surface shared by runtime entry points.
//!
//! Keep test harnesses and whole-module compile assertions in `mod.zig`; a
//! production runtime importing this facade must not pull `integration_test.zig` or another
//! command runtime into its potential dependency graph.

pub const cluster = @import("cluster.zig");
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
pub const cluster_api_http = @import("cluster_api_http.zig");
pub const retrieval_agent = @import("retrieval_agent.zig");
pub const public_table_http = @import("public_table_http.zig");
pub const public_embedding_query = @import("antfly_local_sources").api_public_embedding_query;
pub const public_graph_query = @import("public_graph_query.zig");
pub const public_search_request = @import("antfly_local_sources").api_public_search_request;
pub const public_query_string = @import("antfly_local_sources").api_public_query_string;
pub const public_text_query = @import("antfly_local_sources").api_public_text_query;
pub const query_builder_agent = @import("query_builder_agent.zig");
pub const distributed_txn = @import("distributed_txn.zig");
pub const transactions = @import("transactions.zig");
pub const table_catalog = @import("table_catalog.zig");
pub const table_router = @import("table_router.zig");
pub const tables = @import("tables.zig");
pub const table_contract = @import("table_contract.zig");
pub const indexes = @import("indexes.zig");
pub const http_routes = @import("http_routes.zig");
pub const provisioned_storage = @import("provisioned_storage.zig");
pub const table_reads = @import("antfly_source_root").antfly_sources.table_reads;
pub const table_writes = @import("antfly_source_root").antfly_sources.table_writes;
pub const distributed_candidate_source = @import("distributed_candidate_source.zig");
pub const context_host = @import("context_host.zig");
pub const distributed_entity_sink = @import("distributed_entity_sink.zig");
pub const join_planning = @import("join_planning.zig");
pub const distributed_join = @import("distributed_join.zig");
pub const distributed_graph = @import("distributed_graph.zig");
pub const artifact_reprocess_jobs = @import("artifact_reprocess_jobs.zig");
pub const repair_jobs = @import("repair_jobs.zig");
pub const restore_jobs = @import("restore_jobs.zig");
pub const internal_group_operations = @import("internal_group_operations.zig");
pub const internal_query_operations = @import("internal_query_operations.zig");
pub const internal_transition_wire = @import("internal_transition_wire.zig");
pub const raft_mutation_forwarding = @import("raft_mutation_forwarding.zig");
pub const internal_batch_forwarding = @import("internal_batch_forwarding.zig");
pub const operation = @import("antfly_local_sources").api_operation;
pub const http_server = @import("antfly_source_root").antfly_sources.http_server;
pub const kernel_bridge = @import("kernel_bridge.zig");
pub const kernel_abi = @import("kernel_abi.zig");
pub const kernel_owner_source = @import("kernel_owner_source.zig");
pub const http_client = @import("http_client.zig");
pub const httpx_handler = @import("httpx_handler.zig");
pub const connections = @import("connections.zig");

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
pub const HostedProvisionedTableWriteSource = table_writes.HostedProvisionedTableWriteSource;
pub const HostedGroupRouter = table_router.HostedGroupRouter;
pub const ApiHttpServer = kernel_bridge.ApiHttpServer;
pub const ProvisionedKernelOwnerSource = kernel_owner_source.ProvisionedKernelOwnerSource;
pub const ApiHttpClient = http_client.ApiHttpClient;
