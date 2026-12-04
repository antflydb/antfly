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

//! Linked-control owner composition for mounted SQL catalog lifecycle.

const sql_primary_key_rewrite_integration_test = @import("api/sql/testing/lifecycle/sql_primary_key_rewrite_integration_test.zig");

// The private online-merge donor port is only installed by the linked-control
// runtime. A physical/monolithic API root cannot exercise this protocol.
pub const antfly_sources = @import("source_owner_control.zig");
pub const consumer_tests_only = true;
pub const linked_owner_fixture = @import("api/linked_owner_test_fixture.zig");
pub const storage_backend_erased = @import("antfly_local_sources").storage_backend_erased;
pub const lsm_backend = @import("antfly_local_sources").storage_lsm_backend;

test {
    _ = @import("api/sql/session/data_locks.zig");
    _ = @import("system_catalog/temporary_source_binding.zig");
    _ = @import("pgwire/notification_test.zig");
    _ = @import("api/sql/testing/lifecycle/sql_security_label_lifecycle_integration_test.zig");
    _ = @import("api/sql/testing/lifecycle/sql_notification_integration_test.zig");
    _ = @import("api/sql/testing/lifecycle/sql_join_read_integration_test.zig");
    _ = @import("api/sql/testing/lifecycle/sql_locking_integration_test.zig");
    _ = @import("api/sql/testing/lifecycle/sql_table_lock_integration_test.zig");
    _ = @import("api/sql/testing/lifecycle/sql_prepared_transaction_integration_test.zig");
    _ = @import("api/sql/testing/lifecycle/sql_sync_control_integration_test.zig");
    _ = @import("api/sql/execution/authorization_runtime.zig");
    _ = @import("api/sql/testing/lifecycle/sql_authorization_lifecycle_integration_test.zig");
    _ = @import("api/sql/catalog/maintenance.zig");
    _ = @import("api/sql/testing/lifecycle/sql_maintenance_lifecycle_integration_test.zig");
    _ = @import("api/sql/execution/statistics_cache.zig");
    _ = @import("api/sql/execution/schema_cache.zig");
    _ = @import("storage/metadata_raft_apply_client.zig").consumer_tests;
    _ = @import("antfly_local_sources").api_relational_integrity_commit;
    _ = @import("api/table_reads.zig").consumer_tests;
    _ = @import("api/table_writes.zig").consumer_tests;
    _ = @import("metadata/column_sequence_handoff.zig");
    _ = @import("api/transactions.zig");
    _ = @import("api/sql/session/connections.zig");
    _ = @import("api/sql/execution/sequence_execution.zig");
    _ = @import("api/sql/execution/sequence_cache.zig");
    _ = sql_primary_key_rewrite_integration_test;
    _ = @import("api/sql/catalog/catalog.zig");
    _ = @import("api/relational_index/status.zig");
    _ = @import("api/sql/testing/catalog_campaign_test.zig");
    _ = @import("api/sql/testing/lifecycle/sql_role_defaults_lifecycle_integration_test.zig");
    _ = @import("api/sql/testing/lifecycle/sql_nullability_lifecycle_integration_test.zig");
    _ = @import("api/sql/testing/lifecycle/sql_schema_validation_lifecycle_integration_test.zig");
    _ = @import("api/sql/testing/lifecycle/sql_schema_lifecycle_integration_test.zig");
    _ = @import("api/sql/testing/lifecycle/sql_policy_lifecycle_integration_test.zig");
    _ = @import("api/sql/testing/lifecycle/sql_index_lifecycle_integration_test.zig");
    _ = @import("api/sql/testing/lifecycle/sql_view_lifecycle_integration_test.zig");
    _ = @import("api/sql/testing/lifecycle/sql_view_document_integration_test.zig");
    _ = @import("api/sql/testing/lifecycle/sql_document_alias_integration_test.zig");
    _ = @import("api/sql/testing/lifecycle/sql_document_generated_integration_test.zig");
    _ = @import("api/sql/testing/lifecycle/sql_temporal_bin_integration_test.zig");
    _ = @import("api/sql/testing/lifecycle/sql_source_mutation_domain_integration_test.zig");
    _ = @import("api/sql/testing/lifecycle/sql_cursor_lifecycle_integration_test.zig");
    _ = @import("api/sql/testing/lifecycle/sql_copy_input_integration_test.zig");
    _ = @import("api/sql/testing/lifecycle/sql_copy_server_integration_test.zig");
    _ = @import("api/sql/testing/lifecycle/sql_scope_retirement_integration_test.zig");
    _ = @import("api/sql/testing/trigger_native_contract_test.zig");
    _ = @import("api/sql/testing/lifecycle/sql_database_retirement_integration_test.zig");
    _ = @import("api/sql/testing/lifecycle/sql_view_guard_integration_test.zig");
    _ = @import("api/sql/testing/lifecycle/sql_cluster_lifecycle_integration_test.zig");
    _ = @import("api/sql/testing/lifecycle/sql_partition_integration_test.zig");
    _ = @import("api/sql/execution/partition_scan.zig");
    _ = @import("api/sql/catalog/partitions.zig");
    _ = @import("api/sql/execution/partition_checks.zig");
    _ = @import("api/sql/testing/lifecycle/sql_graph_match_integration_test.zig");
    _ = @import("api/sql/testing/lifecycle/sql_graph_join_rls_integration_test.zig");
    _ = @import("api/sql/testing/relation_binding_test.zig");
    _ = @import("api/sql/testing/lifecycle/sql_relation_lifetime_integration_test.zig");
    _ = @import("api/sql/testing/ordinary_catalog_test.zig");
    _ = @import("api/sql/testing/preparation_authority_test.zig");
    _ = @import("api/sql/testing/lifecycle/sql_trigger_integration_test.zig");
    _ = @import("api/sql/testing/lifecycle/sql_extension_integration_test.zig");
    _ = @import("api/sql/execution/routine_execution.zig");
    _ = @import("extensions/wasmtime_runtime.zig");
    _ = @import("api/sql/testing/lifecycle/sql_trigger_restore_integration_test.zig");
    _ = @import("api/sql/execution/graph_vote.zig");
    _ = @import("api/sql/execution/graph_execution.zig");
    _ = @import("api/sql/execution/graph_join_execution.zig");
    _ = @import("system_catalog/graph_preparation_service.zig");
    _ = @import("api/sql/testing/lifecycle/sql_graph_schemaless_integration_test.zig");
    _ = @import("api/sql/testing/lifecycle/sql_trigger_raw_integration_test.zig");
    _ = @import("api/backups.zig");
    _ = @import("api/restore_jobs.zig");
    _ = @import("api/restore_staging_driver.zig");
    _ = @import("metadata/restore_staging.zig");
    _ = @import("metadata/service.zig");
    _ = @import("api/restore_routine_mapping.zig");
    _ = @import("api/native_artifact_restore_admission.zig");
    _ = @import("metadata/trigger_restore_claims.zig");
    _ = @import("api/sql/testing/lifecycle/sql_view_domain_integration_test.zig");
    _ = @import("api/sql/testing/lifecycle/sql_routine_lifecycle_integration_test.zig");
    _ = @import("api/sql/testing/lifecycle/sql_procedure_lifecycle_integration_test.zig");
    _ = @import("api/sql/testing/lifecycle/sql_operator_lifecycle_integration_test.zig");
    _ = @import("api/sql/testing/lifecycle/sql_aggregate_lifecycle_integration_test.zig");
    _ = @import("api/sql/testing/lifecycle/sql_cast_lifecycle_integration_test.zig");
    _ = @import("api/sql/testing/lifecycle/sql_enum_catalog_integration_test.zig");
    _ = @import("api/sql/catalog/type_schema.zig");
    _ = @import("pgwire/protocol_test.zig");
    _ = @import("api/sql/testing/lifecycle/sql_collection_integration_test.zig");
    _ = @import("system_catalog/views.zig");
    _ = @import("api/sql/testing/lifecycle/sql_document_mutation_lifecycle_integration_test.zig");
    _ = @import("api/sql/testing/lifecycle/sql_sequence_lifecycle_integration_test.zig");
    _ = @import("api/sql/testing/lifecycle/sql_document_truncate_lifecycle_integration_test.zig");
    _ = @import("api/sql/testing/lifecycle/sql_expression_index_lifecycle_integration_test.zig");
    _ = @import("api/sql/testing/lifecycle/sql_default_lifecycle_integration_test.zig");
    _ = @import("api/sql/testing/lifecycle/sql_table_creation_integration_test.zig");
    _ = @import("metadata/schema_migration_finalization.zig");
    _ = @import("metadata/relation_publication_fence.zig");
    _ = @import("metadata/relation_reconciliation_worker.zig");
    _ = @import("metadata/http_client.zig");
    _ = @import("metadata/runtime.zig");
    _ = @import("api/kernel_abi.zig");
    _ = @import("api/kernel_exports.zig");
    _ = @import("api/table_retirement_coordinator.zig");
    _ = @import("api/scope_retirement_coordinator.zig");
    _ = @import("api/http_client.zig");
    _ = @import("api/httpx_handler.zig");
    _ = @import("api/fk_generation_plan_builder.zig");
    _ = @import("api/table_retirement_preparation.zig");
    _ = @import("api/sql/testing/command_producer_test.zig");
    _ = @import("api/native_sql_lock_read.zig");
    _ = @import("system_catalog/server_call.zig");
    _ = @import("metadata/storage/raft_apply_store.zig");
    _ = @import("data/raft_batch.zig").consumer_tests;
}

/// Server fixtures retain this compilation root's source and type identity.
pub const local_test_sources = if (@import("builtin").is_test) @import("local_test_sources.zig") else struct {};

test {
    _ = @import("api/sql/testing/lifecycle/sql_explain_integration_test.zig");
    _ = @import("api/sql/testing/lifecycle/sql_collation_catalog_integration_test.zig");
    _ = @import("api/sql/testing/lifecycle/sql_replication_catalog_integration_test.zig");
}
