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

pub const antfly_sources = @import("source_owner_physical.zig");

comptime {
    // Explicit roots also work with a narrow compiler test filter.
    _ = @import("sql/plan_cache.zig");
    _ = @import("antfly_local_sources").storage_lite_protected_documents;
}

test {
    _ = @import("antfly_local_sources").system_catalog_privileges;
    _ = @import("api/sql/execution/statistics_cache.zig");
    _ = @import("api/sql/execution/persisted_expressions.zig");
    _ = @import("antfly_local_sources").api_sql_maintenance_contract;
    _ = @import("api/sql/execution/group_guard.zig");
    _ = @import("sql/test_root.zig");
    _ = @import("sql/subquery_shape_test.zig");
    _ = @import("sql/tenant_policy_test.zig");
    _ = @import("sql/joined_mutation_test.zig");
    _ = @import("antfly_local_sources").system_catalog_policies;
    _ = @import("antfly_local_sources").storage_db_row_policy_bundle;
    _ = @import("antfly_local_sources").storage_db_table_catalog;
    _ = @import("antfly_local_sources").system_catalog_domain;
    _ = @import("antfly_local_sources").system_catalog_table_partitions;
    _ = @import("antfly_local_sources").schema_table_partitions;
    _ = @import("antfly_local_sources").system_catalog_logical_replication;
    _ = @import("antfly_local_sources").system_catalog_logical_replication_catalog;
    _ = @import("antfly_local_sources").system_catalog_logical_replication_origin;
    _ = @import("antfly_local_sources").system_catalog_logical_replication_publisher;
    _ = @import("antfly_local_sources").system_catalog_logical_replication_capture;
    _ = @import("antfly_local_sources").storage_publication_prepare_sink;
    _ = @import("antfly_local_sources").storage_db_logical_replication_outbox_contract;
    _ = @import("antfly_local_sources").storage_db_logical_replication_outbox;
    _ = @import("antfly_local_sources").storage_db_logical_replication_prepare_frame;
    _ = @import("antfly_local_sources").storage_db_logical_replication_terminal_frame;
    _ = @import("usermgr/mod.zig");
    // Keep SQL schema lowering and native uniqueness/conflict admission in
    // one qualification gate; the build selects the cross-layer contract.
    _ = @import("antfly_local_sources").api_relational_integrity;
    _ = @import("antfly_local_sources").api_relational_integrity_commit;
    // Preparation owns the schema compiler as well as SQL declaration
    // lowering. Discover its explicit cross-layer ownership contracts here.
    _ = @import("antfly_local_sources").schema_mod;
    _ = @import("antfly_local_sources").storage_schema;
    _ = @import("antfly_local_sources").storage_portable_backup;
    _ = @import("antfly_local_sources").schema_relational_expression;
    _ = @import("antfly_local_sources").storage_db_relational_nullability;
    _ = @import("antfly_local_sources").storage_db_relational_nullability_job;
    _ = @import("antfly_local_sources").storage_db_relational_predicate;
    _ = @import("antfly_local_sources").storage_db_relational_predicate_implication;
    _ = @import("antfly_local_sources").storage_db_relational_index_predicate;
}

/// Server fixtures retain this compilation root's source and type identity.
pub const local_test_sources = if (@import("builtin").is_test) @import("local_test_sources.zig") else struct {};

// Focused filters must discover these contracts without executing the unnamed
// reachability test, just as the pgwire test root discovers its codec modules.
comptime {
    _ = @import("antfly_local_sources").system_catalog_domain.scope_retirement;
    _ = @import("system_catalog/native_indexes.zig");
    _ = @import("antfly_local_sources").storage_db_text_analysis_config;
    _ = @import("metadata/column_sequence_handoff.zig");
    _ = @import("metadata/schema_reader_wire.zig");
    _ = @import("sql/trigger_contract_test.zig");
    _ = @import("antfly_local_sources").sql_runtime;
    _ = @import("antfly_local_sources").sql_typed_store;
    _ = @import("antfly_local_sources").sql_catalog.routines.procedures;
}
