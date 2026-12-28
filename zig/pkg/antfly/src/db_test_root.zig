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

test {
    _ = @import("antfly_local_sources").storage_db_derived_io_threaded_runtime;
    _ = @import("antfly_local_sources").storage_db_snapshot_admission;
    _ = @import("antfly_local_sources").storage_db_relational_integrity_integration_test;
    _ = @import("antfly_local_sources").storage_db_authority_invalidation;
    _ = @import("antfly_local_sources").storage_wal_io_policy;
    _ = @import("antfly_local_sources").storage_db_schema_registry;
    _ = @import("antfly_local_sources").storage_db_row_policy_gate;
    _ = @import("storage/hot_standby/restore_staging_integration_test.zig");
    _ = @import("storage/hot_standby/native_topology_receipt_integration_test.zig");
    _ = @import("storage/hot_standby/online_source_integration_test.zig");
    _ = @import("storage/hot_standby/db_integration_test.zig");
    _ = @import("vopr/index_maintenance.zig");
    _ = @import("antfly_source_root").antfly_sources.physical_db;
    _ = @import("antfly_local_sources").graph_query;
    _ = @import("antfly_local_sources").storage_db_graph_runtime;
    _ = @import("antfly_local_sources").storage_db_online_graph_receiver_test;
    _ = @import("antfly_local_sources").storage_db_primary_effect;
    _ = @import("storage/db_split_vopr.zig");
    _ = @import("antfly_local_sources").storage_db_promotion_runtime;
    _ = @import("antfly_local_sources").storage_db_entity_alias_curation;
    _ = @import("antfly_local_sources").storage_db_resolution_runtime;
    _ = @import("antfly_local_sources").storage_db_relational_index_catalog;
    _ = @import("antfly_local_sources").storage_db_relational_index_gc;
    _ = @import("antfly_local_sources").storage_db_cleanup_job_owner;
}

pub const antfly_sources = struct {
    pub const physical_db = @import("antfly_local_sources").storage_db_db;
    pub const local_write = @import("antfly_local_sources").storage_local_write;
    pub const selected_db = @import("antfly_local_sources").storage_db_mod;
};

/// Server fixtures retain this compilation root's source and type identity.
pub const local_test_sources = if (@import("builtin").is_test) @import("local_test_sources.zig") else struct {};
