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
    _ = @import("parity_case_test.zig");
    _ = @import("window_test.zig");
    _ = @import("subquery_test.zig");
    _ = @import("recursive_test.zig");
    _ = @import("lateral_test.zig");
    _ = @import("merge_test.zig");
    _ = @import("antfly_local_sources").sql_aggregate_binding;
    _ = @import("antfly_local_sources").sql_search_cursor;
    _ = @import("antfly_local_sources").sql_compiler;
    _ = @import("antfly_local_sources").sql_schema_ddl;
    _ = @import("antfly_local_sources").sql_ddl_runtime;
    _ = @import("antfly_local_sources").sql_scalar;
    _ = @import("antfly_local_sources").sql_pgcrypto_value;
    _ = @import("antfly_local_sources").sql_document_patch;
    _ = @import("antfly_local_sources").sql_parameter_frame;
    _ = @import("antfly_local_sources").sql_bound_scalars;
    _ = @import("antfly_local_sources").sql_replay_rows;
    _ = @import("antfly_local_sources").sql_result_cursor;
    _ = @import("antfly_local_sources").sql_array_value;
    _ = @import("antfly_local_sources").sql_numeric_value;
    _ = @import("antfly_local_sources").sql_numeric_binary;
    _ = @import("antfly_local_sources").sql_numeric_key;
    _ = @import("antfly_local_sources").sql_numeric_aggregate;
    _ = @import("antfly_local_sources").sql_array_binary;
    _ = @import("antfly_local_sources").sql_array_storage;
    _ = @import("antfly_local_sources").sql_array_comparison;
    _ = @import("antfly_local_sources").sql_row_value;
    _ = @import("antfly_local_sources").sql_array_wire;
    _ = @import("antfly_local_sources").sql_decision_eval;
    _ = @import("antfly_local_sources").sql_describe;
    _ = @import("antfly_local_sources").sql_runtime;
    _ = @import("antfly_local_sources").sql_relation_runtime;
    _ = @import("insert_test.zig");
    _ = @import("returning_test.zig");
    _ = @import("conflict_test.zig");
    _ = @import("antfly_local_sources").sql_catalog;
    _ = @import("antfly_local_sources").sql_view_definition;
    _ = @import("antfly_local_sources").sql_document_row;
    _ = @import("antfly_local_sources").sql_read_stream;
    _ = @import("antfly_local_sources").sql_operators;
    _ = @import("antfly_local_sources").sql_aggregate_partial;
    _ = @import("antfly_local_sources").sql_aggregate_state;
    _ = @import("antfly_local_sources").sql_aggregate_materialization;
    _ = @import("antfly_local_sources").sql_vector_eval;
    _ = @import("antfly_local_sources").sql_lake_predicate_kernel;
    _ = @import("antfly_local_sources").sql_parallel_scheduler;
    _ = @import("antfly_local_sources").sql_parallel_aggregate;
    _ = @import("antfly_local_sources").sql_partition_join;
    _ = @import("antfly_local_sources").sql_spill_grouped;
    _ = @import("antfly_local_sources").sql_spill;
    _ = @import("antfly_local_sources").sql_execution_batch;
    _ = @import("plan_cache.zig");
    _ = @import("antfly_local_sources").sql_session;
    _ = @import("antfly_local_sources").sql_setting_catalog;
}
