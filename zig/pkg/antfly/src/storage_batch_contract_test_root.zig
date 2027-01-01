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

//! Focused collector/publication ownership and bounded embedding contracts. The normal
//! storage shards still own these tests; this root avoids HTTP discovery when
//! qualifying allocation failures or provider batch behavior independently.
pub const antfly_sources = @import("source_owner_physical.zig");
pub const local_test_sources = @import("local_test_sources.zig");
test {
    _ = @import("antfly_local_sources").api_index_metadata;
    _ = @import("antfly_local_sources").api_internal_batch;
    _ = antfly_sources.physical_db;
    _ = @import("antfly_local_sources").storage_db_db;
    _ = @import("antfly_local_sources").storage_db_context_host_wire;
    _ = @import("antfly_local_sources").storage_db_context_host_json;
    _ = @import("antfly_local_sources").storage_db_enrichment_context_sources;
    _ = @import("antfly_local_sources").storage_db_result_collectors;
    _ = @import("antfly_local_sources").storage_db_enrichment_enrichment_runtime;
    _ = @import("antfly_local_sources").storage_db_artifact_chunk_vector_publication;
    _ = @import("antfly_local_sources").storage_db_artifact_completion_progress;
    _ = @import("antfly_local_sources").storage_db_artifact_publication;
    _ = @import("antfly_local_sources").storage_artifact_input_capture;
    _ = @import("antfly_local_sources").storage_db_artifact_producer_input;
    _ = @import("antfly_local_sources").storage_db_privacy_read;
    _ = @import("antfly_local_sources").storage_db_query_search_exec;
    // Keep physical protection contracts reachable without instantiating
    // an entire serving catalog in each test.
    _ = @import("antfly_local_sources").storage_db_source_artifact_file;
    _ = @import("antfly_local_sources").storage_db_online_source;
    _ = @import("antfly_local_sources").storage_rewrite_tail_spool;
    _ = @import("antfly_local_sources").storage_db_catalog_index_manager;
    _ = @import("antfly_local_sources").storage_db_derived_index_generation_manifest;
    _ = @import("antfly_local_sources").storage_leann_store;
    _ = @import("antfly_local_sources").storage_lsm_backend_storage_io;
    _ = @import("antfly_local_sources").storage_lsm_backend_scratch_storage;
    _ = @import("antfly_local_sources").storage_artifact_spool;
    _ = @import("antfly_local_sources").postings_run;
    _ = @import("antfly_local_sources").sparse_sparse;
    _ = @import("antfly_local_sources").storage_persistent;
    _ = @import("antfly_local_sources").storage_posting_segment_store;
    _ = @import("antfly_local_sources").storage_vector_block_store;
    _ = @import("antfly_local_sources").storage_vector_payload_store;
}

// Keep wire validation visible to the focused control filter as well as the
// normal storage shards that own the implementation tests.
test "distributed txn private control wire contracts" {
    _ = @import("antfly_local_sources").api_internal_batch;
}
