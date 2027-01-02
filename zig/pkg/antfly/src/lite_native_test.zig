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
    _ = @import("storage_contention_benchmark.zig");
    _ = @import("pool_pressure_benchmark.zig");
    _ = @import("runtime_status_refresh_benchmark.zig");
    _ = @import("api/lake_index_reader_lease.zig");
    _ = @import("antfly_local_sources").common_backup_files;
    _ = @import("antfly_local_sources").common_secret_record;
    _ = @import("antfly_local_sources").common_directory_key;
    _ = @import("antfly_local_sources").storage_db_native_backup;
    _ = @import("antfly_local_sources").common_lake_cache_key;
    _ = @import("antfly_local_sources").serverless_query_lake_parquet_rowgroup;
    _ = @import("antfly_local_sources").storage_db_derived_index_generation_manifest;
    _ = @import("antfly_local_sources").storage_db_derived_index_repair_state;
    _ = @import("antfly_local_sources").storage_db_db;
    _ = @import("antfly_local_sources").storage_lsm_backend;
    _ = @import("antfly_local_sources").storage_encrypted_backup;
    _ = @import("antfly_local_sources").storage_lite_backup_preflight;
    _ = @import("standalone/backup_inspection.zig");
    _ = @import("standalone/data_sync.zig");
    // lite-native-test also builds the portable WAL suite from this root.
    _ = @import("antfly_local_sources").storage_portable_wal;
    _ = @import("antfly_local_sources").storage_lite_backend;
    _ = @import("antfly_local_sources").storage_lite_conformance_test;
    _ = @import("antfly_local_sources").storage_lite_docstore;
    _ = @import("antfly_local_sources").storage_lite_file_cipher;
    _ = @import("antfly_local_sources").storage_lite_index_storage;
    _ = @import("antfly_local_sources").storage_lite_native;
    _ = @import("antfly_local_sources").storage_lite_protected_documents;
    _ = @import("antfly_local_sources").storage_lite_embedded_catalog;
    _ = @import("metadata/managed_table_file.zig");
    _ = @import("antfly_local_sources").storage_lite_native_catalog_sink;
    _ = @import("antfly_local_sources").storage_posting_segment_store;
    _ = @import("antfly_local_sources").storage_hbc_adapter;
    _ = @import("antfly_local_sources").storage_lite_benchmark;
    _ = @import("antfly_local_sources").storage_lite_snapshot_test;
    _ = @import("antfly_local_sources").storage_lite_secret_store;
    _ = @import("antfly_local_sources").storage_lite_paths;
    _ = @import("antfly_local_sources").storage_lite_restore_staging;
    _ = @import("antfly_local_sources").storage_portable_wal;
    // Force the crash-consistency sweep (not otherwise reachable: it is a
    // pure test file production code never imports) into lite-storage-test's
    // compiled selection, same as write_amplification_bench_test.zig already
    // needed per docs/design/lite-performance/README.md. WS4 needs this
    // target to actually exercise the full-text crash sweep.
    _ = @import("antfly_local_sources").storage_lite_crash_consistency_test;
    _ = @import("antfly_local_sources").storage_lite_crash_sim_io;
    // redo_log.zig (docs/design/lite-performance/lite-single-commit-write-path.md
    // §9.2) is standalone and not yet imported by any production code --
    // build step (b) of §9.9, before the native.zig/docstore.zig
    // integration in step (c). Force it in the same way crash_sim_io.zig
    // already is, so its unit/torn-tail/corruption tests run under
    // lite-storage-test.
    _ = @import("antfly_local_sources").storage_lite_redo_log;
    // Differential oracle (redo log vs legacy commit path): also a pure
    // test file production code never imports, forced in the same way.
    _ = @import("antfly_local_sources").storage_lite_redo_differential_test;
}

/// Implementation source choices for this compilation root.
pub const antfly_sources = @import("source_owner_physical.zig");

/// Server fixtures retain this compilation root's source and type identity.
pub const local_test_sources = if (@import("builtin").is_test) @import("local_test_sources.zig") else struct {};
