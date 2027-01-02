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
const stable_sort = @import("antfly_local_sources").common_stable_sort;
const record_reader = @import("antfly-json").records;
const index_metadata = @import("antfly_local_sources").api_index_metadata;
const group_ids = @import("antfly_local_sources").common_group_ids;
const metadata_api = @import("../metadata/api.zig");
const metadata_admin = @import("../metadata/admin.zig");
const metadata_table_manager = @import("../metadata/table_manager.zig");
const metadata_transition_state = @import("../metadata/transition_state.zig");
const metadata_topology_protocol = @import("../metadata/topology_protocol.zig");
const raft_reconciler = @import("../raft/reconciler.zig");
const db_mod = @import("antfly_local_sources").storage_db_selected_root.db;
const indexes_openapi = @import("antfly_indexes_openapi");
const indexes_api = @import("indexes.zig");
const metadata_openapi = @import("antfly_metadata_openapi");
const schema_openapi = @import("antfly_schema_openapi");
const schema_mod = @import("antfly_local_sources").schema_mod;
const runtime_schema_mod = @import("antfly_local_sources").storage_schema;
const algebraic_mod = @import("antfly_local_sources").storage_db_algebraic_mod;
const lsm_backend = @import("antfly_local_sources").storage_lsm_backend_mod;
const full_text_indexes = @import("antfly_local_sources").api_full_text_indexes;
const json_helpers = @import("antfly_local_sources").api_json_helpers;
const table_reads = @import("antfly_local_sources").api_table_read_source;
const coverage_policy_mod = @import("antfly_local_sources").api_coverage_policy;
const table_create_contract = @import("antfly_local_sources").api_table_create_contract;

pub const default_full_text_index_name = @import("antfly_local_sources").api_local_tables.default_full_text_index_name;

pub const default_indexes_json = @import("antfly_local_sources").api_local_tables.default_indexes_json;

pub const max_table_name_bytes: usize = 255;
pub const max_table_initial_ranges: u32 = metadata_topology_protocol.max_initial_ranges;
pub const table_initial_ranges_error_message = std.fmt.comptimePrint(
    "num_shards must be between 1 and {d}",
    .{max_table_initial_ranges},
);
pub const max_table_create_body_bytes: usize = metadata_topology_protocol.max_create_definition_bytes;
// Exact serialized size of an empty create envelope. The name and canonical
// definition can each at most double when embedded as JSON strings because
// both have already rejected raw control bytes or been parsed as valid JSON.
const forwarded_table_create_envelope_bytes: usize =
    "{\"protocol_version\":3,\"kind\":\"create_table\",\"table_name\":\"\",\"definition_json\":\"\"}".len;
pub const max_table_create_transport_bytes: usize = forwarded_table_create_envelope_bytes +
    2 * max_table_name_bytes + 2 * max_table_create_body_bytes;

pub fn validateTableCreateBodySize(body_len: usize) !void {
    if (body_len > max_table_create_body_bytes)
        return error.CreateTableRequestTooLarge;
}

test "forwarded create body limit includes the exact worst-case JSON envelope" {
    const worst_case_encoded_bytes = forwarded_table_create_envelope_bytes +
        2 * max_table_name_bytes + 2 * max_table_create_body_bytes;
    try std.testing.expectEqual(max_table_create_transport_bytes, worst_case_encoded_bytes);
}

pub fn validateTableMutationName(table_name: []const u8) !void {
    if (table_name.len == 0 or table_name.len > max_table_name_bytes)
        return error.InvalidTableName;
    for (table_name) |byte| {
        if (std.ascii.isControl(byte)) return error.InvalidTableName;
    }
}

/// Internal restore identities also carry a bounded qualified target until
/// publication. Public names keep their existing 255-byte validation contract.
pub fn validateInternalTableMutationName(table_name: []const u8) !void {
    if (table_name.len <= max_table_name_bytes) return validateTableMutationName(table_name);
    const catalog = @import("antfly_local_sources").system_catalog_domain;
    try catalog.validateStorageName(table_name);
}

test "system catalog maximum restore identity can be dropped internally" {
    const catalog = @import("antfly_local_sources").system_catalog_domain;
    const component: [catalog.max_name_bytes]u8 = @splat('a');
    const name = try catalog.restoreStorageNameAlloc(std.testing.allocator, "table:00000000000000000000000000000000", .{ .database = &component, .namespace = &component, .table = &component });
    defer std.testing.allocator.free(name);
    try validateInternalTableMutationName(name);
    try std.testing.expectError(error.InvalidTableName, validateTableMutationName(name));
}

test "table mutation names preserve the public contract" {
    try validateTableMutationName("vmp_media_item_embedding-v0.2~candidate");
    try validateTableMutationName("sales/archive");
    try validateTableMutationName("sales%2Farchive");
    try validateTableMutationName("sales archive");
    try validateTableMutationName(".hidden");
    try validateTableMutationName("..");
    try std.testing.expectError(error.InvalidTableName, validateTableMutationName(""));

    const too_long: [max_table_name_bytes + 1]u8 = @splat('a');
    try std.testing.expectError(error.InvalidTableName, validateTableMutationName(&too_long));

    for (0..32) |control| {
        const name = [_]u8{ 'a', @intCast(control), 'b' };
        try std.testing.expectError(error.InvalidTableName, validateTableMutationName(&name));
    }
    try std.testing.expectError(error.InvalidTableName, validateTableMutationName("a\x7fb"));
}

test "create table rejects unbounded initial shard fanout" {
    const topology_protocol = @import("../metadata/topology_protocol.zig");
    const body = try std.fmt.allocPrint(
        std.testing.allocator,
        "{{\"num_shards\":{d}}}",
        .{topology_protocol.max_initial_ranges + 1},
    );
    defer std.testing.allocator.free(body);
    try std.testing.expectError(
        error.CreateTableShardCountOutOfRange,
        parseCreateTableRequest(std.testing.allocator, body),
    );

    const invalid_table = metadata_table_manager.TableRecord{
        .table_id = 7,
        .name = "docs",
        .min_ranges = topology_protocol.max_initial_ranges + 1,
    };
    try std.testing.expectError(
        error.CreateTableShardCountOutOfRange,
        deriveInitialRanges(std.testing.allocator, invalid_table),
    );
}

const validateIndexesValue = @import("antfly_local_sources").api_local_tables.validateIndexesValue;

pub fn validateIndexesJson(alloc: std.mem.Allocator, indexes_json: []const u8) !void {
    var parsed = std.json.parseFromSlice(std.json.Value, alloc, indexes_json, .{}) catch return error.InvalidCreateTableRequest;
    defer parsed.deinit();
    try validateIndexesValue(parsed.value, false);
}

/// Validates metadata read from Antfly-owned durable catalogs or backup
/// manifests. Public request paths must use validateIndexesJson instead.
pub const validateStoredIndexesJson = @import("antfly_local_sources").api_local_tables.validateStoredIndexesJson;

fn normalizeRawCreateTableIndexesAlloc(
    alloc: std.mem.Allocator,
    value: std.json.Value,
    comptime preserve_canonical_default: bool,
    external_source: bool,
) ![]u8 {
    if (value != .object) return error.InvalidCreateTableRequest;
    // Trusted, normalized catalogs may explicitly omit search indexes.
    if (preserve_canonical_default and value.object.count() == 0) return alloc.dupe(u8, "{}");

    var out = std.ArrayListUnmanaged(u8).empty;
    defer out.deinit(alloc);
    if (external_source) {
        try out.appendSlice(alloc, "{}");
    } else if (preserve_canonical_default) {
        if (value.object.get(default_full_text_index_name)) |canonical_default| {
            const encoded = try stringifyJsonValue(alloc, canonical_default);
            defer alloc.free(encoded);
            try out.appendSlice(alloc, "{\"");
            try out.appendSlice(alloc, default_full_text_index_name);
            try out.appendSlice(alloc, "\":");
            try out.appendSlice(alloc, encoded);
            try out.append(alloc, '}');
        } else {
            try out.appendSlice(alloc, default_indexes_json);
        }
    } else {
        try out.appendSlice(alloc, default_indexes_json);
    }

    var it = value.object.iterator();
    while (it.next()) |entry| {
        const name = entry.key_ptr.*;
        const config = entry.value_ptr.*;
        const is_catalog_metadata = std.mem.eql(u8, name, "resolvers") or std.mem.eql(u8, name, "enrichments");
        if (!is_catalog_metadata) {
            if (config == .object) {
                if (config.object.get("name")) |inline_name| {
                    if (inline_name != .string or !std.mem.eql(u8, inline_name.string, name))
                        return error.InvalidCreateTableRequest;
                }
            }
            const index_type = if (config == .object) config.object.get("type") else null;
            const is_full_text = index_type == null or
                (index_type.? == .string and std.mem.eql(u8, index_type.?.string, "full_text"));
            if (std.mem.eql(u8, name, "full_text_index_v0")) {
                // Public creates are normalized once by the data API and again
                // by metadata. Accept the canonical entry on that second hop,
                // but never let its reserved name select another index kind.
                if (!is_full_text) return error.InvalidCreateTableRequest;
                if (!external_source) continue;
            } else if (std.mem.startsWith(u8, name, "full_text_index")) return error.InvalidCreateTableRequest;
            // `default` is the released compatibility alias for the canonical
            // system index. Other named full-text indexes are caller-owned and
            // must survive create-table normalization like every other kind.
            if (is_full_text and std.mem.eql(u8, name, "default")) {
                if (config == .object and
                    (config.object.contains("artifact_name") or
                        config.object.contains("sources") or
                        config.object.contains("enrichments")))
                    return error.InvalidCreateTableRequest;
                continue;
            }
        }

        // Replace the closing brace, append the caller-owned entry, then close
        // the object again. This preserves type-specific fields that generated
        // OpenAPI structs may not yet understand.
        out.items.len -= 1;
        if (out.items.len > 1) try out.append(alloc, ',');
        try appendJsonString(alloc, &out, name);
        try out.append(alloc, ':');
        const encoded = try stringifyJsonValue(alloc, config);
        defer alloc.free(encoded);
        try out.appendSlice(alloc, encoded);
        try out.append(alloc, '}');
    }
    return try out.toOwnedSlice(alloc);
}
pub const default_schema_json = @import("antfly_local_sources").api_local_tables.default_schema_json;

pub const effectiveSchemaJson = @import("antfly_local_sources").api_local_tables.effectiveSchemaJson;

pub const ParsedTableSchema = @import("antfly_local_sources").api_local_tables.ParsedTableSchema;

pub const LsmStorageStatus = struct {
    // Table status intentionally exposes a compact operational snapshot. Full
    // low-level WAL and scheduler counters remain available through metrics.
    run_count: u64 = 0,
    run_bytes: u64 = 0,
    l0_run_count: u64 = 0,
    l0_bytes: u64 = 0,
    lower_level_run_count: u64 = 0,
    lower_level_bytes: u64 = 0,
    max_level: u64 = 0,
    compactable_l0_run_count: u64 = 0,
    overlapping_l0_run_count: u64 = 0,
    soft_limit_l0_run_count: u64 = 0,
    hard_limit_l0_run_count: u64 = 0,
    write_stall_l0_run_debt: u64 = 0,
    soft_limit_l0_bytes: u64 = 0,
    hard_limit_l0_bytes: u64 = 0,
    write_stall_l0_byte_debt: u64 = 0,
    level_overflow_run_count: u64 = 0,
    level_overflow_bytes: u64 = 0,
    obsolete_path_count: u64 = 0,
    obsolete_paths_pinned_by_readers: u64 = 0,
    obsolete_paths_pinned_by_versions: u64 = 0,
    obsolete_paths_waiting_for_retry: u64 = 0,
    obsolete_paths_reclaimable: u64 = 0,
    obsolete_delete_failures: u64 = 0,
    obsolete_delete_retries: u64 = 0,
    current_manifest_bytes: u64 = 0,
    mutable_entry_count: u64 = 0,
    mutable_bytes: u64 = 0,
    immutable_memtable_count: u64 = 0,
    immutable_entry_count: u64 = 0,
    immutable_bytes: u64 = 0,
    mutable_snapshot_clone_count: u64 = 0,
    mutable_snapshot_clone_bytes: u64 = 0,
    mutable_snapshot_clone_peak_bytes: u64 = 0,
    read_snapshot_mutable_rotation_count: u64 = 0,
    read_snapshot_mutable_rotation_bytes: u64 = 0,
    wal_retained_bytes: u64 = 0,
    wal_checkpoint_pending: bool = false,
    wal_pressure_blocked: bool = false,
    wal_checkpoint_retry_reason: []const u8 = "none",
    wal_checkpoint_retry_attempts: u64 = 0,
    wal_checkpoint_retry_delay_ns: u64 = 0,
    active_immutable_logical_bytes: u64 = 0,
    unpublished_wal_logical_bytes: u64 = 0,
    unpublished_wal_max_batch_logical_bytes: u64 = 0,
    compaction_backlog_bytes: u64 = 0,
    active_readers: u64 = 0,
    active_readers_bound_read_txn: u64 = 0,
    active_readers_namespace_read_txn: u64 = 0,
    active_readers_probe_txn: u64 = 0,
    active_readers_current_scan: u64 = 0,
    active_readers_write_txn: u64 = 0,
    active_readers_compaction: u64 = 0,
    active_readers_other: u64 = 0,
    obsolete_paths_pinned_by_reader_bound_read_txn: u64 = 0,
    obsolete_paths_pinned_by_reader_namespace_read_txn: u64 = 0,
    obsolete_paths_pinned_by_reader_probe_txn: u64 = 0,
    obsolete_paths_pinned_by_reader_current_scan: u64 = 0,
    obsolete_paths_pinned_by_reader_write_txn: u64 = 0,
    obsolete_paths_pinned_by_reader_compaction: u64 = 0,
    obsolete_paths_pinned_by_reader_other: u64 = 0,
    active_bulk_ingest_batches: u64 = 0,
    manifest_dirty: bool = false,
    obsolete_manifest_dirty: bool = false,
    maintenance_score: u64 = 0,
    maintenance_debt_hint: u64 = 0,
    flush_count: u64 = 0,
    flush_output_run_count: u64 = 0,
    flush_output_bytes: u64 = 0,
    sorted_ingest_run_count: u64 = 0,
    sorted_ingest_bytes: u64 = 0,
    manifest_write_count: u64 = 0,
    manifest_bytes: u64 = 0,
    write_pressure_event_count: u64 = 0,
    write_pressure_compaction_count: u64 = 0,
    write_pressure_compaction_step_count: u64 = 0,
    write_pressure_overload_count: u64 = 0,
    write_pressure_overload_l0_run_debt: u64 = 0,
    immutable_rotation_count: u64 = 0,
    immutable_flush_count: u64 = 0,
    direct_bulk_ingest_attempt_count: u64 = 0,
    direct_bulk_ingest_success_count: u64 = 0,
    direct_bulk_ingest_entry_count: u64 = 0,
    bulk_append_attempt_count: u64 = 0,
    bulk_append_entry_count: u64 = 0,
    bulk_append_direct_success_count: u64 = 0,
    bulk_append_direct_entry_count: u64 = 0,
    bulk_append_fallback_backend_pending_count: u64 = 0,
    bulk_append_fallback_below_threshold_count: u64 = 0,
    bulk_append_fallback_duplicate_key_count: u64 = 0,
    bulk_append_fallback_to_mutable_entry_count: u64 = 0,
    direct_bulk_ingest_direct_entry_count: u64 = 0,
    direct_bulk_ingest_fallback_unsupported_count: u64 = 0,
    direct_bulk_ingest_fallback_backend_mutable_count: u64 = 0,
    direct_bulk_ingest_fallback_below_threshold_count: u64 = 0,
};

pub const TableStorageStatus = struct {
    source_vectors: ?@import("antfly_local_sources").storage_artifact_payload.Stats = null,
    table_name: []const u8,
    empty: bool,
    disk_usage: ?u64 = null,
    lsm: ?LsmStorageStatus = null,
    observed_dynamic_field_capability_sets: []table_reads.ObservedDynamicFieldCapabilitySet = &.{},
};

pub fn freeTableStorageStatuses(alloc: std.mem.Allocator, statuses: []TableStorageStatus) void {
    for (statuses) |*status| {
        for (status.observed_dynamic_field_capability_sets) |*set| set.deinit(alloc);
        if (status.observed_dynamic_field_capability_sets.len > 0) {
            alloc.free(status.observed_dynamic_field_capability_sets);
        }
    }
    if (statuses.len > 0) alloc.free(statuses);
}

fn readerPinCount(counts: [lsm_backend.reader_pin_kind_count]u64, kind: lsm_backend.ReaderPinKind) u64 {
    return counts[@backingInt(kind)];
}

pub fn lsmStorageStatusFromStats(stats: table_reads.LsmStorageStats) LsmStorageStatus {
    const maintenance = stats.maintenance;
    const write = stats.write;
    return .{
        .run_count = maintenance.total_runs,
        .run_bytes = maintenance.total_run_bytes,
        .l0_run_count = maintenance.l0_runs,
        .l0_bytes = maintenance.l0_bytes,
        .lower_level_run_count = maintenance.lower_level_runs,
        .lower_level_bytes = maintenance.lower_level_bytes,
        .max_level = maintenance.max_level,
        .compactable_l0_run_count = maintenance.compactable_l0_runs,
        .overlapping_l0_run_count = maintenance.overlapping_l0_runs,
        .soft_limit_l0_run_count = maintenance.soft_limit_l0_runs,
        .hard_limit_l0_run_count = maintenance.hard_limit_l0_runs,
        .write_stall_l0_run_debt = maintenance.write_stall_l0_run_debt,
        .soft_limit_l0_bytes = maintenance.soft_limit_l0_bytes,
        .hard_limit_l0_bytes = maintenance.hard_limit_l0_bytes,
        .write_stall_l0_byte_debt = maintenance.write_stall_l0_byte_debt,
        .level_overflow_run_count = maintenance.level_overflow_runs,
        .level_overflow_bytes = maintenance.level_overflow_bytes,
        .obsolete_path_count = maintenance.obsolete_paths,
        .obsolete_paths_pinned_by_readers = maintenance.obsolete_paths_pinned_by_readers,
        .obsolete_paths_pinned_by_versions = maintenance.obsolete_paths_pinned_by_versions,
        .obsolete_paths_waiting_for_retry = maintenance.obsolete_paths_waiting_for_retry,
        .obsolete_paths_reclaimable = maintenance.obsolete_paths_reclaimable,
        .obsolete_delete_failures = maintenance.obsolete_delete_failures,
        .obsolete_delete_retries = maintenance.obsolete_delete_retries,
        .current_manifest_bytes = maintenance.current_manifest_bytes,
        .mutable_entry_count = maintenance.mutable_entries,
        .mutable_bytes = maintenance.mutable_bytes,
        .immutable_memtable_count = maintenance.immutable_memtables,
        .immutable_entry_count = maintenance.immutable_entries,
        .immutable_bytes = maintenance.immutable_bytes,
        .mutable_snapshot_clone_count = maintenance.mutable_snapshot_clone_calls,
        .mutable_snapshot_clone_bytes = maintenance.mutable_snapshot_clone_bytes_total,
        .mutable_snapshot_clone_peak_bytes = maintenance.mutable_snapshot_clone_peak_bytes,
        .read_snapshot_mutable_rotation_count = maintenance.read_snapshot_mutable_rotations,
        .read_snapshot_mutable_rotation_bytes = maintenance.read_snapshot_mutable_rotation_bytes_total,
        .wal_retained_bytes = maintenance.wal_retained_bytes,
        .wal_checkpoint_pending = maintenance.wal_checkpoint_pending,
        .wal_pressure_blocked = maintenance.wal_pressure_blocked,
        .wal_checkpoint_retry_reason = @tagName(maintenance.wal_checkpoint_retry_reason),
        .wal_checkpoint_retry_attempts = maintenance.wal_checkpoint_retry_attempts,
        .wal_checkpoint_retry_delay_ns = maintenance.wal_checkpoint_retry_delay_ns,
        .active_immutable_logical_bytes = maintenance.active_immutable_logical_bytes,
        .unpublished_wal_logical_bytes = maintenance.unpublished_wal_logical_bytes,
        .unpublished_wal_max_batch_logical_bytes = maintenance.unpublished_wal_max_batch_logical_bytes,
        .compaction_backlog_bytes = maintenance.compaction_scheduler_remembered_pending_bytes,
        .active_readers = maintenance.active_readers,
        .active_readers_bound_read_txn = readerPinCount(maintenance.active_readers_by_kind, .bound_read_txn),
        .active_readers_namespace_read_txn = readerPinCount(maintenance.active_readers_by_kind, .namespace_read_txn),
        .active_readers_probe_txn = readerPinCount(maintenance.active_readers_by_kind, .probe_txn),
        .active_readers_current_scan = readerPinCount(maintenance.active_readers_by_kind, .current_scan),
        .active_readers_write_txn = readerPinCount(maintenance.active_readers_by_kind, .write_txn),
        .active_readers_compaction = readerPinCount(maintenance.active_readers_by_kind, .compaction),
        .active_readers_other = readerPinCount(maintenance.active_readers_by_kind, .other),
        .obsolete_paths_pinned_by_reader_bound_read_txn = readerPinCount(maintenance.obsolete_paths_pinned_by_reader_kind, .bound_read_txn),
        .obsolete_paths_pinned_by_reader_namespace_read_txn = readerPinCount(maintenance.obsolete_paths_pinned_by_reader_kind, .namespace_read_txn),
        .obsolete_paths_pinned_by_reader_probe_txn = readerPinCount(maintenance.obsolete_paths_pinned_by_reader_kind, .probe_txn),
        .obsolete_paths_pinned_by_reader_current_scan = readerPinCount(maintenance.obsolete_paths_pinned_by_reader_kind, .current_scan),
        .obsolete_paths_pinned_by_reader_write_txn = readerPinCount(maintenance.obsolete_paths_pinned_by_reader_kind, .write_txn),
        .obsolete_paths_pinned_by_reader_compaction = readerPinCount(maintenance.obsolete_paths_pinned_by_reader_kind, .compaction),
        .obsolete_paths_pinned_by_reader_other = readerPinCount(maintenance.obsolete_paths_pinned_by_reader_kind, .other),
        .active_bulk_ingest_batches = maintenance.active_bulk_ingest_batches,
        .manifest_dirty = maintenance.manifest_dirty,
        .obsolete_manifest_dirty = maintenance.obsolete_manifest_dirty,
        .maintenance_score = stats.maintenance_score,
        .maintenance_debt_hint = stats.maintenance_debt_hint,
        .flush_count = write.flushes,
        .flush_output_run_count = write.flush_output_runs,
        .flush_output_bytes = write.flush_output_bytes,
        .sorted_ingest_run_count = write.sorted_ingest_runs,
        .sorted_ingest_bytes = write.sorted_ingest_bytes,
        .manifest_write_count = write.manifest_writes,
        .manifest_bytes = write.manifest_bytes,
        .write_pressure_event_count = write.write_pressure_events,
        .write_pressure_compaction_count = write.write_pressure_compactions,
        .write_pressure_compaction_step_count = write.write_pressure_compaction_steps,
        .write_pressure_overload_count = write.write_pressure_overloads,
        .write_pressure_overload_l0_run_debt = write.write_pressure_overload_l0_run_debt,
        .immutable_rotation_count = write.immutable_rotations,
        .immutable_flush_count = write.immutable_flushes,
        .bulk_append_attempt_count = write.bulk_append_attempts,
        .bulk_append_entry_count = write.bulk_append_entries,
        .bulk_append_direct_success_count = write.bulk_append_direct_successes,
        .bulk_append_direct_entry_count = write.bulk_append_direct_entries,
        .bulk_append_fallback_backend_pending_count = write.bulk_append_fallback_backend_pending,
        .bulk_append_fallback_below_threshold_count = write.bulk_append_fallback_below_threshold,
        .bulk_append_fallback_duplicate_key_count = write.bulk_append_fallback_duplicate_keys,
        .bulk_append_fallback_to_mutable_entry_count = write.bulk_append_fallback_to_mutable_entries,
        .direct_bulk_ingest_attempt_count = write.direct_bulk_ingest_attempts,
        .direct_bulk_ingest_success_count = write.direct_bulk_ingest_successes,
        .direct_bulk_ingest_entry_count = write.direct_bulk_ingest_entries,
        .direct_bulk_ingest_direct_entry_count = write.direct_bulk_ingest_entries_direct,
        .direct_bulk_ingest_fallback_unsupported_count = write.direct_bulk_ingest_fallback_unsupported,
        .direct_bulk_ingest_fallback_backend_mutable_count = write.direct_bulk_ingest_fallback_backend_mutable,
        .direct_bulk_ingest_fallback_below_threshold_count = write.direct_bulk_ingest_fallback_below_threshold,
    };
}

pub fn lsmStorageStatusFromMaintenanceStats(maintenance: lsm_backend.Backend.MaintenanceStats) LsmStorageStatus {
    return lsmStorageStatusFromStats(.{ .maintenance = maintenance, .write = .{} });
}

test "metadata.table lsm status exposes wal retry and publication debt" {
    const status = lsmStorageStatusFromMaintenanceStats(.{
        .wal_checkpoint_pending = true,
        .wal_pressure_blocked = true,
        .wal_checkpoint_retry_reason = .checkpoint_failure,
        .wal_checkpoint_retry_attempts = 4,
        .wal_checkpoint_retry_delay_ns = 500,
        .active_immutable_logical_bytes = 600,
        .unpublished_wal_logical_bytes = 700,
        .unpublished_wal_max_batch_logical_bytes = 350,
    });
    try std.testing.expect(status.wal_checkpoint_pending);
    try std.testing.expect(status.wal_pressure_blocked);
    try std.testing.expectEqualStrings("checkpoint_failure", status.wal_checkpoint_retry_reason);
    try std.testing.expectEqual(@as(u64, 4), status.wal_checkpoint_retry_attempts);
    try std.testing.expectEqual(@as(u64, 500), status.wal_checkpoint_retry_delay_ns);
    try std.testing.expectEqual(@as(u64, 600), status.active_immutable_logical_bytes);
    try std.testing.expectEqual(@as(u64, 700), status.unpublished_wal_logical_bytes);
    try std.testing.expectEqual(@as(u64, 350), status.unpublished_wal_max_batch_logical_bytes);
}

fn generatedLsmStorageStatus(status: LsmStorageStatus) metadata_openapi.LsmStorageStatus {
    return .{
        .run_count = status.run_count,
        .run_bytes = status.run_bytes,
        .l0_run_count = status.l0_run_count,
        .l0_bytes = status.l0_bytes,
        .lower_level_run_count = status.lower_level_run_count,
        .lower_level_bytes = status.lower_level_bytes,
        .max_level = status.max_level,
        .compactable_l0_run_count = status.compactable_l0_run_count,
        .overlapping_l0_run_count = status.overlapping_l0_run_count,
        .soft_limit_l0_run_count = status.soft_limit_l0_run_count,
        .hard_limit_l0_run_count = status.hard_limit_l0_run_count,
        .write_stall_l0_run_debt = status.write_stall_l0_run_debt,
        .soft_limit_l0_bytes = status.soft_limit_l0_bytes,
        .hard_limit_l0_bytes = status.hard_limit_l0_bytes,
        .write_stall_l0_byte_debt = status.write_stall_l0_byte_debt,
        .level_overflow_run_count = status.level_overflow_run_count,
        .level_overflow_bytes = status.level_overflow_bytes,
        .obsolete_path_count = status.obsolete_path_count,
        .obsolete_paths_pinned_by_readers = status.obsolete_paths_pinned_by_readers,
        .obsolete_paths_pinned_by_versions = status.obsolete_paths_pinned_by_versions,
        .obsolete_paths_waiting_for_retry = status.obsolete_paths_waiting_for_retry,
        .obsolete_paths_reclaimable = status.obsolete_paths_reclaimable,
        .obsolete_delete_failures = status.obsolete_delete_failures,
        .obsolete_delete_retries = status.obsolete_delete_retries,
        .current_manifest_bytes = status.current_manifest_bytes,
        .mutable_entry_count = status.mutable_entry_count,
        .mutable_bytes = status.mutable_bytes,
        .immutable_memtable_count = status.immutable_memtable_count,
        .immutable_entry_count = status.immutable_entry_count,
        .immutable_bytes = status.immutable_bytes,
        .mutable_snapshot_clone_count = status.mutable_snapshot_clone_count,
        .mutable_snapshot_clone_bytes = status.mutable_snapshot_clone_bytes,
        .mutable_snapshot_clone_peak_bytes = status.mutable_snapshot_clone_peak_bytes,
        .read_snapshot_mutable_rotation_count = status.read_snapshot_mutable_rotation_count,
        .read_snapshot_mutable_rotation_bytes = status.read_snapshot_mutable_rotation_bytes,
        .wal_retained_bytes = status.wal_retained_bytes,
        .wal_checkpoint_pending = status.wal_checkpoint_pending,
        .wal_pressure_blocked = status.wal_pressure_blocked,
        .wal_checkpoint_retry_reason = status.wal_checkpoint_retry_reason,
        .wal_checkpoint_retry_attempts = status.wal_checkpoint_retry_attempts,
        .wal_checkpoint_retry_delay_ns = status.wal_checkpoint_retry_delay_ns,
        .active_immutable_logical_bytes = status.active_immutable_logical_bytes,
        .unpublished_wal_logical_bytes = status.unpublished_wal_logical_bytes,
        .unpublished_wal_max_batch_logical_bytes = status.unpublished_wal_max_batch_logical_bytes,
        .compaction_backlog_bytes = status.compaction_backlog_bytes,
        .active_readers = status.active_readers,
        .active_readers_bound_read_txn = status.active_readers_bound_read_txn,
        .active_readers_namespace_read_txn = status.active_readers_namespace_read_txn,
        .active_readers_probe_txn = status.active_readers_probe_txn,
        .active_readers_current_scan = status.active_readers_current_scan,
        .active_readers_write_txn = status.active_readers_write_txn,
        .active_readers_compaction = status.active_readers_compaction,
        .active_readers_other = status.active_readers_other,
        .obsolete_paths_pinned_by_reader_bound_read_txn = status.obsolete_paths_pinned_by_reader_bound_read_txn,
        .obsolete_paths_pinned_by_reader_namespace_read_txn = status.obsolete_paths_pinned_by_reader_namespace_read_txn,
        .obsolete_paths_pinned_by_reader_probe_txn = status.obsolete_paths_pinned_by_reader_probe_txn,
        .obsolete_paths_pinned_by_reader_current_scan = status.obsolete_paths_pinned_by_reader_current_scan,
        .obsolete_paths_pinned_by_reader_write_txn = status.obsolete_paths_pinned_by_reader_write_txn,
        .obsolete_paths_pinned_by_reader_compaction = status.obsolete_paths_pinned_by_reader_compaction,
        .obsolete_paths_pinned_by_reader_other = status.obsolete_paths_pinned_by_reader_other,
        .active_bulk_ingest_batches = status.active_bulk_ingest_batches,
        .manifest_dirty = status.manifest_dirty,
        .obsolete_manifest_dirty = status.obsolete_manifest_dirty,
        .maintenance_score = status.maintenance_score,
        .maintenance_debt_hint = status.maintenance_debt_hint,
        .flush_count = status.flush_count,
        .flush_output_run_count = status.flush_output_run_count,
        .flush_output_bytes = status.flush_output_bytes,
        .sorted_ingest_run_count = status.sorted_ingest_run_count,
        .sorted_ingest_bytes = status.sorted_ingest_bytes,
        .manifest_write_count = status.manifest_write_count,
        .manifest_bytes = status.manifest_bytes,
        .write_pressure_event_count = status.write_pressure_event_count,
        .write_pressure_compaction_count = status.write_pressure_compaction_count,
        .write_pressure_compaction_step_count = status.write_pressure_compaction_step_count,
        .write_pressure_overload_count = status.write_pressure_overload_count,
        .write_pressure_overload_l0_run_debt = status.write_pressure_overload_l0_run_debt,
        .immutable_rotation_count = status.immutable_rotation_count,
        .immutable_flush_count = status.immutable_flush_count,
        .bulk_append_attempt_count = status.bulk_append_attempt_count,
        .bulk_append_entry_count = status.bulk_append_entry_count,
        .bulk_append_direct_success_count = status.bulk_append_direct_success_count,
        .bulk_append_direct_entry_count = status.bulk_append_direct_entry_count,
        .bulk_append_fallback_backend_pending_count = status.bulk_append_fallback_backend_pending_count,
        .bulk_append_fallback_below_threshold_count = status.bulk_append_fallback_below_threshold_count,
        .bulk_append_fallback_duplicate_key_count = status.bulk_append_fallback_duplicate_key_count,
        .bulk_append_fallback_to_mutable_entry_count = status.bulk_append_fallback_to_mutable_entry_count,
        .direct_bulk_ingest_attempt_count = status.direct_bulk_ingest_attempt_count,
        .direct_bulk_ingest_success_count = status.direct_bulk_ingest_success_count,
        .direct_bulk_ingest_entry_count = status.direct_bulk_ingest_entry_count,
        .direct_bulk_ingest_direct_entry_count = status.direct_bulk_ingest_direct_entry_count,
        .direct_bulk_ingest_fallback_unsupported_count = status.direct_bulk_ingest_fallback_unsupported_count,
        .direct_bulk_ingest_fallback_backend_mutable_count = status.direct_bulk_ingest_fallback_backend_mutable_count,
        .direct_bulk_ingest_fallback_below_threshold_count = status.direct_bulk_ingest_fallback_below_threshold_count,
    };
}

const RuntimeSchemaDebugBinding = struct {
    index_name: []const u8,
    status: []const u8,
    schema_version: ?u32 = null,
    schema_slot: ?[]const u8 = null,
    runtime_schema: ?std.json.Value = null,
    observed_dynamic_field_capabilities: ?std.json.Value = null,
};

const RuntimeSchemaDebugSchemaEntry = struct {
    slot: []const u8,
    status: []const u8,
    @"error": ?[]const u8 = null,
    schema_version: ?u32 = null,
    runtime_schema: ?std.json.Value = null,
};

const AlgebraicCapabilityDebugEntry = struct {
    slot: []const u8,
    status: []const u8,
    @"error": ?[]const u8 = null,
    schema_version: ?u32 = null,
    capability_fingerprint: ?[]const u8 = null,
    lifecycle_status: ?[]const u8 = null,
    change_added_fields: ?u32 = null,
    change_removed_fields: ?u32 = null,
    change_changed_type_fields: ?u32 = null,
    compatible_additive: ?bool = null,
    requires_rebuild: ?bool = null,
    group_field_count: u32 = 0,
    measure_field_count: u32 = 0,
    time_field_count: u32 = 0,
    skipped_dynamic_fields: u32 = 0,
    skipped_complex_fields: u32 = 0,
    skipped_unbounded_fields: u32 = 0,
    config: ?std.json.Value = null,
};

const TableRuntimeSchemaDebug = struct {
    runtime_schemas: []const RuntimeSchemaDebugSchemaEntry,
    full_text_index_bindings: []const RuntimeSchemaDebugBinding,
    algebraic_capabilities: []const AlgebraicCapabilityDebugEntry,
};

const IndexRuntimeSchemaDebug = struct {
    binding: RuntimeSchemaDebugBinding,
};

pub const TableStatusWithRuntimeSchemaDebug = struct {
    name: []const u8,
    description: ?[]const u8 = null,
    indexes: std.json.ArrayHashMap(indexes_openapi.CreatedIndex),
    shards: std.json.ArrayHashMap(metadata_openapi.ShardConfig),
    schema: ?schema_openapi.TableSchema = null,
    migration: ?metadata_openapi.TableMigration = null,
    replication_sources: ?[]const metadata_openapi.ReplicationSource = null,
    field_capabilities: ?[]const metadata_openapi.FieldCapability = null,
    storage_status: metadata_openapi.StorageStatus,
    debug: TableRuntimeSchemaDebug,
};

pub fn encodeTableList(
    alloc: std.mem.Allocator,
    snapshot: *const metadata_api.AdminSnapshot,
    prefix: ?[]const u8,
) ![]u8 {
    return try encodeTableListWithStorageStatuses(alloc, snapshot, prefix, null);
}

pub fn encodeTableListWithStorageStatuses(
    alloc: std.mem.Allocator,
    snapshot: *const metadata_api.AdminSnapshot,
    prefix: ?[]const u8,
    storage_statuses: ?[]const TableStorageStatus,
) ![]u8 {
    var arena_impl = std.heap.ArenaAllocator.init(alloc);
    defer arena_impl.deinit();
    const listed = try buildTableListWithStorageStatuses(arena_impl.allocator(), snapshot, prefix, storage_statuses);
    const encoded = try std.json.Stringify.valueAlloc(alloc, listed, .{ .emit_null_optional_fields = false });
    defer alloc.free(encoded);
    return try projectInlineEnrichmentConfigsInTableStatusJson(alloc, encoded);
}

pub fn encodeSingleTableStatus(
    alloc: std.mem.Allocator,
    snapshot: *const metadata_api.AdminSnapshot,
    table_name: []const u8,
) !?[]u8 {
    return try encodeSingleTableStatusWithStorageStatuses(alloc, snapshot, table_name, null);
}

pub fn encodeSingleTableStatusWithStorageStatuses(
    alloc: std.mem.Allocator,
    snapshot: *const metadata_api.AdminSnapshot,
    table_name: []const u8,
    storage_statuses: ?[]const TableStorageStatus,
) !?[]u8 {
    var arena_impl = std.heap.ArenaAllocator.init(alloc);
    defer arena_impl.deinit();
    var status = (try buildSingleTableStatusWithStorageStatuses(arena_impl.allocator(), snapshot, table_name, storage_statuses)) orelse return null;
    const table = findTableByName(snapshot, table_name).?;
    status.artifact_enrichments = try publicArtifactEnrichmentsAlloc(arena_impl.allocator(), table.indexes_json);
    return try std.json.Stringify.valueAlloc(alloc, status, .{ .emit_null_optional_fields = false });
}

pub fn encodeSingleTableStatusWithDefinitions(
    alloc: std.mem.Allocator,
    snapshot: *const metadata_api.AdminSnapshot,
    table_name: []const u8,
    label: []const u8,
    storage_statuses: ?[]const TableStorageStatus,
    definitions: *DefinitionCache.Leases,
) !?[]u8 {
    const table = findTableByName(snapshot, table_name) orelse return null;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    var ranges: std.ArrayListUnmanaged(*const metadata_table_manager.RangeRecord) = .empty;
    for (snapshot.ranges) |*range| if (range.table_id == table.table_id) try ranges.append(a, range);
    var status = try buildTableStatusWithRanges(a, snapshot, table, findTableStorageStatus(storage_statuses, table_name), true, ranges.items, try definitions.get(table));
    status.name = label;
    status.artifact_enrichments = try publicArtifactEnrichmentsAlloc(a, table.indexes_json);
    return try std.json.Stringify.valueAlloc(alloc, status, .{ .emit_null_optional_fields = false });
}

/// Content-addressed immutable definition projections. Runtime coverage and
/// counters are deliberately excluded and merged from each fresh observation.
// Clone only the final wire projection into its owning arena. Generated JSON
// parsers and capability aggregation allocate intermediate trees and indexes;
// retaining those would make cache capacity depend on parser implementation.
const SchemaProjectionCloner = struct {
    // All destinations share one immutable owning arena. The intern index is
    // compiler scratch; repeated schema paths and capability labels retain
    // one owned byte slice across the wire and runtime projections.
    alloc: std.mem.Allocator,
    scratch: std.mem.Allocator,
    strings: std.StringHashMapUnmanaged([]u8) = .empty,

    fn string(self: *@This(), value: []const u8) ![]u8 {
        const slot = try self.strings.getOrPut(self.scratch, value);
        if (slot.found_existing) return slot.value_ptr.*;
        const owned = try self.alloc.dupe(u8, value);
        slot.key_ptr.* = owned;
        slot.value_ptr.* = owned;
        return owned;
    }

    fn json(self: *@This(), value: std.json.Value) anyerror!std.json.Value {
        return switch (value) {
            .string => |text| .{ .string = try self.string(text) },
            .number_string => |text| .{ .number_string = try self.string(text) },
            .array => |array| blk: {
                var out = std.json.Array.init(self.alloc);
                try out.ensureTotalCapacity(array.items.len);
                for (array.items) |item| out.appendAssumeCapacity(try self.json(item));
                break :blk .{ .array = out };
            },
            .object => |object| blk: {
                var out: std.json.ObjectMap = .empty;
                try out.ensureTotalCapacity(self.alloc, object.count());
                var it = object.iterator();
                while (it.next()) |item| out.putAssumeCapacity(try self.string(item.key_ptr.*), try self.json(item.value_ptr.*));
                break :blk .{ .object = out };
            },
            else => value,
        };
    }

    fn clone(self: *@This(), comptime T: type, value: T) anyerror!T {
        const alloc = self.alloc;
        if (T == std.json.Value) return self.json(value);
        const external = @import("antfly_local_sources").serverless_external_source_schema_binding;
        // This binding owns parsed JSON arenas as well as slices. Its explicit
        // clone rebinds interior references; reflecting its allocator would copy
        // execution state and leave pointers into the compiler's scratch arena.
        if (T == external.OwnedExternalTableBinding) return external.cloneAlloc(alloc, value);
        return switch (@typeInfo(T)) {
            .optional => |info| if (value) |item| try self.clone(info.child, item) else null,
            .pointer => |info| blk: {
                if (info.size == .one) {
                    const out = try alloc.create(info.child);
                    out.* = try self.clone(info.child, value.*);
                    break :blk out;
                }
                if (info.size != .slice) @compileError("schema projection must contain owned pointers or slices");
                if (info.child == u8) return self.string(value);
                const out = try alloc.alloc(info.child, value.len);
                for (value, out) |item, *dest| dest.* = try self.clone(info.child, item);
                break :blk out;
            },
            .@"struct" => |info| blk: {
                if (@hasField(T, "map")) {
                    var out: T = .{};
                    try out.map.ensureTotalCapacity(alloc, value.map.count());
                    var it = value.map.iterator();
                    while (it.next()) |item| {
                        out.map.putAssumeCapacity(try self.string(item.key_ptr.*), try self.clone(@TypeOf(item.value_ptr.*), item.value_ptr.*));
                    }
                    break :blk out;
                }
                var out: T = undefined;
                inline for (info.field_names, info.field_types) |reflected_name, field_type| @field(out, reflected_name) = try self.clone(field_type, @field(value, reflected_name));
                break :blk out;
            },
            .@"union" => switch (value) {
                inline else => |item, tag| @unionInit(T, @tagName(tag), try self.clone(@TypeOf(item), item)),
            },
            else => value,
        };
    }
};

/// Content-addressed schemas only: table-specific index incarnations and runtime
/// status are read afresh. Compiler scratch never consumes the retained budget.
pub const DefinitionCache = struct {
    const max_entries = 256;
    const max_bytes = 64 * 1024 * 1024;
    mutex: std.atomic.Mutex = .unlocked,
    entries: [max_entries]?*Entry = @splat(null),
    bytes: usize = 0,
    clock: u64 = 0,
    frequency: [4][1024]u8 = @splat(@splat(0)),
    flights: std.AutoHashMapUnmanaged([32]u8, *Flight) = .empty,
    const Flight = struct {
        done: std.atomic.Value(bool) = .init(false),
        users: usize = 1,
        result: anyerror!*Entry = error.OutOfMemory,
    };

    fn recordAccess(self: *DefinitionCache, key: [32]u8) void {
        self.clock +%= 1;
        if (self.clock % 4096 == 0) for (&self.frequency) |*row| {
            for (row) |*count| count.* >>= 1;
        };
        for (&self.frequency, 0..) |*row, i| {
            const bucket = std.mem.readInt(u16, key[i * 2 ..][0..2], .little) % row.len;
            row[bucket] +|= 1;
        }
    }
    fn estimate(self: *DefinitionCache, key: [32]u8) u64 {
        var count: u8 = 255;
        for (&self.frequency, 0..) |*row, i| count = @min(count, row[std.mem.readInt(u16, key[i * 2 ..][0..2], .little) % row.len]);
        return count;
    }

    const Entry = struct {
        alloc: std.mem.Allocator,
        arena: std.heap.ArenaAllocator,
        refs: std.atomic.Value(usize) = .init(1),
        key: [32]u8,
        touched: u64 = 0,
        schema: ?schema_openapi.TableSchema,
        read_schema: ?schema_openapi.TableSchema,
        declared: ?[]const runtime_schema_mod.FieldCapability,
        runtime_schema: ?runtime_schema_mod.TableSchema,
        capabilities: ?[]const metadata_openapi.FieldCapability,
        fn size(self: *const Entry) usize {
            return @sizeOf(Entry) + self.arena.queryCapacity();
        }
        fn retain(self: *Entry) void {
            _ = self.refs.fetchAdd(1, .monotonic);
        }
        fn release(self: *Entry) void {
            if (self.refs.fetchSub(1, .acq_rel) != 1) return;
            const alloc = self.alloc;
            self.arena.deinit();
            alloc.destroy(self);
        }
        fn create(alloc: std.mem.Allocator, key: [32]u8, table: *const metadata_table_manager.TableRecord) !*Entry {
            const entry = try alloc.create(Entry);
            errdefer alloc.destroy(entry);
            // Managed JSON values retain their allocator. Construct the arena
            // at its final address before creating any interior owner.
            entry.* = .{ .alloc = alloc, .arena = .init(alloc), .key = key, .schema = null, .read_schema = null, .declared = null, .runtime_schema = null, .capabilities = null };
            errdefer entry.arena.deinit();
            const a = entry.arena.allocator();
            var scratch = std.heap.ArenaAllocator.init(alloc);
            defer scratch.deinit();
            const temporary = scratch.allocator();
            var cloner: SchemaProjectionCloner = .{ .alloc = a, .scratch = temporary };
            const schema_json = if (table.read_schema_json.len > 0) table.read_schema_json else effectiveSchemaJson(table.schema_json);
            const runtime: ?runtime_schema_mod.TableSchema = runtime: {
                const parsed = schema_mod.parseValidatedTableSchema(temporary, schema_json) catch |err| {
                    if (err == error.OutOfMemory) return err;
                    break :runtime null;
                };
                const derived = schema_mod.deriveRuntimeTableSchema(temporary, parsed) catch |err| {
                    if (err == error.OutOfMemory) return err;
                    break :runtime null;
                };
                // Keep the same immutable routing model as executable queries.
                // Durable round-trip owns every string inside the bounded cache.
                const encoded = try runtime_schema_mod.serializeSchema(temporary, derived);
                // Decoder validation builds transient indexes. Retain only the
                // finished immutable projection, not its parser/validator arena.
                const decoded = try runtime_schema_mod.deserializeSchema(temporary, encoded);
                break :runtime try cloner.clone(runtime_schema_mod.TableSchema, decoded);
            };
            const declared = if (runtime) |value| try runtime_schema_mod.fieldCapabilitiesAlloc(a, value) else null;
            entry.schema = try cloner.clone(?schema_openapi.TableSchema, try parseOptionalTableSchema(temporary, table.schema_json));
            entry.read_schema = if (table.read_schema_json.len > 0) try cloner.clone(schema_openapi.TableSchema, try parseTableSchema(temporary, table.read_schema_json)) else null;
            entry.declared = declared;
            entry.runtime_schema = runtime;
            entry.capabilities = if (declared) |caps| try cloner.clone([]const metadata_openapi.FieldCapability, try generatedFieldCapabilitiesFromSchema(temporary, caps, null, runtime.?)) else null;
            return entry;
        }
    };

    pub fn deinit(self: *DefinitionCache) void {
        for (self.entries) |entry| if (entry) |value| value.release();
        std.debug.assert(self.flights.count() == 0);
        // Flights remove their map storage when the last compiler completes.
        self.* = .{};
    }
    fn acquire(self: *DefinitionCache, alloc: std.mem.Allocator, table: *const metadata_table_manager.TableRecord) !*Entry {
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        for ([_][]const u8{ table.schema_json, table.read_schema_json }) |value| {
            var size: [8]u8 = undefined;
            std.mem.writeInt(u64, &size, value.len, .little);
            hash.update(&size);
            hash.update(value);
        }
        const key = hash.finalResult();
        const sync = @import("antfly_platform").sync;
        sync.lockYielding(&self.mutex);
        self.recordAccess(key);
        for (self.entries) |slot| if (slot) |entry| {
            if (std.mem.eql(u8, &entry.key, &key)) {
                entry.touched = self.clock;
                entry.retain();
                self.mutex.unlock();
                return entry;
            }
        };
        const found = self.flights.get(key);
        const flight = found orelse alloc.create(Flight) catch |err| {
            self.mutex.unlock();
            return err;
        };
        if (found != null) {
            flight.users += 1;
        } else {
            flight.* = .{};
            self.flights.put(alloc, key, flight) catch |err| {
                alloc.destroy(flight);
                self.mutex.unlock();
                return err;
            };
        }
        self.mutex.unlock();
        if (found == null) {
            flight.result = Entry.create(alloc, key, table);
            if (flight.result) |prepared| self.admit(prepared) else |_| {}
            flight.done.store(true, .release);
        } else {
            while (!flight.done.load(.acquire)) @import("antfly_platform").time.yieldBriefly();
        }
        const result = flight.result;
        if (result) |entry| entry.retain() else |_| {}
        sync.lockYielding(&self.mutex);
        flight.users -= 1;
        const last = flight.users == 0;
        if (last) {
            _ = self.flights.remove(key);
            if (self.flights.count() == 0) {
                self.flights.deinit(alloc);
                self.flights = .empty;
            }
        }
        self.mutex.unlock();
        if (last) {
            if (result) |entry| entry.release() else |_| {}
            alloc.destroy(flight);
        }
        return result;
    }

    fn admit(self: *DefinitionCache, prepared: *Entry) void {
        if (prepared.size() > max_bytes) return;
        var retired: [max_entries]*Entry = undefined;
        var retired_count: usize = 0;
        defer for (retired[0..retired_count]) |entry| entry.release();
        @import("antfly_platform").sync.lockYielding(&self.mutex);
        defer self.mutex.unlock();
        var candidates = self.entries;
        var remaining_bytes = self.bytes;
        while (true) {
            var vacant: ?usize = null;
            var victim: ?usize = null;
            for (candidates, 0..) |slot, i| {
                if (slot) |entry| {
                    if (victim == null) {
                        victim = i;
                    } else {
                        const previous = candidates[victim.?].?;
                        const left = self.estimate(entry.key) * previous.size();
                        const right = self.estimate(previous.key) * entry.size();
                        if (left < right or (left == right and entry.touched < previous.touched)) victim = i;
                    }
                } else vacant = i;
            }
            if (vacant != null and remaining_bytes + prepared.size() <= max_bytes) {
                for (self.entries, candidates) |before, after| if (before != null and after == null) {
                    retired[retired_count] = before.?;
                    retired_count += 1;
                };
                prepared.touched = self.clock;
                candidates[vacant.?] = prepared;
                self.entries = candidates;
                self.bytes = remaining_bytes + prepared.size();
                prepared.retain();
                return;
            }
            const entry = candidates[victim.?].?;
            // Equal-frequency scan entries cannot evict residents. Weight by
            // retained bytes so one large schema must justify all its victims.
            if (self.estimate(prepared.key) * entry.size() <= self.estimate(entry.key) * prepared.size()) return;
            candidates[victim.?] = null;
            remaining_bytes -= entry.size();
        }
    }
    pub const Leases = struct {
        cache: *DefinitionCache,
        alloc: std.mem.Allocator,
        entries: std.ArrayListUnmanaged(*Entry) = .empty,
        pub fn deinit(self: *Leases) void {
            for (self.entries.items) |entry| entry.release();
            self.entries.deinit(self.alloc);
        }
        fn get(self: *Leases, table: *const metadata_table_manager.TableRecord) !*const Entry {
            const entry = try self.cache.acquire(self.alloc, table);
            errdefer entry.release();
            try self.entries.append(self.alloc, entry);
            return entry;
        }
    };
};

pub fn buildTableListWithStorageStatuses(
    alloc: std.mem.Allocator,
    snapshot: *const metadata_api.AdminSnapshot,
    prefix: ?[]const u8,
    storage_statuses: ?[]const TableStorageStatus,
) ![]metadata_openapi.TableStatus {
    return buildTableListWithDefinitions(alloc, snapshot, prefix, storage_statuses, null);
}

pub fn buildTableListWithDefinitions(
    alloc: std.mem.Allocator,
    snapshot: *const metadata_api.AdminSnapshot,
    prefix: ?[]const u8,
    storage_statuses: ?[]const TableStorageStatus,
    definitions: ?*DefinitionCache.Leases,
) ![]metadata_openapi.TableStatus {
    var ranges_by_table: std.AutoHashMapUnmanaged(u64, std.ArrayListUnmanaged(*const metadata_table_manager.RangeRecord)) = .empty;
    defer {
        var values = ranges_by_table.valueIterator();
        while (values.next()) |value| value.deinit(alloc);
        ranges_by_table.deinit(alloc);
    }
    for (snapshot.ranges) |*range| {
        const entry = try ranges_by_table.getOrPut(alloc, range.table_id);
        if (!entry.found_existing) entry.value_ptr.* = .empty;
        try entry.value_ptr.append(alloc, range);
    }
    var statuses: std.StringHashMapUnmanaged(TableStorageStatus) = .empty;
    defer statuses.deinit(alloc);
    if (storage_statuses) |items| for (items) |item| try statuses.put(alloc, item.table_name, item);
    var count: usize = 0;
    for (snapshot.tables) |*table| {
        if (prefix) |pfx| {
            if (!std.mem.startsWith(u8, table.name, pfx)) continue;
        }
        count += 1;
    }

    const listed = try alloc.alloc(metadata_openapi.TableStatus, count);
    var index: usize = 0;
    for (snapshot.tables) |*table| {
        if (prefix) |pfx| {
            if (!std.mem.startsWith(u8, table.name, pfx)) continue;
        }
        listed[index] = try buildTableStatusWithRanges(alloc, snapshot, table, statuses.get(table.name), false, if (ranges_by_table.get(table.table_id)) |value| value.items else &.{}, if (definitions) |cache| try cache.get(table) else null);
        index += 1;
    }
    return listed;
}

pub fn buildSingleTableStatusWithStorageStatuses(
    alloc: std.mem.Allocator,
    snapshot: *const metadata_api.AdminSnapshot,
    table_name: []const u8,
    storage_statuses: ?[]const TableStorageStatus,
) !?metadata_openapi.TableStatus {
    const table = findTableByName(snapshot, table_name) orelse return null;
    return try buildTableStatus(alloc, snapshot, table, findTableStorageStatus(storage_statuses, table.name), true);
}

pub fn encodeSingleTableStatusWithRuntimeSchemaDebug(
    alloc: std.mem.Allocator,
    snapshot: *const metadata_api.AdminSnapshot,
    table_name: []const u8,
    storage_statuses: ?[]const TableStorageStatus,
) !?[]u8 {
    var arena_impl = std.heap.ArenaAllocator.init(alloc);
    defer arena_impl.deinit();
    const response = (try buildSingleTableStatusWithRuntimeSchemaDebug(arena_impl.allocator(), snapshot, table_name, storage_statuses)) orelse return null;
    return try std.json.Stringify.valueAlloc(alloc, response, .{ .emit_null_optional_fields = false });
}

pub fn buildSingleTableStatusWithRuntimeSchemaDebug(
    alloc: std.mem.Allocator,
    snapshot: *const metadata_api.AdminSnapshot,
    table_name: []const u8,
    storage_statuses: ?[]const TableStorageStatus,
) !?TableStatusWithRuntimeSchemaDebug {
    const table = findTableByName(snapshot, table_name) orelse return null;
    const base = (try buildSingleTableStatusWithStorageStatuses(alloc, snapshot, table_name, storage_statuses)) orelse return null;
    const debug = try buildTableRuntimeSchemaDebug(alloc, table, findTableStorageStatus(storage_statuses, table.name));
    return .{
        .name = base.name,
        .description = base.description,
        .indexes = base.indexes,
        .shards = base.shards,
        .schema = base.schema,
        .migration = base.migration,
        .replication_sources = base.replication_sources,
        .field_capabilities = base.field_capabilities,
        .storage_status = base.storage_status,
        .debug = debug,
    };
}

pub fn encodeSingleTableIndexWithRuntimeSchemaDebug(
    alloc: std.mem.Allocator,
    snapshot: *const metadata_api.AdminSnapshot,
    table_name: []const u8,
    index_name: []const u8,
) !?[]u8 {
    var arena_impl = std.heap.ArenaAllocator.init(alloc);
    defer arena_impl.deinit();
    const value = (try buildSingleTableIndexWithRuntimeSchemaDebugValue(arena_impl.allocator(), snapshot, table_name, index_name)) orelse return null;
    return try std.json.Stringify.valueAlloc(alloc, value, .{ .emit_null_optional_fields = false });
}

pub fn buildSingleTableIndexWithRuntimeSchemaDebugValue(
    alloc: std.mem.Allocator,
    snapshot: *const metadata_api.AdminSnapshot,
    table_name: []const u8,
    index_name: []const u8,
) !?std.json.Value {
    const table = findTableByName(snapshot, table_name) orelse return null;
    var value = (try buildSingleTableIndexValue(alloc, table, index_name)) orelse return null;
    errdefer deinitJsonValue(alloc, &value);
    if (value != .object) return error.InvalidTableIndexMetadata;
    try value.object.put(alloc, try alloc.dupe(u8, "debug"), try buildTableIndexRuntimeSchemaDebugValue(alloc, table, index_name));
    return value;
}

pub const CreateTableRequest = @import("antfly_local_sources").api_local_tables.CreateTableRequest;

pub fn parseCreateTableRequest(alloc: std.mem.Allocator, body: []const u8) !CreateTableRequest {
    return parseCreateTableRequestWithOptions(alloc, body, false);
}

pub const external_table_replication_sources_error_message = "external tables with local storage do not accept replication sources";

pub fn validateObjectCreateDefinition(alloc: std.mem.Allocator, req: CreateTableRequest) !void {
    const storage = req.storage orelse @import("antfly_local_sources").common_table_storage.Settings{};
    const has_replication_sources = if (req.replication_sources_json) |sources| !std.mem.eql(u8, sources, "[]") else false;
    if (storage.engine != .object) {
        if (has_replication_sources and req.schema_json != null) {
            const bindings = @import("antfly_local_sources").serverless_external_source_schema_binding;
            if (try bindings.externalBindingFromSchemaJsonAlloc(alloc, req.schema_json.?)) |external| {
                var binding = external;
                binding.deinit(alloc);
                return error.ExternalTableReplicationSourcesUnsupported;
            }
        }
        return;
    }
    try storage.validateCreate(req.num_shards, has_replication_sources);
    const validated = try @import("antfly_local_sources").schema_table_schema_impl.parseCreateSchemaRequest(alloc, effectiveSchemaJson(req.schema_json));
    defer alloc.free(validated);
    var schema = try std.json.parseFromSlice(std.json.Value, alloc, validated, .{});
    defer schema.deinit();
    // Creation may contain an external schema-inference draft. Its source was
    // validated above; native ingress binds the columns before publication.
    // External relational sidecars retain native catalog-fenced publication.
    if (schema.value.object.get("base_source")) |source| {
        if (source == .object) if (source.object.get("kind")) |kind| {
            if (kind == .string and std.mem.eql(u8, kind.string, "external")) return;
        };
    }
    try @import("../serverless/catalog/storage_capabilities.zig").requireDefinition(alloc, req.schema_json orelse "{}", "{}", req.indexes_json orelse "{}");
}

pub fn parseStoredCreateTableRequest(alloc: std.mem.Allocator, body: []const u8) !CreateTableRequest {
    return parseCreateTableRequestWithOptions(alloc, body, true);
}

test "SQL relation lifetime private create preserves full width identities and rejects public injection" {
    const descriptor: @import("antfly_local_sources").common_topology_records.RelationPersistence.Descriptor = .{
        .kind = .unlogged,
        .owner_node_id = std.math.maxInt(u64) - 7,
        .owner_store_id = std.math.maxInt(u64) - 9,
        .generation_instance = @splat(5),
        .data_generation = std.math.maxInt(u64) - 11,
    };
    const Fixture = struct {
        fn run(a: std.mem.Allocator, expected: @TypeOf(descriptor)) !void {
            const request: CreateTableRequest = .{ .sql_persistence = expected, .indexes_json = @constCast("{}") };
            const body = try encodeStoredCreateTableRequestAlloc(a, request);
            defer a.free(body);
            var restored = try parseStoredCreateTableRequest(a, body);
            defer restored.deinit(a);
            try std.testing.expectEqualDeep(expected, restored.sql_persistence.?);
            const record = deriveTableRecord("lifetime-native", restored);
            try std.testing.expectEqualDeep(expected, record.sql_persistence.?);
            try std.testing.expectEqual(@as(u16, 1), record.desired_replica_count);
            // Manager insertion, rollback and snapshot projections all use
            // this owned clone. Losing the descriptor here routes a native
            // relation through permanent durability before its first write.
            const owned = try metadata_table_manager.cloneTable(a, record);
            defer metadata_table_manager.freeTable(a, owned);
            try std.testing.expectEqualDeep(expected, owned.sql_persistence.?);
            const encoded = try std.json.Stringify.valueAlloc(a, owned, .{});
            defer a.free(encoded);
            var cold = try std.json.parseFromSlice(metadata_table_manager.TableRecord, a, encoded, .{});
            defer cold.deinit();
            try std.testing.expectEqualDeep(expected, cold.value.sql_persistence.?);
            const routing = try metadata_table_manager.cloneRoutingTable(a, record);
            defer metadata_table_manager.freeTable(a, routing);
            try std.testing.expectEqualDeep(expected, routing.sql_persistence.?);
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Fixture.run, .{descriptor});
    const a = std.testing.allocator;
    const request: CreateTableRequest = .{ .sql_persistence = descriptor };
    const body = try encodeStoredCreateTableRequestAlloc(a, request);
    defer a.free(body);
    try std.testing.expectError(error.InvalidCreateTableRequest, parseCreateTableRequest(a, body));
    try std.testing.expectError(error.InvalidCreateTableRequest, @import("table_contract.zig").parseCreateTableRequest(a, body));
    try std.testing.expectError(error.InvalidCreateTableRequest, @import("table_contract.zig").encodeCreateTableRequest(a, request));
    try std.testing.expectError(error.InvalidCreateTableRequest, parseCreateTableRequest(std.testing.allocator, "{\"sql_persistence\":null}"));
    try std.testing.expectError(error.InvalidCreateTableRequest, @import("table_contract.zig").parseCreateTableRequest(std.testing.allocator, "{\"sql_persistence\":null}"));
}

/// Encodes an already-normalized request for the trusted internal metadata
/// hop. The output must round-trip through `parseStoredCreateTableRequest`;
/// the stricter public parser intentionally rejects normalized artifacts such
/// as private index fields and the backend-managed schema version.
pub fn encodeStoredCreateTableRequestAlloc(alloc: std.mem.Allocator, req: CreateTableRequest) ![]u8 {
    var arena_impl = std.heap.ArenaAllocator.init(alloc);
    defer arena_impl.deinit();
    const arena = arena_impl.allocator();
    var root = try std.json.parseFromSliceLeaky(std.json.Value, arena, "{}", .{});
    if (req.sql_persistence) |descriptor| {
        try descriptor.validate();
        const encoded = try std.json.Stringify.valueAlloc(arena, descriptor, .{});
        try root.object.put(arena, "sql_persistence", try std.json.parseFromSliceLeaky(std.json.Value, arena, encoded, .{ .parse_numbers = false }));
    }
    if (req.tablespace_name) |name| try root.object.put(arena, "tablespace_name", .{ .string = name });
    if (req.storage) |storage|
        try root.object.put(arena, "storage", try std.json.parseFromSliceLeaky(std.json.Value, arena, try std.json.Stringify.valueAlloc(arena, storage, .{}), .{}));
    if (req.num_shards) |num_shards| {
        try root.object.put(arena, "num_shards", .{ .integer = @intCast(num_shards) });
    }
    if (req.description) |description| {
        try root.object.put(arena, "description", .{ .string = description });
    }
    if (req.schema_json) |schema_json| {
        try root.object.put(arena, "schema", try std.json.parseFromSliceLeaky(std.json.Value, arena, schema_json, .{ .parse_numbers = false }));
    }
    if (req.indexes_json) |indexes_json| {
        try root.object.put(arena, "indexes", try std.json.parseFromSliceLeaky(std.json.Value, arena, indexes_json, .{}));
    }
    if (req.replication_sources_json) |replication_sources_json| {
        try root.object.put(arena, "replication_sources", try std.json.parseFromSliceLeaky(std.json.Value, arena, replication_sources_json, .{}));
    }
    return try std.json.Stringify.valueAlloc(alloc, root, .{});
}

pub fn validateCreateSchemaVersion(value: std.json.Value, comptime allow_normalized_version_zero: bool) !void {
    if (value != .object) return error.InvalidCreateTableRequest;
    if (!allow_normalized_version_zero and @import("antfly_local_sources").schema_table_schema_impl.hasFlatTtlFields(value)) return error.InvalidCreateTableSchemaRequest;
    const version = value.object.get("version") orelse return;
    switch (version) {
        .null => return,
        .integer => |integer| {
            // The public create contract is intentionally stricter than the
            // trusted metadata hop. Metadata receives the normalized v0 schema
            // produced by the public API, but no caller may choose a generation.
            if (!allow_normalized_version_zero or integer != 0) return error.SchemaVersionManagedByBackend;
        },
        else => return error.InvalidCreateTableRequest,
    }
}

/// Public, internal and forwarded requests all reach an ordinary shard
/// owner. Reject policy declarations before permissive compatibility parsing.
pub fn requireOrdinaryCreateEnvelope(alloc: std.mem.Allocator, root: std.json.ObjectMap) !void {
    const schema = @import("antfly_local_sources").schema_table_schema_impl;
    if (root.get("schema")) |value| if (value == .object and schema.requestsManagedEncryption(value.object))
        return error.InvalidCreateTableSchemaRequest;
    if (schema.requestsManagedEncryption(root)) return error.InvalidCreateTableRequest;
    // Some clients send the object-store API's read or serialized schema
    // aliases. Generic compatibility decoders otherwise discard them.
    inline for (.{ "schema_json", "read_schema", "read_schema_json" }) |name| {
        if (root.get(name)) |value| switch (value) {
            .object => |object| if (schema.requestsManagedEncryption(object)) return error.InvalidCreateTableSchemaRequest,
            .string => |bytes| {
                if (std.json.parseFromSlice(std.json.Value, alloc, bytes, .{ .parse_numbers = false })) |decoded| {
                    defer decoded.deinit();
                    if (decoded.value == .object and schema.requestsManagedEncryption(decoded.value.object)) return error.InvalidCreateTableSchemaRequest;
                } else |err| if (err == error.OutOfMemory) return err;
            },
            else => {},
        };
    }
}

fn parseCreateTableRequestWithOptions(alloc: std.mem.Allocator, body: []const u8, comptime allow_private_index_fields: bool) !CreateTableRequest {
    if (body.len == 0) return .{};
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, body, .{});
    defer parsed.deinit();
    // Keep typed expression operands exact without changing the numeric value
    // representation expected by storage settings and artifact index parsers.
    var exact_schema = try record_reader.parseFromSlice(struct { schema: ?std.json.Value = null, sql_persistence: ?std.json.Value = null }, alloc, body, .{ .ignore_unknown_fields = true, .parse_numbers = false });
    defer exact_schema.deinit();

    const root = switch (parsed.value) {
        .object => |object| object,
        else => return error.InvalidCreateTableRequest,
    };

    try requireOrdinaryCreateEnvelope(alloc, root);
    var req: CreateTableRequest = .{};
    errdefer req.deinit(alloc);

    if (root.get("sql_persistence") != null) {
        if (!allow_private_index_fields) return error.InvalidCreateTableRequest;
        if (exact_schema.value.sql_persistence) |value| {
            req.sql_persistence = record_reader.parseFromValueLeaky(@import("antfly_local_sources").common_topology_records.RelationPersistence.Descriptor, alloc, value, .{}) catch |err| return if (err == error.OutOfMemory) err else error.InvalidCreateTableRequest;
            req.sql_persistence.?.validate() catch return error.InvalidCreateTableRequest;
        } else return error.InvalidCreateTableRequest;
    }

    if (root.get("tablespace_name")) |value| {
        if (value != .null) {
            if (value != .string) return error.InvalidCreateTableRequest;
            try @import("antfly_local_sources").system_catalog_domain.validateName(value.string);
            req.tablespace_name = try alloc.dupe(u8, value.string);
        }
    }
    if (root.get("storage")) |value| req.storage = try @import("antfly_local_sources").common_table_storage.Settings.parse(value);

    if (root.get("num_shards")) |value| {
        if (value != .null) req.num_shards = try parseU32Field(value);
    }
    if (root.get("description")) |value| {
        req.description = switch (value) {
            .null => null,
            .string => |str| try alloc.dupe(u8, str),
            else => return error.InvalidCreateTableRequest,
        };
    }
    const external_source = if (exact_schema.value.schema) |schema| external: {
        if (schema != .object) break :external false;
        const source = schema.object.get("base_source") orelse break :external false;
        if (source != .object) break :external false;
        const kind = source.object.get("kind") orelse break :external false;
        break :external kind == .string and std.mem.eql(u8, kind.string, "external");
    } else false;
    // A native encrypted primary currently serves only base documents.
    // Its public CREATE can omit indexes without admitting a default index
    // the mounted owner cannot maintain.
    const native_primary = !allow_private_index_fields and if (req.storage) |storage| storage.primary_key_policy_id != null else false;
    const implicit_indexes = if (external_source or native_primary) "{}" else default_indexes_json;
    if (root.get("indexes")) |value| {
        if (value != .null) {
            try validateIndexesValue(value, allow_private_index_fields);
            const normalized_indexes_json = try normalizeRawCreateTableIndexesAlloc(
                alloc,
                value,
                allow_private_index_fields,
                external_source,
            );
            defer alloc.free(normalized_indexes_json);
            req.indexes_json = try coverage_policy_mod.withMissingIncarnationsAlloc(alloc, normalized_indexes_json);
        } else req.indexes_json = try coverage_policy_mod.withMissingIncarnationsAlloc(alloc, implicit_indexes);
    } else {
        req.indexes_json = try coverage_policy_mod.withMissingIncarnationsAlloc(alloc, implicit_indexes);
    }
    if (exact_schema.value.schema) |value| {
        if (value != .null) {
            const encoded_schema = try stringifyJsonValue(alloc, value);
            defer alloc.free(encoded_schema);
            const schema_parser = if (allow_private_index_fields)
                @import("antfly_local_sources").schema_table_schema_impl.parseStoredCreateSchemaRequest
            else
                @import("antfly_local_sources").schema_table_schema_impl.parseCreateSchemaRequest;
            const validated_schema = schema_parser(alloc, encoded_schema) catch |err| switch (err) {
                error.InvalidSchemaUpdateRequest => return error.InvalidCreateTableRequest,
                else => return err,
            };
            defer alloc.free(validated_schema);
            try validateCreateSchemaVersion(root.get("schema").?, allow_private_index_fields);
            const normalized_schema = normalizeSchemaVersion(alloc, validated_schema, 0) catch |err| switch (err) {
                error.InvalidSchemaUpdateRequest => return error.InvalidCreateTableRequest,
                else => return err,
            };
            var normalized_schema_owned = true;
            errdefer if (normalized_schema_owned) alloc.free(normalized_schema);
            // Unpublished inference drafts are resolved at public creation
            // ingress before strict metadata/catalog admission.
            var draft = try std.json.parseFromSlice(std.json.Value, alloc, normalized_schema, .{});
            defer draft.deinit();
            const docs = draft.value.object.get("document_schemas");
            const pending = draft.value.object.get("base_source") != null and (docs == null or docs.? == .null or (docs.? == .object and docs.?.object.count() == 0));
            if (!pending) validateRuntimeDerivableSchemaJson(alloc, normalized_schema) catch |err| switch (err) {
                error.InvalidSchemaUpdateRequest => return error.InvalidCreateTableRequest,
                else => return err,
            };
            req.schema_json = normalized_schema;
            normalized_schema_owned = false;
        }
    }
    if (root.get("replication_sources")) |value| {
        if (value != .null) {
            const encoded_replication_sources = try stringifyJsonValue(alloc, value);
            defer alloc.free(encoded_replication_sources);
            req.replication_sources_json = try validateReplicationSourcesJson(alloc, encoded_replication_sources);
        }
    }

    if (req.num_shards) |num_shards| {
        if (num_shards == 0) return error.InvalidCreateTableRequest;
        if (num_shards > max_table_initial_ranges)
            return error.CreateTableShardCountOutOfRange;
    }
    return req;
}

pub const expandSchemaDerivedAlgebraicIndexesAlloc = @import("antfly_local_sources").api_local_tables.expandSchemaDerivedAlgebraicIndexesAlloc;

pub const expandSchemaDerivedAlgebraicIndexAlloc = @import("antfly_local_sources").api_local_tables.expandSchemaDerivedAlgebraicIndexAlloc;

pub fn validatePublicAlgebraicIndexesJson(alloc: std.mem.Allocator, indexes_json: []const u8) !void {
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, indexes_json, .{});
    defer parsed.deinit();
    if (parsed.value != .object) return error.InvalidCreateTableRequest;

    var it = parsed.value.object.iterator();
    while (it.next()) |entry| {
        try validatePublicAlgebraicIndexValue(entry.value_ptr.*);
    }
}

pub fn validatePublicAlgebraicIndexJson(alloc: std.mem.Allocator, index_json: []const u8) !void {
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, index_json, .{});
    defer parsed.deinit();
    try validatePublicAlgebraicIndexValue(parsed.value);
}

const isSchemaDerivedAlgebraicIndex = @import("antfly_local_sources").api_local_tables.isSchemaDerivedAlgebraicIndex;

fn validatePublicAlgebraicIndexValue(value: std.json.Value) !void {
    if (value != .object) return;
    const type_value = value.object.get("type") orelse return;
    if (type_value != .string) return error.InvalidCreateTableRequest;
    if (!std.mem.eql(u8, type_value.string, "algebraic")) return;

    const derive_value = value.object.get("derive_from_schema") orelse return error.InvalidCreateTableRequest;
    if (derive_value != .bool or !derive_value.bool) return error.InvalidCreateTableRequest;

    if (value.object.get("aggregates")) |recipes| try @import("antfly_local_sources").api_local_tables.validatePublicAggregateRecipes(recipes);
    var it = value.object.iterator();
    while (it.next()) |entry| {
        if (isAlgebraicInternalConfigField(entry.key_ptr.*)) return error.InvalidCreateTableRequest;
    }
}

const schemaDerivedAlgebraicIndexValueAlloc = @import("antfly_local_sources").api_local_tables.schemaDerivedAlgebraicIndexValueAlloc;

pub fn regenerateAlgebraicIndexesFromSchemaAlloc(
    alloc: std.mem.Allocator,
    table_name: []const u8,
    indexes_json: []const u8,
    schema_json: []const u8,
) ![]u8 {
    if (indexes_json.len == 0) return try alloc.dupe(u8, indexes_json);
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, indexes_json, .{});
    defer parsed.deinit();
    const root = switch (parsed.value) {
        .object => |object| object,
        else => return try alloc.dupe(u8, indexes_json),
    };

    var arena_impl = std.heap.ArenaAllocator.init(alloc);
    defer arena_impl.deinit();
    const arena = arena_impl.allocator();
    var object = std.json.ObjectMap.empty;
    var changed = false;
    var it = root.iterator();
    while (it.next()) |entry| {
        const value = if (isAlgebraicIndexValue(entry.value_ptr.*)) blk: {
            if (schema_json.len == 0) return error.InvalidSchemaUpdateRequest;
            changed = true;
            break :blk try regenerateAlgebraicIndexValueAlloc(arena, table_name, schema_json, entry.value_ptr.*);
        } else try cloneJsonValueAlloc(arena, entry.value_ptr.*);
        try object.put(arena, try arena.dupe(u8, entry.key_ptr.*), value);
    }
    if (!changed) return try alloc.dupe(u8, indexes_json);
    return try std.json.Stringify.valueAlloc(alloc, std.json.Value{ .object = object }, .{ .emit_null_optional_fields = false });
}

fn isAlgebraicIndexValue(value: std.json.Value) bool {
    if (value != .object) return false;
    const type_value = value.object.get("type") orelse return false;
    return type_value == .string and std.mem.eql(u8, type_value.string, "algebraic");
}

/// Runtime knobs a user may tune on an algebraic index that are NOT derived from
/// the schema and must survive a regeneration.
fn isAlgebraicUserTunableField(field: []const u8) bool {
    const tunable = [_][]const u8{
        "aggregates",
        "adaptive",
        "pathfact_policy",
        "max_result_buckets",
        "max_planner_scan_rows",
        "max_batch_accumulator_entries",
        "max_cardinality_cache_bytes",
        "max_hll_contributions_per_document",
        "max_hll_contribution_bytes_per_document",
        "max_distributed_hll_partial_bytes",
        "max_hll_maintenance_rows_per_tick",
        "max_pending_hll_observation_entries",
        "max_pending_hll_observation_bytes",
        "hll_cardinalities",
        "min_max_candidate_cache_size",
        "enable_temporal_range_pruning",
    };
    for (tunable) |name| {
        if (std.mem.eql(u8, field, name)) return true;
    }
    return false;
}

fn regenerateAlgebraicIndexValueAlloc(
    alloc: std.mem.Allocator,
    table_name: []const u8,
    schema_json: []const u8,
    source: std.json.Value,
) !std.json.Value {
    const config_json = try algebraic_mod.schema_capability.configJsonFromSchemaJsonAlloc(alloc, table_name, schema_json);
    defer alloc.free(config_json);
    var derived = try parseJsonValueAlloc(alloc, config_json);
    if (derived != .object) return error.InvalidSchemaUpdateRequest;
    try derived.object.put(alloc, try alloc.dupe(u8, "type"), .{ .string = try alloc.dupe(u8, "algebraic") });

    // Preserve runtime knobs and catalog identity; schema-derived fields stay authoritative.
    var it = source.object.iterator();
    while (it.next()) |entry| {
        // Incarnation belongs to catalog custody, independently of schema-derived
        // runtime config. Rebuilding capabilities does not recreate the SQL name.
        if (!std.mem.eql(u8, entry.key_ptr.*, "_index_incarnation") and !isAlgebraicUserTunableField(entry.key_ptr.*)) continue;
        try derived.object.put(
            alloc,
            try alloc.dupe(u8, entry.key_ptr.*),
            try cloneJsonValueAlloc(alloc, entry.value_ptr.*),
        );
    }

    if (source.object.get("aggregates")) |recipes| {
        try @import("antfly_local_sources").api_local_tables.validatePublicAggregateRecipes(recipes);
        try derived.object.put(alloc, "materializations", try cloneJsonValueAlloc(alloc, recipes));
    }

    var source_config = try record_reader.parseFromValue(algebraic_mod.index.Config, alloc, source, .{
        .allocate = .alloc_always,
        .ignore_unknown_fields = true,
    });
    defer source_config.deinit();
    var derived_config = try record_reader.parseFromValue(algebraic_mod.index.Config, alloc, derived, .{
        .allocate = .alloc_always,
        .ignore_unknown_fields = true,
    });
    defer derived_config.deinit();
    algebraic_mod.index.validateConfig(derived_config.value) catch return error.InvalidSchemaUpdateRequest;
    const delta = algebraic_mod.index.schemaCapabilityDelta(source_config.value, derived_config.value);

    // Static projection changes can leave existing docfacts encoded under the
    // old type/layout. Keep the whole algebraic planner fail-closed until a
    // generation rebuild proves coverage. Do not erase an existing non-ready
    // lifecycle on an otherwise identical schema refresh.
    const source_status = source_config.value.capability_lifecycle_status;
    if (delta.static_fields_changed or !algebraic_mod.index.capabilityLifecycleStatusReady(source_status)) {
        const status = if (delta.static_fields_changed) "rebuild_required" else source_status;
        try derived.object.put(alloc, try alloc.dupe(u8, "capability_lifecycle_status"), .{
            .string = try alloc.dupe(u8, status),
        });
    }

    // Dynamic rules are gated independently so unchanged static fields remain
    // available while only the dynamic projection is awaiting a rebuild. Use
    // structural rule comparison rather than fingerprint presence; legacy
    // configs without a fingerprint must fail closed too.
    const has_dynamic_rules = blk: {
        const rules = derived.object.get("dynamic_field_rules") orelse break :blk false;
        break :blk rules == .array and rules.array.items.len > 0;
    };
    if (has_dynamic_rules and (delta.dynamic_rules_changed or source_config.value.dynamic_rules_backfill_pending)) {
        try derived.object.put(alloc, try alloc.dupe(u8, "dynamic_rules_backfill_pending"), .{ .bool = true });
    }
    return derived;
}

const isAlgebraicInternalConfigField = @import("antfly_local_sources").api_local_tables.isAlgebraicInternalConfigField;

pub const deriveTableRecord = @import("antfly_local_sources").api_local_tables.deriveTableRecord;

pub fn deriveInitialRange(table: metadata_table_manager.TableRecord) metadata_table_manager.RangeRecord {
    return deriveInitialRangeForGeneration(table, 0);
}

/// Derives the initial data-group identity for one catalog incarnation.
/// Generation zero intentionally preserves the historical identity so an
/// in-place upgrade does not move existing tables. A recreate observes the
/// durable transition-fence generation left by the preceding drop and gets a
/// fresh group path, preventing delayed cleanup from touching the new table.
pub fn deriveInitialRangeForGeneration(
    table: metadata_table_manager.TableRecord,
    transition_generation: u64,
) metadata_table_manager.RangeRecord {
    const group_id = deriveDataGroupIdForGeneration(
        table.name,
        0x47525031,
        transition_generation,
    );
    return .{
        .group_id = group_id,
        .range_id = group_id,
        .table_id = table.table_id,
        .start_key = "",
        .end_key = null,
    };
}

pub fn deriveInitialRanges(
    alloc: std.mem.Allocator,
    table: metadata_table_manager.TableRecord,
) ![]metadata_table_manager.RangeRecord {
    return deriveInitialRangesForGeneration(alloc, table, 0);
}

pub fn deriveInitialRangesForGeneration(
    alloc: std.mem.Allocator,
    table: metadata_table_manager.TableRecord,
    transition_generation: u64,
) ![]metadata_table_manager.RangeRecord {
    if (table.storage.engine == .object) {
        if (table.min_ranges != 0 or table.desired_replica_count != 0) return error.ObjectTablePlacementUnsupported;
        return alloc.alloc(metadata_table_manager.RangeRecord, 0);
    }
    if (table.min_ranges == 0) return error.InvalidCreateTableRequest;
    if (table.min_ranges > max_table_initial_ranges)
        return error.CreateTableShardCountOutOfRange;
    const out = try alloc.alloc(metadata_table_manager.RangeRecord, table.min_ranges);
    var initialized: u32 = 0;
    errdefer {
        for (out[0..initialized]) |range| metadata_table_manager.freeRange(alloc, range);
        alloc.free(out);
    }
    while (initialized < table.min_ranges) : (initialized += 1) {
        out[initialized] = try deriveInitialRangeForShard(alloc, table, transition_generation, initialized);
    }
    return out;
}

/// Find the same byte-ordered shard as the initial range records without
/// materializing the range list. An exact boundary belongs to its successor.
pub fn initialShardForKey(shard_count: u32, key: []const u8) !u32 {
    if (shard_count == 0 or shard_count > max_table_initial_ranges) return error.InvalidCreateTableRequest;
    var low: u32 = 0;
    var high = shard_count;
    var boundary: [4]u8 = undefined;
    while (low + 1 < high) {
        const middle = low + (high - low) / 2;
        if (std.mem.order(u8, key, encodeShardBoundaryKey(&boundary, middle, shard_count)) == .lt) {
            high = middle;
        } else {
            low = middle;
        }
    }
    return low;
}

/// Derive one owned shard directly from the same layout used for full creates.
pub fn deriveInitialRangeForShard(
    alloc: std.mem.Allocator,
    table: metadata_table_manager.TableRecord,
    transition_generation: u64,
    shard: u32,
) !metadata_table_manager.RangeRecord {
    if (table.storage.engine == .object) return error.ObjectTablePlacementUnsupported;
    const group = try deriveInitialRangeGroupIdForGeneration(table.name, shard, table.min_ranges, transition_generation);
    const start = if (shard == 0) try alloc.dupe(u8, "") else try deriveShardBoundaryKey(alloc, shard, table.min_ranges);
    errdefer alloc.free(start);
    const end = if (shard + 1 == table.min_ranges) null else try deriveShardBoundaryKey(alloc, shard + 1, table.min_ranges);
    return .{ .group_id = group, .range_id = group, .table_id = table.table_id, .start_key = start, .end_key = end };
}

/// Returns the physical Raft group for one initial table range incarnation.
/// Restore preserves the backup's logical range/document identity, but must
/// allocate physical groups exactly as a normal create would for the current
/// catalog generation. Reusing an artifact's source group would also reuse
/// the destination node's persisted Raft apply history after delete/recreate.
pub fn deriveInitialRangeGroupIdForGeneration(
    table_name: []const u8,
    shard_index: u32,
    shard_count: u32,
    transition_generation: u64,
) !u64 {
    if (shard_count == 0 or shard_count > max_table_initial_ranges or shard_index >= shard_count)
        return error.InvalidCreateTableRequest;
    return if (shard_count == 1)
        deriveDataGroupIdForGeneration(table_name, 0x47525031, transition_generation)
    else
        deriveShardGroupIdForGeneration(table_name, shard_index, transition_generation);
}

pub fn parseSchemaUpdateRequest(alloc: std.mem.Allocator, body: []const u8) ![]u8 {
    return try schema_mod.parseSchemaUpdateRequest(alloc, body);
}

pub const SchemaMutationMode = enum {
    replace,
    merge_patch,
};

pub const SchemaMutationResult = struct {
    version: u32,
    schema_json: []u8,

    pub fn deinit(self: *@This(), alloc: std.mem.Allocator) void {
        alloc.free(self.schema_json);
        self.* = undefined;
    }
};

/// Applies RFC 7396 to the authoritative schema document. Keeping this in the
/// metadata mutation domain ensures PATCH never merges against an eventually
/// consistent API projection.
pub fn mergeSchemaPatchRequest(
    alloc: std.mem.Allocator,
    current_schema_json: []const u8,
    patch_json: []const u8,
) ![]u8 {
    const merged = try mergeSchemaPatchDocumentAlloc(alloc, current_schema_json, patch_json);
    defer alloc.free(merged);
    return parseSchemaUpdateRequest(alloc, merged);
}

/// Internal admission stage: merge exact JSON tokens before catalog type
/// binding. This result must be fully compiled before any metadata mutation.
pub fn mergeSchemaPatchDocumentAlloc(
    alloc: std.mem.Allocator,
    current_schema_json: []const u8,
    patch_json: []const u8,
) ![]u8 {
    if (patch_json.len == 0) return error.InvalidSchemaUpdateRequest;

    var arena_impl = std.heap.ArenaAllocator.init(alloc);
    defer arena_impl.deinit();
    const arena = arena_impl.allocator();
    var current = std.json.parseFromSliceLeaky(std.json.Value, arena, current_schema_json, .{ .parse_numbers = false }) catch
        return error.InvalidSchemaUpdateRequest;
    const patch = std.json.parseFromSliceLeaky(std.json.Value, arena, patch_json, .{ .parse_numbers = false }) catch
        return error.InvalidSchemaUpdateRequest;
    if (current != .object or patch != .object) return error.InvalidSchemaUpdateRequest;
    const schema_impl = @import("antfly_local_sources").schema_table_schema_impl;
    if (schema_impl.requestsManagedEncryption(current.object) or schema_impl.requestsManagedEncryption(patch.object)) return error.InvalidSchemaUpdateRequest;
    if (schema_impl.hasFlatTtlFields(patch)) return error.InvalidSchemaUpdateRequest;
    try schema_impl.normalizeStoredTtl(arena, &current);
    try schema_mod.table_triggers.rejectPublic(patch);
    _ = current.object.orderedRemove("sql_triggers");
    if (patch.object.get("version")) |version| {
        if (version != .null) return error.SchemaVersionManagedByBackend;
    }

    try applyJsonMergePatch(arena, &current, patch);
    _ = current.object.orderedRemove("version");
    return std.json.Stringify.valueAlloc(alloc, current, .{});
}

fn applyJsonMergePatch(alloc: std.mem.Allocator, target: *std.json.Value, patch: std.json.Value) !void {
    if (patch != .object) {
        target.* = patch;
        return;
    }
    if (target.* != .object) target.* = .{ .object = .empty };

    var it = patch.object.iterator();
    while (it.next()) |entry| {
        if (entry.value_ptr.* == .null) {
            _ = target.object.orderedRemove(entry.key_ptr.*);
            continue;
        }
        if (entry.value_ptr.* == .object) {
            const gop = try target.object.getOrPut(alloc, entry.key_ptr.*);
            if (!gop.found_existing) gop.value_ptr.* = .{ .object = .empty };
            try applyJsonMergePatch(alloc, gop.value_ptr, entry.value_ptr.*);
        } else {
            try target.object.put(alloc, entry.key_ptr.*, entry.value_ptr.*);
        }
    }
}

pub fn applySchemaMutationRecord(
    alloc: std.mem.Allocator,
    table: *const metadata_table_manager.TableRecord,
    mode: SchemaMutationMode,
    body: []const u8,
) !metadata_table_manager.TableRecord {
    try @import("antfly_local_sources").privacy_catalog.ensureUserMutation(alloc, table.indexes_json, "");
    const schema_json = switch (mode) {
        .replace => try parseSchemaUpdateRequest(alloc, body),
        .merge_patch => try mergeSchemaPatchRequest(alloc, table.schema_json, body),
    };
    defer alloc.free(schema_json);
    const preserved = try schema_mod.table_triggers.preserve(alloc, table.schema_json, schema_json);
    defer alloc.free(preserved);
    return try applySchemaUpdateRecord(alloc, table, preserved);
}

/// Only the private SQL attachment intent can change executable references.
/// The native catalog transaction rechecks actual routine IDs and dependencies.
pub fn applySqlSchemaMutationRecord(alloc: std.mem.Allocator, table: *const metadata_table_manager.TableRecord, body: []const u8) !metadata_table_manager.TableRecord {
    const public = try schema_mod.table_triggers.stripUnchanged(alloc, table.schema_json, body);
    defer alloc.free(public);
    return applySchemaMutationRecord(alloc, table, .replace, public);
}

pub fn applyTriggerSchemaMutationRecord(alloc: std.mem.Allocator, table: *const metadata_table_manager.TableRecord, body: []const u8) !metadata_table_manager.TableRecord {
    const parsed = try @import("antfly_local_sources").schema_table_schema_impl.parseStoredCreateSchemaRequest(alloc, body);
    defer alloc.free(parsed);
    return applySchemaUpdateRecord(alloc, table, parsed);
}

pub const parseValidatedTableSchema = @import("antfly_local_sources").api_local_tables.parseValidatedTableSchema;

pub fn validateBatchWritesAgainstTableSchema(
    alloc: std.mem.Allocator,
    schema: ParsedTableSchema,
    writes: []const db_mod.types.BatchWrite,
) !void {
    try schema_mod.validateBatchWritesAgainstTableSchema(alloc, schema, writes);
}

pub const validatePrimaryWriteSchema = @import("antfly_local_sources").api_local_tables.validatePrimaryWriteSchema;
pub const validateWritesAgainstTableSchema = @import("antfly_local_sources").api_local_tables.validateWritesAgainstTableSchema;

pub const deriveRuntimeTableSchema = @import("antfly_local_sources").api_local_tables.deriveRuntimeTableSchema;

pub fn applySchemaUpdateRecord(
    alloc: std.mem.Allocator,
    table: *const metadata_table_manager.TableRecord,
    schema_json: []const u8,
) !metadata_table_manager.TableRecord {
    try @import("antfly_local_sources").privacy_catalog.ensureUserMutation(alloc, table.indexes_json, "");
    return applySchemaRecord(alloc, table, schema_json, .{});
}

/// Recompute an already prepared schema update without minting a second index
/// incarnation. Only trusted validation paths may supply the pinned token;
/// ordinary DDL always mints a fresh one above.
pub fn applySchemaUpdateRecordWithIncarnation(
    alloc: std.mem.Allocator,
    table: *const metadata_table_manager.TableRecord,
    schema_json: []const u8,
    incarnation: u64,
) !metadata_table_manager.TableRecord {
    try @import("antfly_local_sources").privacy_catalog.ensureUserMutation(alloc, table.indexes_json, "");
    if (!@import("antfly_local_sources").storage_coverage_identity.isValid(incarnation)) return error.InvalidIndexConfig;
    return applySchemaRecord(alloc, table, schema_json, .{ .pinned_incarnation = incarnation });
}

pub fn reconstructSchemaUpdateRecord(
    alloc: std.mem.Allocator,
    table: *const metadata_table_manager.TableRecord,
    schema_json: []const u8,
    incarnation: u64,
    format: SchemaRecordFormat,
) !metadata_table_manager.TableRecord {
    return witnessSupportRecord(alloc, table, schema_json, incarnation, format);
}

/// Initial MATCH PARTIAL plans persist the exact parent update. Use the
/// same read-schema encoding when preparing a plan and replaying its log.
/// Only replay supplies an existing index incarnation.
pub fn witnessSupportRecord(
    alloc: std.mem.Allocator,
    table: *const metadata_table_manager.TableRecord,
    schema_json: []const u8,
    incarnation: ?u64,
    format: SchemaRecordFormat,
) !metadata_table_manager.TableRecord {
    try @import("antfly_local_sources").privacy_catalog.ensureUserMutation(alloc, table.indexes_json, "");
    if (incarnation) |token| if (!@import("antfly_local_sources").storage_coverage_identity.isValid(token)) return error.InvalidIndexConfig;
    return applySchemaRecord(alloc, table, schema_json, .{ .pinned_incarnation = incarnation, .witness_format = format });
}

/// Only the fresh-generation rewrite reservation may use this constructor.
/// It does not publish the schema or permit changing existing stored rows.
pub fn prepareSchemaRewriteRecord(alloc: std.mem.Allocator, table: *const metadata_table_manager.TableRecord, schema_json: []const u8) !metadata_table_manager.TableRecord {
    return applySchemaRecord(alloc, table, schema_json, .{ .rewrite = true });
}

/// Construct the immutable candidate for a coordinated FK generation plan.
/// This does not publish the table: metadata's dedicated fenced state machine
/// is the only consumer allowed to commit the returned record.
pub fn prepareForeignKeyPublicationRecord(alloc: std.mem.Allocator, table: *const metadata_table_manager.TableRecord, schema_json: []const u8) !metadata_table_manager.TableRecord {
    return applySchemaRecord(alloc, table, schema_json, .{ .fk_publication = true });
}

/// DROP needs a distinct private source-fence epoch even when no outgoing FK
/// changes. This image is consumed only by the validated deletion protocol;
/// ordinary idempotent ALTERs continue to retain their current epoch.
pub fn prepareSqlDropPublicationRecord(alloc: std.mem.Allocator, table: *const metadata_table_manager.TableRecord, schema_json: []const u8) !metadata_table_manager.TableRecord {
    return applySchemaRecord(alloc, table, schema_json, .{ .fk_publication = true, .force_epoch = true });
}

/// Prepare, but never publish, the exact validation-only NOT NULL successor.
/// Physical rows, index declarations/incarnations and read projections remain
/// unchanged. The metadata owner must authenticate the complete owner cohort,
/// durably decide installation, and collect installed ACKs before publishing.
pub fn prepareNullabilityPublicationRecord(alloc: std.mem.Allocator, table: *const metadata_table_manager.TableRecord, columns: []const []const u8) !metadata_table_manager.TableRecord {
    return prepareSchemaValidationPublicationRecord(alloc, table, .{ .not_null = columns });
}

/// Shared declaration-only successor. Both kinds retain physical row and index
/// identity; historical proof belongs to the coordinated owner installation.
pub fn prepareSchemaValidationPublicationRecord(alloc: std.mem.Allocator, table: *const metadata_table_manager.TableRecord, selection: @import("antfly_local_sources").storage_db_relational_schema_owner_contract.Selection) !metadata_table_manager.TableRecord {
    const contract = @import("antfly_local_sources").storage_db_relational_schema_owner_contract;
    const nullability = @import("antfly_local_sources").schema_column_nullability;
    const columns = selection.names();
    if ((selection != .object_rename and columns.len == 0) or columns.len > contract.max_columns or table.table_id == 0 or
        table.schema_json.len == 0 or table.schema_json.len > contract.max_schema or
        table.storage.engine != .local or table.storage_migration != null or
        table.read_schema_json.len != 0 or table.restore_backup_id.len != 0 or
        table.relational_retirement_json.len != 0) return error.InvalidSchemaValidationJob;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const scratch = arena.allocator();
    const before = try std.json.parseFromSliceLeaky(std.json.Value, scratch, table.schema_json, .{ .parse_numbers = false });
    try selection.validate();
    var foreign: ?@import("antfly_local_sources").schema_foreign_key_validation.Prepared = null;
    defer if (foreign) |*value| value.deinit();
    var candidate: std.json.Value = switch (selection) {
        .object_rename => |renames| block: {
            var changed = before;
            try @import("antfly_local_sources").system_catalog_domain.object_definitions.renameSchemaValue(scratch, &changed, renames);
            break :block changed;
        },
        .not_null => block: {
            const changes = try scratch.alloc(nullability.Change, columns.len);
            for (columns, changes) |name, *change| change.* = .{ .column = name, .nullable = false };
            const prepared = try nullability.prepareBorrowed(&arena, before, changes, .{});
            if (prepared.summary.changed != columns.len or prepared.summary.tightened != columns.len) return error.InvalidSchemaValidationJob;
            break :block prepared.schema;
        },
        .foreign_keys => block: {
            foreign = try @import("antfly_local_sources").schema_foreign_key_validation.prepare(scratch, before, columns);
            if (foreign.?.summary.changed != columns.len) return error.InvalidSchemaValidationJob;
            break :block foreign.?.schema;
        },
    };
    const next_version = std.math.add(u32, try schemaVersion(table.schema_json), 1) catch return error.SchemaVersionExhausted;
    const candidate_alloc = if (foreign) |*value| value.arena.allocator() else scratch;
    try candidate.object.put(candidate_alloc, "version", .{ .integer = next_version });
    const schema_json = try std.json.Stringify.valueAlloc(alloc, candidate, .{});
    var schema_owned = true;
    defer if (schema_owned) alloc.free(schema_json);
    var compiled = try schema_mod.PreparedSchemaDefinition.init(alloc, schema_json);
    defer compiled.deinit(alloc);
    if (compiled.runtime_schema.storage_mode != .relational or compiled.runtime_schema.external_base_source != null)
        return error.InvalidSchemaValidationJob;
    const read_index = try selectActiveFullTextIndexName(alloc, table);
    var read_index_owned = true;
    defer if (read_index_owned) if (read_index) |name| alloc.free(name);
    var updated = try metadata_table_manager.cloneTable(alloc, table.*);
    errdefer metadata_table_manager.freeTable(alloc, updated);
    alloc.free(updated.schema_json);
    updated.schema_json = schema_json;
    schema_owned = false;
    if (updated.full_text_read_index) |name| alloc.free(name);
    updated.full_text_read_index = read_index;
    read_index_owned = false;
    updated.schema_reader_requirements = compiled.readerRequirements();
    return updated;
}

/// Recompute the only index-catalog delta a generation publication may carry.
/// The next full-text index has a freshly allocated private incarnation, so
/// take that one value from the candidate; every other byte must be derived
/// from the old catalog and accepted successor schema by the normal DDL path.
pub fn foreignKeyPublicationIndexesValid(alloc: std.mem.Allocator, table_name: []const u8, before_indexes_json: []const u8, after_indexes_json: []const u8, after_schema_json: []const u8, next_version: u32, read_index: ?[]const u8) !bool {
    if (next_version == 0) return false;
    var candidate = try std.json.parseFromSlice(std.json.Value, alloc, after_indexes_json, .{});
    defer candidate.deinit();
    if (candidate.value != .object) return false;
    const next_name = try std.fmt.allocPrint(alloc, "full_text_index_v{d}", .{next_version});
    defer alloc.free(next_name);
    const incarnation = if (candidate.value.object.get(next_name)) |value|
        coverage_policy_mod.incarnation(value) orelse return false
    else
        null;
    if (incarnation) |next_incarnation| {
        var prior = try std.json.parseFromSlice(std.json.Value, alloc, before_indexes_json, .{});
        defer prior.deinit();
        if (prior.value != .object) return false;
        var entries = prior.value.object.iterator();
        while (entries.next()) |entry| {
            if (coverage_policy_mod.incarnation(entry.value_ptr.*)) |old_incarnation|
                if (old_incarnation == next_incarnation) return false;
        }
    }
    const regenerated = try regenerateAlgebraicIndexesFromSchemaAlloc(alloc, table_name, before_indexes_json, after_schema_json);
    defer alloc.free(regenerated);
    const expected = try upsertVersionedFullTextIndexFromReadIndex(alloc, regenerated, next_version - 1, next_version, incarnation, read_index);
    defer alloc.free(expected);
    return std.mem.eql(u8, expected, after_indexes_json);
}

pub const SchemaRecordFormat = enum { legacy, lineage_v1 };

const SchemaRecordOptions = struct {
    rewrite: bool = false,
    fk_publication: bool = false,
    force_epoch: bool = false,
    pinned_incarnation: ?u64 = null,
    witness_format: ?SchemaRecordFormat = null,
};

fn hasRelationalContract(alloc: std.mem.Allocator, schema_json: []const u8) !bool {
    if (schema_json.len == 0) return false;
    var parsed = parseValidatedTableSchema(alloc, schema_json) catch |err| switch (err) {
        error.InvalidSchemaUpdateRequest => return declaresRelationalStorage(alloc, schema_json),
        else => return err,
    };
    defer parsed.deinit(alloc);
    const runtime_schema = deriveRuntimeTableSchema(alloc, parsed) catch |err| switch (err) {
        error.InvalidSchemaUpdateRequest => return declaresRelationalStorage(alloc, schema_json),
        else => return err,
    };
    runtime_schema_mod.freeSchema(alloc, runtime_schema);
    return true;
}

fn declaresRelationalStorage(alloc: std.mem.Allocator, schema_json: []const u8) !bool {
    var raw = std.json.parseFromSlice(std.json.Value, alloc, schema_json, .{}) catch return true;
    defer raw.deinit();
    if (raw.value != .object) return true;
    const mode = raw.value.object.get("storage_mode") orelse return false;
    return mode != .string or !std.mem.eql(u8, mode.string, "document");
}

fn applySchemaRecord(alloc: std.mem.Allocator, table: *const metadata_table_manager.TableRecord, schema_json: []const u8, options: SchemaRecordOptions) !metadata_table_manager.TableRecord {
    try @import("../system_catalog/native_indexes.zig").validateStoredGinBindings(alloc, schema_json, table.indexes_json, table.sql_native_indexes_json);
    try @import("antfly_local_sources").schema_relational_index_namespace.validate(alloc, schema_json, table.indexes_json);
    const current_version = try schemaVersion(table.schema_json);
    const comparison = try compareSchemaDefinitions(alloc, table.schema_json, schema_json);
    const schema_changed = options.force_epoch or !comparison.equal;
    // A legacy document schema that cannot derive runtime mappings has no
    // relational contract to preserve; repairing it validates only the
    // replacement. A declared relational schema always keeps the checks.
    if (schema_changed and !options.rewrite and try hasRelationalContract(alloc, table.schema_json)) {
        try @import("antfly_local_sources").schema_column_nullability.validateSchemaUpdate(alloc, table.schema_json, schema_json);
        try @import("antfly_local_sources").schema_relational_expression.validateSchemaUpdate(alloc, table.schema_json, schema_json);
        try @import("antfly_local_sources").schema_relational_checks.validateSchemaUpdate(alloc, table.schema_json, schema_json);
    }
    if (schema_changed and !options.rewrite) {
        if (!options.fk_publication and !try foreignKeyDefinitionsUnchanged(alloc, table.schema_json, schema_json))
            return error.ForeignKeyGenerationPublicationRequired;
    }
    const next_version = if (schema_changed)
        std.math.add(u32, current_version, 1) catch return error.SchemaVersionExhausted
    else
        current_version;

    // Validate and compare before cloning the catalog record so rejected
    // updates do not duplicate potentially large schema/index metadata.
    var updated = try metadata_table_manager.cloneTable(alloc, table.*);
    errdefer metadata_table_manager.freeTable(alloc, updated);

    const normalized_schema_json = try normalizeSchemaRecord(alloc, schema_json, next_version, table.schema_json, options.witness_format orelse .lineage_v1);
    var normalized_schema_json_owned = true;
    errdefer if (normalized_schema_json_owned) alloc.free(normalized_schema_json);
    // schemasSemanticallyEqual derives both runtime schemas, so the candidate
    // has already passed the same validation. Avoid parsing and deriving it a
    // second time on the mutation path.
    alloc.free(updated.schema_json);
    updated.schema_json = normalized_schema_json;
    normalized_schema_json_owned = false;

    // Refresh schema-derived algebraic configs (dynamic_field_rules + capability
    // fingerprint) on every accepted schema update so the algebraic sidecar
    // tracks dynamic templates without a recreate.
    const refreshed_indexes_json = try regenerateAlgebraicIndexesFromSchemaAlloc(alloc, table.name, updated.indexes_json, updated.schema_json);
    alloc.free(updated.indexes_json);
    updated.indexes_json = refreshed_indexes_json;

    if (!schema_changed) {
        try refreshSchemaReaderRequirements(alloc, &updated, comparison.next_requirements, null);
        return updated;
    }

    if (table.read_schema_json.len == 0) {
        const read_schema_json = if (table.schema_json.len == 0)
            try normalizeSchemaVersion(alloc, "{}", 0)
        else if (options.fk_publication)
            // Coordinated publication pins the installed definition, including
            // its column lineage and index lifetimes, until the successor settles.
            try alloc.dupe(u8, table.schema_json)
        else if (options.witness_format) |format|
            try normalizeSchemaRecord(alloc, table.schema_json, current_version, null, format)
        else
            try pinnedReadSchema(alloc, table.schema_json, current_version);
        alloc.free(updated.read_schema_json);
        updated.read_schema_json = read_schema_json;
    }

    const next_indexes_json = try upsertVersionedFullTextIndexFromReadIndex(alloc, updated.indexes_json, current_version, next_version, options.pinned_incarnation, table.full_text_read_index);
    alloc.free(updated.indexes_json);
    updated.indexes_json = next_indexes_json;
    try refreshSchemaReaderRequirements(alloc, &updated, comparison.next_requirements, if (table.read_schema_json.len == 0) comparison.previous_requirements else null);
    return updated;
}

/// Marked definitions must not carry a predecessor's reader requirements
/// through ALTER or migration preparation. Do not activate legacy/unmarked
/// producers here: publication still needs its atomic decoder/owner barriers.
fn refreshSchemaReaderRequirements(alloc: std.mem.Allocator, table: *metadata_table_manager.TableRecord, active: runtime_schema_mod.ReaderRequirements, prepared_read: ?runtime_schema_mod.ReaderRequirements) !void {
    if (table.schema_reader_requirements == null) return;
    var floor = try (runtime_schema_mod.ReaderFloor{}).include(active);
    if (table.read_schema_json.len != 0) {
        const read = prepared_read orelse try schema_mod.readerRequirementsForDefinitions(alloc, table.read_schema_json, "");
        floor = try floor.include(read);
    }
    table.schema_reader_requirements = .{ .semantic_version = floor.semantic_version, .encoding_version = floor.encoding_version };
}

test "system catalog schema reader table updates derive active and retained requirements" {
    const a = std.testing.allocator;
    const baseline =
        \\{"version":1,"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"}},"additionalProperties":false}}}}
    ;
    const arrays =
        \\{"version":1,"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"},"values":{"type":"sql_array","x-antfly-sql-type":"jsonb","nullable":true}},"additionalProperties":false}}}}
    ;
    const table: metadata_table_manager.TableRecord = .{
        .table_id = 7,
        .name = "rows",
        .schema_json = baseline,
        .schema_reader_requirements = .{ .semantic_version = 14, .encoding_version = 31 },
    };
    const next = try applySchemaUpdateRecord(a, &table, arrays);
    defer metadata_table_manager.freeTable(a, next);
    try std.testing.expectEqual(@as(u32, 31), next.schema_reader_requirements.?.semantic_version);
    try std.testing.expectEqual(@import("antfly_local_sources").common_schema_readers.current_encoding_version, next.schema_reader_requirements.?.encoding_version);
    try std.testing.expectEqual(@as(u32, 2), try schemaVersion(next.schema_json));
    try std.testing.expectEqual(@as(u32, 1), try schemaVersion(next.read_schema_json));
    // Even a semantically unchanged active definition must retain the older
    // read layout's requirements; its active columns alone are insufficient.
    var retained = table;
    retained.read_schema_json = arrays;
    const unchanged = try applySchemaUpdateRecord(a, &retained, baseline);
    defer metadata_table_manager.freeTable(a, unchanged);
    try std.testing.expectEqual(@as(u32, 31), unchanged.schema_reader_requirements.?.semantic_version);
    var unmarked = table;
    unmarked.schema_reader_requirements = null;
    const legacy = try applySchemaUpdateRecord(a, &unmarked, arrays);
    defer metadata_table_manager.freeTable(a, legacy);
    try std.testing.expect(legacy.schema_reader_requirements == null);
}

test "system catalog schema reader table finalization derives only the acknowledged active layout" {
    const a = std.testing.allocator;
    const source: metadata_table_manager.TableRecord = .{
        .table_id = 7,
        .name = "rows",
        .schema_json = "{\"version\":2,\"storage_mode\":\"relational\",\"default_type\":\"row\",\"document_schemas\":{\"row\":{\"schema\":{\"type\":\"object\",\"properties\":{\"id\":{\"type\":\"integer\"}},\"additionalProperties\":false}}}}",
        .read_schema_json = "{\"version\":1,\"storage_mode\":\"relational\",\"default_type\":\"row\",\"document_schemas\":{\"row\":{\"schema\":{\"type\":\"object\",\"properties\":{\"id\":{\"type\":\"integer\"},\"values\":{\"type\":\"sql_array\",\"x-antfly-sql-type\":\"jsonb\",\"nullable\":true}},\"additionalProperties\":false}}}}",
        .indexes_json = "{\"full_text_index_v1\":{\"type\":\"full_text\"},\"full_text_index_v2\":{\"type\":\"full_text\"}}",
        .schema_reader_requirements = .{ .semantic_version = 31, .encoding_version = 31 },
    };
    var table = try metadata_table_manager.cloneTable(a, source);
    defer metadata_table_manager.freeTable(a, table);
    try @import("../metadata/schema_migration_finalization.zig").apply(a, &table);
    try std.testing.expectEqualStrings("", table.read_schema_json);
    // The active full-text layout retains declared paths (reader v14), even
    // though the relational columns alone would only require reader v13.
    try std.testing.expectEqual(@as(u32, 14), table.schema_reader_requirements.?.semantic_version);
    try std.testing.expectEqual(@import("antfly_local_sources").common_schema_readers.current_encoding_version, table.schema_reader_requirements.?.encoding_version);
    var indexes = try std.json.parseFromSlice(std.json.Value, a, table.indexes_json, .{});
    defer indexes.deinit();
    try std.testing.expect(indexes.value.object.get("full_text_index_v1") == null);
    try std.testing.expect(indexes.value.object.get("full_text_index_v2") != null);
}

/// A regular schema update cannot publish a new child FK identity before its
/// parent owners have durably accepted that generation. Compare the same
/// canonical fingerprints as the owner catalog, so JSON spelling/order and
/// unrelated layout changes do not turn a safe update into a false conflict.
pub fn foreignKeyDefinitionsUnchanged(alloc: std.mem.Allocator, previous_json: []const u8, next_json: []const u8) !bool {
    const schema_api = @import("antfly_local_sources").schema_mod;
    const native = @import("antfly_local_sources").storage_schema;
    const declarations = @import("antfly_local_sources").schema_relational_declarations;
    var scratch = std.heap.ArenaAllocator.init(alloc);
    defer scratch.deinit();
    const a = scratch.allocator();
    var previous = try schema_api.parseValidatedTableSchema(a, if (previous_json.len == 0) "{}" else previous_json);
    defer previous.deinit(a);
    var next = try schema_api.parseValidatedTableSchema(a, if (next_json.len == 0) "{}" else next_json);
    defer next.deinit(a);
    const previous_fk_count = if (previous.foreign_keys) |list| list.value.len else 0;
    const next_fk_count = if (next.foreign_keys) |list| list.value.len else 0;
    if (previous_fk_count == 0 and next_fk_count == 0) return true;
    const previous_runtime = try schema_api.deriveRuntimeTableSchema(a, previous);
    defer native.freeSchema(a, previous_runtime);
    const next_runtime = try schema_api.deriveRuntimeTableSchema(a, next);
    defer native.freeSchema(a, next_runtime);
    const prior = try declarations.definitionFingerprints(a, previous, previous_runtime);
    defer declarations.freeDefinitions(a, prior);
    const candidate = try declarations.definitionFingerprints(a, next, next_runtime);
    defer declarations.freeDefinitions(a, candidate);
    var prior_count: usize = 0;
    var next_count: usize = 0;
    for (prior) |definition| {
        if (definition.kind != .foreign_key) continue;
        prior_count += 1;
        const matching = for (candidate) |other| {
            if (other.kind == .foreign_key and std.mem.eql(u8, definition.name, other.name)) break other;
        } else return false;
        if (!std.mem.eql(u8, &definition.fingerprint, &matching.fingerprint)) return false;
    }
    for (candidate) |definition| if (definition.kind == .foreign_key) {
        next_count += 1;
    };
    return prior_count == next_count;
}

test "relational declarations metadata CHECK validity admission precedes catalog publication" {
    const alloc = std.testing.allocator;
    const json =
        \\{"version":1,"storage_mode":"relational","default_type":"row","checks":[{"name":"positive","column":"n","op":"gte","value":0,"not_valid":true}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"n":{"type":"integer"}},"additionalProperties":false}}}}
    ;
    const table: metadata_table_manager.TableRecord = .{ .table_id = 7, .name = "rows", .schema_json = json, .indexes_json = "{}" };
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, json, .{});
    defer parsed.deinit();
    const a = parsed.arena.allocator();
    const check = &parsed.value.object.getPtr("checks").?.array.items[0];
    try check.object.put(a, "not_valid", .{ .bool = false });
    const validated = try std.json.Stringify.valueAlloc(a, parsed.value, .{});
    try std.testing.expectError(error.CheckConstraintValidationRequired, applySchemaUpdateRecord(alloc, &table, validated));
    const candidate = try prepareSchemaRewriteRecord(alloc, &table, validated);
    defer metadata_table_manager.freeTable(alloc, candidate);
    try std.testing.expectEqual(@as(u32, 2), try schemaVersion(candidate.schema_json));
    // Names and omitted default spelling are not historical authority either.
    try check.object.put(a, "name", .{ .string = "renamed" });
    _ = check.object.orderedRemove("not_valid");
    const renamed = try std.json.Stringify.valueAlloc(a, parsed.value, .{});
    try std.testing.expectError(error.CheckConstraintValidationRequired, applySchemaUpdateRecord(alloc, &table, renamed));
    try check.object.put(a, "not_valid", .{ .bool = true });
    const still_deferred = try std.json.Stringify.valueAlloc(a, parsed.value, .{});
    const updated = try applySchemaUpdateRecord(alloc, &table, still_deferred);
    defer metadata_table_manager.freeTable(alloc, updated);
    try std.testing.expectEqual(@as(u32, 2), try schemaVersion(updated.schema_json));
}

test "ordinary schema update rejects unacknowledged FK generation but permits unrelated columns" {
    const alloc = std.testing.allocator;
    const previous =
        \\{"version":1,"storage_mode":"relational","default_type":"row","foreign_keys":[{"name":"fk","child_columns":["id"],"parent_table":"parents","parent_columns":["id"]}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"}},"additionalProperties":false}}}}
    ;
    const changed_fk =
        \\{"version":1,"storage_mode":"relational","default_type":"row","foreign_keys":[{"name":"fk","child_columns":["id"],"parent_table":"parents","parent_columns":["id"],"on_delete":"cascade"}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"}},"additionalProperties":false}}}}
    ;
    const added_column =
        \\{"version":1,"storage_mode":"relational","default_type":"row","foreign_keys":[{"name":"fk","child_columns":["id"],"parent_table":"parents","parent_columns":["id"]}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"},"note":{"type":"string"}},"additionalProperties":false}}}}
    ;
    const table: metadata_table_manager.TableRecord = .{ .table_id = 11, .name = "children", .schema_json = previous };
    try std.testing.expectError(error.ForeignKeyGenerationPublicationRequired, applySchemaUpdateRecord(alloc, &table, changed_fk));
    const candidate = try prepareForeignKeyPublicationRecord(alloc, &table, changed_fk);
    defer metadata_table_manager.freeTable(alloc, candidate);
    try std.testing.expectEqual(@as(u32, 2), try schemaVersion(candidate.schema_json));
    try std.testing.expect(std.mem.indexOf(u8, candidate.schema_json, "cascade") != null);
    const updated = try applySchemaUpdateRecord(alloc, &table, added_column);
    defer metadata_table_manager.freeTable(alloc, updated);
    try std.testing.expectEqual(@as(u32, 2), try schemaVersion(updated.schema_json));
}

fn validateRuntimeDerivableSchemaJson(alloc: std.mem.Allocator, schema_json: []const u8) !void {
    var parsed_schema = try parseValidatedTableSchema(alloc, schema_json);
    defer parsed_schema.deinit(alloc);

    const runtime_schema = try deriveRuntimeTableSchema(alloc, parsed_schema);
    defer runtime_schema_mod.freeSchema(alloc, runtime_schema);
}

fn needsHybridBackground(alloc: std.mem.Allocator, req: db_mod.types.SearchRequest) !bool {
    if (req.dense_queries.len == 0 or req.full_text_queries.len < 2 or req.aggregations_json.len == 0) return false;
    const query = @import("antfly_local_sources").api_query;
    const shapes = try query.parseAggregationRequestsJson(alloc, req.aggregations_json);
    defer query.freeAggregationRequests(alloc, shapes);
    const aggregation_contract = @import("antfly_local_sources").storage_db_aggregations_contract;
    return aggregation_contract.supportsStatementDomain(shapes, true) and !aggregation_contract.supportsStatementRows(shapes);
}

/// The graph and the primary rows must share one statement. An incidental
/// text index or a cross-request cut would change the reader contract.
pub fn primaryReachablePage(alloc: std.mem.Allocator, req: db_mod.types.SearchRequest) !bool {
    return @import("antfly_local_sources").api_local_query_contract.primaryMembershipPage(req) and
        try @import("distributed_reachable.zig").hasPredicate(alloc, req);
}

pub fn hasDocumentStatementOwner(table: *const metadata_table_manager.TableRecord) bool {
    return table.statement_timeline != null and table.storage.engine == .local;
}

pub fn timelineDocumentStatement(table: *const metadata_table_manager.TableRecord, req: db_mod.types.SearchRequest) bool {
    return liveDocumentStatement(hasDocumentStatementOwner(table), req);
}

/// A first ID page or count on an active timeline uses the primary reader.
/// Explicit retained reads keep their original index and snapshot recipe.
pub fn timelinePrimaryRows(table: *const metadata_table_manager.TableRecord, req: db_mod.types.SearchRequest) bool {
    return timelineDocumentStatement(table, req) and primaryRowPopulation(req);
}

/// The catalog selects the owner before planning. A planner declining a live
/// document request does not give permission to execute it as independent
/// group reads. Retained carriers, Lake, graph traversal and hierarchy
/// navigation already enter through their own owners.
pub fn liveDocumentStatement(active: bool, req: db_mod.types.SearchRequest) bool {
    return active and req.document_authority_mode == .none and req.read_mode != .snapshot and
        req.remote_snapshot == null and req.native_query_cut == null and req.lake_read == null and
        req.graph_queries.len == 0 and req.graph_retrievers.len == 0 and req.graph_metric_queries.len == 0 and
        req.graph_metric_rerank == null and req.hierarchy_children == null;
}

pub fn activePrimaryRows(active: bool, req: db_mod.types.SearchRequest) bool {
    return liveDocumentStatement(active, req) and primaryRowPopulation(req);
}

pub fn graphRequestHasRetrievalLane(req: db_mod.types.SearchRequest) bool {
    if (req.full_text != null or
        req.filter_text != null or
        req.dense != null or
        req.sparse != null or
        req.full_text_queries.len > 0 or
        req.dense_queries.len > 0 or
        req.sparse_queries.len > 0)
        return true;
    return switch (req.query) {
        .match_all => false,
        else => true,
    };
}

/// The graph coordinator needs the source identity generation even when
/// no hit list seeds the graph. This operation has no ranked text input.
pub fn graphIdentityOnly(req: db_mod.types.SearchRequest) bool {
    return req.graph_queries.len != 0 and !graphRequestHasRetrievalLane(req) and
        req.graph_retrievers.len == 0 and req.graph_metric_queries.len == 0 and
        req.graph_metric_rerank == null and req.aggregations_json.len == 0 and
        req.relation_aggregations_json.len == 0 and req.doc_value_aggregations_json.len == 0 and
        req.hierarchy_children == null and req.document_authority_mode == .none and
        req.native_query_cut == null and req.remote_snapshot == null and req.lake_read == null and
        req.read_mode != .snapshot;
}

// A traversal owns its graph callbacks and edge clock. Its explicit
// match-all retrieval still reads primary rows, exactly like a document
// query. A graph-only request instead takes an empty generation stamp
// and must never grow an implicit document scan.
pub fn graphPrimaryPage(active: bool, req: db_mod.types.SearchRequest) ?db_mod.types.SearchRequest {
    if (!active or req.graph_queries.len == 0 or !graphRequestHasRetrievalLane(req)) return null;
    var rows = req;
    rows.clearGraphQueries();
    if (!liveDocumentStatement(active, rows) or !@import("antfly_local_sources").api_local_query_contract.primaryMembershipPage(rows))
        return null;
    rows.graph_ttl_now_ns = 0;
    rows.graph_query_diagnostic_sink = null;
    rows.graph_table_read_authorizer = null;
    return rows;
}

/// A reduction over an ID-ordered page does not introduce a text index.
/// Choose the same population before binding defaults and computing stats.
/// Only the coordinator strips reductions from the owner request.
pub fn primaryRowPopulation(req: db_mod.types.SearchRequest) bool {
    const contract = @import("antfly_local_sources").api_local_query_contract;
    if (req.order_by.len == 0 or req.limit == 0 or req.count_only or
        (req.aggregations_json.len == 0 and req.relation_aggregations_json.len == 0))
        return contract.primaryStatementRows(req);
    if (req.relationAggregationsNeedLists()) return false;
    var rows = req;
    rows.aggregations_json = "";
    rows.clearRelationAggregations();
    return contract.primaryStatementRows(rows);
}

// The implicit match-all list for a filtered member query includes every
// opted-in producer. Counts and pages must select the same list before
// collecting producer grants, including when the page orders by ID.
fn filteredMemberIndex(
    alloc: std.mem.Allocator,
    table: *const metadata_table_manager.TableRecord,
    req: db_mod.types.SearchRequest,
) !?[]u8 {
    if (req.return_mode != .member or
        req.full_text == null or req.full_text.? != .match_all or table.indexes_json.len == 0 or
        (req.filter_query_json.len == 0 and req.exclusion_query_json.len == 0 and req.filter_text == null and req.exclusion_text == null) or
        try @import("distributed_reachable.zig").hasPredicate(alloc, req)) return null;

    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    const catalog = try std.json.parseFromSliceLeaky(std.json.Value, a, table.indexes_json, .{});
    if (catalog != .object) return error.InvalidTableIndexMetadata;
    var names: std.StringArrayHashMapUnmanaged(void) = .empty;
    try index_metadata.aliases.addDefaultTextSources(a, catalog, &names);
    if (names.count() == 0) return null;
    const active = (try selectActiveFullTextIndexName(a, table)) orelse return error.UnsupportedQueryRequest;
    const config = catalog.object.get(active) orelse return error.InvalidTableIndexMetadata;
    if (!index_metadata.aliases.usesDefaultTextSources(config)) return null;
    return try alloc.dupe(u8, active);
}

pub fn routeQueryRequestToActiveReadIndex(
    alloc: std.mem.Allocator,
    table: *const metadata_table_manager.TableRecord,
    req: *db_mod.types.SearchRequest,
) !void {
    try fillDefaultNamedTextIndexes(alloc, table, req);
    try validateNamedFullTextQueryIndexes(alloc, table.indexes_json, req.full_text_queries);
    // The default text index is incidental for exact row reductions.
    // Binding it here changes owner admission and can force independent
    // shard reads. Explicit index selections still follow normal routing.
    // Choose the base reader before assigning an incidental text index.
    // The graph coordinator must make the same choice after admission.
    const primary = timelinePrimaryRows(table, req.*) or
        graphPrimaryPage(hasDocumentStatementOwner(table), req.*) != null;
    if (req.graph_queries.len != 0 and req.sparse_queries.len == 1) {
        // The graph coordinator owns the traversal. Route its named sparse
        // seed exactly like the same filtered list without a traversal.
        // An explicit text binding still requires a text-capable owner.
        var seed = req.*;
        seed.clearGraphQueries();
        if (timelineDocumentStatement(table, seed) and
            @import("antfly_local_sources").storage_db_query_control_contract.singleSparseStatement(seed)) return;
    }
    if (!primary and (@import("antfly_local_sources").api_local_query_contract.primaryReduction(req.*) or try primaryReachablePage(alloc, req.*))) return;
    const hybrid_background = !primary and try needsHybridBackground(alloc, req.*);
    if (!hybrid_background and !queryNeedsPrimaryTextIndex(req.*)) return;

    const active_name = if (primary)
        (try filteredMemberIndex(alloc, table, req.*)) orelse return
    else
        (try selectActiveFullTextIndexName(alloc, table)) orelse {
            if (hybrid_background) return error.UnsupportedQueryRequest;
            if (req.full_text != null and req.primary_text_index_name == null) try checkAmbiguousTextIndex(alloc, table);
            return;
        };
    errdefer alloc.free(active_name);

    if (hybrid_background) {
        if (req.primary_text_index_name) |name| {
            if (!std.mem.eql(u8, name, active_name)) return error.UnsupportedQueryRequest;
        }
        var bound = req.*;
        bound.primary_text_index_name = active_name;
        if (!@import("antfly_local_sources").api_local_query_contract.hasUniqueHybridPrimary(bound)) return error.UnsupportedQueryRequest;
    }
    if (req.primary_text_index_name == null) {
        req.primary_text_index_name = try alloc.dupe(u8, active_name);
    }
    if (req.index_name == null) {
        req.index_name = active_name;
    } else {
        alloc.free(active_name);
    }
}

test "schema validation publication preparation preserves every index across consecutive logical epochs" {
    const a = std.testing.allocator;
    const schema = "{\"version\":7,\"storage_mode\":\"relational\",\"default_type\":\"row\",\"document_schemas\":{\"row\":{\"schema\":{\"type\":\"object\",\"properties\":{\"id\":{\"type\":\"integer\",\"nullable\":true},\"n\":{\"type\":\"integer\",\"nullable\":true}},\"additionalProperties\":false}}}}";
    const variants = [_][]const u8{
        "{}",
        "{\"named\":{\"type\":\"full_text\",\"field\":\"body\"}}",
        "{\"full_text_index_v7\":{\"type\":\"full_text\",\"field\":\"body\"},\"title\":{\"type\":\"full_text\",\"field\":\"title\"}}",
    };
    for (variants) |indexes| {
        const before: metadata_table_manager.TableRecord = .{ .table_id = 7, .name = "rows", .schema_json = schema, .indexes_json = indexes };
        const first = try prepareNullabilityPublicationRecord(a, &before, &.{"id"});
        defer metadata_table_manager.freeTable(a, first);
        try std.testing.expectError(error.SchemaValidationPublicationRequired, applySchemaUpdateRecord(a, &before, first.schema_json));
        try std.testing.expectError(error.SchemaValidationPublicationRequired, prepareForeignKeyPublicationRecord(a, &before, first.schema_json));
        const rewritten = try prepareSchemaRewriteRecord(a, &before, first.schema_json);
        defer metadata_table_manager.freeTable(a, rewritten);
        try std.testing.expect(rewritten.read_schema_json.len != 0);
        try std.testing.expectEqual(@as(u32, 8), try schemaVersion(first.schema_json));
        try std.testing.expectEqualStrings(indexes, first.indexes_json);
        try std.testing.expectEqualStrings("", first.read_schema_json);
        try std.testing.expect(first.schema_reader_requirements.?.valid());
        const next = try prepareNullabilityPublicationRecord(a, &first, &.{"n"});
        defer metadata_table_manager.freeTable(a, next);
        try std.testing.expectEqual(@as(u32, 9), try schemaVersion(next.schema_json));
        try std.testing.expectEqualStrings(indexes, next.indexes_json);
        try std.testing.expectEqualStrings("", next.read_schema_json);
        const old_selection = try selectActiveFullTextIndexName(a, &before);
        defer if (old_selection) |name| a.free(name);
        const selected = try selectActiveFullTextIndexName(a, &next);
        defer if (selected) |name| a.free(name);
        if (old_selection) |name| {
            try std.testing.expectEqualStrings(name, first.full_text_read_index.?);
            try std.testing.expectEqualStrings(name, next.full_text_read_index.?);
            try std.testing.expectEqualStrings(name, selected.?);
        } else try std.testing.expect(selected == null and next.full_text_read_index == null);
        try std.testing.expectError(error.InvalidSchemaValidationJob, prepareNullabilityPublicationRecord(a, &first, &.{"id"}));
        const Faults = struct {
            fn run(backing: std.mem.Allocator, table: metadata_table_manager.TableRecord) !void {
                var vtable = backing.vtable.*;
                vtable.resize = std.mem.Allocator.noResize;
                vtable.remap = std.mem.Allocator.noRemap;
                const stable: std.mem.Allocator = .{ .ptr = backing.ptr, .vtable = &vtable };
                const value = try prepareNullabilityPublicationRecord(stable, &table, &.{"id"});
                defer metadata_table_manager.freeTable(stable, value);
            }
        };
        try std.testing.checkAllAllocationFailures(a, Faults.run, .{before});
    }
    var blocked: metadata_table_manager.TableRecord = .{ .table_id = 7, .name = "rows", .schema_json = schema, .read_schema_json = schema };
    try std.testing.expectError(error.InvalidSchemaValidationJob, prepareNullabilityPublicationRecord(a, &blocked, &.{"id"}));
    blocked.read_schema_json = "";
    blocked.storage.engine = .object;
    try std.testing.expectError(error.InvalidSchemaValidationJob, prepareNullabilityPublicationRecord(a, &blocked, &.{"id"}));
}

test "schema validation publication routes exact retained text generation with named indexes" {
    const a = std.testing.allocator;
    const configs = "{\"full_text_index_v1\":{\"type\":\"full_text\",\"field\":\"body\"},\"title\":{\"type\":\"full_text\",\"field\":\"title\"}}";
    const table: metadata_table_manager.TableRecord = .{ .table_id = 7, .name = "rows", .schema_json = "{\"version\":3}", .indexes_json = configs, .full_text_read_index = "full_text_index_v1" };
    const selected = (try selectActiveFullTextIndexName(a, &table)).?;
    defer a.free(selected);
    try std.testing.expectEqualStrings("full_text_index_v1", selected);
    const seeded = try upsertVersionedFullTextIndexFromReadIndex(a, configs, 3, 4, 37, table.full_text_read_index);
    defer a.free(seeded);
    const parsed = try std.json.parseFromSlice(std.json.Value, a, seeded, .{});
    defer parsed.deinit();
    try std.testing.expectEqualStrings("body", parsed.value.object.get("full_text_index_v4").?.object.get("field").?.string);
    try std.testing.expect(try foreignKeyPublicationIndexesValid(a, table.name, configs, seeded, "{}", 4, table.full_text_read_index));
    try std.testing.expect(!try foreignKeyPublicationIndexesValid(a, table.name, configs, seeded, "{}", 4, null));
    var missing = table;
    missing.full_text_read_index = "full_text_index_v2";
    try std.testing.expectError(error.InvalidTableIndexMetadata, selectActiveFullTextIndexName(a, &missing));
    missing.indexes_json = "{\"title\":{\"type\":\"full_text\"}}";
    try std.testing.expectError(error.InvalidTableIndexMetadata, selectActiveFullTextIndexName(a, &missing));
    missing.full_text_read_index = "title";
    const named = (try selectActiveFullTextIndexName(a, &missing)).?;
    defer a.free(named);
    try std.testing.expectEqualStrings("title", named);
}

fn checkAmbiguousTextIndex(alloc: std.mem.Allocator, table: *const metadata_table_manager.TableRecord) !void {
    if (table.indexes_json.len == 0) return;
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, table.indexes_json, .{});
    defer parsed.deinit();
    var names = std.ArrayListUnmanaged([]const u8).empty;
    defer names.deinit(alloc);
    if (parsed.value != .object) return;
    const protected = parsed.value.object.contains("_privacy");
    for (parsed.value.object.keys(), parsed.value.object.values()) |name, config| {
        if (!@import("antfly_local_sources").api_index_selection.isCandidateName(name, protected)) continue;
        if (inferIndexType(name, config) == .full_text) try names.append(alloc, name);
    }
    if (names.items.len < 2) return;
    try @import("query_request_diagnostics.zig").recordIndexCandidates(names.items);
    return error.AmbiguousTextIndex;
}

/// Text lists from `retrievers` without their own index use the table's
/// active full-text index, as a lone `full_text_search` does.
fn fillDefaultNamedTextIndexes(
    alloc: std.mem.Allocator,
    table: *const metadata_table_manager.TableRecord,
    req: *db_mod.types.SearchRequest,
) !void {
    const needs_default = for (req.full_text_queries) |query| {
        if (query.index_name.len == 0) break true;
    } else false;
    if (!needs_default) return;
    const active_name = (try selectActiveFullTextIndexName(alloc, table)) orelse {
        try checkAmbiguousTextIndex(alloc, table);
        return error.InvalidQueryRequest;
    };
    defer alloc.free(active_name);
    for (@constCast(req.full_text_queries)) |*query| {
        if (query.index_name.len != 0) continue;
        const owned = try alloc.dupe(u8, active_name);
        alloc.free(query.index_name);
        query.index_name = owned;
    }
}

fn validateNamedFullTextQueryIndexes(
    alloc: std.mem.Allocator,
    indexes_json: []const u8,
    queries: []const db_mod.types.NamedFullTextQuery,
) !void {
    if (queries.len == 0) return;
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, indexes_json, .{});
    defer parsed.deinit();
    const indexes = switch (parsed.value) {
        .object => |object| object,
        else => return error.InvalidTableIndexMetadata,
    };
    for (queries) |query| {
        if (query.index_name.len == 0) return error.InvalidQueryRequest;
        // An absent name is the request's missing index, which callers
        // report by name; a present index of another type is malformed.
        const config = indexes.get(query.index_name) orelse {
            try @import("query_request_diagnostics.zig").recordMissingIndex(alloc, query.index_name);
            return error.IndexNotFound;
        };
        const index_type = inferIndexType(query.index_name, config) orelse return error.InvalidQueryRequest;
        if (index_type != .full_text) return error.InvalidQueryRequest;
    }
}

fn generatedSourceVectorStats(stats: @import("antfly_local_sources").storage_artifact_payload.Stats) metadata_openapi.VectorSourceStorageStatus {
    var out: metadata_openapi.VectorSourceStorageStatus = .{};
    // The storage layer also tracks internal sharing diagnostics. Only the
    // fields in this release's API schema belong in the public response.
    inline for (comptime std.meta.fieldNames(@TypeOf(out))) |reflected_name| {
        @field(out, reflected_name) = @intCast(@min(@field(stats, reflected_name), std.math.maxInt(i64)));
    }
    return out;
}

fn buildTableStatus(
    alloc: std.mem.Allocator,
    snapshot: *const metadata_api.AdminSnapshot,
    table: *const metadata_table_manager.TableRecord,
    storage_status: ?TableStorageStatus,
    include_replication_runtime: bool,
) !metadata_openapi.TableStatus {
    const ranges = try metadata_admin.listTableRanges(alloc, snapshot, table.table_id);
    defer metadata_admin.freeRangeRefs(alloc, ranges);
    return buildTableStatusWithRanges(alloc, snapshot, table, storage_status, include_replication_runtime, ranges, null);
}

fn buildTableStatusWithRanges(
    alloc: std.mem.Allocator,
    snapshot: *const metadata_api.AdminSnapshot,
    table: *const metadata_table_manager.TableRecord,
    storage_status: ?TableStorageStatus,
    include_replication_runtime: bool,
    ranges: []const *const metadata_table_manager.RangeRecord,
    definition: ?*const DefinitionCache.Entry,
) !metadata_openapi.TableStatus {
    const native_primary = table.storage.primary_key_policy_id != null;
    var shards = std.json.ArrayHashMap(metadata_openapi.ShardConfig){};
    for (ranges) |range_ref| {
        const key = try std.fmt.allocPrint(alloc, "{d}", .{range_ref.group_id});
        const byte_range = try alloc.alloc([]const u8, 2);
        byte_range[0] = range_ref.start_key;
        byte_range[1] = range_ref.end_key orelse "";
        try shards.map.put(alloc, key, .{ .byte_range = byte_range });
    }

    const empty: ?bool = if (storage_status) |status| status.empty else if (native_primary) null else ranges.len == 0;
    const lsm_status = if (storage_status) |status|
        if (status.lsm) |lsm| generatedLsmStorageStatus(lsm) else null
    else
        null;
    return .{
        .name = table.name,
        .statement_ready = if (table.requires_statement_timeline) !table.awaitingStatementTimeline() else null,
        .table_id = try std.fmt.allocPrint(alloc, "{d}", .{table.table_id}),
        .description = if (table.description.len > 0) table.description else null,
        .storage = .{
            .engine = @tagName(table.storage.engine),
            .dense_embeddings = @tagName(table.storage.dense_embeddings),
            .primary_key_policy_id = if (table.storage.primary_key_policy_id) |id| try alloc.dupe(u8, &std.fmt.bytesToHex(id.bytes, .lower)) else null,
        },
        .indexes = try parseTableIndexes(alloc, table.indexes_json),
        .shards = shards,
        .schema = if (definition) |value| value.schema else try parseOptionalTableSchema(alloc, table.schema_json),
        .migration = if (table.read_schema_json.len > 0) .{
            .state = "rebuilding",
            .read_schema = if (definition) |value| value.read_schema.? else try parseTableSchema(alloc, table.read_schema_json),
        } else null,
        .replication_sources = try parseReplicationSources(alloc, snapshot, table, include_replication_runtime),
        .field_capabilities = if (definition) |value|
            if (observedDynamicFieldCapabilitySetsFromStatus(storage_status).len == 0) value.capabilities else if (value.declared) |declared| try generatedFieldCapabilitiesFromSchema(alloc, declared, storage_status, value.runtime_schema.?) else null
        else
            try generatedFieldCapabilitiesAlloc(alloc, table, storage_status),
        .storage_status = .{
            .source_vectors = if (storage_status) |status| if (status.source_vectors) |stats| generatedSourceVectorStats(stats) else null else null,
            .disk_usage = if (storage_status) |status|
                if (status.disk_usage) |bytes| @intCast(@min(bytes, std.math.maxInt(i64))) else null
            else
                null,
            .empty = empty,
            .lsm = lsm_status,
        },
    };
}

fn generatedFieldCapabilitiesAlloc(
    alloc: std.mem.Allocator,
    table: *const metadata_table_manager.TableRecord,
    storage_status: ?TableStorageStatus,
) !?[]const metadata_openapi.FieldCapability {
    const schema_json = if (table.read_schema_json.len > 0) table.read_schema_json else effectiveSchemaJson(table.schema_json);
    var parsed_schema = schema_mod.parseValidatedTableSchema(alloc, schema_json) catch return null;
    defer parsed_schema.deinit(alloc);

    const runtime_schema = schema_mod.deriveRuntimeTableSchema(alloc, parsed_schema) catch return null;
    defer runtime_schema_mod.freeSchema(alloc, runtime_schema);

    const schema_capabilities = try runtime_schema_mod.fieldCapabilitiesAlloc(alloc, runtime_schema);
    defer runtime_schema_mod.freeFieldCapabilities(alloc, schema_capabilities);

    return try generatedFieldCapabilitiesFromSchema(alloc, schema_capabilities, storage_status, runtime_schema);
}

fn generatedFieldCapabilitiesFromSchema(alloc: std.mem.Allocator, schema_capabilities: []const runtime_schema_mod.FieldCapability, storage_status: ?TableStorageStatus, runtime: runtime_schema_mod.TableSchema) ![]const metadata_openapi.FieldCapability {
    var out = std.ArrayListUnmanaged(GeneratedFieldCapability).empty;
    var capability_index = GeneratedFieldCapabilityIndex.empty;
    defer freeGeneratedFieldCapabilityIndex(alloc, &capability_index);
    defer freeGeneratedFieldCapabilitiesFromList(alloc, &out);
    for (schema_capabilities) |capability| {
        try appendGeneratedFieldCapability(alloc, &out, &capability_index, try generatedFieldCapabilityAlloc(alloc, capability));
    }

    for (observedDynamicFieldCapabilitySetsFromStatus(storage_status)) |set| {
        for (set.field_capabilities) |capability| {
            try appendRuntimeGeneratedFieldCapability(alloc, &out, &capability_index, try generatedFieldCapabilityAlloc(alloc, capability));
        }
    }

    return try generatedFieldCapabilitiesPublicSliceAlloc(alloc, &out, runtime);
}

const GeneratedFieldCapability = struct {
    logical_field: ?[]const u8 = null,
    name: ?[]const u8 = null,
    field: ?[]const u8 = null,
    path_pattern: ?[]const u8 = null,
    field_pattern: ?[]const u8 = null,
    match_mapping_type: ?[]const u8 = null,
    emitted_name: ?[]const u8 = null,
    document_schema: ?[]const u8 = null,
    type: metadata_openapi.AntflyType,
    query_modes: []const []const u8,
    sortable: bool,
    doc_value_coverage: []const u8,
    provenance: []const u8,
    missing_null_policy: []const u8,
    queryability_state: []const u8,
    sort_lifecycle_state: []const u8,
    analyzer: ?[]const u8 = null,
    index_sort_position: ?i64 = null,
    index_sort_order: ?[]const u8 = null,
};

const GeneratedFieldCapabilityIndex = std.StringHashMapUnmanaged(usize);

fn appendGeneratedFieldCapability(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(GeneratedFieldCapability),
    capability_index: *GeneratedFieldCapabilityIndex,
    capability: GeneratedFieldCapability,
) !void {
    const owned = capability;
    var owned_in_list = false;
    errdefer if (!owned_in_list) freeGeneratedFieldCapability(alloc, owned);
    const key = try generatedFieldCapabilityAggregationKeyAlloc(alloc, owned);
    var key_owned = true;
    errdefer if (key_owned) alloc.free(key);
    if (capability_index.get(key)) |existing_index| {
        const existing = &out.items[existing_index];
        std.debug.assert(generatedFieldCapabilityAggregationKeyEqual(existing.*, owned));
        try mergeGeneratedFieldCapability(alloc, existing, owned);
        alloc.free(key);
        key_owned = false;
        freeGeneratedFieldCapability(alloc, owned);
        return;
    }
    var key_in_index = false;
    errdefer if (key_in_index) {
        _ = capability_index.remove(key);
        alloc.free(key);
    };
    try capability_index.put(alloc, key, out.items.len);
    key_owned = false;
    key_in_index = true;
    try out.append(alloc, owned);
    owned_in_list = true;
}

fn appendRuntimeGeneratedFieldCapability(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(GeneratedFieldCapability),
    capability_index: *GeneratedFieldCapabilityIndex,
    capability: GeneratedFieldCapability,
) !void {
    const owned = capability;
    var owned_in_list = false;
    errdefer if (!owned_in_list) freeGeneratedFieldCapability(alloc, owned);
    const key = try generatedFieldCapabilityAggregationKeyAlloc(alloc, owned);
    var key_owned = true;
    errdefer if (key_owned) alloc.free(key);
    if (capability_index.get(key)) |existing_index| {
        const existing = &out.items[existing_index];
        std.debug.assert(generatedFieldCapabilityAggregationKeyEqual(existing.*, owned));
        if (runtimeCapabilityCanPromoteSchemaDeclaration(existing.*, owned)) {
            try replaceOwnedStringIfDifferent(alloc, &existing.doc_value_coverage, owned.doc_value_coverage);
            try replaceOwnedStringIfDifferent(alloc, &existing.queryability_state, owned.queryability_state);
            try replaceOwnedStringIfDifferent(alloc, &existing.sort_lifecycle_state, owned.sort_lifecycle_state);
            alloc.free(key);
            key_owned = false;
            freeGeneratedFieldCapability(alloc, owned);
            return;
        }
        try mergeGeneratedFieldCapability(alloc, existing, owned);
        alloc.free(key);
        key_owned = false;
        freeGeneratedFieldCapability(alloc, owned);
        return;
    }
    var key_in_index = false;
    errdefer if (key_in_index) {
        _ = capability_index.remove(key);
        alloc.free(key);
    };
    try capability_index.put(alloc, key, out.items.len);
    key_owned = false;
    key_in_index = true;
    try out.append(alloc, owned);
    owned_in_list = true;
}

fn runtimeCapabilityCanPromoteSchemaDeclaration(
    existing: GeneratedFieldCapability,
    incoming: GeneratedFieldCapability,
) bool {
    return std.mem.eql(u8, existing.doc_value_coverage, "schema_declared") and
        std.mem.eql(u8, existing.queryability_state, "declared") and
        std.mem.eql(u8, incoming.doc_value_coverage, "covered") and
        std.mem.eql(u8, incoming.queryability_state, "queryable") and
        !std.mem.eql(u8, incoming.provenance, "observed_dynamic") and
        generatedFieldCapabilityPromotionSurfaceEqual(existing, incoming);
}

fn generatedFieldCapabilityPromotionSurfaceEqual(
    left: GeneratedFieldCapability,
    right: GeneratedFieldCapability,
) bool {
    return queryModesEqual(left.query_modes, right.query_modes) and
        left.sortable == right.sortable and
        std.mem.eql(u8, left.missing_null_policy, right.missing_null_policy) and
        left.index_sort_position == right.index_sort_position and
        optionalStringEql(left.index_sort_order, right.index_sort_order);
}

fn queryModesEqual(left: []const []const u8, right: []const []const u8) bool {
    if (left.len != right.len) return false;
    for (left, right) |left_mode, right_mode| {
        if (!std.mem.eql(u8, left_mode, right_mode)) return false;
    }
    return true;
}

fn generatedFieldCapabilityAggregationKeyEqual(
    left: GeneratedFieldCapability,
    right: GeneratedFieldCapability,
) bool {
    return optionalStringEql(left.field, right.field) and
        optionalStringEql(left.name, right.name) and
        optionalStringEql(left.path_pattern, right.path_pattern) and
        optionalStringEql(left.field_pattern, right.field_pattern) and
        optionalStringEql(left.match_mapping_type, right.match_mapping_type) and
        optionalStringEql(left.emitted_name, right.emitted_name) and
        optionalStringEql(left.document_schema, right.document_schema) and
        left.type == right.type and
        std.mem.eql(u8, left.provenance, right.provenance) and
        optionalStringEql(left.analyzer, right.analyzer);
}

fn generatedFieldCapabilityAggregationKeyAlloc(
    alloc: std.mem.Allocator,
    capability: GeneratedFieldCapability,
) ![]const u8 {
    var key = std.ArrayListUnmanaged(u8).empty;
    errdefer key.deinit(alloc);

    try appendCapabilityKeyPart(alloc, &key, capability.field);
    try appendCapabilityKeyPart(alloc, &key, capability.name);
    try appendCapabilityKeyPart(alloc, &key, capability.path_pattern);
    try appendCapabilityKeyPart(alloc, &key, capability.field_pattern);
    try appendCapabilityKeyPart(alloc, &key, capability.match_mapping_type);
    try appendCapabilityKeyPart(alloc, &key, capability.emitted_name);
    try appendCapabilityKeyPart(alloc, &key, capability.document_schema);
    try appendCapabilityKeyPart(alloc, &key, @tagName(capability.type));
    try appendCapabilityKeyPart(alloc, &key, capability.provenance);
    try appendCapabilityKeyPart(alloc, &key, capability.analyzer);

    return try key.toOwnedSlice(alloc);
}

fn appendCapabilityKeyPart(
    alloc: std.mem.Allocator,
    key: *std.ArrayListUnmanaged(u8),
    value: ?[]const u8,
) !void {
    if (value) |text| {
        var len_buf: [20]u8 = undefined;
        const len_text = std.fmt.bufPrint(&len_buf, "{d}", .{text.len}) catch unreachable;
        try key.appendSlice(alloc, len_text);
        try key.append(alloc, ':');
        try key.appendSlice(alloc, text);
        try key.append(alloc, '|');
    } else {
        try key.appendSlice(alloc, "-:|");
    }
}

fn freeGeneratedFieldCapabilityIndex(
    alloc: std.mem.Allocator,
    capability_index: *GeneratedFieldCapabilityIndex,
) void {
    var it = capability_index.keyIterator();
    while (it.next()) |key| alloc.free(@constCast(key.*));
    capability_index.deinit(alloc);
    capability_index.* = .empty;
}

fn mergeGeneratedFieldCapability(
    alloc: std.mem.Allocator,
    existing: *GeneratedFieldCapability,
    incoming: GeneratedFieldCapability,
) !void {
    if (!optionalStringEql(existing.logical_field, incoming.logical_field)) {
        if (existing.logical_field) |value| alloc.free(@constCast(value));
        existing.logical_field = null;
    }
    try intersectOwnedQueryModes(alloc, &existing.query_modes, incoming.query_modes);
    existing.sortable = existing.sortable and incoming.sortable;
    try replaceOwnedStringIfDifferent(alloc, &existing.doc_value_coverage, runtime_schema_mod.conservativeDocValueCoverage(existing.doc_value_coverage, incoming.doc_value_coverage));
    try replaceOwnedStringIfDifferent(alloc, &existing.queryability_state, runtime_schema_mod.conservativeQueryabilityState(existing.queryability_state, incoming.queryability_state));
    try replaceOwnedStringIfDifferent(alloc, &existing.sort_lifecycle_state, runtime_schema_mod.conservativeSortLifecycleState(existing.sort_lifecycle_state, incoming.sort_lifecycle_state));
    if (!std.mem.eql(u8, existing.missing_null_policy, incoming.missing_null_policy)) {
        try replaceOwnedStringIfDifferent(alloc, &existing.missing_null_policy, "mixed");
    }
    if (existing.index_sort_position != incoming.index_sort_position or
        !optionalStringEql(existing.index_sort_order, incoming.index_sort_order))
    {
        existing.index_sort_position = null;
        if (existing.index_sort_order) |order| alloc.free(@constCast(order));
        existing.index_sort_order = null;
    }
}

fn intersectOwnedQueryModes(
    alloc: std.mem.Allocator,
    target: *[]const []const u8,
    incoming: []const []const u8,
) !void {
    var intersection = std.ArrayListUnmanaged([]const u8).empty;
    errdefer freeOwnedStringSliceFromList(alloc, &intersection);
    for (target.*) |mode| {
        if (!stringSliceContains(incoming, mode)) continue;
        try intersection.append(alloc, try alloc.dupe(u8, mode));
    }
    freeOwnedStringSlice(alloc, target.*);
    target.* = if (intersection.items.len == 0) empty: {
        intersection.deinit(alloc);
        break :empty &.{};
    } else try intersection.toOwnedSlice(alloc);
}

fn stringSliceContains(values: []const []const u8, needle: []const u8) bool {
    for (values) |value| {
        if (std.mem.eql(u8, value, needle)) return true;
    }
    return false;
}

fn freeOwnedStringSliceFromList(alloc: std.mem.Allocator, values: *std.ArrayListUnmanaged([]const u8)) void {
    for (values.items) |value| alloc.free(@constCast(value));
    values.deinit(alloc);
}

const PublicFieldKind = enum { source, reserved, computed, template, unassociated };
const PublicFieldGroup = struct {
    field: ?[]const u8,
    kind: PublicFieldKind,
    string_values: bool = false,
    autocomplete_candidate: bool = false,
    sortable_candidate: bool = false,
    representations: std.ArrayListUnmanaged(metadata_openapi.FieldRepresentation) = .empty,
    fn deinit(self: *@This(), a: std.mem.Allocator) void {
        if (self.field) |field| a.free(@constCast(field));
        for (self.representations.items) |representation| freePublicFieldRepresentation(a, representation);
        self.representations.deinit(a);
    }
};

fn publicFieldGroup(a: std.mem.Allocator, groups: *std.ArrayListUnmanaged(PublicFieldGroup), index: *GeneratedFieldCapabilityIndex, kind: PublicFieldKind, field: ?[]const u8, capability: ?GeneratedFieldCapability) !*PublicFieldGroup {
    var key: std.ArrayListUnmanaged(u8) = .empty;
    defer key.deinit(a);
    try appendCapabilityKeyPart(a, &key, @tagName(kind));
    try appendCapabilityKeyPart(a, &key, field);
    if (field == null) {
        const physical = capability.?;
        if (kind == .unassociated and (physical.emitted_name orelse physical.field) != null) {
            try appendCapabilityKeyPart(a, &key, physical.emitted_name orelse physical.field);
        } else {
            const identity = try generatedFieldCapabilityAggregationKeyAlloc(a, physical);
            defer a.free(identity);
            try appendCapabilityKeyPart(a, &key, identity);
        }
    }
    const owned_key = try key.toOwnedSlice(a);
    var key_taken = false;
    defer if (!key_taken) a.free(owned_key);
    const slot = try index.getOrPut(a, owned_key);
    if (slot.found_existing) return &groups.items[slot.value_ptr.*];
    key_taken = true;
    slot.value_ptr.* = groups.items.len;
    var group = PublicFieldGroup{ .field = try dupeOptionalString(a, field), .kind = kind };
    errdefer group.deinit(a);
    try groups.append(a, group);
    return &groups.items[slot.value_ptr.*];
}

// The private aggregation model keeps physical coverage separate across schema
// variants. Only this presentation layer groups proven source associations.
fn generatedFieldCapabilitiesPublicSliceAlloc(a: std.mem.Allocator, capabilities: *std.ArrayListUnmanaged(GeneratedFieldCapability), runtime: runtime_schema_mod.TableSchema) ![]const metadata_openapi.FieldCapability {
    var groups: std.ArrayListUnmanaged(PublicFieldGroup) = .empty;
    defer {
        for (groups.items) |*group| group.deinit(a);
        groups.deinit(a);
    }
    var index: GeneratedFieldCapabilityIndex = .empty;
    defer freeGeneratedFieldCapabilityIndex(a, &index);
    for (capabilities.items) |*capability| {
        const reserved = std.mem.eql(u8, capability.provenance, "reserved");
        const exact_template = std.mem.eql(u8, capability.provenance, "dynamic_template") and capability.field != null;
        const source = capability.logical_field orelse (if (exact_template) capability.field else null);
        const reserved_source = if (source) |field| std.mem.eql(u8, field, "_id") or std.mem.eql(u8, field, "_score") else false;
        const kind: PublicFieldKind = if (reserved) .reserved else if (source != null and !reserved_source) .source else if (std.mem.eql(u8, capability.provenance, "dynamic_template") and capability.field == null) .template else .unassociated;
        const field = if (reserved) capability.field else if (kind == .source) source else null;
        const group = try publicFieldGroup(a, &groups, &index, kind, field, capability.*);
        group.autocomplete_candidate = group.autocomplete_candidate or capability.type == .search_as_you_type;
        group.sortable_candidate = group.sortable_candidate or capability.sortable;
        if (kind == .source) group.string_values = group.string_values or switch (capability.type) {
            .text, .html, .keyword, .link, .substring, .search_as_you_type => true,
            else => false,
        };
        // Reserve before taking ownership, so failed admission leaves the
        // private representation intact for the caller's ordinary cleanup.
        try group.representations.ensureUnusedCapacity(a, 1);
        group.representations.appendAssumeCapacity(takePublicFieldRepresentation(a, capability));
    }
    _ = try publicFieldGroup(a, &groups, &index, .computed, "_score", null);
    for (groups.items) |*group| stable_sort.sort(metadata_openapi.FieldRepresentation, group.representations.items, {}, struct {
        fn less(_: void, left: metadata_openapi.FieldRepresentation, right: metadata_openapi.FieldRepresentation) bool {
            inline for (.{ "field", "document_schema", "name", "analyzer", "path_pattern", "field_pattern", "match_mapping_type" }) |member| {
                const order = std.mem.order(u8, @field(left, member) orelse "", @field(right, member) orelse "");
                if (order != .eq) return order == .lt;
            }
            const order = std.mem.order(u8, @tagName(left.type), @tagName(right.type));
            if (order != .eq) return order == .lt;
            return std.mem.order(u8, left.provenance, right.provenance) == .lt;
        }
    }.less);
    stable_sort.sort(PublicFieldGroup, groups.items, {}, struct {
        fn less(_: void, left: PublicFieldGroup, right: PublicFieldGroup) bool {
            const order = std.mem.order(u8, @tagName(left.kind), @tagName(right.kind));
            if (order != .eq) return order == .lt;
            const names = std.mem.order(u8, left.field orelse "", right.field orelse "");
            if (names != .eq) return names == .lt;
            if (left.field != null or right.field != null) return false;
            const l = left.representations.items[0];
            const r = right.representations.items[0];
            inline for (.{ "field", "name", "path_pattern", "field_pattern", "match_mapping_type" }) |member| {
                const result = std.mem.order(u8, @field(l, member) orelse "", @field(r, member) orelse "");
                if (result != .eq) return result == .lt;
            }
            return false;
        }
    }.less);
    const result = try a.alloc(metadata_openapi.FieldCapability, groups.items.len);
    var initialized: usize = 0;
    errdefer {
        for (result[0..initialized]) |entry| freePublicGeneratedFieldCapability(a, entry);
        a.free(result);
    }
    for (groups.items, 0..) |*group, i| {
        var entry = metadata_openapi.FieldCapability{
            .kind = "",
            .value_operations = &.{},
            .sortable = false,
            .sort_lifecycle_state = "",
            .sort_requires_scoring = false,
            .representations = &.{},
        };
        errdefer freePublicGeneratedFieldCapability(a, entry);
        entry.kind = try a.dupe(u8, @tagName(group.kind));
        const sort = logicalPublicSort(runtime, group.*);
        entry.sortable = sort.supported;
        entry.sort_requires_scoring = sort.requires_scoring;
        entry.sort_lifecycle_state = try a.dupe(u8, sort.state);
        if (group.string_values) {
            const autocomplete = group.autocomplete_candidate and runtime_schema_mod.resolveLogicalAutocompleteRoot(runtime, group.field.?) != null;
            entry.value_operations = try dupeStringSlice(a, if (autocomplete) &.{ "equals", "contains", "matches", "autocomplete" } else &.{ "equals", "contains", "matches" });
        }
        entry.representations = try group.representations.toOwnedSlice(a);
        entry.field = group.field;
        group.field = null;
        result[i] = entry;
        initialized += 1;
    }
    return result;
}

fn logicalPublicSort(runtime: runtime_schema_mod.TableSchema, group: PublicFieldGroup) struct { supported: bool = false, state: []const u8 = "unsupported", requires_scoring: bool = false } {
    const field = group.field orelse return .{};
    if (group.kind == .computed and std.mem.eql(u8, field, "_score")) return .{ .supported = true, .state = "queryable", .requires_scoring = true };
    if (!group.sortable_candidate) return .{};
    const target = if (group.kind == .reserved and std.mem.eql(u8, field, "_id")) "_id" else target: {
        if (group.kind != .source) return .{};
        const selected = runtime_schema_mod.resolveLogicalDocValues(runtime, field) orelse return .{};
        if (!runtime_schema_mod.mappingIsSortable(selected.mapping)) return .{};
        break :target selected.field;
    };
    var state: ?[]const u8 = null;
    for (group.representations.items) |representation| {
        if (representation.field == null or !std.mem.eql(u8, representation.field.?, target)) continue;
        if (!representation.sortable) return .{};
        state = if (state) |prior| runtime_schema_mod.conservativeSortLifecycleState(prior, representation.sort_lifecycle_state) else representation.sort_lifecycle_state;
    }
    return if (state) |value| .{ .supported = true, .state = value } else .{};
}

fn takePublicFieldRepresentation(a: std.mem.Allocator, capability: *GeneratedFieldCapability) metadata_openapi.FieldRepresentation {
    const physical = capability.emitted_name orelse capability.field;
    if (capability.emitted_name != null) {
        if (capability.field) |unused| a.free(@constCast(unused));
    }
    const result = metadata_openapi.FieldRepresentation{
        .field = physical,
        .name = capability.name,
        .path_pattern = capability.path_pattern,
        .field_pattern = capability.field_pattern,
        .match_mapping_type = capability.match_mapping_type,
        .document_schema = capability.document_schema,
        .type = capability.type,
        .query_modes = capability.query_modes,
        .sortable = capability.sortable,
        .provenance = capability.provenance,
        .missing_null_policy = capability.missing_null_policy,
        .sort_lifecycle_state = capability.sort_lifecycle_state,
        .analyzer = capability.analyzer,
        .index_sort_position = capability.index_sort_position,
        .index_sort_order = capability.index_sort_order,
        .doc_value_coverage = capability.doc_value_coverage,
        .queryability_state = capability.queryability_state,
    };
    capability.field = null;
    capability.emitted_name = null;
    capability.name = null;
    capability.path_pattern = null;
    capability.field_pattern = null;
    capability.match_mapping_type = null;
    capability.document_schema = null;
    capability.query_modes = &.{};
    capability.provenance = "";
    capability.missing_null_policy = "";
    capability.sort_lifecycle_state = "";
    capability.analyzer = null;
    capability.index_sort_order = null;
    capability.doc_value_coverage = "";
    capability.queryability_state = "";
    return result;
}

fn optionalStringEql(left: ?[]const u8, right: ?[]const u8) bool {
    if (left == null or right == null) return left == null and right == null;
    return std.mem.eql(u8, left.?, right.?);
}

fn generatedFieldCapabilityAlloc(alloc: std.mem.Allocator, capability: runtime_schema_mod.FieldCapability) !GeneratedFieldCapability {
    var owned = GeneratedFieldCapability{
        .type = generatedAntflyType(capability.field_type),
        .query_modes = try dupeStringSlice(alloc, queryModesForFieldCapability(capability)),
        .sortable = capability.sortable,
        .doc_value_coverage = "",
        .provenance = "",
        .missing_null_policy = "",
        .queryability_state = "",
        .sort_lifecycle_state = "",
        .index_sort_position = if (capability.index_sort) |membership| @intCast(membership.position) else null,
    };
    errdefer freeGeneratedFieldCapability(alloc, owned);

    // Synthetic identity/score metadata is not a JSON source string. Its
    // existing query modes remain explicit instead of advertising value ops.
    const logical_field = if (std.mem.eql(u8, capability.provenance, "reserved")) null else capability.logical_field;
    owned.logical_field = try dupeOptionalString(alloc, logical_field);
    owned.name = try dupeOptionalString(alloc, capability.name);
    owned.field = try dupeOptionalString(alloc, capability.field);
    owned.path_pattern = try dupeOptionalString(alloc, capability.path_pattern);
    owned.field_pattern = try dupeOptionalString(alloc, capability.field_pattern);
    owned.match_mapping_type = try dupeOptionalString(alloc, capability.match_mapping_type);
    owned.emitted_name = try dupeOptionalString(alloc, capability.emitted_name);
    owned.document_schema = try dupeOptionalString(alloc, capability.document_schema);
    owned.doc_value_coverage = try alloc.dupe(u8, capability.doc_value_coverage);
    owned.provenance = try alloc.dupe(u8, capability.provenance);
    owned.missing_null_policy = try alloc.dupe(u8, capability.missing_null_policy);
    owned.queryability_state = try alloc.dupe(u8, capability.queryability_state);
    owned.sort_lifecycle_state = try alloc.dupe(u8, capability.sort_lifecycle_state);
    owned.analyzer = try dupeOptionalString(alloc, capability.analyzer);
    owned.index_sort_order = if (capability.index_sort) |membership| try alloc.dupe(u8, if (membership.desc) "desc" else "asc") else null;
    return owned;
}

fn dupeOptionalString(alloc: std.mem.Allocator, value: ?[]const u8) !?[]const u8 {
    return if (value) |text| try alloc.dupe(u8, text) else null;
}

fn replaceOwnedStringIfDifferent(alloc: std.mem.Allocator, target: *[]const u8, value: []const u8) !void {
    if (std.mem.eql(u8, target.*, value)) return;
    const owned = try alloc.dupe(u8, value);
    alloc.free(@constCast(target.*));
    target.* = owned;
}

fn dupeStringSlice(alloc: std.mem.Allocator, values: []const []const u8) ![]const []const u8 {
    if (values.len == 0) return &.{};
    const out = try alloc.alloc([]const u8, values.len);
    var initialized: usize = 0;
    errdefer {
        for (out[0..initialized]) |value| alloc.free(@constCast(value));
        alloc.free(out);
    }
    for (values, 0..) |value, i| {
        out[i] = try alloc.dupe(u8, value);
        initialized += 1;
    }
    return out;
}

fn freeOwnedStringSlice(alloc: std.mem.Allocator, values: []const []const u8) void {
    for (values) |value| alloc.free(@constCast(value));
    if (values.len > 0) alloc.free(@constCast(values));
}

fn freeGeneratedFieldCapabilitiesFromList(
    alloc: std.mem.Allocator,
    capabilities: *std.ArrayListUnmanaged(GeneratedFieldCapability),
) void {
    for (capabilities.items) |capability| freeGeneratedFieldCapability(alloc, capability);
    capabilities.deinit(alloc);
}

fn freeGeneratedFieldCapabilities(
    alloc: std.mem.Allocator,
    capabilities: []const metadata_openapi.FieldCapability,
) void {
    for (capabilities) |capability| freePublicGeneratedFieldCapability(alloc, capability);
    if (capabilities.len > 0) alloc.free(@constCast(capabilities));
}

fn freePublicGeneratedFieldCapability(alloc: std.mem.Allocator, capability: metadata_openapi.FieldCapability) void {
    if (capability.field) |field| alloc.free(@constCast(field));
    if (capability.kind.len > 0) alloc.free(@constCast(capability.kind));
    freeOwnedStringSlice(alloc, capability.value_operations);
    if (capability.sort_lifecycle_state.len > 0) alloc.free(@constCast(capability.sort_lifecycle_state));
    for (capability.representations) |representation| freePublicFieldRepresentation(alloc, representation);
    if (capability.representations.len > 0) alloc.free(@constCast(capability.representations));
}

fn freePublicFieldRepresentation(alloc: std.mem.Allocator, capability: metadata_openapi.FieldRepresentation) void {
    if (capability.name) |value| alloc.free(@constCast(value));
    if (capability.field) |value| alloc.free(@constCast(value));
    if (capability.path_pattern) |value| alloc.free(@constCast(value));
    if (capability.field_pattern) |value| alloc.free(@constCast(value));
    if (capability.match_mapping_type) |value| alloc.free(@constCast(value));
    if (capability.document_schema) |value| alloc.free(@constCast(value));
    freeOwnedStringSlice(alloc, capability.query_modes);
    if (capability.provenance.len > 0) alloc.free(@constCast(capability.provenance));
    if (capability.missing_null_policy.len > 0) alloc.free(@constCast(capability.missing_null_policy));
    if (capability.sort_lifecycle_state.len > 0) alloc.free(@constCast(capability.sort_lifecycle_state));
    if (capability.analyzer) |value| alloc.free(@constCast(value));
    if (capability.index_sort_order) |value| alloc.free(@constCast(value));
    if (capability.doc_value_coverage.len > 0) alloc.free(@constCast(capability.doc_value_coverage));
    if (capability.queryability_state.len > 0) alloc.free(@constCast(capability.queryability_state));
}

fn freeGeneratedFieldCapability(alloc: std.mem.Allocator, capability: GeneratedFieldCapability) void {
    if (capability.logical_field) |value| alloc.free(@constCast(value));
    if (capability.name) |value| alloc.free(@constCast(value));
    if (capability.field) |value| alloc.free(@constCast(value));
    if (capability.path_pattern) |value| alloc.free(@constCast(value));
    if (capability.field_pattern) |value| alloc.free(@constCast(value));
    if (capability.match_mapping_type) |value| alloc.free(@constCast(value));
    if (capability.emitted_name) |value| alloc.free(@constCast(value));
    if (capability.document_schema) |value| alloc.free(@constCast(value));
    freeOwnedStringSlice(alloc, capability.query_modes);
    if (capability.doc_value_coverage.len > 0) alloc.free(@constCast(capability.doc_value_coverage));
    if (capability.provenance.len > 0) alloc.free(@constCast(capability.provenance));
    if (capability.missing_null_policy.len > 0) alloc.free(@constCast(capability.missing_null_policy));
    if (capability.queryability_state.len > 0) alloc.free(@constCast(capability.queryability_state));
    if (capability.sort_lifecycle_state.len > 0) alloc.free(@constCast(capability.sort_lifecycle_state));
    if (capability.analyzer) |value| alloc.free(@constCast(value));
    if (capability.index_sort_order) |value| alloc.free(@constCast(value));
}

fn queryModesForFieldCapability(capability: runtime_schema_mod.FieldCapability) []const []const u8 {
    return switch (capability.field_type) {
        .text, .html => if (capability.searchable) &.{"full_text"} else &.{},
        .search_as_you_type => if (capability.searchable) &.{ "full_text", "autocomplete" } else &.{"autocomplete"},
        .substring => if (capability.searchable) &.{ "full_text", "substring" } else &.{"substring"},
        .keyword, .link => if (capability.filterable) &.{"exact"} else &.{},
        .numeric, .datetime => if (capability.filterable) &.{ "exact", "range" } else &.{},
        .boolean => if (capability.filterable) &.{"exact"} else &.{},
        .geopoint, .geoshape => if (capability.filterable) &.{"geo"} else &.{},
        .embedding, .blob => &.{},
    };
}

fn generatedAntflyType(value: runtime_schema_mod.AntflyType) metadata_openapi.AntflyType {
    return switch (value) {
        .search_as_you_type => .search_as_you_type,
        .substring => .substring,
        .keyword => .keyword,
        .text => .text,
        .html => .html,
        .numeric => .numeric,
        .embedding => .embedding,
        .link => .link,
        .boolean => .boolean,
        .datetime => .datetime,
        .geopoint => .geopoint,
        .geoshape => .geoshape,
        .blob => .blob,
    };
}

fn parseOptionalTableSchema(alloc: std.mem.Allocator, schema_json: []const u8) !?schema_openapi.TableSchema {
    if (schema_json.len == 0) return null;
    return try parseTableSchema(alloc, schema_json);
}

fn parseTableSchema(alloc: std.mem.Allocator, schema_json: []const u8) !schema_openapi.TableSchema {
    var scratch: std.heap.ArenaAllocator = .init(alloc);
    defer scratch.deinit();
    const temporary = scratch.allocator();
    var value = try std.json.parseFromSliceLeaky(std.json.Value, temporary, schema_json, .{ .parse_numbers = false });
    const schema_impl = @import("antfly_local_sources").schema_table_schema_impl;
    const canonical = if (schema_impl.hasFlatTtlFields(value)) blk: {
        try schema_impl.normalizeStoredTtl(temporary, &value);
        break :blk try std.json.Stringify.valueAlloc(temporary, value, .{});
    } else schema_json;
    var schema = try record_reader.parseFromSliceLeaky(schema_openapi.TableSchema, alloc, canonical, .{
        .allocate = .alloc_always,
        .ignore_unknown_fields = true,
        .parse_numbers = false,
    });
    try @import("relational_expression_contract.zig").canonicalizeOwnedSchema(alloc, &schema);
    return schema;
}

fn parseTableIndexes(
    alloc: std.mem.Allocator,
    indexes_json: []const u8,
) !std.json.ArrayHashMap(indexes_openapi.CreatedIndex) {
    // Use the same credential-free, legacy-aware projection as index reads.
    // Stored optional metadata may not satisfy the current CreatedIndex schema.
    const canonical_json = try indexes_api.encodeIndexConfigMap(alloc, indexes_json);
    defer alloc.free(canonical_json);
    return try record_reader.parseFromSliceLeaky(std.json.ArrayHashMap(indexes_openapi.CreatedIndex), alloc, canonical_json, .{
        .allocate = .alloc_always,
        .ignore_unknown_fields = true,
    });
}

fn parseReplicationSources(
    alloc: std.mem.Allocator,
    snapshot: *const metadata_api.AdminSnapshot,
    table: *const metadata_table_manager.TableRecord,
    include_replication_runtime: bool,
) ![]const metadata_openapi.ReplicationSource {
    const raw = if (include_replication_runtime)
        try encodeTableReplicationSourcesAlloc(alloc, snapshot, table)
    else
        table.replication_sources_json;
    return try record_reader.parseFromSliceLeaky([]metadata_openapi.ReplicationSource, alloc, raw, .{
        .allocate = .alloc_always,
        .ignore_unknown_fields = true,
    });
}

fn encodeTableReplicationSourcesAlloc(
    alloc: std.mem.Allocator,
    snapshot: *const metadata_api.AdminSnapshot,
    table: *const metadata_table_manager.TableRecord,
) ![]u8 {
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, table.replication_sources_json, .{});
    defer parsed.deinit();
    if (parsed.value != .array) return try alloc.dupe(u8, table.replication_sources_json);

    for (parsed.value.array.items, 0..) |*item, source_ordinal| {
        if (item.* != .object) continue;
        if (findReplicationSourceStatus(snapshot, table.table_id, @intCast(source_ordinal))) |status| {
            try item.object.put(alloc, "status", try replicationSourceStatusJsonValueAlloc(alloc, status.*));
        }
        if (findReplicationSourceActionHint(snapshot, table.table_id, @intCast(source_ordinal))) |hint| {
            try item.object.put(alloc, "action_hint", try replicationSourceActionHintJsonValueAlloc(alloc, hint.*));
        }
    }
    return try std.json.Stringify.valueAlloc(alloc, parsed.value, .{});
}

fn replicationSourceStatusJsonValueAlloc(
    alloc: std.mem.Allocator,
    status: metadata_table_manager.ReplicationSourceStatusRecord,
) !std.json.Value {
    var object = std.json.ObjectMap.empty;
    errdefer {
        var it = object.iterator();
        while (it.next()) |entry| {
            alloc.free(@constCast(entry.key_ptr.*));
            deinitJsonValue(alloc, entry.value_ptr);
        }
        object.deinit(alloc);
    }
    try putJsonStringField(alloc, &object, "source_kind", status.source_kind);
    try putJsonStringField(alloc, &object, "external_table", status.external_table);
    try putJsonStringField(alloc, &object, "cutover_mode", status.cutover_mode);
    try putJsonStringField(alloc, &object, "slot_name", status.slot_name);
    try putJsonStringField(alloc, &object, "publication_name", status.publication_name);
    try putJsonStringField(alloc, &object, "phase", status.phase);
    try putJsonStringField(alloc, &object, "checkpoint", status.checkpoint);
    try putJsonIntegerField(alloc, &object, "snapshot_offset", status.snapshot_offset);
    try putJsonStringField(alloc, &object, "prepared_checkpoint", status.prepared_checkpoint);
    try putJsonStringField(alloc, &object, "stream_checkpoint", status.stream_checkpoint);
    try putJsonStringField(alloc, &object, "last_error", status.last_error);
    try putJsonStringField(alloc, &object, "failure_class", status.failure_class);
    try putJsonIntegerField(alloc, &object, "lag_records", status.lag_records);
    try putJsonIntegerField(alloc, &object, "lag_millis", status.lag_millis);
    try putJsonIntegerField(alloc, &object, "consecutive_failures", status.consecutive_failures);
    try putJsonIntegerField(alloc, &object, "last_source_commit_at_ms", status.last_source_commit_at_ms);
    try putJsonIntegerField(alloc, &object, "last_success_at_ms", status.last_success_at_ms);
    try putJsonIntegerField(alloc, &object, "last_change_applied_at_ms", status.last_change_applied_at_ms);
    try putJsonIntegerField(alloc, &object, "updated_at_ms", status.updated_at_ms);
    return .{ .object = object };
}

fn replicationSourceActionHintJsonValueAlloc(
    alloc: std.mem.Allocator,
    hint: metadata_api.ReplicationSourceActionHint,
) !std.json.Value {
    var object = std.json.ObjectMap.empty;
    errdefer {
        var it = object.iterator();
        while (it.next()) |entry| {
            alloc.free(@constCast(entry.key_ptr.*));
            deinitJsonValue(alloc, entry.value_ptr);
        }
        object.deinit(alloc);
    }
    try putJsonStringField(alloc, &object, "action", hint.action);
    try putJsonStringField(alloc, &object, "reason", hint.reason);
    try putJsonStringField(alloc, &object, "reseed_exact_cutover_path", hint.reseed_exact_cutover_path);
    return .{ .object = object };
}

fn putJsonStringField(
    alloc: std.mem.Allocator,
    object: *std.json.ObjectMap,
    key: []const u8,
    value: []const u8,
) !void {
    try object.put(alloc, try alloc.dupe(u8, key), .{ .string = try alloc.dupe(u8, value) });
}

fn putJsonIntegerField(
    alloc: std.mem.Allocator,
    object: *std.json.ObjectMap,
    key: []const u8,
    value: u64,
) !void {
    try object.put(alloc, try alloc.dupe(u8, key), .{ .integer = @intCast(value) });
}

fn findReplicationSourceStatus(
    snapshot: *const metadata_api.AdminSnapshot,
    table_id: u64,
    source_ordinal: u32,
) ?*const metadata_table_manager.ReplicationSourceStatusRecord {
    for (snapshot.replication_source_statuses) |*status| {
        if (status.table_id == table_id and status.source_ordinal == source_ordinal) return status;
    }
    return null;
}

fn findReplicationSourceActionHint(
    snapshot: *const metadata_api.AdminSnapshot,
    table_id: u64,
    source_ordinal: u32,
) ?*const metadata_api.ReplicationSourceActionHint {
    for (snapshot.replication_source_action_hints) |*hint| {
        if (hint.table_id == table_id and hint.source_ordinal == source_ordinal) return hint;
    }
    return null;
}

fn findTableStorageStatus(
    storage_statuses: ?[]const TableStorageStatus,
    table_name: []const u8,
) ?TableStorageStatus {
    const items = storage_statuses orelse return null;
    for (items) |status| {
        if (std.mem.eql(u8, status.table_name, table_name)) return status;
    }
    return null;
}

fn appendJsonString(alloc: std.mem.Allocator, out: *std.ArrayListUnmanaged(u8), value: []const u8) !void {
    const escaped = try std.fmt.allocPrint(alloc, "{f}", .{std.json.fmt(value, .{})});
    defer alloc.free(escaped);
    try out.appendSlice(alloc, escaped);
}

fn deinitJsonValue(alloc: std.mem.Allocator, value: *std.json.Value) void {
    json_helpers.deinitJsonValue(alloc, value);
    value.* = .null;
}

fn stringifyJsonValue(alloc: std.mem.Allocator, value: std.json.Value) ![]u8 {
    return try std.fmt.allocPrint(alloc, "{f}", .{std.json.fmt(value, .{})});
}

fn isReservedIndexMetadataEntry(name: []const u8) bool {
    return @import("antfly_local_sources").api_local_indexes.isReservedIndexMetadataEntry(name);
}

fn encodeSingleTableIndex(
    alloc: std.mem.Allocator,
    table: *const metadata_table_manager.TableRecord,
    index_name: []const u8,
) !?[]u8 {
    var arena_impl = std.heap.ArenaAllocator.init(alloc);
    defer arena_impl.deinit();
    const value = (try buildSingleTableIndexValue(arena_impl.allocator(), table, index_name)) orelse return null;
    return try std.json.Stringify.valueAlloc(alloc, value, .{});
}

fn buildSingleTableIndexValue(
    alloc: std.mem.Allocator,
    table: *const metadata_table_manager.TableRecord,
    index_name: []const u8,
) !?std.json.Value {
    const source = if (table.indexes_json.len > 0) table.indexes_json else default_indexes_json;
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, source, .{});
    defer parsed.deinit();
    const root = switch (parsed.value) {
        .object => |object| object,
        else => return error.InvalidTableIndexMetadata,
    };
    const config = root.get(index_name) orelse return null;
    return try buildCanonicalIndexConfigValue(alloc, index_name, config);
}

const ApiIndexType = enum {
    full_text,
    embeddings,
    graph,
    algebraic,
};

fn buildCanonicalIndexConfigValue(
    alloc: std.mem.Allocator,
    index_name: []const u8,
    config: std.json.Value,
) !std.json.Value {
    if (config != .object) return error.InvalidTableIndexMetadata;
    const index_type = inferIndexType(index_name, config) orelse return error.InvalidTableIndexMetadata;

    var object = std.json.ObjectMap.empty;
    errdefer {
        var value: std.json.Value = .{ .object = object };
        deinitJsonValue(alloc, &value);
    }

    try object.put(alloc, try alloc.dupe(u8, "name"), .{ .string = try alloc.dupe(u8, index_name) });
    if (config.object.get("type") == null) {
        try object.put(alloc, try alloc.dupe(u8, "type"), .{ .string = try alloc.dupe(u8, switch (index_type) {
            .full_text => "full_text",
            .embeddings => "embeddings",
            .graph => "graph",
            .algebraic => "algebraic",
        }) });
    }

    var it = config.object.iterator();
    while (it.next()) |entry| {
        if (std.mem.eql(u8, entry.key_ptr.*, "name")) continue;
        try object.put(alloc, try alloc.dupe(u8, entry.key_ptr.*), try cloneJsonValueAlloc(alloc, entry.value_ptr.*));
    }
    return .{ .object = object };
}

fn projectInlineEnrichmentConfigsInTableStatusJson(alloc: std.mem.Allocator, encoded: []const u8) ![]u8 {
    var arena_impl = std.heap.ArenaAllocator.init(alloc);
    defer arena_impl.deinit();
    const arena = arena_impl.allocator();
    var parsed = try std.json.parseFromSlice(std.json.Value, arena, encoded, .{});
    redactInlineEnrichmentProducerConfigsFromTableStatuses(&parsed.value);
    return try std.json.Stringify.valueAlloc(alloc, parsed.value, .{ .emit_null_optional_fields = false });
}

fn publicArtifactEnrichmentsAlloc(alloc: std.mem.Allocator, indexes_json: []const u8) !?[]const indexes_openapi.EnrichmentConfig {
    const source = if (indexes_json.len > 0) indexes_json else default_indexes_json;
    const parsed = try std.json.parseFromSliceLeaky(std.json.Value, alloc, source, .{});
    if (parsed != .object) return error.InvalidTableIndexMetadata;
    var summaries = std.json.Array.init(alloc);
    try collectArtifactEnrichmentSummaries(alloc, parsed, &summaries);
    if (summaries.items.len == 0) return null;
    const out = try alloc.alloc(indexes_openapi.EnrichmentConfig, summaries.items.len);
    for (summaries.items, out) |item, *value| {
        var redacted = item;
        _ = redacted.object.swapRemove("producer_json");
        value.* = try record_reader.parseFromValueLeaky(indexes_openapi.EnrichmentConfig, alloc, redacted, .{ .ignore_unknown_fields = true });
    }
    return out;
}

/// Producer configuration is accepted on writes but is deliberately omitted
/// from table-status responses. Besides provider credentials, producer_json
/// can contain arbitrary nested reader configuration supplied by a client.
fn redactInlineEnrichmentProducerConfigsFromTableStatuses(value: *std.json.Value) void {
    switch (value.*) {
        .array => |*array| {
            for (array.items) |*item| redactInlineEnrichmentProducerConfigsFromTableStatus(item);
        },
        .object => redactInlineEnrichmentProducerConfigsFromTableStatus(value),
        else => {},
    }
}

fn redactInlineEnrichmentProducerConfigsFromTableStatus(value: *std.json.Value) void {
    if (value.* != .object) return;
    if (value.object.getPtr("indexes")) |indexes| {
        if (indexes.* == .object) {
            var it = indexes.object.iterator();
            while (it.next()) |entry| redactProducerConfigsFromEnrichmentArray(entry.value_ptr, "enrichments");
        }
    }
    redactProducerConfigsFromEnrichmentArray(value, "artifact_enrichments");
}

fn redactProducerConfigsFromEnrichmentArray(container: *std.json.Value, key: []const u8) void {
    if (container.* != .object) return;
    const enrichments = container.object.getPtr(key) orelse return;
    if (enrichments.* != .array) return;
    for (enrichments.array.items) |*enrichment| {
        if (enrichment.* == .object) _ = enrichment.object.swapRemove("producer_json");
    }
}

fn collectArtifactEnrichmentSummaries(
    alloc: std.mem.Allocator,
    value: std.json.Value,
    out: *std.json.Array,
) !void {
    switch (value) {
        .object => |object| {
            if (object.get("enrichments")) |enrichments| {
                if (enrichments == .array) {
                    for (enrichments.array.items) |item| {
                        if (item != .object) continue;
                        const name = item.object.get("name") orelse continue;
                        if (name != .string or artifactEnrichmentSummaryContains(out.*, name.string)) continue;
                        try out.append(try cloneJsonValueAlloc(alloc, item));
                    }
                }
            }
            var it = object.iterator();
            while (it.next()) |entry| {
                if (std.mem.eql(u8, entry.key_ptr.*, "enrichments") or index_metadata.isOpaqueEntry(entry.key_ptr.*)) continue;
                try collectArtifactEnrichmentSummaries(alloc, entry.value_ptr.*, out);
            }
        },
        .array => |array| {
            for (array.items) |item| try collectArtifactEnrichmentSummaries(alloc, item, out);
        },
        else => {},
    }
}

fn artifactEnrichmentSummaryContains(enrichments: std.json.Array, name: []const u8) bool {
    for (enrichments.items) |item| {
        if (item != .object) continue;
        const existing_name = item.object.get("name") orelse continue;
        if (existing_name == .string and std.mem.eql(u8, existing_name.string, name)) return true;
    }
    return false;
}

fn inferIndexType(index_name: []const u8, config: std.json.Value) ?ApiIndexType {
    if (config != .object) return null;
    if (config.object.get("type")) |type_value| {
        if (type_value != .string) return null;
        if (std.mem.eql(u8, type_value.string, "full_text")) return .full_text;
        if (std.mem.eql(u8, type_value.string, "embeddings")) return .embeddings;
        if (std.mem.eql(u8, type_value.string, "graph")) return .graph;
        if (std.mem.eql(u8, type_value.string, "algebraic")) return .algebraic;
        return null;
    }
    if (std.mem.eql(u8, index_name, default_full_text_index_name)) return .full_text;
    if (std.mem.startsWith(u8, index_name, "full_text_index_v")) return .full_text;
    if (std.mem.eql(u8, index_name, "default")) return .full_text;
    return null;
}

const parseJsonValueAlloc = @import("antfly_local_sources").api_local_tables.parseJsonValueAlloc;

const cloneJsonValueAlloc = @import("antfly_local_sources").api_local_tables.cloneJsonValueAlloc;

fn buildTableRuntimeSchemaDebug(
    alloc: std.mem.Allocator,
    table: *const metadata_table_manager.TableRecord,
    storage_status: ?TableStorageStatus,
) !TableRuntimeSchemaDebug {
    const runtime_schemas = try alloc.alloc(RuntimeSchemaDebugSchemaEntry, 2);
    runtime_schemas[0] = try buildTableSchemaDebugEntry(alloc, "active", table.schema_json);
    runtime_schemas[1] = try buildTableSchemaDebugEntry(alloc, "read", table.read_schema_json);
    const algebraic_capabilities = try alloc.alloc(AlgebraicCapabilityDebugEntry, 2);
    algebraic_capabilities[0] = try buildAlgebraicCapabilityDebugEntry(alloc, "active", table.name, table.schema_json);
    algebraic_capabilities[1] = try buildAlgebraicCapabilityDebugEntry(alloc, "read", table.name, table.read_schema_json);
    try annotateAlgebraicCapabilityLifecycle(alloc, table.schema_json, table.read_schema_json, algebraic_capabilities);
    return .{
        .runtime_schemas = runtime_schemas,
        .full_text_index_bindings = try buildFullTextIndexBindings(alloc, table, observedDynamicFieldCapabilitySetsFromStatus(storage_status)),
        .algebraic_capabilities = algebraic_capabilities,
    };
}

fn encodeTableRuntimeSchemaDebug(
    alloc: std.mem.Allocator,
    table: *const metadata_table_manager.TableRecord,
) ![]u8 {
    var arena_impl = std.heap.ArenaAllocator.init(alloc);
    defer arena_impl.deinit();
    const debug = try buildTableRuntimeSchemaDebug(arena_impl.allocator(), table, null);
    return try std.json.Stringify.valueAlloc(alloc, debug, .{ .emit_null_optional_fields = false });
}

fn buildTableIndexRuntimeSchemaDebug(
    alloc: std.mem.Allocator,
    table: *const metadata_table_manager.TableRecord,
    index_name: []const u8,
    observed_sets: []const table_reads.ObservedDynamicFieldCapabilitySet,
) !IndexRuntimeSchemaDebug {
    return .{
        .binding = try buildSingleIndexBinding(alloc, table, index_name, observed_sets),
    };
}

pub fn buildTableIndexRuntimeSchemaDebugValue(
    alloc: std.mem.Allocator,
    table: *const metadata_table_manager.TableRecord,
    index_name: []const u8,
) !std.json.Value {
    return try buildTableIndexRuntimeSchemaDebugValueWithObserved(alloc, table, index_name, &.{});
}

pub fn buildTableIndexRuntimeSchemaDebugValueWithObserved(
    alloc: std.mem.Allocator,
    table: *const metadata_table_manager.TableRecord,
    index_name: []const u8,
    observed_sets: []const table_reads.ObservedDynamicFieldCapabilitySet,
) !std.json.Value {
    const debug = try buildTableIndexRuntimeSchemaDebug(alloc, table, index_name, observed_sets);
    var object = std.json.ObjectMap.empty;
    errdefer {
        var value: std.json.Value = .{ .object = object };
        deinitJsonValue(alloc, &value);
    }
    try object.put(alloc, try alloc.dupe(u8, "binding"), try jsonValueFromRuntimeSchemaDebugBinding(alloc, debug.binding));
    return .{ .object = object };
}

fn encodeTableIndexRuntimeSchemaDebug(
    alloc: std.mem.Allocator,
    table: *const metadata_table_manager.TableRecord,
    index_name: []const u8,
) ![]u8 {
    var arena_impl = std.heap.ArenaAllocator.init(alloc);
    defer arena_impl.deinit();
    const debug = try buildTableIndexRuntimeSchemaDebug(arena_impl.allocator(), table, index_name);
    return try std.json.Stringify.valueAlloc(alloc, debug, .{ .emit_null_optional_fields = false });
}

fn jsonValueFromRuntimeSchemaDebugBinding(
    alloc: std.mem.Allocator,
    binding: RuntimeSchemaDebugBinding,
) !std.json.Value {
    var object = std.json.ObjectMap.empty;
    errdefer {
        var value: std.json.Value = .{ .object = object };
        deinitJsonValue(alloc, &value);
    }
    try object.put(alloc, try alloc.dupe(u8, "index_name"), .{ .string = try alloc.dupe(u8, binding.index_name) });
    try object.put(alloc, try alloc.dupe(u8, "status"), .{ .string = try alloc.dupe(u8, binding.status) });
    if (binding.schema_version) |schema_version| {
        try object.put(alloc, try alloc.dupe(u8, "schema_version"), .{ .integer = schema_version });
    }
    if (binding.schema_slot) |schema_slot| {
        try object.put(alloc, try alloc.dupe(u8, "schema_slot"), .{ .string = try alloc.dupe(u8, schema_slot) });
    }
    if (binding.runtime_schema) |runtime_schema| {
        try object.put(alloc, try alloc.dupe(u8, "runtime_schema"), try cloneJsonValueAlloc(alloc, runtime_schema));
    }
    if (binding.observed_dynamic_field_capabilities) |capabilities| {
        try object.put(alloc, try alloc.dupe(u8, "observed_dynamic_field_capabilities"), try cloneJsonValueAlloc(alloc, capabilities));
    }
    return .{ .object = object };
}

fn observedDynamicFieldCapabilitySetsFromStatus(
    storage_status: ?TableStorageStatus,
) []const table_reads.ObservedDynamicFieldCapabilitySet {
    return if (storage_status) |status| status.observed_dynamic_field_capability_sets else &.{};
}

fn observedDynamicFieldCapabilitiesForIndex(
    observed_sets: []const table_reads.ObservedDynamicFieldCapabilitySet,
    index_name: []const u8,
) ?[]const runtime_schema_mod.FieldCapability {
    for (observed_sets) |set| {
        if (std.mem.eql(u8, set.index_name, index_name)) return set.field_capabilities;
    }
    return null;
}

fn buildTableSchemaDebugEntry(
    alloc: std.mem.Allocator,
    slot: []const u8,
    schema_json: []const u8,
) !RuntimeSchemaDebugSchemaEntry {
    if (schema_json.len == 0) {
        return .{
            .slot = slot,
            .status = "missing",
        };
    }

    var parsed_schema = schema_mod.parseValidatedTableSchema(alloc, schema_json) catch |err| {
        return .{
            .slot = slot,
            .status = "error",
            .@"error" = @errorName(err),
        };
    };
    defer parsed_schema.deinit(alloc);

    const runtime_schema = schema_mod.deriveRuntimeTableSchema(alloc, parsed_schema) catch |err| {
        return .{
            .slot = slot,
            .status = "error",
            .@"error" = @errorName(err),
        };
    };
    defer runtime_schema_mod.freeSchema(alloc, runtime_schema);

    const runtime_schema_json = try runtimeSchemaJsonAlloc(alloc, runtime_schema);
    defer alloc.free(runtime_schema_json);
    return .{
        .slot = slot,
        .status = "ok",
        .schema_version = runtime_schema.version,
        .runtime_schema = try parseJsonValueAlloc(alloc, runtime_schema_json),
    };
}

fn buildAlgebraicCapabilityDebugEntry(
    alloc: std.mem.Allocator,
    slot: []const u8,
    table_name: []const u8,
    schema_json: []const u8,
) !AlgebraicCapabilityDebugEntry {
    if (schema_json.len == 0) {
        return .{
            .slot = slot,
            .status = "missing",
        };
    }

    var parsed_schema = schema_mod.parseValidatedTableSchema(alloc, schema_json) catch |err| {
        return .{
            .slot = slot,
            .status = "error",
            .@"error" = @errorName(err),
        };
    };
    defer parsed_schema.deinit(alloc);

    var plan = algebraic_mod.schema_capability.compilePlanAlloc(alloc, parsed_schema) catch |err| {
        return .{
            .slot = slot,
            .status = "error",
            .@"error" = @errorName(err),
        };
    };
    defer plan.deinit(alloc);
    const fingerprint = algebraic_mod.schema_capability.capabilityFingerprintAlloc(alloc, plan) catch |err| {
        return .{
            .slot = slot,
            .status = "error",
            .@"error" = @errorName(err),
        };
    };

    const config_json = algebraic_mod.schema_capability.configJsonFromPlanAlloc(alloc, table_name, plan) catch |err| {
        alloc.free(fingerprint);
        return .{
            .slot = slot,
            .status = "error",
            .@"error" = @errorName(err),
        };
    };
    defer alloc.free(config_json);

    return .{
        .slot = slot,
        .status = "ok",
        .schema_version = plan.schema_version,
        .capability_fingerprint = fingerprint,
        .lifecycle_status = "current",
        .group_field_count = countAlgebraicRole(plan, .group),
        .measure_field_count = countAlgebraicRole(plan, .measure),
        .time_field_count = countAlgebraicRole(plan, .time),
        .skipped_dynamic_fields = plan.skipped_dynamic_fields,
        .skipped_complex_fields = plan.skipped_complex_fields,
        .skipped_unbounded_fields = plan.skipped_unbounded_fields,
        .config = try parseJsonValueAlloc(alloc, config_json),
    };
}

fn annotateAlgebraicCapabilityLifecycle(
    alloc: std.mem.Allocator,
    active_schema_json: []const u8,
    read_schema_json: []const u8,
    entries: []AlgebraicCapabilityDebugEntry,
) !void {
    if (entries.len < 2 or active_schema_json.len == 0 or read_schema_json.len == 0) return;
    if (!std.mem.eql(u8, entries[0].status, "ok") or !std.mem.eql(u8, entries[1].status, "ok")) return;

    var active_schema = try schema_mod.parseValidatedTableSchema(alloc, active_schema_json);
    defer active_schema.deinit(alloc);
    var read_schema = try schema_mod.parseValidatedTableSchema(alloc, read_schema_json);
    defer read_schema.deinit(alloc);
    var active_plan = try algebraic_mod.schema_capability.compilePlanAlloc(alloc, active_schema);
    defer active_plan.deinit(alloc);
    var read_plan = try algebraic_mod.schema_capability.compilePlanAlloc(alloc, read_schema);
    defer read_plan.deinit(alloc);

    const impact = algebraic_mod.schema_capability.classifyChange(active_plan, read_plan);
    entries[1].change_added_fields = impact.added_fields;
    entries[1].change_removed_fields = impact.removed_fields;
    entries[1].change_changed_type_fields = impact.changed_type_fields;
    entries[1].compatible_additive = impact.compatible_additive;
    entries[1].requires_rebuild = impact.requires_rebuild;
    entries[1].lifecycle_status = if (impact.requires_rebuild)
        "rebuild_required"
    else if (impact.added_fields > 0)
        "compatible_additive"
    else
        "current";
}

fn countAlgebraicRole(
    plan: algebraic_mod.schema_capability.Plan,
    role: algebraic_mod.schema_capability.FieldRole,
) u32 {
    var count: u32 = 0;
    for (plan.fields) |field| {
        if (field.role == role) count += 1;
    }
    return count;
}

fn buildFullTextIndexBindings(
    alloc: std.mem.Allocator,
    table: *const metadata_table_manager.TableRecord,
    observed_sets: []const table_reads.ObservedDynamicFieldCapabilitySet,
) ![]RuntimeSchemaDebugBinding {
    const source = if (table.indexes_json.len > 0) table.indexes_json else default_indexes_json;
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, source, .{});
    defer parsed.deinit();
    const root = switch (parsed.value) {
        .object => |object| object,
        else => return error.InvalidTableIndexMetadata,
    };

    var count: usize = 0;
    var it = root.iterator();
    while (it.next()) |entry| {
        if (!isFullTextIndexConfig(entry.value_ptr.*)) continue;
        count += 1;
    }
    const bindings = try alloc.alloc(RuntimeSchemaDebugBinding, count);
    it = root.iterator();
    var index: usize = 0;
    while (it.next()) |entry| {
        if (!isFullTextIndexConfig(entry.value_ptr.*)) continue;
        bindings[index] = try buildSingleIndexBinding(alloc, table, entry.key_ptr.*, observed_sets);
        index += 1;
    }
    return bindings;
}

fn buildSingleIndexBinding(
    alloc: std.mem.Allocator,
    table: *const metadata_table_manager.TableRecord,
    index_name: []const u8,
    observed_sets: []const table_reads.ObservedDynamicFieldCapabilitySet,
) !RuntimeSchemaDebugBinding {
    const binding = try resolveFullTextIndexBinding(alloc, table, index_name);
    defer if (binding.runtime_schema_json) |value| alloc.free(value);
    return .{
        .index_name = index_name,
        .status = binding.status,
        .schema_version = binding.schema_version,
        .schema_slot = binding.schema_slot,
        .runtime_schema = if (binding.runtime_schema_json) |runtime_schema_json|
            try parseJsonValueAlloc(alloc, runtime_schema_json)
        else
            null,
        .observed_dynamic_field_capabilities = if (observedDynamicFieldCapabilitiesForIndex(observed_sets, index_name)) |capabilities|
            try runtimeFieldCapabilitiesJsonValueAlloc(alloc, capabilities)
        else
            null,
    };
}

const FullTextIndexBinding = struct {
    status: []const u8,
    schema_version: ?u32 = null,
    schema_slot: ?[]const u8 = null,
    runtime_schema_json: ?[]u8 = null,
};

fn resolveFullTextIndexBinding(
    alloc: std.mem.Allocator,
    table: *const metadata_table_manager.TableRecord,
    index_name: []const u8,
) !FullTextIndexBinding {
    const source = if (table.indexes_json.len > 0) table.indexes_json else default_indexes_json;
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, source, .{});
    defer parsed.deinit();
    const root = switch (parsed.value) {
        .object => |object| object,
        else => return error.InvalidTableIndexMetadata,
    };
    const config = root.get(index_name) orelse return .{ .status = "missing_index" };
    if (!isFullTextIndexConfig(config)) return .{ .status = "not_full_text" };

    const schema_version = fullTextSchemaVersionForIndex(alloc, table, index_name) orelse {
        return .{ .status = "unavailable" };
    };
    const compiled = try compileRuntimeSchemaJsonForVersion(alloc, table, schema_version);
    if (compiled) |entry| {
        return .{
            .status = "ok",
            .schema_version = schema_version,
            .schema_slot = entry.slot,
            .runtime_schema_json = entry.runtime_schema_json,
        };
    }
    return .{
        .status = "unavailable",
        .schema_version = schema_version,
    };
}

fn fullTextSchemaVersionForIndex(
    alloc: std.mem.Allocator,
    table: *const metadata_table_manager.TableRecord,
    index_name: []const u8,
) ?u32 {
    if (std.mem.eql(u8, index_name, "default") or std.mem.eql(u8, index_name, "full_text_index")) return 0;
    const prefix = "full_text_index_v";
    if (std.mem.startsWith(u8, index_name, prefix)) {
        return std.fmt.parseInt(u32, index_name[prefix.len..], 10) catch null;
    }

    const active_name = full_text_indexes.selectPublishedFullTextIndexNameAlloc(
        alloc,
        table.schema_json,
        table.read_schema_json,
        table.indexes_json,
        table.full_text_read_index,
    ) catch return null;
    defer if (active_name) |value| alloc.free(value);
    if (active_name == null or !std.mem.eql(u8, active_name.?, index_name)) return null;
    return if (table.read_schema_json.len > 0)
        schemaVersion(table.read_schema_json) catch null
    else
        schemaVersion(table.schema_json) catch null;
}

const CompiledRuntimeSchemaJson = struct {
    slot: []const u8,
    runtime_schema_json: []u8,
};

fn compileRuntimeSchemaJsonForVersion(
    alloc: std.mem.Allocator,
    table: *const metadata_table_manager.TableRecord,
    version: u32,
) !?CompiledRuntimeSchemaJson {
    if (table.schema_json.len > 0) {
        const active_version = schemaVersion(table.schema_json) catch null;
        if (active_version != null and active_version.? == version) {
            const runtime_schema_json = try compileRuntimeSchemaJson(alloc, table.schema_json);
            return .{ .slot = "active", .runtime_schema_json = runtime_schema_json };
        }
    }
    if (table.read_schema_json.len > 0) {
        const read_version = schemaVersion(table.read_schema_json) catch null;
        if (read_version != null and read_version.? == version) {
            const runtime_schema_json = try compileRuntimeSchemaJson(alloc, table.read_schema_json);
            return .{ .slot = "read", .runtime_schema_json = runtime_schema_json };
        }
    }
    return null;
}

fn compileRuntimeSchemaJson(alloc: std.mem.Allocator, schema_json: []const u8) ![]u8 {
    return (try compileRuntimeSchemaJsonWithRequirements(alloc, schema_json)).json;
}

const CompiledRuntimeDefinition = struct {
    json: []u8,
    requirements: runtime_schema_mod.ReaderRequirements,
};

fn compileRuntimeSchemaJsonWithRequirements(alloc: std.mem.Allocator, schema_json: []const u8) !CompiledRuntimeDefinition {
    var prepared = try schema_mod.PreparedSchemaDefinition.init(alloc, schema_json);
    defer prepared.deinit(alloc);
    return .{ .json = try runtimeSchemaJsonAlloc(alloc, prepared.runtime_schema), .requirements = prepared.readerRequirements() };
}

fn runtimeSchemaJsonAlloc(
    alloc: std.mem.Allocator,
    schema: runtime_schema_mod.TableSchema,
) ![]u8 {
    var out = std.ArrayListUnmanaged(u8).empty;
    defer out.deinit(alloc);
    try appendRuntimeSchemaObject(alloc, &out, schema);
    return try out.toOwnedSlice(alloc);
}

fn runtimeFieldCapabilitiesJsonValueAlloc(
    alloc: std.mem.Allocator,
    capabilities: []const runtime_schema_mod.FieldCapability,
) !std.json.Value {
    var out = std.ArrayListUnmanaged(u8).empty;
    defer out.deinit(alloc);
    try out.append(alloc, '[');
    for (capabilities, 0..) |capability, i| {
        try appendRuntimeFieldCapability(alloc, &out, i > 0, capability);
    }
    try out.append(alloc, ']');
    return try parseJsonValueAlloc(alloc, out.items);
}

fn appendRuntimeSchemaObject(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    schema: runtime_schema_mod.TableSchema,
) !void {
    try out.append(alloc, '{');
    try appendJsonString(alloc, out, "version");
    try out.append(alloc, ':');
    const version_text = try std.fmt.allocPrint(alloc, "{d}", .{schema.version});
    defer alloc.free(version_text);
    try out.appendSlice(alloc, version_text);
    try out.appendSlice(alloc, ",\"default_type\":");
    try appendJsonString(alloc, out, schema.default_type);
    try out.appendSlice(alloc, ",\"ttl_field\":");
    try appendJsonString(alloc, out, schema.ttl_field);
    try out.appendSlice(alloc, ",\"ttl_duration_ns\":");
    const ttl_text = try std.fmt.allocPrint(alloc, "{d}", .{schema.ttl_duration_ns});
    defer alloc.free(ttl_text);
    try out.appendSlice(alloc, ttl_text);
    try out.appendSlice(alloc, ",\"enforce_types\":");
    try out.appendSlice(alloc, if (schema.enforce_types) "true" else "false");
    try out.appendSlice(alloc, ",\"index_sort\":[");
    for (schema.index_sort, 0..) |field, i| {
        if (i > 0) try out.append(alloc, ',');
        try out.append(alloc, '{');
        try appendJsonString(alloc, out, "field");
        try out.append(alloc, ':');
        try appendJsonString(alloc, out, field.field);
        try out.appendSlice(alloc, ",\"order\":");
        try appendJsonString(alloc, out, if (field.desc) "desc" else "asc");
        try out.append(alloc, '}');
    }
    try out.appendSlice(alloc, "],\"dynamic_templates\":[");
    for (schema.dynamic_templates, 0..) |tmpl, i| {
        if (i > 0) try out.append(alloc, ',');
        try out.append(alloc, '{');
        try appendJsonString(alloc, out, "name");
        try out.append(alloc, ':');
        try appendJsonString(alloc, out, tmpl.name);
        if (tmpl.match_pattern) |value| {
            try out.appendSlice(alloc, ",\"match\":");
            try appendJsonString(alloc, out, value);
        }
        if (tmpl.unmatch_pattern) |value| {
            try out.appendSlice(alloc, ",\"unmatch\":");
            try appendJsonString(alloc, out, value);
        }
        if (tmpl.path_match) |value| {
            try out.appendSlice(alloc, ",\"path_match\":");
            try appendJsonString(alloc, out, value);
        }
        if (tmpl.path_unmatch) |value| {
            try out.appendSlice(alloc, ",\"path_unmatch\":");
            try appendJsonString(alloc, out, value);
        }
        if (tmpl.match_mapping_type) |value| {
            try out.appendSlice(alloc, ",\"match_mapping_type\":");
            try appendJsonString(alloc, out, value);
        }
        try out.appendSlice(alloc, ",\"mapping\":{");
        try appendJsonString(alloc, out, "type");
        try out.append(alloc, ':');
        try appendJsonString(alloc, out, antflyTypeName(tmpl.mapping.field_type));
        try out.appendSlice(alloc, ",\"index\":");
        try out.appendSlice(alloc, if (tmpl.mapping.do_index) "true" else "false");
        try out.appendSlice(alloc, ",\"store\":");
        try out.appendSlice(alloc, if (tmpl.mapping.store) "true" else "false");
        try out.appendSlice(alloc, ",\"sortable\":");
        try out.appendSlice(alloc, if (tmpl.mapping.sortable) "true" else "false");
        try out.appendSlice(alloc, ",\"missing_null_policy\":");
        try appendJsonString(alloc, out, runtime_schema_mod.missingNullPolicyName(tmpl.mapping.missing_null_policy));
        try out.appendSlice(alloc, ",\"include_in_all\":");
        try out.appendSlice(alloc, if (tmpl.mapping.include_in_all) "true" else "false");
        try out.appendSlice(alloc, ",\"analyzer\":");
        try appendJsonString(alloc, out, tmpl.mapping.analyzer);
        try out.appendSlice(alloc, "}}");
    }
    try out.appendSlice(alloc, "],\"exact_fields\":[");
    for (schema.exact_fields, 0..) |field, i| {
        if (i > 0) try out.append(alloc, ',');
        try out.append(alloc, '{');
        try appendJsonString(alloc, out, "source_field");
        try out.append(alloc, ':');
        try appendJsonString(alloc, out, field.source_field);
        try out.append(alloc, ',');
        try appendJsonString(alloc, out, "field");
        try out.append(alloc, ':');
        try appendJsonString(alloc, out, field.field);
        try out.appendSlice(alloc, ",\"mapping\":{");
        try appendJsonString(alloc, out, "type");
        try out.append(alloc, ':');
        try appendJsonString(alloc, out, antflyTypeName(field.mapping.field_type));
        try out.appendSlice(alloc, ",\"index\":");
        try out.appendSlice(alloc, if (field.mapping.do_index) "true" else "false");
        try out.appendSlice(alloc, ",\"store\":");
        try out.appendSlice(alloc, if (field.mapping.store) "true" else "false");
        try out.appendSlice(alloc, ",\"doc_values\":");
        try out.appendSlice(alloc, if (field.mapping.doc_values) "true" else "false");
        try out.appendSlice(alloc, ",\"sortable\":");
        try out.appendSlice(alloc, if (field.mapping.sortable) "true" else "false");
        try out.appendSlice(alloc, ",\"missing_null_policy\":");
        try appendJsonString(alloc, out, runtime_schema_mod.missingNullPolicyName(field.mapping.missing_null_policy));
        try out.appendSlice(alloc, ",\"include_in_all\":");
        try out.appendSlice(alloc, if (field.mapping.include_in_all) "true" else "false");
        try out.appendSlice(alloc, ",\"analyzer\":");
        try appendJsonString(alloc, out, field.mapping.analyzer);
        try out.appendSlice(alloc, "}}");
    }
    try out.appendSlice(alloc, "],\"declared_fields\":[");
    for (schema.declared_fields, 0..) |field, i| {
        if (i > 0) try out.append(alloc, ',');
        try out.append(alloc, '{');
        try appendJsonString(alloc, out, "field");
        try out.append(alloc, ':');
        try appendJsonString(alloc, out, field.field);
        try out.appendSlice(alloc, ",\"mapping\":{");
        try appendJsonString(alloc, out, "type");
        try out.append(alloc, ':');
        try appendJsonString(alloc, out, antflyTypeName(field.mapping.field_type));
        try out.appendSlice(alloc, ",\"index\":");
        try out.appendSlice(alloc, if (field.mapping.do_index) "true" else "false");
        try out.appendSlice(alloc, ",\"store\":");
        try out.appendSlice(alloc, if (field.mapping.store) "true" else "false");
        try out.appendSlice(alloc, ",\"sortable\":");
        try out.appendSlice(alloc, if (field.mapping.sortable) "true" else "false");
        try out.appendSlice(alloc, ",\"missing_null_policy\":");
        try appendJsonString(alloc, out, runtime_schema_mod.missingNullPolicyName(field.mapping.missing_null_policy));
        try out.appendSlice(alloc, ",\"analyzer\":");
        try appendJsonString(alloc, out, field.mapping.analyzer);
        try out.appendSlice(alloc, "}}");
    }
    try out.appendSlice(alloc, "],\"field_capabilities\":[");
    try appendRuntimeFieldCapabilities(alloc, out, schema);
    try out.appendSlice(alloc, "],\"full_text_documents\":[");
    for (schema.full_text_documents, 0..) |doc, doc_idx| {
        if (doc_idx > 0) try out.append(alloc, ',');
        try out.append(alloc, '{');
        try appendJsonString(alloc, out, "name");
        try out.append(alloc, ':');
        try appendJsonString(alloc, out, doc.name);
        try out.appendSlice(alloc, ",\"fields\":[");
        for (doc.fields, 0..) |field, field_idx| {
            if (field_idx > 0) try out.append(alloc, ',');
            try out.append(alloc, '{');
            try appendJsonString(alloc, out, "path");
            try out.append(alloc, ':');
            try appendJsonString(alloc, out, field.path);
            try out.appendSlice(alloc, ",\"emitted_name\":");
            try appendJsonString(alloc, out, field.emitted_name);
            try out.appendSlice(alloc, ",\"analyzer\":");
            try appendJsonString(alloc, out, field.analyzer);
            try out.appendSlice(alloc, ",\"include_in_all\":");
            try out.appendSlice(alloc, if (field.include_in_all) "true" else "false");
            try out.append(alloc, '}');
        }
        try out.appendSlice(alloc, "],\"dynamic_rules\":[");
        for (doc.dynamic_rules, 0..) |rule, rule_idx| {
            if (rule_idx > 0) try out.append(alloc, ',');
            try out.append(alloc, '{');
            try appendJsonString(alloc, out, "parent_path");
            try out.append(alloc, ':');
            try appendJsonString(alloc, out, rule.parent_path);
            if (rule.segment_pattern) |segment_pattern| {
                try out.appendSlice(alloc, ",\"segment_pattern\":");
                try appendJsonString(alloc, out, segment_pattern);
            }
            try out.appendSlice(alloc, ",\"relative_path\":");
            try appendJsonString(alloc, out, rule.relative_path);
            try out.appendSlice(alloc, ",\"variants\":[");
            for (rule.variants, 0..) |variant, variant_idx| {
                if (variant_idx > 0) try out.append(alloc, ',');
                try out.append(alloc, '{');
                try appendJsonString(alloc, out, "suffix");
                try out.append(alloc, ':');
                try appendJsonString(alloc, out, variant.suffix);
                try out.appendSlice(alloc, ",\"analyzer\":");
                try appendJsonString(alloc, out, variant.analyzer);
                try out.appendSlice(alloc, ",\"include_in_all\":");
                try out.appendSlice(alloc, if (variant.include_in_all) "true" else "false");
                try out.append(alloc, '}');
            }
            try out.appendSlice(alloc, "]}");
        }
        try out.appendSlice(alloc, "],\"open_dynamic_paths\":[");
        for (doc.open_dynamic_paths, 0..) |path, open_idx| {
            if (open_idx > 0) try out.append(alloc, ',');
            try appendJsonString(alloc, out, path);
        }
        try out.appendSlice(alloc, "],\"infer_type_dynamic_paths\":[");
        for (doc.infer_type_dynamic_paths, 0..) |path, infer_idx| {
            if (infer_idx > 0) try out.append(alloc, ',');
            try appendJsonString(alloc, out, path);
        }
        try out.appendSlice(alloc, "],\"declared_paths\":[");
        for (doc.declared_paths, 0..) |path, declared_idx| {
            if (declared_idx > 0) try out.append(alloc, ',');
            try appendJsonString(alloc, out, path);
        }
        try out.appendSlice(alloc, "],\"unindexed_paths\":[");
        for (doc.unindexed_paths, 0..) |path, unindexed_idx| {
            if (unindexed_idx > 0) try out.append(alloc, ',');
            try appendJsonString(alloc, out, path);
        }
        try out.appendSlice(alloc, "]}");
    }
    try out.appendSlice(alloc, "]}");
}

fn appendRuntimeFieldCapabilities(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    schema: runtime_schema_mod.TableSchema,
) !void {
    const capabilities = try runtime_schema_mod.fieldCapabilitiesAlloc(alloc, schema);
    defer runtime_schema_mod.freeFieldCapabilities(alloc, capabilities);

    for (capabilities, 0..) |capability, i| {
        try appendRuntimeFieldCapability(alloc, out, i > 0, capability);
    }
}

fn appendRuntimeFieldCapability(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    needs_comma: bool,
    capability: runtime_schema_mod.FieldCapability,
) !void {
    if (needs_comma) try out.append(alloc, ',');
    try out.append(alloc, '{');

    var field_count: usize = 0;
    try appendOptionalJsonStringField(alloc, out, "name", capability.name, &field_count);
    try appendOptionalJsonStringField(alloc, out, "field", capability.field, &field_count);
    try appendOptionalJsonStringField(alloc, out, "path_pattern", capability.path_pattern, &field_count);
    try appendOptionalJsonStringField(alloc, out, "field_pattern", capability.field_pattern, &field_count);
    try appendOptionalJsonStringField(alloc, out, "match_mapping_type", capability.match_mapping_type, &field_count);
    try appendOptionalJsonStringField(alloc, out, "emitted_name", capability.emitted_name, &field_count);
    try appendOptionalJsonStringField(alloc, out, "document_schema", capability.document_schema, &field_count);
    if (field_count > 0) try out.append(alloc, ',');
    try appendJsonString(alloc, out, "type");
    try out.append(alloc, ':');
    try appendJsonString(alloc, out, antflyTypeName(capability.field_type));
    try out.appendSlice(alloc, ",\"query_modes\":[");
    for (queryModesForFieldCapability(capability), 0..) |mode, mode_idx| {
        if (mode_idx > 0) try out.append(alloc, ',');
        try appendJsonString(alloc, out, mode);
    }
    try out.append(alloc, ']');
    try out.appendSlice(alloc, ",\"sortable\":");
    try appendJsonBool(out, alloc, capability.sortable);
    try out.appendSlice(alloc, ",\"doc_value_coverage\":");
    try appendJsonString(alloc, out, capability.doc_value_coverage);
    try out.appendSlice(alloc, ",\"provenance\":");
    try appendJsonString(alloc, out, capability.provenance);
    try out.appendSlice(alloc, ",\"missing_null_policy\":");
    try appendJsonString(alloc, out, capability.missing_null_policy);
    try out.appendSlice(alloc, ",\"queryability_state\":");
    try appendJsonString(alloc, out, capability.queryability_state);
    try out.appendSlice(alloc, ",\"sort_lifecycle_state\":");
    try appendJsonString(alloc, out, capability.sort_lifecycle_state);
    if (capability.analyzer) |analyzer| {
        try out.appendSlice(alloc, ",\"analyzer\":");
        try appendJsonString(alloc, out, analyzer);
    }
    if (capability.index_sort) |membership| {
        try out.appendSlice(alloc, ",\"index_sort_position\":");
        const text = try std.fmt.allocPrint(alloc, "{d}", .{membership.position});
        defer alloc.free(text);
        try out.appendSlice(alloc, text);
        try out.appendSlice(alloc, ",\"index_sort_order\":");
        try appendJsonString(alloc, out, if (membership.desc) "desc" else "asc");
    }
    try out.append(alloc, '}');
}

fn appendOptionalJsonStringField(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    name: []const u8,
    maybe_value: ?[]const u8,
    field_count: *usize,
) !void {
    const value = maybe_value orelse return;
    if (field_count.* > 0) try out.append(alloc, ',');
    field_count.* += 1;
    try appendJsonString(alloc, out, name);
    try out.append(alloc, ':');
    try appendJsonString(alloc, out, value);
}

fn appendJsonBool(out: *std.ArrayListUnmanaged(u8), alloc: std.mem.Allocator, value: bool) !void {
    try out.appendSlice(alloc, if (value) "true" else "false");
}

fn antflyTypeName(value: runtime_schema_mod.AntflyType) []const u8 {
    return switch (value) {
        .text => "text",
        .keyword => "keyword",
        .numeric => "numeric",
        .embedding => "embedding",
        .link => "link",
        .boolean => "boolean",
        .datetime => "datetime",
        .geopoint => "geopoint",
        .geoshape => "geoshape",
        .blob => "blob",
        .html => "html",
        .search_as_you_type => "search_as_you_type",
        .substring => "substring",
    };
}

pub fn queryNeedsPrimaryTextIndex(req: db_mod.types.SearchRequest) bool {
    if (@import("antfly_local_sources").storage_db_query_control_contract.singleSparseStatement(req)) return false;
    if (req.hierarchy_children != null) return false;
    if (req.full_text != null) return true;
    if (req.filter_query_json.len > 0 or req.exclusion_query_json.len > 0 or req.list_filters.len > 0 or req.doc_filter_bindings.len > 0) return true;
    if (req.full_text_queries.len > 0) return false;

    return switch (req.query) {
        .match_none,
        .match_all,
        .phrase,
        .multi_phrase,
        .term,
        .fuzzy,
        .numeric_range,
        .date_range,
        .doc_id,
        .bool_field,
        .geo_distance,
        .geo_bbox,
        .term_range,
        .ip_range,
        .geo_shape,
        .match,
        .match_phrase,
        .prefix,
        .wildcard,
        .regexp,
        => true,
        else => false,
    };
}

pub fn schemaVersion(schema_json: []const u8) !u32 {
    return schemaVersionAlloc(std.heap.page_allocator, schema_json);
}

pub fn schemaVersionAlloc(alloc: std.mem.Allocator, schema_json: []const u8) !u32 {
    if (schema_json.len == 0) return 0;
    // Skip schema bodies and index definitions when only the version is needed.
    const Header = struct { version: std.json.Value = .{ .integer = 0 } };
    var parsed = record_reader.parseFromSlice(Header, alloc, schema_json, .{ .ignore_unknown_fields = true }) catch |err| switch (err) {
        error.UnexpectedToken => return error.InvalidSchemaUpdateRequest,
        else => return err,
    };
    defer parsed.deinit();
    return switch (parsed.value.version) {
        .integer => |value| std.math.cast(u32, value) orelse error.InvalidSchemaUpdateRequest,
        else => error.InvalidSchemaUpdateRequest,
    };
}

pub fn schemasSemanticallyEqual(alloc: std.mem.Allocator, current_schema_json: []const u8, next_schema_json: []const u8) !bool {
    return (try compareSchemaDefinitions(alloc, current_schema_json, next_schema_json)).equal;
}

const SchemaComparison = struct {
    equal: bool,
    next_requirements: runtime_schema_mod.ReaderRequirements,
    previous_requirements: ?runtime_schema_mod.ReaderRequirements = null,
};

fn compareSchemaDefinitions(alloc: std.mem.Allocator, current_schema_json: []const u8, next_schema_json: []const u8) !SchemaComparison {
    // Version is backend-owned, so derive both schemas at the same synthetic
    // generation and compare their canonical runtime behavior. This treats
    // omitted fields and their explicit defaults as equal, ignores object key
    // order, and still preserves meaningful ordering such as template rules.
    const current_normalized = try normalizeSchemaVersion(alloc, current_schema_json, 0);
    defer alloc.free(current_normalized);
    const next_normalized = try normalizeSchemaVersion(alloc, next_schema_json, 0);
    defer alloc.free(next_normalized);

    const next_definition = try compileRuntimeSchemaJsonWithRequirements(alloc, next_normalized);
    defer alloc.free(next_definition.json);
    var result: SchemaComparison = .{ .equal = false, .next_requirements = next_definition.requirements };
    const current_definition = compileRuntimeSchemaJsonWithRequirements(alloc, current_normalized) catch |err| switch (err) {
        // Let a valid update repair catalog state written by an older schema
        // implementation. Allocation failure remains operational and must not
        // be mistaken for a semantic difference.
        error.OutOfMemory => return err,
        else => return result,
    };
    defer alloc.free(current_definition.json);
    result.previous_requirements = current_definition.requirements;

    if (!try sourceSchemasSemanticallyEqual(alloc, current_normalized, next_normalized)) return result;

    var current = try json_helpers.parseJsonValueAlloc(alloc, current_definition.json);
    defer current.deinit();
    var next = try json_helpers.parseJsonValueAlloc(alloc, next_definition.json);
    defer next.deinit();

    const current_canonical = try canonicalSchemaJsonAlloc(alloc, current.value, null, .runtime);
    defer alloc.free(current_canonical);
    const next_canonical = try canonicalSchemaJsonAlloc(alloc, next.value, null, .runtime);
    defer alloc.free(next_canonical);
    result.equal = std.mem.eql(u8, current_canonical, next_canonical);
    return result;
}

const CanonicalSchemaKind = enum {
    source,
    runtime,
};

fn sourceSchemasSemanticallyEqual(
    alloc: std.mem.Allocator,
    current_schema_json: []const u8,
    next_schema_json: []const u8,
) !bool {
    var current = try json_helpers.parseJsonValueAlloc(alloc, current_schema_json);
    defer current.deinit();
    var next = try json_helpers.parseJsonValueAlloc(alloc, next_schema_json);
    defer next.deinit();
    normalizeSourceSchemaTopLevelDefaults(&current.value);
    normalizeSourceSchemaTopLevelDefaults(&next.value);

    const current_canonical = try canonicalSchemaJsonAlloc(alloc, current.value, null, .source);
    defer alloc.free(current_canonical);
    const next_canonical = try canonicalSchemaJsonAlloc(alloc, next.value, null, .source);
    defer alloc.free(next_canonical);
    return std.mem.eql(u8, current_canonical, next_canonical);
}

fn normalizeSourceSchemaTopLevelDefaults(value: *std.json.Value) void {
    if (value.* != .object) return;
    const object = &value.object;
    const removable = [_][]const u8{
        "default_type",
        "ttl_duration_ns",
        "ttl_field",
        "enforce_types",
        "document_schemas",
        "dynamic_templates",
        "index_sort",
    };
    for (removable) |name| {
        const field = object.get(name) orelse continue;
        const is_default = if (field == .null)
            true
        else if (std.mem.eql(u8, name, "default_type"))
            field == .string and field.string.len == 0
        else if (std.mem.eql(u8, name, "ttl_duration_ns"))
            field == .integer and field.integer == 0
        else if (std.mem.eql(u8, name, "ttl_field"))
            field == .string and std.mem.eql(u8, field.string, "_timestamp")
        else if (std.mem.eql(u8, name, "enforce_types"))
            field == .bool and !field.bool
        else if (std.mem.eql(u8, name, "document_schemas"))
            field == .object and field.object.count() == 0
        else
            field == .array and field.array.items.len == 0;
        if (is_default) _ = object.orderedRemove(name);
    }
}

fn schemaArrayIsUnordered(kind: CanonicalSchemaKind, field_name: ?[]const u8) bool {
    const name = field_name orelse return false;
    return switch (kind) {
        .source => std.mem.eql(u8, name, "required") or
            std.mem.eql(u8, name, "enum") or
            std.mem.eql(u8, name, "type") or
            std.mem.eql(u8, name, "x-antfly-types") or
            std.mem.eql(u8, name, "x-antfly-include-in-all") or
            std.mem.eql(u8, name, "allOf") or
            std.mem.eql(u8, name, "anyOf") or
            std.mem.eql(u8, name, "oneOf"),
        // Keep dynamic_rules ordered: the document mapper uses first-match
        // precedence, so swapping two overlapping rules changes indexing.
        .runtime => std.mem.eql(u8, name, "field_capabilities") or
            std.mem.eql(u8, name, "full_text_documents") or
            std.mem.eql(u8, name, "fields") or
            std.mem.eql(u8, name, "variants") or
            std.mem.eql(u8, name, "open_dynamic_paths") or
            std.mem.eql(u8, name, "infer_type_dynamic_paths") or
            std.mem.eql(u8, name, "declared_paths") or
            std.mem.eql(u8, name, "unindexed_paths"),
    };
}

fn canonicalSchemaJsonAlloc(
    alloc: std.mem.Allocator,
    value: std.json.Value,
    field_name: ?[]const u8,
    kind: CanonicalSchemaKind,
) std.mem.Allocator.Error![]u8 {
    var out = std.ArrayListUnmanaged(u8).empty;
    errdefer out.deinit(alloc);
    try appendCanonicalSchemaJson(alloc, &out, value, field_name, kind);
    return try out.toOwnedSlice(alloc);
}

fn appendCanonicalSchemaJson(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    value: std.json.Value,
    field_name: ?[]const u8,
    kind: CanonicalSchemaKind,
) std.mem.Allocator.Error!void {
    switch (value) {
        .object => |object| {
            const keys = try alloc.alloc([]const u8, object.count());
            defer alloc.free(keys);
            var key_index: usize = 0;
            var it = object.iterator();
            while (it.next()) |entry| : (key_index += 1) keys[key_index] = entry.key_ptr.*;
            @import("sort_strings.zig").sort(keys);

            try out.append(alloc, '{');
            for (keys, 0..) |key, index| {
                if (index > 0) try out.append(alloc, ',');
                try appendJsonString(alloc, out, key);
                try out.append(alloc, ':');
                try appendCanonicalSchemaJson(alloc, out, object.get(key).?, key, kind);
            }
            try out.append(alloc, '}');
        },
        .array => |array| {
            try out.append(alloc, '[');
            if (schemaArrayIsUnordered(kind, field_name)) {
                // Canonicalize and sort once instead of performing quadratic
                // pairwise matching for schemas with many derived fields.
                const items = try alloc.alloc([]u8, array.items.len);
                var initialized: usize = 0;
                defer {
                    for (items[0..initialized]) |item| alloc.free(item);
                    alloc.free(items);
                }
                for (array.items) |item| {
                    items[initialized] = try canonicalSchemaJsonAlloc(alloc, item, null, kind);
                    initialized += 1;
                }
                stable_sort.sort([]u8, items, {}, struct {
                    fn lessThan(_: void, lhs: []const u8, rhs: []const u8) bool {
                        return std.mem.order(u8, lhs, rhs) == .lt;
                    }
                }.lessThan);
                for (items, 0..) |item, index| {
                    if (index > 0) try out.append(alloc, ',');
                    try out.appendSlice(alloc, item);
                }
            } else {
                for (array.items, 0..) |item, index| {
                    if (index > 0) try out.append(alloc, ',');
                    try appendCanonicalSchemaJson(alloc, out, item, null, kind);
                }
            }
            try out.append(alloc, ']');
        },
        else => {
            const encoded = try stringifyJsonValue(alloc, value);
            defer alloc.free(encoded);
            try out.appendSlice(alloc, encoded);
        },
    }
}

pub fn normalizeSchemaVersion(alloc: std.mem.Allocator, schema_json: []const u8, version: u32) ![]u8 {
    return normalizeSchemaWithPredecessor(alloc, schema_json, version, null);
}

// Birth versions are metadata-owned. Legacy writers can copy unknown schema
// fields, so accept the map only at the exact version at which it was stamped.
const IndexLifetimesProjection = schema_mod.binding_history.IndexLifetimesProjection;
pub const removeBindingHistory = schema_mod.binding_history.removeBindingHistory;
const stampSchemaLifetimes = schema_mod.binding_history.stampSchemaLifetimes;

pub fn indexBirthVersion(alloc: std.mem.Allocator, schema: []const u8, name: []const u8) !u32 {
    var projection = record_reader.parseFromSlice(IndexLifetimesProjection, alloc, schema, .{ .ignore_unknown_fields = true }) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return schemaVersion(schema),
    };
    defer projection.deinit();
    return projection.value.birth(name);
}

test "SQL index DDL birth survives compatible updates and resets after removal or replacement" {
    const a = std.testing.allocator;
    const legacy =
        \\{"version":4,"relational_indexes":[{"name":"ix","keys":[{"column":"x"}]}]}
    ;
    const forged =
        \\{"relational_indexes":[{"keys":[{"column":"x"}],"name":"ix"}],"x-antfly-index-lifetimes":{"version":5,"births":{"ix":1}}}
    ;
    const compatible = try normalizeSchemaWithPredecessor(a, forged, 5, legacy);
    defer a.free(compatible);
    try std.testing.expectEqual(@as(u32, 4), try indexBirthVersion(a, compatible, "ix"));
    const replaced = try normalizeSchemaWithPredecessor(a,
        \\{"relational_indexes":[{"name":"ix","keys":[{"column":"y"}]}]}
    , 6, compatible);
    defer a.free(replaced);
    try std.testing.expectEqual(@as(u32, 6), try indexBirthVersion(a, replaced, "ix"));
    const recreated = try normalizeSchemaWithPredecessor(a, forged, 7, "{}");
    defer a.free(recreated);
    try std.testing.expectEqual(@as(u32, 7), try indexBirthVersion(a, recreated, "ix"));
}

pub fn normalizeSchemaWithPredecessor(alloc: std.mem.Allocator, schema_json: []const u8, version: u32, predecessor: ?[]const u8) ![]u8 {
    return normalizeSchemaRecord(alloc, schema_json, version, predecessor, .lineage_v1);
}

/// The read layout pins the predecessor schema exactly, binding history
/// included. Lineage normalization would strip column lineage and index
/// lifetimes with no predecessor to restamp them from.
fn pinnedReadSchema(alloc: std.mem.Allocator, schema_json: []const u8, version: u32) ![]u8 {
    return normalizeSchemaRecord(alloc, schema_json, version, null, .legacy);
}

fn normalizeSchemaRecord(alloc: std.mem.Allocator, schema_json: []const u8, version: u32, predecessor: ?[]const u8, format: SchemaRecordFormat) ![]u8 {
    const source = if (schema_json.len > 0) schema_json else "{}";
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, source, .{ .parse_numbers = false });
    defer parsed.deinit();
    if (parsed.value != .object) return error.InvalidSchemaUpdateRequest;
    // Schema comparison normally permits a replacement to repair obsolete
    // annotations. An unenforced protection declaration needs explicit recovery.
    if (@import("antfly_local_sources").schema_table_schema_impl.requestsManagedEncryption(parsed.value.object)) return error.InvalidSchemaUpdateRequest;
    try @import("relational_expression_contract.zig").canonicalizeSchemaValue(parsed.arena.allocator(), &parsed.value);
    const root = &parsed.value.object;
    if (format == .lineage_v1) {
        removeBindingHistory(root);
        if (predecessor) |old| try stampSchemaLifetimes(parsed.arena.allocator(), root, old, version);
    }

    var out = std.ArrayListUnmanaged(u8).empty;
    defer out.deinit(alloc);
    try out.append(alloc, '{');
    try appendJsonString(alloc, &out, "version");
    try out.append(alloc, ':');
    const encoded_version = try std.fmt.allocPrint(alloc, "{d}", .{version});
    defer alloc.free(encoded_version);
    try out.appendSlice(alloc, encoded_version);

    var it = root.iterator();
    while (it.next()) |entry| {
        if (std.mem.eql(u8, entry.key_ptr.*, "version")) continue;
        try out.append(alloc, ',');
        try appendJsonString(alloc, &out, entry.key_ptr.*);
        try out.append(alloc, ':');
        const encoded = try stringifyJsonValue(alloc, entry.value_ptr.*);
        defer alloc.free(encoded);
        try out.appendSlice(alloc, encoded);
    }

    try out.append(alloc, '}');
    return try out.toOwnedSlice(alloc);
}

fn upsertVersionedFullTextIndex(
    alloc: std.mem.Allocator,
    current_indexes_json: []const u8,
    current_version: u32,
    next_version: u32,
    pinned_incarnation: ?u64,
) ![]u8 {
    return upsertVersionedFullTextIndexFromReadIndex(alloc, current_indexes_json, current_version, next_version, pinned_incarnation, null);
}

fn upsertVersionedFullTextIndexFromReadIndex(
    alloc: std.mem.Allocator,
    current_indexes_json: []const u8,
    current_version: u32,
    next_version: u32,
    pinned_incarnation: ?u64,
    read_index: ?[]const u8,
) ![]u8 {
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, current_indexes_json, .{});
    defer parsed.deinit();

    const root = switch (parsed.value) {
        .object => |object| object,
        else => return error.InvalidTableIndexMetadata,
    };

    const next_name = try std.fmt.allocPrint(alloc, "full_text_index_v{d}", .{next_version});
    defer alloc.free(next_name);

    // A table may contain any number of named full-text indexes with artifact
    // or field-selective sources. Only the index selected for the current read
    // schema is the primary document index and may seed the next schema
    // version. Picking the first full-text config silently promotes an
    // unrelated named index when catalog insertion order changes.
    const active_name = if (read_index != null)
        try full_text_indexes.selectPublishedFullTextIndexNameAlloc(alloc, "{}", "", current_indexes_json, read_index)
    else
        try selectFullTextIndexNameForVersion(alloc, current_indexes_json, current_version);
    defer if (active_name) |name| alloc.free(name);
    const active_config = if (active_name) |name| root.get(name) else null;

    var out = std.ArrayListUnmanaged(u8).empty;
    defer out.deinit(alloc);
    try out.append(alloc, '{');

    var first = true;
    var it = root.iterator();
    while (it.next()) |entry| {
        if (std.mem.eql(u8, entry.key_ptr.*, next_name)) continue;

        if (!first) try out.append(alloc, ',');
        first = false;
        try appendJsonString(alloc, &out, entry.key_ptr.*);
        try out.append(alloc, ':');
        const encoded = try stringifyJsonValue(alloc, entry.value_ptr.*);
        defer alloc.free(encoded);
        try out.appendSlice(alloc, encoded);
    }

    if (active_config) |config| {
        var next_config = try buildCanonicalIndexConfigValue(alloc, next_name, config);
        defer deinitJsonValue(alloc, &next_config);
        // A versioned index is a distinct desired incarnation. Retaining the
        // previous private token would let stale runtime observations satisfy
        // readiness for the newly built index.
        removeOwnedJsonObjectField(alloc, &next_config.object, coverage_policy_mod.metric_controls_field);
        removeOwnedJsonObjectField(alloc, &next_config.object, coverage_policy_mod.incarnation_field);
        removeOwnedJsonObjectField(alloc, &next_config.object, coverage_policy_mod.legacy_coverage_incarnation_field);
        const encoded_next_config = if (pinned_incarnation) |incarnation|
            try coverage_policy_mod.withIncarnationAlloc(alloc, next_config, incarnation)
        else
            try coverage_policy_mod.withFreshIncarnationAlloc(alloc, next_config);
        defer alloc.free(encoded_next_config);

        if (!first) try out.append(alloc, ',');
        try appendJsonString(alloc, &out, next_name);
        try out.append(alloc, ':');
        try out.appendSlice(alloc, encoded_next_config);
    }

    try out.append(alloc, '}');
    return try out.toOwnedSlice(alloc);
}

fn removeOwnedJsonObjectField(
    alloc: std.mem.Allocator,
    object: *std.json.ObjectMap,
    field: []const u8,
) void {
    if (object.fetchOrderedRemove(field)) |removed| {
        alloc.free(@constCast(removed.key));
        var removed_value = removed.value;
        deinitJsonValue(alloc, &removed_value);
    }
}

fn selectActiveFullTextIndexName(
    alloc: std.mem.Allocator,
    table: *const metadata_table_manager.TableRecord,
) !?[]u8 {
    return try full_text_indexes.selectPublishedFullTextIndexNameAlloc(
        alloc,
        table.schema_json,
        table.read_schema_json,
        table.indexes_json,
        table.full_text_read_index,
    );
}

fn selectFullTextIndexNameForVersion(
    alloc: std.mem.Allocator,
    indexes_json: []const u8,
    version: u32,
) !?[]u8 {
    return try full_text_indexes.selectFullTextIndexNameForVersionAlloc(alloc, indexes_json, version);
}

fn isFullTextIndexConfig(value: std.json.Value) bool {
    return full_text_indexes.isFullTextIndexConfig(value);
}

fn validateReplicationSourcesJson(alloc: std.mem.Allocator, replication_sources_json: []const u8) ![]u8 {
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, replication_sources_json, .{});
    defer parsed.deinit();
    const items = switch (parsed.value) {
        .array => |array| array.items,
        else => return error.InvalidCreateTableRequest,
    };
    for (items) |item| {
        const object = switch (item) {
            .object => |object| object,
            else => return error.InvalidCreateTableRequest,
        };
        try requireStringField(object, "type");
        try requireStringField(object, "dsn");
        try requireStringField(object, "postgres_table");
        if (object.get("key_template")) |value| if (value != .string) return error.InvalidCreateTableRequest;
        if (object.get("slot_name")) |value| if (value != .string) return error.InvalidCreateTableRequest;
        if (object.get("publication_name")) |value| if (value != .string) return error.InvalidCreateTableRequest;
        if (object.get("require_exact_cutover")) |value| if (value != .bool) return error.InvalidCreateTableRequest;
    }
    return try alloc.dupe(u8, replication_sources_json);
}

fn requireStringField(object: std.json.ObjectMap, field_name: []const u8) !void {
    const value = object.get(field_name) orelse return error.InvalidCreateTableRequest;
    if (value != .string) return error.InvalidCreateTableRequest;
}

fn parseU32Field(value: std.json.Value) !u32 {
    return switch (value) {
        .integer => |int_value| std.math.cast(u32, int_value) orelse error.InvalidCreateTableRequest,
        else => error.InvalidCreateTableRequest,
    };
}

pub fn findTableByName(snapshot: *const metadata_api.AdminSnapshot, table_name: []const u8) ?*const metadata_table_manager.TableRecord {
    for (snapshot.tables) |*record| {
        if (std.mem.eql(u8, record.name, table_name)) return record;
    }
    return null;
}

const deriveId = @import("antfly_local_sources").api_local_tables.deriveId;

fn deriveDataGroupId(name: []const u8, seed: u64) u64 {
    return group_ids.dataGroupIdFromHash(std.hash.Wyhash.hash(seed, name));
}

fn deriveDataGroupIdForGeneration(name: []const u8, seed: u64, transition_generation: u64) u64 {
    if (transition_generation == 0) return deriveDataGroupId(name, seed);
    var hasher = std.hash.Wyhash.init(seed);
    hasher.update("antfly-table-incarnation-v1");
    hasher.update(name);
    var encoded_generation: [@sizeOf(u64)]u8 = undefined;
    std.mem.writeInt(u64, &encoded_generation, transition_generation, .little);
    hasher.update(&encoded_generation);
    return group_ids.dataGroupIdFromHash(hasher.final());
}

fn deriveShardGroupId(table_name: []const u8, shard_index: u32) u64 {
    var hasher = std.hash.Wyhash.init(0x47525031);
    hasher.update(table_name);
    hasher.update(&[_]u8{0});
    hasher.update(std.mem.asBytes(&shard_index));
    return group_ids.dataGroupIdFromHash(hasher.final());
}

fn deriveShardGroupIdForGeneration(
    table_name: []const u8,
    shard_index: u32,
    transition_generation: u64,
) u64 {
    if (transition_generation == 0) return deriveShardGroupId(table_name, shard_index);
    var hasher = std.hash.Wyhash.init(0x47525031);
    hasher.update("antfly-table-shard-incarnation-v1");
    hasher.update(table_name);
    var encoded: [@sizeOf(u64)]u8 = undefined;
    std.mem.writeInt(u64, &encoded, transition_generation, .little);
    hasher.update(&encoded);
    var encoded_shard: [@sizeOf(u32)]u8 = undefined;
    std.mem.writeInt(u32, &encoded_shard, shard_index, .little);
    hasher.update(&encoded_shard);
    return group_ids.dataGroupIdFromHash(hasher.final());
}

fn deriveShardBoundaryKey(alloc: std.mem.Allocator, shard_index: u32, shard_count: u32) ![]u8 {
    var buf: [4]u8 = undefined;
    return alloc.dupe(u8, encodeShardBoundaryKey(&buf, shard_index, shard_count));
}

fn encodeShardBoundaryKey(buf: *[4]u8, shard_index: u32, shard_count: u32) []const u8 {
    const pos = shard_index * 65536 / shard_count;
    const hi: u8 = @truncate(pos >> 8);
    const lo: u8 = @truncate(pos);
    return if (lo == 0)
        std.fmt.bufPrint(buf, "{x:0>2}", .{hi}) catch unreachable
    else
        std.fmt.bufPrint(buf, "{x:0>2}{x:0>2}", .{ hi, lo }) catch unreachable;
}

test "metadata.table status encoder emits antfly-style shard map" {
    const snapshot: metadata_api.AdminSnapshot = .{
        .status = .{ .metadata_group_id = 1, .metrics = .{} },
        .tables = @constCast((&[_]metadata_table_manager.TableRecord{.{ .table_id = 7, .name = "docs", .description = "docs table", .schema_json = "{\"kind\":\"demo\"}", .read_schema_json = "{\"version\":0}", .indexes_json = "{\"full_text_index_v0\":{}}", .replication_sources_json = "[{\"type\":\"postgres\",\"dsn\":\"postgres://seed\",\"postgres_table\":\"seed_docs\"}]", .placement_role = "data" }})[0..]),
        .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{.{ .group_id = 7001, .table_id = 7, .start_key = "doc:a", .end_key = "doc:z" }})[0..]),
        .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
        .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
        .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
        .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
    };

    const encoded = (try encodeSingleTableStatus(std.testing.allocator, &snapshot, "docs")).?;
    defer std.testing.allocator.free(encoded);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"disk_usage\"") == null);
    var parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, encoded, .{});
    defer parsed.deinit();
    const root = parsed.value.object;
    try std.testing.expectEqualStrings("docs", root.get("name").?.string);
    try std.testing.expectEqualStrings("docs table", root.get("description").?.string);
    try std.testing.expect(root.get("schema") != null);
    try std.testing.expect(root.get("migration") != null);
    try std.testing.expect(root.get("indexes") != null);
    try std.testing.expect(root.get("replication_sources") != null);
    try std.testing.expect(root.get("shards") != null);

    const shards = root.get("shards").?.object;
    const shard = shards.get("7001").?.object;
    const byte_range = shard.get("byte_range").?.array.items;
    try std.testing.expectEqualStrings("doc:a", byte_range[0].string);
    try std.testing.expectEqualStrings("doc:z", byte_range[1].string);

    const replication_sources = root.get("replication_sources").?.array.items;
    try std.testing.expectEqual(@as(usize, 1), replication_sources.len);
    try std.testing.expectEqualStrings("postgres", replication_sources[0].object.get("type").?.string);
}

test "metadata.table relational storage mode survives create and status round trips" {
    const alloc = std.testing.allocator;
    var request = try parseCreateTableRequest(alloc,
        \\{"schema":{"storage_mode":"relational","default_type":"row","relational_indexes":[{"name":"tenant_id","keys":[{"column":"tenant","collation":"ci"},{"column":"id","direction":"desc","nulls":"last"}]}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"tenant":{"type":"keyword"},"id":{"type":"integer"}},"required":["id"],"additionalProperties":false}}}}}
    );
    defer request.deinit(alloc);
    const schema_json = request.schema_json.?;
    var schema = try schema_mod.parseValidatedTableSchema(alloc, schema_json);
    defer schema.deinit(alloc);
    try std.testing.expect(schema.storage_mode == .relational);
    try std.testing.expect(schema.enforce_types);

    const snapshot: metadata_api.AdminSnapshot = .{
        .status = .{ .metadata_group_id = 1, .metrics = .{} },
        .tables = @constCast((&[_]metadata_table_manager.TableRecord{.{
            .table_id = 7,
            .name = "rows",
            .schema_json = schema_json,
            .read_schema_json = schema_json,
            .indexes_json = "{}",
            .placement_role = "data",
        }})[0..]),
        .ranges = &.{},
        .stores = &.{},
        .placement_intents = &.{},
        .split_transitions = &.{},
        .merge_transitions = &.{},
    };
    const detail = (try encodeSingleTableStatus(alloc, &snapshot, "rows")).?;
    defer alloc.free(detail);
    const list = try encodeTableList(alloc, &snapshot, null);
    defer alloc.free(list);
    for ([_][]const u8{ detail, list }) |encoded| {
        var parsed = try std.json.parseFromSlice(std.json.Value, alloc, encoded, .{});
        defer parsed.deinit();
        const table = if (parsed.value == .array) parsed.value.array.items[0].object else parsed.value.object;
        try std.testing.expectEqualStrings("relational", table.get("schema").?.object.get("storage_mode").?.string);
        const migration_schema = table.get("migration").?.object.get("read_schema").?.object;
        try std.testing.expectEqualStrings("relational", migration_schema.get("storage_mode").?.string);
        for ([_]std.json.ObjectMap{ table.get("schema").?.object, migration_schema }) |public_schema| {
            const indexes = public_schema.get("relational_indexes").?.array.items;
            try std.testing.expectEqual(@as(usize, 1), indexes.len);
            const keys = indexes[0].object.get("keys").?.array.items;
            try std.testing.expectEqual(@as(usize, 2), keys.len);
            try std.testing.expectEqualStrings("ci", keys[0].object.get("collation").?.string);
            try std.testing.expectEqualStrings("desc", keys[1].object.get("direction").?.string);
            try std.testing.expectEqualStrings("last", keys[1].object.get("nulls").?.string);
        }
    }
}

test "relational declarations public schema preserves unsafe typed literals and semantic identities" {
    const alloc = std.testing.allocator;
    const source =
        \\{"version":1,"storage_mode":"relational","default_type":"row","column_defaults":[{"column":"n","expression":{"op":"literal","type":"integer","value":9007199254740993}}],"generated_columns":[{"column":"g","expression":{"op":"literal","type":"integer","value":-9007199254740993}}],"checks":[{"name":"exact","expression":{"op":"eq","args":[{"op":"column","column":"n"},{"op":"literal","type":"integer","value":9007199254740993}]}}],"relational_indexes":[{"name":"clock","keys":[{"expression":{"op":"literal","type":"datetime","value":18446744073709551615},"result_type":"datetime"}]}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"n":{"type":"integer"},"g":{"type":"integer"}},"additionalProperties":false}}}}
    ;
    const snapshot: metadata_api.AdminSnapshot = .{
        .status = .{ .metadata_group_id = 1, .metrics = .{} },
        .tables = @constCast((&[_]metadata_table_manager.TableRecord{.{ .table_id = 7, .name = "exact", .schema_json = source, .read_schema_json = source, .indexes_json = "{}", .placement_role = "data" }})[0..]),
        .ranges = &.{},
        .stores = &.{},
        .placement_intents = &.{},
        .split_transitions = &.{},
        .merge_transitions = &.{},
    };
    const encoded = (try encodeSingleTableStatus(alloc, &snapshot, "exact")).?;
    defer alloc.free(encoded);
    // Use the lossy default JSON decoder deliberately: unsafe literals must
    // already be strings before a Go/JavaScript client sees the response.
    const response = try std.json.parseFromSlice(std.json.Value, alloc, encoded, .{});
    defer response.deinit();
    const active = response.value.object.get("schema").?;
    const historical = response.value.object.get("migration").?.object.get("read_schema").?;
    for ([_]std.json.Value{ active, historical }) |public| {
        try std.testing.expectEqualStrings("9007199254740993", public.object.get("column_defaults").?.array.items[0].object.get("expression").?.object.get("value").?.string);
        try std.testing.expectEqualStrings("-9007199254740993", public.object.get("generated_columns").?.array.items[0].object.get("expression").?.object.get("value").?.string);
        try std.testing.expectEqualStrings("9007199254740993", public.object.get("checks").?.array.items[0].object.get("expression").?.object.get("args").?.array.items[1].object.get("value").?.string);
        try std.testing.expectEqualStrings("18446744073709551615", public.object.get("relational_indexes").?.array.items[0].object.get("keys").?.array.items[0].object.get("expression").?.object.get("value").?.string);
    }
    const roundtrip = try std.json.Stringify.valueAlloc(alloc, active, .{});
    defer alloc.free(roundtrip);
    try @import("antfly_local_sources").schema_relational_expression.validateSchemaUpdate(alloc, source, roundtrip);
    var old = try schema_mod.CompiledTableValidator.init(alloc, source);
    defer old.deinit(alloc);
    var next = try schema_mod.CompiledTableValidator.init(alloc, roundtrip);
    defer next.deinit(alloc);
    try std.testing.expectEqualSlices(u8, &old.execution.checks.?.fingerprint(), &next.execution.checks.?.fingerprint());
}

test "relational declarations bound predicate responses preserve integer datetime references and numeric semantics" {
    const alloc = std.testing.allocator;
    const source =
        \\{"version":1,"storage_mode":"relational","default_type":"row","checks":[{"name":"id","column":"n","op":"gte","value":9007199254740993},{"name":"clock","column":"t","op":"gte","value":18446744073709551615},{"name":"float","column":"f","op":"gte","value":9007199254740992}],"relational_indexes":[{"name":"partial","keys":[{"column":"n"}],"where":[{"column":"n","op":"gte","value":9007199254740993},{"column":"t","op":"gte","value":18446744073709551615},{"column":"f","op":"gte","value":9007199254740992}]}],"document_schemas":{"row":{"schema":{"type":"object","$defs":{"identifier":{"type":"integer"},"clock":{"type":"datetime"}},"properties":{"n":{"$ref":"#/$defs/identifier"},"t":{"$ref":"#/$defs/clock"},"f":{"type":"number"}},"additionalProperties":false}}}}
    ;
    const table: metadata_table_manager.TableRecord = .{ .table_id = 7, .name = "exact", .schema_json = source, .read_schema_json = source, .indexes_json = "{}", .placement_role = "data" };
    const snapshot: metadata_api.AdminSnapshot = .{
        .status = .{ .metadata_group_id = 1, .metrics = .{} },
        .tables = @constCast((&[_]metadata_table_manager.TableRecord{table})[0..]),
        .ranges = &.{},
        .stores = &.{},
        .placement_intents = &.{},
        .split_transitions = &.{},
        .merge_transitions = &.{},
    };
    const encoded = (try encodeSingleTableStatus(alloc, &snapshot, "exact")).?;
    defer alloc.free(encoded);
    const response = try std.json.parseFromSlice(std.json.Value, alloc, encoded, .{});
    defer response.deinit();
    const active = response.value.object.get("schema").?;
    const historical = response.value.object.get("migration").?.object.get("read_schema").?;
    for ([_]std.json.Value{ active, historical }) |public| {
        const checks = public.object.get("checks").?.array.items;
        const where = public.object.get("relational_indexes").?.array.items[0].object.get("where").?.array.items;
        for ([_][]std.json.Value{ checks, where }) |predicates| {
            try std.testing.expect(predicates[0].object.get("value").? == .string);
            try std.testing.expect(predicates[1].object.get("value").? == .string);
            try std.testing.expect(predicates[2].object.get("value").? == .integer);
            try std.testing.expectEqualStrings("9007199254740993", predicates[0].object.get("value").?.string);
            try std.testing.expectEqualStrings("18446744073709551615", predicates[1].object.get("value").?.string);
            try std.testing.expectEqual(@as(i64, 9007199254740992), predicates[2].object.get("value").?.integer);
        }
    }
    const roundtrip = try std.json.Stringify.valueAlloc(alloc, active, .{});
    defer alloc.free(roundtrip);
    try std.testing.expect(try schemasSemanticallyEqual(alloc, source, roundtrip));
    var parsed = try schema_mod.parseValidatedTableSchema(alloc, source);
    defer parsed.deinit(alloc);
    var columns: @import("relational_expression_contract.zig").ColumnTypes = .{ .alloc = alloc, .source = .{ .parsed = &parsed } };
    defer columns.deinit();
    const definition = parsed.relational_indexes.?.value[0];
    const config = try @import("relational_index/mutation.zig").configForDefinition(alloc, definition, &columns);
    defer alloc.free(config);
    try std.testing.expectEqual(@as(u32, 3), columns.cache.count());
    try std.testing.expectEqualStrings("9007199254740993", definition.where.?[0].value.value.number_string);
    const updated = try @import("relational_index/mutation.zig").create(alloc, table, "partial", config);
    defer metadata_table_manager.freeTable(alloc, updated);
    try std.testing.expectEqual(@as(u32, 1), try schemaVersion(updated.schema_json));
}

test "metadata.table document storage mode remains optional in public schemas" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const alloc = arena.allocator();
    for ([_][]const u8{ "{}", "{\"storage_mode\":\"document\"}" }, 0..) |schema_json, i| {
        const schema = try parseTableSchema(alloc, schema_json);
        const encoded = try std.json.Stringify.valueAlloc(alloc, schema, .{ .emit_null_optional_fields = false });
        const parsed = try std.json.parseFromSliceLeaky(std.json.Value, alloc, encoded, .{});
        if (i == 0) {
            try std.testing.expect(parsed.object.get("storage_mode") == null);
        } else {
            try std.testing.expectEqualStrings("document", parsed.object.get("storage_mode").?.string);
        }
    }
}

test "metadata.table detail encoder includes replication source status and action hint" {
    const snapshot: metadata_api.AdminSnapshot = .{
        .status = .{ .metadata_group_id = 1, .metrics = .{} },
        .tables = @constCast((&[_]metadata_table_manager.TableRecord{.{ .table_id = 7, .name = "docs", .indexes_json = default_indexes_json, .replication_sources_json = "[{\"type\":\"postgres\",\"dsn\":\"postgres://db\",\"postgres_table\":\"users\"}]", .placement_role = "data" }})[0..]),
        .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{.{ .group_id = 7001, .table_id = 7, .start_key = "", .end_key = null }})[0..]),
        .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
        .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
        .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
        .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
        .replication_source_statuses = @constCast((&[_]metadata_table_manager.ReplicationSourceStatusRecord{.{
            .table_id = 7,
            .source_ordinal = 0,
            .source_kind = "postgres",
            .external_table = "users",
            .cutover_mode = "slot_resumed",
            .slot_name = "slot_old",
            .publication_name = "pub_old",
            .phase = "streaming",
            .checkpoint = "lsn:0/10",
            .last_error = "",
        }})[0..]),
        .replication_source_action_hints = @constCast((&[_]metadata_api.ReplicationSourceActionHint{.{
            .table_id = 7,
            .table_name = @constCast("docs"),
            .source_ordinal = 0,
            .action = "reseed_exact_cutover",
            .reason = "existing_slot_non_exact_cutover",
            .reseed_exact_cutover_path = @constCast("/internal/v1/tables/docs/replication-sources/0/reseed-exact-cutover"),
        }})[0..]),
    };

    const encoded = (try encodeSingleTableStatus(std.testing.allocator, &snapshot, "docs")).?;
    defer std.testing.allocator.free(encoded);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"replication_sources\":[{\"type\":\"postgres\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"status\":{\"source_kind\":\"postgres\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"cutover_mode\":\"slot_resumed\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"action_hint\":{\"action\":\"reseed_exact_cutover\"") != null);

    const listed = try encodeTableList(std.testing.allocator, &snapshot, null);
    defer std.testing.allocator.free(listed);
    try std.testing.expect(std.mem.indexOf(u8, listed, "\"action_hint\"") == null);
    try std.testing.expect(std.mem.indexOf(u8, listed, "\"status\":{\"source_kind\":\"postgres\"") == null);
}

test "metadata.table status encoder honors storage status overrides" {
    const snapshot: metadata_api.AdminSnapshot = .{
        .status = .{ .metadata_group_id = 1, .metrics = .{} },
        .tables = @constCast((&[_]metadata_table_manager.TableRecord{.{ .table_id = 7, .name = "docs", .indexes_json = default_indexes_json, .replication_sources_json = "[]", .placement_role = "data" }})[0..]),
        .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{.{ .group_id = 7001, .table_id = 7, .start_key = "", .end_key = null }})[0..]),
        .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
        .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
        .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
        .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
    };
    const storage_statuses = [_]TableStorageStatus{.{
        .table_name = "docs",
        .empty = true,
        .disk_usage = 99,
        .lsm = .{
            .run_count = 3,
            .run_bytes = 44,
            .l0_run_count = 1,
            .l0_bytes = 33,
            .lower_level_run_count = 2,
            .lower_level_bytes = 11,
            .max_level = 3,
            .compactable_l0_run_count = 4,
            .overlapping_l0_run_count = 5,
            .soft_limit_l0_run_count = 6,
            .hard_limit_l0_run_count = 7,
            .write_stall_l0_run_debt = 8,
            .soft_limit_l0_bytes = 9,
            .hard_limit_l0_bytes = 10,
            .write_stall_l0_byte_debt = 12,
            .level_overflow_run_count = 13,
            .level_overflow_bytes = 14,
            .obsolete_path_count = 15,
            .obsolete_paths_pinned_by_readers = 130,
            .obsolete_paths_pinned_by_versions = 131,
            .obsolete_paths_waiting_for_retry = 132,
            .obsolete_paths_reclaimable = 133,
            .obsolete_delete_failures = 134,
            .obsolete_delete_retries = 135,
            .current_manifest_bytes = 16,
            .mutable_entry_count = 17,
            .mutable_bytes = 18,
            .immutable_memtable_count = 19,
            .immutable_entry_count = 20,
            .immutable_bytes = 21,
            .mutable_snapshot_clone_count = 22,
            .mutable_snapshot_clone_bytes = 23,
            .mutable_snapshot_clone_peak_bytes = 24,
            .read_snapshot_mutable_rotation_count = 25,
            .read_snapshot_mutable_rotation_bytes = 26,
            .wal_retained_bytes = 55,
            .wal_checkpoint_pending = true,
            .wal_pressure_blocked = true,
            .wal_checkpoint_retry_reason = "checkpoint_failure",
            .wal_checkpoint_retry_attempts = 3,
            .wal_checkpoint_retry_delay_ns = 250,
            .active_immutable_logical_bytes = 56,
            .unpublished_wal_logical_bytes = 57,
            .unpublished_wal_max_batch_logical_bytes = 58,
            .compaction_backlog_bytes = 10,
            .active_readers = 2,
            .active_bulk_ingest_batches = 1,
            .manifest_dirty = true,
            .obsolete_manifest_dirty = true,
            .maintenance_score = 99,
            .maintenance_debt_hint = 88,
            .flush_count = 101,
            .flush_output_run_count = 102,
            .flush_output_bytes = 103,
            .sorted_ingest_run_count = 104,
            .sorted_ingest_bytes = 105,
            .manifest_write_count = 106,
            .manifest_bytes = 107,
            .write_pressure_event_count = 108,
            .write_pressure_compaction_count = 109,
            .write_pressure_compaction_step_count = 110,
            .write_pressure_overload_count = 111,
            .write_pressure_overload_l0_run_debt = 112,
            .immutable_rotation_count = 113,
            .immutable_flush_count = 114,
            .bulk_append_attempt_count = 119,
            .bulk_append_entry_count = 120,
            .bulk_append_direct_success_count = 121,
            .bulk_append_direct_entry_count = 122,
            .bulk_append_fallback_backend_pending_count = 123,
            .bulk_append_fallback_below_threshold_count = 124,
            .bulk_append_fallback_duplicate_key_count = 125,
            .bulk_append_fallback_to_mutable_entry_count = 126,
            .direct_bulk_ingest_attempt_count = 115,
            .direct_bulk_ingest_success_count = 116,
            .direct_bulk_ingest_entry_count = 117,
            .direct_bulk_ingest_direct_entry_count = 118,
            .direct_bulk_ingest_fallback_unsupported_count = 127,
            .direct_bulk_ingest_fallback_backend_mutable_count = 128,
            .direct_bulk_ingest_fallback_below_threshold_count = 129,
        },
    }};

    const encoded = (try encodeSingleTableStatusWithStorageStatuses(std.testing.allocator, &snapshot, "docs", storage_statuses[0..])).?;
    defer std.testing.allocator.free(encoded);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"storage_status\":{\"disk_usage\":99,\"empty\":true,\"lsm\":{") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"run_count\":3") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"l0_bytes\":33") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"lower_level_run_count\":2") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"max_level\":3") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"compactable_l0_run_count\":4") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"overlapping_l0_run_count\":5") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"hard_limit_l0_run_count\":7") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"write_stall_l0_run_debt\":8") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"level_overflow_run_count\":13") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"obsolete_path_count\":15") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"obsolete_paths_pinned_by_readers\":130") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"obsolete_paths_pinned_by_versions\":131") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"obsolete_paths_waiting_for_retry\":132") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"obsolete_paths_reclaimable\":133") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"obsolete_delete_failures\":134") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"obsolete_delete_retries\":135") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"current_manifest_bytes\":16") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"mutable_entry_count\":17") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"mutable_bytes\":18") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"immutable_memtable_count\":19") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"immutable_bytes\":21") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"mutable_snapshot_clone_count\":22") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"read_snapshot_mutable_rotation_count\":25") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"wal_retained_bytes\":55") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"wal_checkpoint_pending\":true") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"wal_pressure_blocked\":true") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"wal_checkpoint_retry_reason\":\"checkpoint_failure\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"wal_checkpoint_retry_attempts\":3") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"wal_checkpoint_retry_delay_ns\":250") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"active_immutable_logical_bytes\":56") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"unpublished_wal_logical_bytes\":57") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"unpublished_wal_max_batch_logical_bytes\":58") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"compaction_backlog_bytes\":10") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"active_readers\":2") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"active_bulk_ingest_batches\":1") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"manifest_dirty\":true") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"obsolete_manifest_dirty\":true") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"maintenance_score\":99") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"maintenance_debt_hint\":88") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"flush_count\":101") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"flush_output_run_count\":102") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"flush_output_bytes\":103") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"sorted_ingest_run_count\":104") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"sorted_ingest_bytes\":105") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"manifest_write_count\":106") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"manifest_bytes\":107") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"write_pressure_event_count\":108") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"write_pressure_compaction_count\":109") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"write_pressure_compaction_step_count\":110") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"write_pressure_overload_count\":111") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"write_pressure_overload_l0_run_debt\":112") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"immutable_rotation_count\":113") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"immutable_flush_count\":114") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"bulk_append_attempt_count\":119") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"bulk_append_direct_success_count\":121") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"bulk_append_fallback_backend_pending_count\":123") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"bulk_append_fallback_below_threshold_count\":124") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"direct_bulk_ingest_attempt_count\":115") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"direct_bulk_ingest_success_count\":116") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"direct_bulk_ingest_entry_count\":117") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"direct_bulk_ingest_direct_entry_count\":118") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"direct_bulk_ingest_fallback_backend_mutable_count\":128") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"direct_bulk_ingest_fallback_below_threshold_count\":129") != null);
}

test "metadata.table status uses public index projection for legacy graph artifacts" {
    const indexes_json =
        \\{
        \\  "full_text_index_v0": {"type":"full_text"},
        \\  "enrichments": [{"name":"units","kind":"asset","field":"url","producer_json":"private-producer"}],
        \\  "legacy_graph": {"type":"graph","artifact":{"name":"units","kind":"asset","field":"url","producer_json":"private-producer"},"source":{"artifact":"units","format":"extraction_relation","path":"$.edges[*]"},"edge_types":[{"name":"mentions"}]},
        \\  "canonical_graph": {"type":"graph","artifact":{"name":"relations","kind":"asset","source":{"type":"field","value":"body"},"producer_json":"private-producer"},"sources":[{"artifact":"relations"}],"edge_types":[{"name":"mentions"}]},
        \\  "vectors": {"type":"embeddings","dimension":3,"embedding_name":"dense","enrichments":[{"name":"dense","kind":"embedding","field":"body","producer_json":"private-producer"}],"embedder":{"provider":"openai","model":"example","api_key":"private-key"}}
        \\}
    ;
    const snapshot: metadata_api.AdminSnapshot = .{
        .status = .{ .metadata_group_id = 1, .metrics = .{} },
        .tables = @constCast((&[_]metadata_table_manager.TableRecord{
            .{ .table_id = 7, .name = "docs", .indexes_json = indexes_json, .replication_sources_json = "[]", .placement_role = "data" },
            .{ .table_id = 8, .name = "plain", .indexes_json = default_indexes_json, .replication_sources_json = "[]", .placement_role = "data" },
        })[0..]),
        .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{})[0..]),
        .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
        .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
        .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
        .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
    };

    const single = (try encodeSingleTableStatus(std.testing.allocator, &snapshot, "docs")).?;
    defer std.testing.allocator.free(single);
    const listed = try encodeTableList(std.testing.allocator, &snapshot, null);
    defer std.testing.allocator.free(listed);
    for ([_][]const u8{ single, listed }) |response| {
        try std.testing.expect(std.mem.indexOf(u8, response, "private-producer") == null);
        try std.testing.expect(std.mem.indexOf(u8, response, "private-key") == null);
        try std.testing.expect(std.mem.indexOf(u8, response, "producer_json") == null);
    }
    var parsed_single = try std.json.parseFromSlice(metadata_openapi.TableStatus, std.testing.allocator, single, .{});
    defer parsed_single.deinit();
    var parsed_list = try std.json.parseFromSlice([]metadata_openapi.TableStatus, std.testing.allocator, listed, .{});
    defer parsed_list.deinit();
    try std.testing.expectEqual(@as(usize, 2), parsed_list.value.len);
    try std.testing.expectEqualStrings("plain", parsed_list.value[1].name);
    try std.testing.expectEqualStrings("docs", parsed_list.value[0].name);
    const listed_configs = parsed_list.value[0].indexes.map;
    try std.testing.expectEqual(parsed_single.value.indexes.map.count(), listed_configs.count());
    var configs_iter = parsed_single.value.indexes.map.iterator();
    while (configs_iter.next()) |entry| {
        try std.testing.expectEqualDeep(entry.value_ptr.*, listed_configs.get(entry.key_ptr.*).?);
    }

    const configs = parsed_single.value.indexes.map;
    try std.testing.expectEqual(@as(usize, 4), configs.count());
    const legacy = configs.get("legacy_graph").?.created_graph_index;
    // Match index GET/list: omit the incompatible optional producer object,
    // retain the canonical graph source, and leave stored/runtime config alone.
    try std.testing.expect(legacy.artifact == null);
    try std.testing.expectEqualStrings("units", legacy.sources.?[0].artifact);
    try std.testing.expectEqualStrings("$.edges[*]", legacy.sources.?[0].path.?);
    try std.testing.expectEqualStrings("mentions", legacy.edge_types.?[0].name);
    const canonical = configs.get("canonical_graph").?.created_graph_index;
    try std.testing.expectEqualStrings("field", canonical.artifact.?.source.type);
    try std.testing.expectEqualStrings("body", canonical.artifact.?.source.value);
    const vectors = configs.get("vectors").?.created_embeddings_index;
    try std.testing.expectEqualStrings("dense", vectors.enrichments.?[0].name);
    try std.testing.expectEqual(indexes_openapi.EnrichmentKind.embedding, vectors.enrichments.?[0].kind);
}

test "metadata.table status encoder canonicalizes embeddings indexes independent of JSON key order" {
    var tables = [_]metadata_table_manager.TableRecord{.{
        .table_id = 7,
        .name = "docs",
        .indexes_json = "{}",
        .replication_sources_json = "[]",
        .placement_role = "data",
    }};
    const snapshot: metadata_api.AdminSnapshot = .{
        .status = .{ .metadata_group_id = 1, .metrics = .{} },
        .tables = &tables,
        .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{.{ .group_id = 7001, .table_id = 7, .start_key = "", .end_key = null }})[0..]),
        .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
        .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
        .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
        .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
    };

    const variants = [_][]const u8{
        // The map key supplies the canonical name when there is no inline name.
        \\{"semantic_kg":{"type":"embeddings","field":"body","dimension":3,"embedder":{"provider":"openai","model":"text-embedding-3-small","url":"http://127.0.0.1:11434/v1"}}}
        ,
        // Reordering input keys must preserve all of the same public values.
        \\{"semantic_kg":{"embedder":{"url":"http://127.0.0.1:11434/v1","model":"text-embedding-3-small","provider":"openai"},"dimension":3,"field":"body","type":"embeddings"}}
        ,
        // A stale inline name must not override the canonical map key.
        \\{"semantic_kg":{"name":"stale_name","dimension":3,"type":"embeddings","field":"body","embedder":{"provider":"openai","model":"text-embedding-3-small","url":"http://127.0.0.1:11434/v1"}}}
        ,
    };
    for (variants) |indexes_json| {
        tables[0].indexes_json = indexes_json;
        for ([_]bool{ false, true }) |list| {
            const encoded = if (list)
                try encodeTableList(std.testing.allocator, &snapshot, null)
            else
                (try encodeSingleTableStatus(std.testing.allocator, &snapshot, "docs")).?;
            defer std.testing.allocator.free(encoded);
            // CreatedEmbeddingsIndex's generated serializer emits optional fields
            // between name and type. Assert the public object, not their adjacency.
            var parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, encoded, .{});
            defer parsed.deinit();
            const status = if (list) parsed.value.array.items[0] else parsed.value;
            const indexes = status.object.get("indexes") orelse return error.TestUnexpectedResult;
            const index = indexes.object.get("semantic_kg") orelse return error.TestUnexpectedResult;
            try std.testing.expectEqualStrings("semantic_kg", index.object.get("name").?.string);
            try std.testing.expectEqualStrings("embeddings", index.object.get("type").?.string);
            try std.testing.expectEqualStrings("body", index.object.get("field").?.string);
            try std.testing.expectEqual(@as(i64, 3), index.object.get("dimension").?.integer);
            const embedder = index.object.get("embedder").?;
            try std.testing.expectEqualStrings("openai", embedder.object.get("provider").?.string);
            try std.testing.expectEqualStrings("text-embedding-3-small", embedder.object.get("model").?.string);
            try std.testing.expectEqualStrings("http://127.0.0.1:11434/v1", embedder.object.get("url").?.string);
        }
    }
}

fn testFieldRepresentationByIdentifier(root: std.json.Value, identifier: []const u8) ?std.json.Value {
    const capabilities = root.object.get("field_capabilities") orelse return null;
    if (capabilities != .array) return null;
    for (capabilities.array.items) |capability| {
        const representations = capability.object.get("representations") orelse continue;
        for (representations.array.items) |representation| {
            for ([_][]const u8{ "field", "name" }) |key| {
                const value = representation.object.get(key) orelse continue;
                if (value == .string and std.mem.eql(u8, value.string, identifier)) return representation;
            }
        }
    }
    return null;
}

fn testGeneratedRepresentationByIdentifier(capabilities: []const metadata_openapi.FieldCapability, identifier: []const u8) ?metadata_openapi.FieldRepresentation {
    for (capabilities) |capability| for (capability.representations) |representation| {
        if (representation.field) |field| if (std.mem.eql(u8, field, identifier)) return representation;
        if (representation.name) |name| if (std.mem.eql(u8, name, identifier)) return representation;
    };
    return null;
}

fn testStringSliceContains(values: []const []const u8, expected: []const u8) bool {
    for (values) |value| {
        if (std.mem.eql(u8, value, expected)) return true;
    }
    return false;
}

fn testJsonArrayContainsString(value: std.json.Value, expected: []const u8) bool {
    if (value != .array) return false;
    for (value.array.items) |item| {
        if (item == .string and std.mem.eql(u8, item.string, expected)) return true;
    }
    return false;
}

test "metadata.table generated field capabilities include schema dynamic templates" {
    const schema_json =
        \\{"version":1,"default_type":"doc","dynamic_templates":[{"name":"created","path_match":"created_at","mapping":{"type":"datetime","sortable":true}}],"index_sort":[{"field":"created_at","order":"desc"}],"document_schemas":{"doc":{"schema":{"type":"object","properties":{"title":{"type":"string","x-antfly-types":["text"]}}}}}}
    ;
    const table = metadata_table_manager.TableRecord{
        .table_id = 7,
        .name = "docs",
        .schema_json = schema_json,
        .indexes_json = "{}",
        .replication_sources_json = "[]",
        .placement_role = "data",
    };

    const capabilities = (try generatedFieldCapabilitiesAlloc(std.testing.allocator, &table, null)) orelse return error.TestUnexpectedResult;
    defer freeGeneratedFieldCapabilities(std.testing.allocator, capabilities);

    const created = testGeneratedRepresentationByIdentifier(capabilities, "created") orelse return error.TestUnexpectedResult;
    try std.testing.expectEqualStrings("created_at", created.path_pattern.?);
    try std.testing.expectEqual(metadata_openapi.AntflyType.datetime, created.type);
    try std.testing.expect(testStringSliceContains(created.query_modes, "exact"));
    try std.testing.expect(testStringSliceContains(created.query_modes, "range"));
    try std.testing.expect(created.sortable);
    try std.testing.expectEqualStrings("missing_rejected", created.missing_null_policy);
    try std.testing.expectEqualStrings("dynamic_template", created.provenance);
    try std.testing.expectEqual(@as(?i64, 0), created.index_sort_position);
    try std.testing.expectEqualStrings("desc", created.index_sort_order.?);
}

test "metadata.table status exposes stable field capabilities" {
    const schema_json =
        \\{"version":1,"default_type":"doc","dynamic_templates":[{"name":"created","path_match":"created_at","mapping":{"type":"datetime","sortable":true}}],"index_sort":[{"field":"created_at","order":"desc"}],"document_schemas":{"doc":{"schema":{"type":"object","properties":{"title":{"type":"string","x-antfly-types":["text"]}}}}}}
    ;
    const snapshot: metadata_api.AdminSnapshot = .{
        .status = .{ .metadata_group_id = 1, .metrics = .{} },
        .tables = @constCast((&[_]metadata_table_manager.TableRecord{.{ .table_id = 7, .name = "docs", .schema_json = schema_json, .indexes_json = "{}", .replication_sources_json = "[]", .placement_role = "data" }})[0..]),
        .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{.{ .group_id = 7001, .table_id = 7, .start_key = "", .end_key = null }})[0..]),
        .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
        .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
        .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
        .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
    };

    const encoded = (try encodeSingleTableStatus(std.testing.allocator, &snapshot, "docs")).?;
    defer std.testing.allocator.free(encoded);
    var parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, encoded, .{});
    defer parsed.deinit();

    const id_capability = testFieldRepresentationByIdentifier(parsed.value, "_id") orelse return error.TestUnexpectedResult;
    try std.testing.expect(id_capability.object.get("sortable").?.bool);

    const created = testFieldRepresentationByIdentifier(parsed.value, "created") orelse return error.TestUnexpectedResult;
    try std.testing.expectEqualStrings("created_at", created.object.get("path_pattern").?.string);
    try std.testing.expectEqualStrings("datetime", created.object.get("type").?.string);
    try std.testing.expect(testJsonArrayContainsString(created.object.get("query_modes").?, "exact"));
    try std.testing.expect(testJsonArrayContainsString(created.object.get("query_modes").?, "range"));
    try std.testing.expect(created.object.get("sortable").?.bool);
    try std.testing.expectEqualStrings("missing_rejected", created.object.get("missing_null_policy").?.string);
    try std.testing.expectEqualStrings("dynamic_template", created.object.get("provenance").?.string);
    try std.testing.expectEqual(@as(i64, 0), created.object.get("index_sort_position").?.integer);
    try std.testing.expectEqualStrings("desc", created.object.get("index_sort_order").?.string);

    try std.testing.expectEqualStrings("not_null", id_capability.object.get("missing_null_policy").?.string);
    try std.testing.expect(testJsonArrayContainsString(id_capability.object.get("query_modes").?, "exact"));
}

test "metadata.table status includes observed dynamic field capabilities" {
    const snapshot: metadata_api.AdminSnapshot = .{
        .status = .{ .metadata_group_id = 1, .metrics = .{} },
        .tables = @constCast((&[_]metadata_table_manager.TableRecord{.{ .table_id = 7, .name = "docs", .indexes_json = "{}", .replication_sources_json = "[]", .placement_role = "data" }})[0..]),
        .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{.{ .group_id = 7001, .table_id = 7, .start_key = "", .end_key = null }})[0..]),
        .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
        .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
        .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
        .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
    };

    var observed_capabilities = [_]runtime_schema_mod.FieldCapability{
        runtime_schema_mod.observedDynamicFieldCapability(null, "meta.status", .{
            .field_type = .keyword,
            .do_index = true,
            .doc_values = true,
            .sortable = true,
            .analyzer = "keyword",
        }),
    };
    var observed_sets = [_]table_reads.ObservedDynamicFieldCapabilitySet{.{
        .index_name = @constCast("full_text_index_v0"),
        .field_capabilities = observed_capabilities[0..],
    }};
    const storage_statuses = [_]TableStorageStatus{.{
        .table_name = "docs",
        .empty = false,
        .observed_dynamic_field_capability_sets = observed_sets[0..],
    }};

    const encoded = (try encodeSingleTableStatusWithStorageStatuses(std.testing.allocator, &snapshot, "docs", storage_statuses[0..])).?;
    defer std.testing.allocator.free(encoded);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"field\":\"meta.status\",\"type\":\"keyword\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"query_modes\":[\"exact\"]") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"provenance\":\"observed_dynamic\"") != null);
}

test "metadata.table status promotes schema capability when runtime coverage is complete" {
    const schema_json =
        \\{"version":1,"default_type":"doc","dynamic_templates":[{"name":"created","path_match":"created_at","mapping":{"type":"datetime","sortable":true}}],"document_schemas":{"doc":{"schema":{"type":"object","properties":{"created_at":{"type":"string","format":"date-time"}}}}}}
    ;
    const snapshot: metadata_api.AdminSnapshot = .{
        .status = .{ .metadata_group_id = 1, .metrics = .{} },
        .tables = @constCast((&[_]metadata_table_manager.TableRecord{.{ .table_id = 7, .name = "docs", .schema_json = schema_json, .indexes_json = "{}", .replication_sources_json = "[]", .placement_role = "data" }})[0..]),
        .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{.{ .group_id = 7001, .table_id = 7, .start_key = "", .end_key = null }})[0..]),
        .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
        .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
        .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
        .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
    };

    const template = runtime_schema_mod.DynamicTemplate{
        .name = "created",
        .path_match = "created_at",
        .mapping = .{
            .field_type = .datetime,
            .doc_values = true,
            .sortable = true,
            .analyzer = "standard",
        },
    };
    const runtime_schema = runtime_schema_mod.TableSchema{ .dynamic_templates = &.{template} };
    var covered = runtime_schema_mod.dynamicTemplateFieldCapability(runtime_schema, template);
    covered.doc_value_coverage = "covered";
    covered.queryability_state = "queryable";
    runtime_schema_mod.refreshSortLifecycleState(&covered);
    var runtime_capabilities = [_]runtime_schema_mod.FieldCapability{covered};
    var observed_sets = [_]table_reads.ObservedDynamicFieldCapabilitySet{.{
        .index_name = @constCast("full_text_index_v0"),
        .field_capabilities = runtime_capabilities[0..],
    }};
    const storage_statuses = [_]TableStorageStatus{.{
        .table_name = "docs",
        .empty = false,
        .observed_dynamic_field_capability_sets = observed_sets[0..],
    }};

    const encoded = (try encodeSingleTableStatusWithStorageStatuses(std.testing.allocator, &snapshot, "docs", storage_statuses[0..])).?;
    defer std.testing.allocator.free(encoded);
    var parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, encoded, .{});
    defer parsed.deinit();
    const created = testFieldRepresentationByIdentifier(parsed.value, "created") orelse return error.TestUnexpectedResult;
    try std.testing.expectEqualStrings("datetime", created.object.get("type").?.string);
    try std.testing.expect(testJsonArrayContainsString(created.object.get("query_modes").?, "exact"));
    try std.testing.expect(testJsonArrayContainsString(created.object.get("query_modes").?, "range"));
    try std.testing.expectEqualStrings("dynamic_template", created.object.get("provenance").?.string);
    try std.testing.expectEqualStrings("queryable", created.object.get("sort_lifecycle_state").?.string);
}

test "metadata.table status promotes schema geo capability when runtime coverage is complete" {
    const schema_json =
        \\{"version":1,"default_type":"doc","dynamic_templates":[{"name":"location","path_match":"location","mapping":{"type":"geopoint","index":true}}],"document_schemas":{"doc":{"schema":{"type":"object","properties":{"location":{"type":"object","x-antfly-field":{"type":"geopoint"}}}}}}}
    ;
    const snapshot: metadata_api.AdminSnapshot = .{
        .status = .{ .metadata_group_id = 1, .metrics = .{} },
        .tables = @constCast((&[_]metadata_table_manager.TableRecord{.{ .table_id = 7, .name = "docs", .schema_json = schema_json, .indexes_json = "{}", .replication_sources_json = "[]", .placement_role = "data" }})[0..]),
        .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{.{ .group_id = 7001, .table_id = 7, .start_key = "", .end_key = null }})[0..]),
        .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
        .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
        .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
        .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
    };

    const template = runtime_schema_mod.DynamicTemplate{
        .name = "location",
        .path_match = "location",
        .mapping = .{
            .field_type = .geopoint,
            .do_index = true,
            .doc_values = true,
            .sortable = false,
            .analyzer = "standard",
        },
    };
    const runtime_schema = runtime_schema_mod.TableSchema{ .dynamic_templates = &.{template} };
    var covered = runtime_schema_mod.dynamicTemplateFieldCapability(runtime_schema, template);
    covered.doc_value_coverage = "covered";
    covered.queryability_state = "queryable";
    runtime_schema_mod.refreshSortLifecycleState(&covered);
    var runtime_capabilities = [_]runtime_schema_mod.FieldCapability{covered};
    var observed_sets = [_]table_reads.ObservedDynamicFieldCapabilitySet{.{
        .index_name = @constCast("full_text_index_v0"),
        .field_capabilities = runtime_capabilities[0..],
    }};
    const storage_statuses = [_]TableStorageStatus{.{
        .table_name = "docs",
        .empty = false,
        .observed_dynamic_field_capability_sets = observed_sets[0..],
    }};

    const encoded = (try encodeSingleTableStatusWithStorageStatuses(std.testing.allocator, &snapshot, "docs", storage_statuses[0..])).?;
    defer std.testing.allocator.free(encoded);
    var parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, encoded, .{});
    defer parsed.deinit();
    const location = testFieldRepresentationByIdentifier(parsed.value, "location") orelse return error.TestUnexpectedResult;
    try std.testing.expectEqualStrings("geopoint", location.object.get("type").?.string);
    try std.testing.expect(testJsonArrayContainsString(location.object.get("query_modes").?, "geo"));
    try std.testing.expect(!location.object.get("sortable").?.bool);
    try std.testing.expectEqualStrings("document_schema", location.object.get("provenance").?.string);
    try std.testing.expectEqualStrings("unsupported", location.object.get("sort_lifecycle_state").?.string);
}

test "metadata.table status does not promote mismatched index sort runtime capability" {
    const schema_json =
        \\{"version":1,"default_type":"doc","dynamic_templates":[{"name":"created","path_match":"created_at","mapping":{"type":"datetime","sortable":true}}],"index_sort":[{"field":"created_at","order":"desc"}],"document_schemas":{"doc":{"schema":{"type":"object","properties":{"created_at":{"type":"string","format":"date-time"}}}}}}
    ;
    const snapshot: metadata_api.AdminSnapshot = .{
        .status = .{ .metadata_group_id = 1, .metrics = .{} },
        .tables = @constCast((&[_]metadata_table_manager.TableRecord{.{ .table_id = 7, .name = "docs", .schema_json = schema_json, .indexes_json = "{}", .replication_sources_json = "[]", .placement_role = "data" }})[0..]),
        .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{.{ .group_id = 7001, .table_id = 7, .start_key = "", .end_key = null }})[0..]),
        .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
        .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
        .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
        .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
    };

    const template = runtime_schema_mod.DynamicTemplate{
        .name = "created",
        .path_match = "created_at",
        .mapping = .{
            .field_type = .datetime,
            .doc_values = true,
            .sortable = true,
            .analyzer = "standard",
        },
    };
    const runtime_schema_without_index_sort = runtime_schema_mod.TableSchema{ .dynamic_templates = &.{template} };
    var covered_without_index_sort = runtime_schema_mod.dynamicTemplateFieldCapability(runtime_schema_without_index_sort, template);
    covered_without_index_sort.doc_value_coverage = "covered";
    covered_without_index_sort.queryability_state = "queryable";
    runtime_schema_mod.refreshSortLifecycleState(&covered_without_index_sort);
    var runtime_capabilities = [_]runtime_schema_mod.FieldCapability{covered_without_index_sort};
    var observed_sets = [_]table_reads.ObservedDynamicFieldCapabilitySet{.{
        .index_name = @constCast("full_text_index_v0"),
        .field_capabilities = runtime_capabilities[0..],
    }};
    const storage_statuses = [_]TableStorageStatus{.{
        .table_name = "docs",
        .empty = false,
        .observed_dynamic_field_capability_sets = observed_sets[0..],
    }};

    const encoded = (try encodeSingleTableStatusWithStorageStatuses(std.testing.allocator, &snapshot, "docs", storage_statuses[0..])).?;
    defer std.testing.allocator.free(encoded);
    var parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, encoded, .{});
    defer parsed.deinit();
    const created = testFieldRepresentationByIdentifier(parsed.value, "created") orelse return error.TestUnexpectedResult;
    try std.testing.expectEqualStrings("datetime", created.object.get("type").?.string);
    try std.testing.expectEqualStrings("declared", created.object.get("sort_lifecycle_state").?.string);
    try std.testing.expect(created.object.get("index_sort_position") == null);
    try std.testing.expect(created.object.get("index_sort_order") == null);
}

test "metadata.table status does not advertise changed index sort direction before rebuild" {
    const schema_json =
        \\{"version":2,"default_type":"doc","dynamic_templates":[{"name":"created","path_match":"created_at","mapping":{"type":"datetime","sortable":true}}],"index_sort":[{"field":"created_at","order":"asc"}],"document_schemas":{"doc":{"schema":{"type":"object","properties":{"created_at":{"type":"string","format":"date-time"}}}}}}
    ;
    const snapshot: metadata_api.AdminSnapshot = .{
        .status = .{ .metadata_group_id = 1, .metrics = .{} },
        .tables = @constCast((&[_]metadata_table_manager.TableRecord{.{ .table_id = 7, .name = "docs", .schema_json = schema_json, .indexes_json = "{}", .replication_sources_json = "[]", .placement_role = "data" }})[0..]),
        .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{.{ .group_id = 7001, .table_id = 7, .start_key = "", .end_key = null }})[0..]),
        .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
        .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
        .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
        .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
    };

    const template = runtime_schema_mod.DynamicTemplate{
        .name = "created",
        .path_match = "created_at",
        .mapping = .{
            .field_type = .datetime,
            .doc_values = true,
            .sortable = true,
            .analyzer = "standard",
        },
    };
    const old_index_sort = [_]runtime_schema_mod.IndexSortField{.{ .field = "created_at", .desc = true }};
    const old_runtime_schema = runtime_schema_mod.TableSchema{
        .dynamic_templates = &.{template},
        .index_sort = &old_index_sort,
    };
    var old_covered = runtime_schema_mod.dynamicTemplateFieldCapability(old_runtime_schema, template);
    old_covered.doc_value_coverage = "covered";
    old_covered.queryability_state = "queryable";
    runtime_schema_mod.refreshSortLifecycleState(&old_covered);
    try std.testing.expectEqualStrings("accelerated", old_covered.sort_lifecycle_state);
    var runtime_capabilities = [_]runtime_schema_mod.FieldCapability{old_covered};
    var observed_sets = [_]table_reads.ObservedDynamicFieldCapabilitySet{.{
        .index_name = @constCast("full_text_index_v0"),
        .field_capabilities = runtime_capabilities[0..],
    }};
    const storage_statuses = [_]TableStorageStatus{.{
        .table_name = "docs",
        .empty = false,
        .observed_dynamic_field_capability_sets = observed_sets[0..],
    }};

    const encoded = (try encodeSingleTableStatusWithStorageStatuses(std.testing.allocator, &snapshot, "docs", storage_statuses[0..])).?;
    defer std.testing.allocator.free(encoded);
    var parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, encoded, .{});
    defer parsed.deinit();
    const created = testFieldRepresentationByIdentifier(parsed.value, "created") orelse return error.TestUnexpectedResult;
    try std.testing.expectEqualStrings("datetime", created.object.get("type").?.string);
    try std.testing.expect(testJsonArrayContainsString(created.object.get("query_modes").?, "exact"));
    try std.testing.expect(testJsonArrayContainsString(created.object.get("query_modes").?, "range"));
    try std.testing.expect(created.object.get("sortable").?.bool);
    try std.testing.expectEqualStrings("declared", created.object.get("sort_lifecycle_state").?.string);
    try std.testing.expect(created.object.get("index_sort_position") == null);
    try std.testing.expect(created.object.get("index_sort_order") == null);
}

test "metadata.table status merges query modes conservatively" {
    var queryable = runtime_schema_mod.observedDynamicFieldCapability(null, "price", .{
        .field_type = .numeric,
        .do_index = true,
        .doc_values = true,
        .sortable = true,
    });
    queryable.doc_value_coverage = "covered";
    queryable.queryability_state = "queryable";
    runtime_schema_mod.refreshSortLifecycleState(&queryable);
    const unqueryable = runtime_schema_mod.observedDynamicFieldCapability(null, "price", .{
        .field_type = .numeric,
        .do_index = false,
        .doc_values = true,
        .sortable = false,
    });

    var merged = try generatedFieldCapabilityAlloc(std.testing.allocator, queryable);
    defer freeGeneratedFieldCapability(std.testing.allocator, merged);
    var incoming = try generatedFieldCapabilityAlloc(std.testing.allocator, unqueryable);
    defer freeGeneratedFieldCapability(std.testing.allocator, incoming);
    freeOwnedStringSlice(std.testing.allocator, incoming.query_modes);
    incoming.query_modes = &.{};

    try std.testing.expect(testStringSliceContains(merged.query_modes, "exact"));
    try std.testing.expect(testStringSliceContains(merged.query_modes, "range"));
    try mergeGeneratedFieldCapability(std.testing.allocator, &merged, incoming);
    try std.testing.expectEqual(@as(usize, 0), merged.query_modes.len);
    try std.testing.expect(!merged.sortable);
}

test "metadata.table status merges observed capabilities conservatively" {
    const snapshot: metadata_api.AdminSnapshot = .{
        .status = .{ .metadata_group_id = 1, .metrics = .{} },
        .tables = @constCast((&[_]metadata_table_manager.TableRecord{.{ .table_id = 7, .name = "docs", .indexes_json = "{}", .replication_sources_json = "[]", .placement_role = "data" }})[0..]),
        .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{.{ .group_id = 7001, .table_id = 7, .start_key = "", .end_key = null }})[0..]),
        .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
        .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
        .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
        .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
    };

    var covered = runtime_schema_mod.observedDynamicFieldCapability(null, "price", .{
        .field_type = .numeric,
        .do_index = true,
        .doc_values = true,
        .sortable = true,
    });
    covered.doc_value_coverage = "covered";
    covered.queryability_state = "queryable";
    runtime_schema_mod.refreshSortLifecycleState(&covered);
    const declared = runtime_schema_mod.observedDynamicFieldCapability(null, "price", .{
        .field_type = .numeric,
        .do_index = true,
        .doc_values = true,
        .sortable = true,
    });
    var observed_capabilities = [_]runtime_schema_mod.FieldCapability{ covered, declared };
    var observed_sets = [_]table_reads.ObservedDynamicFieldCapabilitySet{.{
        .index_name = @constCast("full_text_index_v0"),
        .field_capabilities = observed_capabilities[0..],
    }};
    const storage_statuses = [_]TableStorageStatus{.{
        .table_name = "docs",
        .empty = false,
        .observed_dynamic_field_capability_sets = observed_sets[0..],
    }};

    const encoded = (try encodeSingleTableStatusWithStorageStatuses(std.testing.allocator, &snapshot, "docs", storage_statuses[0..])).?;
    defer std.testing.allocator.free(encoded);
    var parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, encoded, .{});
    defer parsed.deinit();
    const price = testFieldRepresentationByIdentifier(parsed.value, "price") orelse return error.TestUnexpectedResult;
    try std.testing.expectEqualStrings("numeric", price.object.get("type").?.string);
    try std.testing.expect(testJsonArrayContainsString(price.object.get("query_modes").?, "exact"));
    try std.testing.expect(testJsonArrayContainsString(price.object.get("query_modes").?, "range"));
    try std.testing.expectEqualStrings("indexed", price.object.get("sort_lifecycle_state").?.string);
    try std.testing.expectEqualStrings("observed_dynamic", price.object.get("provenance").?.string);
}

test "metadata.table status encoder preserves enrichment summaries without producer configuration" {
    const schema_json =
        \\{"version":1,"default_type":"doc","document_schemas":{"doc":{"schema":{"type":"object","properties":{"producer_json":{"type":"string"}}}}}}
    ;
    const indexes_json =
        \\{
        \\  "document_text":{
        \\    "type":"full_text",
        \\    "artifact_name":"document_chunks_v1",
        \\    "enrichments":[
        \\      {"name":"document_units_v1","kind":"asset","field":"url","producer_json":"{\"type\":\"document_extraction\",\"ocr\":{\"config\":{\"provider\":\"remote\",\"api_key\":\"do-not-return\"}}}"},
        \\      {"name":"document_chunks_v1","kind":"chunk","source_artifact_name":"document_units_v1","field":"text"}
        \\    ]
        \\  },
        \\  "document_vectors":{
        \\    "type":"embeddings",
        \\    "field":"embedding",
        \\    "dims":768,
        \\    "metric":"cosine",
        \\    "enrichments":[
        \\      {"name":"document_chunk_dense_v1","kind":"embedding","source_artifact_name":"document_chunks_v1","field":"text"}
        \\    ]
        \\  }
        \\}
    ;
    const snapshot: metadata_api.AdminSnapshot = .{
        .status = .{ .metadata_group_id = 1, .metrics = .{} },
        .tables = @constCast((&[_]metadata_table_manager.TableRecord{.{
            .table_id = 7,
            .name = "docs",
            .schema_json = schema_json,
            .indexes_json = indexes_json,
            .replication_sources_json = "[]",
            .placement_role = "data",
        }})[0..]),
        .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{.{ .group_id = 7001, .table_id = 7, .start_key = "", .end_key = null }})[0..]),
        .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
        .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
        .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
        .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
    };

    const encoded = (try encodeSingleTableStatus(std.testing.allocator, &snapshot, "docs")).?;
    defer std.testing.allocator.free(encoded);
    var parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, encoded, .{});
    defer parsed.deinit();
    const indexes = parsed.value.object.get("indexes").?;
    const document_text = indexes.object.get("document_text").?;
    const document_enrichments = document_text.object.get("enrichments").?;
    try std.testing.expect(document_enrichments.array.items[0].object.get("producer_json") == null);
    const artifact_enrichments = parsed.value.object.get("artifact_enrichments").?;
    try std.testing.expect(artifact_enrichments.array.items[0].object.get("producer_json") == null);

    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"enrichments\":[{\"name\":\"document_units_v1\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "{\"name\":\"document_chunks_v1\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"enrichments\":[{\"name\":\"document_chunk_dense_v1\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"producer_json\":{\"type\":\"string\"}") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "do-not-return") == null);
}

test "metadata.table list projection redacts only enrichment producer configuration" {
    const encoded =
        \\[{"schema":{"properties":{"producer_json":{"type":"string"}}},"indexes":{"document_text":{"enrichments":[{"name":"units","producer_json":"secret"}]}}}]
    ;
    const projected = try projectInlineEnrichmentConfigsInTableStatusJson(std.testing.allocator, encoded);
    defer std.testing.allocator.free(projected);

    var parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, projected, .{});
    defer parsed.deinit();
    const status = parsed.value.array.items[0];
    try std.testing.expect(status.object.get("schema").?.object.get("properties").?.object.get("producer_json") != null);
    const enrichment = status.object.get("indexes").?.object.get("document_text").?.object.get("enrichments").?.array.items[0];
    try std.testing.expect(enrichment.object.get("producer_json") == null);
    try std.testing.expect(std.mem.indexOf(u8, projected, "secret") == null);
}

test "metadata.table debug encoder emits runtime schemas and index bindings" {
    const schema_v1 =
        \\{"version":1,"default_type":"doc","dynamic_templates":[{"name":"dates","path_match":"created_at","mapping":{"type":"datetime","sortable":true}}],"index_sort":[{"field":"created_at","order":"desc"}],"document_schemas":{"doc":{"schema":{"type":"object","properties":{"title":{"type":"string","x-antfly-types":["text"],"x-antfly-analyzer":"french"}}}}}}
    ;
    const schema_v0 =
        \\{"version":0,"default_type":"doc","document_schemas":{"doc":{"schema":{"type":"object","properties":{"name":{"type":"string","x-antfly-types":["search_as_you_type"]}}}}}}
    ;
    const snapshot: metadata_api.AdminSnapshot = .{
        .status = .{ .metadata_group_id = 1, .metrics = .{} },
        .tables = @constCast((&[_]metadata_table_manager.TableRecord{.{
            .table_id = 7,
            .name = "docs",
            .schema_json = schema_v1,
            .read_schema_json = schema_v0,
            .indexes_json = "{\"full_text_index_v0\":{\"type\":\"full_text\"},\"full_text_index_v1\":{\"type\":\"full_text\"}}",
            .replication_sources_json = "[]",
            .placement_role = "data",
        }})[0..]),
        .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{.{ .group_id = 7001, .table_id = 7, .start_key = "", .end_key = null }})[0..]),
        .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
        .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
        .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
        .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
    };

    const encoded = (try encodeSingleTableStatusWithRuntimeSchemaDebug(std.testing.allocator, &snapshot, "docs", null)).?;
    defer std.testing.allocator.free(encoded);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"debug\":{\"runtime_schemas\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"slot\":\"active\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"slot\":\"read\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"index_name\":\"full_text_index_v0\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"schema_slot\":\"read\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"schema_slot\":\"active\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"analyzer\":\"french\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"sortable\":true") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"missing_null_policy\":\"missing_rejected\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"index_sort\":[{\"field\":\"created_at\",\"order\":\"desc\"},{\"field\":\"_id\",\"order\":\"asc\"}]") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"field_capabilities\":[{\"field\":\"_id\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"field\":\"created_at\",\"path_pattern\":\"created_at\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"query_modes\":[\"exact\",\"range\"]") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"provenance\":\"dynamic_template\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"sort_lifecycle_state\":\"declared\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"index_sort_position\":0,\"index_sort_order\":\"desc\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"field\":\"title\",\"emitted_name\":\"title\",\"document_schema\":\"doc\",\"type\":\"text\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"query_modes\":[\"full_text\"]") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"algebraic_capabilities\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"capability_fingerprint\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"lifecycle_status\":\"rebuild_required\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"requires_rebuild\":true") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"materializations\":[]") != null);
}

pub fn testRuntimeSchemaDebugEmitsObservedDynamicCapabilities() !void {
    const schema_json =
        \\{"version":1,"default_type":"doc","dynamic_templates":[{"name":"status","path_match":"meta.status","mapping":{"type":"keyword"}}],"document_schemas":{"doc":{"schema":{"type":"object","additionalProperties":true}}}}
    ;
    const snapshot: metadata_api.AdminSnapshot = .{
        .status = .{ .metadata_group_id = 1, .metrics = .{} },
        .tables = @constCast((&[_]metadata_table_manager.TableRecord{.{
            .table_id = 7,
            .name = "docs",
            .schema_json = schema_json,
            .indexes_json = "{\"full_text_index_v1\":{\"type\":\"full_text\"}}",
            .replication_sources_json = "[]",
            .placement_role = "data",
        }})[0..]),
        .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{.{ .group_id = 7001, .table_id = 7, .start_key = "", .end_key = null }})[0..]),
        .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
        .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
        .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
        .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
    };
    var observed_capabilities = [_]runtime_schema_mod.FieldCapability{
        runtime_schema_mod.observedDynamicFieldCapability(null, "meta.status", .{
            .field_type = .keyword,
            .do_index = true,
            .store = true,
            .doc_values = true,
            .sortable = true,
            .analyzer = "keyword",
        }),
    };
    var observed_sets = [_]table_reads.ObservedDynamicFieldCapabilitySet{.{
        .index_name = @constCast("full_text_index_v1"),
        .field_capabilities = observed_capabilities[0..],
    }};
    const storage_statuses = [_]TableStorageStatus{.{
        .table_name = "docs",
        .empty = false,
        .observed_dynamic_field_capability_sets = observed_sets[0..],
    }};

    const encoded = (try encodeSingleTableStatusWithRuntimeSchemaDebug(std.testing.allocator, &snapshot, "docs", storage_statuses[0..])).?;
    defer std.testing.allocator.free(encoded);

    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"index_name\":\"full_text_index_v1\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"observed_dynamic_field_capabilities\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"field\":\"meta.status\",\"type\":\"keyword\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"query_modes\":[\"exact\"]") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"provenance\":\"observed_dynamic\"") != null);
}

pub fn testRuntimeSchemaDebugEmitsSortCapabilities() !void {
    const schema_json =
        \\{"version":1,"default_type":"doc","dynamic_templates":[{"name":"dates","path_match":"created_at","mapping":{"type":"datetime","sortable":true}}],"index_sort":[{"field":"created_at","order":"desc"}],"document_schemas":{"doc":{"schema":{"type":"object","properties":{"title":{"type":"string","x-antfly-types":["text"],"x-antfly-analyzer":"french"}}}}}}
    ;
    const snapshot: metadata_api.AdminSnapshot = .{
        .status = .{ .metadata_group_id = 1, .metrics = .{} },
        .tables = @constCast((&[_]metadata_table_manager.TableRecord{.{
            .table_id = 7,
            .name = "docs",
            .schema_json = schema_json,
            .indexes_json = "{\"full_text_index_v1\":{\"type\":\"full_text\"}}",
            .replication_sources_json = "[]",
            .placement_role = "data",
        }})[0..]),
        .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{.{ .group_id = 7001, .table_id = 7, .start_key = "", .end_key = null }})[0..]),
        .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
        .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
        .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
        .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
    };

    const encoded = (try encodeSingleTableStatusWithRuntimeSchemaDebug(std.testing.allocator, &snapshot, "docs", null)).?;
    defer std.testing.allocator.free(encoded);

    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"field_capabilities\":[{\"field\":\"_id\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"field\":\"created_at\",\"path_pattern\":\"created_at\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"query_modes\":[\"exact\",\"range\"]") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"provenance\":\"dynamic_template\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"sort_lifecycle_state\":\"declared\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"index_sort_position\":0,\"index_sort_order\":\"desc\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"field\":\"_id\",\"type\":\"keyword\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"index_sort_position\":1,\"index_sort_order\":\"asc\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"field\":\"title\",\"emitted_name\":\"title\",\"document_schema\":\"doc\",\"type\":\"text\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"query_modes\":[\"full_text\"]") != null);
}

test "create table parser preserves supported metadata fields" {
    var parsed = try parseCreateTableRequest(std.testing.allocator, "{\"num_shards\":1,\"description\":\"docs table\",\"schema\":{\"kind\":\"demo\"},\"indexes\":{\"default\":{}},\"replication_sources\":[{\"type\":\"postgres\",\"dsn\":\"postgres://db\",\"postgres_table\":\"users\"}]}");
    defer parsed.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(?u32, 1), parsed.num_shards);
    try std.testing.expectEqualStrings("docs table", parsed.description.?);
    try std.testing.expectEqualStrings("{\"version\":0,\"kind\":\"demo\"}", parsed.schema_json.?);
    var stored_indexes = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, parsed.indexes_json.?, .{});
    defer stored_indexes.deinit();
    const default_index = stored_indexes.value.object.get("full_text_index_v0") orelse return error.TestUnexpectedResult;
    try std.testing.expect(coverage_policy_mod.incarnation(default_index) != null);
    try std.testing.expectEqualStrings("[{\"type\":\"postgres\",\"dsn\":\"postgres://db\",\"postgres_table\":\"users\"}]", parsed.replication_sources_json.?);
}

test "create table rejects caller-managed schema versions" {
    const body =
        "{\"schema\":{\"version\":7,\"document_schemas\":{\"file\":{\"schema\":{\"type\":\"object\",\"additionalProperties\":true}}}}}";
    try std.testing.expectError(
        error.SchemaVersionManagedByBackend,
        parseCreateTableRequest(std.testing.allocator, body),
    );
    try std.testing.expectError(
        error.SchemaVersionManagedByBackend,
        parseStoredCreateTableRequest(std.testing.allocator, body),
    );

    var stored = try parseStoredCreateTableRequest(
        std.testing.allocator,
        "{\"schema\":{\"version\":0},\"indexes\":{\"full_text_index_v0\":{\"type\":\"full_text\"}}}",
    );
    defer stored.deinit(std.testing.allocator);
    try std.testing.expectEqualStrings("{\"version\":0}", stored.schema_json.?);
    var stored_indexes = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, stored.indexes_json.?, .{});
    defer stored_indexes.deinit();
    const default_index = stored_indexes.value.object.get("full_text_index_v0") orelse return error.TestUnexpectedResult;
    try std.testing.expect(coverage_policy_mod.incarnation(default_index) != null);
}

test "external lake create table preserves opt-in indexes across metadata normalization" {
    const a = std.testing.allocator;
    for ([_][]const u8{ "parquet", "iceberg" }) |format| {
        for ([_][]const u8{ "", ",\"indexes\":{}", ",\"indexes\":{\"label_text\":{\"type\":\"full_text\",\"field\":\"label\"}}" }) |indexes| {
            const body = try std.fmt.allocPrint(a, "{{\"schema\":{{\"storage_mode\":\"relational\",\"base_source\":{{\"kind\":\"external\",\"table_id\":\"lake\",\"format\":\"{s}\",\"uri\":\"file:///lake\"}}}}{s}}}", .{ format, indexes });
            defer a.free(body);
            var request = try parseCreateTableRequest(a, body);
            defer request.deinit(a);
            var parsed = try std.json.parseFromSlice(std.json.Value, a, request.indexes_json.?, .{});
            defer parsed.deinit();
            try std.testing.expect(!parsed.value.object.contains(default_full_text_index_name));
            try std.testing.expectEqual(@as(usize, if (std.mem.indexOf(u8, indexes, "label_text") != null) 1 else 0), parsed.value.object.count());
            const encoded = try encodeStoredCreateTableRequestAlloc(a, request);
            defer a.free(encoded);
            var stored = try parseStoredCreateTableRequest(a, encoded);
            defer stored.deinit(a);
            try std.testing.expectEqualStrings(request.indexes_json.?, stored.indexes_json.?);
        }
    }
}

test "create table raw parser merges default full text with quickstart embedding index" {
    var parsed = try parseCreateTableRequest(std.testing.allocator,
        \\{
        \\  "indexes": {
        \\    "title_body": {
        \\      "type": "embeddings",
        \\      "template": "{{title}} {{body}}",
        \\      "embedder": {"provider":"antfly","model":"antflydb/clipclap"},
        \\      "chunker": {"provider":"antfly","text":{"target_tokens":200,"overlap_tokens":25}}
        \\    }
        \\  }
        \\}
    );
    defer parsed.deinit(std.testing.allocator);

    try std.testing.expect(std.mem.indexOf(u8, parsed.indexes_json.?, "\"full_text_index_v0\":{\"name\":\"full_text_index_v0\",\"type\":\"full_text\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, parsed.indexes_json.?, "\"title_body\":{") != null);
    try std.testing.expect(std.mem.indexOf(u8, parsed.indexes_json.?, "\"_index_incarnation\":") != null);
}

test "create table raw parser preserves named field full text index" {
    var parsed = try parseCreateTableRequest(
        std.testing.allocator,
        "{\"indexes\":{\"body_search\":{\"type\":\"full_text\",\"field\":\"body\"}}}",
    );
    defer parsed.deinit(std.testing.allocator);

    try std.testing.expect(std.mem.indexOf(u8, parsed.indexes_json.?, "\"full_text_index_v0\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, parsed.indexes_json.?, "\"body_search\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, parsed.indexes_json.?, "\"field\":\"body\"") != null);
}

test "create table raw parser rejects ambiguous index identities" {
    try std.testing.expectError(
        error.InvalidCreateTableRequest,
        parseCreateTableRequest(
            std.testing.allocator,
            "{\"indexes\":{\"body_search\":{\"name\":\"other\",\"type\":\"full_text\",\"field\":\"body\"}}}",
        ),
    );
    try std.testing.expectError(
        error.InvalidCreateTableRequest,
        parseCreateTableRequest(
            std.testing.allocator,
            "{\"indexes\":{\"default\":{\"type\":\"full_text\",\"artifact_name\":\"chunks_v1\"}}}",
        ),
    );
}

test "create table raw parser preserves artifact backed full text index" {
    var parsed = try parseCreateTableRequest(
        std.testing.allocator,
        "{\"indexes\":{\"document_text\":{\"name\":\"document_text\",\"type\":\"full_text\",\"field\":\"text\",\"artifact_name\":\"document_chunks_v1\",\"enrichments\":[{\"name\":\"document_units_v1\",\"kind\":\"asset\",\"field\":\"url\"},{\"name\":\"document_chunks_v1\",\"kind\":\"chunk\",\"field\":\"text\",\"source_artifact_name\":\"document_units_v1\",\"chunk_size\":512}]}}}",
    );
    defer parsed.deinit(std.testing.allocator);

    try std.testing.expect(std.mem.indexOf(u8, parsed.indexes_json.?, "\"full_text_index_v0\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, parsed.indexes_json.?, "\"document_text\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, parsed.indexes_json.?, "\"artifact_name\":\"document_chunks_v1\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, parsed.indexes_json.?, "\"enrichments\"") != null);
}

test "create table raw parser preserves source-only artifact full text index" {
    var parsed = try parseCreateTableRequest(
        std.testing.allocator,
        "{\"indexes\":{\"document_vectors\":{\"type\":\"embeddings\",\"dimension\":3,\"sources\":[{\"artifact\":\"document_dense_v1\"}],\"enrichments\":[{\"name\":\"document_chunks_v1\",\"kind\":\"chunk\",\"field\":\"body\",\"chunk_size\":512},{\"name\":\"document_dense_v1\",\"kind\":\"embedding\",\"field\":\"body\",\"expected_dims\":3}]},\"document_text_union\":{\"type\":\"full_text\",\"field\":\"text\",\"sources\":[{\"artifact\":\"document_chunks_v1\"}]}}}",
    );
    defer parsed.deinit(std.testing.allocator);

    try std.testing.expect(std.mem.indexOf(u8, parsed.indexes_json.?, "\"document_text_union\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, parsed.indexes_json.?, "\"sources\":[{\"artifact\":\"document_chunks_v1\"}]") != null);
}

test "create table raw parser accepts its canonical full text output" {
    var first = try parseCreateTableRequest(std.testing.allocator,
        \\{"num_shards":6,"indexes":{"title_body":{"type":"embeddings","field":"body","dimension":3}}}
    );
    defer first.deinit(std.testing.allocator);

    const forwarded = try std.fmt.allocPrint(
        std.testing.allocator,
        "{{\"num_shards\":6,\"indexes\":{s}}}",
        .{first.indexes_json.?},
    );
    defer std.testing.allocator.free(forwarded);
    try std.testing.expectError(
        error.InvalidCreateTableRequest,
        parseCreateTableRequest(std.testing.allocator, forwarded),
    );
    var second = try parseStoredCreateTableRequest(std.testing.allocator, forwarded);
    defer second.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(?u32, 6), second.num_shards);
    try std.testing.expect(std.mem.indexOf(u8, second.indexes_json.?, "\"full_text_index_v0\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, second.indexes_json.?, "\"title_body\"") != null);
}

test "stored create table encoding round-trips a normalized public request" {
    var parsed = try parseCreateTableRequest(std.testing.allocator, "{\"num_shards\":2,\"description\":\"docs \\\"quoted\\\" table\",\"schema\":{\"kind\":\"demo\"},\"indexes\":{\"title_body\":{\"type\":\"embeddings\",\"field\":\"body\",\"dimension\":3}},\"replication_sources\":[{\"type\":\"postgres\",\"dsn\":\"postgres://db\",\"postgres_table\":\"users\"}]}");
    defer parsed.deinit(std.testing.allocator);

    const encoded = try encodeStoredCreateTableRequestAlloc(std.testing.allocator, parsed);
    defer std.testing.allocator.free(encoded);

    try std.testing.expectError(
        error.InvalidCreateTableRequest,
        parseCreateTableRequest(std.testing.allocator, encoded),
    );
    var decoded = try parseStoredCreateTableRequest(std.testing.allocator, encoded);
    defer decoded.deinit(std.testing.allocator);

    try std.testing.expectEqual(parsed.num_shards, decoded.num_shards);
    try std.testing.expectEqualStrings(parsed.description.?, decoded.description.?);
    try std.testing.expectEqualStrings(parsed.schema_json.?, decoded.schema_json.?);
    try std.testing.expectEqualStrings(parsed.indexes_json.?, decoded.indexes_json.?);
    try std.testing.expectEqualStrings(parsed.replication_sources_json.?, decoded.replication_sources_json.?);
}

test "stored create table encoding preserves empty requests" {
    const encoded = try encodeStoredCreateTableRequestAlloc(std.testing.allocator, .{});
    defer std.testing.allocator.free(encoded);
    try std.testing.expectEqualStrings("{}", encoded);

    var decoded = try parseStoredCreateTableRequest(std.testing.allocator, encoded);
    defer decoded.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(?u32, null), decoded.num_shards);
    try std.testing.expect(decoded.description == null);
    try std.testing.expect(decoded.schema_json == null);
    try std.testing.expect(decoded.storage == null);
}

test "create table parser rejects schemas that cannot derive runtime mappings" {
    const invalid_index_sort =
        \\{
        \\  "schema": {
        \\    "dynamic_templates": [
        \\      {"name":"rank","path_match":"rank","mapping":{"type":"numeric","sortable":false}}
        \\    ],
        \\    "index_sort": [
        \\      {"field":"rank","order":"asc"}
        \\    ]
        \\  }
        \\}
    ;
    try std.testing.expectError(
        error.InvalidCreateTableRequest,
        parseCreateTableRequest(std.testing.allocator, invalid_index_sort),
    );

    const invalid_id_order =
        \\{
        \\  "schema": {
        \\    "index_sort": [
        \\      {"field":"_id","order":"desc"}
        \\    ]
        \\  }
        \\}
    ;
    try std.testing.expectError(
        error.InvalidCreateTableRequest,
        parseCreateTableRequest(std.testing.allocator, invalid_id_order),
    );
}

test "schema-derived algebraic indexes expand into explicit capability config" {
    const alloc = std.testing.allocator;
    const schema_json =
        \\{"version":1,"default_type":"doc","document_schemas":{"doc":{"schema":{"type":"object","properties":{"customer":{"type":"keyword"},"amount":{"type":"number"},"created_at":{"type":"datetime"}}}}}}
    ;
    const indexes_json =
        \\{"sales_rollup":{"type":"algebraic","derive_from_schema":true}}
    ;

    try validatePublicAlgebraicIndexesJson(alloc, indexes_json);
    const expanded = try expandSchemaDerivedAlgebraicIndexesAlloc(alloc, "orders", indexes_json, schema_json);
    defer alloc.free(expanded);

    try std.testing.expect(std.mem.indexOf(u8, expanded, "\"derive_from_schema\"") == null);
    try std.testing.expect(std.mem.indexOf(u8, expanded, "\"type\":\"algebraic\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, expanded, "\"table\":\"orders\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, expanded, "\"group_fields\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, expanded, "\"measure_fields\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, expanded, "\"time_fields\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, expanded, "\"materializations\":[]") != null);
    try std.testing.expect(std.mem.indexOf(u8, expanded, "\"sum_by_customer\"") == null);
}

test "schema-derived algebraic indexes require a schema" {
    try std.testing.expectError(
        error.InvalidCreateTableRequest,
        expandSchemaDerivedAlgebraicIndexesAlloc(
            std.testing.allocator,
            "orders",
            "{\"sales_rollup\":{\"type\":\"algebraic\",\"derive_from_schema\":true}}",
            "",
        ),
    );
}

test "single schema-derived algebraic index expands into explicit capability config" {
    const alloc = std.testing.allocator;
    const schema_json =
        \\{"version":1,"default_type":"doc","document_schemas":{"doc":{"schema":{"type":"object","properties":{"customer":{"type":"keyword"},"amount":{"type":"number"}}}}}}
    ;
    const index_json =
        \\{"type":"algebraic","derive_from_schema":true}
    ;
    try validatePublicAlgebraicIndexJson(alloc, index_json);
    const expanded = try expandSchemaDerivedAlgebraicIndexAlloc(
        alloc,
        "orders",
        index_json,
        schema_json,
    );
    defer alloc.free(expanded);

    try std.testing.expect(std.mem.indexOf(u8, expanded, "\"derive_from_schema\"") == null);
    try std.testing.expect(std.mem.indexOf(u8, expanded, "\"group_fields\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, expanded, "\"measure_fields\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, expanded, "\"materializations\":[]") != null);
    try std.testing.expect(std.mem.indexOf(u8, expanded, "\"sum_by_customer\"") == null);
}

test "public algebraic index definitions cannot override schema-derived capabilities" {
    const alloc = std.testing.allocator;
    try std.testing.expectError(
        error.InvalidCreateTableRequest,
        validatePublicAlgebraicIndexJson(alloc, "{\"type\":\"algebraic\",\"materializations\":[]}"),
    );
    try std.testing.expectError(
        error.InvalidCreateTableRequest,
        validatePublicAlgebraicIndexJson(alloc, "{\"type\":\"algebraic\",\"derive_from_schema\":true,\"materializations\":[]}"),
    );
    try std.testing.expectError(
        error.InvalidCreateTableRequest,
        validatePublicAlgebraicIndexJson(alloc, "{\"type\":\"algebraic\",\"derive_from_schema\":true,\"group_fields\":[]}"),
    );
    try std.testing.expectError(
        error.InvalidCreateTableRequest,
        validatePublicAlgebraicIndexJson(alloc, "{\"type\":\"algebraic\",\"derive_from_schema\":true,\"dynamic_field_rules\":[]}"),
    );
    try std.testing.expectError(
        error.InvalidCreateTableRequest,
        validatePublicAlgebraicIndexJson(alloc, "{\"type\":\"algebraic\",\"derive_from_schema\":true,\"dynamic_rules_backfill_pending\":false}"),
    );
}

test "create table parser preserves postgres slot and publication metadata fields" {
    var parsed = try parseCreateTableRequest(
        std.testing.allocator,
        "{\"replication_sources\":[{\"type\":\"postgres\",\"dsn\":\"postgres://db\",\"postgres_table\":\"users\",\"slot_name\":\"custom_slot\",\"publication_name\":\"custom_pub\"}]}",
    );
    defer parsed.deinit(std.testing.allocator);
    try std.testing.expectEqualStrings(
        "[{\"type\":\"postgres\",\"dsn\":\"postgres://db\",\"postgres_table\":\"users\",\"slot_name\":\"custom_slot\",\"publication_name\":\"custom_pub\"}]",
        parsed.replication_sources_json.?,
    );
}

test "create table parser preserves postgres exact cutover requirement metadata field" {
    var parsed = try parseCreateTableRequest(
        std.testing.allocator,
        "{\"replication_sources\":[{\"type\":\"postgres\",\"dsn\":\"postgres://db\",\"postgres_table\":\"users\",\"require_exact_cutover\":true}]}",
    );
    defer parsed.deinit(std.testing.allocator);
    try std.testing.expectEqualStrings(
        "[{\"type\":\"postgres\",\"dsn\":\"postgres://db\",\"postgres_table\":\"users\",\"require_exact_cutover\":true}]",
        parsed.replication_sources_json.?,
    );
}

test "derive initial ranges honors shard count" {
    const table = deriveTableRecord("docs", .{ .num_shards = 4 });
    const ranges = try deriveInitialRanges(std.testing.allocator, table);
    defer {
        for (ranges) |record| metadata_table_manager.freeRange(std.testing.allocator, record);
        std.testing.allocator.free(ranges);
    }

    try std.testing.expectEqual(@as(usize, 4), ranges.len);
    try std.testing.expectEqual(table.table_id, ranges[0].table_id);
    try std.testing.expectEqualStrings("", ranges[0].start_key);
    try std.testing.expectEqualStrings("40", ranges[0].end_key.?);
    try std.testing.expectEqualStrings("40", ranges[1].start_key);
    try std.testing.expectEqualStrings("80", ranges[1].end_key.?);
    try std.testing.expectEqualStrings("80", ranges[2].start_key);
    try std.testing.expectEqualStrings("c0", ranges[2].end_key.?);
    try std.testing.expectEqualStrings("c0", ranges[3].start_key);
    try std.testing.expect(ranges[3].end_key == null);
}

test "table recreation derives incarnation-specific data groups" {
    const table = deriveTableRecord("docs", .{ .num_shards = 4 });
    const original = try deriveInitialRangesForGeneration(std.testing.allocator, table, 0);
    defer {
        for (original) |record| metadata_table_manager.freeRange(std.testing.allocator, record);
        std.testing.allocator.free(original);
    }
    const recreated = try deriveInitialRangesForGeneration(std.testing.allocator, table, 2);
    defer {
        for (recreated) |record| metadata_table_manager.freeRange(std.testing.allocator, record);
        std.testing.allocator.free(recreated);
    }
    const replay = try deriveInitialRangesForGeneration(std.testing.allocator, table, 2);
    defer {
        for (replay) |record| metadata_table_manager.freeRange(std.testing.allocator, record);
        std.testing.allocator.free(replay);
    }

    for (original, recreated, replay) |old_range, new_range, replay_range| {
        try std.testing.expect(old_range.group_id != new_range.group_id);
        try std.testing.expectEqual(new_range.group_id, replay_range.group_id);
    }
}

test "restore group derivation matches create and validates its shard coordinate" {
    const table = deriveTableRecord("docs", .{ .num_shards = 4 });
    const ranges = try deriveInitialRangesForGeneration(std.testing.allocator, table, 9);
    defer {
        for (ranges) |record| metadata_table_manager.freeRange(std.testing.allocator, record);
        std.testing.allocator.free(ranges);
    }
    for (ranges, 0..) |range, index| {
        try std.testing.expectEqual(
            range.group_id,
            try deriveInitialRangeGroupIdForGeneration("docs", @intCast(index), 4, 9),
        );
    }
    try std.testing.expectError(
        error.InvalidCreateTableRequest,
        deriveInitialRangeGroupIdForGeneration("docs", 4, 4, 9),
    );
    try std.testing.expectError(
        error.InvalidCreateTableRequest,
        deriveInitialRangeGroupIdForGeneration("docs", 0, 0, 9),
    );
}

test "create table parser rejects zero shards" {
    try std.testing.expectError(
        error.InvalidCreateTableRequest,
        parseCreateTableRequest(std.testing.allocator, "{\"num_shards\":0}"),
    );
}

test "create table parser rejects malformed replication sources" {
    try std.testing.expectError(
        error.InvalidCreateTableRequest,
        parseCreateTableRequest(std.testing.allocator, "{\"replication_sources\":{\"type\":\"postgres\"}}"),
    );
    try std.testing.expectError(
        error.InvalidCreateTableRequest,
        parseCreateTableRequest(std.testing.allocator, "{\"replication_sources\":[{\"type\":\"postgres\",\"dsn\":123,\"postgres_table\":\"users\"}]}"),
    );
}

test "schema update parser preserves object payload" {
    const parsed = try parseSchemaUpdateRequest(std.testing.allocator, "{\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\"}}}}");
    defer std.testing.allocator.free(parsed);
    try std.testing.expectEqualStrings("{\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\"}}}}", parsed);
}

test "schema update parser rejects malformed document schema payloads" {
    try std.testing.expectError(
        error.InvalidSchemaUpdateRequest,
        parseSchemaUpdateRequest(std.testing.allocator, "{\"document_schemas\":{\"doc\":{}}}"),
    );
    try std.testing.expectError(
        error.InvalidSchemaUpdateRequest,
        parseSchemaUpdateRequest(std.testing.allocator, "{\"document_schemas\":{\"doc\":{\"schema\":true}}}"),
    );
    try std.testing.expectError(
        error.InvalidSchemaUpdateRequest,
        parseSchemaUpdateRequest(std.testing.allocator, "{\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"string\"}}}}"),
    );
}

test "schema update parser rejects invalid top-level schema fields" {
    try std.testing.expectError(
        error.InvalidSchemaUpdateRequest,
        parseSchemaUpdateRequest(std.testing.allocator, "{\"version\":-1}"),
    );
    try std.testing.expectError(
        error.InvalidSchemaUpdateRequest,
        parseSchemaUpdateRequest(std.testing.allocator, "{\"ttl_duration_ns\":-1}"),
    );
    try std.testing.expectError(
        error.InvalidSchemaUpdateRequest,
        parseSchemaUpdateRequest(std.testing.allocator, "{\"dynamic_templates\":true}"),
    );
    try std.testing.expectError(
        error.InvalidSchemaUpdateRequest,
        parseSchemaUpdateRequest(std.testing.allocator, "{\"dynamic_templates\":{\"body\":{\"mapping\":true}}}"),
    );
    try std.testing.expectError(
        error.InvalidSchemaUpdateRequest,
        parseSchemaUpdateRequest(std.testing.allocator, "{\"index_sort\":[]}"),
    );
    try std.testing.expectError(
        error.InvalidSchemaUpdateRequest,
        parseSchemaUpdateRequest(std.testing.allocator, "{\"index_sort\":[{\"field\":\"created_at\",\"order\":\"newest\"}]}"),
    );
    try std.testing.expectError(
        error.InvalidSchemaUpdateRequest,
        parseSchemaUpdateRequest(std.testing.allocator, "{\"index_sort\":[{\"field\":\"created_at\",\"order\":\"asc\",\"desc\":false}]}"),
    );
}

test "validated table schema parses default type and dynamic templates" {
    var parsed = try parseValidatedTableSchema(
        std.testing.allocator,
        "{\"default_type\":\"doc\",\"enforce_types\":true,\"dynamic_templates\":{\"meta\":{\"match\":\"meta_*\",\"mapping\":{\"type\":\"keyword\"}}},\"index_sort\":[{\"field\":\"meta_rank\",\"order\":\"desc\"}],\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"properties\":{\"title\":{\"type\":\"text\"},\"published\":{\"type\":\"boolean\"}}}}}}",
    );
    defer parsed.deinit(std.testing.allocator);

    try std.testing.expectEqualStrings("doc", parsed.default_type);
    try std.testing.expect(parsed.enforce_types);
    try std.testing.expectEqual(@as(usize, 1), parsed.document_schemas.len);
    try std.testing.expectEqual(@as(usize, 1), parsed.dynamic_templates.len);
    try std.testing.expectEqual(@as(usize, 1), parsed.index_sort.len);
    try std.testing.expectEqualStrings("meta_rank", parsed.index_sort[0].field);
    try std.testing.expect(parsed.index_sort[0].desc);
}

test "table schema write validation rejects unknown fields when enforce_types is enabled" {
    var parsed = try parseValidatedTableSchema(
        std.testing.allocator,
        "{\"default_type\":\"doc\",\"enforce_types\":true,\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"properties\":{\"title\":{\"type\":\"text\"}}}}}}",
    );
    defer parsed.deinit(std.testing.allocator);

    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateBatchWritesAgainstTableSchema(std.testing.allocator, parsed, &.{.{ .key = "doc:a", .value = "{\"title\":\"alpha\",\"body\":\"unexpected\"}" }}),
    );
}

test "table schema write validation uses explicit type and basic field type checks" {
    var parsed = try parseValidatedTableSchema(
        std.testing.allocator,
        "{\"enforce_types\":true,\"document_schemas\":{\"article\":{\"schema\":{\"type\":\"object\",\"properties\":{\"title\":{\"type\":\"text\"}}}},\"event\":{\"schema\":{\"type\":\"object\",\"properties\":{\"starts_at\":{\"type\":\"datetime\"}}}}}}",
    );
    defer parsed.deinit(std.testing.allocator);

    try validateBatchWritesAgainstTableSchema(std.testing.allocator, parsed, &.{.{ .key = "doc:a", .value = "{\"_type\":\"article\",\"title\":\"alpha\"}" }});
    try std.testing.expectError(
        error.InvalidBatchRequest,
        validateBatchWritesAgainstTableSchema(std.testing.allocator, parsed, &.{.{ .key = "doc:b", .value = "{\"title\":\"missing type\"}" }}),
    );
}

test "metadata.schema update preserves read schema and adds versioned full-text index" {
    const table: metadata_table_manager.TableRecord = .{
        .table_id = 7,
        .name = "docs",
        .description = "docs table",
        .schema_json = "{\"version\":0,\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\"}}},\"dynamic_templates\":{\"body\":{\"mapping\":{\"type\":\"text\"}}}}",
        .indexes_json = "{\"full_text_index_v0\":{\"type\":\"full_text\"},\"embed_idx\":{\"type\":\"embeddings\",\"dimension\":384}}",
        .replication_sources_json = "[\"seed\"]",
        .placement_role = "data",
    };

    const updated = try applySchemaUpdateRecord(
        std.testing.allocator,
        &table,
        "{\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"properties\":{\"title\":{\"type\":\"string\"}}}}},\"dynamic_templates\":{\"body\":{\"mapping\":{\"type\":\"text\"}}}}",
    );
    defer metadata_table_manager.freeTable(std.testing.allocator, updated);

    try std.testing.expect(try foreignKeyPublicationIndexesValid(std.testing.allocator, table.name, table.indexes_json, updated.indexes_json, updated.schema_json, 1, table.full_text_read_index));
    const forged = try std.fmt.allocPrint(std.testing.allocator, "{s},\"rogue\":{{\"type\":\"full_text\"}}}}", .{updated.indexes_json[0 .. updated.indexes_json.len - 1]});
    defer std.testing.allocator.free(forged);
    try std.testing.expect(!try foreignKeyPublicationIndexesValid(std.testing.allocator, table.name, table.indexes_json, forged, updated.schema_json, 1, table.full_text_read_index));

    try std.testing.expect(std.mem.indexOf(u8, updated.schema_json, "\"version\":1") != null);
    try std.testing.expect(std.mem.indexOf(u8, updated.read_schema_json, "\"version\":0") != null);
    try std.testing.expect(std.mem.indexOf(u8, updated.read_schema_json, "\"document_schemas\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, updated.indexes_json, "\"full_text_index_v0\":{\"type\":\"full_text\"}") != null);
    try std.testing.expect(std.mem.indexOf(u8, updated.indexes_json, "\"embed_idx\":{\"type\":\"embeddings\",\"dimension\":384}") != null);
    try std.testing.expect(std.mem.indexOf(u8, updated.indexes_json, "\"full_text_index_v1\":{\"name\":\"full_text_index_v1\",\"type\":\"full_text\"") != null);
}

test "metadata.schema update versions template-only changes" {
    const table: metadata_table_manager.TableRecord = .{
        .table_id = 7,
        .name = "docs",
        .schema_json = "{\"version\":2,\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\"}}},\"dynamic_templates\":{\"body\":{\"mapping\":{\"type\":\"text\"}}}}",
        .read_schema_json = "{\"version\":1,\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"properties\":{\"title\":{\"type\":\"string\"}}}}}}",
        .indexes_json = "{\"full_text_index_v1\":{\"type\":\"full_text\"},\"full_text_index_v2\":{\"type\":\"full_text\"}}",
        .replication_sources_json = "[]",
        .placement_role = "data",
    };

    const updated = try applySchemaUpdateRecord(
        std.testing.allocator,
        &table,
        "{\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\"}}},\"dynamic_templates\":{\"body\":{\"mapping\":{\"type\":\"keyword\"}}}}",
    );
    defer metadata_table_manager.freeTable(std.testing.allocator, updated);

    try std.testing.expect(std.mem.indexOf(u8, updated.schema_json, "\"version\":3") != null);
    try std.testing.expectEqualStrings(table.read_schema_json, updated.read_schema_json);
    try std.testing.expect(std.mem.indexOf(u8, updated.indexes_json, "\"full_text_index_v2\":{\"type\":\"full_text\"}") != null);
    try std.testing.expect(std.mem.indexOf(u8, updated.indexes_json, "\"full_text_index_v3\":{\"name\":\"full_text_index_v3\",\"type\":\"full_text\"") != null);
}

test "metadata.schema update versions only the active primary full-text index with a fresh incarnation" {
    const alloc = std.testing.allocator;
    const table: metadata_table_manager.TableRecord = .{
        .table_id = 7,
        .name = "docs",
        .schema_json = "{\"version\":2,\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\"}}}}",
        .read_schema_json = "{\"version\":1}",
        // Put a named artifact index first and an older version before the
        // current primary to prove neither insertion order nor history wins.
        .indexes_json = "{\"chunks\":{\"type\":\"full_text\",\"sources\":[{\"artifact\":\"document_chunks_v1\"}],\"_index_incarnation\":11},\"full_text_index_v1\":{\"type\":\"full_text\",\"field\":\"old_body\",\"_index_incarnation\":12},\"full_text_index_v2\":{\"type\":\"full_text\",\"field\":\"body\",\"_index_incarnation\":13}}",
        .replication_sources_json = "[]",
        .placement_role = "data",
    };

    const updated = try applySchemaUpdateRecord(
        alloc,
        &table,
        "{\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"properties\":{\"title\":{\"type\":\"string\"}}}}}}",
    );
    defer metadata_table_manager.freeTable(alloc, updated);

    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, updated.indexes_json, .{});
    defer parsed.deinit();
    const next = parsed.value.object.get("full_text_index_v3") orelse return error.TestUnexpectedResult;
    try std.testing.expectEqualStrings("body", next.object.get("field").?.string);
    try std.testing.expect(next.object.get("sources") == null);
    const next_incarnation = coverage_policy_mod.incarnation(next) orelse return error.TestUnexpectedResult;
    try std.testing.expect(next_incarnation != 13);
    try std.testing.expectEqual(@as(u64, 13), coverage_policy_mod.incarnation(parsed.value.object.get("full_text_index_v2").?).?);
}

test "metadata.schema update avoids a generation for semantically identical JSON" {
    const table: metadata_table_manager.TableRecord = .{
        .table_id = 7,
        .name = "docs",
        .schema_json = "{\"version\":2,\"default_type\":\"doc\",\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"additionalProperties\":true,\"required\":[\"title\",\"body\"],\"properties\":{\"title\":{\"type\":\"string\"},\"body\":{\"type\":\"string\"}}}}}}",
        .read_schema_json = "{\"version\":1}",
        .indexes_json = "{\"full_text_index_v1\":{\"type\":\"full_text\"},\"full_text_index_v2\":{\"type\":\"full_text\"}}",
        .replication_sources_json = "[]",
        .placement_role = "data",
    };

    const updated = try applySchemaUpdateRecord(
        std.testing.allocator,
        &table,
        "{\"document_schemas\":{\"doc\":{\"schema\":{\"properties\":{\"body\":{\"type\":\"string\"},\"title\":{\"type\":\"string\"}},\"required\":[\"body\",\"title\"],\"additionalProperties\":true,\"type\":\"object\"}}},\"version\":999,\"default_type\":\"doc\",\"enforce_types\":false}",
    );
    defer metadata_table_manager.freeTable(std.testing.allocator, updated);

    try std.testing.expect(std.mem.indexOf(u8, updated.schema_json, "\"version\":2") != null);
    try std.testing.expectEqualStrings(table.read_schema_json, updated.read_schema_json);
    try std.testing.expectEqualStrings(table.indexes_json, updated.indexes_json);
}

test "metadata.schema update ignores shorthand capability declaration order" {
    const table: metadata_table_manager.TableRecord = .{
        .table_id = 7,
        .name = "docs",
        .schema_json =
        \\{"version":2,"default_type":"doc","document_schemas":{"doc":{"schema":{"type":"object","properties":{
        \\  "title":{"type":"string","x-antfly-types":["text","keyword"]},
        \\  "label":{"type":"string","x-antfly-types":["keyword"]},
        \\  "size":{"type":"number","x-antfly-types":["numeric"]}
        \\}}}}}
        ,
        .read_schema_json = "{\"version\":1}",
        .indexes_json = "{\"full_text_index_v1\":{\"type\":\"full_text\"},\"full_text_index_v2\":{\"type\":\"full_text\"}}",
        .replication_sources_json = "[]",
        .placement_role = "data",
    };

    const updated = try applySchemaUpdateRecord(
        std.testing.allocator,
        &table,
        \\{"version":999,"default_type":"doc","document_schemas":{"doc":{"schema":{"properties":{
        \\  "size":{"x-antfly-types":["numeric"],"type":"number"},
        \\  "label":{"x-antfly-types":["keyword"],"type":"string"},
        \\  "title":{"x-antfly-types":["keyword","text"],"type":"string"}
        \\},"type":"object"}}}}
        ,
    );
    defer metadata_table_manager.freeTable(std.testing.allocator, updated);

    try std.testing.expect(std.mem.indexOf(u8, updated.schema_json, "\"version\":2") != null);
    try std.testing.expectEqualStrings(table.read_schema_json, updated.read_schema_json);
    try std.testing.expectEqualStrings(table.indexes_json, updated.indexes_json);
}

test "metadata.schema update avoids a generation for explicit runtime defaults" {
    const table: metadata_table_manager.TableRecord = .{
        .table_id = 7,
        .name = "docs",
        .schema_json = "{\"version\":2}",
        .read_schema_json = "{\"version\":1}",
        .indexes_json = "{\"full_text_index_v1\":{\"type\":\"full_text\"},\"full_text_index_v2\":{\"type\":\"full_text\"}}",
        .replication_sources_json = "[]",
        .placement_role = "data",
    };

    const updated = try applySchemaUpdateRecord(
        std.testing.allocator,
        &table,
        "{\"version\":999,\"default_type\":\"\",\"enforce_types\":false}",
    );
    defer metadata_table_manager.freeTable(std.testing.allocator, updated);

    try std.testing.expect(std.mem.indexOf(u8, updated.schema_json, "\"version\":2") != null);
    try std.testing.expectEqualStrings(table.read_schema_json, updated.read_schema_json);
    try std.testing.expectEqualStrings(table.indexes_json, updated.indexes_json);
}

test "metadata.schema update versions dynamic rule precedence changes" {
    const table: metadata_table_manager.TableRecord = .{
        .table_id = 7,
        .name = "docs",
        .schema_json =
        \\{"version":2,"document_schemas":{"doc":{"schema":{"type":"object","patternProperties":{
        \\  "^tag_.*":{"type":"string","x-antfly-types":["text"]},
        \\  ".*":{"type":"string","x-antfly-types":["keyword"]}
        \\}}}}}
        ,
        .read_schema_json = "{\"version\":1}",
        .indexes_json = "{\"full_text_index_v1\":{\"type\":\"full_text\"},\"full_text_index_v2\":{\"type\":\"full_text\"}}",
        .replication_sources_json = "[]",
        .placement_role = "data",
    };

    const updated = try applySchemaUpdateRecord(std.testing.allocator, &table,
        \\{"document_schemas":{"doc":{"schema":{"type":"object","patternProperties":{
        \\  ".*":{"type":"string","x-antfly-types":["keyword"]},
        \\  "^tag_.*":{"type":"string","x-antfly-types":["text"]}
        \\}}}}}
    );
    defer metadata_table_manager.freeTable(std.testing.allocator, updated);

    try std.testing.expect(std.mem.indexOf(u8, updated.schema_json, "\"version\":3") != null);
    try std.testing.expect(std.mem.indexOf(u8, updated.indexes_json, "\"full_text_index_v3\"") != null);
}

test "metadata.schema update versions inferred dynamic path changes" {
    const table: metadata_table_manager.TableRecord = .{
        .table_id = 7,
        .name = "docs",
        .schema_json =
        \\{"version":2,"document_schemas":{"doc":{"schema":{"type":"object","properties":{
        \\  "meta":{"type":"object"}
        \\}}}}}
        ,
        .read_schema_json = "{\"version\":1}",
        .indexes_json = "{\"full_text_index_v1\":{\"type\":\"full_text\"},\"full_text_index_v2\":{\"type\":\"full_text\"}}",
        .replication_sources_json = "[]",
        .placement_role = "data",
    };

    const updated = try applySchemaUpdateRecord(std.testing.allocator, &table,
        \\{"document_schemas":{"doc":{"schema":{"type":"object","properties":{
        \\  "meta":{"type":"object","additionalProperties":true,"x-antfly-dynamic-indexing":{"mode":"infer_types"}}
        \\}}}}}
    );
    defer metadata_table_manager.freeTable(std.testing.allocator, updated);

    try std.testing.expect(std.mem.indexOf(u8, updated.schema_json, "\"version\":3") != null);
    try std.testing.expect(std.mem.indexOf(u8, updated.indexes_json, "\"full_text_index_v3\"") != null);
}

test "metadata.schema update versions validation-only changes" {
    const table: metadata_table_manager.TableRecord = .{
        .table_id = 7,
        .name = "docs",
        .schema_json =
        \\{"version":2,"document_schemas":{"doc":{"schema":{"type":"object","properties":{
        \\  "title":{"type":"string","minLength":1}
        \\}}}}}
        ,
        .read_schema_json = "{\"version\":1}",
        .indexes_json = "{\"full_text_index_v1\":{\"type\":\"full_text\"},\"full_text_index_v2\":{\"type\":\"full_text\"}}",
        .replication_sources_json = "[]",
        .placement_role = "data",
    };

    const updated = try applySchemaUpdateRecord(std.testing.allocator, &table,
        \\{"document_schemas":{"doc":{"schema":{"type":"object","properties":{
        \\  "title":{"type":"string","minLength":2}
        \\}}}}}
    );
    defer metadata_table_manager.freeTable(std.testing.allocator, updated);

    try std.testing.expect(std.mem.indexOf(u8, updated.schema_json, "\"version\":3") != null);
    try std.testing.expect(std.mem.indexOf(u8, updated.indexes_json, "\"full_text_index_v3\"") != null);
}

test "metadata.schema update rejects generation overflow" {
    const table: metadata_table_manager.TableRecord = .{
        .table_id = 7,
        .name = "docs",
        .schema_json = "{\"version\":4294967295}",
        .indexes_json = "{\"full_text_index_v4294967295\":{\"type\":\"full_text\"}}",
        .replication_sources_json = "[]",
        .placement_role = "data",
    };

    try std.testing.expectError(
        error.SchemaVersionExhausted,
        applySchemaUpdateRecord(std.testing.allocator, &table, "{\"default_type\":\"doc\"}"),
    );
}

test "metadata.schema update can repair a legacy non-derivable schema" {
    const table: metadata_table_manager.TableRecord = .{
        .table_id = 7,
        .name = "docs",
        .schema_json = "{\"version\":1,\"index_sort\":[{\"field\":\"_id\",\"order\":\"desc\"}]}",
        .indexes_json = "{\"full_text_index_v1\":{\"type\":\"full_text\"}}",
        .replication_sources_json = "[]",
        .placement_role = "data",
    };

    const updated = try applySchemaUpdateRecord(std.testing.allocator, &table, "{}");
    defer metadata_table_manager.freeTable(std.testing.allocator, updated);

    try std.testing.expectEqualStrings("{\"version\":2}", updated.schema_json);
    try std.testing.expect(std.mem.indexOf(u8, updated.indexes_json, "\"full_text_index_v2\"") != null);
}

test "metadata.schema update rejects schemas that cannot derive runtime mappings" {
    const table: metadata_table_manager.TableRecord = .{
        .table_id = 7,
        .name = "docs",
        .schema_json = "{\"version\":0}",
        .indexes_json = "{\"full_text_index_v0\":{\"type\":\"full_text\"}}",
        .replication_sources_json = "[]",
        .placement_role = "data",
    };

    const invalid_index_sort =
        \\{
        \\  "dynamic_templates": [
        \\    {"name":"rank","path_match":"rank","mapping":{"type":"numeric","sortable":false}}
        \\  ],
        \\  "index_sort": [
        \\    {"field":"rank","order":"asc"}
        \\  ]
        \\}
    ;

    const normalized = try parseSchemaUpdateRequest(std.testing.allocator, invalid_index_sort);
    defer std.testing.allocator.free(normalized);
    try std.testing.expectError(
        error.InvalidSchemaUpdateRequest,
        applySchemaUpdateRecord(std.testing.allocator, &table, normalized),
    );

    const invalid_id_order =
        \\{
        \\  "index_sort": [
        \\    {"field":"_id","order":"desc"}
        \\  ]
        \\}
    ;
    const normalized_id_order = try parseSchemaUpdateRequest(std.testing.allocator, invalid_id_order);
    defer std.testing.allocator.free(normalized_id_order);
    try std.testing.expectError(
        error.InvalidSchemaUpdateRequest,
        applySchemaUpdateRecord(std.testing.allocator, &table, normalized_id_order),
    );
}

test "metadata.schema update refreshes algebraic dynamic templates without recreate" {
    const table: metadata_table_manager.TableRecord = .{
        .table_id = 8,
        .name = "docs",
        .schema_json =
        \\{"version":2,"document_schemas":{"doc":{"schema":{"type":"object","properties":{"title":{"type":"text"}}}}},"dynamic_templates":[{"name":"ext","match":"ext_*","mapping":{"type":"keyword"}}]}
        ,
        .indexes_json =
        \\{"full_text_index_v2":{"type":"full_text"},"alg":{"type":"algebraic","schema_version":2,"capability_fingerprint":"stale","group_fields":[],"dynamic_field_rules":[{"name":"ext","match":"ext_*","type":"string"}]}}
        ,
        .replication_sources_json = "[]",
        .placement_role = "data",
    };

    // Template-only change: ext_* now maps to numeric instead of keyword.
    const updated = try applySchemaUpdateRecord(
        std.testing.allocator,
        &table,
        \\{"document_schemas":{"doc":{"schema":{"type":"object","properties":{"title":{"type":"text"}}}}},"dynamic_templates":[{"name":"ext","match":"ext_*","mapping":{"type":"numeric"}}]}
        ,
    );
    defer metadata_table_manager.freeTable(std.testing.allocator, updated);

    // Current schema semantics treat an ordered dynamic-template change as a
    // behavior change, so the schema generation advances without recreating the
    // table.
    try std.testing.expect(std.mem.indexOf(u8, updated.schema_json, "\"version\":3") != null);
    // The durable algebraic config carries the numeric rule from that generation.
    try std.testing.expect(std.mem.indexOf(u8, updated.indexes_json, "\"match\":\"ext_*\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, updated.indexes_json, "\"type\":\"number\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, updated.indexes_json, "\"capability_fingerprint\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, updated.indexes_json, "\"stale\"") == null);
    // The capability changed (fingerprint differs from the stored one), so the
    // durable config records that existing docs need re-projection; query-time
    // resolution of dynamic fields is withheld until rebuild.
    try std.testing.expect(std.mem.indexOf(u8, updated.indexes_json, "\"dynamic_rules_backfill_pending\":true") != null);
    // The previous full-text index remains available while the new schema
    // generation gets its own index.
    try std.testing.expect(std.mem.indexOf(u8, updated.indexes_json, "\"full_text_index_v2\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, updated.indexes_json, "\"full_text_index_v3\"") != null);
}

test "metadata.schema update regenerates algebraic config and preserves user knobs" {
    // The stored algebraic config carries a tuned adaptive policy and a real
    // fingerprint. Re-applying the SAME schema must regenerate the config,
    // preserve the user knob, and (since the capability is unchanged) NOT set the
    // backfill-pending flag.
    const schema =
        \\{"version":2,"document_schemas":{"doc":{"schema":{"type":"object","properties":{"title":{"type":"text"}}}}},"dynamic_templates":[{"name":"ext","match":"ext_*","mapping":{"type":"keyword"}}]}
    ;
    // First compute the canonical config the regenerator produces for this schema
    // so the stored fingerprint matches (simulating an already-current index).
    const canonical = try algebraic_mod.schema_capability.configJsonFromSchemaJsonAlloc(std.testing.allocator, "docs", schema);
    defer std.testing.allocator.free(canonical);
    var canon_parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, canonical, .{});
    defer canon_parsed.deinit();
    const fp = canon_parsed.value.object.get("capability_fingerprint").?.string;

    const stored = try std.fmt.allocPrint(std.testing.allocator, "{{\"alg\":{{\"type\":\"algebraic\",\"capability_fingerprint\":\"{s}\",\"adaptive\":{{\"observe\":false,\"min_observations\":9}},\"max_cardinality_cache_bytes\":12345,\"dynamic_field_rules\":[{{\"name\":\"ext\",\"match\":\"ext_*\",\"type\":\"string\"}}]}}}}", .{fp});
    defer std.testing.allocator.free(stored);

    const refreshed = try regenerateAlgebraicIndexesFromSchemaAlloc(std.testing.allocator, "docs", stored, schema);
    defer std.testing.allocator.free(refreshed);

    // User knob preserved through regeneration.
    try std.testing.expect(std.mem.indexOf(u8, refreshed, "\"min_observations\":9") != null);
    try std.testing.expect(std.mem.indexOf(u8, refreshed, "\"max_cardinality_cache_bytes\":12345") != null);
    // Capability unchanged (matching fingerprint) => no backfill flag forced on.
    try std.testing.expect(std.mem.indexOf(u8, refreshed, "\"dynamic_rules_backfill_pending\":true") == null);
}

test "metadata.schema update preserves compatible HLL definitions and rejects removed fields" {
    const schema =
        \\{"version":2,"document_schemas":{"doc":{"schema":{"type":"object","properties":{"customer":{"type":"keyword"}}}}}}
    ;
    const canonical = try algebraic_mod.schema_capability.configJsonFromSchemaJsonAlloc(std.testing.allocator, "docs", schema);
    defer std.testing.allocator.free(canonical);
    var parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, canonical, .{});
    defer parsed.deinit();
    const fp = parsed.value.object.get("capability_fingerprint").?.string;
    const stored = try std.fmt.allocPrint(
        std.testing.allocator,
        "{{\"alg\":{{\"type\":\"algebraic\",\"version\":2,\"table\":\"docs\",\"schema_version\":2,\"capability_fingerprint\":\"{s}\",\"group_fields\":[{{\"name\":\"customer\",\"path\":\"customer\",\"type\":\"string\"}}],\"hll_cardinalities\":[{{\"name\":\"customers\",\"value_field\":\"customer\"}}]}}}}",
        .{fp},
    );
    defer std.testing.allocator.free(stored);

    const refreshed = try regenerateAlgebraicIndexesFromSchemaAlloc(std.testing.allocator, "docs", stored, schema);
    defer std.testing.allocator.free(refreshed);
    try std.testing.expect(std.mem.indexOf(u8, refreshed, "\"hll_cardinalities\":[{\"name\":\"customers\"") != null);

    const removed_schema =
        \\{"version":3,"document_schemas":{"doc":{"schema":{"type":"object","properties":{"region":{"type":"keyword"}}}}}}
    ;
    try std.testing.expectError(
        error.InvalidSchemaUpdateRequest,
        regenerateAlgebraicIndexesFromSchemaAlloc(std.testing.allocator, "docs", stored, removed_schema),
    );
}

test "metadata.algebraic schema regeneration gates legacy dynamic templates without fingerprint" {
    const schema =
        \\{"version":2,"document_schemas":{"doc":{"schema":{"type":"object","properties":{"title":{"type":"text"}}}}},"dynamic_templates":[{"name":"ext","match":"ext_*","mapping":{"type":"keyword"}}]}
    ;
    // Older catalogs may not carry capability_fingerprint. Structural rule
    // comparison must still detect that existing documents lack the new facts.
    const refreshed = try regenerateAlgebraicIndexesFromSchemaAlloc(
        std.testing.allocator,
        "docs",
        "{\"alg\":{\"type\":\"algebraic\",\"version\":1,\"table\":\"docs\"}}",
        schema,
    );
    defer std.testing.allocator.free(refreshed);
    try std.testing.expect(std.mem.indexOf(u8, refreshed, "\"dynamic_rules_backfill_pending\":true") != null);
}

test "metadata.algebraic schema regeneration gates static projection changes" {
    const schema =
        \\{"version":2,"document_schemas":{"doc":{"schema":{"type":"object","properties":{"score":{"type":"numeric"}}}}}}
    ;
    const stored =
        \\{"alg":{"type":"algebraic","version":1,"table":"docs","capability_lifecycle_status":"current","group_fields":[{"name":"score","path":"score","type":"string"}]}}
    ;
    const refreshed = try regenerateAlgebraicIndexesFromSchemaAlloc(std.testing.allocator, "docs", stored, schema);
    defer std.testing.allocator.free(refreshed);
    try std.testing.expect(std.mem.indexOf(u8, refreshed, "\"capability_lifecycle_status\":\"rebuild_required\"") != null);
}

test "metadata.algebraic schema regeneration preserves unresolved lifecycle" {
    const schema =
        \\{"version":2,"document_schemas":{"doc":{"schema":{"type":"object","properties":{"score":{"type":"numeric"}}}}}}
    ;
    const canonical = try algebraic_mod.schema_capability.configJsonFromSchemaJsonAlloc(std.testing.allocator, "docs", schema);
    defer std.testing.allocator.free(canonical);
    var parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, canonical, .{});
    defer parsed.deinit();
    const fingerprint = parsed.value.object.get("capability_fingerprint").?.string;
    const stored = try std.fmt.allocPrint(
        std.testing.allocator,
        "{{\"alg\":{{\"type\":\"algebraic\",\"version\":2,\"table\":\"docs\",\"schema_version\":2,\"capability_fingerprint\":\"{s}\",\"capability_lifecycle_status\":\"rebuild_required\",\"group_fields\":[{{\"name\":\"score\",\"path\":\"score\",\"type\":\"number\"}}],\"measure_fields\":[{{\"name\":\"score\",\"path\":\"score\",\"type\":\"number\"}}]}}}}",
        .{fingerprint},
    );
    defer std.testing.allocator.free(stored);

    const refreshed = try regenerateAlgebraicIndexesFromSchemaAlloc(std.testing.allocator, "docs", stored, schema);
    defer std.testing.allocator.free(refreshed);
    try std.testing.expect(std.mem.indexOf(u8, refreshed, "\"capability_lifecycle_status\":\"rebuild_required\"") != null);
}

test "metadata.query routing selects read schema full text index" {
    const table: metadata_table_manager.TableRecord = .{
        .table_id = 7,
        .name = "docs",
        .schema_json = "{\"version\":3}",
        .read_schema_json = "{\"version\":0}",
        .indexes_json = "{\"full_text_index_v0\":{\"type\":\"full_text\"},\"full_text_index_v3\":{\"type\":\"full_text\"}}",
        .placement_role = "data",
    };
    var req: db_mod.types.SearchRequest = .{
        .query = .{ .match = .{ .field = "body", .text = "hello" } },
    };
    defer if (req.index_name) |index_name| std.testing.allocator.free(index_name);
    defer if (req.primary_text_index_name) |index_name| std.testing.allocator.free(index_name);
    defer {
        std.testing.allocator.free(req.query.match.field);
        std.testing.allocator.free(req.query.match.text);
    }
    req.query.match.field = try std.testing.allocator.dupe(u8, req.query.match.field);
    req.query.match.text = try std.testing.allocator.dupe(u8, req.query.match.text);

    try routeQueryRequestToActiveReadIndex(std.testing.allocator, &table, &req);
    try std.testing.expectEqualStrings("full_text_index_v0", req.index_name.?);
    try std.testing.expectEqualStrings("full_text_index_v0", req.primary_text_index_name.?);

    var reduction: db_mod.types.SearchRequest = .{
        .limit = 0,
        .count_only = true,
        .aggregations_json = "{\"h\":{\"type\":\"date_histogram\",\"field\":\"at\",\"calendar_interval\":\"hour\"}}",
    };
    defer if (reduction.index_name) |name| std.testing.allocator.free(name);
    defer if (reduction.primary_text_index_name) |name| std.testing.allocator.free(name);
    try routeQueryRequestToActiveReadIndex(std.testing.allocator, &table, &reduction);
    try std.testing.expect(reduction.index_name == null and reduction.primary_text_index_name == null);
}

test "metadata.query filtered member counts bind only the published mixed default list" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var table: metadata_table_manager.TableRecord = .{
        .table_id = 7,
        .name = "docs",
        .schema_json = default_schema_json,
        .indexes_json =
        \\{"full_text_index_v0":{"type":"full_text","_index_incarnation":7},
        \\ "other_text":{"type":"full_text"},
        \\ "public_text":{"type":"full_text","sources":[{"artifact":"public_chunks","field":"text"}]},
        \\ "enrichments":[{"kind":"chunk","name":"passages","field":"statement","full_text_index":true},
        \\                {"kind":"chunk","name":"public_chunks","field":"text"}]}
        ,
        .statement_timeline = .{ .lineage = @splat(1), .activation_epoch = 1 },
    };
    var parsed = try @import("antfly_local_sources").api_query.parsePublicQueryRequest(a, null, "docs",
        \\{"filter_query":{"term":{"path":"/text","value":"coast"}},"count":true,"limit":0,"fields":[]}
    );
    defer parsed.deinit(a);
    var filtered = parsed.req;
    try std.testing.expect(timelinePrimaryRows(&table, filtered));
    try routeQueryRequestToActiveReadIndex(a, &table, &filtered);
    try std.testing.expectEqualStrings(default_full_text_index_name, filtered.index_name.?);
    try std.testing.expectEqualStrings(default_full_text_index_name, filtered.primary_text_index_name.?);
    try std.testing.expect(!timelinePrimaryRows(&table, filtered));
    try std.testing.expectEqualStrings(parsed.req.filter_query_json, filtered.filter_query_json);

    var parent = parsed.req;
    parent.return_mode = .parent;
    var page = parsed.req;
    page.count_only = false;
    page.limit = 10;
    var ordered = page;
    ordered.order_by = &.{.{ .field = "_id" }};
    var replay = ordered;
    replay.read_mode = .snapshot;
    for ([_]*db_mod.types.SearchRequest{ &page, &ordered, &replay }) |req| {
        try routeQueryRequestToActiveReadIndex(a, &table, req);
        try std.testing.expectEqualStrings(filtered.index_name.?, req.index_name.?);
        try std.testing.expectEqualStrings(filtered.primary_text_index_name.?, req.primary_text_index_name.?);
        try std.testing.expectEqualStrings(filtered.filter_query_json, req.filter_query_json);
        try std.testing.expect(!timelinePrimaryRows(&table, req.*));
    }
    var plain = db_mod.types.SearchRequest{ .return_mode = .member, .limit = 10, .order_by = ordered.order_by };
    var unfiltered = db_mod.types.SearchRequest{ .return_mode = .member, .limit = 0 };
    for ([_]*db_mod.types.SearchRequest{ &parent, &plain, &unfiltered }) |req| {
        try routeQueryRequestToActiveReadIndex(a, &table, req);
        try std.testing.expect(timelinePrimaryRows(&table, req.*));
    }
    table.full_text_read_index = "public_text";
    var independent = parsed.req;
    try routeQueryRequestToActiveReadIndex(a, &table, &independent);
    try std.testing.expect(timelinePrimaryRows(&table, independent));
    table.full_text_read_index = null;
    table.indexes_json = default_indexes_json;
    var ordinary = parsed.req;
    try routeQueryRequestToActiveReadIndex(a, &table, &ordinary);
    try std.testing.expect(timelinePrimaryRows(&table, ordinary));
}

test "metadata.query routing preserves explicit text and retained reads on an active timeline" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var table: metadata_table_manager.TableRecord = .{
        .table_id = 7,
        .name = "docs",
        .schema_json = default_schema_json,
        .indexes_json = default_indexes_json,
        .statement_timeline = .{ .lineage = @splat(1), .activation_epoch = 1 },
    };
    const page = db_mod.types.SearchRequest{ .order_by = &.{.{ .field = "_id" }} };
    try std.testing.expect(timelinePrimaryRows(&table, page));
    var lookup = page;
    lookup.document_authority_mode = .lookup;
    try std.testing.expect(!timelinePrimaryRows(&table, lookup));
    var cursor = page;
    cursor.search_after = &.{.{ .string = @constCast("a") }};
    try std.testing.expect(!timelinePrimaryRows(&table, cursor));
    var snapshot = page;
    snapshot.remote_snapshot = "retained";
    snapshot.read_mode = .snapshot;
    var text = db_mod.types.SearchRequest{ .query = .{ .match = .{ .field = "body", .text = "hello" } } };
    for ([_]*db_mod.types.SearchRequest{ &snapshot, &text }) |req| {
        try routeQueryRequestToActiveReadIndex(a, &table, req);
        try std.testing.expectEqualStrings(default_full_text_index_name, req.index_name.?);
    }
    table.statement_timeline = null;
    var legacy = page;
    try routeQueryRequestToActiveReadIndex(a, &table, &legacy);
    try std.testing.expectEqualStrings(default_full_text_index_name, legacy.index_name.?);
}

test "metadata.query hybrid background binds exactly one published primary regardless of scorer order" {
    const a = std.testing.allocator;
    const table: metadata_table_manager.TableRecord = .{
        .table_id = 7,
        .name = "docs",
        .schema_json = "{\"version\":0}",
        .indexes_json = "{\"full_text_index_v0\":{\"type\":\"full_text\"},\"other\":{\"type\":\"full_text\"},\"vec\":{\"type\":\"embeddings\",\"dimension\":2}}",
        .placement_role = "data",
    };
    var lists = [_]db_mod.types.NamedFullTextQuery{
        .{ .name = "one", .index_name = "other", .query = .{ .match = .{ .field = "body", .text = "archive" } } },
        .{ .name = "two", .index_name = "other", .query = .{ .match = .{ .field = "body", .text = "other" } } },
    };
    var req: db_mod.types.SearchRequest = .{
        .full_text_queries = &lists,
        .dense_queries = &.{.{ .name = "vec", .index_name = "vec", .query = .{ .vector = &.{ 0, 1 }, .k = 2 } }},
        .aggregations_json = "{\"all\":{\"type\":\"significant_terms\",\"field\":\"body\"}}",
    };
    try std.testing.expectError(error.UnsupportedQueryRequest, routeQueryRequestToActiveReadIndex(a, &table, &req));
    lists[1].index_name = "full_text_index_v0";
    lists[0].index_name = "full_text_index_v0";
    try std.testing.expectError(error.UnsupportedQueryRequest, routeQueryRequestToActiveReadIndex(a, &table, &req));
    lists[0].index_name = "other";
    var ambiguous = table;
    ambiguous.schema_json = "{\"version\":7}";
    try std.testing.expectError(error.UnsupportedQueryRequest, routeQueryRequestToActiveReadIndex(a, &ambiguous, &req));
    req.primary_text_index_name = "other";
    try std.testing.expectError(error.UnsupportedQueryRequest, routeQueryRequestToActiveReadIndex(a, &table, &req));
    req.primary_text_index_name = null;
    try routeQueryRequestToActiveReadIndex(a, &table, &req);
    defer a.free(req.index_name.?);
    defer a.free(req.primary_text_index_name.?);
    try std.testing.expectEqualStrings("full_text_index_v0", req.primary_text_index_name.?);
    try std.testing.expectEqualStrings("full_text_index_v0", req.index_name.?);
    try std.testing.expectEqualStrings("other", req.full_text_queries[0].index_name);
}

test "metadata.query routing validates named full text retrieval and keeps schema filters separate" {
    const table: metadata_table_manager.TableRecord = .{
        .table_id = 7,
        .name = "docs",
        .schema_json = "{\"version\":0}",
        .indexes_json = "{\"full_text_index_v0\":{\"type\":\"full_text\"},\"document_text\":{\"type\":\"full_text\",\"sources\":[{\"artifact\":\"chunks_v1\"}]},\"dense_idx\":{\"type\":\"embeddings\",\"dimension\":3}}",
        .placement_role = "data",
    };
    var queries = [_]db_mod.types.NamedFullTextQuery{.{
        .name = "$full_text_results",
        .index_name = "document_text",
        .query = .{ .match_all = {} },
    }};
    var req: db_mod.types.SearchRequest = .{
        .full_text_queries = &queries,
        .filter_query_json = "{\"term\":{\"path\":\"/tenant\",\"value\":\"acme\"}}",
    };
    defer if (req.index_name) |index_name| std.testing.allocator.free(index_name);
    defer if (req.primary_text_index_name) |index_name| std.testing.allocator.free(index_name);

    try routeQueryRequestToActiveReadIndex(std.testing.allocator, &table, &req);
    try std.testing.expectEqualStrings("full_text_index_v0", req.index_name.?);
    try std.testing.expectEqualStrings("full_text_index_v0", req.primary_text_index_name.?);

    queries[0].index_name = "dense_idx";
    try std.testing.expectError(
        error.InvalidQueryRequest,
        routeQueryRequestToActiveReadIndex(std.testing.allocator, &table, &req),
    );
    queries[0].index_name = "missing_text";
    try std.testing.expectError(
        error.IndexNotFound,
        routeQueryRequestToActiveReadIndex(std.testing.allocator, &table, &req),
    );
}

test "metadata.query routing leaves hierarchy child traversal index free" {
    const table: metadata_table_manager.TableRecord = .{
        .table_id = 7,
        .name = "docs",
        .schema_json = "{\"version\":2}",
        .indexes_json = "{\"full_text_index_v2\":{\"type\":\"full_text\"}}",
        .placement_role = "data",
    };
    var req: db_mod.types.SearchRequest = .{
        .hierarchy_children = .{ .parent_id = "doc:a" },
    };

    try routeQueryRequestToActiveReadIndex(std.testing.allocator, &table, &req);
    try std.testing.expect(req.index_name == null);
    try std.testing.expect(req.primary_text_index_name == null);
}

test "metadata.query routing selects current versioned full text index" {
    const table: metadata_table_manager.TableRecord = .{
        .table_id = 7,
        .name = "docs",
        .schema_json = "{\"version\":2}",
        .indexes_json = "{\"default\":{\"type\":\"full_text\"},\"full_text_index_v2\":{\"type\":\"full_text\"}}",
        .placement_role = "data",
    };
    var req: db_mod.types.SearchRequest = .{
        .full_text = .{ .match = .{ .field = try std.testing.allocator.dupe(u8, "body"), .text = try std.testing.allocator.dupe(u8, "hello") } },
    };
    defer if (req.index_name) |index_name| std.testing.allocator.free(index_name);
    defer if (req.primary_text_index_name) |index_name| std.testing.allocator.free(index_name);
    defer {
        std.testing.allocator.free(req.full_text.?.match.field);
        std.testing.allocator.free(req.full_text.?.match.text);
    }

    try routeQueryRequestToActiveReadIndex(std.testing.allocator, &table, &req);
    try std.testing.expectEqualStrings("full_text_index_v2", req.index_name.?);
    try std.testing.expectEqualStrings("full_text_index_v2", req.primary_text_index_name.?);
}

test "metadata.query routing preserves vector index and records read schema text index for filters" {
    const table: metadata_table_manager.TableRecord = .{
        .table_id = 7,
        .name = "docs",
        .schema_json = "{\"version\":3}",
        .read_schema_json = "{\"version\":0}",
        .indexes_json = "{\"dense_idx\":{\"type\":\"embeddings\",\"dimension\":3},\"full_text_index_v0\":{\"type\":\"full_text\"},\"full_text_index_v3\":{\"type\":\"full_text\"}}",
        .placement_role = "data",
    };
    var req: db_mod.types.SearchRequest = .{
        .index_name = try std.testing.allocator.dupe(u8, "dense_idx"),
        .full_text = .{ .match_all = {} },
        .filter_query_json = try std.testing.allocator.dupe(u8, "{\"term\":{\"status\":\"active\"}}"),
    };
    defer if (req.index_name) |index_name| std.testing.allocator.free(index_name);
    defer if (req.primary_text_index_name) |index_name| std.testing.allocator.free(index_name);
    defer std.testing.allocator.free(req.filter_query_json);

    try routeQueryRequestToActiveReadIndex(std.testing.allocator, &table, &req);
    try std.testing.expectEqualStrings("dense_idx", req.index_name.?);
    try std.testing.expectEqualStrings("full_text_index_v0", req.primary_text_index_name.?);
}

test "metadata.query routing selects read schema text index for vector-only structured filters" {
    const table: metadata_table_manager.TableRecord = .{
        .table_id = 7,
        .name = "docs",
        .schema_json = "{\"version\":3}",
        .read_schema_json = "{\"version\":0}",
        .indexes_json = "{\"dense_idx\":{\"type\":\"embeddings\",\"dimension\":3},\"full_text_index_v0\":{\"type\":\"full_text\"},\"full_text_index_v3\":{\"type\":\"full_text\"}}",
        .placement_role = "data",
    };
    var req: db_mod.types.SearchRequest = .{
        .query = .{ .dense_knn = .{
            .vector = try std.testing.allocator.dupe(f32, &.{ 1, 2, 3 }),
            .k = 10,
        } },
        .index_name = try std.testing.allocator.dupe(u8, "dense_idx"),
        .filter_query_json = try std.testing.allocator.dupe(u8, "{\"term\":{\"status\":\"active\"}}"),
        .exclusion_query_json = try std.testing.allocator.dupe(u8, "{\"term\":{\"archived\":true}}"),
    };
    defer if (req.index_name) |index_name| std.testing.allocator.free(index_name);
    defer if (req.primary_text_index_name) |index_name| std.testing.allocator.free(index_name);
    defer {
        std.testing.allocator.free(req.query.dense_knn.vector);
        std.testing.allocator.free(req.filter_query_json);
        std.testing.allocator.free(req.exclusion_query_json);
    }

    try routeQueryRequestToActiveReadIndex(std.testing.allocator, &table, &req);
    try std.testing.expectEqualStrings("dense_idx", req.index_name.?);
    try std.testing.expectEqualStrings("full_text_index_v0", req.primary_text_index_name.?);
}

test "system catalog stored create preserves tablespace and storage ownership together" {
    const alloc = std.testing.allocator;
    var parsed = try parseCreateTableRequest(alloc, "{\"tablespace_name\":\"serving\",\"num_shards\":1,\"storage\":{\"dense_embeddings\":\"vector_store\"}}");
    defer parsed.deinit(alloc);
    const encoded = try encodeStoredCreateTableRequestAlloc(alloc, parsed);
    defer alloc.free(encoded);
    var decoded = try parseStoredCreateTableRequest(alloc, encoded);
    defer decoded.deinit(alloc);
    try std.testing.expectEqualStrings("serving", decoded.tablespace_name.?);
    try std.testing.expectEqual(@as(?u32, 1), decoded.num_shards);
    try std.testing.expectEqual(@import("antfly_local_sources").common_table_storage.DenseEmbeddings.vector_store, decoded.storage.?.dense_embeddings);
}

test "system catalog definition cache shares immutable content and protects hot entries from scans" {
    const alloc = std.testing.allocator;
    var cache: DefinitionCache = .{};
    defer cache.deinit();
    const table: metadata_table_manager.TableRecord = .{ .table_id = 7, .name = "physical", .schema_json = "{\"version\":1}" };
    const first = try cache.acquire(alloc, &table);
    defer first.release();
    var renamed = table;
    renamed.name = "other";
    renamed.table_id = 8;
    // Index incarnations belong to individual tables, not shared schemas.
    renamed.indexes_json = "{\"other\":{\"type\":\"full_text\"}}";
    const same = try cache.acquire(alloc, &renamed);
    defer same.release();
    try std.testing.expect(first == same);
    for (0..DefinitionCache.max_entries + 1) |i| {
        const schema = try std.fmt.allocPrint(alloc, "{{\"version\":{d}}}", .{i + 2});
        defer alloc.free(schema);
        var changed = table;
        changed.schema_json = schema;
        const next = try cache.acquire(alloc, &changed);
        next.release();
        try std.testing.expect(cache.bytes <= DefinitionCache.max_bytes);
    }
    try std.testing.expectEqual(@as(i64, 1), first.schema.?.version.?);
    const rebuilt = try cache.acquire(alloc, &table);
    defer rebuilt.release();
    try std.testing.expect(rebuilt == first);
    var migrating = table;
    migrating.read_schema_json = "{\"version\":0}";
    const migration = try cache.acquire(alloc, &migrating);
    defer migration.release();
    try std.testing.expect(migration != rebuilt);
    try std.testing.expectEqual(@as(i64, 0), migration.read_schema.?.version.?);
}

test "system catalog schema cache releases partial compilation on allocation failure" {
    const Fixture = struct {
        fn run(alloc: std.mem.Allocator) !void {
            var cache: DefinitionCache = .{};
            defer cache.deinit();
            const table: metadata_table_manager.TableRecord = .{
                .table_id = 7,
                .name = "physical",
                .schema_json = "{\"version\":1,\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"properties\":{\"title\":{\"type\":\"string\"}}}}}}",
            };
            var leases: DefinitionCache.Leases = .{ .cache = &cache, .alloc = alloc };
            defer leases.deinit();
            _ = try leases.get(&table);
            _ = try leases.get(&table);
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Fixture.run, .{});
}

test "system catalog wide schema cache retained budget" {
    const alloc = std.testing.allocator;
    var properties: std.ArrayListUnmanaged(u8) = .empty;
    defer properties.deinit(alloc);
    for (0..200) |i| {
        const field = try std.fmt.allocPrint(alloc, "{s}\"field_{d}\":{{\"type\":\"string\"}}", .{ if (i == 0) "" else ",", i });
        defer alloc.free(field);
        try properties.appendSlice(alloc, field);
    }
    const schema = try std.fmt.allocPrint(alloc, "{{\"document_schemas\":{{\"doc\":{{\"schema\":{{\"type\":\"object\",\"properties\":{{{s}}}}}}}}}}}", .{properties.items});
    defer alloc.free(schema);
    const entry = try DefinitionCache.Entry.create(alloc, @splat(0), &.{ .table_id = 1, .name = "wide", .schema_json = schema });
    defer entry.release();
    // Leave room for at least 100 independently evolved 200-field schemas
    // within the retained budget; parser scratch must not count as cache data.
    if (entry.size() > 512 * 1024) std.debug.print("schema cache retained bytes={d}\n", .{entry.size()});
    try std.testing.expect(entry.size() <= 512 * 1024);
}

test "system catalog cache concurrent cold reads share one compiled definition" {
    const Worker = struct {
        cache: *DefinitionCache,
        start: *std.atomic.Value(bool),
        result: ?*DefinitionCache.Entry = null,
        fn run(self: *@This()) void {
            while (!self.start.load(.acquire)) @import("antfly_platform").time.yieldBriefly();
            self.result = self.cache.acquire(std.testing.allocator, &.{ .table_id = 1, .name = "shared", .schema_json = "{\"version\":1}" }) catch unreachable;
        }
    };
    var cache: DefinitionCache = .{};
    defer cache.deinit();
    var start: std.atomic.Value(bool) = .init(false);
    var workers: [8]Worker = undefined;
    var threads: [8]std.Thread = undefined;
    var started: usize = 0;
    defer {
        start.store(true, .release);
        for (threads[0..started]) |thread| thread.join();
        for (workers[0..started]) |worker| if (worker.result) |entry| entry.release();
    }
    for (&workers, &threads) |*worker, *thread| {
        worker.* = .{ .cache = &cache, .start = &start };
        thread.* = try std.Thread.spawn(.{}, Worker.run, .{worker});
        started += 1;
    }
    start.store(true, .release);
    for (threads) |thread| thread.join();
    started = 0;
    defer for (workers) |worker| worker.result.?.release();
    for (workers) |worker| try std.testing.expect(worker.result.? == workers[0].result.?);
    try std.testing.expectEqual(@as(usize, 0), cache.flights.count());
}

test "system catalog cache admits recurring demand and keeps evicted leases valid" {
    const alloc = std.testing.allocator;
    var cache: DefinitionCache = .{};
    defer cache.deinit();
    var leases: [DefinitionCache.max_entries]?*DefinitionCache.Entry = @splat(null);
    defer for (leases) |lease| if (lease) |entry| entry.release();
    leases[0] = try cache.acquire(alloc, &.{ .table_id = 1, .name = "first", .schema_json = "{\"version\":1}" });
    for (0..DefinitionCache.max_entries - 1) |i| {
        const schema = try std.fmt.allocPrint(alloc, "{{\"version\":{d}}}", .{i + 2});
        defer alloc.free(schema);
        leases[i + 1] = try cache.acquire(alloc, &.{ .table_id = 2, .name = "filler", .schema_json = schema });
    }
    const candidate: metadata_table_manager.TableRecord = .{ .table_id = 3, .name = "hot", .schema_json = "{\"version\":9999}" };
    for (0..4) |_| (try cache.acquire(alloc, &candidate)).release();
    var resident = false;
    for (cache.entries) |slot| if (slot) |entry| {
        if (entry.schema.?.version.? == 9999) resident = true;
    };
    try std.testing.expect(resident);
    // Admission is frequency-per-byte weighted. Verify the actual victim's
    // lease, without requiring that the oldest/smallest schema was evicted.
    var evicted: usize = 0;
    for (leases, 0..) |lease, i| {
        const entry = lease.?;
        const still_resident = for (cache.entries) |slot| {
            if (slot == entry) break true;
        } else false;
        if (!still_resident) evicted += 1;
        try std.testing.expectEqual(@as(i64, @intCast(i + 1)), entry.schema.?.version.?);
    }
    try std.testing.expect(evicted > 0);
    try std.testing.expect(cache.bytes <= DefinitionCache.max_bytes);
}

test "system catalog detail preserves replication runtime through its projection" {
    const snapshot: metadata_api.AdminSnapshot = .{
        .status = .{ .metadata_group_id = 1, .metrics = .{} },
        .tables = @constCast((&[_]metadata_table_manager.TableRecord{.{ .table_id = 7, .name = "docs", .indexes_json = default_indexes_json, .replication_sources_json = "[{\"type\":\"postgres\",\"dsn\":\"postgres://db\",\"postgres_table\":\"users\"}]", .placement_role = "data" }})[0..]),
        .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{.{ .group_id = 7001, .table_id = 7, .start_key = "", .end_key = null }})[0..]),
        .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
        .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
        .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
        .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
        .replication_source_statuses = @constCast((&[_]metadata_table_manager.ReplicationSourceStatusRecord{.{
            .table_id = 7,
            .source_ordinal = 0,
            .source_kind = "postgres",
            .external_table = "users",
            .cutover_mode = "slot_resumed",
            .slot_name = "slot_old",
            .publication_name = "pub_old",
            .phase = "streaming",
            .checkpoint = "lsn:0/10",
            .last_error = "",
        }})[0..]),
        .replication_source_action_hints = @constCast((&[_]metadata_api.ReplicationSourceActionHint{.{
            .table_id = 7,
            .table_name = @constCast("docs"),
            .source_ordinal = 0,
            .action = "reseed_exact_cutover",
            .reason = "existing_slot_non_exact_cutover",
            .reseed_exact_cutover_path = @constCast("/internal/v1/tables/docs/replication-sources/0/reseed-exact-cutover"),
        }})[0..]),
    };

    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const projection = @import("../system_catalog/projection.zig");
    const entries = [_]projection.TableEntry{.{ .name = "docs", .table = snapshot.tables[0] }};
    const listing: projection.TableListing = .{ .revision = 1, .entries = &entries, .ranges = snapshot.ranges, .replication_source_statuses = snapshot.replication_source_statuses };
    const selected = try listing.adminSnapshot(arena.allocator());
    var cache: DefinitionCache = .{};
    defer cache.deinit();
    var leases: DefinitionCache.Leases = .{ .cache = &cache, .alloc = std.testing.allocator };
    defer leases.deinit();
    const encoded = (try encodeSingleTableStatusWithDefinitions(std.testing.allocator, &selected, "docs", "docs", null, &leases)).?;
    defer std.testing.allocator.free(encoded);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"replication_sources\":[{\"type\":\"postgres\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"status\":{\"source_kind\":\"postgres\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"cutover_mode\":\"slot_resumed\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"action_hint\":{\"action\":\"reseed_exact_cutover\"") != null);

    const listed = try encodeTableList(std.testing.allocator, &snapshot, null);
    defer std.testing.allocator.free(listed);
    try std.testing.expect(std.mem.indexOf(u8, listed, "\"action_hint\"") == null);
    try std.testing.expect(std.mem.indexOf(u8, listed, "\"status\":{\"source_kind\":\"postgres\"") == null);
}

test "relational declarations metadata generated update admission precedes catalog publication" {
    const alloc = std.testing.allocator;
    const json =
        \\{"version":1,"storage_mode":"relational","default_type":"row","column_defaults":[{"column":"x","expression":{"op":"literal","type":"integer","value":"2"}}],"generated_columns":[{"column":"y","expression":{"op":"column","column":"x"}},{"column":"z","expression":{"op":"column","column":"y"}}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"x":{"type":"integer"},"y":{"type":"integer"},"z":{"type":"integer"}},"additionalProperties":false}}}}
    ;
    const manager = @import("antfly_local_sources").metadata_local_catalog;
    const tables = @This();
    const table: manager.TableRecord = .{ .table_id = 7, .name = "rows", .schema_json = json, .indexes_json = "{}" };
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, json, .{ .parse_numbers = false });
    defer parsed.deinit();
    const arena = parsed.arena.allocator();
    const declarations = parsed.value.object.getPtr("generated_columns").?.array.items;
    std.mem.swap(std.json.Value, &declarations[0], &declarations[1]);
    const default_value = parsed.value.object.getPtr("column_defaults").?.array.items[0].object.getPtr("expression").?.object.getPtr("value").?;
    default_value.* = .{ .string = "4" };
    const reordered = try std.json.Stringify.valueAlloc(arena, parsed.value, .{});
    const updated = try tables.applySchemaUpdateRecord(alloc, &table, reordered);
    defer manager.freeTable(alloc, updated);
    const y_expression = declarations[1].object.getPtr("expression").?;
    y_expression.* = (try std.json.parseFromSlice(std.json.Value, arena, "{\"op\":\"literal\",\"type\":\"integer\",\"value\":99}", .{})).value;
    const changed = try std.json.Stringify.valueAlloc(arena, parsed.value, .{});
    try std.testing.expectError(error.GeneratedColumnRewriteRequired, tables.applySchemaUpdateRecord(alloc, &table, changed));
    try std.testing.expectEqualStrings(json, table.schema_json);
    _ = parsed.value.object.orderedRemove("generated_columns");
    const removed = try std.json.Stringify.valueAlloc(arena, parsed.value, .{});
    try std.testing.expectError(error.GeneratedColumnRewriteRequired, tables.applySchemaUpdateRecord(alloc, &table, removed));
    const plain: manager.TableRecord = .{ .table_id = 7, .name = "rows", .schema_json = removed, .indexes_json = "{}" };
    try std.testing.expectError(error.GeneratedColumnRewriteRequired, tables.applySchemaUpdateRecord(alloc, &plain, json));
}

test "external lake public aggregate recipes expand through schema derivation" {
    const a = std.testing.allocator;
    const schema =
        \\{"version":1,"default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"amount":{"type":"integer"},"label":{"type":"string"}},"additionalProperties":false}}}}
    ;
    const request =
        \\{"type":"algebraic","derive_from_schema":true,"aggregates":[{"name":"total","op":"sum","measure":"amount"},{"name":"rows","op":"count","group_by":["label"]}]}
    ;
    try validatePublicAlgebraicIndexJson(a, request);
    const expanded = try expandSchemaDerivedAlgebraicIndexAlloc(a, "lake", request, schema);
    defer a.free(expanded);
    var parsed = try std.json.parseFromSlice(std.json.Value, a, expanded, .{});
    defer parsed.deinit();
    try std.testing.expectEqual(@as(usize, 2), parsed.value.object.get("materializations").?.array.items.len);
    try std.testing.expectEqualStrings("amount", parsed.value.object.get("materializations").?.array.items[0].object.get("measure").?.string);
    const invalid = [_][]const u8{
        "{\"type\":\"algebraic\",\"derive_from_schema\":true,\"aggregates\":[{\"name\":\"n\",\"op\":\"sum\"}]}",
        "{\"type\":\"algebraic\",\"derive_from_schema\":true,\"aggregates\":[{\"name\":\"n\",\"op\":\"count\",\"law\":\"custom\"}]}",
        "{\"type\":\"algebraic\",\"derive_from_schema\":true,\"aggregates\":[{\"name\":\"n\",\"op\":\"count\",\"group_by\":[\"label\",\"label\"]}]}",
        "{\"type\":\"algebraic\",\"derive_from_schema\":true,\"aggregates\":[{\"name\":\"n\",\"op\":\"count\"},{\"name\":\"n\",\"op\":\"count\"}]}",
    };
    for (invalid) |body| try std.testing.expectError(error.InvalidCreateTableRequest, validatePublicAlgebraicIndexJson(a, body));
}

test "logical field public capability ownership groups sources and bounds failures" {
    const Fixture = struct {
        fn run(a: std.mem.Allocator) !void {
            const runtime = runtime_schema_mod.TableSchema{
                .exact_fields = &.{
                    .{ .source_field = "title", .field = "title", .mapping = .{ .field_type = .text } },
                    .{ .source_field = "title", .field = "title._keyword", .mapping = .{ .field_type = .keyword, .analyzer = "keyword", .doc_values = true, .sortable = true } },
                    .{ .source_field = "title", .field = "title.suggest", .mapping = .{ .field_type = .search_as_you_type, .analyzer = "search_as_you_type" } },
                },
                .dynamic_templates = &.{.{ .name = "other_strings", .path_match = "other.*", .mapping = .{ .field_type = .keyword } }},
            };
            const native = try runtime_schema_mod.fieldCapabilitiesAlloc(a, runtime);
            defer runtime_schema_mod.freeFieldCapabilities(a, native);
            var capabilities: std.ArrayListUnmanaged(GeneratedFieldCapability) = .empty;
            defer freeGeneratedFieldCapabilitiesFromList(a, &capabilities);
            for (native) |capability| {
                try capabilities.ensureUnusedCapacity(a, 1);
                capabilities.appendAssumeCapacity(try generatedFieldCapabilityAlloc(a, capability));
            }
            try capabilities.ensureUnusedCapacity(a, 1);
            capabilities.appendAssumeCapacity(try generatedFieldCapabilityAlloc(a, runtime_schema_mod.observedDynamicFieldCapability(null, "mystery._keyword", .{ .field_type = .keyword })));
            const public = try generatedFieldCapabilitiesPublicSliceAlloc(a, &capabilities, runtime);
            defer freeGeneratedFieldCapabilities(a, public);
            try std.testing.expectEqual(@as(usize, 5), public.len);
            var sources: usize = 0;
            for (public) |capability| {
                if (std.mem.eql(u8, capability.kind, "source")) {
                    sources += 1;
                    try std.testing.expectEqualStrings("title", capability.field.?);
                    try std.testing.expectEqual(@as(usize, 3), capability.representations.len);
                    try std.testing.expectEqual(@as(usize, 4), capability.value_operations.len);
                    try std.testing.expect(capability.sortable);
                    try std.testing.expectEqualStrings("declared", capability.sort_lifecycle_state);
                } else {
                    try std.testing.expectEqual(@as(usize, 0), capability.value_operations.len);
                    if (std.mem.eql(u8, capability.kind, "computed")) {
                        try std.testing.expectEqualStrings("_score", capability.field.?);
                        try std.testing.expect(capability.sortable and capability.sort_requires_scoring);
                    } else if (std.mem.eql(u8, capability.kind, "unassociated")) {
                        try std.testing.expect(capability.field == null);
                        try std.testing.expectEqualStrings("mystery._keyword", capability.representations[0].field.?);
                    } else if (std.mem.eql(u8, capability.kind, "template")) try std.testing.expect(capability.field == null);
                }
            }
            try std.testing.expectEqual(@as(usize, 1), sources);
            const encoded = try std.json.Stringify.valueAlloc(a, public, .{ .emit_null_optional_fields = false });
            defer a.free(encoded);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "logical_field") == null);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "emitted_name") == null);
            // The same executable resolver rejects two keyword alternatives.
            const ambiguous = runtime_schema_mod.TableSchema{ .exact_fields = &.{ runtime.exact_fields[0], runtime.exact_fields[1], .{ .source_field = "title", .field = "title.raw", .mapping = runtime.exact_fields[1].mapping } } };
            const title_representations = for (public) |entry| {
                if (entry.field != null and std.mem.eql(u8, entry.field.?, "title")) break entry.representations;
            } else unreachable;
            var group = PublicFieldGroup{ .field = "title", .kind = .source, .sortable_candidate = true };
            group.representations.items = @constCast(title_representations);
            group.representations.capacity = title_representations.len;
            try std.testing.expect(!logicalPublicSort(ambiguous, group).supported);
            try std.testing.expect(logicalPublicSort(runtime, group).supported);
        }
    };
    try Fixture.run(std.testing.allocator);
    var failing: std.testing.FailingAllocator = .init(std.testing.allocator, .{ .resize_fail_index = 0 });
    try @import("antfly_platform").allocator.checkAllAllocationFailures(failing.allocator(), Fixture.run, .{});
}

test "resolver curation HTTP enrichment summaries exclude opaque metadata" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const root = try std.json.parseFromSliceLeaky(std.json.Value, a,
        \\{"_curation_proposals":{"enrichments":[{"name":"fake"}]},"_resolver_curation":{"enrichments":[{"name":"fake"}]},"_resolver_namespaces":{"enrichments":[{"name":"fake"}]},"index":{"enrichments":[{"name":"live"}]}}
    , .{});
    var summaries = std.json.Array.init(a);
    try collectArtifactEnrichmentSummaries(a, root, &summaries);
    try std.testing.expectEqual(@as(usize, 1), summaries.items.len);
    try std.testing.expectEqualStrings("live", summaries.items[0].object.get("name").?.string);
}

test "system catalog cached capabilities retain shorthand scalar source names" {
    const a = std.testing.allocator;
    const schema =
        \\{"version":1,"default_type":"doc","document_schemas":{"doc":{"schema":{"type":"object","properties":{"size":{"type":"number","x-antfly-types":["numeric"]},"modified_at":{"type":"string","x-antfly-types":["datetime"]}}}}}}
    ;
    const entry = try DefinitionCache.Entry.create(a, @splat(0), &.{ .table_id = 1, .name = "docs", .schema_json = schema });
    defer entry.release();
    for ([_][]const u8{ "size", "modified_at" }) |name| {
        var found = false;
        for (entry.capabilities.?) |capability| {
            if (capability.field) |field| if (std.mem.eql(u8, name, field)) {
                try std.testing.expect(!capability.sortable);
                found = true;
            };
        }
        try std.testing.expect(found);
    }
}

test "schema patch preserves and clears stored v0.3 TTL" {
    const alloc = std.testing.allocator;
    const old = "{\"ttl_duration_ns\":2000000000,\"ttl_field\":\"expires\"}";
    const merged = try mergeSchemaPatchRequest(alloc, old, "{}");
    defer alloc.free(merged);
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, merged, .{});
    defer parsed.deinit();
    const ttl = parsed.value.object.get("ttl").?.object;
    try std.testing.expectEqualStrings("expires", ttl.get("field").?.string);
    try std.testing.expectEqualStrings("2000000000ns", ttl.get("duration").?.string);
    const cleared = try mergeSchemaPatchRequest(alloc, old, "{\"ttl\":null}");
    defer alloc.free(cleared);
    var result = try std.json.parseFromSlice(std.json.Value, alloc, cleared, .{});
    defer result.deinit();
    try std.testing.expect(!result.value.object.contains("ttl_duration_ns"));
    try std.testing.expect((result.value.object.get("ttl") orelse .null) == .null);
    try std.testing.expectError(error.InvalidSchemaUpdateRequest, mergeSchemaPatchRequest(alloc, old, "{\"ttl_field\":\"other\"}"));
}

test "pinned read schema keeps binding history that lineage normalization would strip" {
    const a = std.testing.allocator;
    const schema =
        \\{"version":3,"x-antfly-column-lineage":{"version":2,"start":0},"x-antfly-index-lifetimes":{"version":2,"births":{"shared_check_name":1}}}
    ;
    const pinned = try pinnedReadSchema(a, schema, 3);
    defer a.free(pinned);
    try std.testing.expect(std.mem.indexOf(u8, pinned, "x-antfly-column-lineage") != null);
    try std.testing.expect(std.mem.indexOf(u8, pinned, "x-antfly-index-lifetimes") != null);
    const stripped = try normalizeSchemaRecord(a, schema, 3, null, .lineage_v1);
    defer a.free(stripped);
    try std.testing.expect(std.mem.indexOf(u8, stripped, "x-antfly-index-lifetimes") == null);
}
