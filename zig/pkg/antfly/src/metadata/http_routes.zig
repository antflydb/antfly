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

/// A definite definition rejection is safe to surface to the caller. Its
/// identity must survive forwarding so it cannot turn into a retryable CAS race.
pub const definition_conflicts = [_]anyerror{
    error.IndexReferencedByAlias,
    error.IndexAliasGraphConflict,
    error.EnrichmentInUse,
    error.PrivacyManagedGraph,
    error.PrivacyUnknownArtifactSource,
};

pub fn isDefinitionConflict(err: anyerror) bool {
    return std.mem.indexOfScalar(anyerror, &definition_conflicts, err) != null;
}

pub const TableMutationKind = enum {
    create_table,
    drop_table,
};

pub const ForwardedTableMutation = struct {
    protocol_version: u16 = Routes.table_mutation_protocol_version,
    kind: TableMutationKind,
    table_name: []const u8,
    expected_table_id: ?u64 = null,
    creation_fence: ?@import("topology_protocol.zig").CreationFence = null,
    definition_json: ?[]const u8 = null,
};

/// Relative budget forwarded by routing clients. Absolute monotonic deadlines
/// are process-local and must never be sent across hosts.
pub const routing_remaining_ms_header = "X-Antfly-Routing-Remaining-Ms";

pub const Routes = struct {
    pub const health = "/metadata/v1/health";
    pub const head = "/metadata/v1/head";
    pub const capabilities = "/metadata/v1/capabilities";
    pub const internal_linearizable_head = "/internal/v1/catalog/linearizable-head";
    pub const internal_store_root_readiness = "/internal/v1/catalog/store-root-readiness";
    pub const internal_store_root_signing_readiness = "/internal/v1/catalog/store-root-signing-readiness";
    pub const internal_schema_reader_readiness = "/internal/v1/catalog/schema-reader-readiness";
    pub const internal_graph_publication_journal_readiness = "/internal/v1/catalog/graph-publication-journal-readiness";
    pub const internal_linearizable_snapshot = "/internal/v1/catalog/linearizable-snapshot";
    pub const internal_provisioning_snapshot = "/internal/v1/catalog/provisioning";
    pub const internal_restore_staging_authority = "/internal/v1/catalog/restore-staging-authority";
    pub const internal_linearizable_routing_snapshot = "/internal/v1/catalog/linearizable-routing-snapshot";
    pub const internal_routing_token = "/internal/v1/catalog/routing-token";
    pub const internal_owner_readiness = "/internal/v1/catalog/owner-readiness";
    pub const internal_transaction_admission = "/internal/v1/catalog/transaction-admission";
    pub const internal_decision_admission = "/internal/v1/catalog/decision-admission";
    pub const internal_raft_snapshot_policy = "/internal/v1/catalog/raft-snapshot-policy";
    pub const internal_privacy_policy_binding = "/internal/v1/catalog/privacy-policy-binding";
    pub const internal_table_routing_snapshot = "/internal/v2/catalog/table-routing-snapshot";
    pub const internal_linearizable_table_routing_snapshot = "/internal/v2/catalog/linearizable-table-routing-snapshot";
    pub const internal_routing_change = "/internal/v1/catalog/routing-change";
    pub const internal_routing_authority = "/internal/v2/catalog/routing-authority";
    pub const internal_await_route = "/internal/v2/catalog/await-route";
    pub const runtime_topology = "/metadata/v1/runtime-topology";
    pub const status = "/metadata/v1/status";
    pub const admin_snapshot = "/metadata/v1/admin/snapshot";
    pub const routing_snapshot = "/metadata/v1/catalog/routing-snapshot";
    pub const internal_catalog_publication_check = "/internal/v1/catalog/publication-check";
    pub const internal_catalog_table_publication_check = "/internal/v1/catalog/table-publication-check";
    pub const internal_catalog_group_retirement_check = "/internal/v1/catalog/group-retirement-check";
    pub const active_transitions = "/metadata/v1/transitions/active";
    pub const table_ranges_prefix = "/metadata/v1/tables/";
    pub const table_ranges_suffix = "/ranges";
    pub const group_placement_prefix = "/metadata/v1/groups/";
    pub const group_placement_suffix = "/placement";
    pub const internal_reallocate = "/internal/v1/reallocate";
    pub const reallocation_upgrade_required = "metadata voter upgrade required";
    pub const internal_nodes = "/internal/v1/nodes";
    pub const internal_nodes_prefix = "/internal/v1/nodes/";
    pub const internal_node_shutdown_suffix = "/shutdown";
    pub const internal_node_status_suffix = "/status";
    pub const internal_schema_progress_batch = "/internal/v1/schema-progress/batch";
    pub const internal_schema_progress = "/internal/v1/schema-progress";
    pub const internal_schema_validation = "/internal/v1/schema-validation";
    pub const internal_table_retirement = "/internal/v1/table-retirement";
    pub const internal_query_population_job = "/internal/v1/query-population-job";
    pub const internal_scope_retirement = "/internal/v1/scope-retirement";
    pub const internal_restore_progress = "/internal/v1/restore-progress";
    pub const internal_restore_progress_sync = "/internal/v1/restore-progress/sync";
    pub const internal_restore_progress_remove = "/internal/v1/restore-progress/remove";
    pub const internal_extensions_prefix = "/internal/v1/extensions/";
    pub const internal_extension_restore = "/internal/v1/extensions/restore";
    pub const internal_extension_update_suffix = "/update";
    pub const internal_extension_drop_suffix = "/drop";
    pub const internal_extension_enable_suffix = "/enable";
    pub const internal_extension_disable_suffix = "/disable";
    pub const internal_extension_config_suffix = "/config";
    pub const table_mutation_protocol_version: u16 = 3;
    pub const bound_drop_protocol_version: u16 = 4;
    pub const table_mutation_error_binding_changed = "table-generation-changed-v1";
    pub const catalog_mutation_stamp_header = "X-Antfly-Catalog-Mutation-Stamp";
    pub const raft_mutation_remaining_ms_header = "X-Antfly-Raft-Mutation-Remaining-Ms";
    pub const raft_mutation_forwards_remaining_header = "X-Antfly-Raft-Mutation-Forwards-Remaining";
    pub const raft_mutation_campaign_allowed_header = "X-Antfly-Raft-Mutation-Campaign-Allowed";
    pub const raft_mutation_outcome_header = "X-Antfly-Raft-Mutation-Outcome";
    pub const checkpoint_replacement = "/db/v1/raft/checkpoint-policy/replacement";
    pub const checkpoint_owner = checkpoint_replacement ++ "/owner";
    pub const checkpoint_owner_max_bytes = 4 * 1024 * 1024;

    /// Preserve the exact JSON for the owner's typed decoder, without
    /// allocating an intermediate tree for byte arrays and signed data.
    pub fn checkpointOwnerObject(a: std.mem.Allocator, body: []const u8) bool {
        if (body.len > checkpoint_owner_max_bytes) return false;
        const raw = std.mem.trimStart(u8, body, " \t\r\n");
        if (raw.len == 0 or raw[0] != '{') return false;
        return std.json.validate(a, raw) catch false;
    }

    pub const raft_mutation_outcome_not_proposed = "not-proposed-v1";
    pub const raft_mutation_outcome_not_applied = "not-applied-v1";
    pub const raft_mutation_outcome_unknown = "unknown-v1";
    pub const raft_mutation_outcome_committed = "committed-v1";
    pub const raft_mutation_outcome_committed_visibility_pending = "committed-visibility-pending-v1";
    pub const raft_mutation_outcome_committed_superseded = "committed-superseded-v1";
    pub const raft_mutation_outcome_committed_repair_required = "committed-repair-required-v1";
    pub const table_mutation_error_header = "X-Antfly-Table-Mutation-Error";
    pub const table_creation_receipt_header = "X-Antfly-Table-Creation-Receipt";
    pub const table_mutation_error_constraint_retirement = "constraint-retirement-required-v1";
    pub const table_mutation_error_extension_owned = "extension-owned-v1";
    pub const table_mutation_error_artifact_dependency = "artifact-dependency-v1";
    pub const table_mutation_error_fk_publication = "fk-generation-publication-required-v1";
    pub const table_restore_error_already_exists = "restore-already-exists-v1";
    pub const table_restore_error_transition_active = "restore-transition-active-v1";
    pub const extension_lifecycle_error_header = "X-Antfly-Extension-Lifecycle-Error";
    pub const extension_lifecycle_error_conflict = "conflict-v1";
    pub const internal_forwarded_table_mutation = "/internal/v1/raft-mutations/table-topology";
    pub const internal_tables_prefix = "/internal/v1/tables/";
    pub const internal_table_restore_suffix = "/restore";
    pub const internal_table_definition_suffix = "/definition";
    pub const internal_table_definition_stamped_suffix = "/definition:stamped";
    pub const internal_table_schema_suffix = "/schema";
    pub const internal_table_schema_mutation_suffix = "/schema:mutate";
    pub const internal_table_indexes_infix = "/indexes/";
    pub const internal_table_enrichments_infix = "/enrichments/";
    pub const internal_table_replication_sources_infix = "/replication-sources/";
    pub const internal_table_reseed_exact_cutover_suffix = "/reseed-exact-cutover";
    pub const internal_split_suffix = "/split";
    pub const internal_merge_suffix = "/merge";

    pub const InternalTablePath = struct {
        table_name: []const u8,
    };

    pub const InternalTableIndexPath = struct {
        table_name: []const u8,
        index_name: []const u8,
    };

    pub const InternalTableEnrichmentPath = struct {
        table_name: []const u8,
        enrichment_name: []const u8,
    };

    pub const InternalTableReplicationSourcePath = struct {
        table_name: []const u8,
        source_ordinal: u32,
    };

    pub const InternalExtensionPath = struct {
        name: []const u8,
    };

    pub fn matchTableRanges(path: []const u8) ?u64 {
        return matchNumericPath(path, table_ranges_prefix, table_ranges_suffix);
    }

    pub fn matchGroupPlacement(path: []const u8) ?u64 {
        return matchNumericPath(path, group_placement_prefix, group_placement_suffix);
    }

    pub fn matchInternalNodeShutdown(path: []const u8) ?u64 {
        return matchNodeIDPath(path, internal_nodes_prefix, internal_node_shutdown_suffix);
    }

    pub fn matchInternalNodeStatus(path: []const u8) ?u64 {
        return matchNodeIDPath(path, internal_nodes_prefix, internal_node_status_suffix);
    }

    pub fn matchInternalNode(path: []const u8) ?u64 {
        return matchNodeIDPath(path, internal_nodes_prefix, "");
    }

    pub fn matchInternalExtension(path: []const u8) ?InternalExtensionPath {
        return matchInternalExtensionPath(path, "");
    }

    pub fn matchInternalExtensionUpdate(path: []const u8) ?InternalExtensionPath {
        return matchInternalExtensionPath(path, internal_extension_update_suffix);
    }

    pub fn matchInternalExtensionDrop(path: []const u8) ?InternalExtensionPath {
        return matchInternalExtensionPath(path, internal_extension_drop_suffix);
    }

    pub fn matchInternalExtensionEnable(path: []const u8) ?InternalExtensionPath {
        return matchInternalExtensionPath(path, internal_extension_enable_suffix);
    }

    pub fn matchInternalExtensionDisable(path: []const u8) ?InternalExtensionPath {
        return matchInternalExtensionPath(path, internal_extension_disable_suffix);
    }

    pub fn matchInternalExtensionConfig(path: []const u8) ?InternalExtensionPath {
        return matchInternalExtensionPath(path, internal_extension_config_suffix);
    }

    pub fn matchInternalTableSplit(path: []const u8) ?InternalTablePath {
        return matchInternalTablePath(path, internal_split_suffix);
    }

    pub fn matchInternalTableMerge(path: []const u8) ?InternalTablePath {
        return matchInternalTablePath(path, internal_merge_suffix);
    }

    pub fn matchInternalTable(path: []const u8) ?InternalTablePath {
        if (!std.mem.startsWith(u8, path, internal_tables_prefix)) return null;
        const middle = path[internal_tables_prefix.len..];
        if (middle.len == 0 or std.mem.indexOfScalar(u8, middle, '/') != null) return null;
        return .{ .table_name = middle };
    }

    pub fn matchInternalTableSchema(path: []const u8) ?InternalTablePath {
        return matchInternalTablePath(path, internal_table_schema_suffix);
    }

    pub fn matchInternalTableDefinition(path: []const u8) ?InternalTablePath {
        return matchInternalTablePath(path, internal_table_definition_suffix);
    }

    pub fn matchInternalTableRestore(path: []const u8) ?InternalTablePath {
        return matchInternalTablePath(path, internal_table_restore_suffix);
    }

    pub fn matchInternalTableIndex(path: []const u8) ?InternalTableIndexPath {
        if (!std.mem.startsWith(u8, path, internal_tables_prefix)) return null;
        const middle = path[internal_tables_prefix.len..];
        const infix = internal_table_indexes_infix;
        const infix_index = std.mem.indexOf(u8, middle, infix) orelse return null;
        const table_name = middle[0..infix_index];
        const suffix = middle[infix_index..];
        if (table_name.len == 0 or std.mem.indexOfScalar(u8, table_name, '/') != null) return null;
        if (!std.mem.startsWith(u8, suffix, infix)) return null;
        const index_name = suffix[infix.len..];
        if (index_name.len == 0 or std.mem.indexOfScalar(u8, index_name, '/') != null) return null;
        return .{
            .table_name = table_name,
            .index_name = index_name,
        };
    }

    pub fn matchInternalTableEnrichment(path: []const u8) ?InternalTableEnrichmentPath {
        if (!std.mem.startsWith(u8, path, internal_tables_prefix)) return null;
        const middle = path[internal_tables_prefix.len..];
        const infix = internal_table_enrichments_infix;
        const infix_index = std.mem.indexOf(u8, middle, infix) orelse return null;
        const table_name = middle[0..infix_index];
        const suffix = middle[infix_index..];
        if (table_name.len == 0 or std.mem.indexOfScalar(u8, table_name, '/') != null) return null;
        if (!std.mem.startsWith(u8, suffix, infix)) return null;
        const enrichment_name = suffix[infix.len..];
        if (enrichment_name.len == 0 or std.mem.indexOfScalar(u8, enrichment_name, '/') != null) return null;
        return .{
            .table_name = table_name,
            .enrichment_name = enrichment_name,
        };
    }

    pub fn matchInternalTableReplicationSourceReseedExactCutover(path: []const u8) ?InternalTableReplicationSourcePath {
        if (!std.mem.startsWith(u8, path, internal_tables_prefix)) return null;
        if (!std.mem.endsWith(u8, path, internal_table_reseed_exact_cutover_suffix)) return null;
        const middle = path[internal_tables_prefix.len .. path.len - internal_table_reseed_exact_cutover_suffix.len];
        const infix = internal_table_replication_sources_infix;
        const infix_index = std.mem.indexOf(u8, middle, infix) orelse return null;
        const table_name = middle[0..infix_index];
        const ordinal_text = middle[infix_index + infix.len ..];
        if (table_name.len == 0 or std.mem.indexOfScalar(u8, table_name, '/') != null) return null;
        if (ordinal_text.len == 0 or std.mem.indexOfScalar(u8, ordinal_text, '/') != null) return null;
        const source_ordinal = std.fmt.parseInt(u32, ordinal_text, 10) catch return null;
        return .{
            .table_name = table_name,
            .source_ordinal = source_ordinal,
        };
    }

    fn matchNumericPath(path: []const u8, prefix: []const u8, suffix: []const u8) ?u64 {
        if (!std.mem.startsWith(u8, path, prefix)) return null;
        if (!std.mem.endsWith(u8, path, suffix)) return null;
        const middle = path[prefix.len .. path.len - suffix.len];
        if (middle.len == 0) return null;
        return std.fmt.parseInt(u64, middle, 10) catch null;
    }

    fn matchNodeIDPath(path: []const u8, prefix: []const u8, suffix: []const u8) ?u64 {
        const node_id = matchNumericPath(path, prefix, suffix) orelse return null;
        if (node_id == 0) return null;
        return node_id;
    }

    fn matchInternalTablePath(path: []const u8, suffix: []const u8) ?InternalTablePath {
        if (!std.mem.startsWith(u8, path, internal_tables_prefix)) return null;
        if (!std.mem.endsWith(u8, path, suffix)) return null;
        const middle = path[internal_tables_prefix.len .. path.len - suffix.len];
        if (middle.len == 0 or std.mem.indexOfScalar(u8, middle, '/') != null) return null;
        return .{ .table_name = middle };
    }

    fn matchInternalExtensionPath(path: []const u8, suffix: []const u8) ?InternalExtensionPath {
        if (std.mem.eql(u8, path, internal_extension_restore)) return null;
        if (!std.mem.startsWith(u8, path, internal_extensions_prefix)) return null;
        if (!std.mem.endsWith(u8, path, suffix)) return null;
        const middle = path[internal_extensions_prefix.len .. path.len - suffix.len];
        if (middle.len == 0 or std.mem.indexOfScalar(u8, middle, '/') != null) return null;
        return .{ .name = middle };
    }
};

test "metadata routes match dynamic paths" {
    try std.testing.expectEqual(@as(?u64, 42), Routes.matchTableRanges("/metadata/v1/tables/42/ranges"));
    try std.testing.expectEqual(@as(?u64, 9), Routes.matchGroupPlacement("/metadata/v1/groups/9/placement"));
    try std.testing.expectEqual(@as(?u64, 3), Routes.matchInternalNodeShutdown("/internal/v1/nodes/3/shutdown"));
    try std.testing.expectEqual(@as(?u64, null), Routes.matchInternalNodeShutdown("/internal/v1/nodes/0/shutdown"));
    try std.testing.expectEqual(@as(?u64, 3), Routes.matchInternalNodeStatus("/internal/v1/nodes/3/status"));
    try std.testing.expectEqual(@as(?u64, null), Routes.matchInternalNodeStatus("/internal/v1/nodes/0/status"));
    try std.testing.expectEqual(@as(?u64, 3), Routes.matchInternalNode("/internal/v1/nodes/3"));
    try std.testing.expectEqual(@as(?u64, null), Routes.matchInternalNode("/internal/v1/nodes/0"));
    try std.testing.expectEqual(@as(?u64, null), Routes.matchInternalNode("/internal/v1/nodes/3/shutdown"));
    try std.testing.expectEqual(@as(?u64, null), Routes.matchInternalNode("/internal/v1/nodes/3/status"));
    try std.testing.expectEqualStrings("memoryaf", Routes.matchInternalExtension("/internal/v1/extensions/memoryaf").?.name);
    try std.testing.expectEqualStrings("memoryaf", Routes.matchInternalExtensionUpdate("/internal/v1/extensions/memoryaf/update").?.name);
    try std.testing.expectEqualStrings("memoryaf", Routes.matchInternalExtensionDrop("/internal/v1/extensions/memoryaf/drop").?.name);
    try std.testing.expectEqualStrings("memoryaf", Routes.matchInternalExtensionEnable("/internal/v1/extensions/memoryaf/enable").?.name);
    try std.testing.expectEqualStrings("memoryaf", Routes.matchInternalExtensionDisable("/internal/v1/extensions/memoryaf/disable").?.name);
    try std.testing.expectEqualStrings("memoryaf", Routes.matchInternalExtensionConfig("/internal/v1/extensions/memoryaf/config").?.name);
    try std.testing.expect(Routes.matchInternalExtension("/internal/v1/extensions/restore") == null);
    try std.testing.expect(Routes.matchInternalExtension("/internal/v1/extensions/memoryaf/update") == null);
    try std.testing.expectEqualStrings("docs", Routes.matchInternalTable("/internal/v1/tables/docs").?.table_name);
    try std.testing.expectEqualStrings("docs", Routes.matchInternalTableRestore("/internal/v1/tables/docs/restore").?.table_name);
    try std.testing.expectEqualStrings("docs", Routes.matchInternalTableSchema("/internal/v1/tables/docs/schema").?.table_name);
    try std.testing.expectEqualStrings("docs", Routes.matchInternalTableDefinition("/internal/v1/tables/docs/definition").?.table_name);
    const table_index = Routes.matchInternalTableIndex("/internal/v1/tables/docs/indexes/embed_idx").?;
    try std.testing.expectEqualStrings("docs", table_index.table_name);
    try std.testing.expectEqualStrings("embed_idx", table_index.index_name);
    const source = Routes.matchInternalTableReplicationSourceReseedExactCutover("/internal/v1/tables/docs/replication-sources/3/reseed-exact-cutover").?;
    try std.testing.expectEqualStrings("docs", source.table_name);
    try std.testing.expectEqual(@as(u32, 3), source.source_ordinal);
    try std.testing.expectEqualStrings("docs", Routes.matchInternalTableSplit("/internal/v1/tables/docs/split").?.table_name);
    try std.testing.expectEqualStrings("docs", Routes.matchInternalTableMerge("/internal/v1/tables/docs/merge").?.table_name);
    try std.testing.expect(Routes.matchTableRanges("/metadata/v1/tables/nope/ranges") == null);
}
