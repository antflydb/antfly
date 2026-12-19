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

pub const resolved_indexes_header = "X-Antfly-Resolved-Indexes";

pub const sql_max_request_body_bytes: usize = 4 << 20;
pub const internal_lookup_control_max_body_bytes: usize = 16 << 20;

/// Transport admission shared by native and linked-kernel registrars. Resolve
/// before buffering so a SQL request cannot consume the much larger batch cap.
pub fn publicPostBodyLimit(path: []const u8) ?usize {
    if (isInternalSourcePlanPath(path)) return 2 * 1024 * 1024;
    if (isInternalHistoryControlPath(path) or isInternalHistoryPagePath(path) or isInternalHistoryBootstrapPagePath(path) or isInternalHistoryGrantPath(path) or isInternalHistoryResolutionPath(path) or isInternalHistoryPublicationPath(path) or isInternalHistoryArtifactPath(path) or isInternalHistoryOwnerPath(path) or isInternalHistoryDecisionPath(path)) return 4096;
    if (isInternalDocumentReadPath(path)) return @import("antfly_public_limits").max_document_read_body_bytes;
    if (isPrivacyFindingsPath(path)) return @import("antfly_public_limits").max_privacy_findings_body_bytes;
    if (privacyMutationBodyLimit(path)) |limit| return limit;
    if (std.mem.eql(u8, path, "/db/v1/sql") or std.mem.startsWith(u8, path, "/db/v1/sql/prepared")) return sql_max_request_body_bytes;
    if (Routes.matchGroupLookup(path) != null) return internal_lookup_control_max_body_bytes;
    return null;
}

/// Metadata's ordinary listener cap is smaller than document admission. Keep
/// privacy control parity with the public API without widening other routes.
pub fn privacyMutationBodyLimit(raw_path: []const u8) ?usize {
    if (!tablePathWithSuffix(raw_path, "/privacy", true) and !tablePathWithSuffix(raw_path, "/privacy/scans", true)) return null;
    return @import("antfly_public_limits").max_request_body_bytes;
}

test "privacy mutation body budgets are shared by public and internal registrars" {
    const limit = @import("antfly_public_limits").max_request_body_bytes;
    for ([_][]const u8{ "/db/v1/tables/:tableName/privacy/scans", "/internal/v1/tables/:table_name/privacy/scans" }) |path| try std.testing.expectEqual(@as(?usize, limit), publicPostBodyLimit(path));
    for ([_][]const u8{ "/db/v1/tables/docs/privacy", "/internal/v1/tables/table%3A123/privacy" }) |path| try std.testing.expectEqual(@as(?usize, limit), privacyMutationBodyLimit(path));
    for ([_][]const u8{ "/internal/v1/tables/docs/other", "/internal/v1/tables/docs/extra/privacy/scans", "/tables/docs/privacy/findings" }) |path| try std.testing.expect(privacyMutationBodyLimit(path) == null);
}

/// Older shard readers reject unknown manifest response fields.
pub const artifact_reprocess_status_header = "x-antfly-artifact-reprocess-status";

/// Internal keys remain in JSON bodies; only group/table identities enter URLs.
pub const DocumentReadRequest = struct {
    pub const Operation = enum { lookup, manifest, manifests };
    operation: Operation,
    key_base64: []const u8,
    credential_filter_json: ?[]const u8 = null,
    query: []const u8 = "",
    artifact_name: []const u8 = "",

    pub fn requireShape(self: @This()) !void {
        const limits = @import("antfly_public_limits");
        if (self.credential_filter_json) |filter| {
            if (self.operation != .lookup or filter.len == 0 or filter.len > limits.max_request_body_bytes) return error.InvalidArgument;
        }
        if (self.query.len > limits.max_document_read_query_bytes) return error.InvalidArgument;
        switch (self.operation) {
            .lookup => if (self.artifact_name.len != 0) return error.InvalidArgument,
            .manifest => if (self.query.len != 0) return error.InvalidArgument,
            .manifests => if (self.query.len != 0 or self.artifact_name.len != 0) return error.InvalidArgument,
        }
    }

    pub fn encode(a: std.mem.Allocator, op: Operation, key: []const u8, query: []const u8, artifact: []const u8) ![]u8 {
        return encodeWithFilter(a, op, key, query, artifact, "");
    }

    pub fn encodeWithFilter(a: std.mem.Allocator, op: Operation, key: []const u8, query: []const u8, artifact: []const u8, filter: []const u8) ![]u8 {
        const limits = @import("antfly_public_limits");
        if (key.len > limits.max_internal_document_key_bytes) return error.InvalidArgument;
        var request: @This() = .{ .operation = op, .key_base64 = "", .query = query, .artifact_name = artifact, .credential_filter_json = if (filter.len != 0) filter else null };
        try request.requireShape();
        const encoder = std.base64.url_safe_no_pad.Encoder;
        const encoded = try a.alloc(u8, encoder.calcSize(key.len));
        defer a.free(encoded);
        _ = encoder.encode(encoded, key);
        request.key_base64 = encoded;
        const body = try std.json.Stringify.valueAlloc(a, request, .{ .emit_null_optional_fields = false });
        errdefer a.free(body);
        if (body.len > limits.max_document_read_body_bytes) return error.InvalidArgument;
        return body;
    }
    pub fn decodeKey(self: @This(), a: std.mem.Allocator) ![]u8 {
        const maximum = @import("antfly_public_limits").max_internal_document_key_bytes;
        const decoder = std.base64.url_safe_no_pad.Decoder;
        if (self.key_base64.len > std.base64.url_safe_no_pad.Encoder.calcSize(maximum)) return error.InvalidArgument;
        const size = decoder.calcSizeForSlice(self.key_base64) catch return error.InvalidArgument;
        if (size > maximum) return error.InvalidArgument;
        const decoded = try a.alloc(u8, size);
        errdefer a.free(decoded);
        decoder.decode(decoded, self.key_base64) catch return error.InvalidArgument;
        return decoded;
    }
};
pub fn isInternalSourcePlanPath(path: []const u8) bool {
    const prefix = "/internal/v1/groups/";
    if (!std.mem.startsWith(u8, path, prefix)) return false;
    var pieces = std.mem.splitScalar(u8, path[prefix.len..], '/');
    if ((pieces.next() orelse return false).len == 0) return false;
    if (!std.mem.eql(u8, pieces.next() orelse return false, "tables")) return false;
    if ((pieces.next() orelse return false).len == 0) return false;
    if (!std.mem.eql(u8, pieces.next() orelse return false, "source-plan")) return false;
    const leaf = pieces.next() orelse return false;
    return (std.mem.eql(u8, leaf, "control-v1") or std.mem.eql(u8, leaf, "observe-v1") or std.mem.eql(u8, leaf, "chunk-v1")) and pieces.next() == null;
}

pub fn isInternalHistoryControlPath(path: []const u8) bool {
    return isInternalHistoryPath(path, "control-v1");
}
pub fn isInternalHistoryPagePath(path: []const u8) bool {
    return isInternalHistoryPath(path, "page-v1");
}
pub fn isInternalHistoryBootstrapPagePath(path: []const u8) bool {
    return isInternalHistoryPath(path, "bootstrap-page-v1");
}
pub fn isInternalHistoryResolutionPath(path: []const u8) bool {
    return isInternalHistoryPath(path, "resolution-v1");
}
pub fn isInternalHistoryDecisionPath(path: []const u8) bool {
    return isInternalHistoryPath(path, "decision-v1");
}
pub fn isInternalHistoryOwnerPath(path: []const u8) bool {
    return isInternalHistoryPath(path, "owner-v1");
}
pub fn isInternalHistoryArtifactPath(path: []const u8) bool {
    return isInternalHistoryPath(path, "artifact-v1");
}
pub fn isInternalHistoryPublicationPath(path: []const u8) bool {
    return isInternalHistoryPath(path, "publication-v1");
}
pub fn isInternalHistoryGrantPath(path: []const u8) bool {
    return isInternalHistoryPath(path, "grant-v1");
}
fn isInternalHistoryPath(path: []const u8, leaf: []const u8) bool {
    const prefix = "/internal/v1/groups/";
    if (!std.mem.startsWith(u8, path, prefix)) return false;
    var pieces = std.mem.splitScalar(u8, path[prefix.len..], '/');
    if ((pieces.next() orelse return false).len == 0) return false;
    if (!std.mem.eql(u8, pieces.next() orelse return false, "tables")) return false;
    if ((pieces.next() orelse return false).len == 0) return false;
    return std.mem.eql(u8, pieces.next() orelse return false, "history") and
        std.mem.eql(u8, pieces.next() orelse return false, leaf) and pieces.next() == null;
}

pub fn isInternalDocumentReadPath(path: []const u8) bool {
    const prefix = "/internal/v1/groups/";
    if (!std.mem.startsWith(u8, path, prefix)) return false;
    var pieces = std.mem.splitScalar(u8, path[prefix.len..], '/');
    const group = pieces.next() orelse return false;
    if (group.len == 0 or !std.mem.eql(u8, pieces.next() orelse return false, "tables")) return false;
    if ((pieces.next() orelse return false).len == 0) return false;
    return std.mem.eql(u8, pieces.next() orelse return false, "document-read") and pieces.next() == null;
}

pub fn isPrivacyFindingsPath(path: []const u8) bool {
    return tablePathWithSuffix(path, "/privacy/findings", false);
}

// Match both public table address forms without allocation or percent decoding.
// Encoded slashes remain one name component; extra/empty segments never match.
fn tablePathWithSuffix(raw: []const u8, suffix: []const u8, internal: bool) bool {
    const path = if (std.mem.startsWith(u8, raw, "/db/v1/")) raw[6..] else if (internal and std.mem.startsWith(u8, raw, "/internal/v1/")) raw[12..] else raw;
    if (!std.mem.endsWith(u8, path, suffix)) return false;
    var parts = std.mem.splitScalar(u8, path[0 .. path.len - suffix.len], '/');
    if (!std.mem.eql(u8, parts.next() orelse return false, "")) return false;
    const kind = parts.next() orelse return false;
    if (std.mem.eql(u8, kind, "databases")) {
        if ((parts.next() orelse return false).len == 0) return false;
        if (!std.mem.eql(u8, parts.next() orelse return false, "namespaces")) return false;
        if ((parts.next() orelse return false).len == 0) return false;
        if (!std.mem.eql(u8, parts.next() orelse return false, "tables")) return false;
    } else if (!std.mem.eql(u8, kind, "tables")) return false;
    return (parts.next() orelse return false).len != 0 and parts.next() == null;
}

test "scoped privacy body admission preserves mutation and findings budgets" {
    const limits = @import("antfly_public_limits");
    for ([_][]const u8{ "/db/v1/databases/:databaseName/namespaces/:namespaceName/tables/:tableName", "/databases/d%2Fb/namespaces/n%20s/tables/t%2F1" }) |base| {
        var buffer: [256]u8 = undefined;
        try std.testing.expectEqual(@as(?usize, limits.max_request_body_bytes), privacyMutationBodyLimit(try std.fmt.bufPrint(&buffer, "{s}/privacy", .{base})));
        try std.testing.expectEqual(@as(?usize, limits.max_request_body_bytes), publicPostBodyLimit(try std.fmt.bufPrint(&buffer, "{s}/privacy/scans", .{base})));
        try std.testing.expectEqual(@as(?usize, limits.max_privacy_findings_body_bytes), publicPostBodyLimit(try std.fmt.bufPrint(&buffer, "{s}/privacy/findings", .{base})));
        try std.testing.expect(publicPostBodyLimit(try std.fmt.bufPrint(&buffer, "{s}/privacy/preview", .{base})) == null);
    }
    for ([_][]const u8{ "/databases//namespaces/n/tables/t/privacy", "/databases/d/namespaces//tables/t/privacy", "/databases/d/namespaces/n/tables//privacy", "/databases/d/namespaces/n/tables/t/extra/privacy", "/databases/d/tables/t/privacy" }) |path| {
        try std.testing.expect(privacyMutationBodyLimit(path) == null);
    }
}

test "privacy findings body admission covers cursor and filters without enlarging other routes" {
    const limit = @import("antfly_public_limits").max_privacy_findings_body_bytes;
    try std.testing.expectEqual(@as(?usize, limit), publicPostBodyLimit("/db/v1/tables/:tableName/privacy/findings"));
    try std.testing.expect(publicPostBodyLimit("/db/v1/tables/docs/privacy/preview") == null);
    try std.testing.expect(!isPrivacyFindingsPath("/tables/docs/privacy/findings/extra"));
}

pub fn isPublicRestorePath(path: []const u8) bool {
    const relative = if (std.mem.startsWith(u8, path, "/db/v1/")) path["/db/v1".len..] else return false;
    if (std.mem.eql(u8, relative, "/restore") or std.mem.eql(u8, relative, "/restore/jobs")) return true;
    if (std.mem.startsWith(u8, relative, "/restore/jobs/")) {
        const job = relative["/restore/jobs/".len..];
        return job.len != 0 and std.mem.indexOfScalar(u8, job, '/') == null;
    }
    return tablePathWithSuffix(path, Routes.restore_suffix, false);
}

/// SQL rewrite submission and its receipt endpoint run on the restore worker.
pub fn isRestoreWorkerPath(path: []const u8) bool {
    return isPublicRestorePath(path) or std.mem.eql(u8, path, "/db/v1/sql") or std.mem.eql(u8, path, "/db/v1/sql/operations/status");
}

pub fn isPrivacyControlPath(path: []const u8) bool {
    return std.mem.startsWith(u8, path, "/internal/v1/tables/") and privacyMutationBodyLimit(path) != null;
}

pub fn isSecretCatalogPath(path: []const u8) bool {
    if (!std.mem.startsWith(u8, path, "/db/v1/")) return false;
    const relative = path["/db/v1".len..];
    return std.mem.eql(u8, relative, Routes.secrets) or Routes.matchSecretPath(relative) != null;
}

pub fn isAgentCatalogPath(path: []const u8) bool {
    const jobs = "/db/v1/agents/research/jobs";
    return std.mem.eql(u8, path, jobs) or std.mem.startsWith(u8, path, jobs ++ "/") or std.mem.eql(u8, path, Routes.mcp_v1);
}

/// Used by the restore worker's route manifest and request gate.
pub fn isPublicTableSchemaPath(path: []const u8) bool {
    return std.mem.startsWith(u8, path, "/db/v1/") and tablePathWithSuffix(path, "/schema", false);
}

test "restore worker routes table restores through both catalog addresses" {
    try std.testing.expect(isRestoreWorkerPath("/db/v1/tables/:tableName/restore"));
    try std.testing.expect(isRestoreWorkerPath("/db/v1/databases/:databaseName/namespaces/:namespaceName/tables/:tableName/restore"));
    try std.testing.expect(isRestoreWorkerPath("/db/v1/databases/sales/namespaces/public/tables/q%2F1/restore"));
    try std.testing.expect(!isRestoreWorkerPath("/db/v1/databases/sales/namespaces//tables/q/restore"));
    try std.testing.expect(!isRestoreWorkerPath("/db/v1/tables/q/extra/restore"));
    try std.testing.expect(!isRestoreWorkerPath("/internal/v1/tables/q/restore"));
}

test "restore worker schema routing accepts both public table addresses" {
    try std.testing.expect(isPublicTableSchemaPath("/db/v1/tables/:tableName/schema"));
    try std.testing.expect(isPublicTableSchemaPath("/db/v1/databases/d/namespaces/n/tables/t%2F1/schema"));
    try std.testing.expect(!isPublicTableSchemaPath("/db/v1/tables/t/extra/schema"));
    try std.testing.expect(!isPublicTableSchemaPath("/internal/v1/tables/t/schema"));
}

pub const Routes = struct {
    pub const healthz = "/healthz";
    pub const readyz = "/readyz";
    pub const status = "/status";
    pub const cluster = "/cluster";
    pub const connections = "/connections";
    pub const secrets = "/secrets";
    pub const secrets_prefix = "/secrets/";
    pub const auth_v1 = "/auth/v1";
    pub const users = "/auth/v1/users";
    pub const users_me = "/auth/v1/me";
    pub const users_prefix = "/auth/v1/users/";
    pub const auth_subjects = "/auth/v1/subjects";
    pub const auth_subjects_prefix = "/auth/v1/subjects/";
    pub const eval = "/eval";
    pub const global_query = "/query";
    pub const agents_query_builder = "/agents/query-builder";
    pub const agents_retrieval = "/agents/retrieval";
    pub const agents_research = "/agents/research";
    pub const agents_research_jobs = "/agents/research/jobs";
    pub const mcp_v1 = "/mcp/v1";
    pub const memory_mcp_v1 = "/memory/v1/mcp";
    /// Small purpose-oriented memory toolset for agents working inside a task.
    pub const memory_mcp_v1_agent = "/memory/v1/mcp/agent";
    pub const mcp_v1_prefix = "/mcp/v1/";
    pub const mcp_v1_extensions = "/mcp/v1/extensions";
    pub const mcp_v1_extensions_prefix = "/mcp/v1/extensions/";
    pub const mcp_v1_extension_profiles_prefix = "/mcp/v1/extensions/profiles/";
    pub const agents_v1_extensions_prefix = "/agents/v1/extensions/";
    pub const a2a = "/a2a";
    pub const ai_catalog = "/.well-known/ai-catalog.json";
    pub const ard_v1 = "/ard/v1";
    pub const ard_v1_openapi = "/ard/v1/openapi.yaml";
    pub const ard_v1_openapi_prefix = "/ard/v1/openapi/";
    pub const ard_v1_catalog = "/ard/v1/catalog";
    pub const ard_v1_search = "/ard/v1/search";
    pub const ard_v1_explore = "/ard/v1/explore";
    pub const ard_v1_agents = "/ard/v1/agents";
    pub const ard_v1_skills_prefix = "/ard/v1/skills/";
    pub const ard_v1_resources_prefix = "/ard/v1/resources/";
    pub const extensions_v1 = "/extensions/v1";
    pub const extensions_v1_packages = "/extensions/v1/packages";
    pub const extensions_v1_packages_prefix = "/extensions/v1/packages/";
    pub const extensions_v1_installed = "/extensions/v1/installed";
    pub const extensions_v1_installed_prefix = "/extensions/v1/installed/";
    pub const extension_versions_marker = "/versions/";
    pub const extension_update_suffix = "/update";
    pub const extension_drop_suffix = "/drop";
    pub const extension_enable_suffix = "/enable";
    pub const extension_disable_suffix = "/disable";
    pub const extension_objects_suffix = "/objects";
    pub const extension_config_suffix = "/config";
    pub const agent_card = "/.well-known/agent-card.json";
    pub const backup = "/backup";
    pub const restore = "/restore";
    pub const backups = "/backups";
    pub const tables = "/tables";
    pub const tables_prefix = "/tables/";
    pub const privacy_control_pattern = "/internal/v1/tables/:table_name/privacy";
    pub const privacy_scan_control_pattern = privacy_control_pattern ++ "/scans";
    pub const transactions = "/transactions";
    pub const transactions_begin = "/transactions/begin";
    pub const transactions_commit = "/transactions/commit";
    pub const transactions_cleanup = "/transactions/cleanup";
    pub const transactions_prefix = "/transactions/";
    pub const transactions_stage_suffix = "/stage";
    pub const transactions_read_suffix = "/read";
    pub const transactions_write_suffix = "/write";
    pub const transactions_delete_suffix = "/delete";
    pub const transactions_savepoints_suffix = "/savepoints";
    pub const transactions_rollback_suffix = "/rollback";
    pub const transactions_commit_suffix = "/commit";
    pub const transactions_abort_suffix = "/abort";
    pub const internal_groups_prefix = "/internal/v1/groups/";
    pub const internal_tables_prefix = "/internal/v1/tables/";
    pub const internal_capabilities = "/internal/v1/capabilities";
    pub const batch_suffix = "/batch";
    pub const routed_batch_suffix = "/batch-routed-v1";
    pub const identified_batch_suffix = "/batch-identified-v1";
    pub const windowed_batch_suffix = "/batch-windowed-v1";
    pub const windowed_batch_key_suffix = "/batch-window-key-v1";
    pub const graph_request_claim_suffix = "/graph-request-claim-v1";
    pub const source_plan_control_suffix = "/source-plan/control-v1";
    pub const source_plan_observe_suffix = "/source-plan/observe-v1";
    pub const source_scope_control_suffix = "/source-scope/control-v1";
    pub const source_retirement_control_suffix = "/source-retirement/control-v1";
    pub const source_scope_observe_suffix = "/source-scope/observe-v1";
    pub const source_producer_closure_observe_suffix = "/source-producers/observe-v1";
    pub const legacy_inventory_suffix = "/source-producers/legacy-inventory-v1";
    pub const legacy_terminal_suffix = "/source-producers/legacy-terminal-v1";
    pub const source_producer_close_suffix = "/source-producers/close-v1";
    pub const source_checkpoint_observe_suffix = "/source-checkpoint/observe-v1";
    pub const source_plan_chunk_suffix = "/source-plan/chunk-v1";
    pub const history_control_suffix = "/history/control-v1";
    pub const history_page_suffix = "/history/page-v1";
    pub const history_bootstrap_page_suffix = "/history/bootstrap-page-v1";
    pub const history_grant_suffix = "/history/grant-v1";
    pub const history_resolution_suffix = "/history/resolution-v1";
    pub const history_decision_suffix = "/history/decision-v1";
    pub const history_owner_suffix = "/history/owner-v1";
    pub const history_publication_suffix = "/history/publication-v1";
    pub const history_split_cut_suffix = "/history/split-cut-v1";
    pub const history_merge_cut_suffix = "/history/merge-cut-v1";
    pub const history_artifact_suffix = "/history/artifact-v1";
    pub const merge_suffix = "/merge";
    pub const backup_suffix = "/backup";
    pub const backup_shard_suffix = "/backup-shard";
    pub const restore_owner_suffix = "/restore-owner";
    pub const restore_parent_activation_suffix = "/restore-parent-activation";
    pub const fk_generation_parent_suffix = "/fk-generation-parent";
    pub const fk_generation_source_suffix = "/fk-generation-source";
    pub const fk_initial_child_suffix = "/fk-initial-child";
    pub const relational_index_claims_suffix = "/relational-index-claims";
    pub const relational_index_control_suffix = "/relational-index-control";
    pub const schema_validation_prepare_suffix = "/schema-validation-prepare";
    pub const row_policy_install_suffix = "/row-policy-install";
    pub const restore_suffix = "/restore";
    pub const destination_authorization_suffix = "/destination-authorization";
    pub const query_suffix = "/query";
    pub const query_preflight_suffix = "/query-preflight";
    pub const text_stats_suffix = "/text-stats";
    pub const algebraic_partials_suffix = "/algebraic-partials";
    pub const join_partition_suffix = "/join-partition";
    pub const join_rows_suffix = "/join-rows";
    pub const join_unmatched_suffix = "/join-unmatched";
    pub const join_finalize_suffix = "/join-finalize";
    pub const join_job_state_suffix = "/join-job-state";
    pub const graph_expand_suffix = "/graph-expand";
    pub const graph_hydrate_suffix = "/graph-hydrate";
    pub const graph_edges_suffix = "/graph-edges";
    pub const graph_edges_batch_suffix = "/graph-edges-batch";
    pub const resolver_operation_suffix = "/resolver-operation";
    pub const sql_maintenance_suffix = "/sql-maintenance";
    pub const graph_metric_maintenance_suffix = "/graph-metric-maintenance";
    pub const vector_worker_suffix = "/vector-worker";
    pub const txn_begin_suffix = "/txn-begin";
    pub const txn_prepare_suffix = "/txn-prepare";
    pub const txn_resolve_suffix = "/txn-resolve";
    pub const txn_status_suffix = "/txn-status";
    pub const online_merge_io_suffix = "/online-merge-io";
    pub const txn_acknowledge_suffix = "/txn-acknowledge";
    pub const txn_acknowledge_many_suffix = "/txn-acknowledge-many";
    pub const corrupt_embedding_artifact_suffix = "/corrupt-embedding-artifact";
    pub const group_db_median_key_suffix = "/db/median-key";
    pub const group_db_index_activation_suffix = "/db/index-activation";
    pub const shard_ops_observe_split_suffix = "/shard-ops/observe-split";
    pub const shard_ops_observe_merge_suffix = "/shard-ops/observe-merge";
    pub const shard_ops_execute_suffix = "/shard-ops/execute";
    pub const schema_suffix = "/schema";
    pub const indexes_suffix = "/indexes";
    pub const indexes_marker = "/indexes/";
    pub const graph_metrics_marker = "/graph-metrics/";
    pub const documents_suffix = "/documents";
    pub const artifacts_suffix = "/artifacts";
    pub const artifact_repair_suffix = "/repair/issues";
    pub const artifact_repair_run_suffix = "/repair/run";
    pub const repair_jobs_suffix = "/repair/jobs";
    pub const repair_jobs_marker = "/repair/jobs/";
    pub const repair_attempts_marker = "/attempts/";
    pub const repair_cancel_state_suffix = "/cancel-state";
    pub const documents_marker = "/documents/";
    pub const artifacts_marker = "/artifacts/";
    pub const reprocess_suffix = "/reprocess";
    pub const reprocess_jobs_suffix = "/reprocess-jobs";
    pub const reprocess_jobs_marker = "/reprocess-jobs/";
    pub const enrichment_suffix = "/enrichment";
    pub const advance_suffix = "/advance";
    pub const cancel_suffix = "/cancel";
    pub const placement_update_suffix = ":placement";
    pub const child_range_batch_suffix = ":child-range-batch";

    pub const TableLookup = struct {
        table_name: []const u8,
        key: []const u8,
    };

    pub const TableScan = struct {
        table_name: []const u8,
    };

    pub const TableQuery = struct {
        table_name: []const u8,
    };

    pub const TableBatch = struct {
        table_name: []const u8,
    };

    pub const TableMerge = struct {
        table_name: []const u8,
    };

    pub const TablePath = struct {
        table_name: []const u8,
    };

    pub const TableSchema = struct {
        table_name: []const u8,
    };

    pub const TableBackup = struct {
        table_name: []const u8,
    };

    pub const TableRestore = struct {
        table_name: []const u8,
    };

    pub const TableIndexes = struct {
        table_name: []const u8,
    };

    pub const TableArtifacts = struct {
        table_name: []const u8,
    };

    pub const TableArtifactRepair = struct {
        table_name: []const u8,
    };

    pub const TableRepairJob = struct {
        table_name: []const u8,
        job_id: []const u8,
    };

    pub const TableIndex = struct {
        table_name: []const u8,
        index_name: []const u8,
    };

    pub const TableGraphMetricAction = struct {
        table_name: []const u8,
        index_name: []const u8,
        metric_name: []const u8,
        action: []const u8,
    };

    pub const TableArtifact = struct {
        table_name: []const u8,
        artifact_name: []const u8,
    };

    pub const TableDocumentArtifact = struct {
        table_name: []const u8,
        key: []const u8,
        artifact_name: []const u8,
    };

    pub const TableDocumentArtifacts = struct {
        table_name: []const u8,
        key: []const u8,
    };

    pub const SecretPath = struct {
        key: []const u8,
    };

    pub const UserPath = struct {
        user_name: []const u8,
    };

    pub const UserApiKeys = struct {
        user_name: []const u8,
    };

    pub const UserApiKey = struct {
        user_name: []const u8,
        key_id: []const u8,
    };

    pub const UserPassword = struct {
        user_name: []const u8,
    };

    pub const UserPermissions = struct {
        user_name: []const u8,
    };

    pub const UserRoles = struct {
        user_name: []const u8,
    };

    pub const UserRowFilters = struct {
        user_name: []const u8,
    };

    pub const UserRowFilter = struct {
        user_name: []const u8,
        table: []const u8,
    };

    pub const SubjectRowFilters = struct {
        subject: []const u8,
    };

    pub const SubjectRowFilter = struct {
        subject: []const u8,
        table: []const u8,
    };

    pub const ExtensionPackage = struct {
        name: []const u8,
    };

    pub const ExtensionPackageVersion = struct {
        name: []const u8,
        version: []const u8,
    };

    pub const InstalledExtension = struct {
        name: []const u8,
    };

    pub const McpExtension = struct {
        name: []const u8,
    };

    pub const GroupLookup = struct {
        group_id: u64,
        table_name: []const u8,
        key: []const u8,
    };

    pub const GroupScan = struct {
        group_id: u64,
        table_name: []const u8,
    };

    pub const GroupQuery = struct {
        group_id: u64,
        table_name: []const u8,
    };

    pub const GroupQueryPreflight = struct {
        group_id: u64,
        table_name: []const u8,
    };

    pub const GroupTextStats = struct {
        group_id: u64,
        table_name: []const u8,
    };

    pub const GroupAlgebraicPartials = struct {
        group_id: u64,
        table_name: []const u8,
    };

    pub const GroupJoinPartition = struct {
        group_id: u64,
        table_name: []const u8,
    };

    pub const GroupJoinRows = struct {
        group_id: u64,
        table_name: []const u8,
    };

    pub const GroupJoinUnmatched = struct {
        group_id: u64,
        table_name: []const u8,
    };

    pub const GroupJoinFinalize = struct {
        group_id: u64,
        table_name: []const u8,
    };

    pub const GroupJoinJobState = struct {
        group_id: u64,
        table_name: []const u8,
    };

    pub const GroupBatch = struct {
        group_id: u64,
        table_name: []const u8,
    };

    pub const GroupDocumentArtifact = struct {
        group_id: u64,
        table_name: []const u8,
        key: []const u8,
        artifact_name: []const u8,
    };

    pub const GroupTableArtifact = struct {
        group_id: u64,
        table_name: []const u8,
        artifact_name: []const u8,
    };

    pub const GroupTableArtifactRepair = struct {
        group_id: u64,
        table_name: []const u8,
    };

    pub const GroupDocumentArtifacts = struct {
        group_id: u64,
        table_name: []const u8,
        key: []const u8,
    };

    pub const GroupGraphExpand = struct {
        group_id: u64,
        table_name: []const u8,
    };

    pub const GroupGraphHydrate = struct {
        group_id: u64,
        table_name: []const u8,
    };

    pub const GroupGraphEdges = struct {
        group_id: u64,
        table_name: []const u8,
    };

    pub const GroupVectorWorker = struct {
        group_id: u64,
        table_name: []const u8,
    };

    pub const GroupTxnBegin = struct {
        group_id: u64,
        table_name: []const u8,
    };

    pub const GroupTxnPrepare = struct {
        group_id: u64,
        table_name: []const u8,
    };

    pub const GroupTxnResolve = struct {
        group_id: u64,
        table_name: []const u8,
    };

    pub const GroupTxnStatus = struct {
        group_id: u64,
        table_name: []const u8,
    };

    pub const GroupTxnAcknowledge = struct {
        group_id: u64,
        table_name: []const u8,
    };

    pub const GroupShardOp = struct {
        group_id: u64,
    };

    pub const InternalTableCorruptEmbeddingArtifact = struct {
        table_name: []const u8,
    };

    pub const InternalTableRepairCancelState = struct {
        table_name: []const u8,
        job_id: []const u8,
        attempt_id: []const u8,
    };

    pub const TableArtifactReprocessJobs = struct {
        table_name: []const u8,
        artifact_name: []const u8,
    };

    pub const TableArtifactReprocessJob = struct {
        table_name: []const u8,
        artifact_name: []const u8,
        job_id: []const u8,
    };

    pub const TransactionSession = struct {
        txn_id: []const u8,
    };

    pub const TransactionSavepoint = struct {
        txn_id: []const u8,
        savepoint_id: u64,
    };

    pub const InferenceConnectionInvocation = struct {
        connection_id: []const u8,
        operation: []const u8,
    };

    pub fn matchInferenceConnectionInvocation(path: []const u8) ?InferenceConnectionInvocation {
        const prefix = connections ++ "/";
        if (!std.mem.startsWith(u8, path, prefix)) return null;
        const rest = path[prefix.len..];
        const marker = "/inference/";
        const marker_index = std.mem.indexOf(u8, rest, marker) orelse return null;
        const connection_id = rest[0..marker_index];
        const operation = rest[marker_index + marker.len ..];
        if (connection_id.len == 0 or operation.len == 0 or
            std.mem.indexOfScalar(u8, connection_id, '/') != null or
            std.mem.indexOfScalar(u8, operation, '/') != null)
        {
            return null;
        }
        return .{ .connection_id = connection_id, .operation = operation };
    }

    pub fn matchTableLookup(path: []const u8) ?TableLookup {
        if (!std.mem.startsWith(u8, path, tables_prefix)) return null;
        const rest = path[tables_prefix.len..];
        const marker_index = std.mem.indexOf(u8, rest, documents_marker) orelse return null;
        if (marker_index == 0) return null;
        const table_name = rest[0..marker_index];
        const key = rest[marker_index + documents_marker.len ..];
        if (key.len == 0 or std.mem.indexOfScalar(u8, key, '/') != null) return null;
        return .{
            .table_name = table_name,
            .key = key,
        };
    }

    pub fn matchTableScan(path: []const u8) ?TableScan {
        if (!std.mem.startsWith(u8, path, tables_prefix)) return null;
        if (!std.mem.endsWith(u8, path, documents_suffix)) return null;
        const table_name = path[tables_prefix.len .. path.len - documents_suffix.len];
        if (table_name.len == 0 or std.mem.indexOfScalar(u8, table_name, '/') != null) return null;
        return .{ .table_name = table_name };
    }

    pub fn matchRelationalRowsQuery(path: []const u8) ?TableScan {
        return matchRelationalRowsPath(path, "/rows/query");
    }

    pub fn matchRelationalRowsMutation(path: []const u8) ?TableScan {
        return matchRelationalRowsPath(path, "/rows/mutate");
    }

    pub fn matchRelationalConstraintStatus(path: []const u8) ?TableScan {
        return matchRelationalRowsPath(path, "/constraints/status");
    }

    pub fn matchRelationalConstraintRecovery(path: []const u8) ?TableScan {
        return matchRelationalRowsPath(path, "/constraints/repair") orelse matchRelationalRowsPath(path, "/constraints/retry") orelse matchRelationalRowsPath(path, "/constraints/retire");
    }

    fn matchRelationalRowsPath(path: []const u8, suffix: []const u8) ?TableScan {
        if (!std.mem.startsWith(u8, path, tables_prefix) or !std.mem.endsWith(u8, path, suffix)) return null;
        const name = path[tables_prefix.len .. path.len - suffix.len];
        if (name.len == 0 or std.mem.indexOfScalar(u8, name, '/') != null) return null;
        return .{ .table_name = name };
    }

    pub fn matchTableQuery(path: []const u8) ?TableQuery {
        if (!std.mem.startsWith(u8, path, tables_prefix)) return null;
        if (!std.mem.endsWith(u8, path, query_suffix)) return null;
        const table_name = path[tables_prefix.len .. path.len - query_suffix.len];
        if (table_name.len == 0 or std.mem.indexOfScalar(u8, table_name, '/') != null) return null;
        return .{ .table_name = table_name };
    }

    pub fn matchTableBatch(path: []const u8) ?TableBatch {
        if (!std.mem.startsWith(u8, path, tables_prefix)) return null;
        if (!std.mem.endsWith(u8, path, batch_suffix)) return null;
        const table_name = path[tables_prefix.len .. path.len - batch_suffix.len];
        if (table_name.len == 0 or std.mem.indexOfScalar(u8, table_name, '/') != null) return null;
        return .{ .table_name = table_name };
    }

    pub fn matchTableMerge(path: []const u8) ?TableMerge {
        if (!std.mem.startsWith(u8, path, tables_prefix)) return null;
        if (!std.mem.endsWith(u8, path, merge_suffix)) return null;
        const table_name = path[tables_prefix.len .. path.len - merge_suffix.len];
        if (table_name.len == 0 or std.mem.indexOfScalar(u8, table_name, '/') != null) return null;
        return .{ .table_name = table_name };
    }

    pub fn matchTablePath(path: []const u8) ?TablePath {
        if (!std.mem.startsWith(u8, path, tables_prefix)) return null;
        const table_name = path[tables_prefix.len..];
        if (table_name.len == 0 or std.mem.indexOfScalar(u8, table_name, '/') != null) return null;
        return .{ .table_name = table_name };
    }

    pub fn matchTableDestinationAuthorization(path: []const u8) ?TablePath {
        if (!std.mem.startsWith(u8, path, tables_prefix)) return null;
        if (!std.mem.endsWith(u8, path, destination_authorization_suffix)) return null;
        const table_name = path[tables_prefix.len .. path.len - destination_authorization_suffix.len];
        if (table_name.len == 0 or std.mem.indexOfScalar(u8, table_name, '/') != null) return null;
        return .{ .table_name = table_name };
    }

    pub fn matchTableSchema(path: []const u8) ?TableSchema {
        if (!std.mem.startsWith(u8, path, tables_prefix)) return null;
        if (!std.mem.endsWith(u8, path, schema_suffix)) return null;
        const table_name = path[tables_prefix.len .. path.len - schema_suffix.len];
        if (table_name.len == 0 or std.mem.indexOfScalar(u8, table_name, '/') != null) return null;
        return .{ .table_name = table_name };
    }

    pub fn matchTableArtifacts(path: []const u8) ?TableArtifacts {
        if (!std.mem.startsWith(u8, path, tables_prefix)) return null;
        if (!std.mem.endsWith(u8, path, artifacts_suffix)) return null;
        const table_name = path[tables_prefix.len .. path.len - artifacts_suffix.len];
        if (table_name.len == 0 or std.mem.indexOfScalar(u8, table_name, '/') != null) return null;
        return .{ .table_name = table_name };
    }

    pub fn matchTableArtifactRepair(path: []const u8) ?TableArtifactRepair {
        return matchTableArtifactRepairWithSuffix(path, artifact_repair_suffix);
    }

    pub fn matchTableStorageMigration(path: []const u8) ?TableArtifactRepair {
        return matchTableArtifactRepairWithSuffix(path, "/storage/migrations");
    }

    pub const TableStorageMigrationJob = struct { table_name: []const u8, job_id: []const u8 };
    pub fn matchTableStorageMigrationJob(path: []const u8) ?TableStorageMigrationJob {
        if (!std.mem.startsWith(u8, path, tables_prefix)) return null;
        const tail = path[tables_prefix.len..];
        const separator = std.mem.indexOfScalar(u8, tail, '/') orelse return null;
        const suffix = "/storage/migrations/";
        if (separator == 0 or !std.mem.startsWith(u8, tail[separator..], suffix)) return null;
        const job_id = tail[separator + suffix.len ..];
        if (job_id.len == 0 or std.mem.indexOfScalar(u8, job_id, '/') != null) return null;
        return .{ .table_name = tail[0..separator], .job_id = job_id };
    }

    pub fn matchTableArtifactRepairRun(path: []const u8) ?TableArtifactRepair {
        return matchTableArtifactRepairWithSuffix(path, artifact_repair_run_suffix);
    }

    pub fn matchTableRepairControlJobs(path: []const u8) ?TableArtifactRepair {
        return matchTableArtifactRepairWithSuffix(path, "/repair/control-jobs");
    }

    pub fn matchTableRepairJobs(path: []const u8) ?TableArtifactRepair {
        return matchTableArtifactRepairWithSuffix(path, repair_jobs_suffix);
    }

    pub fn matchTableRepairJob(path: []const u8) ?TableRepairJob {
        return matchTableRepairJobPath(path, "");
    }

    pub fn matchTableRepairJobAdvance(path: []const u8) ?TableRepairJob {
        return matchTableRepairJobPath(path, advance_suffix);
    }

    pub fn matchTableRepairJobCancel(path: []const u8) ?TableRepairJob {
        return matchTableRepairJobPath(path, cancel_suffix);
    }

    fn matchTableArtifactRepairWithSuffix(path: []const u8, suffix: []const u8) ?TableArtifactRepair {
        if (!std.mem.startsWith(u8, path, tables_prefix)) return null;
        if (!std.mem.endsWith(u8, path, suffix)) return null;
        const table_name = path[tables_prefix.len .. path.len - suffix.len];
        if (table_name.len == 0 or std.mem.indexOfScalar(u8, table_name, '/') != null) return null;
        return .{ .table_name = table_name };
    }

    fn matchTableRepairJobPath(path: []const u8, suffix: []const u8) ?TableRepairJob {
        if (!std.mem.startsWith(u8, path, tables_prefix)) return null;
        const rest = path[tables_prefix.len..];
        const marker_index = std.mem.indexOf(u8, rest, repair_jobs_marker) orelse return null;
        if (marker_index == 0) return null;
        const table_name = rest[0..marker_index];
        var job_id = rest[marker_index + repair_jobs_marker.len ..];
        if (suffix.len > 0) {
            const expected_suffix = if (std.mem.eql(u8, suffix, advance_suffix)) "/advance" else "/cancel";
            if (job_id.len <= expected_suffix.len) return null;
            if (!std.mem.endsWith(u8, job_id, expected_suffix)) return null;
            job_id = job_id[0 .. job_id.len - expected_suffix.len];
        } else if (std.mem.indexOfScalar(u8, job_id, '/') != null) return null;
        if (table_name.len == 0 or std.mem.indexOfScalar(u8, table_name, '/') != null) return null;
        if (job_id.len == 0 or std.mem.indexOfScalar(u8, job_id, '/') != null) return null;
        return .{ .table_name = table_name, .job_id = job_id };
    }

    pub fn matchTableBackup(path: []const u8) ?TableBackup {
        if (!std.mem.startsWith(u8, path, tables_prefix)) return null;
        if (!std.mem.endsWith(u8, path, backup_suffix)) return null;
        const table_name = path[tables_prefix.len .. path.len - backup_suffix.len];
        if (table_name.len == 0 or std.mem.indexOfScalar(u8, table_name, '/') != null) return null;
        return .{ .table_name = table_name };
    }

    pub fn matchTableRestore(path: []const u8) ?TableRestore {
        if (!std.mem.startsWith(u8, path, tables_prefix)) return null;
        if (!std.mem.endsWith(u8, path, restore_suffix)) return null;
        const table_name = path[tables_prefix.len .. path.len - restore_suffix.len];
        if (table_name.len == 0 or std.mem.indexOfScalar(u8, table_name, '/') != null) return null;
        return .{ .table_name = table_name };
    }

    pub fn matchTableIndexes(path: []const u8) ?TableIndexes {
        if (!std.mem.startsWith(u8, path, tables_prefix)) return null;
        if (!std.mem.endsWith(u8, path, indexes_suffix)) return null;
        const table_name = path[tables_prefix.len .. path.len - indexes_suffix.len];
        if (table_name.len == 0 or std.mem.indexOfScalar(u8, table_name, '/') != null) return null;
        return .{ .table_name = table_name };
    }

    pub fn matchTableIndex(path: []const u8) ?TableIndex {
        if (!std.mem.startsWith(u8, path, tables_prefix)) return null;
        const rest = path[tables_prefix.len..];
        const marker_index = std.mem.indexOf(u8, rest, indexes_marker) orelse return null;
        if (marker_index == 0) return null;
        const table_name = rest[0..marker_index];
        const index_name = rest[marker_index + indexes_marker.len ..];
        if (index_name.len == 0 or std.mem.indexOfScalar(u8, index_name, '/') != null) return null;
        return .{
            .table_name = table_name,
            .index_name = index_name,
        };
    }

    pub fn matchTableIndexMaintenance(path: []const u8) ?TableIndex {
        const suffix: []const u8 = if (std.mem.endsWith(u8, path, "/retry")) "/retry" else if (std.mem.endsWith(u8, path, "/repair")) "/repair" else return null;
        const index = matchTableIndex(path[0 .. path.len - suffix.len]) orelse return null;
        if (std.mem.indexOfScalar(u8, index.table_name, '/') != null) return null;
        return index;
    }

    pub fn matchTableGraphMetricAction(path: []const u8) ?TableGraphMetricAction {
        if (!std.mem.startsWith(u8, path, tables_prefix)) return null;
        const rest = path[tables_prefix.len..];
        const indexes_index = std.mem.indexOf(u8, rest, indexes_marker) orelse return null;
        if (indexes_index == 0) return null;
        const table_name = rest[0..indexes_index];
        if (std.mem.indexOfScalar(u8, table_name, '/') != null) return null;

        const index_and_action = rest[indexes_index + indexes_marker.len ..];
        const graph_metrics_index = std.mem.indexOf(u8, index_and_action, graph_metrics_marker) orelse return null;
        if (graph_metrics_index == 0) return null;
        const index_name = index_and_action[0..graph_metrics_index];
        if (std.mem.indexOfScalar(u8, index_name, '/') != null) return null;

        const metric_and_action = index_and_action[graph_metrics_index + graph_metrics_marker.len ..];
        if (std.mem.indexOfScalar(u8, metric_and_action, '/') != null) return null;
        const action_separator = std.mem.lastIndexOfScalar(u8, metric_and_action, ':') orelse return null;
        if (action_separator == 0 or action_separator + 1 == metric_and_action.len) return null;
        return .{
            .table_name = table_name,
            .index_name = index_name,
            .metric_name = metric_and_action[0..action_separator],
            .action = metric_and_action[action_separator + 1 ..],
        };
    }

    pub fn matchTableDocumentArtifact(path: []const u8) ?TableDocumentArtifact {
        return matchTableDocumentArtifactWithReprocess(path, false);
    }

    pub fn matchTableDocumentArtifactReprocess(path: []const u8) ?TableDocumentArtifact {
        return matchTableDocumentArtifactWithReprocess(path, true);
    }

    pub fn matchTableArtifactReprocess(path: []const u8) ?TableArtifact {
        if (!std.mem.startsWith(u8, path, tables_prefix)) return null;
        if (!std.mem.endsWith(u8, path, reprocess_suffix)) return null;
        const effective_path = path[0 .. path.len - reprocess_suffix.len];
        const rest = effective_path[tables_prefix.len..];
        const artifacts_index = std.mem.indexOf(u8, rest, artifacts_marker) orelse return null;
        if (artifacts_index == 0) return null;
        const table_name = rest[0..artifacts_index];
        const artifact_name = rest[artifacts_index + artifacts_marker.len ..];
        if (artifact_name.len == 0 or std.mem.indexOfScalar(u8, artifact_name, '/') != null) return null;
        if (std.mem.indexOf(u8, rest, documents_marker) != null) return null;
        return .{
            .table_name = table_name,
            .artifact_name = artifact_name,
        };
    }

    pub fn matchTableArtifactEnrichment(path: []const u8) ?TableArtifact {
        if (!std.mem.startsWith(u8, path, tables_prefix)) return null;
        if (!std.mem.endsWith(u8, path, enrichment_suffix)) return null;
        const effective_path = path[0 .. path.len - enrichment_suffix.len];
        const rest = effective_path[tables_prefix.len..];
        const artifacts_index = std.mem.indexOf(u8, rest, artifacts_marker) orelse return null;
        if (artifacts_index == 0) return null;
        const table_name = rest[0..artifacts_index];
        const artifact_name = rest[artifacts_index + artifacts_marker.len ..];
        if (artifact_name.len == 0 or std.mem.indexOfScalar(u8, artifact_name, '/') != null) return null;
        if (std.mem.indexOf(u8, rest, documents_marker) != null) return null;
        return .{
            .table_name = table_name,
            .artifact_name = artifact_name,
        };
    }

    pub fn matchTableArtifactReprocessJobs(path: []const u8) ?TableArtifactReprocessJobs {
        if (!std.mem.startsWith(u8, path, tables_prefix)) return null;
        if (!std.mem.endsWith(u8, path, reprocess_jobs_suffix)) return null;
        const effective_path = path[0 .. path.len - reprocess_jobs_suffix.len];
        const rest = effective_path[tables_prefix.len..];
        const artifacts_index = std.mem.indexOf(u8, rest, artifacts_marker) orelse return null;
        if (artifacts_index == 0) return null;
        const table_name = rest[0..artifacts_index];
        const artifact_name = rest[artifacts_index + artifacts_marker.len ..];
        if (artifact_name.len == 0 or std.mem.indexOfScalar(u8, artifact_name, '/') != null) return null;
        if (std.mem.indexOf(u8, rest, documents_marker) != null) return null;
        return .{
            .table_name = table_name,
            .artifact_name = artifact_name,
        };
    }

    pub fn matchTableArtifactReprocessJob(path: []const u8) ?TableArtifactReprocessJob {
        return matchTableArtifactReprocessJobWithSuffix(path, "");
    }

    pub fn matchTableArtifactReprocessJobAdvance(path: []const u8) ?TableArtifactReprocessJob {
        return matchTableArtifactReprocessJobWithSuffix(path, advance_suffix);
    }

    pub fn matchTableArtifactReprocessJobCancel(path: []const u8) ?TableArtifactReprocessJob {
        return matchTableArtifactReprocessJobWithSuffix(path, cancel_suffix);
    }

    fn matchTableArtifactReprocessJobWithSuffix(path: []const u8, suffix: []const u8) ?TableArtifactReprocessJob {
        if (!std.mem.startsWith(u8, path, tables_prefix)) return null;
        if (suffix.len > 0 and !std.mem.endsWith(u8, path, suffix)) return null;
        const effective_path = if (suffix.len > 0) path[0 .. path.len - suffix.len] else path;
        const rest = effective_path[tables_prefix.len..];
        const artifacts_index = std.mem.indexOf(u8, rest, artifacts_marker) orelse return null;
        if (artifacts_index == 0) return null;
        const table_name = rest[0..artifacts_index];
        const artifact_rest = rest[artifacts_index + artifacts_marker.len ..];
        const jobs_index = std.mem.indexOf(u8, artifact_rest, reprocess_jobs_marker) orelse return null;
        const artifact_name = artifact_rest[0..jobs_index];
        const job_id = artifact_rest[jobs_index + reprocess_jobs_marker.len ..];
        if (artifact_name.len == 0 or job_id.len == 0) return null;
        if (std.mem.indexOfScalar(u8, artifact_name, '/') != null) return null;
        if (std.mem.indexOfScalar(u8, job_id, '/') != null) return null;
        if (suffix.len == 0 and (std.mem.endsWith(u8, job_id, advance_suffix) or std.mem.endsWith(u8, job_id, cancel_suffix))) return null;
        if (std.mem.indexOf(u8, rest, documents_marker) != null) return null;
        return .{
            .table_name = table_name,
            .artifact_name = artifact_name,
            .job_id = job_id,
        };
    }

    pub fn matchTableDocumentArtifacts(path: []const u8) ?TableDocumentArtifacts {
        if (!std.mem.startsWith(u8, path, tables_prefix)) return null;
        if (!std.mem.endsWith(u8, path, artifacts_suffix)) return null;
        const rest = path[tables_prefix.len .. path.len - artifacts_suffix.len];
        const documents_index = std.mem.indexOf(u8, rest, documents_marker) orelse return null;
        if (documents_index == 0) return null;
        const table_name = rest[0..documents_index];
        const key = rest[documents_index + documents_marker.len ..];
        if (key.len == 0) return null;
        return .{
            .table_name = table_name,
            .key = key,
        };
    }

    fn matchTableDocumentArtifactWithReprocess(path: []const u8, reprocess: bool) ?TableDocumentArtifact {
        const effective_path = if (reprocess) blk: {
            if (!std.mem.endsWith(u8, path, reprocess_suffix)) return null;
            break :blk path[0 .. path.len - reprocess_suffix.len];
        } else blk: {
            if (std.mem.endsWith(u8, path, reprocess_suffix)) return null;
            break :blk path;
        };
        if (!std.mem.startsWith(u8, effective_path, tables_prefix)) return null;
        const rest = effective_path[tables_prefix.len..];
        const documents_index = std.mem.indexOf(u8, rest, documents_marker) orelse return null;
        if (documents_index == 0) return null;
        const table_name = rest[0..documents_index];
        const document_rest = rest[documents_index + documents_marker.len ..];
        const artifacts_index = std.mem.indexOf(u8, document_rest, artifacts_marker) orelse return null;
        if (artifacts_index == 0) return null;
        const key = document_rest[0..artifacts_index];
        const artifact_name = document_rest[artifacts_index + artifacts_marker.len ..];
        if (std.mem.endsWith(u8, artifact_name, placement_update_suffix)) return null;
        if (artifact_name.len == 0 or std.mem.indexOfScalar(u8, artifact_name, '/') != null) return null;
        return .{
            .table_name = table_name,
            .key = key,
            .artifact_name = artifact_name,
        };
    }

    pub fn matchSecretPath(path: []const u8) ?SecretPath {
        if (!std.mem.startsWith(u8, path, secrets_prefix)) return null;
        const key = path[secrets_prefix.len..];
        if (key.len == 0 or std.mem.indexOfScalar(u8, key, '/') != null) return null;
        return .{ .key = key };
    }

    pub fn matchUserPath(path: []const u8) ?UserPath {
        if (!std.mem.startsWith(u8, path, users_prefix)) return null;
        const user_name = path[users_prefix.len..];
        if (user_name.len == 0 or std.mem.indexOfScalar(u8, user_name, '/') != null) return null;
        return .{ .user_name = user_name };
    }

    pub fn matchUserApiKeys(path: []const u8) ?UserApiKeys {
        if (!std.mem.startsWith(u8, path, users_prefix)) return null;
        if (!std.mem.endsWith(u8, path, "/api-keys")) return null;
        const user_name = path[users_prefix.len .. path.len - "/api-keys".len];
        if (user_name.len == 0 or std.mem.indexOfScalar(u8, user_name, '/') != null) return null;
        return .{ .user_name = user_name };
    }

    pub fn matchUserApiKey(path: []const u8) ?UserApiKey {
        if (!std.mem.startsWith(u8, path, users_prefix)) return null;
        const rest = path[users_prefix.len..];
        const marker_index = std.mem.indexOf(u8, rest, "/api-keys/") orelse return null;
        if (marker_index == 0) return null;
        const user_name = rest[0..marker_index];
        const key_id = rest[marker_index + "/api-keys/".len ..];
        if (key_id.len == 0 or std.mem.indexOfScalar(u8, key_id, '/') != null) return null;
        return .{
            .user_name = user_name,
            .key_id = key_id,
        };
    }

    pub fn matchUserPassword(path: []const u8) ?UserPassword {
        if (!std.mem.startsWith(u8, path, users_prefix)) return null;
        if (!std.mem.endsWith(u8, path, "/password")) return null;
        const user_name = path[users_prefix.len .. path.len - "/password".len];
        if (user_name.len == 0 or std.mem.indexOfScalar(u8, user_name, '/') != null) return null;
        return .{ .user_name = user_name };
    }

    pub fn matchUserPermissions(path: []const u8) ?UserPermissions {
        if (!std.mem.startsWith(u8, path, users_prefix)) return null;
        if (!std.mem.endsWith(u8, path, "/permissions")) return null;
        const user_name = path[users_prefix.len .. path.len - "/permissions".len];
        if (user_name.len == 0 or std.mem.indexOfScalar(u8, user_name, '/') != null) return null;
        return .{ .user_name = user_name };
    }

    pub fn matchUserRoles(path: []const u8) ?UserRoles {
        if (!std.mem.startsWith(u8, path, users_prefix)) return null;
        if (!std.mem.endsWith(u8, path, "/roles")) return null;
        const user_name = path[users_prefix.len .. path.len - "/roles".len];
        if (user_name.len == 0 or std.mem.indexOfScalar(u8, user_name, '/') != null) return null;
        return .{ .user_name = user_name };
    }

    pub fn matchUserRowFilters(path: []const u8) ?UserRowFilters {
        if (!std.mem.startsWith(u8, path, users_prefix)) return null;
        if (!std.mem.endsWith(u8, path, "/row-filters")) return null;
        const user_name = path[users_prefix.len .. path.len - "/row-filters".len];
        if (user_name.len == 0 or std.mem.indexOfScalar(u8, user_name, '/') != null) return null;
        return .{ .user_name = user_name };
    }

    pub fn matchUserRowFilter(path: []const u8) ?UserRowFilter {
        if (!std.mem.startsWith(u8, path, users_prefix)) return null;
        const rest = path[users_prefix.len..];
        const marker_index = std.mem.indexOf(u8, rest, "/row-filters/") orelse return null;
        if (marker_index == 0) return null;
        const user_name = rest[0..marker_index];
        const table = rest[marker_index + "/row-filters/".len ..];
        if (table.len == 0 or std.mem.indexOfScalar(u8, table, '/') != null) return null;
        return .{
            .user_name = user_name,
            .table = table,
        };
    }

    pub fn matchSubjectRowFilters(path: []const u8) ?SubjectRowFilters {
        if (!std.mem.startsWith(u8, path, auth_subjects_prefix)) return null;
        if (!std.mem.endsWith(u8, path, "/row-filters")) return null;
        const subject = path[auth_subjects_prefix.len .. path.len - "/row-filters".len];
        if (subject.len == 0 or std.mem.indexOfScalar(u8, subject, '/') != null) return null;
        return .{ .subject = subject };
    }

    pub fn matchSubjectRowFilter(path: []const u8) ?SubjectRowFilter {
        if (!std.mem.startsWith(u8, path, auth_subjects_prefix)) return null;
        const rest = path[auth_subjects_prefix.len..];
        const marker_index = std.mem.indexOf(u8, rest, "/row-filters/") orelse return null;
        if (marker_index == 0) return null;
        const subject = rest[0..marker_index];
        const table = rest[marker_index + "/row-filters/".len ..];
        if (table.len == 0 or std.mem.indexOfScalar(u8, table, '/') != null) return null;
        return .{
            .subject = subject,
            .table = table,
        };
    }

    pub fn matchExtensionPackage(path: []const u8) ?ExtensionPackage {
        if (!std.mem.startsWith(u8, path, extensions_v1_packages_prefix)) return null;
        const name = path[extensions_v1_packages_prefix.len..];
        if (name.len == 0 or std.mem.indexOfScalar(u8, name, '/') != null) return null;
        return .{ .name = name };
    }

    pub fn matchExtensionSqlControl(path: []const u8) ?ExtensionPackage {
        const suffix = "/sql-control";
        if (path.len <= extensions_v1_packages_prefix.len + suffix.len or
            !std.mem.startsWith(u8, path, extensions_v1_packages_prefix) or !std.mem.endsWith(u8, path, suffix)) return null;
        const name = path[extensions_v1_packages_prefix.len .. path.len - suffix.len];
        if (name.len == 0 or std.mem.indexOfScalar(u8, name, '/') != null) return null;
        return .{ .name = name };
    }

    pub fn matchExtensionPackageVersion(path: []const u8) ?ExtensionPackageVersion {
        if (!std.mem.startsWith(u8, path, extensions_v1_packages_prefix)) return null;
        const rest = path[extensions_v1_packages_prefix.len..];
        const marker_index = std.mem.indexOf(u8, rest, extension_versions_marker) orelse return null;
        if (marker_index == 0) return null;
        const name = rest[0..marker_index];
        const version = rest[marker_index + extension_versions_marker.len ..];
        if (std.mem.indexOfScalar(u8, name, '/') != null) return null;
        if (version.len == 0 or std.mem.indexOfScalar(u8, version, '/') != null) return null;
        return .{ .name = name, .version = version };
    }

    pub fn matchInstalledExtension(path: []const u8) ?InstalledExtension {
        if (!std.mem.startsWith(u8, path, extensions_v1_installed_prefix)) return null;
        const name = path[extensions_v1_installed_prefix.len..];
        if (name.len == 0 or std.mem.indexOfScalar(u8, name, '/') != null) return null;
        return .{ .name = name };
    }

    pub fn matchInstalledExtensionUpdate(path: []const u8) ?InstalledExtension {
        return matchInstalledExtensionPath(path, extension_update_suffix);
    }

    pub fn matchInstalledExtensionDrop(path: []const u8) ?InstalledExtension {
        return matchInstalledExtensionPath(path, extension_drop_suffix);
    }

    pub fn matchInstalledExtensionEnable(path: []const u8) ?InstalledExtension {
        return matchInstalledExtensionPath(path, extension_enable_suffix);
    }

    pub fn matchInstalledExtensionDisable(path: []const u8) ?InstalledExtension {
        return matchInstalledExtensionPath(path, extension_disable_suffix);
    }

    pub fn matchInstalledExtensionObjects(path: []const u8) ?InstalledExtension {
        return matchInstalledExtensionPath(path, extension_objects_suffix);
    }

    pub fn matchInstalledExtensionConfig(path: []const u8) ?InstalledExtension {
        return matchInstalledExtensionPath(path, extension_config_suffix);
    }

    pub fn matchMcpExtension(path: []const u8) ?McpExtension {
        if (!std.mem.startsWith(u8, path, mcp_v1_extensions_prefix)) return null;
        const name = path[mcp_v1_extensions_prefix.len..];
        if (name.len == 0 or std.mem.indexOfScalar(u8, name, '/') != null) return null;
        return .{ .name = name };
    }

    pub fn matchGroupLookup(path: []const u8) ?GroupLookup {
        const group = parseGroupPrefix(path) orelse return null;
        const rest = group.rest;
        if (!std.mem.startsWith(u8, rest, tables_prefix)) return null;
        const table_rest = rest[tables_prefix.len..];
        const marker_index = std.mem.indexOf(u8, table_rest, documents_marker) orelse return null;
        if (marker_index == 0) return null;
        const table_name = table_rest[0..marker_index];
        const key = table_rest[marker_index + documents_marker.len ..];
        if (key.len == 0 or std.mem.indexOfScalar(u8, key, '/') != null) return null;
        return .{ .group_id = group.group_id, .table_name = table_name, .key = key };
    }

    pub fn matchGroupScan(path: []const u8) ?GroupScan {
        const group = parseGroupPrefix(path) orelse return null;
        const rest = group.rest;
        if (!std.mem.startsWith(u8, rest, tables_prefix)) return null;
        if (!std.mem.endsWith(u8, rest, documents_suffix)) return null;
        const table_name = rest[tables_prefix.len .. rest.len - documents_suffix.len];
        if (table_name.len == 0 or std.mem.indexOfScalar(u8, table_name, '/') != null) return null;
        return .{ .group_id = group.group_id, .table_name = table_name };
    }

    pub fn matchGroupQuery(path: []const u8) ?GroupQuery {
        const group = parseGroupPrefix(path) orelse return null;
        const rest = group.rest;
        if (!std.mem.startsWith(u8, rest, tables_prefix)) return null;
        if (!std.mem.endsWith(u8, rest, query_suffix)) return null;
        const table_name = rest[tables_prefix.len .. rest.len - query_suffix.len];
        if (table_name.len == 0 or std.mem.indexOfScalar(u8, table_name, '/') != null) return null;
        return .{ .group_id = group.group_id, .table_name = table_name };
    }

    pub fn matchGroupQueryPreflight(path: []const u8) ?GroupQueryPreflight {
        const group = parseGroupPrefix(path) orelse return null;
        const rest = group.rest;
        if (!std.mem.startsWith(u8, rest, tables_prefix)) return null;
        if (!std.mem.endsWith(u8, rest, query_preflight_suffix)) return null;
        const table_name = rest[tables_prefix.len .. rest.len - query_preflight_suffix.len];
        if (table_name.len == 0 or std.mem.indexOfScalar(u8, table_name, '/') != null) return null;
        return .{ .group_id = group.group_id, .table_name = table_name };
    }

    pub fn matchGroupTextStats(path: []const u8) ?GroupTextStats {
        const group = parseGroupPrefix(path) orelse return null;
        const rest = group.rest;
        if (!std.mem.startsWith(u8, rest, tables_prefix)) return null;
        if (!std.mem.endsWith(u8, rest, text_stats_suffix)) return null;
        const table_name = rest[tables_prefix.len .. rest.len - text_stats_suffix.len];
        if (table_name.len == 0 or std.mem.indexOfScalar(u8, table_name, '/') != null) return null;
        return .{ .group_id = group.group_id, .table_name = table_name };
    }

    pub fn matchGroupAlgebraicPartials(path: []const u8) ?GroupAlgebraicPartials {
        const group = parseGroupPrefix(path) orelse return null;
        const rest = group.rest;
        if (!std.mem.startsWith(u8, rest, tables_prefix)) return null;
        if (!std.mem.endsWith(u8, rest, algebraic_partials_suffix)) return null;
        const table_name = rest[tables_prefix.len .. rest.len - algebraic_partials_suffix.len];
        if (table_name.len == 0 or std.mem.indexOfScalar(u8, table_name, '/') != null) return null;
        return .{ .group_id = group.group_id, .table_name = table_name };
    }

    pub fn matchGroupJoinPartition(path: []const u8) ?GroupJoinPartition {
        const group = parseGroupPrefix(path) orelse return null;
        const rest = group.rest;
        if (!std.mem.startsWith(u8, rest, tables_prefix)) return null;
        if (!std.mem.endsWith(u8, rest, join_partition_suffix)) return null;
        const table_name = rest[tables_prefix.len .. rest.len - join_partition_suffix.len];
        if (table_name.len == 0 or std.mem.indexOfScalar(u8, table_name, '/') != null) return null;
        return .{ .group_id = group.group_id, .table_name = table_name };
    }

    pub fn matchGroupJoinRows(path: []const u8) ?GroupJoinRows {
        const group = parseGroupPrefix(path) orelse return null;
        const rest = group.rest;
        if (!std.mem.startsWith(u8, rest, tables_prefix)) return null;
        if (!std.mem.endsWith(u8, rest, join_rows_suffix)) return null;
        const table_name = rest[tables_prefix.len .. rest.len - join_rows_suffix.len];
        if (table_name.len == 0 or std.mem.indexOfScalar(u8, table_name, '/') != null) return null;
        return .{ .group_id = group.group_id, .table_name = table_name };
    }

    pub fn matchGroupJoinUnmatched(path: []const u8) ?GroupJoinUnmatched {
        const group = parseGroupPrefix(path) orelse return null;
        const rest = group.rest;
        if (!std.mem.startsWith(u8, rest, tables_prefix)) return null;
        if (!std.mem.endsWith(u8, rest, join_unmatched_suffix)) return null;
        const table_name = rest[tables_prefix.len .. rest.len - join_unmatched_suffix.len];
        if (table_name.len == 0 or std.mem.indexOfScalar(u8, table_name, '/') != null) return null;
        return .{ .group_id = group.group_id, .table_name = table_name };
    }

    pub fn matchGroupJoinFinalize(path: []const u8) ?GroupJoinFinalize {
        const group = parseGroupPrefix(path) orelse return null;
        const rest = group.rest;
        if (!std.mem.startsWith(u8, rest, tables_prefix)) return null;
        if (!std.mem.endsWith(u8, rest, join_finalize_suffix)) return null;
        const table_name = rest[tables_prefix.len .. rest.len - join_finalize_suffix.len];
        if (table_name.len == 0 or std.mem.indexOfScalar(u8, table_name, '/') != null) return null;
        return .{ .group_id = group.group_id, .table_name = table_name };
    }

    pub fn matchGroupJoinJobState(path: []const u8) ?GroupJoinJobState {
        const group = parseGroupPrefix(path) orelse return null;
        const rest = group.rest;
        if (!std.mem.startsWith(u8, rest, tables_prefix)) return null;
        if (!std.mem.endsWith(u8, rest, join_job_state_suffix)) return null;
        const table_name = rest[tables_prefix.len .. rest.len - join_job_state_suffix.len];
        if (table_name.len == 0 or std.mem.indexOfScalar(u8, table_name, '/') != null) return null;
        return .{ .group_id = group.group_id, .table_name = table_name };
    }

    pub fn matchGroupBatch(path: []const u8) ?GroupBatch {
        return matchGroupBatchWithSuffix(path, batch_suffix);
    }

    pub fn matchGroupRoutedBatch(path: []const u8) ?GroupBatch {
        return matchGroupBatchWithSuffix(path, routed_batch_suffix);
    }

    fn matchGroupBatchWithSuffix(path: []const u8, suffix: []const u8) ?GroupBatch {
        const group = parseGroupPrefix(path) orelse return null;
        const rest = group.rest;
        if (!std.mem.startsWith(u8, rest, tables_prefix)) return null;
        if (!std.mem.endsWith(u8, rest, suffix)) return null;
        const table_name = rest[tables_prefix.len .. rest.len - suffix.len];
        if (table_name.len == 0 or std.mem.indexOfScalar(u8, table_name, '/') != null) return null;
        return .{ .group_id = group.group_id, .table_name = table_name };
    }

    pub fn matchGroupDocumentArtifact(path: []const u8) ?GroupDocumentArtifact {
        return matchGroupDocumentArtifactWithReprocess(path, false);
    }

    pub fn matchGroupDocumentArtifactReprocess(path: []const u8) ?GroupDocumentArtifact {
        return matchGroupDocumentArtifactWithReprocess(path, true);
    }

    pub fn matchGroupDocumentArtifactPlacementUpdate(path: []const u8) ?GroupDocumentArtifact {
        return matchGroupDocumentArtifactWithControlSuffix(path, placement_update_suffix);
    }

    pub fn matchGroupDocumentArtifactChildRangeBatch(path: []const u8) ?GroupDocumentArtifact {
        return matchGroupDocumentArtifactWithControlSuffix(path, child_range_batch_suffix);
    }

    pub fn matchGroupTableArtifactReprocess(path: []const u8) ?GroupTableArtifact {
        const group = parseGroupPrefix(path) orelse return null;
        const rest = group.rest;
        if (!std.mem.startsWith(u8, rest, tables_prefix)) return null;
        if (!std.mem.endsWith(u8, rest, reprocess_suffix)) return null;
        const effective_rest = rest[0 .. rest.len - reprocess_suffix.len];
        const table_rest = effective_rest[tables_prefix.len..];
        const artifacts_index = std.mem.indexOf(u8, table_rest, artifacts_marker) orelse return null;
        if (artifacts_index == 0) return null;
        const table_name = table_rest[0..artifacts_index];
        const artifact_name = table_rest[artifacts_index + artifacts_marker.len ..];
        if (artifact_name.len == 0 or std.mem.indexOfScalar(u8, artifact_name, '/') != null) return null;
        if (std.mem.indexOf(u8, table_rest, documents_marker) != null) return null;
        return .{
            .group_id = group.group_id,
            .table_name = table_name,
            .artifact_name = artifact_name,
        };
    }

    pub fn matchGroupTableArtifactRepair(path: []const u8) ?GroupTableArtifactRepair {
        return matchGroupTableArtifactRepairWithSuffix(path, artifact_repair_suffix);
    }

    pub fn matchGroupTableArtifactRepairRun(path: []const u8) ?GroupTableArtifactRepair {
        return matchGroupTableArtifactRepairWithSuffix(path, artifact_repair_run_suffix);
    }

    fn matchGroupTableArtifactRepairWithSuffix(path: []const u8, suffix: []const u8) ?GroupTableArtifactRepair {
        const group = parseGroupPrefix(path) orelse return null;
        const rest = group.rest;
        if (!std.mem.startsWith(u8, rest, tables_prefix)) return null;
        if (!std.mem.endsWith(u8, rest, suffix)) return null;
        const table_name = rest[tables_prefix.len .. rest.len - suffix.len];
        if (table_name.len == 0 or std.mem.indexOfScalar(u8, table_name, '/') != null) return null;
        return .{ .group_id = group.group_id, .table_name = table_name };
    }

    pub fn matchGroupDocumentArtifacts(path: []const u8) ?GroupDocumentArtifacts {
        const group = parseGroupPrefix(path) orelse return null;
        const rest = group.rest;
        if (!std.mem.startsWith(u8, rest, tables_prefix)) return null;
        if (!std.mem.endsWith(u8, rest, artifacts_suffix)) return null;
        const table_rest = rest[tables_prefix.len .. rest.len - artifacts_suffix.len];
        const documents_index = std.mem.indexOf(u8, table_rest, documents_marker) orelse return null;
        if (documents_index == 0) return null;
        const table_name = table_rest[0..documents_index];
        const key = table_rest[documents_index + documents_marker.len ..];
        if (key.len == 0) return null;
        return .{
            .group_id = group.group_id,
            .table_name = table_name,
            .key = key,
        };
    }

    fn matchGroupDocumentArtifactWithReprocess(path: []const u8, reprocess: bool) ?GroupDocumentArtifact {
        if (reprocess) return matchGroupDocumentArtifactWithControlSuffix(path, reprocess_suffix);
        const group = parseGroupPrefix(path) orelse return null;
        const rest = group.rest;
        if (!std.mem.startsWith(u8, rest, tables_prefix)) return null;
        const table_rest = rest[tables_prefix.len..];
        const documents_index = std.mem.indexOf(u8, table_rest, documents_marker) orelse return null;
        if (documents_index == 0) return null;
        const table_name = table_rest[0..documents_index];
        const document_rest = table_rest[documents_index + documents_marker.len ..];
        const artifacts_index = std.mem.indexOf(u8, document_rest, artifacts_marker) orelse return null;
        if (artifacts_index == 0) return null;
        const key = document_rest[0..artifacts_index];
        const artifact_name = document_rest[artifacts_index + artifacts_marker.len ..];
        if (std.mem.endsWith(u8, artifact_name, reprocess_suffix) or
            std.mem.endsWith(u8, artifact_name, placement_update_suffix) or
            std.mem.endsWith(u8, artifact_name, child_range_batch_suffix))
        {
            return null;
        }
        if (key.len == 0 or artifact_name.len == 0) return null;
        return .{
            .group_id = group.group_id,
            .table_name = table_name,
            .key = key,
            .artifact_name = artifact_name,
        };
    }

    fn matchGroupDocumentArtifactWithControlSuffix(path: []const u8, suffix: []const u8) ?GroupDocumentArtifact {
        const group = parseGroupPrefix(path) orelse return null;
        const rest = group.rest;
        if (!std.mem.startsWith(u8, rest, tables_prefix)) return null;
        const table_rest = rest[tables_prefix.len..];
        const documents_index = std.mem.indexOf(u8, table_rest, documents_marker) orelse return null;
        if (documents_index == 0) return null;
        const table_name = table_rest[0..documents_index];
        const document_rest = table_rest[documents_index + documents_marker.len ..];
        const artifacts_index = std.mem.indexOf(u8, document_rest, artifacts_marker) orelse return null;
        if (artifacts_index == 0) return null;
        const key = document_rest[0..artifacts_index];
        var artifact_name = document_rest[artifacts_index + artifacts_marker.len ..];
        if (!std.mem.endsWith(u8, artifact_name, suffix)) return null;
        artifact_name = artifact_name[0 .. artifact_name.len - suffix.len];
        if (key.len == 0 or artifact_name.len == 0) return null;
        return .{
            .group_id = group.group_id,
            .table_name = table_name,
            .key = key,
            .artifact_name = artifact_name,
        };
    }

    pub fn matchInternalTableCorruptEmbeddingArtifact(path: []const u8) ?InternalTableCorruptEmbeddingArtifact {
        if (!std.mem.startsWith(u8, path, internal_tables_prefix)) return null;
        if (!std.mem.endsWith(u8, path, corrupt_embedding_artifact_suffix)) return null;
        const table_name = path[internal_tables_prefix.len .. path.len - corrupt_embedding_artifact_suffix.len];
        if (table_name.len == 0 or std.mem.indexOfScalar(u8, table_name, '/') != null) return null;
        return .{ .table_name = table_name };
    }

    pub fn matchInternalTableRepairCancelState(path: []const u8) ?InternalTableRepairCancelState {
        if (!std.mem.startsWith(u8, path, internal_tables_prefix)) return null;
        if (!std.mem.endsWith(u8, path, repair_cancel_state_suffix)) return null;
        const rest = path[internal_tables_prefix.len..];
        const job_marker_index = std.mem.indexOf(u8, rest, repair_jobs_marker) orelse return null;
        if (job_marker_index == 0) return null;
        const table_name = rest[0..job_marker_index];
        const job_and_attempt = rest[job_marker_index + repair_jobs_marker.len .. path.len - internal_tables_prefix.len - repair_cancel_state_suffix.len];
        const attempts_index = std.mem.indexOf(u8, job_and_attempt, repair_attempts_marker) orelse return null;
        const job_id = job_and_attempt[0..attempts_index];
        const attempt_id = job_and_attempt[attempts_index + repair_attempts_marker.len ..];
        if (table_name.len == 0 or std.mem.indexOfScalar(u8, table_name, '/') != null) return null;
        if (job_id.len == 0 or std.mem.indexOfScalar(u8, job_id, '/') != null) return null;
        if (attempt_id.len == 0 or std.mem.indexOfScalar(u8, attempt_id, '/') != null) return null;
        return .{ .table_name = table_name, .job_id = job_id, .attempt_id = attempt_id };
    }

    pub fn matchGroupGraphExpand(path: []const u8) ?GroupGraphExpand {
        const group = parseGroupPrefix(path) orelse return null;
        const rest = group.rest;
        if (!std.mem.startsWith(u8, rest, tables_prefix)) return null;
        if (!std.mem.endsWith(u8, rest, graph_expand_suffix)) return null;
        const table_name = rest[tables_prefix.len .. rest.len - graph_expand_suffix.len];
        if (table_name.len == 0 or std.mem.indexOfScalar(u8, table_name, '/') != null) return null;
        return .{ .group_id = group.group_id, .table_name = table_name };
    }

    pub fn matchGroupGraphHydrate(path: []const u8) ?GroupGraphHydrate {
        const group = parseGroupPrefix(path) orelse return null;
        const rest = group.rest;
        if (!std.mem.startsWith(u8, rest, tables_prefix)) return null;
        if (!std.mem.endsWith(u8, rest, graph_hydrate_suffix)) return null;
        const table_name = rest[tables_prefix.len .. rest.len - graph_hydrate_suffix.len];
        if (table_name.len == 0 or std.mem.indexOfScalar(u8, table_name, '/') != null) return null;
        return .{ .group_id = group.group_id, .table_name = table_name };
    }

    pub fn matchGroupGraphEdges(path: []const u8) ?GroupGraphEdges {
        const group = parseGroupPrefix(path) orelse return null;
        const rest = group.rest;
        if (!std.mem.startsWith(u8, rest, tables_prefix)) return null;
        if (!std.mem.endsWith(u8, rest, graph_edges_suffix)) return null;
        const table_name = rest[tables_prefix.len .. rest.len - graph_edges_suffix.len];
        if (table_name.len == 0 or std.mem.indexOfScalar(u8, table_name, '/') != null) return null;
        return .{ .group_id = group.group_id, .table_name = table_name };
    }

    pub fn matchGroupVectorWorker(path: []const u8) ?GroupVectorWorker {
        const group = parseGroupPrefix(path) orelse return null;
        const rest = group.rest;
        if (!std.mem.startsWith(u8, rest, tables_prefix)) return null;
        if (!std.mem.endsWith(u8, rest, vector_worker_suffix)) return null;
        const table_name = rest[tables_prefix.len .. rest.len - vector_worker_suffix.len];
        if (table_name.len == 0 or std.mem.indexOfScalar(u8, table_name, '/') != null) return null;
        return .{ .group_id = group.group_id, .table_name = table_name };
    }

    pub fn matchGroupTxnBegin(path: []const u8) ?GroupTxnBegin {
        const group = parseGroupPrefix(path) orelse return null;
        const rest = group.rest;
        if (!std.mem.startsWith(u8, rest, tables_prefix)) return null;
        if (!std.mem.endsWith(u8, rest, txn_begin_suffix)) return null;
        const table_name = rest[tables_prefix.len .. rest.len - txn_begin_suffix.len];
        if (table_name.len == 0 or std.mem.indexOfScalar(u8, table_name, '/') != null) return null;
        return .{ .group_id = group.group_id, .table_name = table_name };
    }

    pub fn matchGroupTxnPrepare(path: []const u8) ?GroupTxnPrepare {
        const group = parseGroupPrefix(path) orelse return null;
        const rest = group.rest;
        if (!std.mem.startsWith(u8, rest, tables_prefix)) return null;
        if (!std.mem.endsWith(u8, rest, txn_prepare_suffix)) return null;
        const table_name = rest[tables_prefix.len .. rest.len - txn_prepare_suffix.len];
        if (table_name.len == 0 or std.mem.indexOfScalar(u8, table_name, '/') != null) return null;
        return .{ .group_id = group.group_id, .table_name = table_name };
    }

    pub fn matchGroupTxnResolve(path: []const u8) ?GroupTxnResolve {
        const group = parseGroupPrefix(path) orelse return null;
        const rest = group.rest;
        if (!std.mem.startsWith(u8, rest, tables_prefix)) return null;
        if (!std.mem.endsWith(u8, rest, txn_resolve_suffix)) return null;
        const table_name = rest[tables_prefix.len .. rest.len - txn_resolve_suffix.len];
        if (table_name.len == 0 or std.mem.indexOfScalar(u8, table_name, '/') != null) return null;
        return .{ .group_id = group.group_id, .table_name = table_name };
    }

    pub fn matchGroupTxnStatus(path: []const u8) ?GroupTxnStatus {
        const group = parseGroupPrefix(path) orelse return null;
        const rest = group.rest;
        if (!std.mem.startsWith(u8, rest, tables_prefix)) return null;
        if (!std.mem.endsWith(u8, rest, txn_status_suffix)) return null;
        const table_name = rest[tables_prefix.len .. rest.len - txn_status_suffix.len];
        if (table_name.len == 0 or std.mem.indexOfScalar(u8, table_name, '/') != null) return null;
        return .{ .group_id = group.group_id, .table_name = table_name };
    }

    pub fn matchGroupTxnAcknowledge(path: []const u8) ?GroupTxnAcknowledge {
        const group = parseGroupPrefix(path) orelse return null;
        const rest = group.rest;
        if (!std.mem.startsWith(u8, rest, tables_prefix)) return null;
        if (!std.mem.endsWith(u8, rest, txn_acknowledge_suffix)) return null;
        const table_name = rest[tables_prefix.len .. rest.len - txn_acknowledge_suffix.len];
        if (table_name.len == 0 or std.mem.indexOfScalar(u8, table_name, '/') != null) return null;
        return .{ .group_id = group.group_id, .table_name = table_name };
    }

    pub fn matchGroupShardObserveSplit(path: []const u8) ?GroupShardOp {
        return matchGroupShardPath(path, shard_ops_observe_split_suffix);
    }

    pub fn matchGroupDbMedianKey(path: []const u8) ?GroupShardOp {
        return matchGroupShardPath(path, group_db_median_key_suffix);
    }

    pub fn matchGroupDbIndexActivation(path: []const u8) ?GroupShardOp {
        return matchGroupShardPath(path, group_db_index_activation_suffix);
    }

    pub fn matchGroupShardObserveMerge(path: []const u8) ?GroupShardOp {
        return matchGroupShardPath(path, shard_ops_observe_merge_suffix);
    }

    pub fn matchGroupShardExecute(path: []const u8) ?GroupShardOp {
        return matchGroupShardPath(path, shard_ops_execute_suffix);
    }

    pub fn matchTransactionSessionCommit(path: []const u8) ?TransactionSession {
        return matchTransactionSessionPath(path, transactions_commit_suffix);
    }

    pub fn matchTransactionSession(path: []const u8) ?TransactionSession {
        if (!std.mem.startsWith(u8, path, transactions_prefix)) return null;
        const txn_id = path[transactions_prefix.len..];
        if (txn_id.len == 0 or std.mem.indexOfScalar(u8, txn_id, '/') != null) return null;
        if (std.mem.eql(u8, txn_id, "begin") or std.mem.eql(u8, txn_id, "commit")) return null;
        return .{ .txn_id = txn_id };
    }

    pub fn matchTransactionSessionStage(path: []const u8) ?TransactionSession {
        return matchTransactionSessionPath(path, transactions_stage_suffix);
    }

    pub fn matchTransactionSessionRead(path: []const u8) ?TransactionSession {
        return matchTransactionSessionPath(path, transactions_read_suffix);
    }

    pub fn matchTransactionSessionWrite(path: []const u8) ?TransactionSession {
        return matchTransactionSessionPath(path, transactions_write_suffix);
    }

    pub fn matchTransactionSessionDelete(path: []const u8) ?TransactionSession {
        return matchTransactionSessionPath(path, transactions_delete_suffix);
    }

    pub fn matchTransactionSessionSavepoints(path: []const u8) ?TransactionSession {
        return matchTransactionSessionPath(path, transactions_savepoints_suffix);
    }

    pub fn matchTransactionSessionRollback(path: []const u8) ?TransactionSavepoint {
        if (!std.mem.startsWith(u8, path, transactions_prefix)) return null;
        const rest = path[transactions_prefix.len..];
        const savepoints_marker = std.mem.indexOf(u8, rest, transactions_savepoints_suffix ++ "/") orelse return null;
        const txn_id = rest[0..savepoints_marker];
        if (txn_id.len == 0 or std.mem.indexOfScalar(u8, txn_id, '/') != null) return null;
        const savepoint_rest = rest[savepoints_marker + transactions_savepoints_suffix.len + 1 ..];
        if (!std.mem.endsWith(u8, savepoint_rest, transactions_rollback_suffix)) return null;
        if (savepoint_rest.len <= transactions_rollback_suffix.len) return null;
        const savepoint_text = savepoint_rest[0 .. savepoint_rest.len - transactions_rollback_suffix.len];
        if (savepoint_text.len == 0) return null;
        const id_text = if (std.mem.endsWith(u8, savepoint_text, "/"))
            savepoint_text[0 .. savepoint_text.len - 1]
        else
            savepoint_text;
        if (id_text.len == 0 or std.mem.indexOfScalar(u8, id_text, '/') != null) return null;
        const savepoint_id = std.fmt.parseUnsigned(u64, id_text, 10) catch return null;
        return .{ .txn_id = txn_id, .savepoint_id = savepoint_id };
    }

    pub fn matchTransactionSessionAbort(path: []const u8) ?TransactionSession {
        return matchTransactionSessionPath(path, transactions_abort_suffix);
    }

    fn matchTransactionSessionPath(path: []const u8, suffix: []const u8) ?TransactionSession {
        if (!std.mem.startsWith(u8, path, transactions_prefix)) return null;
        const rest = path[transactions_prefix.len..];
        if (rest.len <= suffix.len) return null;
        if (!std.mem.endsWith(u8, rest, suffix)) return null;
        const txn_id = rest[0 .. rest.len - suffix.len];
        if (txn_id.len == 0 or std.mem.indexOfScalar(u8, txn_id, '/') != null) return null;
        if (std.mem.eql(u8, txn_id, "commit") or std.mem.eql(u8, txn_id, "begin")) return null;
        return .{ .txn_id = txn_id };
    }

    fn matchInstalledExtensionPath(path: []const u8, suffix: []const u8) ?InstalledExtension {
        if (!std.mem.startsWith(u8, path, extensions_v1_installed_prefix)) return null;
        const rest = path[extensions_v1_installed_prefix.len..];
        if (rest.len <= suffix.len) return null;
        if (!std.mem.endsWith(u8, rest, suffix)) return null;
        const name = rest[0 .. rest.len - suffix.len];
        if (name.len == 0 or std.mem.indexOfScalar(u8, name, '/') != null) return null;
        return .{ .name = name };
    }

    const GroupPrefix = struct {
        group_id: u64,
        rest: []const u8,
    };

    fn parseGroupPrefix(path: []const u8) ?GroupPrefix {
        if (!std.mem.startsWith(u8, path, internal_groups_prefix)) return null;
        const rest = path[internal_groups_prefix.len..];
        const slash_index = std.mem.indexOfScalar(u8, rest, '/') orelse return null;
        const group_id = std.fmt.parseUnsigned(u64, rest[0..slash_index], 10) catch return null;
        return .{ .group_id = group_id, .rest = rest[slash_index..] };
    }

    fn matchGroupShardPath(path: []const u8, suffix: []const u8) ?GroupShardOp {
        const group = parseGroupPrefix(path) orelse return null;
        if (!std.mem.eql(u8, group.rest, suffix)) return null;
        return .{ .group_id = group.group_id };
    }
};

test "public api routes compile" {
    try std.testing.expectEqualStrings("/status", Routes.status);
    try std.testing.expectEqualStrings("/backup", Routes.backup);
    try std.testing.expectEqualStrings("/restore", Routes.restore);
    try std.testing.expectEqualStrings("/backups", Routes.backups);
    const lookup = Routes.matchTableLookup("/tables/docs/documents/doc:a").?;
    try std.testing.expectEqualStrings("docs", lookup.table_name);
    try std.testing.expectEqualStrings("doc:a", lookup.key);
    try std.testing.expect(Routes.matchTableLookup("/tables/docs/lookup/doc:a") == null);
    try std.testing.expect(Routes.matchTableLookup("/tables/docs/documents/doc:a/artifacts/document_units_v1") == null);
    const scan = Routes.matchTableScan("/tables/docs/documents").?;
    try std.testing.expectEqualStrings("docs", scan.table_name);
    try std.testing.expect(Routes.matchTableScan("/tables/docs/lookup") == null);
    const query = Routes.matchTableQuery("/tables/docs/query").?;
    try std.testing.expectEqualStrings("docs", query.table_name);
    const batch = Routes.matchTableBatch("/tables/docs/batch").?;
    try std.testing.expectEqualStrings("docs", batch.table_name);
    const schema = Routes.matchTableSchema("/tables/docs/schema").?;
    try std.testing.expectEqualStrings("docs", schema.table_name);
    const backup = Routes.matchTableBackup("/tables/docs/backup").?;
    try std.testing.expectEqualStrings("docs", backup.table_name);
    const restore = Routes.matchTableRestore("/tables/docs/restore").?;
    try std.testing.expectEqualStrings("docs", restore.table_name);
    const repair = Routes.matchTableArtifactRepair("/tables/docs/repair/issues").?;
    try std.testing.expectEqualStrings("docs", repair.table_name);
    const repair_run = Routes.matchTableArtifactRepairRun("/tables/docs/repair/run").?;
    try std.testing.expectEqualStrings("docs", repair_run.table_name);
    const repair_jobs = Routes.matchTableRepairJobs("/tables/docs/repair/jobs").?;
    try std.testing.expectEqualStrings("docs", repair_jobs.table_name);
    const repair_job = Routes.matchTableRepairJob("/tables/docs/repair/jobs/42").?;
    try std.testing.expectEqualStrings("42", repair_job.job_id);
    const repair_job_advance = Routes.matchTableRepairJobAdvance("/tables/docs/repair/jobs/42/advance").?;
    try std.testing.expectEqualStrings("42", repair_job_advance.job_id);
    const repair_job_cancel = Routes.matchTableRepairJobCancel("/tables/docs/repair/jobs/42/cancel").?;
    try std.testing.expectEqualStrings("42", repair_job_cancel.job_id);
    const indexes = Routes.matchTableIndexes("/tables/docs/indexes").?;
    try std.testing.expectEqualStrings("docs", indexes.table_name);
    const index = Routes.matchTableIndex("/tables/docs/indexes/search_idx").?;
    try std.testing.expectEqualStrings("docs", index.table_name);
    try std.testing.expectEqualStrings("search_idx", index.index_name);
    try std.testing.expect(Routes.matchTableIndex("/tables/docs/indexes/search_idx/algebraic") == null);
    const graph_metric_action = Routes.matchTableGraphMetricAction("/tables/docs/indexes/graph_idx/graph-metrics/pagerank:rebuild").?;
    try std.testing.expectEqualStrings("docs", graph_metric_action.table_name);
    try std.testing.expectEqualStrings("graph_idx", graph_metric_action.index_name);
    try std.testing.expectEqualStrings("pagerank", graph_metric_action.metric_name);
    try std.testing.expectEqualStrings("rebuild", graph_metric_action.action);
    try std.testing.expect(Routes.matchTableGraphMetricAction("/tables/docs/indexes/graph_idx/graph-metrics/pagerank") == null);
    try std.testing.expect(Routes.matchTableGraphMetricAction("/tables/docs/indexes/graph_idx/graph-metrics/:rebuild") == null);
    try std.testing.expect(Routes.matchTableGraphMetricAction("/tables/docs/indexes/graph_idx/graph-metrics/pagerank:") == null);
    try std.testing.expect(Routes.matchTableGraphMetricAction("/tables/docs/indexes/graph_idx/graph-metrics/pagerank:rebuild/extra") == null);
    const artifact = Routes.matchTableDocumentArtifact("/tables/docs/documents/doc%2Fa/artifacts/document_units_v1").?;
    try std.testing.expectEqualStrings("docs", artifact.table_name);
    try std.testing.expectEqualStrings("doc%2Fa", artifact.key);
    try std.testing.expectEqualStrings("document_units_v1", artifact.artifact_name);
    const artifacts = Routes.matchTableDocumentArtifacts("/tables/docs/documents/doc%2Fa/artifacts").?;
    try std.testing.expectEqualStrings("docs", artifacts.table_name);
    try std.testing.expectEqualStrings("doc%2Fa", artifacts.key);
    try std.testing.expect(Routes.matchTableDocumentArtifact("/tables/docs/documents/doc%2Fa/artifacts") == null);
    const reprocess = Routes.matchTableDocumentArtifactReprocess("/tables/docs/documents/doc%2Fa/artifacts/document_units_v1/reprocess").?;
    try std.testing.expectEqualStrings("docs", reprocess.table_name);
    try std.testing.expectEqualStrings("doc%2Fa", reprocess.key);
    try std.testing.expectEqualStrings("document_units_v1", reprocess.artifact_name);
    const table_reprocess = Routes.matchTableArtifactReprocess("/tables/docs/artifacts/document_units_v1/reprocess").?;
    try std.testing.expectEqualStrings("docs", table_reprocess.table_name);
    try std.testing.expectEqualStrings("document_units_v1", table_reprocess.artifact_name);
    const table_reprocess_jobs = Routes.matchTableArtifactReprocessJobs("/tables/docs/artifacts/document_units_v1/reprocess-jobs").?;
    try std.testing.expectEqualStrings("docs", table_reprocess_jobs.table_name);
    try std.testing.expectEqualStrings("document_units_v1", table_reprocess_jobs.artifact_name);
    const table_reprocess_job = Routes.matchTableArtifactReprocessJob("/tables/docs/artifacts/document_units_v1/reprocess-jobs/42").?;
    try std.testing.expectEqualStrings("42", table_reprocess_job.job_id);
    const table_reprocess_job_advance = Routes.matchTableArtifactReprocessJobAdvance("/tables/docs/artifacts/document_units_v1/reprocess-jobs/42/advance").?;
    try std.testing.expectEqualStrings("42", table_reprocess_job_advance.job_id);
    const table_reprocess_job_cancel = Routes.matchTableArtifactReprocessJobCancel("/tables/docs/artifacts/document_units_v1/reprocess-jobs/42/cancel").?;
    try std.testing.expectEqualStrings("42", table_reprocess_job_cancel.job_id);
    try std.testing.expect(Routes.matchTableArtifactReprocessJob("/tables/docs/artifacts/document_units_v1/reprocess-jobs/42/advance") == null);
    try std.testing.expect(Routes.matchTableDocumentArtifact("/tables/docs/documents/doc:a/artifacts/document_units_v1/reprocess") == null);
    const algebraic_partials = Routes.matchGroupAlgebraicPartials("/internal/v1/groups/42/tables/docs/algebraic-partials").?;
    try std.testing.expectEqual(@as(u64, 42), algebraic_partials.group_id);
    try std.testing.expectEqualStrings("docs", algebraic_partials.table_name);
    const table_path = Routes.matchTablePath("/tables/docs").?;
    try std.testing.expectEqualStrings("docs", table_path.table_name);
    const user_path = Routes.matchUserPath("/auth/v1/users/alice").?;
    try std.testing.expectEqualStrings("alice", user_path.user_name);
    const user_api_keys = Routes.matchUserApiKeys("/auth/v1/users/alice/api-keys").?;
    try std.testing.expectEqualStrings("alice", user_api_keys.user_name);
    const user_api_key = Routes.matchUserApiKey("/auth/v1/users/alice/api-keys/key123").?;
    try std.testing.expectEqualStrings("alice", user_api_key.user_name);
    try std.testing.expectEqualStrings("key123", user_api_key.key_id);
    const user_password = Routes.matchUserPassword("/auth/v1/users/alice/password").?;
    try std.testing.expectEqualStrings("alice", user_password.user_name);
    const user_permissions = Routes.matchUserPermissions("/auth/v1/users/alice/permissions").?;
    try std.testing.expectEqualStrings("alice", user_permissions.user_name);
    const user_roles = Routes.matchUserRoles("/auth/v1/users/alice/roles").?;
    try std.testing.expectEqualStrings("alice", user_roles.user_name);
    const user_row_filters = Routes.matchUserRowFilters("/auth/v1/users/alice/row-filters").?;
    try std.testing.expectEqualStrings("alice", user_row_filters.user_name);
    const user_row_filter = Routes.matchUserRowFilter("/auth/v1/users/alice/row-filters/docs").?;
    try std.testing.expectEqualStrings("alice", user_row_filter.user_name);
    try std.testing.expectEqualStrings("docs", user_row_filter.table);
    const subject_row_filters = Routes.matchSubjectRowFilters("/auth/v1/subjects/role:reader/row-filters").?;
    try std.testing.expectEqualStrings("role:reader", subject_row_filters.subject);
    const subject_row_filter = Routes.matchSubjectRowFilter("/auth/v1/subjects/group:eng/row-filters/docs").?;
    try std.testing.expectEqualStrings("group:eng", subject_row_filter.subject);
    try std.testing.expectEqualStrings("docs", subject_row_filter.table);
    try std.testing.expectEqualStrings("/extensions/v1/packages", Routes.extensions_v1_packages);
    const extension_package = Routes.matchExtensionPackage("/extensions/v1/packages/memoryaf").?;
    try std.testing.expectEqualStrings("memoryaf", extension_package.name);
    try std.testing.expect(Routes.matchExtensionPackage("/extensions/v1/packages/memoryaf/versions/1.0.0") == null);
    const control = Routes.matchExtensionSqlControl("/extensions/v1/packages/memoryaf/sql-control").?;
    try std.testing.expectEqualStrings("memoryaf", control.name);
    try std.testing.expect(Routes.matchExtensionSqlControl("/extensions/v1/packages//sql-control") == null);
    try std.testing.expect(Routes.matchExtensionSqlControl("/extensions/v1/packages/sql-control") == null);
    try std.testing.expect(Routes.matchExtensionSqlControl("/extensions/v1/packages/memoryaf/versions/sql-control") == null);
    const extension_package_version = Routes.matchExtensionPackageVersion("/extensions/v1/packages/memoryaf/versions/1.0.0").?;
    try std.testing.expectEqualStrings("memoryaf", extension_package_version.name);
    try std.testing.expectEqualStrings("1.0.0", extension_package_version.version);
    const installed_extension = Routes.matchInstalledExtension("/extensions/v1/installed/memoryaf").?;
    try std.testing.expectEqualStrings("memoryaf", installed_extension.name);
    const installed_extension_update = Routes.matchInstalledExtensionUpdate("/extensions/v1/installed/memoryaf/update").?;
    try std.testing.expectEqualStrings("memoryaf", installed_extension_update.name);
    const installed_extension_drop = Routes.matchInstalledExtensionDrop("/extensions/v1/installed/memoryaf/drop").?;
    try std.testing.expectEqualStrings("memoryaf", installed_extension_drop.name);
    const installed_extension_enable = Routes.matchInstalledExtensionEnable("/extensions/v1/installed/memoryaf/enable").?;
    try std.testing.expectEqualStrings("memoryaf", installed_extension_enable.name);
    const installed_extension_disable = Routes.matchInstalledExtensionDisable("/extensions/v1/installed/memoryaf/disable").?;
    try std.testing.expectEqualStrings("memoryaf", installed_extension_disable.name);
    const installed_extension_objects = Routes.matchInstalledExtensionObjects("/extensions/v1/installed/memoryaf/objects").?;
    try std.testing.expectEqualStrings("memoryaf", installed_extension_objects.name);
    const installed_extension_config = Routes.matchInstalledExtensionConfig("/extensions/v1/installed/memoryaf/config").?;
    try std.testing.expectEqualStrings("memoryaf", installed_extension_config.name);
    try std.testing.expect(Routes.matchInstalledExtension("/extensions/v1/installed/memoryaf/update") == null);
    const mcp_extension = Routes.matchMcpExtension("/mcp/v1/extensions/memoryaf").?;
    try std.testing.expectEqualStrings("memoryaf", mcp_extension.name);
    try std.testing.expect(Routes.matchMcpExtension("/mcp/v1/extensions/memoryaf/tools") == null);
    const group_lookup = Routes.matchGroupLookup("/internal/v1/groups/7/tables/docs/documents/doc:a").?;
    try std.testing.expectEqual(@as(u64, 7), group_lookup.group_id);
    try std.testing.expectEqualStrings("docs", group_lookup.table_name);
    try std.testing.expect(Routes.matchGroupLookup("/internal/v1/groups/7/tables/docs/lookup/doc:a") == null);
    try std.testing.expect(Routes.matchGroupLookup("/internal/v1/groups/7/tables/docs/documents/doc:a/artifacts/document_units_v1") == null);
    const group_scan = Routes.matchGroupScan("/internal/v1/groups/7/tables/docs/documents").?;
    try std.testing.expectEqual(@as(u64, 7), group_scan.group_id);
    try std.testing.expectEqualStrings("docs", group_scan.table_name);
    try std.testing.expect(Routes.matchGroupScan("/internal/v1/groups/7/tables/docs/lookup") == null);
    const group_query = Routes.matchGroupQuery("/internal/v1/groups/7/tables/docs/query").?;
    try std.testing.expectEqual(@as(u64, 7), group_query.group_id);
    const group_query_preflight = Routes.matchGroupQueryPreflight("/internal/v1/groups/7/tables/docs/query-preflight").?;
    try std.testing.expectEqual(@as(u64, 7), group_query_preflight.group_id);
    const group_batch = Routes.matchGroupBatch("/internal/v1/groups/7/tables/docs/batch").?;
    try std.testing.expectEqual(@as(u64, 7), group_batch.group_id);
    const routed_group_batch = Routes.matchGroupRoutedBatch("/internal/v1/groups/7/tables/docs/batch-routed-v1").?;
    try std.testing.expectEqual(@as(u64, 7), routed_group_batch.group_id);
    try std.testing.expectEqualStrings("docs", routed_group_batch.table_name);
    try std.testing.expect(Routes.matchGroupBatch("/internal/v1/groups/7/tables/docs/batch-routed-v1") == null);
    const group_artifact = Routes.matchGroupDocumentArtifact("/internal/v1/groups/7/tables/docs/documents/doc%2Fa/artifacts/document_units_v1").?;
    try std.testing.expectEqual(@as(u64, 7), group_artifact.group_id);
    try std.testing.expectEqualStrings("docs", group_artifact.table_name);
    try std.testing.expectEqualStrings("doc%2Fa", group_artifact.key);
    try std.testing.expectEqualStrings("document_units_v1", group_artifact.artifact_name);
    const group_artifacts = Routes.matchGroupDocumentArtifacts("/internal/v1/groups/7/tables/docs/documents/doc%2Fa/artifacts").?;
    try std.testing.expectEqual(@as(u64, 7), group_artifacts.group_id);
    try std.testing.expectEqualStrings("docs", group_artifacts.table_name);
    try std.testing.expectEqualStrings("doc%2Fa", group_artifacts.key);
    try std.testing.expect(Routes.matchGroupDocumentArtifact("/internal/v1/groups/7/tables/docs/documents/doc%2Fa/artifacts") == null);
    const group_reprocess = Routes.matchGroupDocumentArtifactReprocess("/internal/v1/groups/7/tables/docs/documents/doc%2Fa/artifacts/document_units_v1/reprocess").?;
    try std.testing.expectEqual(@as(u64, 7), group_reprocess.group_id);
    try std.testing.expectEqualStrings("document_units_v1", group_reprocess.artifact_name);
    const group_placement_update = Routes.matchGroupDocumentArtifactPlacementUpdate("/internal/v1/groups/7/tables/docs/documents/doc%2Fa/artifacts/document_units_v1:placement").?;
    try std.testing.expectEqual(@as(u64, 7), group_placement_update.group_id);
    try std.testing.expectEqualStrings("document_units_v1", group_placement_update.artifact_name);
    const group_child_range_batch = Routes.matchGroupDocumentArtifactChildRangeBatch("/internal/v1/groups/7/tables/docs/documents/doc%2Fa/artifacts/document_units_v1:child-range-batch").?;
    try std.testing.expectEqual(@as(u64, 7), group_child_range_batch.group_id);
    try std.testing.expectEqualStrings("document_units_v1", group_child_range_batch.artifact_name);
    try std.testing.expect(Routes.matchGroupDocumentArtifact("/internal/v1/groups/7/tables/docs/documents/doc%2Fa/artifacts/document_units_v1:placement") == null);
    try std.testing.expect(Routes.matchGroupDocumentArtifact("/internal/v1/groups/7/tables/docs/documents/doc%2Fa/artifacts/document_units_v1:child-range-batch") == null);
    const group_table_reprocess = Routes.matchGroupTableArtifactReprocess("/internal/v1/groups/7/tables/docs/artifacts/document_units_v1/reprocess").?;
    try std.testing.expectEqual(@as(u64, 7), group_table_reprocess.group_id);
    try std.testing.expectEqualStrings("document_units_v1", group_table_reprocess.artifact_name);
    try std.testing.expect(Routes.matchGroupDocumentArtifact("/internal/v1/groups/7/tables/docs/documents/doc:a/artifacts/document_units_v1/reprocess") == null);
    const group_graph_expand = Routes.matchGroupGraphExpand("/internal/v1/groups/7/tables/docs/graph-expand").?;
    try std.testing.expectEqual(@as(u64, 7), group_graph_expand.group_id);
    const group_graph_hydrate = Routes.matchGroupGraphHydrate("/internal/v1/groups/7/tables/docs/graph-hydrate").?;
    try std.testing.expectEqual(@as(u64, 7), group_graph_hydrate.group_id);
    const group_graph_edges = Routes.matchGroupGraphEdges("/internal/v1/groups/7/tables/docs/graph-edges").?;
    try std.testing.expectEqual(@as(u64, 7), group_graph_edges.group_id);
    const group_vector_worker = Routes.matchGroupVectorWorker("/internal/v1/groups/7/tables/docs/vector-worker").?;
    try std.testing.expectEqual(@as(u64, 7), group_vector_worker.group_id);
    const group_txn_begin = Routes.matchGroupTxnBegin("/internal/v1/groups/7/tables/docs/txn-begin").?;
    try std.testing.expectEqual(@as(u64, 7), group_txn_begin.group_id);
    const group_txn_prepare = Routes.matchGroupTxnPrepare("/internal/v1/groups/7/tables/docs/txn-prepare").?;
    try std.testing.expectEqual(@as(u64, 7), group_txn_prepare.group_id);
    const session_info = Routes.matchTransactionSession("/transactions/abc123").?;
    try std.testing.expectEqualStrings("abc123", session_info.txn_id);
    const session_stage = Routes.matchTransactionSessionStage("/transactions/abc123/stage").?;
    try std.testing.expectEqualStrings("abc123", session_stage.txn_id);
    const session_read = Routes.matchTransactionSessionRead("/transactions/abc123/read").?;
    try std.testing.expectEqualStrings("abc123", session_read.txn_id);
    const session_write = Routes.matchTransactionSessionWrite("/transactions/abc123/write").?;
    try std.testing.expectEqualStrings("abc123", session_write.txn_id);
    const session_delete = Routes.matchTransactionSessionDelete("/transactions/abc123/delete").?;
    try std.testing.expectEqualStrings("abc123", session_delete.txn_id);
    const session_savepoints = Routes.matchTransactionSessionSavepoints("/transactions/abc123/savepoints").?;
    try std.testing.expectEqualStrings("abc123", session_savepoints.txn_id);
    const session_rollback = Routes.matchTransactionSessionRollback("/transactions/abc123/savepoints/7/rollback").?;
    try std.testing.expectEqualStrings("abc123", session_rollback.txn_id);
    try std.testing.expectEqual(@as(u64, 7), session_rollback.savepoint_id);
    try std.testing.expectEqualStrings("/transactions/cleanup", Routes.transactions_cleanup);
    const group_txn_resolve = Routes.matchGroupTxnResolve("/internal/v1/groups/7/tables/docs/txn-resolve").?;
    try std.testing.expectEqual(@as(u64, 7), group_txn_resolve.group_id);
    const group_txn_status = Routes.matchGroupTxnStatus("/internal/v1/groups/7/tables/docs/txn-status").?;
    try std.testing.expectEqual(@as(u64, 7), group_txn_status.group_id);
    const group_median_key = Routes.matchGroupDbMedianKey("/internal/v1/groups/7/db/median-key").?;
    try std.testing.expectEqual(@as(u64, 7), group_median_key.group_id);
    const repair_cancel_state = Routes.matchInternalTableRepairCancelState("/internal/v1/tables/docs%20table/repair/jobs/42/attempts/3/cancel-state").?;
    try std.testing.expectEqualStrings("docs%20table", repair_cancel_state.table_name);
    try std.testing.expectEqualStrings("42", repair_cancel_state.job_id);
    try std.testing.expectEqualStrings("3", repair_cancel_state.attempt_id);
    const group_observe_split = Routes.matchGroupShardObserveSplit("/internal/v1/groups/7/shard-ops/observe-split").?;
    try std.testing.expectEqual(@as(u64, 7), group_observe_split.group_id);
    const group_observe_merge = Routes.matchGroupShardObserveMerge("/internal/v1/groups/7/shard-ops/observe-merge").?;
    try std.testing.expectEqual(@as(u64, 7), group_observe_merge.group_id);
    const group_execute = Routes.matchGroupShardExecute("/internal/v1/groups/7/shard-ops/execute").?;
    try std.testing.expectEqual(@as(u64, 7), group_execute.group_id);
}

test "privacy internal document body limits are scoped to exact read routes" {
    const limits = @import("antfly_public_limits");
    try std.testing.expectEqual(@as(?usize, limits.max_document_read_body_bytes), publicPostBodyLimit("/internal/v1/groups/:group_id/tables/:table_name/document-read"));
    try std.testing.expectEqual(@as(?usize, limits.max_document_read_body_bytes), publicPostBodyLimit("/internal/v1/groups/7/tables/docs/document-read"));
    try std.testing.expect(publicPostBodyLimit("/internal/v1/groups/7/tables/docs/document-read/extra") == null);
    try std.testing.expect(publicPostBodyLimit("/internal/v1/groups/7/tables/docs/query") == null);
}

test "privacy internal key codec rejects malformed base64 before dispatch" {
    const a = std.testing.allocator;
    for ([_][]const u8{ "!", "a" }) |bad| {
        const request = DocumentReadRequest{ .operation = .lookup, .key_base64 = bad };
        try std.testing.expectError(error.InvalidArgument, request.decodeKey(a));
    }
}

test "privacy document read combined envelope preserves key controls and rejects mixed selectors" {
    const a = std.testing.allocator;
    const limits = @import("antfly_public_limits");
    // Binary key plus percent-expanded control JSON travels in one body, not
    // an oversized request line or a conflicting second POST body.
    const query = "relational_integrity_jobs=%7B%22kind%22%3A%22observations%22%7D";
    const body = try DocumentReadRequest.encode(a, .lookup, "a\x00b", query, "");
    defer a.free(body);
    var parsed = try std.json.parseFromSlice(DocumentReadRequest, a, body, .{});
    defer parsed.deinit();
    try parsed.value.requireShape();
    const key = try parsed.value.decodeKey(a);
    defer a.free(key);
    try std.testing.expectEqualStrings("a\x00b", key);
    try std.testing.expectEqualStrings(query, parsed.value.query);
    try std.testing.expectError(error.InvalidArgument, DocumentReadRequest.encode(a, .manifest, "a", query, "artifact"));
    try std.testing.expectError(error.InvalidArgument, DocumentReadRequest.encode(a, .manifests, "a", "", "artifact"));
    try std.testing.expectError(error.InvalidArgument, DocumentReadRequest.encode(a, .lookup, "a", "", "artifact"));
    try std.testing.expect(limits.max_document_read_query_bytes >= 3 * @import("antfly_local_sources").storage_db_relational_integrity_contract.max_preparation_bytes + 8192);
    try std.testing.expect(limits.max_document_read_body_bytes >= std.base64.url_safe_no_pad.Encoder.calcSize(limits.max_internal_document_key_bytes) + 3 * @import("antfly_local_sources").storage_db_relational_integrity_contract.max_preparation_bytes + 8192);
}
