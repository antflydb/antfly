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

/// The caller already has the exact split key. Only its digest crosses
/// the control RPC so arbitrary binary keys cannot inflate the request.
pub const StatementSourceStep = struct {
    transition: u64,
    attempt: u64,
    destination: u64,
    boundary: [32]u8,
    kind: enum { prepare, start, acknowledge },

    pub fn keyDigest(key: []const u8) [32]u8 {
        var out: [32]u8 = undefined;
        std.crypto.hash.Blake3.hash(key, &out, .{});
        return out;
    }
};

pub const StatementBarrierGrant = struct {
    metadata_group: u64,
    incarnation: [32]u8,
    round: [32]u8,
    receiver: u64,
    activation: [32]u8,
    /// Derived from the checked transition, never from the caller.
    merge: bool,
};

pub const StatementSourceGrant = struct {
    metadata_group: u64,
    incarnation: [32]u8,
    record: [32]u8,
    generation: u64,
    source: u64,
    step: StatementSourceStep,
    activation: [32]u8,
};

/// A confirmation is a fresh read of the exact pending preparation. It
/// applies only to the current authenticated request and never replaces
/// the full plan needed for installation or replicated validation.
pub const StatementPreparationGrant = struct {
    metadata_group: u64,
    incarnation: [32]u8,
    table: u64,
    prepared_digest: [32]u8,

    pub const wire_limit = 1024;
};

pub const StatementPreparationReply = union(enum) {
    plan: @import("storage/statement_activation.zig").Intent,
    confirmed: StatementPreparationGrant,

    pub const plan_wire_limit = 4 * 1024 * 1024;
};

pub const StatementPreparationRequest = struct {
    table: u64,
    name: []const u8,
    digest: [32]u8,
    split_receiver: ?u64 = null,
    parent: ?enum { freeze, retire } = null,
    source_step: ?StatementSourceStep = null,
    barrier_round: ?[32]u8 = null,
    confirm: ?struct { metadata_group: u64, incarnation: [32]u8 } = null,

    pub fn validate(self: @This()) !void {
        if (self.confirm) |cached| {
            if (self.split_receiver != null or self.parent != null or self.source_step != null or self.barrier_round != null or
                cached.metadata_group == 0 or std.mem.allEqual(u8, &cached.incarnation, 0) or std.mem.allEqual(u8, &self.digest, 0))
                return error.InvalidTableTransitionFence;
        }
        if (self.barrier_round) |round| {
            if (self.parent != null or self.source_step != null or self.split_receiver == null or
                std.mem.allEqual(u8, &round, 0) or std.mem.allEqual(u8, &self.digest, 0)) return error.InvalidTableTransitionFence;
        }
        if (self.source_step) |step| {
            if (self.parent != null or self.split_receiver == null or self.split_receiver == step.destination or
                step.transition == 0 or step.attempt == 0 or step.destination == 0 or std.mem.allEqual(u8, &self.digest, 0))
                return error.InvalidTableTransitionFence;
        }
        if (self.split_receiver == 0 or (self.parent != null and
            (self.split_receiver == null or std.mem.allEqual(u8, &self.digest, 0)))) return error.InvalidTableTransitionFence;
        if (self.table == 0 or self.name.len == 0 or self.name.len > 1024 or
            !std.unicode.utf8ValidateSlice(self.name) or std.mem.indexOfScalar(u8, self.name, 0) != null)
            return error.InvalidTableTransitionFence;
    }
};

const StatementPin = @import("storage/statement_activation.zig").StatementPin;

fn statementJsonBytes(value: anytype) !usize {
    var buffer: [1024]u8 = undefined;
    var count = std.Io.Writer.Discarding.init(&buffer);
    try std.json.Stringify.value(value, .{}, &count.writer);
    return @intCast(count.fullCount());
}

pub const StatementParentReply = struct {
    donor: ?@import("storage/statement_activation.zig").Split.Donor = null,
    receiver: u64,
    descriptor_base64: []const u8,
    retirement: ?[32]u8 = null,

    pub fn encode(a: std.mem.Allocator, receiver: u64, bytes: []const u8, retirement: ?[32]u8, donor: @FieldType(@This(), "donor")) !@This() {
        if (bytes.len > StatementSplitReply.limit) return error.InvalidTableTransitionFence;
        var reply = @This(){ .receiver = receiver, .descriptor_base64 = "", .retirement = retirement, .donor = donor };
        // The donor URI has variable JSON escaping costs. Count only the
        // header and account for the unescaped base64 payload arithmetically
        // before allocating or transmitting the response.
        const size = std.base64.standard.Encoder.calcSize(bytes.len);
        if (try statementJsonBytes(reply) > StatementSplitReply.wire_limit - size) return error.InvalidTableTransitionFence;
        const encoded = try StatementSplitReply.encode(a, receiver, bytes, .{ .classical = @splat(0), .pq_id = @splat(0) });
        reply.descriptor_base64 = encoded.decision_base64;
        return reply;
    }

    pub fn decode(self: @This(), a: std.mem.Allocator, receiver: u64, retire: bool) ![]u8 {
        if ((self.retirement != null) != retire) return error.InvalidTableTransitionFence;
        const frame = StatementSplitReply{ .receiver = self.receiver, .decision_base64 = self.descriptor_base64, .parent_key = .{ .classical = @splat(0), .pq_id = @splat(0) } };
        return frame.decode(a, receiver);
    }
};

/// Successor decisions contain arbitrary binary partition keys. Bound decoded bytes
/// independently of JSON overhead and echo the receiver of this proof.
pub const StatementSplitReply = struct {
    receiver: u64,
    decision_base64: []const u8,
    parent_key: StatementPin,
    other_parent_key: ?StatementPin = null,

    const limit = 4 * 1024 * 1024;
    pub const wire_limit = std.base64.standard.Encoder.calcSize(limit) + 1024;

    pub fn encode(a: std.mem.Allocator, receiver: u64, bytes: []const u8, parent_key: StatementPin) !@This() {
        if (receiver == 0 or bytes.len == 0 or bytes.len > limit) return error.InvalidTableTransitionFence;
        const encoder = std.base64.standard.Encoder;
        const data = try a.alloc(u8, encoder.calcSize(bytes.len));
        return .{ .receiver = receiver, .decision_base64 = encoder.encode(data, bytes), .parent_key = parent_key };
    }

    pub fn decode(self: @This(), a: std.mem.Allocator, receiver: u64) ![]u8 {
        if (self.receiver != receiver or receiver == 0) return error.InvalidTableTransitionFence;
        const decoder = std.base64.standard.Decoder;
        const size = decoder.calcSizeForSlice(self.decision_base64) catch return error.InvalidTableTransitionFence;
        if (size == 0 or size > limit) return error.InvalidTableTransitionFence;
        const bytes = try a.alloc(u8, size);
        errdefer a.free(bytes);
        decoder.decode(bytes, self.decision_base64) catch return error.InvalidTableTransitionFence;
        return bytes;
    }
};

test "statement recovery confirmations bind only an exact pending plan" {
    const t = std.testing;
    var input = StatementPreparationRequest{ .name = "docs", .table = 1, .digest = @splat(1), .confirm = .{ .metadata_group = 2, .incarnation = @splat('1') } };
    try input.validate();
    input.split_receiver = 7;
    try t.expectError(error.InvalidTableTransitionFence, input.validate());
    input.split_receiver = null;
    input.confirm.?.metadata_group = 0;
    try t.expectError(error.InvalidTableTransitionFence, input.validate());
    const max = std.math.maxInt(u64);
    const grant = StatementPreparationGrant{ .metadata_group = max, .incarnation = @splat(255), .table = max, .prepared_digest = @splat(255) };
    try t.expect(try statementJsonBytes(grant) <= StatementPreparationGrant.wire_limit);

    // Exercise the largest integer fields and the optional QuePaxa roster
    // on every route. This is a wire-size bound, not an admissible cover.
    const activation = @import("storage/statement_activation.zig");
    const routes = try t.allocator.alloc(activation.Range, activation.evidence_pages.max_ranges);
    defer t.allocator.free(routes);
    @memset(routes, .{
        .group = max,
        .range = max,
        .shard = max,
        .bounds = @splat(255),
        .primary_root = std.math.maxInt(u128),
        .placement = .{ .node = max, .store = max, .replica = max, .version = max, .root = std.math.maxInt(u128) },
        .quepaxa = .{ .epoch = max, .application = max, .roster = @splat(255) },
    });
    const plan = activation.Intent{
        .metadata_group = max,
        .incarnation = @splat(255),
        .table = max,
        .generation = max,
        .definition = @splat(255),
        .baseline = max,
        .placement_epoch = max,
        .previous = @splat(255),
        .ranges = routes,
    };
    try t.expect(try statementJsonBytes(plan) <= StatementPreparationReply.plan_wire_limit);
}

test "statement split reply binds the receiver and distinguishes freeze from retirement" {
    const a = std.testing.allocator;
    var input = StatementPreparationRequest{ .name = "table", .table = 1, .digest = @splat(1), .parent = .freeze };
    try std.testing.expectError(error.InvalidTableTransitionFence, input.validate());
    input.split_receiver = 23;
    try input.validate();
    const bytes = [_]u8{ 255, 0, 33, 11 };
    for ([_]bool{ false, true }) |retire| {
        const reply = try StatementParentReply.encode(a, 23, &bytes, if (retire) @as([32]u8, @splat(1)) else null, null);
        defer a.free(reply.descriptor_base64);
        try std.testing.expectError(error.InvalidTableTransitionFence, reply.decode(a, 24, retire));
        try std.testing.expectError(error.InvalidTableTransitionFence, reply.decode(a, 23, !retire));
        const payload = try reply.decode(a, 23, retire);
        defer a.free(payload);
        try std.testing.expectEqualSlices(u8, &bytes, payload);
    }
}

test "statement split reply binds the receiver within the full JSON and base64 budget" {
    const t = std.testing;
    const a = t.allocator;
    const max = std.math.maxInt(u64);
    const pin = StatementPin{ .classical = @splat(255), .pq_id = @splat(255) };
    const raw = try a.alloc(u8, StatementSplitReply.limit);
    defer a.free(raw);
    @memset(raw, 255);
    {
        var reply = try StatementSplitReply.encode(a, max, raw, pin);
        defer a.free(reply.decision_base64);
        reply.other_parent_key = pin;
        try t.expect(try statementJsonBytes(reply) <= StatementSplitReply.wire_limit);
    }
    {
        const retire = try StatementParentReply.encode(a, max, raw, @as([32]u8, @splat(255)), null);
        defer a.free(retire.descriptor_base64);
        try t.expect(try statementJsonBytes(retire) <= StatementSplitReply.wire_limit);
    }
    const empty = StatementParentReply{ .receiver = max, .descriptor_base64 = "", .donor = .{ .uri = "", .key = pin } };
    const header = try statementJsonBytes(empty);
    const room = StatementSplitReply.wire_limit - std.base64.standard.Encoder.calcSize(raw.len) - header;
    var uri: [1024]u8 = @splat('a');
    try t.expect(room > 0 and room < uri.len);
    const exact = try StatementParentReply.encode(a, max, raw, null, .{ .uri = uri[0..room], .key = pin });
    defer a.free(exact.descriptor_base64);
    try t.expectEqual(StatementSplitReply.wire_limit, try statementJsonBytes(exact));
    // Even an unchanged URI length can cross the limit after escaping.
    uri[0] = '"';
    try t.expectError(error.InvalidTableTransitionFence, StatementParentReply.encode(t.failing_allocator, max, raw, null, .{ .uri = uri[0..room], .key = pin }));
}

test "statement split reply binds the receiver and preserves binary keys" {
    const a = std.testing.allocator;
    const raw = [_]u8{ 0, 255, 0x80, 0, 42 };
    var reply = try StatementSplitReply.encode(a, 3, &raw, .{ .classical = @splat(1), .pq_id = @splat(2) });
    const encoded = reply.decision_base64;
    defer a.free(encoded);
    const decoded = try reply.decode(a, 3);
    defer a.free(decoded);
    try std.testing.expectEqualSlices(u8, &raw, decoded);
    try std.testing.expectError(error.InvalidTableTransitionFence, reply.decode(a, 4));
    reply.decision_base64 = "....";
    try std.testing.expectError(error.InvalidTableTransitionFence, reply.decode(a, 3));
}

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
    pub const internal_statement_preparation = "/internal/v1/catalog/statement-preparation";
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

    // A small success body still needs space for the full refusal on
    // the wire. Keep the producer and the catalog client's limits in sync.
    pub const mutation_not_applied_message = "metadata mutation was superseded before application; retry on the current leader";
    pub const topology_command_too_large_message = "table topology exceeds the 3 MiB metadata command limit; reduce the initial shard count or table definition size";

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
