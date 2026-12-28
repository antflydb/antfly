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

//! Before-pin rewrite planning. Selection never reads rows; source admission
//! observations grant no mutation authority. The caller authorizes the entire
//! selected cohort before building and atomically persists plan plus job.
const std = @import("std");
const records = @import("antfly_local_sources").common_topology_records;
const DeploymentMode = @import("antfly_local_sources").common_config.DeploymentMode;
const tables_api = @import("tables.zig");
const metadata = @import("../metadata/table_manager.zig");
const stages = @import("../metadata/restore_staging.zig");
const source = @import("antfly_local_sources").storage_db_online_source_contract;
const wire = @import("antfly_local_sources").storage_db_online_merge_io_contract;
const topology = @import("antfly_local_sources").storage_db_relational_integrity_topology_contract;
const schema = @import("antfly_local_sources").schema_mod;

pub fn requested(raw: []const u8) !bool {
    if (raw.len == 0) return false;
    var parts = std.mem.splitScalar(u8, raw, '&');
    var result: ?bool = null;
    while (parts.next()) |part| {
        if (result != null) return error.InvalidSchemaUpdateRequest;
        if (std.mem.eql(u8, part, "rewrite=true")) result = true else if (std.mem.eql(u8, part, "rewrite=false")) result = false else return error.InvalidSchemaUpdateRequest;
    }
    return result orelse false;
}

pub const SelectionRoot = struct { name: []const u8, proposed: []const u8 = "" };
pub fn select(alloc: std.mem.Allocator, tables: []const records.TableRecord, table_name: []const u8, proposed: []const u8) ![]records.TableRecord {
    return selectMany(alloc, tables, &.{.{ .name = table_name, .proposed = proposed }});
}
pub fn selectMany(alloc: std.mem.Allocator, tables: []const records.TableRecord, roots: []const SelectionRoot) ![]records.TableRecord {
    if (roots.len == 0 or roots.len > 128) return error.TransactionTooLarge;
    var names: std.StringHashMapUnmanaged(usize) = .empty;
    defer names.deinit(alloc);
    for (tables, 0..) |table, index| {
        const entry = try names.getOrPut(alloc, table.name);
        if (entry.found_existing) return error.InvalidCatalogRecord;
        entry.value_ptr.* = index;
    }
    var proposed_by_table: std.AutoHashMapUnmanaged(usize, []const u8) = .empty;
    defer proposed_by_table.deinit(alloc);
    for (roots) |root| {
        const index = names.get(root.name) orelse return error.TableNotFound;
        if ((try proposed_by_table.getOrPut(alloc, index)).found_existing) return error.InvalidSchemaUpdateRequest;
        proposed_by_table.getPtr(index).?.* = root.proposed;
    }
    const chosen = try alloc.alloc(bool, tables.len);
    defer alloc.free(chosen);
    @memset(chosen, false);
    var roots_iter = proposed_by_table.keyIterator();
    while (roots_iter.next()) |index| chosen[index.*] = true;
    const Edge = struct { child: usize, parent: usize };
    var edges = std.ArrayList(Edge).empty;
    defer edges.deinit(alloc);
    var unbounded_graph_dependencies = false;
    for (tables, 0..) |table, child| {
        var indexes = try std.json.parseFromSlice(std.json.Value, alloc, table.indexes_json, .{});
        defer indexes.deinit();
        if (indexes.value != .object) return error.InvalidCreateTableRequest;
        for (indexes.value.object.values()) |index| {
            if (index == .object) if (index.object.get("type")) |kind| {
                if (kind == .string and std.mem.eql(u8, kind.string, "graph")) unbounded_graph_dependencies = true;
            };
        }
        for ([_][]const u8{ table.schema_json, table.read_schema_json, proposed_by_table.get(child) orelse "" }) |json| {
            if (json.len == 0) continue;
            var parsed = try schema.parseValidatedTableSchema(alloc, json);
            defer parsed.deinit(alloc);
            if (parsed.foreign_keys) |keys| for (keys.value) |fk| {
                const parent = names.get(fk.parent_table) orelse return error.ForeignKeyParentTableNotFound;
                try edges.append(alloc, .{ .child = child, .parent = parent });
            };
        }
    }
    // Row-authored graph identities have no complete schema dependency index.
    // Include the catalog rather than pretending a narrower cut is proven.
    if (unbounded_graph_dependencies) @memset(chosen, true) else {
        // Compile the undirected closure once. Repeated full edge sweeps
        // are quadratic on a reverse-ordered FK chain. The queue visits each
        // selected vertex and its adjacency once, regardless of catalog order.
        const counts = try alloc.alloc(usize, tables.len);
        defer alloc.free(counts);
        @memset(counts, 0);
        for (edges.items) |edge| {
            counts[edge.child] += 1;
            counts[edge.parent] += 1;
        }
        const offsets = try alloc.alloc(usize, tables.len + 1);
        defer alloc.free(offsets);
        offsets[0] = 0;
        for (counts, 0..) |count, i| offsets[i + 1] = offsets[i] + count;
        const next = try alloc.dupe(usize, offsets[0..tables.len]);
        defer alloc.free(next);
        const adjacent = try alloc.alloc(usize, offsets[tables.len]);
        defer alloc.free(adjacent);
        for (edges.items) |edge| {
            adjacent[next[edge.child]] = edge.parent;
            next[edge.child] += 1;
            adjacent[next[edge.parent]] = edge.child;
            next[edge.parent] += 1;
        }
        var queue: [128]usize = undefined;
        var length: usize = 0;
        roots_iter = proposed_by_table.keyIterator();
        while (roots_iter.next()) |index| {
            queue[length] = index.*;
            length += 1;
        }
        var head: usize = 0;
        while (head < length) : (head += 1) {
            const index = queue[head];
            for (adjacent[offsets[index]..offsets[index + 1]]) |other| {
                if (chosen[other]) continue;
                if (length == queue.len) return error.TransactionTooLarge;
                chosen[other] = true;
                queue[length] = other;
                length += 1;
            }
        }
    }
    var result = std.ArrayList(records.TableRecord).empty;
    errdefer result.deinit(alloc);
    for (tables, chosen) |table, included| if (included) {
        if (result.items.len == 128) return error.TransactionTooLarge;
        try result.append(alloc, table);
    };
    std.mem.sort(records.TableRecord, result.items, {}, struct {
        fn less(_: void, a: records.TableRecord, b: records.TableRecord) bool {
            return std.mem.lessThan(u8, a.name, b.name);
        }
    }.less);
    return result.toOwnedSlice(alloc);
}

fn identity(id: stages.Id, original: u64, ordinal: u64, domain: []const u8) u64 {
    var hash = std.crypto.hash.Blake3.init(.{});
    hash.update("antfly schema rewrite target v1");
    hash.update(domain);
    hash.update(&id);
    var numbers: [16]u8 = undefined;
    std.mem.writeInt(u64, numbers[0..8], original, .little);
    std.mem.writeInt(u64, numbers[8..16], ordinal, .little);
    hash.update(&numbers);
    var digest: [32]u8 = undefined;
    hash.final(&digest);
    return @import("antfly_local_sources").common_group_ids.dataGroupIdFromHash(std.mem.readInt(u64, digest[0..8], .little));
}

const SourceSchemas = struct {
    definitions: std.ArrayList([]const u8) = .empty,
    versions: std.ArrayList(u32) = .empty,
    bytes: usize = 0,

    fn add(self: *@This(), alloc: std.mem.Allocator, json: []const u8) !void {
        const limits = @import("antfly_local_sources").storage_db_relational_rewrite_contract;
        if (json.len == 0 or json.len > limits.max_schema_bytes) return error.RelationalRewriteBudgetExceeded;
        // Owners commonly expose the same complete archive. Deduplicate bytes
        // before compiling/parsing so fanout does not retain a schema parse per
        // owner in the request arena.
        for (self.definitions.items) |existing| if (std.mem.eql(u8, existing, json)) return;
        var parsed = try schema.parseValidatedTableSchema(alloc, json);
        defer parsed.deinit(alloc);
        for (self.versions.items, self.definitions.items) |version, existing| if (version == parsed.version) {
            // One numeric epoch must denote exactly one immutable public
            // definition across every source owner. Never substitute a current
            // layout for an older physical row's interpretation.
            if (!std.mem.eql(u8, existing, json)) return error.RestoreStagingScopeChanged;
            return;
        };
        if (self.definitions.items.len == limits.max_source_schemas or self.bytes +| json.len > limits.max_schema_bytes) return error.RelationalRewriteBudgetExceeded;
        try self.definitions.append(alloc, try alloc.dupe(u8, json));
        try self.versions.append(alloc, parsed.version);
        self.bytes += json.len;
    }
};

/// `alloc` is a request arena. `observer.readFacts(table, request)` performs a
/// leader-fenced read only. No source pins, parent schema writes, or hidden
/// roots may be created until the returned plan is atomically admitted.
pub fn build(alloc: std.mem.Allocator, id: stages.Id, selected: []const records.TableRecord, all_ranges: []const records.RangeRecord, table_name: []const u8, proposed: []const u8, observer: anytype, deployment: DeploymentMode) !stages.Plan {
    return buildWithPolicies(alloc, id, selected, all_ranges, table_name, proposed, observer, .{}, deployment);
}

pub fn buildWithPolicies(alloc: std.mem.Allocator, id: stages.Id, selected: []const records.TableRecord, all_ranges: []const records.RangeRecord, table_name: []const u8, proposed: []const u8, observer: anytype, policies: @import("antfly_local_sources").storage_db_relational_row_transform.Policies, deployment: DeploymentMode) !stages.Plan {
    return buildWithPoliciesAndConstraintNameGuard(alloc, id, selected, all_ranges, table_name, proposed, observer, policies, null, deployment);
}

pub fn buildWithPoliciesAndConstraintNameGuard(alloc: std.mem.Allocator, id: stages.Id, selected: []const records.TableRecord, all_ranges: []const records.RangeRecord, table_name: []const u8, proposed: []const u8, observer: anytype, policies: @import("antfly_local_sources").storage_db_relational_row_transform.Policies, guard: ?@import("antfly_local_sources").system_catalog_domain.RelationMutationGuard, deployment: DeploymentMode) !stages.Plan {
    return buildGuarded(alloc, id, selected, all_ranges, table_name, proposed, observer, policies, null, guard, deployment);
}

pub fn buildBound(alloc: std.mem.Allocator, id: stages.Id, selected: []const records.TableRecord, all_ranges: []const records.RangeRecord, table_name: []const u8, proposed: []const u8, observer: anytype, policies: @import("antfly_local_sources").storage_db_relational_row_transform.Policies, expected_incarnation: ?[32]u8, deployment: DeploymentMode) !stages.Plan {
    return buildGuarded(alloc, id, selected, all_ranges, table_name, proposed, observer, policies, expected_incarnation, null, deployment);
}

pub fn buildGuarded(alloc: std.mem.Allocator, id: stages.Id, selected: []const records.TableRecord, all_ranges: []const records.RangeRecord, table_name: []const u8, proposed: []const u8, observer: anytype, policies: @import("antfly_local_sources").storage_db_relational_row_transform.Policies, expected_incarnation: ?[32]u8, guard: ?@import("antfly_local_sources").system_catalog_domain.RelationMutationGuard, deployment: DeploymentMode) !stages.Plan {
    // Source ownership must stay fixed throughout the rewrite cohort. Check
    // every member before issuing any source reads or admitting a durable job.
    for (selected) |table| if (table.storage_migration != null) return error.TableTransitionActive;
    const current = for (selected) |table| {
        if (std.mem.eql(u8, table.name, table_name)) break table;
    } else return error.TableNotFound;
    var owned_support = try @import("relational_witness_ddl.zig").prepare(alloc, selected, table_name, proposed, current.schema_json);
    defer owned_support.deinit();
    const replacements = try alloc.alloc(Replacement, 1 + owned_support.parents.len);
    defer alloc.free(replacements);
    replacements[0] = .{ .table_id = current.table_id, .schema_json = owned_support.schema_json, .policies = policies };
    for (owned_support.parents, replacements[1..]) |parent, *replacement| replacement.* = .{ .table_id = parent.before.table_id, .schema_json = parent.after.schema_json, .indexes_json = parent.after.indexes_json };
    return buildReplacementsBound(alloc, id, selected, all_ranges, replacements, observer, guard, expected_incarnation, deployment);
}

/// Several schema postimages share one source cut, rewrite job and atomic
/// publication. Unchanged dependency-cohort members retain their declarations.
/// This is a producer primitive, never independent publication authority.
pub const SourceObserver = struct {
    server: *@import("http_server.zig").ApiHttpServer,
    context: @import("antfly_local_sources").api_operation.RequestContext,
    facts: ?std.json.Parsed(wire.AdmissionFacts) = null,
    pub fn deinit(self: *@This()) void {
        if (self.facts) |*parsed| parsed.deinit();
        self.facts = null;
    }
    pub fn readFacts(self: *@This(), table: []const u8, request: wire.Request) !wire.AdmissionFacts {
        try self.context.ensureActive();
        const a = self.server.alloc;
        const raw = try self.server.executeRewriteSource(a, table, request, self.context);
        defer a.free(raw);
        std.debug.assert(self.facts == null);
        var parsed = try std.json.parseFromSlice(wire.AdmissionFacts, a, raw, .{ .allocate = .alloc_always });
        errdefer parsed.deinit();
        const facts = parsed.value;
        const limits = @import("antfly_local_sources").storage_db_relational_rewrite_contract;
        if (facts.source_schemas.len > limits.max_source_schemas) return error.RelationalRewriteBudgetExceeded;
        var size: usize = 0;
        for (facts.source_schemas) |definition| {
            size +|= definition.len;
            if (size > limits.max_schema_bytes) return error.RelationalRewriteBudgetExceeded;
        }
        self.facts = parsed;
        return facts;
    }
    pub fn releaseFacts(self: *@This(), _: wire.AdmissionFacts) void {
        self.deinit();
    }
};
pub const Replacement = struct {
    table_id: u64,
    schema_json: []const u8,
    indexes_json: ?[]const u8 = null,
    policies: @import("antfly_local_sources").storage_db_relational_row_transform.Policies = .{},
};
pub fn buildReplacements(alloc: std.mem.Allocator, id: stages.Id, selected: []const records.TableRecord, all_ranges: []const records.RangeRecord, replacements: []const Replacement, observer: anytype, guard: ?@import("antfly_local_sources").system_catalog_domain.RelationMutationGuard, deployment: DeploymentMode) !stages.Plan {
    return buildReplacementsBound(alloc, id, selected, all_ranges, replacements, observer, guard, null, deployment);
}

fn buildReplacementsBound(alloc: std.mem.Allocator, id: stages.Id, selected: []const records.TableRecord, all_ranges: []const records.RangeRecord, replacements: []const Replacement, observer: anytype, guard: ?@import("antfly_local_sources").system_catalog_domain.RelationMutationGuard, expected_incarnation: ?[32]u8, deployment: DeploymentMode) !stages.Plan {
    if (selected.len == 0 or selected.len > 128 or replacements.len == 0 or replacements.len > selected.len) return error.InvalidSchemaUpdateRequest;
    // Validate the complete replacement directory before any source read.
    var directory: std.AutoHashMapUnmanaged(u64, Replacement) = .empty;
    defer directory.deinit(alloc);
    for (replacements) |replacement| {
        if (replacement.table_id == 0 or replacement.schema_json.len == 0 or (try directory.getOrPut(alloc, replacement.table_id)).found_existing) return error.InvalidSchemaUpdateRequest;
        directory.getPtr(replacement.table_id).?.* = replacement;
        const present = for (selected) |table| {
            if (table.table_id == replacement.table_id) break true;
        } else false;
        if (!present) return error.TableNotFound;
    }
    for (selected) |table| if (table.storage_migration != null) return error.TableTransitionActive;
    const targets = try alloc.alloc(stages.Target, selected.len);
    var range_count: usize = 0;
    var handoff_entries: usize = 0;
    var schema_bytes: usize = 0;
    for (selected, targets) |before, *target| {
        if (before.relational_retirement_json.len != 0 or before.restore_backup_id.len != 0) return error.TableTransitionActive;
        const replacement = directory.get(before.table_id);
        var table = if (replacement) |candidate| changed: {
            // Artifact postimages, when supplied by a validated producer,
            // participate in normal schema/index namespace validation too.
            var source_record = before;
            if (candidate.indexes_json) |indexes| source_record.indexes_json = indexes;
            break :changed try tables_api.prepareSchemaRewriteRecord(alloc, &source_record, candidate.schema_json);
        } else try metadata.cloneTable(alloc, before);
        var parsed = try schema.parseValidatedTableSchema(alloc, tables_api.effectiveSchemaJson(table.schema_json));
        defer parsed.deinit(alloc);
        const document = parsed.storage_mode == .document;
        if (document and replacement != null) return error.InvalidSchemaUpdateRequest;
        const active = try alloc.dupe(u8, tables_api.effectiveSchemaJson(before.schema_json));
        const read = before.read_schema_json;
        var source_manifest: SourceSchemas = .{};
        try source_manifest.add(alloc, active);
        if (read.len != 0) try source_manifest.add(alloc, read);
        if (document) {
            table.schema_json = active;
        } else {
            table.read_schema_json = "";
        }
        const table_id = identity(id, before.table_id, 0, "table");
        var original_ranges = std.ArrayList(records.RangeRecord).empty;
        for (all_ranges) |range| if (range.table_id == before.table_id) try original_ranges.append(alloc, try metadata.cloneRange(alloc, range));
        metadata.sortKeyspaceRanges(records.RangeRecord, original_ranges.items);
        if (original_ranges.items.len == 0) return error.TableTransitionActive;
        range_count += original_ranges.items.len;
        if (range_count > 4096) return error.TransactionTooLarge;
        const ranges = try alloc.alloc(records.RangeRecord, original_ranges.items.len);
        const scopes = try alloc.alloc(source.Scope, ranges.len);
        const fences = try alloc.alloc(topology.Fence, ranges.len);
        const handoffs = try alloc.alloc(stages.GenerationHandoffRange, ranges.len);
        for (original_ranges.items, ranges, scopes, fences, handoffs, 0..) |original, *range, *scope, *fence, *handoff, ordinal| {
            const group = identity(id, before.table_id, ordinal, "group");
            range.* = .{ .table_id = table_id, .group_id = group, .range_id = group, .doc_identity_shard_id = group, .doc_identity_range_id = group, .start_key = original.start_key, .end_key = original.end_key };
            scope.* = .{ .fence = .{ .role = .rewrite_source, .transition_id = std.mem.readInt(u64, id[0..8], .little), .attempt = 0, .admission_epoch = 0, .owner_group_id = original.group_id, .peer_group_id = group, .namespace = .{ .table_id = before.table_id, .shard_id = metadata.rangeDocIdentityShardId(original), .range_id = metadata.rangeDocIdentityRangeId(original) }, .catalog_digest = @splat(0) }, .receiver_namespace = .{ .table_id = table_id, .shard_id = group, .range_id = group }, .consumer_epoch = 0, .copy_attempt = .{} };
            const facts: wire.AdmissionFacts = try observer.readFacts(before.name, .{ .scope = scope.*, .operation = .{ .admission = .donor } });
            defer if (@hasDecl(@TypeOf(observer.*), "releaseFacts")) observer.releaseFacts(facts);
            if (!facts.eligible) return error.UnsupportedRestoreSource;
            if (!facts.namespace.eql(scope.fence.namespace)) return error.TableGenerationChanged;
            if (!document) {
                if (facts.source_schemas.len == 0) return error.UnknownSchemaVersion;
                for (facts.source_schemas) |definition| try source_manifest.add(alloc, definition);
            }
            scope.fence.attempt = std.mem.readInt(u64, id[8..16], .little);
            scope.fence.admission_epoch = facts.next_topology_epoch;
            scope.fence.catalog_digest = facts.catalog_digest;
            scope.authority = facts.authority;
            scope.consumer_epoch = facts.next_consumer_epoch;
            scope.copy_attempt = .{ .donor_term = facts.donor_term, .sequence = facts.next_copy_sequence };
            try scope.validate();
            fence.* = scope.fence;
            const summary = facts.generation_handoff orelse return error.RestoreSourceProofMissing;
            if (summary.admissions.len > @import("antfly_local_sources").storage_portable_backup.max_source_generation_admissions)
                return error.TransactionTooLarge;
            handoff_entries += summary.admissions.len;
            if (handoff_entries > 4096) return error.TransactionTooLarge;
            if (!summary.namespace.eql(scope.fence.namespace) or summary.intent != null or summary.seal != null)
                return error.TableTransitionActive;
            // The observer owns its decoded RPC response. Retain only a
            // bounded independent proof projection in the admitted plan.
            const entries = try alloc.dupe(@import("antfly_local_sources").storage_portable_backup.SourceGenerationAdmissionSummaryEntry, summary.admissions);
            for (entries) |*entry| {
                entry.child_table_name = try alloc.dupe(u8, entry.child_table_name);
                entry.constraint_name = try alloc.dupe(u8, entry.constraint_name);
            }
            handoff.* = .{ .source_group_id = original.group_id, .target_group_id = group, .source_namespace = summary.namespace, .admissions = entries, .admissions_digest = summary.admissions_digest, .retired_digest = summary.retired_digest, .retired_count = summary.retired_count };
        }
        const source_schemas = source_manifest.definitions.items;
        schema_bytes +|= source_manifest.bytes +| table.schema_json.len +| table.read_schema_json.len +| table.indexes_json.len;
        if (schema_bytes > @import("antfly_local_sources").storage_db_relational_rewrite_contract.max_schema_bytes) return error.RelationalRewriteBudgetExceeded;
        const target_policies: @import("antfly_local_sources").storage_db_relational_row_transform.Policies = if (replacement) |candidate| candidate.policies else .{};
        var programs = if (document)
            try @import("antfly_local_sources").storage_db_relational_rewrite_program.ProgramSet.initDocumentPreservationWithRead(alloc, active, read)
        else
            try @import("antfly_local_sources").storage_db_relational_rewrite_program.ProgramSet.init(alloc, source_schemas, table.schema_json, target_policies);
        defer programs.deinit();
        table.table_id = table_id;
        table.min_ranges = @intCast(ranges.len);
        target.* = .{ .source_table_id = before.table_id, .table = table, .ranges = ranges, .generation_handoffs = handoffs, .attribute_renames = target_policies.attribute_renames, .rewrite = .{ .version = if (target_policies.default_clock_micros != null) 4 else if (target_policies.column_transforms.len == 0) 2 else 3, .preserve_document = document, .default_columns = target_policies.default_columns, .default_clock_micros = target_policies.default_clock_micros, .allow_column_drops = !document and target_policies.dropped_columns == .allow, .expression_schema = target_policies.expression_schema, .column_transforms = target_policies.column_transforms, .source_schemas = source_schemas, .target_schema = table.schema_json, .target_read_schema = if (document) table.read_schema_json else "", .program_digest = programs.identity }, .rewrite_sources = scopes, .replace = .{ .table = try metadata.cloneTable(alloc, before), .ranges = original_ranges.items, .fences = fences } };
        // Only the predecessor retains its installed timeline. Bind the
        // new table's requirement before computing the rewrite identity.
        target.table.statement_timeline = null;
        target.table.requires_statement_timeline = !deployment.isStandalone() and try target.documentTimeline(&parsed);
    }
    try stages.prepareEmptyGenerationHandoffMappingsAlloc(alloc, targets);
    var result: stages.Plan = .{ .id = id, .expected_incarnation = expected_incarnation, .cohort_digest = @splat(0), .targets = targets, .preparing_sources = true, .constraint_name_guard = if (guard) |value| try value.clone(alloc) else null };
    result.cohort_digest = try result.rewriteIntentDigest(alloc);
    try result.validate(alloc);
    return result;
}

test "distributed txn rewrite admission closes current and historical dependencies before any pin" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const alloc = arena.allocator();
    const parent =
        \\{"version":1,"storage_mode":"relational","default_type":"row","unique_constraints":[{"name":"pk","columns":["id"]}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"},"x":{"type":"integer"}},"additionalProperties":false}}}}
    ;
    const child =
        \\{"version":1,"storage_mode":"relational","default_type":"row","unique_constraints":[{"name":"pk","columns":["id"]}],"foreign_keys":[{"name":"fk","child_columns":["id"],"parent_table":"parents","parent_columns":["id"]}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"}},"additionalProperties":false}}}}
    ;
    const grandchild = try std.mem.replaceOwned(u8, alloc, child, "\"parents\"", "\"children\"");
    const proposed = try std.mem.replaceOwned(u8, alloc, parent, "\"unique_constraints\":", "\"generated_columns\":[{\"column\":\"id\",\"expression\":{\"op\":\"column\",\"column\":\"x\"}}],\"unique_constraints\":");
    var tables = [_]records.TableRecord{
        .{ .table_id = 10, .name = "parents", .schema_json = parent },
        .{ .table_id = 11, .name = "children", .schema_json = child },
        .{ .table_id = 12, .name = "historical", .schema_json = parent, .read_schema_json = grandchild },
        .{ .table_id = 13, .name = "documents" },
    };
    const selected = try select(alloc, &tables, "parents", proposed);
    try std.testing.expectEqual(@as(usize, 3), selected.len);
    // Historical dependency expands closure even when absent from the active
    // schema. The build fixture below uses distinct schema versions as rows do.
    tables[2].read_schema_json = try std.mem.replaceOwned(u8, alloc, grandchild, "\"version\":1", "\"version\":0");
    const cohort = try select(alloc, &tables, "parents", proposed);
    const ranges = [_]records.RangeRecord{
        .{ .table_id = 10, .group_id = 301, .start_key = "" },
        .{ .table_id = 11, .group_id = 302, .start_key = "" },
        .{ .table_id = 12, .group_id = 303, .start_key = "" },
        .{ .table_id = 13, .group_id = 304, .start_key = "" },
    };
    const Observer = struct {
        calls: usize = 0,
        released: usize = 0,
        eligible: bool = true,
        tables: []const records.TableRecord,
        alloc: std.mem.Allocator,
        one_schema: [1][]const u8 = undefined,
        entries: [1]@import("antfly_local_sources").storage_portable_backup.SourceGenerationAdmissionSummaryEntry = undefined,
        fn readFacts(self: *@This(), name: []const u8, request: wire.Request) !wire.AdmissionFacts {
            try request.validate();
            self.calls += 1;
            self.one_schema[0] = for (self.tables) |table| {
                if (std.mem.eql(u8, table.name, name)) break tables_api.effectiveSchemaJson(table.schema_json);
            } else return error.TableNotFound;
            const admissions = if (std.mem.eql(u8, name, "parents")) entries: {
                const before = self.tables[1];
                self.entries[0] = .{ .child_table_id = before.table_id, .child_table_name = before.name, .constraint_name = "fk", .active_generation = try stages.plannedForeignGeneration(self.alloc, .{ .source_table_id = before.table_id, .table = before, .ranges = &.{} }, "fk"), .source_scope_digest = @splat(3) };
                break :entries self.entries[0..];
            } else self.entries[0..0];
            return .{ .namespace = request.scope.fence.namespace, .eligible = self.eligible, .source_schemas = &self.one_schema, .generation_handoff = .{ .namespace = request.scope.fence.namespace, .admissions = admissions, .admissions_digest = try @import("antfly_local_sources").storage_portable_backup.sourceGenerationAdmissionSummaryDigest(request.scope.fence.namespace, admissions), .retired_digest = @splat(7), .retired_count = 0, .intent = null, .seal = null }, .catalog_digest = @splat(5), .next_topology_epoch = 1, .next_consumer_epoch = 1, .donor_term = 1, .next_copy_sequence = 1 };
        }
        pub fn releaseFacts(self: *@This(), _: wire.AdmissionFacts) void {
            self.released += 1;
        }
    };
    var observer = Observer{ .tables = &tables, .alloc = alloc };
    const plan = try build(alloc, try stages.idForAttempt(19, 1), cohort, &ranges, "parents", proposed, &observer, .distributed);
    try std.testing.expect(plan.preparing_sources);

    try std.testing.expectEqual(@as(usize, 3), observer.calls);
    try std.testing.expectEqual(observer.calls, observer.released);
    const root_after = for (plan.targets) |target| {
        if (target.source_table_id == 10) break target.table.schema_json;
    } else return error.TestUnexpectedResult;
    const child_after = try std.mem.replaceOwned(u8, alloc, tables[1].schema_json, "\"foreign_keys\":[{\"name\":\"fk\",\"child_columns\":[\"id\"],\"parent_table\":\"parents\",\"parent_columns\":[\"id\"]}]", "\"foreign_keys\":[]");
    const many = [_]Replacement{ .{ .table_id = 10, .schema_json = root_after }, .{ .table_id = 11, .schema_json = child_after } };
    const coordinated = try buildReplacements(alloc, plan.id, cohort, &ranges, &many, &observer, null, .distributed);
    for (coordinated.targets) |target| if (target.source_table_id == 11) {
        var child_schema = try schema.parseValidatedTableSchema(alloc, target.table.schema_json);
        defer child_schema.deinit(alloc);
        try std.testing.expect(child_schema.foreign_keys == null or child_schema.foreign_keys.?.value.len == 0);
    };
    const before_invalid = observer.calls;
    try std.testing.expectError(error.InvalidSchemaUpdateRequest, buildReplacements(alloc, plan.id, cohort, &ranges, &.{ many[0], many[0] }, &observer, null, .distributed));
    try std.testing.expectEqual(before_invalid, observer.calls);
    const proposed_with_defaults = try std.mem.replaceOwned(u8, alloc, proposed, "\"generated_columns\":", "\"column_defaults\":[{\"column\":\"x\",\"expression\":{\"op\":\"literal\",\"type\":\"integer\",\"value\":9}}],\"generated_columns\":");
    const with_defaults = try buildWithPolicies(alloc, plan.id, cohort, &ranges, "parents", proposed_with_defaults, &observer, .{ .default_columns = &.{"x"} }, .distributed);
    for (with_defaults.targets) |target| {
        try std.testing.expectEqual(target.source_table_id == 10, target.rewrite.?.default_columns.len != 0);
        var bound = try @import("antfly_local_sources").storage_db_relational_rewrite_program.ProgramSet.initIntent(alloc, target.rewrite.?);
        defer bound.deinit();
    }
    const migrating = try alloc.dupe(records.TableRecord, cohort);
    migrating[migrating.len - 1].storage_migration = .{ .request = .{ .job_id = "vectors", .mode = .online } };
    const calls_before_migration = observer.calls;
    try std.testing.expectError(error.TableTransitionActive, build(alloc, plan.id, migrating, &ranges, "parents", proposed, &observer, .distributed));
    try std.testing.expectEqual(calls_before_migration, observer.calls);
    for (plan.targets) |target| {
        try std.testing.expect(target.replace != null);
        try std.testing.expectEqual(@as(usize, 0), target.source_artifacts.len);
        try std.testing.expectEqual(@as(usize, 1), target.rewrite_sources.len);
        try std.testing.expect(target.rewrite_sources[0].fence.eql(target.replace.?.fences[0]));
    }
    // Frozen live source-copy artifacts retain their own authenticated proof,
    // not the accepted-generation records of a repository backup. Historical
    // FK schemas must remain valid through this transition as well.
    var frozen = plan;
    const frozen_targets = try alloc.dupe(stages.Target, plan.targets);
    frozen.targets = frozen_targets;
    frozen.preparing_sources = false;
    frozen.cohort_digest = @splat(9);
    for (frozen_targets) |*target| {
        const scope = target.rewrite_sources[0];
        const artifacts = try alloc.alloc(stages.SourceArtifact, 1);
        artifacts[0] = .{
            .target_group_id = scope.fence.peer_group_id,
            .source_namespace = scope.fence.namespace,
            .format = .portable,
            .snapshot_path = "source.afb2",
            .artifact_size_bytes = 100,
            .artifact_sha256 = @splat(5),
            .rewrite = .{ .program_digest = target.rewrite.?.program_digest, .retained_pin = scope.pin(), .snapshot_certificate = @splat(5), .retained_epoch = scope.consumer_epoch, .retained_start = 1, .source_applied_index = 20, .source_scope = scope },
        };
        target.source_artifacts = artifacts;
    }
    try frozen.validate(alloc);
    const frozen_digest = try frozen.digest(alloc);
    for (frozen.targets) |target| {
        const descriptor = try stages.ownerBootstrapForRangeIndex(alloc, frozen, frozen_digest, target, 0);
        try std.testing.expect(!descriptor.scope.empty_generation);
        try std.testing.expect(descriptor.empty_generation_handoff != null);
        const mapped = (try stages.mappedEmptyGenerationHandoffForGroup(alloc, frozen, frozen_digest, target.ranges[0].group_id)).?;
        try std.testing.expectEqual(mapped.expected_receipt_digest, descriptor.empty_generation_handoff.?.expected_install_receipt_digest);
    }
    const pinned_handoffs = frozen_targets[0].generation_handoffs;
    frozen_targets[0].generation_handoffs = &.{};
    try std.testing.expectError(error.RestoreSourceProofMissing, frozen.validate(alloc));
    frozen_targets[0].generation_handoffs = pinned_handoffs;
    var removed = frozen;
    const removed_targets = try alloc.dupe(stages.Target, frozen_targets);
    removed.targets = removed_targets;
    for (removed_targets) |*target| if (target.source_table_id == 11) {
        target.table.schema_json = parent;
        target.rewrite.?.target_schema = parent;
    };
    try stages.prepareEmptyGenerationHandoffMappingsAlloc(alloc, removed_targets);
    try removed.validate(alloc);
    for (removed_targets) |target| if (target.source_table_id == 10) {
        // Removing the declaration retires its old authority. Its complete
        // source proof survives, but no acceptance is installed on the new
        // parent namespace for that removed FK.
        try std.testing.expectEqual(@as(usize, 1), target.generation_handoffs[0].admissions.len);
        try std.testing.expectEqual(@as(usize, 0), target.generation_handoffs[0].mappings.len);
    };
    const unbound = try alloc.dupe(stages.SourceArtifact, frozen.targets[0].source_artifacts);
    unbound[0].rewrite = null;
    frozen_targets[0].source_artifacts = unbound;
    try std.testing.expectError(error.InvalidRestoreStaging, frozen.validate(alloc));
    observer.eligible = false;
    try std.testing.expectError(error.UnsupportedRestoreSource, build(alloc, plan.id, cohort, &ranges, "parents", proposed, &observer, .distributed));
    try std.testing.expectEqual(observer.calls, observer.released);
    tables[3].indexes_json = "{\"graph\":{\"type\":\"graph\"}}";
    // A graph dependency includes an unchanged document table in the same
    // rewrite as the SQL tables. Only the replacement gets a new identity.
    observer.eligible = true;
    const incarnation: [32]u8 = @splat('a');
    tables[3].schema_json = tables_api.default_schema_json;
    tables[3].requires_statement_timeline = true;
    tables[3].statement_timeline = try records.TableRecord.StatementTimeline.derive(incarnation, tables[3].table_id, 1);
    const expanded = try select(alloc, &tables, "parents", proposed);
    try std.testing.expectEqual(@as(usize, 4), expanded.len);
    const mixed = try buildBound(alloc, plan.id, expanded, &ranges, "parents", proposed, &observer, .{}, incarnation, .distributed);
    try mixed.requireDistributedTimelines(alloc);
    try std.testing.expectEqualDeep(mixed.cohort_digest, try mixed.rewriteIntentDigest(alloc));
    var altered = mixed;
    const copies = try alloc.dupe(stages.Target, mixed.targets);
    altered.targets = copies;
    const document = for (copies) |*target| {
        if (target.rewrite.?.preserve_document) break target;
    } else return error.TestUnexpectedResult;
    try std.testing.expect(document.table.table_id != tables[3].table_id);
    try std.testing.expectEqualDeep(tables[3].statement_timeline, document.replace.?.table.statement_timeline);
    try std.testing.expect(document.table.awaitingStatementTimeline());
    document.table.requires_statement_timeline = false;
    try std.testing.expectError(error.InvalidRestoreStaging, altered.requireDistributedTimelines(alloc));
    try std.testing.expect(!std.meta.eql(mixed.cohort_digest, try altered.rewriteIntentDigest(alloc)));
    document.table.requires_statement_timeline = true;
    document.table.statement_timeline = tables[3].statement_timeline;
    try std.testing.expectError(error.InvalidRestoreStaging, altered.requireDistributedTimelines(alloc));

    // An unmarked source cannot choose the policy of its replacement.
    tables[3].statement_timeline = null;
    tables[3].requires_statement_timeline = false;
    for ([_]DeploymentMode{ .distributed, .standalone }) |mode| {
        const fresh = try build(alloc, plan.id, &tables, &ranges, "parents", proposed, &observer, mode);
        for (fresh.targets) |target| {
            try std.testing.expect(target.table.statement_timeline == null);
            try std.testing.expectEqual(mode == .distributed and target.source_table_id == tables[3].table_id, target.table.requires_statement_timeline);
        }
    }
    try std.testing.expectEqual(observer.calls, observer.released);
    try std.testing.expect(try requested("rewrite=true"));
    try std.testing.expect(!try requested("rewrite=false"));
    try std.testing.expectError(error.InvalidSchemaUpdateRequest, requested("rewrite=true&rewrite=false"));
}

test "distributed txn rewrite admission binds bounded immutable historical schemas across owners" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const alloc = arena.allocator();
    const definition =
        \\{"version":2,"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"}},"additionalProperties":false}}}}
    ;
    const historical = try std.mem.replaceOwned(u8, alloc, definition, "\"version\":2", "\"version\":1");
    var unioned: SourceSchemas = .{};
    try unioned.add(alloc, definition);
    try unioned.add(alloc, historical);
    try unioned.add(alloc, historical);
    try std.testing.expectEqual(@as(usize, 2), unioned.definitions.items.len);
    try std.testing.expectEqualSlices(u32, &.{ 2, 1 }, unioned.versions.items);
    const conflicting = try std.mem.replaceOwned(u8, alloc, historical, "\"integer\"", "\"string\"");
    try std.testing.expectError(error.RestoreStagingScopeChanged, unioned.add(alloc, conflicting));
    const target = try std.mem.replaceOwned(u8, alloc, definition, "\"version\":2", "\"version\":3");
    var programs = try @import("antfly_local_sources").storage_db_relational_rewrite_program.ProgramSet.init(alloc, unioned.definitions.items, target, .{});
    defer programs.deinit();
    try std.testing.expectEqual(@as(usize, 2), programs.programs.len);
    const oversized = try alloc.alloc(u8, @import("antfly_local_sources").storage_db_relational_rewrite_contract.max_schema_bytes + 1);
    try std.testing.expectError(error.RelationalRewriteBudgetExceeded, unioned.add(alloc, oversized));
    unioned.bytes = @import("antfly_local_sources").storage_db_relational_rewrite_contract.max_schema_bytes;
    try std.testing.expectError(error.RelationalRewriteBudgetExceeded, unioned.add(alloc, target));
}

/// Bind identity sequences and recompile exactly the programs that will run in
/// staging. All rewrite producers use this before immutable intent admission.
pub fn bindSequenceHandoffs(server: *@import("http_server.zig").ApiHttpServer, alloc: std.mem.Allocator, context: @import("antfly_local_sources").api_operation.RequestContext, plan: *stages.Plan) !void {
    var sequence_context = context;
    sequence_context.setting_admin = true;
    const sequence_bytes = try server.source.systemCatalog(alloc, sequence_context, .{ .sql_column_sequence_handoffs = .{ .targets = plan.targets, .restart = false } });
    const targets = try std.json.parseFromSliceLeaky([]@import("../metadata/restore_staging.zig").Target, alloc, sequence_bytes, .{});
    for (targets) |*target| {
        if (target.rewrite == null) {
            if (target.sequence_handoffs.len != 0) return error.InvalidRestoreStaging;
            continue;
        }
        const rewrite = &target.rewrite.?;
        // Ordered type retirement checks the final reader requirements after
        // dropping the retained schema and rebinding sequence defaults.
        if (plan.type_retirement != null)
            target.table.schema_reader_requirements = try schema.readerRequirementsForDefinitions(alloc, target.table.schema_json, target.table.read_schema_json);
        // Borrowed defaults need new attribute references even when no owned
        // counter moves. Seal the exact native-bound schema in that case too.
        if (std.mem.eql(u8, rewrite.target_schema, target.table.schema_json)) continue;
        var programs = if (rewrite.preserve_document)
            try @import("antfly_local_sources").storage_db_relational_rewrite_program.ProgramSet.initDocumentPreservationWithRead(alloc, target.table.schema_json, target.table.read_schema_json)
        else
            try @import("antfly_local_sources").storage_db_relational_rewrite_program.ProgramSet.init(alloc, rewrite.source_schemas, target.table.schema_json, .{
                .default_columns = rewrite.default_columns,
                .default_clock_micros = rewrite.default_clock_micros,
                .dropped_columns = if (rewrite.allow_column_drops) .allow else .reject,
                .expression_schema = rewrite.expression_schema,
                .column_transforms = rewrite.column_transforms,
            });
        defer programs.deinit();
        target.rewrite.?.target_schema = target.table.schema_json;
        target.rewrite.?.program_digest = programs.identity;
    }
    plan.targets = targets;
    try @import("../metadata/restore_staging.zig").prepareEmptyGenerationHandoffMappingsAlloc(alloc, targets);
    plan.cohort_digest = try plan.rewriteIntentDigest(alloc);
    try plan.validate(alloc);
}
