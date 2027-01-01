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

//! Durable child-FK schema publication. The owner request carries only a plan
//! identity; a parent/child owner fetches this metadata record at read-index
//! and verifies its own exact fenced descriptor before applying Raft control.
const std = @import("std");
const stable_sort = @import("antfly_local_sources").common_stable_sort;
const record_reader = @import("antfly-json").records;
const records = @import("antfly_local_sources").common_topology_records;
const topology = @import("antfly_local_sources").storage_db_relational_integrity_topology_contract;
const integrity = @import("antfly_local_sources").storage_db_relational_integrity_contract;
const integrity_catalog = @import("antfly_local_sources").storage_db_relational_integrity_catalog;
const table_manager = @import("table_manager.zig");

pub const Id = [16]u8;
pub const Digest = [32]u8;
pub const max_owners = 4096;
pub const max_constraints = 128;
pub const max_bytes = 2 * 1024 * 1024;
/// Explicit in durable plans/commands: never reinterpret legacy Raft entries.
pub const CatalogCoverage = @import("antfly_local_sources").schema_relational_declarations.CatalogCoverage;

fn writeCoverageFields(value: anytype, writer: anytype) !void {
    try writer.beginObject();
    inline for (@typeInfo(@TypeOf(value)).@"struct".field_names) |field| {
        const include = if (comptime std.mem.eql(u8, field, "track_native_lifetime")) value.track_native_lifetime else if (comptime std.mem.eql(u8, field, "parent_boot_loss")) value.parent_boot_loss != null else if (comptime std.mem.eql(u8, field, "remote_parent_loss")) value.remote_parent_loss else if (comptime std.mem.eql(u8, field, "lost_native_boot")) value.lost_native_boot != null else if (comptime std.mem.eql(u8, field, "document_source")) value.document_source else if (comptime std.mem.eql(u8, field, "sql_drop_control")) value.sql_drop_control else if (comptime std.mem.eql(u8, field, "catalog_coverage")) value.catalog_coverage != .legacy else if (comptime std.mem.eql(u8, field, "historical_reference_coverage")) value.historical_reference_coverage else if (comptime std.mem.eql(u8, field, "reference_coverage_ready")) value.reference_coverage_ready else if (comptime std.mem.eql(u8, field, "request_mldsa87")) value.request_mldsa87 else if (comptime std.mem.eql(u8, field, "native_owner")) value.native_owner != null else if (comptime std.mem.eql(u8, field, "native_loss_reset")) value.native_loss_reset != null else if (comptime std.mem.eql(u8, field, "native_child_adoption")) value.native_child_adoption != null else if (comptime std.mem.eql(u8, field, "native_child_adoption_mldsa87")) value.native_child_adoption_mldsa87 != null else true;
        if (include) {
            try writer.objectField(field);
            if (comptime std.mem.eql(u8, field, "native_child_adoption_mldsa87")) {
                try writer.write(@as([]const u8, &value.native_child_adoption_mldsa87.?));
            } else try writer.write(@field(value, field));
        }
    }
    try writer.endObject();
}

pub fn schemaHasForeignKeys(alloc: std.mem.Allocator, schema_json: []const u8) !bool {
    if (schema_json.len == 0) return false;
    const Shape = struct { foreign_keys: ?[]const std.json.Value = null };
    var parsed = try record_reader.parseFromSlice(Shape, alloc, schema_json, .{ .ignore_unknown_fields = true });
    defer parsed.deinit();
    return if (parsed.value.foreign_keys) |foreign_keys| foreign_keys.len != 0 else false;
}
fn initialPartitionParent(alloc: std.mem.Allocator, child: records.TableRecord) !bool {
    if (child.schema_json.len == 0) return false;
    const local = @import("antfly_local_sources");
    const Shape = struct { sql_partition: ?std.json.Value = null };
    var shape = try record_reader.parseFromSlice(Shape, alloc, child.schema_json, .{ .ignore_unknown_fields = true });
    defer shape.deinit();
    if (shape.value.sql_partition == null) return false;
    var schema = try local.schema_mod.PreparedSchemaDefinition.init(alloc, child.schema_json);
    defer schema.deinit(alloc);
    const state = schema.public_schema.sql_partition.?.value;
    if (state != .parent or state.parent.parent.table_id != child.table_id or state.parent.members.len != 0 or
        state.parent.revision != 1 or state.parent.policy.enabled or
        !std.meta.eql(child.schema_reader_requirements, @as(?local.common_schema_readers.ReaderRequirements, schema.readerRequirements()))) return error.InvalidGenerationPublication;
    var identities = try @import("column_identity_definition.zig").initial(alloc, child);
    defer identities.deinit();
    for (identities.value.columns) |column| {
        if (column.id == state.parent.key_attribute and std.mem.eql(u8, column.name, state.parent.key_name)) return true;
    }
    return error.InvalidGenerationPublication;
}
// A terminal witness is independent of the replaceable publication payload.
// Keep it for the lifetime of the metadata owner; callers can hold receipts
// across arbitrary schema changes and outages.
pub const CompletionRequest = struct { child_table_id: u64, publication_id: Id, initial: bool = false };
pub fn completionKey(buf: []u8, group: u64, request: CompletionRequest) ![]const u8 {
    const id = std.fmt.bytesToHex(request.publication_id, .lower);
    return std.fmt.bufPrint(buf, "\x00\x00__metadata__:fk_completion:{d}:{d}:{d}:{s}", .{ group, @intFromBool(request.initial), request.child_table_id, &id });
}

pub const prefix = "\x00\x00__metadata__:fk_generation_publication:";

pub fn prefixForGroup(buf: []u8, metadata_group_id: u64) ![]const u8 {
    return std.fmt.bufPrint(buf, prefix ++ "{d}:", .{metadata_group_id});
}

pub fn key(buf: []u8, metadata_group_id: u64, child_table_id: u64) ![]const u8 {
    return std.fmt.bufPrint(buf, prefix ++ "{d}:{d}", .{ metadata_group_id, child_table_id });
}

/// Only nonterminal publications have a work key. Fixed-width hex keeps the
/// supervisor's resume cursor ordered without scanning historical records.
pub fn workPrefixForGroup(buf: []u8, metadata_group_id: u64) ![]const u8 {
    return std.fmt.bufPrint(buf, "\x00\x00__metadata__:fk_generation_work:{d}:", .{metadata_group_id});
}

pub fn workKey(buf: []u8, metadata_group_id: u64, child_table_id: u64) ![]const u8 {
    return std.fmt.bufPrint(buf, "\x00\x00__metadata__:fk_generation_work:{d}:{x:0>16}", .{ metadata_group_id, child_table_id });
}

test "FK generation pending keys preserve numeric order" {
    var left_buf: [160]u8 = undefined;
    var right_buf: [160]u8 = undefined;
    const left = try workKey(&left_buf, 7, 9);
    const right = try workKey(&right_buf, 7, 10);
    try std.testing.expect(std.mem.order(u8, left, right) == .lt);
    try std.testing.expectEqual(@as(usize, 16), left.len - (try workPrefixForGroup(&right_buf, 7)).len);
}

pub fn tableLockKey(buf: []u8, metadata_group_id: u64, table_id: u64) ![]const u8 {
    return @import("table_lifecycle_lock.zig").key(buf, metadata_group_id, table_id);
}

pub fn tableLockPrefix(buf: []u8, metadata_group_id: u64) ![]const u8 {
    return @import("table_lifecycle_lock.zig").prefix(buf, metadata_group_id);
}

pub const initial_prefix = "\x00\x00__metadata__:fk_initial_create:";

pub fn initialPrefixForGroup(buf: []u8, metadata_group_id: u64) ![]const u8 {
    return std.fmt.bufPrint(buf, initial_prefix ++ "{d}:", .{metadata_group_id});
}

pub fn initialKey(buf: []u8, metadata_group_id: u64, child_table_id: u64) ![]const u8 {
    return std.fmt.bufPrint(buf, initial_prefix ++ "{d}:{d}", .{ metadata_group_id, child_table_id });
}

/// The fixed-width pending index supports one seek per supervisor tick; the
/// immutable publication record itself need not be scanned for other tables.
pub fn initialWorkPrefixForGroup(buf: []u8, metadata_group_id: u64) ![]const u8 {
    return std.fmt.bufPrint(buf, "\x00\x00__metadata__:fk_initial_work:{d}:", .{metadata_group_id});
}

pub fn initialWorkKey(buf: []u8, metadata_group_id: u64, child_table_id: u64) ![]const u8 {
    return std.fmt.bufPrint(buf, "\x00\x00__metadata__:fk_initial_work:{d}:{x:0>16}", .{ metadata_group_id, child_table_id });
}

pub fn initialNameKey(buf: []u8, metadata_group_id: u64, namespace_id: u64, logical_name: []const u8) ![]const u8 {
    return std.fmt.bufPrint(buf, "\x00\x00__metadata__:fk_initial_name:{d}:{d}:{s}", .{ metadata_group_id, namespace_id, logical_name });
}

pub fn initialNamePrefixForGroup(buf: []u8, metadata_group_id: u64) ![]const u8 {
    return std.fmt.bufPrint(buf, "\x00\x00__metadata__:fk_initial_name:{d}:", .{metadata_group_id});
}

pub fn initialPhysicalNameKey(buf: []u8, metadata_group_id: u64, physical_name: []const u8) ![]const u8 {
    return std.fmt.bufPrint(buf, "\x00\x00__metadata__:fk_initial_physical_name:{d}:{s}", .{ metadata_group_id, physical_name });
}

pub fn initialPhysicalNamePrefixForGroup(buf: []u8, metadata_group_id: u64) ![]const u8 {
    return std.fmt.bufPrint(buf, "\x00\x00__metadata__:fk_initial_physical_name:{d}:", .{metadata_group_id});
}

pub fn initialGroupKey(buf: []u8, metadata_group_id: u64, owner_group_id: u64) ![]const u8 {
    return std.fmt.bufPrint(buf, "\x00\x00__metadata__:fk_initial_group:{d}:{d}", .{ metadata_group_id, owner_group_id });
}

pub fn initialGroupPrefixForGroup(buf: []u8, metadata_group_id: u64) ![]const u8 {
    return std.fmt.bufPrint(buf, "\x00\x00__metadata__:fk_initial_group:{d}:", .{metadata_group_id});
}

/// Physical retirement is bound to the ingress-selected owner contract.
/// Local AICH retirement is not interchangeable with hosted per-store work.
pub const InitialRetirementScope = enum(u8) {
    local_owner = 0,
    hosted_store = 1,
};

/// Immutable identity carried by v17 hidden-placement transitions. It is
/// deliberately independent of the placement version CAS: a stale leader's
/// command for a recycled group cannot mutate a later CREATE reservation.
pub const InitialPlacementProof = struct {
    plan_id: Id,
    plan_digest: Digest,
    child_table_id: u64,
    range_id: u64,

    pub fn fromReservation(reservation: InitialGroupReservation) @This() {
        return .{
            .plan_id = reservation.plan_id,
            .plan_digest = reservation.plan_digest,
            .child_table_id = reservation.child_table_id,
            .range_id = reservation.range_id,
        };
    }

    pub fn identityMatches(self: @This(), reservation: InitialGroupReservation) bool {
        return reservation.retirement_scope == .hosted_store and
            self.child_table_id == reservation.child_table_id and
            self.range_id == reservation.range_id and
            std.mem.eql(u8, &self.plan_id, &reservation.plan_id) and
            std.mem.eql(u8, &self.plan_digest, &reservation.plan_digest);
    }

    pub fn activeMatches(self: @This(), reservation: InitialGroupReservation) bool {
        return !reservation.canceled and self.identityMatches(reservation);
    }
};

/// Point-resolvable hidden owner authority. A canceled reservation remains as
/// an immutable group-to-plan/range proof, but is not by itself authorization
/// to retire any physical replica: that requires exact per-replica work/ACKs.
pub const InitialGroupReservation = struct {
    const magic = "IFGR";
    const version: u8 = 2;
    pub const encoded_len = 104;

    plan_id: Id,
    child_table_id: u64,
    range_id: u64,
    plan_digest: Digest,
    retirement_scope: InitialRetirementScope,
    canceled: bool = false,

    pub fn encode(self: @This()) [encoded_len]u8 {
        var bytes: [encoded_len]u8 = @splat(0);
        @memcpy(bytes[0..4], magic);
        bytes[4] = version;
        bytes[5] = @intFromBool(self.canceled);
        bytes[6] = @backingInt(self.retirement_scope);
        @memcpy(bytes[8..24], &self.plan_id);
        std.mem.writeInt(u64, bytes[24..32], self.child_table_id, .little);
        std.mem.writeInt(u64, bytes[32..40], self.range_id, .little);
        @memcpy(bytes[40..72], &self.plan_digest);
        var checksum: Digest = undefined;
        std.crypto.hash.Blake3.hash(bytes[0 .. encoded_len - 32], &checksum, .{});
        @memcpy(bytes[encoded_len - 32 ..], &checksum);
        return bytes;
    }

    pub fn decode(bytes: []const u8) !@This() {
        if (bytes.len != encoded_len or !std.mem.eql(u8, bytes[0..4], magic) or bytes[4] != version or
            bytes[5] > 1 or bytes[6] > @backingInt(InitialRetirementScope.hosted_store) or bytes[7] != 0) return error.InvalidGenerationPublication;
        const id: Id = bytes[8..24].*;
        const table_id = std.mem.readInt(u64, bytes[24..32], .little);
        const range_id = std.mem.readInt(u64, bytes[32..40], .little);
        const digest: Digest = bytes[40..72].*;
        if (std.mem.allEqual(u8, &id, 0) or table_id == 0 or range_id == 0 or
            std.mem.allEqual(u8, &digest, 0)) return error.InvalidGenerationPublication;
        var checksum: Digest = undefined;
        std.crypto.hash.Blake3.hash(bytes[0 .. encoded_len - 32], &checksum, .{});
        if (!std.mem.eql(u8, &checksum, bytes[encoded_len - 32 ..])) return error.InvalidGenerationPublication;
        return .{ .plan_id = id, .child_table_id = table_id, .range_id = range_id, .plan_digest = digest, .retirement_scope = @fromBackingInt(bytes[6]), .canceled = bytes[5] == 1 };
    }
};

test "initial FK group reservation binds exact canceled range proof" {
    const reservation: InitialGroupReservation = .{ .plan_id = @splat(1), .child_table_id = 17, .range_id = 29, .plan_digest = @splat(3), .retirement_scope = .hosted_store };
    const active = reservation.encode();
    try std.testing.expectEqualDeep(reservation, try InitialGroupReservation.decode(&active));
    var terminal = reservation;
    terminal.canceled = true;
    const canceled = terminal.encode();
    try std.testing.expectEqualDeep(terminal, try InitialGroupReservation.decode(&canceled));
    try std.testing.expect(!std.mem.eql(u8, &active, &canceled));
    var corrupt = canceled;
    corrupt[32] ^= 1;
    try std.testing.expectError(error.InvalidGenerationPublication, InitialGroupReservation.decode(&corrupt));
    var obsolete = active;
    obsolete[4] = 1;
    try std.testing.expectError(error.InvalidGenerationPublication, InitialGroupReservation.decode(&obsolete));
    try std.testing.expectError(error.InvalidGenerationPublication, InitialGroupReservation.decode(canceled[0 .. canceled.len - 1]));
}

pub const Transition = struct {
    child_table_id: u64,
    child_table_name: []const u8,
    constraint_name: []const u8,
    expected_generation: ?integrity.Generation,
    next_generation: ?integrity.Generation,

    pub fn validate(self: Transition, child: records.TableRecord) !void {
        if (self.child_table_id != child.table_id or !std.mem.eql(u8, self.child_table_name, child.name) or
            self.constraint_name.len == 0 or self.constraint_name.len > 256 or
            (self.expected_generation == null and self.next_generation == null)) return error.InvalidGenerationPublication;
        if (self.expected_generation) |generation| if (std.mem.allEqual(u8, &generation, 0)) return error.InvalidGenerationPublication;
        if (self.next_generation) |generation| if (std.mem.allEqual(u8, &generation, 0)) return error.InvalidGenerationPublication;
        if (self.expected_generation != null and self.next_generation != null and
            std.mem.eql(u8, &self.expected_generation.?, &self.next_generation.?)) return error.InvalidGenerationPublication;
    }
};

fn initialTransitionsEqual(left: Transition, right: Transition) bool {
    return left.child_table_id == right.child_table_id and
        std.mem.eql(u8, left.child_table_name, right.child_table_name) and
        std.mem.eql(u8, left.constraint_name, right.constraint_name) and
        std.meta.eql(left.expected_generation, right.expected_generation) and
        std.meta.eql(left.next_generation, right.next_generation);
}

pub const Parent = struct {
    pub fn lessByTableId(_: void, lhs: Parent, rhs: Parent) bool {
        return lhs.table.table_id < rhs.table.table_id;
    }

    /// No parent generation is published into a namespace that the same
    /// ancestor is deleting. Its own registered source fence is mandatory at
    /// the root publication boundary instead; ordinary plans cannot use this.
    scope_retirement: ?@import("retirement/scope/ledger.zig").Child = null,
    table: records.TableRecord,
    ranges: []const records.RangeRecord,
    fences: []const topology.Fence,
    transitions: []const Transition,
    support_before: ?records.TableRecord = null,
    /// Initial CREATE only: the support-index schema to install atomically
    /// with the hidden child reservation. `table` remains the exact prior
    /// descriptor until the post-migration owner cut is sealed.
    support_after: ?records.TableRecord = null,

    pub fn jsonStringify(self: Parent, writer: anytype) !void {
        try writer.beginObject();
        inline for (@typeInfo(Parent).@"struct".field_names) |field| {
            if (!(comptime std.mem.eql(u8, field, "scope_retirement")) or self.scope_retirement != null) {
                try writer.objectField(field);
                try writer.write(@field(self, field));
            }
        }
        try writer.endObject();
    }
    fn readerPublicationRequired(self: Parent) bool {
        return self.table.schema_reader_requirements != null or
            (if (self.support_before) |table| table.schema_reader_requirements != null else false) or
            (if (self.support_after) |table| table.schema_reader_requirements != null else false);
    }
};

pub const Plan = struct {
    pub fn readerPublicationRequired(self: Plan) bool {
        if (self.child_before.schema_reader_requirements != null or self.child_after.schema_reader_requirements != null) return true;
        for (self.parents) |parent| if (parent.readerPublicationRequired()) return true;
        return false;
    }

    historical_reference_coverage: bool = false,
    /// A subtract-only whole-table retirement. Source fences and parent
    /// generation tombstones authorize catalog deletion, never a weaker public
    /// child schema or a row-by-row unique-claim drain.
    sql_drop: ?@import("antfly_local_sources").system_catalog_domain.RelationMutationGuard = null,
    /// A root-bound owner plan is never an independent FK schema publication.
    table_retirement: ?@import("retirement/table/manifest.zig").Reference = null,
    id: Id,
    expected_incarnation: ?[32]u8 = null,
    command_fence: ?@import("../system_catalog/command_fence.zig").Fence = null,

    child_before: records.TableRecord,
    child_after: records.TableRecord,
    /// Exact durable owner catalog at the source-fence cut. This is only a
    /// candidate at begin; every child source receipt must attest its digest
    /// before any parent may stage the resulting generation transition.
    child_catalog_before_b64: []const u8,
    child_ranges: []const records.RangeRecord,
    child_fences: []const topology.Fence,
    parents: []const Parent,
    /// Admission is checked before reserving the successor schema. The plan
    /// digest binds it through owner receipts, cancellation and restart.
    constraint_name_guard: ?@import("antfly_local_sources").system_catalog_domain.RelationMutationGuard = null,
    object_rename_guard: ?@import("antfly_local_sources").system_catalog_domain.RelationMutationGuard = null,
    catalog_coverage: CatalogCoverage = .legacy,

    // Native owners do not emit Raft placement progress. Their install
    // attestation covers this one layout transition, never a separate index
    // migration or an outstanding predecessor.
    pub fn nativeReadLayoutTransition(self: Plan) bool {
        const before = self.child_before;
        const after = self.child_after;
        const owner = before.sql_persistence orelse return false;
        return owner.kind == .unlogged and std.meta.eql(before.sql_persistence, after.sql_persistence) and
            self.historical_reference_coverage and self.sql_drop == null and self.table_retirement == null and
            self.child_ranges.len == 1 and before.read_schema_json.len == 0 and before.schema_json.len != 0 and
            std.mem.eql(u8, after.read_schema_json, before.schema_json) and
            before.full_text_read_index == null and after.full_text_read_index == null and
            std.mem.eql(u8, before.indexes_json, after.indexes_json) and
            std.mem.eql(u8, before.lake_index_catalog_json, after.lake_index_catalog_json) and
            std.mem.eql(u8, before.sql_native_indexes_json, after.sql_native_indexes_json);
    }

    /// Proposal-time only: old committed plans still replay under their exact
    /// identities, but an old producer must not admit a new CHECK-blind job.
    /// New producers take the zero-allocation fast path.
    pub fn requireAdmissionCoverage(self: Plan) !void {
        if (self.historical_reference_coverage and self.child_before.sql_persistence != null) {
            // A lost native root must be able to retire the whole publication.
            // Only a self-FK within that exact UNLOGGED image has this proof.
            if (self.catalog_coverage != .checks_v1 or self.parents.len != 1 or
                !std.meta.eql(self.child_before.sql_persistence, self.child_after.sql_persistence) or
                !Publication.confinedToUnloggedRoot(self)) return error.TableTopologyProtocolUpgradeRequired;
        }
        if (self.catalog_coverage == .checks_v1) return;
        const Shape = struct { checks: ?[]const struct {} = null };
        for ([_][]const u8{ self.child_before.schema_json, self.child_after.schema_json }) |bytes| {
            var buffer: [4096]u8 = undefined;
            var fixed = std.heap.FixedBufferAllocator.init(&buffer);
            const schema = record_reader.parseFromSliceLeaky(Shape, fixed.allocator(), bytes, .{ .ignore_unknown_fields = true }) catch return error.InvalidGenerationPublication;
            if (schema.checks) |checks| if (checks.len != 0) return error.TableTopologyProtocolUpgradeRequired;
        }
    }

    pub fn historicalCoverageAdmissionVersion(self: Plan) u16 {
        const protocol = @import("topology_protocol.zig");
        if (!self.historical_reference_coverage) return 0;
        return if (self.child_before.sql_persistence != null) protocol.native_fk_loss_version else protocol.fk_historical_references_version;
    }

    pub fn jsonStringify(self: Plan, writer: anytype) !void {
        try writer.beginObject();
        inline for (@typeInfo(Plan).@"struct".field_names) |field| {
            const include = if (comptime std.mem.eql(u8, field, "command_fence")) self.command_fence != null else if (comptime std.mem.eql(u8, field, "expected_incarnation")) self.expected_incarnation != null else if (comptime std.mem.eql(u8, field, "table_retirement")) self.table_retirement != null else if (comptime std.mem.eql(u8, field, "sql_drop")) self.sql_drop != null else if (comptime std.mem.eql(u8, field, "constraint_name_guard")) self.constraint_name_guard != null else if (comptime std.mem.eql(u8, field, "object_rename_guard")) self.object_rename_guard != null else if (comptime std.mem.eql(u8, field, "catalog_coverage")) self.catalog_coverage != .legacy else if (comptime std.mem.eql(u8, field, "historical_reference_coverage")) self.historical_reference_coverage else true;
            if (include) {
                try writer.objectField(field);
                try writer.write(@field(self, field));
            }
        }
        try writer.endObject();
    }

    /// A retirement source has no successor schema or integrity catalog. Its
    /// identity is the exact public document definition plus an absent catalog.
    pub fn isDocumentSource(self: Plan) bool {
        return self.child_fences.len != 0 and self.child_fences[0].role == .document_retirement_source;
    }

    fn validateDocumentSource(self: Plan, alloc: std.mem.Allocator) !void {
        const root = self.table_retirement orelse return error.InvalidGenerationPublication;
        try root.validate();
        const guard = self.sql_drop orelse return error.InvalidGenerationPublication;
        try guard.validate();
        if (root.root_table != self.child_before.table_id or self.child_before.table_id == 0 or
            std.mem.allEqual(u8, &self.id, 0) or self.parents.len != 0 or
            self.child_ranges.len == 0 or self.child_ranges.len > max_owners or
            self.child_ranges.len != self.child_fences.len or self.child_catalog_before_b64.len != 0 or
            self.constraint_name_guard != null or self.object_rename_guard != null or
            !@import("table_manager.zig").tableDefinitionsEqual(self.child_before, self.child_after) or
            guard.owner.kind != .table or guard.hasDefinitionIntent() or
            guard.owner.table_id != self.child_before.table_id or
            !std.mem.eql(u8, guard.target.name, guard.logical_table)) return error.InvalidGenerationPublication;
        var schema = try @import("antfly_local_sources").schema_mod.parseValidatedTableSchema(alloc, if (self.child_before.schema_json.len == 0) "{}" else self.child_before.schema_json);
        defer schema.deinit(alloc);
        if (schema.storage_mode != .document or guard.owner.schema_version != try @import("../api/tables.zig").schemaVersion(self.child_before.schema_json)) return error.InvalidGenerationPublication;
        const identity = try self.childIdentity(alloc);
        if (!std.mem.eql(u8, &identity.before_schema_digest, &guard.owner.schema_digest)) return error.InvalidGenerationPublication;
        try table_manager.validateCompleteKeyspaceRanges(self.child_ranges);
        try validateOwnerFences(self.id, self.child_before, self.child_ranges, self.child_fences, .document_retirement_source);
        for (self.child_fences) |fence| if (!std.mem.eql(u8, &fence.catalog_digest, &identity.before_catalog_digest)) return error.InvalidGenerationPublication;
    }

    pub fn validate(self: Plan, alloc: std.mem.Allocator) !void {
        if (self.command_fence) |fence| try fence.validate();
        if (self.isDocumentSource()) return self.validateDocumentSource(alloc);
        if (self.table_retirement) |root| {
            try root.validate();
            if (self.sql_drop == null or root.root_table != self.child_before.table_id) return error.InvalidGenerationPublication;
        }
        if (!self.historical_reference_coverage and try schemaHasUnvalidatedForeignKeys(alloc, self.child_after.schema_json)) return error.InvalidGenerationPublication;
        if (std.mem.allEqual(u8, &self.id, 0) or self.child_before.table_id == 0 or
            self.child_before.table_id != self.child_after.table_id or
            !std.mem.eql(u8, self.child_before.name, self.child_after.name) or
            self.child_ranges.len == 0 or self.child_ranges.len > max_owners or
            self.child_fences.len != self.child_ranges.len or (self.parents.len == 0 and self.sql_drop == null) or
            self.parents.len > 128 or self.child_catalog_before_b64.len == 0 or
            self.child_catalog_before_b64.len > std.base64.standard.Encoder.calcSize(integrity_catalog.max_catalog_bytes)) return error.InvalidGenerationPublication;
        if (std.mem.eql(u8, self.child_before.schema_json, self.child_after.schema_json)) return error.InvalidGenerationPublication;
        const schema = @import("antfly_local_sources").schema_mod;
        var before = try schema.parseValidatedTableSchema(alloc, self.child_before.schema_json);
        defer before.deinit(alloc);
        var after = try schema.parseValidatedTableSchema(alloc, self.child_after.schema_json);
        defer after.deinit(alloc);
        const next_version = std.math.add(u32, before.version, 1) catch return error.InvalidGenerationPublication;
        if (before.storage_mode != .relational or after.storage_mode != .relational or
            after.version != next_version)
            return error.InvalidGenerationPublication;
        if (self.sql_drop) |guard| {
            guard.validate() catch return error.InvalidGenerationPublication;
            if (guard.owner.kind != .table or guard.hasDefinitionIntent() or self.constraint_name_guard != null or self.object_rename_guard != null or
                guard.owner.table_id != self.child_before.table_id or guard.owner.schema_version != before.version or
                !std.mem.eql(u8, guard.target.name, guard.logical_table)) return error.InvalidGenerationPublication;
            var source_digest: [32]u8 = undefined;
            std.crypto.hash.Blake3.hash(self.child_before.schema_json, &source_digest, .{});
            if (!std.mem.eql(u8, &source_digest, &guard.owner.schema_digest)) return error.InvalidGenerationPublication;
            const foreign = try after.relationalForeignKeyDefinitions(alloc);
            defer if (foreign.len != 0) alloc.free(foreign);
            if (foreign.len != 0 or !self.historical_reference_coverage or self.catalog_coverage != .checks_v1) return error.InvalidGenerationPublication;
            for (self.parents) |parent| for (parent.transitions) |transition| if (transition.next_generation != null) return error.InvalidGenerationPublication;
        }
        if (self.catalog_coverage == .checks_v1) {
            const shape = @import("schema_publication_shape.zig");
            try shape.requireTableImages(alloc, self.child_before, self.child_after);
            try shape.requireForeignKeySchemaDelta(alloc, self.child_before.schema_json, self.child_after.schema_json);
        }
        if (self.object_rename_guard) |guard| {
            guard.validate() catch return error.InvalidGenerationPublication;
            if (self.constraint_name_guard != null or self.sql_drop != null or guard.object_renames.len == 0 or guard.constraint_name_admission != null or
                guard.owner.table_id != self.child_before.table_id or guard.owner.schema_version != before.version) return error.InvalidGenerationPublication;
            var source_digest: [32]u8 = undefined;
            std.crypto.hash.Blake3.hash(self.child_before.schema_json, &source_digest, .{});
            if (!std.mem.eql(u8, &source_digest, &guard.owner.schema_digest)) return error.InvalidGenerationPublication;
            @import("antfly_local_sources").system_catalog_domain.object_definitions.validateRenameDefinitions(alloc, self.child_before.schema_json, self.child_before.indexes_json, self.child_after.schema_json, self.child_after.indexes_json, guard.object_renames) catch |err| {
                if (err == error.OutOfMemory) return err;
                return error.InvalidGenerationPublication;
            };
        }
        if (self.constraint_name_guard) |guard| {
            guard.validate() catch return error.InvalidGenerationPublication;
            const admission = guard.constraint_name_admission orelse return error.InvalidGenerationPublication;
            if (guard.owner.table_id != self.child_before.table_id or guard.owner.schema_version != before.version or
                admission.names[0].kind != .foreign_key) return error.InvalidGenerationPublication;
            var digest_before: [32]u8 = undefined;
            std.crypto.hash.Blake3.hash(self.child_before.schema_json, &digest_before, .{});
            if (!std.mem.eql(u8, &digest_before, &guard.owner.schema_digest)) return error.InvalidGenerationPublication;
            admission.validateSchema(alloc, self.child_after.schema_json) catch |err| {
                if (err == error.OutOfMemory) return err;
                return error.InvalidGenerationPublication;
            };
        }
        // A schema version may require a successor full-text incarnation.
        // Verify the entire successor index catalog against the deterministic
        // DDL derivation, rather than allowing unrelated index/runtime edits
        // to cross the child-source fence.
        if (!try @import("../api/tables.zig").foreignKeyPublicationIndexesValid(
            alloc,
            self.child_before.name,
            self.child_before.indexes_json,
            self.child_after.indexes_json,
            self.child_after.schema_json,
            next_version,
            self.child_before.full_text_read_index,
        )) return error.InvalidGenerationPublication;
        const catalog_len = std.base64.standard.Decoder.calcSizeForSlice(self.child_catalog_before_b64) catch return error.InvalidGenerationPublication;
        if (catalog_len > integrity_catalog.max_catalog_bytes) return error.InvalidGenerationPublication;
        const catalog_bytes = try alloc.alloc(u8, catalog_len);
        defer alloc.free(catalog_bytes);
        std.base64.standard.Decoder.decode(catalog_bytes, self.child_catalog_before_b64) catch return error.InvalidGenerationPublication;
        var prior_catalog = try integrity_catalog.decode(alloc, catalog_bytes);
        defer prior_catalog.deinit();
        const incarnation = try integrity_catalog.incarnationFromTableId(self.child_before.table_id);
        if (!std.mem.eql(u8, &prior_catalog.incarnation, &incarnation) or
            prior_catalog.schema_version != before.version) return error.InvalidGenerationPublication;
        var compiled_before = try compileCatalogWithCoverage(alloc, before, self.child_before.table_id, null, self.catalog_coverage);
        defer compiled_before.deinit();
        if (!std.mem.eql(u8, &prior_catalog.schema_digest, &compiled_before.catalog.schema_digest)) return error.InvalidGenerationPublication;
        if (self.catalog_coverage == .checks_v1 and !std.mem.eql(u8, &prior_catalog.checks_digest, &compiled_before.catalog.checks_digest)) return error.InvalidGenerationPublication;
        for (compiled_before.catalog.bindings) |binding| {
            const observed = prior_catalog.find(binding.definition.kind, binding.definition.name) orelse return error.InvalidGenerationPublication;
            if (!std.mem.eql(u8, &observed.definition.fingerprint, &binding.definition.fingerprint)) return error.InvalidGenerationPublication;
        }
        var compiled_after = try compileCatalogWithCoverage(alloc, after, self.child_after.table_id, catalog_bytes, self.catalog_coverage);
        defer compiled_after.deinit();
        const before_foreign = try before.relationalForeignKeyDefinitions(alloc);
        defer if (before_foreign.len > 0) alloc.free(before_foreign);
        const after_foreign = try after.relationalForeignKeyDefinitions(alloc);
        defer if (after_foreign.len > 0) alloc.free(after_foreign);
        try table_manager.validateCompleteKeyspaceRanges(self.child_ranges);
        const self_parent = for (self.parents) |parent| {
            if (parent.scope_retirement == null and parent.table.table_id == self.child_before.table_id) break true;
        } else false;
        try validateOwnerFences(self.id, self.child_before, self.child_ranges, self.child_fences, if (self_parent) .child_generation_dual else .child_generation_source);
        var owner_count = self.child_ranges.len;
        var constraint_count: usize = 0;
        for (self.parents, 0..) |parent, index| {
            if (parent.scope_retirement) |retirement| {
                try retirement.validate();
                if (self.sql_drop == null or self.table_retirement == null or retirement.table != parent.table.table_id or
                    !std.mem.eql(u8, &try retirement.lookup.reference.childId(self.child_before.table_id), &self.id)) return error.InvalidGenerationPublication;
                for (parent.transitions) |transition| if (transition.next_generation != null) return error.InvalidGenerationPublication;
            }
            if (parent.support_before != null or parent.support_after != null or parent.table.table_id == 0 or
                parent.ranges.len == 0 or parent.ranges.len > max_owners or parent.fences.len != (if (parent.scope_retirement != null) @as(usize, 0) else parent.ranges.len) or
                parent.transitions.len == 0 or parent.transitions.len > max_constraints) return error.InvalidGenerationPublication;
            for (self.parents[0..index]) |prior| if (prior.table.table_id == parent.table.table_id) return error.InvalidGenerationPublication;
            try table_manager.validateCompleteKeyspaceRanges(parent.ranges);
            const dual = parent.table.table_id == self.child_before.table_id;
            if (parent.scope_retirement == null) try validateOwnerFences(self.id, parent.table, parent.ranges, parent.fences, if (dual) .child_generation_dual else .child_generation_parent);
            if (dual) {
                if (!table_manager.tableDefinitionsEqual(parent.table, self.child_before) or parent.ranges.len != self.child_ranges.len) return error.InvalidGenerationPublication;
                for (parent.ranges, self.child_ranges) |parent_range, child_range| {
                    if (!table_manager.rangeRecordsEqual(parent_range, child_range)) return error.InvalidGenerationPublication;
                }
                if (parent.scope_retirement == null) for (parent.fences, self.child_fences) |parent_fence, child_fence| {
                    if (!parent_fence.eql(child_fence)) return error.InvalidGenerationPublication;
                };
            } else if (parent.scope_retirement == null) owner_count = std.math.add(usize, owner_count, parent.ranges.len) catch return error.InvalidGenerationPublication;
            constraint_count = std.math.add(usize, constraint_count, parent.transitions.len) catch return error.InvalidGenerationPublication;
            if (owner_count > max_owners or constraint_count > max_constraints) return error.InvalidGenerationPublication;
            for (parent.transitions, 0..) |transition, ti| {
                try transition.validate(self.child_before);
                if (ti != 0 and std.mem.order(u8, parent.transitions[ti - 1].constraint_name, transition.constraint_name) != .lt) return error.InvalidGenerationPublication;
                const old = prior_catalog.find(.foreign_key, transition.constraint_name);
                const new = compiled_after.catalog.find(.foreign_key, transition.constraint_name);
                const before_parent = foreignParent(before_foreign, transition.constraint_name);
                const after_parent = foreignParent(after_foreign, transition.constraint_name);
                if (before_parent == null and after_parent == null) return error.InvalidGenerationPublication;
                const retires_here = if (before_parent) |name| std.mem.eql(u8, name, parent.table.name) else false;
                const adds_here = if (after_parent) |name| std.mem.eql(u8, name, parent.table.name) else false;
                if (!retires_here and !adds_here) return error.InvalidGenerationPublication;
                if (!generationEqual(if (retires_here and old != null) old.?.generation else null, transition.expected_generation) or
                    !generationEqual(if (adds_here and new != null) new.?.generation else null, transition.next_generation))
                    return error.InvalidGenerationPublication;
            }
        }
        // Every changed FK must have exactly one parent transition. Unchanged
        // declarations retain their generation and require no parent fence.
        for (before_foreign) |old| if (old.not_valid) {
            for (after_foreign) |next| if (std.mem.eql(u8, old.name, next.name) and !next.not_valid)
                return error.ForeignKeyValidationRequired;
        };
        for (before_foreign) |fk| try self.validateForeignCoverage(prior_catalog, compiled_after.catalog, before_foreign, after_foreign, fk.name);
        for (after_foreign) |fk| {
            var was_present = false;
            for (before_foreign) |old| if (std.mem.eql(u8, old.name, fk.name)) {
                was_present = true;
                break;
            };
            if (was_present) continue;
            try self.validateForeignCoverage(prior_catalog, compiled_after.catalog, before_foreign, after_foreign, fk.name);
        }
    }

    fn validateForeignCoverage(self: Plan, old_catalog: integrity_catalog.Catalog, new_catalog: integrity_catalog.Catalog, before_foreign: anytype, after_foreign: anytype, name: []const u8) !void {
        const old = old_catalog.find(.foreign_key, name);
        const new = new_catalog.find(.foreign_key, name);
        const same = if (old != null and new != null) std.mem.eql(u8, &old.?.generation, &new.?.generation) else old == null and new == null;
        const old_parent = foreignParent(before_foreign, name);
        const new_parent = foreignParent(after_foreign, name);
        const reparent = old_parent != null and new_parent != null and !std.mem.eql(u8, old_parent.?, new_parent.?);
        var count: usize = 0;
        for (self.parents) |parent| for (parent.transitions) |transition| {
            if (std.mem.eql(u8, transition.constraint_name, name)) count += 1;
        };
        if (count != @as(usize, if (same) 0 else if (reparent) 2 else 1)) return error.InvalidGenerationPublication;
    }

    pub fn digest(self: Plan, alloc: std.mem.Allocator) !Digest {
        try self.validate(alloc);
        const json = try std.json.Stringify.valueAlloc(alloc, self, .{});
        defer alloc.free(json);
        if (json.len > max_bytes) return error.InvalidGenerationPublication;
        var result: Digest = undefined;
        std.crypto.hash.Blake3.hash(json, &result, .{});
        return result;
    }

    pub const ChildIdentity = struct {
        before_schema_version: u32,
        before_schema_digest: Digest,
        before_catalog_digest: Digest,
        after_schema_version: u32,
        after_schema_digest: Digest,
        after_catalog_digest: Digest,
    };

    /// A dropped dual-role source remains frozen until physical retirement.
    /// Its local reference barrier disappears with that namespace. Surviving
    /// parents still require independent durable coverage-completion ACKs.
    pub fn needsParentCoverage(self: Plan, parent: Parent) bool {
        if (parent.scope_retirement != null) return false;
        return self.sql_drop == null or parent.table.table_id != self.child_before.table_id;
    }

    pub fn parentCoverageOwnerCount(self: Plan) usize {
        var count: usize = 0;
        for (self.parents) |parent| if (self.needsParentCoverage(parent)) {
            count += parent.ranges.len;
        };
        return count;
    }

    pub fn childIdentity(self: Plan, alloc: std.mem.Allocator) !ChildIdentity {
        if (self.isDocumentSource()) {
            var schema_digest: Digest = undefined;
            var catalog_digest: Digest = undefined;
            std.crypto.hash.Blake3.hash(self.child_before.schema_json, &schema_digest, .{});
            std.crypto.hash.Blake3.hash("", &catalog_digest, .{});
            const version = try @import("../api/tables.zig").schemaVersion(self.child_before.schema_json);
            return .{ .before_schema_version = version, .after_schema_version = version, .before_schema_digest = schema_digest, .after_schema_digest = schema_digest, .before_catalog_digest = catalog_digest, .after_catalog_digest = catalog_digest };
        }

        const catalog_len = std.base64.standard.Decoder.calcSizeForSlice(self.child_catalog_before_b64) catch return error.InvalidGenerationPublication;
        if (catalog_len == 0 or catalog_len > integrity_catalog.max_catalog_bytes) return error.InvalidGenerationPublication;
        const old_bytes = try alloc.alloc(u8, catalog_len);
        defer alloc.free(old_bytes);
        std.base64.standard.Decoder.decode(old_bytes, self.child_catalog_before_b64) catch return error.InvalidGenerationPublication;
        var old_digest: Digest = undefined;
        std.crypto.hash.Blake3.hash(old_bytes, &old_digest, .{});
        var before = try @import("antfly_local_sources").schema_mod.parseValidatedTableSchema(alloc, self.child_before.schema_json);
        defer before.deinit(alloc);
        var after = try @import("antfly_local_sources").schema_mod.parseValidatedTableSchema(alloc, self.child_after.schema_json);
        defer after.deinit(alloc);
        var old_compiled = try compileCatalogWithCoverage(alloc, before, self.child_before.table_id, null, self.catalog_coverage);
        defer old_compiled.deinit();
        var next_compiled = try compileCatalogWithCoverage(alloc, after, self.child_after.table_id, old_bytes, self.catalog_coverage);
        defer next_compiled.deinit();
        var next_digest: Digest = undefined;
        std.crypto.hash.Blake3.hash(next_compiled.value, &next_digest, .{});
        return .{
            .before_schema_version = before.version,
            .before_schema_digest = old_compiled.catalog.schema_digest,
            .before_catalog_digest = old_digest,
            .after_schema_version = after.version,
            .after_schema_digest = next_compiled.catalog.schema_digest,
            .after_catalog_digest = next_digest,
        };
    }

    pub fn verifySourceReceipt(self: Plan, identity: ChildIdentity, plan_digest: Digest, receipt: @import("../api/relational_fk_generation_publication.zig").SourceReceipt) !void {
        _ = try receipt.position();
        if (receipt.document_source != self.isDocumentSource() or (self.isDocumentSource() and receipt.action != .fence)) return error.InvalidGenerationPublication;
        if (self.historical_reference_coverage and receipt.action == .install and !receipt.reference_coverage_ready) return error.InvalidGenerationPublication;
        if (!std.mem.eql(u8, &receipt.plan_id, &self.id) or
            !std.mem.eql(u8, &receipt.plan_digest, &plan_digest) or
            receipt.child_table_id != self.child_before.table_id) return error.InvalidGenerationPublication;
        const index = for (self.child_ranges, 0..) |range, i| {
            if (range.group_id == receipt.child_group_id) break i;
        } else return error.InvalidGenerationPublication;
        try @import("../api/relational_fk_generation_publication.zig").requireCapturedPosition(receipt, self.child_before.sql_persistence, self.child_fences[index].namespace);
        const fence_bytes = try self.child_fences[index].encode();
        var fence_digest: Digest = undefined;
        std.crypto.hash.Blake3.hash(&fence_bytes, &fence_digest, .{});
        if (!std.mem.eql(u8, &receipt.fence_digest, &fence_digest)) return error.InvalidGenerationPublication;

        if (receipt.before_schema_version != identity.before_schema_version or receipt.after_schema_version != identity.after_schema_version or
            !std.mem.eql(u8, &receipt.before_schema_digest, &identity.before_schema_digest) or
            !std.mem.eql(u8, &receipt.after_schema_digest, &identity.after_schema_digest) or
            !std.mem.eql(u8, &receipt.before_catalog_digest, &identity.before_catalog_digest) or
            !std.mem.eql(u8, &receipt.after_catalog_digest, &identity.after_catalog_digest)) return error.InvalidGenerationPublication;
    }

    pub fn verifyParentReceipt(self: Plan, alloc: std.mem.Allocator, plan_digest: Digest, receipt: @import("../api/relational_fk_generation_publication.zig").Receipt) !void {
        _ = try receipt.position();
        if (!std.mem.eql(u8, &receipt.plan_id, &self.id) or
            receipt.child_table_id != self.child_before.table_id) return error.InvalidGenerationPublication;
        if (!std.mem.eql(u8, &receipt.decision_digest, &plan_digest)) return error.InvalidGenerationPublication;
        const parent = for (self.parents) |candidate| {
            if (candidate.table.table_id == receipt.parent_table_id) break candidate;
        } else return error.InvalidGenerationPublication;
        const range = for (parent.ranges) |candidate| {
            if (candidate.group_id == receipt.parent_group_id) break candidate;
        } else return error.InvalidGenerationPublication;
        try @import("../api/relational_fk_generation_publication.zig").requireCapturedPosition(receipt, parent.table.sql_persistence, .{ .table_id = parent.table.table_id, .shard_id = table_manager.rangeDocIdentityShardId(range), .range_id = table_manager.rangeDocIdentityRangeId(range) });
        try requireReceiptRange(parent.ranges, receipt.parent_group_id);
        const admission = @import("antfly_local_sources").storage_db_relational_integrity_generation_admission;
        const transitions = try alloc.alloc(admission.Transition, parent.transitions.len);
        defer alloc.free(transitions);
        for (parent.transitions, transitions) |transition, *out| out.* = .{
            .child_table_id = transition.child_table_id,
            .child_table_name = transition.child_table_name,
            .constraint_name = transition.constraint_name,
            .expected_generation = transition.expected_generation,
            .next_generation = transition.next_generation,
            .plan_id = self.id,
            .decision_digest = plan_digest,
        };
        const expected = try admission.transitionsDigest(transitions);
        if (!std.mem.eql(u8, &receipt.transitions_digest, &expected)) return error.InvalidGenerationPublication;
    }
};

/// Schema updates mint a random identity for the next versioned full-text
/// index. A publication validator must recompute with the identity in the
/// proposed descriptor instead of minting another one. Reject any identity
/// already present on the parent: otherwise stale coverage observations for a
/// different index could satisfy readiness for this new version.
fn supportIndexIncarnation(alloc: std.mem.Allocator, before: records.TableRecord, after: records.TableRecord) !?u64 {
    const coverage = @import("antfly_local_sources").api_coverage_policy;
    const tables = @import("../api/tables.zig");
    if (after.indexes_json.len == 0) return null;
    var proposed = try std.json.parseFromSlice(std.json.Value, alloc, after.indexes_json, .{});
    defer proposed.deinit();
    if (proposed.value != .object) return error.InvalidGenerationPublication;
    const version = try tables.schemaVersion(after.schema_json);
    const name = try std.fmt.allocPrint(alloc, "full_text_index_v{d}", .{version});
    defer alloc.free(name);
    const next = proposed.value.object.get(name) orelse return null;
    const incarnation = coverage.incarnation(next) orelse return error.InvalidGenerationPublication;
    if (before.indexes_json.len == 0) return incarnation;
    var prior = try std.json.parseFromSlice(std.json.Value, alloc, before.indexes_json, .{});
    defer prior.deinit();
    if (prior.value != .object) return error.InvalidGenerationPublication;
    var it = prior.value.object.iterator();
    while (it.next()) |entry| {
        if (coverage.incarnation(entry.value_ptr.*)) |existing| {
            if (existing == incarnation) return error.InvalidGenerationPublication;
        }
    }
    return incarnation;
}

// Protocol 96 could stamp an FK support update before the plan recorded
// its format. Verify those historical bytes using the exact stamped rule.
// The presence test only raises admission requirements or permits trying a
// second reconstruction. Equality of the entire record remains mandatory.
fn hasLineageStamp(schema_json: []const u8) bool {
    return std.mem.indexOf(u8, schema_json, "x-antfly-column-lineage") != null or
        std.mem.indexOf(u8, schema_json, "x-antfly-index-lifetimes") != null;
}

pub fn hasStampedSupport(parents: anytype) bool {
    for (parents) |parent| if (parent.support_after) |after| {
        if (hasLineageStamp(after.schema_json)) return true;
    };
    return false;
}

fn supportUpdateMatches(alloc: std.mem.Allocator, before: records.TableRecord, after: records.TableRecord, support_json: []const u8, incarnation: u64, format: @import("../api/tables.zig").SchemaRecordFormat) !bool {
    const expected = try @import("../api/tables.zig").reconstructSchemaUpdateRecord(alloc, &before, support_json, incarnation, format);
    defer table_manager.freeTable(alloc, expected);
    return table_manager.tableDefinitionsEqual(expected, after);
}

/// Initial FK-bearing CREATE has no old child generation. Metadata reserves
/// this candidate invisibly, provisions each child owner under a plan-bound
/// zero-write fence, and publishes only after every parent accepts the new
/// generation. It deliberately does not invent an old schema/source receipt.
pub const InitialCreatePlan = struct {
    /// A child and any UNLOGGED parent can both require an empty reset
    /// during the same boot. Publishing depends on the parents, whose
    /// reset is itself fenced by this plan. Record the hidden lifetime
    /// before any parent work so the recovering boot can settle the plan.
    /// If every external parent is replicated, use forward recovery.
    pub fn needsNativeLifetime(self: *const InitialCreatePlan) bool {
        const child = self.child.sql_persistence orelse return false;
        if (child.kind != .unlogged or self.retirement_scope != .hosted_store or
            self.child_ranges.len != 1 or self.parents.len == 0 or
            self.partition_parent or self.partition_birth != null) return false;
        for (self.parents) |parent| {
            const owner = parent.table.sql_persistence orelse continue;
            if (owner.kind == .unlogged) return true;
        }
        return false;
    }

    pub fn readerPublicationRequired(self: InitialCreatePlan) bool {
        if (self.child.schema_reader_requirements != null) return true;
        for (self.parents) |parent| if (parent.readerPublicationRequired()) return true;
        return false;
    }

    command_fence: ?@import("../system_catalog/command_fence.zig").Fence = null,
    historical_reference_coverage: bool = false,
    sql_owner: ?@import("antfly_local_sources").system_catalog_privileges.Principal = null,
    id: Id,
    expected_incarnation: ?[32]u8 = null,
    catalog_coverage: CatalogCoverage = .legacy,
    retirement_scope: InitialRetirementScope,
    catalog_id: u64,
    expected_catalog_revision: u64,
    tablespace_id: u64 = 0,
    min_ranges_explicit: bool = false,
    child: records.TableRecord,
    child_ranges: []const records.RangeRecord,
    parents: []const Parent,
    /// A preparatory plan has no owner fences yet. The metadata transaction
    /// installs support_after and owns the parent locks before any owner RPC;
    /// a later seal supplies read-index fences against finalized descriptors.
    support_pending: bool = false,
    // Missing on historical plans. Their digest and exact support delta must
    // remain reproducible after restart and across mixed-version replay.
    support_schema_format: @import("../api/tables.zig").SchemaRecordFormat = .legacy,

    /// Parent generations hosted by the hidden child itself. Every child
    /// range installs these scopes atomically with its initial schema/AIC.
    self_transitions: []const Transition = &.{},
    logical_name: []const u8,
    namespace_id: u64,

    constraint_name_admission: ?@import("antfly_local_sources").system_catalog_relation_names.constraint_naming.Admission = null,

    creation_copy: ?@import("initial_creation_copy.zig").Input = null,
    copy_effects: ?@import("initial_creation_copy.zig").Effects = null,
    column_sequences: []const @import("antfly_local_sources").system_catalog_column_sequences.Creation = &.{},
    counter_effects: ?@import("initial_column_sequences.zig").Effects = null,

    partition_parent: bool = false,
    partition_birth: ?@import("initial_partition.zig").Intent = null,

    // The reservation digest pins the owner's recovery protocol. Never
    // reinterpret in-flight work after a coordinator change or an upgrade.
    track_native_lifetime: bool = false,

    pub fn jsonStringify(self: InitialCreatePlan, writer: anytype) !void {
        try writer.beginObject();
        inline for (@typeInfo(InitialCreatePlan).@"struct".field_names) |field_name| {
            const include = if (comptime std.mem.eql(u8, field_name, "track_native_lifetime")) self.track_native_lifetime else if (comptime std.mem.eql(u8, field_name, "command_fence")) self.command_fence != null else if (comptime std.mem.eql(u8, field_name, "partition_birth")) self.partition_birth != null else if (comptime std.mem.eql(u8, field_name, "partition_parent")) self.partition_parent else if (comptime std.mem.eql(u8, field_name, "expected_incarnation")) self.expected_incarnation != null else if (comptime std.mem.eql(u8, field_name, "support_schema_format")) self.support_schema_format != .legacy else if (comptime std.mem.eql(u8, field_name, "creation_copy")) self.creation_copy != null else if (comptime std.mem.eql(u8, field_name, "copy_effects")) self.copy_effects != null else if (comptime std.mem.eql(u8, field_name, "column_sequences")) self.column_sequences.len != 0 else if (comptime std.mem.eql(u8, field_name, "counter_effects")) self.counter_effects != null else if (comptime std.mem.eql(u8, field_name, "sql_owner")) self.sql_owner != null else if (comptime std.mem.eql(u8, field_name, "catalog_coverage")) self.catalog_coverage != .legacy else if (comptime std.mem.eql(u8, field_name, "constraint_name_admission")) self.constraint_name_admission != null else if (comptime std.mem.eql(u8, field_name, "historical_reference_coverage")) self.historical_reference_coverage else true;
            if (include) {
                try writer.objectField(field_name);
                try writer.write(@field(self, field_name));
            }
        }
        try writer.endObject();
    }

    pub fn validate(self: InitialCreatePlan, alloc: std.mem.Allocator) !void {
        if (self.track_native_lifetime and !self.needsNativeLifetime()) return error.InvalidGenerationPublication;
        if (self.command_fence) |fence| try fence.validate();
        if (self.creation_copy) |copy| {
            if (copy.revision != self.expected_catalog_revision) return error.InvalidGenerationPublication;
            try (self.copy_effects orelse return error.InvalidGenerationPublication).validate(alloc, copy, self.child);
        } else if (self.copy_effects != null) return error.InvalidGenerationPublication;
        try @import("initial_column_sequences.zig").validate(alloc, self.child, self.logical_name, self.namespace_id, self.catalog_id, self.column_sequences, self.counter_effects);
        if (self.counter_effects) |effects| if (effects.source_inputs.len != 0 and self.creation_copy == null) return error.InvalidGenerationPublication;
        if (self.sql_owner) |owner| {
            try owner.validate();
            // SQL SET ROLE is not activated for asynchronous initial-FK
            // ownership. The public producer admits only user/bootstrap IDs.
            if (owner.kind != .user and owner.kind != .bootstrap) return error.InvalidGenerationPublication;
        }
        if (self.historical_reference_coverage != try schemaHasUnvalidatedForeignKeys(alloc, self.child.schema_json)) return error.InvalidGenerationPublication;
        if (self.constraint_name_admission) |admission| {
            if (admission.namespace_id != self.namespace_id) return error.InvalidGenerationPublication;
            try admission.validateSchema(alloc, self.child.schema_json);
        }
        if (self.partition_birth) |birth| {
            if (self.partition_parent) return error.InvalidGenerationPublication;
            try birth.validate(alloc, self.child);
        } else if ((try initialPartitionParent(alloc, self.child)) != self.partition_parent) return error.InvalidGenerationPublication;
        if (std.mem.allEqual(u8, &self.id, 0) or self.catalog_id < 3 or self.namespace_id == 0 or
            self.logical_name.len == 0 or self.logical_name.len > 256 or
            self.child.table_id == 0 or self.child.name.len == 0 or
            self.child_ranges.len == 0 or self.child_ranges.len > max_owners or
            (self.parents.len == 0 and self.self_transitions.len == 0 and !self.partition_parent and self.partition_birth == null) or
            self.parents.len > max_constraints or self.self_transitions.len > max_constraints) return error.InvalidGenerationPublication;
        const expected_physical_name = try std.fmt.allocPrint(alloc, "table:{d}", .{self.catalog_id});
        defer alloc.free(expected_physical_name);
        const expected_physical_id = std.hash.Wyhash.hash(0x54424c45, expected_physical_name);
        if (!std.mem.eql(u8, self.child.name, expected_physical_name) or
            self.child.table_id != (if (expected_physical_id == 0) @as(u64, 1) else expected_physical_id))
            return error.InvalidGenerationPublication;
        var parsed = try @import("antfly_local_sources").schema_mod.parseValidatedTableSchema(alloc, self.child.schema_json);
        defer parsed.deinit(alloc);
        if (parsed.storage_mode != .relational) return error.InvalidGenerationPublication;
        const fks = try parsed.relationalForeignKeyDefinitions(alloc);
        defer if (fks.len > 0) alloc.free(fks);
        if (fks.len > max_constraints or (fks.len == 0 and !self.partition_parent and self.partition_birth == null))
            return error.InvalidGenerationPublication;
        var validation_arena = std.heap.ArenaAllocator.init(alloc);
        defer validation_arena.deinit();
        const validation = try @import("antfly_local_sources").schema_relational_foreign_key_target.ChildTargets.init(validation_arena.allocator(), parsed, fks);
        // Consume each constraint exactly once, including self references.
        var unassigned: std.StringHashMapUnmanaged([]const u8) = .empty;
        defer unassigned.deinit(alloc);
        const support = @import("antfly_local_sources").schema_relational_witness_indexes;
        var requirements: std.StringHashMapUnmanaged(std.ArrayList(support.ColumnGroup)) = .empty;
        defer {
            var groups = requirements.valueIterator();
            while (groups.next()) |list| list.deinit(alloc);
            requirements.deinit(alloc);
        }
        for (fks) |fk| {
            if (fk.match == .partial) {
                const group = try requirements.getOrPut(alloc, fk.parent_table);
                if (!group.found_existing) group.value_ptr.* = .empty;
                try group.value_ptr.append(alloc, fk.parent_columns);
            }
            const slot = try unassigned.getOrPut(alloc, fk.name);
            if (slot.found_existing) return error.InvalidGenerationPublication;
            slot.value_ptr.* = fk.parent_table;
        }
        var compiled = try compileCatalogWithCoverage(alloc, parsed, self.child.table_id, null, self.catalog_coverage);
        defer compiled.deinit();
        try table_manager.validateCompleteKeyspaceRanges(self.child_ranges);
        for (self.child_ranges) |range| if (range.table_id != self.child.table_id) return error.InvalidGenerationPublication;
        if (self.child_ranges.len != @as(usize, self.child.min_ranges)) return error.InvalidGenerationPublication;
        var owners = self.child_ranges.len;
        var transitions: usize = self.self_transitions.len;
        var support_changes: usize = 0;
        if (transitions > max_constraints) return error.InvalidGenerationPublication;
        if (self.self_transitions.len != 0)
            try validation.validateParent(alloc, self.child.name, self.child.schema_json);
        for (self.self_transitions, 0..) |transition, ti| {
            try transition.validate(self.child);
            if (transition.expected_generation != null or transition.next_generation == null or
                (ti != 0 and std.mem.order(u8, self.self_transitions[ti - 1].constraint_name, transition.constraint_name) != .lt))
                return error.InvalidGenerationPublication;
            const fk = compiled.catalog.find(.foreign_key, transition.constraint_name) orelse return error.InvalidGenerationPublication;
            if (!std.mem.eql(u8, &fk.generation, &transition.next_generation.?)) return error.InvalidGenerationPublication;
            const parent_name = (unassigned.fetchRemove(transition.constraint_name) orelse return error.InvalidGenerationPublication).value;
            if (!std.mem.eql(u8, self.child.name, parent_name)) return error.InvalidGenerationPublication;
        }
        for (self.parents, 0..) |parent, index| {
            if (parent.table.table_id == 0 or parent.table.table_id == self.child.table_id or
                parent.ranges.len == 0 or parent.ranges.len > max_owners or
                parent.fences.len != (if (self.support_pending) @as(usize, 0) else parent.ranges.len) or parent.transitions.len == 0 or
                parent.transitions.len > max_constraints) return error.InvalidGenerationPublication;
            for (self.parents[0..index]) |prior| if (prior.table.table_id == parent.table.table_id) return error.InvalidGenerationPublication;
            try table_manager.validateCompleteKeyspaceRanges(parent.ranges);
            // Metadata rederives the *only* authorized parent schema delta.
            // A client-supplied support_after may not carry unrelated DDL,
            // placement, index, or policy changes through the lock bypass.
            const support_before = parent.support_before orelse parent.table;
            if (parent.support_before != null and parent.support_after == null) return error.InvalidGenerationPublication;
            const groups = requirements.get(parent.table.name) orelse std.ArrayList(support.ColumnGroup).empty;
            if (try support.ensureCoverageMany(alloc, support_before.schema_json, groups.items)) |support_json| {
                defer alloc.free(support_json);
                support_changes += 1;
                const before = parent.support_before orelse return error.InvalidGenerationPublication;
                const after = parent.support_after orelse return error.InvalidGenerationPublication;
                const pinned_incarnation = try supportIndexIncarnation(alloc, before, after);
                if (!try supportUpdateMatches(alloc, before, after, support_json, pinned_incarnation orelse 1, self.support_schema_format)) {
                    if (self.support_schema_format != .legacy or !hasLineageStamp(after.schema_json) or
                        !try supportUpdateMatches(alloc, before, after, support_json, pinned_incarnation orelse 1, .lineage_v1))
                        return error.InvalidGenerationPublication;
                }
                if (self.support_pending) {
                    if (!table_manager.tableDefinitionsEqual(parent.table, before)) return error.InvalidGenerationPublication;
                } else {
                    var finalized = try table_manager.cloneTable(alloc, after);
                    defer table_manager.freeTable(alloc, finalized);
                    try @import("schema_migration_finalization.zig").apply(alloc, &finalized);
                    if (!table_manager.tableDefinitionsEqual(parent.table, finalized)) return error.InvalidGenerationPublication;
                }
            } else if (parent.support_before != null or parent.support_after != null) {
                return error.InvalidGenerationPublication;
            }
            if (!self.support_pending)
                try validateOwnerFences(self.id, parent.table, parent.ranges, parent.fences, .child_generation_parent);
            // The ingress may have prepared an owned witness index, but a
            // submitted plan is not trusted authority. Pin the support to
            // this exact parent descriptor before metadata locks the owner;
            // begin also compares that descriptor inside its Raft txn.
            if (self.support_pending) {
                const after = parent.support_after orelse parent.table;
                if (after.table_id != parent.table.table_id or !std.mem.eql(u8, after.name, parent.table.name)) return error.InvalidGenerationPublication;
                if (groups.items.len != 0) try validation.validateParent(alloc, after.name, after.schema_json);
            } else {
                if (groups.items.len != 0) try validation.validateParent(alloc, parent.table.name, parent.table.schema_json);
            }
            owners = std.math.add(usize, owners, parent.ranges.len) catch return error.InvalidGenerationPublication;
            transitions = std.math.add(usize, transitions, parent.transitions.len) catch return error.InvalidGenerationPublication;
            if (owners > max_owners or transitions > max_constraints) return error.InvalidGenerationPublication;
            for (parent.transitions, 0..) |transition, ti| {
                try transition.validate(self.child);
                if (transition.expected_generation != null or transition.next_generation == null or
                    (ti != 0 and std.mem.order(u8, parent.transitions[ti - 1].constraint_name, transition.constraint_name) != .lt))
                    return error.InvalidGenerationPublication;
                const fk = compiled.catalog.find(.foreign_key, transition.constraint_name) orelse return error.InvalidGenerationPublication;
                if (!std.mem.eql(u8, &fk.generation, &transition.next_generation.?)) return error.InvalidGenerationPublication;
                const parent_name = (unassigned.fetchRemove(transition.constraint_name) orelse return error.InvalidGenerationPublication).value;
                if (!std.mem.eql(u8, parent.table.name, parent_name)) return error.InvalidGenerationPublication;
            }
        }
        if (self.support_pending and support_changes == 0) return error.InvalidGenerationPublication;
        if (transitions != fks.len) return error.InvalidGenerationPublication;
        const group_ids = try alloc.alloc(u64, owners);
        defer alloc.free(group_ids);
        var group_index: usize = 0;
        for (self.child_ranges) |range| {
            group_ids[group_index] = range.group_id;
            group_index += 1;
        }
        for (self.parents) |parent| for (parent.ranges) |range| {
            group_ids[group_index] = range.group_id;
            group_index += 1;
        };
        stable_sort.sort(u64, group_ids, {}, std.sort.asc(u64));
        for (group_ids[1..], 1..) |group_id, index| {
            if (group_id == group_ids[index - 1]) return error.InvalidGenerationPublication;
        }
        if (unassigned.count() != 0) return error.InvalidGenerationPublication;
    }

    pub fn digest(self: InitialCreatePlan, alloc: std.mem.Allocator) !Digest {
        try self.validate(alloc);
        const json = try std.json.Stringify.valueAlloc(alloc, self, .{});
        defer alloc.free(json);
        if (json.len > max_bytes) return error.InvalidGenerationPublication;
        var result: Digest = undefined;
        std.crypto.hash.Blake3.hash(json, &result, .{});
        return result;
    }

    pub const CandidateIdentity = struct {
        schema_version: u32,
        schema_digest: Digest,
        public_schema_json_digest: Digest,
        catalog_digest: Digest,
    };

    pub fn candidateIdentity(self: InitialCreatePlan, alloc: std.mem.Allocator) !CandidateIdentity {
        var parsed = try @import("antfly_local_sources").schema_mod.parseValidatedTableSchema(alloc, self.child.schema_json);
        defer parsed.deinit(alloc);
        var compiled = try compileCatalogWithCoverage(alloc, parsed, self.child.table_id, null, self.catalog_coverage);
        defer compiled.deinit();
        var json_digest: Digest = undefined;
        std.crypto.hash.Blake3.hash(self.child.schema_json, &json_digest, .{});
        var catalog_digest: Digest = undefined;
        std.crypto.hash.Blake3.hash(compiled.value, &catalog_digest, .{});
        return .{ .schema_version = parsed.version, .schema_digest = compiled.catalog.schema_digest, .public_schema_json_digest = json_digest, .catalog_digest = catalog_digest };
    }

    pub fn verifyChildReceipt(self: InitialCreatePlan, identity: CandidateIdentity, plan_digest: Digest, receipt: @import("../api/relational_fk_generation_publication.zig").InitialChildReceipt) !void {
        if (receipt.native_attestation) |native| {
            try receipt.validate(.{
                .plan_id = self.id,
                .child_table_id = self.child.table_id,
                .child_table_name = self.child.name,
                .child_group_id = receipt.child_group_id,
                .action = receipt.action,
            });
            try self.requireNativeChildBinding(identity, plan_digest, native.binding);
        } else if (receipt.native_position == null and (receipt.applied_term == 0 or receipt.applied_index == 0)) return error.InvalidGenerationPublication;
        if (!std.mem.eql(u8, &receipt.plan_id, &self.id) or
            receipt.child_table_id != self.child.table_id or
            !std.mem.eql(u8, &receipt.plan_digest, &plan_digest) or
            receipt.schema_version != identity.schema_version or
            !std.mem.eql(u8, &receipt.schema_digest, &identity.schema_digest) or
            !std.mem.eql(u8, &receipt.public_schema_json_digest, &identity.public_schema_json_digest) or
            !std.mem.eql(u8, &receipt.catalog_digest, &identity.catalog_digest) or
            receipt.row_count != 0)
            return error.InvalidGenerationPublication;
        const range = for (self.child_ranges) |candidate| {
            if (candidate.group_id == receipt.child_group_id) break candidate;
        } else return error.InvalidGenerationPublication;
        if (receipt.native_attestation == null) {
            _ = try receipt.position();
            try @import("../api/relational_fk_generation_publication.zig").requireCapturedPosition(receipt, if (self.retirement_scope == .hosted_store) self.child.sql_persistence else null, receipt.namespace);
        }
        if (receipt.namespace.table_id != self.child.table_id or
            receipt.namespace.shard_id != table_manager.rangeDocIdentityShardId(range) or
            receipt.namespace.range_id != table_manager.rangeDocIdentityRangeId(range))
            return error.InvalidGenerationPublication;
    }

    fn requireNativeChildBinding(self: InitialCreatePlan, candidate: CandidateIdentity, digest_value: Digest, proof: @import("sql/relation_lifecycle/attestation.zig").SignedBinding) !void {
        const descriptor = self.child.sql_persistence orelse return error.InvalidGenerationPublication;
        const scope = proof.creation_scope orelse return error.InvalidGenerationPublication;
        if (descriptor.kind != .unlogged or self.child_ranges.len != 1) return error.InvalidGenerationPublication;
        const range = self.child_ranges[0];
        const binding = proof.binding;
        try proof.verify();
        if (!binding.descriptor.eql(descriptor) or binding.has_user_data or binding.has_transaction_state or
            (proof.kind == .initialized and !std.mem.eql(u8, &binding.native_instance, &descriptor.generation_instance)) or
            binding.table_id != self.child.table_id or binding.shard_id != table_manager.rangeDocIdentityShardId(range) or
            binding.range_id != table_manager.rangeDocIdentityRangeId(range) or binding.schema_version != candidate.schema_version or
            !std.mem.eql(u8, &scope.plan_id, &self.id) or !std.mem.eql(u8, &scope.plan_digest, &digest_value))
            return error.InvalidGenerationPublication;
    }

    pub fn verifyParentReceipt(self: InitialCreatePlan, alloc: std.mem.Allocator, plan_digest: Digest, receipt: @import("../api/relational_fk_generation_publication.zig").Receipt) !void {
        _ = try receipt.position();
        if (!std.mem.eql(u8, &receipt.plan_id, &self.id) or
            receipt.child_table_id != self.child.table_id or
            !std.mem.eql(u8, &receipt.decision_digest, &plan_digest))
            return error.InvalidGenerationPublication;
        const parent = for (self.parents) |candidate| {
            if (candidate.table.table_id == receipt.parent_table_id) break candidate;
        } else return error.InvalidGenerationPublication;
        const range = for (parent.ranges) |candidate| {
            if (candidate.group_id == receipt.parent_group_id) break candidate;
        } else return error.InvalidGenerationPublication;
        try @import("../api/relational_fk_generation_publication.zig").requireCapturedPosition(receipt, parent.table.sql_persistence, .{ .table_id = parent.table.table_id, .shard_id = table_manager.rangeDocIdentityShardId(range), .range_id = table_manager.rangeDocIdentityRangeId(range) });
        const admission = @import("antfly_local_sources").storage_db_relational_integrity_generation_admission;
        const transitions = try alloc.alloc(admission.Transition, parent.transitions.len);
        defer alloc.free(transitions);
        for (parent.transitions, transitions) |transition, *out| out.* = .{
            .child_table_id = transition.child_table_id,
            .child_table_name = transition.child_table_name,
            .constraint_name = transition.constraint_name,
            .expected_generation = null,
            .next_generation = transition.next_generation,
            .plan_id = self.id,
            .decision_digest = plan_digest,
        };
        if (!std.mem.eql(u8, &receipt.transitions_digest, &try admission.transitionsDigest(transitions)))
            return error.InvalidGenerationPublication;
    }
};

/// Derived from the committed immutable plan, never a supervisor-supplied
/// index name. A parent owner must prove each selected witness is ready before
/// it can durably stage the new child generation.
pub fn initialPartialSupportNames(alloc: std.mem.Allocator, child_json: []const u8, parent: records.TableRecord) ![]const []const u8 {
    var child = try @import("antfly_local_sources").schema_mod.parseValidatedTableSchema(alloc, child_json);
    defer child.deinit(alloc);
    const fks = try child.relationalForeignKeyDefinitions(alloc);
    defer if (fks.len != 0) alloc.free(fks);
    var needs_support = false;
    for (fks) |fk| if (fk.match == .partial and std.mem.eql(u8, fk.parent_table, parent.name)) {
        needs_support = true;
        break;
    };
    if (!needs_support) return &.{};
    var parent_schema = try @import("antfly_local_sources").schema_mod.parseValidatedTableSchema(alloc, parent.schema_json);
    defer parent_schema.deinit(alloc);
    var names: std.ArrayList([]const u8) = .empty;
    for (fks) |fk| {
        if (fk.match != .partial or !std.mem.eql(u8, fk.parent_table, parent.name)) continue;
        const selected = try @import("antfly_local_sources").schema_relational_witness_indexes.supportNames(alloc, parent_schema, fk.parent_columns);
        defer alloc.free(selected);
        for (selected) |name| {
            var seen = false;
            for (names.items) |existing| if (std.mem.eql(u8, existing, name)) {
                seen = true;
                break;
            };
            if (!seen) try names.append(alloc, try alloc.dupe(u8, name));
        }
    }
    return names.toOwnedSlice(alloc);
}

/// The private owner receives only this identity request. Metadata derives
/// the candidate and exact owner descriptor from a committed read-index cut;
/// neither the worker nor the caller may supply schema bytes or a route.
pub const InitialChildDecisionRequest = struct {
    plan_id: Id,
    child_table_id: u64,
    child_group_id: u64,
    action: @import("../api/relational_fk_generation_publication.zig").InitialChildAction,
};

pub const InitialCreatePrepareRequest = @import("relation_create.zig").Request;
pub const InitialCreatePrepare = @import("relation_create.zig").Prepared;

pub const InitialChildDecision = struct {
    remote_parent_loss: bool = false,
    track_native_lifetime: bool = false,
    catalog_coverage: CatalogCoverage = .legacy,
    plan_id: Id,
    plan_digest: Digest,
    revision: u64,
    phase: enum { provisioning_child, canceling, published_hidden, publishing_child },
    child: records.TableRecord,
    range: records.RangeRecord,
    catalog_b64: []const u8,
    catalog_digest: Digest,
    schema_digest: Digest,
    metadata_group_id: u64,
    metadata_incarnation: @import("antfly_local_sources").metadata_incarnation.MetadataClusterIncarnation,
    metadata_epoch: u64,
    routable: bool = false,

    pub fn jsonStringify(self: InitialChildDecision, writer: anytype) !void {
        try writeCoverageFields(self, writer);
    }

    pub fn validate(self: InitialChildDecision) !void {
        if (self.remote_parent_loss and (!self.track_native_lifetime or self.phase != .canceling)) return error.InvalidGenerationPublication;
        if (self.track_native_lifetime) {
            const descriptor = self.child.sql_persistence orelse return error.InvalidGenerationPublication;
            if (descriptor.kind != .unlogged) return error.InvalidGenerationPublication;
        }
        if (std.mem.allEqual(u8, &self.plan_id, 0) or std.mem.allEqual(u8, &self.plan_digest, 0) or
            self.revision == 0 or self.child.table_id == 0 or self.range.table_id != self.child.table_id or
            self.range.group_id == 0 or self.metadata_group_id == 0 or
            self.catalog_b64.len == 0 or self.catalog_b64.len > std.base64.standard.Encoder.calcSize(integrity_catalog.max_catalog_bytes) or
            std.mem.allEqual(u8, &self.catalog_digest, 0) or std.mem.allEqual(u8, &self.schema_digest, 0) or self.routable)
            return error.InvalidGenerationPublication;
    }
};

pub const InitialParentDecision = struct {
    remote_parent_loss: bool = false,
    replicated_parent_loss: bool = false,
    phase: InitialPhase,
    metadata_group_id: u64,
    metadata_incarnation: @import("antfly_local_sources").metadata_incarnation.MetadataClusterIncarnation,
    metadata_epoch: u64,
    plan_digest: Digest,
    fence: topology.Fence,
    transitions: []const Transition,
    parent_table: records.TableRecord,
    parent_range: records.RangeRecord,
    partial_support_indexes: []const []const u8,

    pub fn jsonStringify(self: InitialParentDecision, writer: anytype) !void {
        try writer.beginObject();
        inline for (@typeInfo(InitialParentDecision).@"struct".field_names) |field| {
            // Older data owners can still execute ordinary parent work.
            if (comptime !std.mem.eql(u8, field, "replicated_parent_loss")) {
                try writer.objectField(field);
                try writer.write(@field(self, field));
            } else if (self.replicated_parent_loss) {
                try writer.objectField(field);
                try writer.write(true);
            }
        }
        try writer.endObject();
    }
};

pub const InitialPhase = enum {
    preparing_support,
    provisioning_child,
    staging_parents,
    activating_parents,
    acknowledging_parents,
    published_hidden,
    publishing_child,
    published,
    canceling,
    canceled,
};

/// A reference to an independently authenticated boot. Metadata rechecks
/// this claim and every participating physical lifetime in the apply txn.
pub const InitialLoss = struct {
    phase: InitialPhase,
    physical_root_incarnation: u128,
    generation: u64,
    claim_digest: Digest,
    child_digest: Digest,

    pub fn eligible(phase: InitialPhase) bool {
        return switch (phase) {
            .provisioning_child, .staging_parents, .activating_parents, .acknowledging_parents, .published_hidden, .publishing_child, .canceling => true,
            .preparing_support, .published, .canceled => false,
        };
    }
};

/// Reference to a registered unclean boot of a remote unlogged parent.
/// Authority comes from the boot and lifetime rows in the apply transaction.
pub const ParentBootLoss = struct {
    table_id: u64,
    generation: u64,
    claim_digest: Digest,
    image_digest: Digest,

    fn validate(self: ParentBootLoss) !void {
        if (self.table_id == 0 or self.generation == 0 or std.mem.allEqual(u8, &self.claim_digest, 0) or std.mem.allEqual(u8, &self.image_digest, 0))
            return error.InvalidGenerationPublication;
    }
};

pub const InitialCommand = struct {
    // A live child's cancellation needs the lifetime-aware decoder. The
    // historical parent loss after an already lost child keeps its old wire.
    track_native_lifetime: bool = false,
    parent_boot_loss: ?ParentBootLoss = null,
    remote_parent_loss: bool = false,
    lost_native_boot: ?InitialLoss = null,
    catalog_coverage: CatalogCoverage = .legacy,
    plan_id: Id,
    child_table_id: u64,
    expected_revision: u64,
    action: enum { begin, seal_support, child_provisioned, adopt_native_child, recover_native_child, resume_native_child, replace_native_child, replace_native_child_store, parent_staged, parent_activated, parent_acknowledged, child_released, publish_child, partition_reconcile, cancel, cancel_unpublished, cancel_native_unpublished, cancel_native_lost, child_canceled, parent_canceled },
    plan: ?InitialCreatePlan = null,
    child_receipt: ?@import("../api/relational_fk_generation_publication.zig").InitialChildReceipt = null,
    parent_receipt: ?@import("../api/relational_fk_generation_publication.zig").Receipt = null,
    native_child_adoption: ?@import("sql/relation_lifecycle/attestation.zig").SignedBinding = null,
    native_child_adoption_mldsa87: ?@import("detached_proof.zig").EncodedSignature = null,

    pub fn jsonStringify(self: InitialCommand, writer: anytype) !void {
        try writeCoverageFields(self, writer);
    }

    /// Only an ordinary cancellation can take either unpublished-image
    /// shortcut. Boot loss is a distinct transactional retirement decision.
    pub fn isPlainCancel(self: *const InitialCommand) bool {
        return self.action == .cancel and self.lost_native_boot == null and self.parent_boot_loss == null;
    }

    /// A reservation can outlive the quorum which admitted it. The child
    /// provisioner and the partition parent's validation journal can need
    /// different proofs. Enroll both before reserving the child root.
    pub fn recoveryDecoderVersion(self: *const InitialCommand, replicated_parent_version: u16) u16 {
        const protocol = @import("topology_protocol.zig");
        if (self.track_native_lifetime) return protocol.native_fk_lifetime_version;
        if (self.action != .begin) return 0;
        const plan = if (self.plan) |*value| value else return 0;
        if (plan.retirement_scope != .hosted_store) return 0;
        const child: u16 = if (plan.track_native_lifetime) protocol.native_fk_lifetime_version else if (plan.child.sql_persistence != null) protocol.native_initial_fk_provision_recovery_version else 0;
        const birth = if (plan.partition_birth) |*value| value else return child;
        const parent = if (birth.parent_before.sql_persistence != null) protocol.index_command_fence_version else replicated_parent_version;
        return @max(child, parent);
    }

    /// Fresh work on an existing reservation needs the same activation as
    /// begin. Classify by the owner evidence, even if a signature is absent.
    pub fn requiresNativeChildActivation(self: *const InitialCommand) bool {
        if (self.native_child_adoption != null) return true;
        if (self.child_receipt) |*receipt| return receipt.native_attestation != null or receipt.native_position != null;
        if (self.plan) |*plan| return plan.retirement_scope == .hosted_store and plan.child.sql_persistence != null;
        return false;
    }

    pub fn hasHybridChildProof(self: InitialCommand) bool {
        const receipt = self.child_receipt orelse return false;
        const proof = receipt.root_attestation orelse return false;
        return proof.mldsa87 != null;
    }

    pub fn validateShape(self: InitialCommand) !void {
        if (self.track_native_lifetime and self.parent_boot_loss == null) return error.InvalidGenerationPublication;
        if (self.parent_boot_loss) |loss| {
            if (self.action != .cancel or self.lost_native_boot != null) return error.InvalidGenerationPublication;
            try loss.validate();
        }
        if (self.remote_parent_loss and self.lost_native_boot == null) return error.InvalidGenerationPublication;
        if (self.lost_native_boot) |loss| {
            if (self.action != .cancel or !InitialLoss.eligible(loss.phase) or loss.physical_root_incarnation == 0 or loss.generation == 0 or std.mem.allEqual(u8, &loss.claim_digest, 0) or
                std.mem.allEqual(u8, &loss.child_digest, 0)) return error.InvalidGenerationPublication;
        }
        if (std.mem.allEqual(u8, &self.plan_id, 0) or self.child_table_id == 0) return error.InvalidGenerationPublication;
        if (self.plan) |plan| if (plan.catalog_coverage != self.catalog_coverage) return error.InvalidGenerationPublication;
        if (self.native_child_adoption_mldsa87 != null and self.native_child_adoption == null) return error.InvalidGenerationPublication;
        if ((self.native_child_adoption != null) != (self.action == .adopt_native_child or self.action == .recover_native_child or self.action == .resume_native_child or self.action == .replace_native_child or self.action == .replace_native_child_store)) return error.InvalidGenerationPublication;
        switch (self.action) {
            .recover_native_child => if (self.expected_revision == 0 or self.native_child_adoption.?.kind != .adopted or
                self.plan != null or self.parent_receipt != null or self.child_receipt == null or
                self.child_receipt.?.action != .provision or self.child_receipt.?.native_attestation == null)
                return error.InvalidGenerationPublication,
            .adopt_native_child, .resume_native_child, .replace_native_child, .replace_native_child_store => if (self.expected_revision == 0 or self.native_child_adoption.?.kind != .adopted or
                self.plan != null or self.child_receipt != null or self.parent_receipt != null) return error.InvalidGenerationPublication,
            .begin => if (self.expected_revision != 0 or self.plan == null or self.child_receipt != null or self.parent_receipt != null or
                !std.mem.eql(u8, &self.plan_id, &self.plan.?.id) or self.child_table_id != self.plan.?.child.table_id) return error.InvalidGenerationPublication,
            .seal_support => if (self.expected_revision == 0 or self.plan == null or self.plan.?.support_pending or self.child_receipt != null or self.parent_receipt != null or
                !std.mem.eql(u8, &self.plan_id, &self.plan.?.id) or self.child_table_id != self.plan.?.child.table_id) return error.InvalidGenerationPublication,
            .child_provisioned, .child_released, .child_canceled => if (self.expected_revision == 0 or self.plan != null or self.child_receipt == null or self.parent_receipt != null) return error.InvalidGenerationPublication,
            .parent_staged, .parent_activated, .parent_acknowledged, .parent_canceled => if (self.expected_revision == 0 or self.plan != null or self.child_receipt != null or self.parent_receipt == null) return error.InvalidGenerationPublication,
            .publish_child, .partition_reconcile, .cancel, .cancel_unpublished, .cancel_native_unpublished, .cancel_native_lost => if (self.expected_revision == 0 or self.plan != null or self.child_receipt != null or self.parent_receipt != null) return error.InvalidGenerationPublication,
        }
    }
};

/// A committed initial FK command can be a stale no-op. Bind the reply
/// to the complete publication produced by its aborting preflight. The
/// owner returns the stored bytes unchanged, including across its ABI.
pub const InitialConfirmation = struct {
    digest: Digest,

    pub fn capture(bytes: []const u8) InitialConfirmation {
        var result: InitialConfirmation = undefined;
        std.crypto.hash.Blake3.hash(bytes, &result.digest, .{});
        return result;
    }

    pub fn requireObserved(self: InitialConfirmation, observed: []const u8) !void {
        const actual = capture(observed);
        if (!std.mem.eql(u8, &self.digest, &actual.digest)) return error.MetadataMutationOutcomeUnknown;
    }
};

pub const InitialPublication = struct {
    // A parent can lose its boot while the signed private child is live.
    // Keep the original receipt frontier and the exact root for terminal GC.
    parent_retirement: ?struct { phase: InitialPhase, physical_root_incarnation: u128 } = null,
    lost_parent_boots: []const ParentBootLoss = &.{},
    lost_native_boot: ?InitialLoss = null,
    // Stored with the hidden job until the public lifetime takes ownership.
    // The immutable plan and the work revision do not change on boot adoption.
    native_initialized: ?@import("sql/relation_lifecycle/attestation.zig").SignedBinding = null,
    plan: InitialCreatePlan,
    plan_digest: Digest,
    candidate: InitialCreatePlan.CandidateIdentity,
    revision: u64,
    phase: InitialPhase,
    child_provisioned: []const Receipt = &.{},
    parent_staged: []const Receipt = &.{},
    parent_activated: []const Receipt = &.{},
    parent_acknowledged: []const Receipt = &.{},
    child_released: []const Receipt = &.{},
    child_canceled: []const Receipt = &.{},
    parent_canceled: []const Receipt = &.{},

    native_child_binding: ?@import("sql/relation_lifecycle/attestation.zig").SignedBinding = null,
    native_child_adoption: ?@import("sql/relation_lifecycle/attestation.zig").SignedBinding = null,
    native_child_resumed: bool = false,
    native_child_replaced: bool = false,
    native_child_store_replaced: bool = false,
    partition_journal: ?@import("schema_validation/read.zig").Lookup = null,
    partition_ready: bool = false,
    unpublished_cancellation: bool = false,
    native_unpublished_cancellation: bool = false,

    pub fn jsonStringify(self: InitialPublication, writer: anytype) !void {
        try writer.beginObject();
        inline for (@typeInfo(InitialPublication).@"struct".field_names) |field| {
            const include = if (comptime std.mem.eql(u8, field, "parent_retirement")) self.parent_retirement != null else if (comptime std.mem.eql(u8, field, "lost_parent_boots")) self.lost_parent_boots.len != 0 else if (comptime std.mem.eql(u8, field, "lost_native_boot")) self.lost_native_boot != null else if (comptime std.mem.eql(u8, field, "native_initialized")) self.native_initialized != null else if (comptime std.mem.eql(u8, field, "native_child_binding")) self.native_child_binding != null else if (comptime std.mem.eql(u8, field, "native_child_adoption")) self.native_child_adoption != null else if (comptime std.mem.eql(u8, field, "native_child_resumed")) self.native_child_resumed else if (comptime std.mem.eql(u8, field, "native_child_replaced")) self.native_child_replaced else if (comptime std.mem.eql(u8, field, "native_child_store_replaced")) self.native_child_store_replaced else if (comptime std.mem.eql(u8, field, "partition_journal")) self.partition_journal != null else if (comptime std.mem.eql(u8, field, "partition_ready")) self.partition_ready else if (comptime std.mem.eql(u8, field, "unpublished_cancellation")) self.unpublished_cancellation else if (comptime std.mem.eql(u8, field, "native_unpublished_cancellation")) self.native_unpublished_cancellation else true;
            if (include) {
                try writer.objectField(field);
                try writer.write(@field(self, field));
            }
        }
        try writer.endObject();
    }

    pub fn partitionReference(self: InitialPublication) !@import("initial_partition.zig").Reference {
        if (self.plan.partition_birth == null) return error.InvalidGenerationPublication;
        const reference: @import("initial_partition.zig").Reference = .{
            .initial_id = self.plan.id,
            .child_table_id = self.plan.child.table_id,
            .admission_digest = self.plan_digest,
        };
        try reference.validate();
        return reference;
    }

    /// Persist this successor together with native journal admission.
    pub fn linkPartitionJournal(self: InitialPublication, alloc: std.mem.Allocator, head: @import("schema_validation/publication.zig").Head) !InitialPublication {
        const birth = self.plan.partition_birth orelse return error.InvalidGenerationPublication;
        try head.validate();
        if (self.phase != .provisioning_child or self.child_provisioned.len != self.plan.child_ranges.len or
            self.partition_journal != null or head.phase != .validating or head.table_id != birth.parent_before.table_id or
            std.mem.eql(u8, &head.id, &self.plan.id) or !std.meta.eql(head.initial_partition, @as(?@import("initial_partition.zig").Reference, try self.partitionReference())))
            return error.GenerationPublicationChanged;
        var next = self;
        next.revision = std.math.add(u64, self.revision, 1) catch return error.GenerationPublicationChanged;
        next.partition_journal = .fromHead(head);
        try next.validateState(alloc);
        return next;
    }

    /// The metadata writer loads the retained head to establish readiness.
    pub fn markPartitionReady(self: InitialPublication, alloc: std.mem.Allocator, head: @import("schema_validation/publication.zig").Head) !InitialPublication {
        const lookup = self.partition_journal orelse return error.InvalidGenerationPublication;
        try lookup.require(head);
        if (self.phase != .provisioning_child or self.partition_ready or head.phase != .installed or
            head.publication_revision != 0 or !std.meta.eql(head.initial_partition, @as(?@import("initial_partition.zig").Reference, try self.partitionReference())))
            return error.GenerationPublicationChanged;
        var next = self;
        next.revision = std.math.add(u64, self.revision, 1) catch return error.GenerationPublicationChanged;
        next.partition_ready = true;
        next.phase = if (self.plan.parents.len == 0) .published_hidden else .staging_parents;
        try next.validateState(alloc);
        return next;
    }

    /// Child retirement starts only after the parent owners confirm cancellation.
    pub fn markPartitionCanceled(self: InitialPublication, alloc: std.mem.Allocator, head: @import("schema_validation/publication.zig").Head) !InitialPublication {
        const lookup = self.partition_journal orelse return error.InvalidGenerationPublication;
        try lookup.require(head);
        if (self.phase != .provisioning_child or self.partition_ready or head.phase != .canceled or
            !std.meta.eql(head.initial_partition, @as(?@import("initial_partition.zig").Reference, try self.partitionReference())))
            return error.GenerationPublicationChanged;
        var next = self;
        next.revision = std.math.add(u64, self.revision, 1) catch return error.GenerationPublicationChanged;
        next.phase = .canceling;
        try next.validateState(alloc);
        return next;
    }

    pub fn remoteParent(self: InitialPublication, table: records.TableRecord) bool {
        const child = self.plan.child.sql_persistence orelse return false;
        const parent = table.sql_persistence orelse return false;
        return child.owner_node_id != parent.owner_node_id or child.owner_store_id != parent.owner_store_id;
    }

    // The child boot only fences native owners on that same boot. A
    // replicated parent can never present a native boot-loss substitute.
    pub fn requiresParentRetirement(self: InitialPublication, table: records.TableRecord) bool {
        return if (table.sql_persistence == null) self.plan.track_native_lifetime else self.remoteParent(table);
    }

    pub fn hasRemoteParent(self: InitialPublication) bool {
        for (self.plan.parents) |parent| if (self.requiresParentRetirement(parent.table)) return true;
        return false;
    }

    /// The reservation and signed physical root are checked by the caller.
    /// An absent stamp can only describe a never-provisioned private child.
    /// Even a pristine image cannot replace a missing stamp after an ACK.
    pub fn requireUnstampedChild(self: InitialPublication, image: records.RelationPersistence.UnpublishedImageInspection) !void {
        const missing = error.InitialChildRetirementProofUnavailable;
        const phase = if (self.lost_native_boot) |loss| loss.phase else self.phase;
        if (phase != .provisioning_child or self.child_provisioned.len != 0 or self.parent_staged.len != 0 or
            self.child_canceled.len != 0 or self.child_released.len != 0 or self.plan.partition_birth != null or
            !image.primary_present or !image.catalog_present or image.initial_child != null or
            image.has_user_data != false or image.has_transaction_state != false or image.bootstrap_scope != null or image.image_attempt != null)
            return missing;
        const fingerprint = image.pristine_catalog_fingerprint orelse return missing;
        if (std.mem.allEqual(u8, &fingerprint, 0)) return missing;
        if (self.native_initialized) |signed| {
            if (!std.mem.eql(u8, &signed.binding.catalog_fingerprint, &fingerprint)) return error.InitialChildPublicationChanged;
        } else if (self.phase != .canceled or self.lost_native_boot == null) return missing;
    }

    pub fn parentLost(self: InitialPublication, table_id: u64) bool {
        for (self.lost_parent_boots) |loss| if (loss.table_id == table_id) return true;
        return false;
    }

    pub fn mustCancelParent(self: InitialPublication, table: records.TableRecord) bool {
        // A live child has not fenced its colocated parents. They must
        // acknowledge cancellation just like every other surviving owner.
        return !self.parentLost(table.table_id) and (self.lost_native_boot == null or self.requiresParentRetirement(table));
    }

    pub fn needsParentRetirement(self: InitialPublication) bool {
        return self.nextParent(self.parent_canceled, .cancel) != null;
    }

    fn parentFrontier(self: InitialPublication, phase: InitialPhase) ?InitialWork.Target {
        return switch (phase) {
            .staging_parents => self.nextParent(self.parent_staged, .stage),
            .activating_parents => self.nextParent(self.parent_activated, .activate),
            .acknowledging_parents => self.nextParent(self.parent_acknowledged, .acknowledge),
            else => null,
        };
    }

    /// Loss is an alternative only to the exact next owner operation. Once
    /// every parent ACK exists the child release may already have happened.
    pub fn canLoseParent(self: InitialPublication, table_id: u64) bool {
        const pending = if (self.phase == .canceling and (self.lost_native_boot != null or self.parent_retirement != null))
            self.nextParent(self.parent_canceled, .cancel)
        else if (self.phase != .canceling)
            self.parentFrontier(self.phase)
        else
            null;
        const target = pending orelse return false;
        if (target.parent.table_id != table_id) return false;
        if (self.lost_native_boot == null and (!self.plan.track_native_lifetime or !self.plan.needsNativeLifetime() or
            self.native_initialized == null or self.plan.support_pending or self.child_canceled.len != 0 or self.child_released.len != 0)) return false;
        for (self.plan.parents) |parent| {
            if (parent.table.table_id != table_id) continue;
            return self.remoteParent(parent.table) and parent.table.sql_persistence.?.kind == .unlogged;
        }
        return false;
    }

    pub fn effectiveNativeChildBinding(self: InitialPublication) ?@import("sql/relation_lifecycle/attestation.zig").SignedBinding {
        return self.native_child_adoption orelse self.native_child_binding;
    }

    pub fn canAdoptNativeChild(self: InitialPublication) bool {
        if (self.native_child_binding == null) return false;
        return switch (self.phase) {
            .provisioning_child, .staging_parents, .activating_parents, .acknowledging_parents, .published_hidden, .publishing_child => true,
            else => false,
        };
    }

    /// Once parent work can have reached another shard, keep driving the
    /// existing plan forward. An unused child may resume on the original image or a verified successor.
    pub fn canResumeNativeChild(self: InitialPublication) bool {
        return self.canAdoptNativeChild() and self.plan.parents.len != 0 and switch (self.phase) {
            .staging_parents, .activating_parents, .acknowledging_parents, .published_hidden, .publishing_child => true,
            else => false,
        };
    }

    fn requireSameNativeChildImage(
        self: InitialPublication,
        before: @import("sql/relation_lifecycle/attestation.zig").SignedBinding,
        after: @import("sql/relation_lifecycle/attestation.zig").SignedBinding,
        replacement: bool,
        store_replacement: bool,
    ) !void {
        try self.plan.requireNativeChildBinding(self.candidate, self.plan_digest, after);
        if (after.kind != .adopted or after.boot_generation <= before.boot_generation or
            after.metadata_group_id != before.metadata_group_id or !before.identity.sameStore(after.identity) or
            (!std.meta.eql(before.identity, after.identity)) != store_replacement or
            !std.mem.eql(u8, &before.binding.schema_digest, &after.binding.schema_digest) or
            before.binding.catalog_generation != after.binding.catalog_generation or
            !std.mem.eql(u8, &before.binding.catalog_fingerprint, &after.binding.catalog_fingerprint) or
            (before.binding.physical_root_incarnation != after.binding.physical_root_incarnation) != replacement)
            return error.InitialChildRootReceiptChanged;
    }

    pub fn canCancelUnpublished(self: InitialPublication) bool {
        // Parent stage decisions are only available in .staging_parents.
        // Until then, hidden child images can be fenced and retired by the
        // signed per-store cleanup lane without another shard command.
        return self.phase == .provisioning_child and self.canRetireUnpublished();
    }

    pub fn canCancelNativeUnpublished(self: InitialPublication) bool {
        // A signed lifetime owns its own retirement journal and loss decision.
        if (self.native_initialized != null) return false;
        if (!self.canRetireNativeUnpublished()) return false;
        return switch (self.phase) {
            .preparing_support, .provisioning_child => true,
            // A self-only plan has no external parent effects to unwind,
            // even if the exact physical release has already been recorded.
            .published_hidden, .publishing_child => self.plan.parents.len == 0,
            else => false,
        };
    }

    fn canRetireNativeUnpublished(self: InitialPublication) bool {
        const native = self.plan.child.sql_persistence orelse return false;
        return native.kind == .unlogged and self.plan.child_ranges.len == 1 and self.hasNoCompletedParentWork() and
            (self.child_released.len == 0 or self.plan.parents.len == 0);
    }

    fn hasNoCompletedParentWork(self: InitialPublication) bool {
        return self.plan.retirement_scope == .hosted_store and
            self.plan.partition_birth == null and self.partition_journal == null and
            self.parent_staged.len == 0 and self.parent_activated.len == 0 and
            self.parent_acknowledged.len == 0 and self.parent_canceled.len == 0 and self.child_canceled.len == 0;
    }

    fn canRetireUnpublished(self: InitialPublication) bool {
        return !self.plan.track_native_lifetime and self.native_initialized == null and self.hasNoCompletedParentWork() and self.child_released.len == 0;
    }

    pub fn apply(self: InitialPublication, alloc: std.mem.Allocator, command: InitialCommand) !InitialPublication {
        try command.validateShape();
        if (self.lost_native_boot != null and (self.phase != .canceling or (command.action != .parent_canceled and command.parent_boot_loss == null))) return error.GenerationPublicationChanged;
        if (self.parent_retirement != null and (self.phase != .canceling or (command.action != .parent_canceled and
            command.action != .child_canceled and command.parent_boot_loss == null and command.lost_native_boot == null)))
            return error.GenerationPublicationChanged;
        if (self.parent_retirement != null and command.action == .child_canceled and self.needsParentRetirement())
            return error.GenerationPublicationChanged;
        if (command.catalog_coverage != self.plan.catalog_coverage or command.action == .begin or command.child_table_id != self.plan.child.table_id or
            !std.mem.eql(u8, &command.plan_id, &self.plan.id) or command.expected_revision != self.revision)
            return error.GenerationPublicationChanged;
        var next = self;
        next.revision = std.math.add(u64, self.revision, 1) catch return error.GenerationPublicationChanged;
        switch (command.action) {
            .begin, .partition_reconcile => return error.InvalidGenerationPublication,
            .seal_support => {
                if (self.phase != .preparing_support or !self.plan.support_pending) return error.GenerationPublicationChanged;
                const sealed = command.plan.?;
                try sealed.validate(alloc);
                // Sealing may finalize only parent support witnesses and the
                // preparatory phase flag. Compare the entire remaining plan
                // so new ownership/counter/copy fields cannot bypass a manual
                // allowlist when this durable protocol grows.
                var envelope = sealed;
                envelope.parents = self.plan.parents;
                envelope.support_pending = self.plan.support_pending;
                if (!try @import("initial_creation_copy.zig").equal(alloc, envelope, self.plan)) return error.GenerationPublicationChanged;
                for (sealed.self_transitions, self.plan.self_transitions) |transition, pending| {
                    if (!initialTransitionsEqual(transition, pending)) return error.GenerationPublicationChanged;
                }
                for (sealed.child_ranges, self.plan.child_ranges) |range, pending| {
                    if (!table_manager.rangeRecordsEqual(range, pending)) return error.GenerationPublicationChanged;
                }
                for (sealed.parents, self.plan.parents) |parent, pending| {
                    if (parent.table.table_id != pending.table.table_id or parent.ranges.len != pending.ranges.len or
                        parent.transitions.len != pending.transitions.len) return error.GenerationPublicationChanged;
                    if (pending.support_after) |after| {
                        var finalized = try table_manager.cloneTable(alloc, after);
                        defer table_manager.freeTable(alloc, finalized);
                        try @import("schema_migration_finalization.zig").apply(alloc, &finalized);
                        if (pending.support_before == null or parent.support_before == null or parent.support_after == null or
                            !table_manager.tableDefinitionsEqual(parent.support_before.?, pending.support_before.?) or
                            !table_manager.tableDefinitionsEqual(parent.support_after.?, after) or
                            !table_manager.tableDefinitionsEqual(parent.table, finalized)) return error.GenerationPublicationChanged;
                    } else if (parent.support_before != null or parent.support_after != null or
                        !table_manager.tableDefinitionsEqual(parent.table, pending.table))
                    {
                        return error.GenerationPublicationChanged;
                    }
                    for (parent.ranges, pending.ranges) |range, original| {
                        if (!table_manager.rangeRecordsEqual(range, original)) return error.GenerationPublicationChanged;
                    }
                    for (parent.transitions, pending.transitions) |transition, original| {
                        if (!initialTransitionsEqual(transition, original)) return error.GenerationPublicationChanged;
                    }
                }
                next.plan = sealed;
                next.plan_digest = try sealed.digest(alloc);
                next.phase = .provisioning_child;
            },
            .adopt_native_child, .recover_native_child, .resume_native_child, .replace_native_child, .replace_native_child_store => {
                const store_replacement = command.action == .replace_native_child_store;
                const replacement = command.action == .replace_native_child or store_replacement;
                const forward = command.action == .resume_native_child or replacement;
                if (forward and !self.canResumeNativeChild()) return error.InitialChildRootReceiptChanged;
                const adopted = command.native_child_adoption.?;
                const before = if (command.action == .recover_native_child) origin: {
                    if (self.phase != .provisioning_child or self.native_child_binding != null or
                        self.child_provisioned.len != 0 or self.plan.child_ranges.len != 1 or self.plan.partition_birth != null)
                        return error.InitialChildRootReceiptChanged;
                    const receipt = command.child_receipt.?;
                    try self.plan.verifyChildReceipt(self.candidate, self.plan_digest, receipt);
                    const original = receipt.native_attestation.?.binding;
                    next.native_child_binding = original;
                    next.child_provisioned = try appendReceipt(alloc, self.child_provisioned, .{ .group_id = receipt.child_group_id, .digest = receipt.digest() });
                    next.phase = if (self.plan.parents.len == 0) .published_hidden else .staging_parents;
                    break :origin original;
                } else current: {
                    if (!self.canAdoptNativeChild()) return error.InitialChildRootReceiptChanged;
                    break :current self.effectiveNativeChildBinding().?;
                };
                try self.requireSameNativeChildImage(before, adopted, replacement, store_replacement);
                if (replacement) {
                    if (std.mem.eql(u8, &before.binding.native_instance, &adopted.binding.native_instance) or
                        !std.mem.eql(u8, &adopted.previous_binding_digest.?, &try before.digest()) or
                        !std.mem.eql(u8, &adopted.previous_descriptor_fingerprint.?, &try before.binding.descriptor.fingerprint()))
                        return error.InitialChildRootReceiptChanged;
                } else @import("sql/relation_lifecycle/lifetimes.zig").requireAdoption(before, adopted) catch return error.InitialChildRootReceiptChanged;
                next.native_child_adoption = adopted;
                next.native_child_resumed = forward;
                next.native_child_replaced = self.native_child_replaced or replacement;
                next.native_child_store_replaced = self.native_child_store_replaced or store_replacement;
                if (next.native_child_resumed and self.phase == .publishing_child) {
                    // A release from the lost boot must be replayed by the
                    // current owner. Parent receipts remain authoritative.
                    next.child_released = &.{};
                    next.phase = .published_hidden;
                }
            },
            .child_provisioned, .child_released, .child_canceled => {
                const receipt = command.child_receipt.?;
                const expected_action: @import("../api/relational_fk_generation_publication.zig").InitialChildAction = switch (command.action) {
                    .child_provisioned => .provision,
                    .child_released => .release,
                    .child_canceled => .cancel,
                    else => unreachable,
                };
                if (receipt.action != expected_action) return error.GenerationPublicationChanged;
                try self.plan.verifyChildReceipt(self.candidate, self.plan_digest, receipt);
                const compact: Receipt = .{ .group_id = receipt.child_group_id, .digest = receipt.digest() };
                switch (command.action) {
                    .child_provisioned => {
                        if (self.phase != .provisioning_child) return error.GenerationPublicationChanged;
                        if (receipt.native_attestation) |native| next.native_child_binding = native.binding;
                        next.child_provisioned = try appendReceipt(alloc, self.child_provisioned, compact);
                        if (next.child_provisioned.len == self.plan.child_ranges.len and self.plan.partition_birth == null)
                            next.phase = if (self.plan.parents.len == 0) .published_hidden else .staging_parents;
                    },
                    .child_released => {
                        if (self.phase != .published_hidden) return error.GenerationPublicationChanged;
                        if (self.effectiveNativeChildBinding()) |binding| {
                            const released = receipt.native_attestation orelse return error.InvalidGenerationPublication;
                            if (!std.mem.eql(u8, &try binding.digest(), &try released.binding.digest()))
                                return error.InitialChildRootReceiptChanged;
                        } else if (receipt.native_attestation != null) return error.InvalidGenerationPublication;
                        next.child_released = try appendReceipt(alloc, self.child_released, compact);
                        if (next.child_released.len == self.plan.child_ranges.len) next.phase = .publishing_child;
                    },
                    .child_canceled => {
                        if (self.phase != .canceling) return error.GenerationPublicationChanged;
                        next.child_canceled = try appendReceipt(alloc, self.child_canceled, compact);
                    },
                    else => unreachable,
                }
            },
            .parent_staged, .parent_activated, .parent_acknowledged, .parent_canceled => {
                const receipt = command.parent_receipt.?;
                const expected_action: @import("../api/relational_fk_generation_publication.zig").Action = switch (command.action) {
                    .parent_staged => .stage,
                    .parent_activated => .activate,
                    .parent_acknowledged => .acknowledge,
                    .parent_canceled => .cancel,
                    else => unreachable,
                };
                if (receipt.action != expected_action) return error.GenerationPublicationChanged;
                try self.plan.verifyParentReceipt(alloc, self.plan_digest, receipt);
                const compact: Receipt = .{ .group_id = receipt.parent_group_id, .digest = receipt.digest() };
                var parent_count: usize = 0;
                for (self.plan.parents) |parent| parent_count += parent.ranges.len;
                switch (command.action) {
                    .parent_staged => {
                        if (self.phase != .staging_parents) return error.GenerationPublicationChanged;
                        next.parent_staged = try appendReceipt(alloc, self.parent_staged, compact);
                        if (next.parent_staged.len == parent_count) next.phase = .activating_parents;
                    },
                    .parent_activated => {
                        if (self.phase != .activating_parents) return error.GenerationPublicationChanged;
                        next.parent_activated = try appendReceipt(alloc, self.parent_activated, compact);
                        if (next.parent_activated.len == parent_count) next.phase = .acknowledging_parents;
                    },
                    .parent_acknowledged => {
                        if (self.phase != .acknowledging_parents) return error.GenerationPublicationChanged;
                        next.parent_acknowledged = try appendReceipt(alloc, self.parent_acknowledged, compact);
                        if (next.parent_acknowledged.len == parent_count) next.phase = .published_hidden;
                    },
                    .parent_canceled => {
                        if (self.phase != .canceling) return error.GenerationPublicationChanged;
                        if (self.lost_native_boot != null or self.parent_retirement != null) {
                            const parent = for (self.plan.parents) |p| {
                                if (p.table.table_id == receipt.parent_table_id) break p.table;
                            } else return error.GenerationPublicationChanged;
                            if (!self.mustCancelParent(parent)) return error.GenerationPublicationChanged;
                        }
                        next.parent_canceled = try appendReceipt(alloc, self.parent_canceled, compact);
                    },
                    else => unreachable,
                }
            },
            .publish_child => {
                if (self.phase != .publishing_child or (self.plan.partition_birth != null and !self.partition_ready)) return error.GenerationPublicationChanged;
                next.phase = .published;
            },
            .cancel_native_unpublished, .cancel_native_lost => {
                if (!self.canCancelNativeUnpublished()) return error.GenerationPublicationChanged;
                next.phase = .canceled;
                next.unpublished_cancellation = true;
                next.native_unpublished_cancellation = true;
            },
            .cancel_unpublished => {
                if (!self.canCancelUnpublished()) return error.GenerationPublicationChanged;
                next.phase = .canceled;
                next.unpublished_cancellation = true;
            },
            .cancel => {
                if (self.partition_journal != null) return error.GenerationPublicationChanged;
                if (command.parent_boot_loss) |loss| {
                    if (command.track_native_lifetime != (self.lost_native_boot == null) or !self.canLoseParent(loss.table_id)) return error.GenerationPublicationChanged;
                    if (self.phase != .canceling) {
                        const child = self.native_initialized orelse return error.GenerationPublicationChanged;
                        next.parent_retirement = .{ .phase = self.phase, .physical_root_incarnation = child.binding.physical_root_incarnation };
                        next.phase = .canceling;
                    }
                    const losses = try alloc.alloc(ParentBootLoss, self.lost_parent_boots.len + 1);
                    @memcpy(losses[0..self.lost_parent_boots.len], self.lost_parent_boots);
                    losses[self.lost_parent_boots.len] = loss;
                    next.lost_parent_boots = losses;
                } else if (command.lost_native_boot) |loss| {
                    // The lost boot fences only its own generations. Keep the
                    // private reservation until surviving parents retire theirs.
                    if (command.remote_parent_loss != self.hasRemoteParent()) return error.GenerationPublicationChanged;
                    if (self.phase != loss.phase) return error.GenerationPublicationChanged;
                    const before = self.native_initialized orelse return error.GenerationPublicationChanged;
                    if (loss.physical_root_incarnation != before.binding.physical_root_incarnation or loss.generation <= before.boot_generation or !std.mem.eql(u8, &loss.child_digest, &try before.digest())) return error.GenerationPublicationChanged;
                    next.lost_native_boot = loss;
                    next.phase = if (next.needsParentRetirement()) .canceling else .canceled;
                } else {
                    if (self.native_initialized != null) return error.GenerationPublicationChanged;
                    if ((self.phase != .preparing_support and self.phase != .provisioning_child and self.phase != .staging_parents and self.phase != .activating_parents) or self.parent_activated.len != 0)
                        return error.GenerationPublicationChanged;
                    // No child owner has been touched while support is preparing.
                    // The durable name/lock reservation can retire in this txn;
                    // ordinary owned-index cleanup may then remove orphan support.
                    next.phase = if (self.phase == .preparing_support) .canceled else .canceling;
                }
            },
        }
        if (next.phase == .canceling and (next.lost_native_boot != null or next.parent_retirement != null)) {
            if (!next.needsParentRetirement() and (next.lost_native_boot != null or next.child_canceled.len == next.plan.child_ranges.len)) next.phase = .canceled;
        } else if (next.phase == .canceling and next.child_canceled.len == self.plan.child_ranges.len) {
            var parent_count: usize = 0;
            for (self.plan.parents) |parent| parent_count += parent.ranges.len;
            if (next.parent_canceled.len == parent_count) next.phase = .canceled;
        }
        try next.validateState(alloc);
        return next;
    }

    pub fn validateState(self: InitialPublication, alloc: std.mem.Allocator) !void {
        if ((self.plan.track_native_lifetime or self.native_initialized != null) and self.native_child_binding != null)
            return error.InvalidGenerationPublication;
        if (self.revision == 0 or std.mem.allEqual(u8, &self.plan_digest, 0)) return error.InvalidGenerationPublication;
        if (self.native_child_binding) |proof| {
            try self.plan.requireNativeChildBinding(self.candidate, self.plan_digest, proof);
            if (proof.kind != .initialized or self.child_provisioned.len != 1) return error.InvalidGenerationPublication;
        }
        if (self.native_child_adoption) |proof| {
            const before = self.native_child_binding orelse return error.InvalidGenerationPublication;
            try self.requireSameNativeChildImage(before, proof, self.native_child_replaced, self.native_child_store_replaced);
        }
        if (self.native_child_store_replaced and !self.native_child_replaced) return error.InvalidGenerationPublication;
        if (self.native_child_replaced and self.native_child_adoption == null) return error.InvalidGenerationPublication;
        if (self.native_child_resumed and (self.native_child_adoption == null or self.plan.parents.len == 0 or
            (self.phase != .published and !self.canResumeNativeChild()))) return error.InvalidGenerationPublication;
        if (self.partition_journal) |lookup| {
            const birth = self.plan.partition_birth orelse return error.InvalidGenerationPublication;
            if (lookup.table != birth.parent_before.table_id or self.child_provisioned.len != self.plan.child_ranges.len)
                return error.InvalidGenerationPublication;
        } else if (self.partition_ready) return error.InvalidGenerationPublication;
        if (self.plan.partition_birth != null and !self.partition_ready) switch (self.phase) {
            .preparing_support, .provisioning_child, .canceling, .canceled => {},
            else => return error.InvalidGenerationPublication,
        };
        const child_groups = try alloc.dupe(records.RangeRecord, self.plan.child_ranges);
        defer alloc.free(child_groups);
        stable_sort.sort(records.RangeRecord, child_groups, {}, rangeGroupLess);
        try validateReceipts(child_groups, self.child_provisioned);
        try validateReceipts(child_groups, self.child_released);
        try validateReceipts(child_groups, self.child_canceled);
        var parent_groups: std.ArrayList(records.RangeRecord) = .empty;
        defer parent_groups.deinit(alloc);
        for (self.plan.parents) |parent| try parent_groups.appendSlice(alloc, parent.ranges);
        stable_sort.sort(records.RangeRecord, parent_groups.items, {}, rangeGroupLess);
        for (parent_groups.items[@min(parent_groups.items.len, 1)..], 1..) |range, index| if (parent_groups.items[index - 1].group_id == range.group_id) return error.InvalidGenerationPublication;
        try validateReceipts(parent_groups.items, self.parent_staged);
        try validateReceipts(parent_groups.items, self.parent_activated);
        try validateReceipts(parent_groups.items, self.parent_acknowledged);
        try validateReceipts(parent_groups.items, self.parent_canceled);
        if (self.lost_parent_boots.len > self.plan.parents.len) return error.InvalidGenerationPublication;
        for (self.lost_parent_boots, 0..) |loss, i| {
            try loss.validate();
            if (self.lost_native_boot == null and self.parent_retirement == null) return error.InvalidGenerationPublication;
            for (self.lost_parent_boots[0..i]) |earlier| if (earlier.table_id == loss.table_id) return error.InvalidGenerationPublication;
            for (self.plan.parents) |parent| {
                if (parent.table.table_id != loss.table_id) continue;
                if (!self.remoteParent(parent.table) or parent.table.sql_persistence.?.kind != .unlogged) return error.InvalidGenerationPublication;
                for (parent.ranges) |range| {
                    if (!hasReceipt(self.parent_canceled, range.group_id)) break;
                } else return error.InvalidGenerationPublication;
                break;
            } else return error.InvalidGenerationPublication;
        }
        const receipt_phase = if (self.parent_retirement) |origin| origin.phase else if (self.lost_native_boot) |loss| loss.phase else self.phase;
        if (self.parent_retirement) |origin| {
            const invalid = error.InvalidGenerationPublication;
            if (!self.plan.track_native_lifetime or !self.plan.needsNativeLifetime() or self.plan.support_pending or
                (self.phase != .canceling and self.phase != .canceled) or self.unpublished_cancellation or
                self.child_provisioned.len != 1 or self.child_released.len != 0 or
                origin.physical_root_incarnation == 0 or self.lost_parent_boots.len == 0) return invalid;
            const pending = self.parentFrontier(origin.phase) orelse return invalid;
            if (pending.parent.table_id != self.lost_parent_boots[0].table_id) return invalid;
            if (self.native_initialized) |child| {
                if (child.binding.physical_root_incarnation != origin.physical_root_incarnation) return invalid;
            } else if (self.phase != .canceled) return invalid;
            if (self.lost_native_boot) |loss| {
                if (loss.phase != .canceling or loss.physical_root_incarnation != origin.physical_root_incarnation or self.child_canceled.len != 0) return invalid;
            } else if ((self.phase == .canceled) != (self.child_canceled.len == 1) or (self.child_canceled.len != 0 and self.needsParentRetirement())) return invalid;
        } else if (receipt_phase != .canceling and receipt_phase != .canceled and (self.child_canceled.len != 0 or (self.parent_canceled.len != 0 and self.lost_native_boot == null))) return error.InvalidGenerationPublication;
        switch (receipt_phase) {
            .preparing_support => if (!self.plan.support_pending or self.child_provisioned.len != 0 or self.parent_staged.len != 0) return error.InvalidGenerationPublication,
            .provisioning_child => if (self.parent_staged.len != 0 or self.child_released.len != 0) return error.InvalidGenerationPublication,
            .staging_parents => if (self.child_provisioned.len != self.plan.child_ranges.len or self.parent_activated.len != 0) return error.InvalidGenerationPublication,
            .activating_parents => if (self.parent_staged.len != parent_groups.items.len or self.parent_acknowledged.len != 0) return error.InvalidGenerationPublication,
            .acknowledging_parents => if (self.parent_activated.len != parent_groups.items.len or self.child_released.len != 0) return error.InvalidGenerationPublication,
            .published_hidden, .publishing_child => if (self.parent_acknowledged.len != parent_groups.items.len or self.child_provisioned.len != self.plan.child_ranges.len) return error.InvalidGenerationPublication,
            .published => if (self.child_released.len != self.plan.child_ranges.len) return error.InvalidGenerationPublication,
            .canceling, .canceled => if (self.parent_activated.len != 0 or self.parent_acknowledged.len != 0 or (self.child_released.len != 0 and !self.native_unpublished_cancellation)) return error.InvalidGenerationPublication,
        }
        if (self.native_unpublished_cancellation and
            (!self.unpublished_cancellation or !self.canRetireNativeUnpublished()))
            return error.InvalidGenerationPublication;
        if (self.unpublished_cancellation and (self.phase != .canceled or (!self.native_unpublished_cancellation and !self.canRetireUnpublished())))
            return error.InvalidGenerationPublication;
        if (self.lost_native_boot) |loss| {
            const pending = self.needsParentRetirement();
            if (self.phase != (if (pending) InitialPhase.canceling else InitialPhase.canceled) or !InitialLoss.eligible(loss.phase) or self.plan.support_pending or self.plan.partition_birth != null or self.plan.partition_parent or
                self.plan.retirement_scope != .hosted_store or self.plan.child.sql_persistence == null or self.plan.child.sql_persistence.?.kind != .unlogged or
                loss.physical_root_incarnation == 0 or loss.generation == 0 or
                std.mem.allEqual(u8, &loss.claim_digest, 0) or std.mem.allEqual(u8, &loss.child_digest, 0)) return error.InvalidGenerationPublication;
        } else if (self.phase == .canceled and !self.unpublished_cancellation and self.parent_retirement == null) {
            if (self.plan.support_pending) {
                if (self.child_provisioned.len != 0 or self.parent_staged.len != 0 or
                    self.child_canceled.len != 0 or self.parent_canceled.len != 0)
                    return error.InvalidGenerationPublication;
            } else if (self.child_canceled.len != self.plan.child_ranges.len or
                self.parent_canceled.len != parent_groups.items.len) return error.InvalidGenerationPublication;
        }
    }

    /// A supervisor receives only one bounded next step. The immutable plan
    /// and accumulated owner receipts stay in metadata; owners fetch their
    /// exact decision independently from the read-index endpoint.
    pub fn nextWork(self: InitialPublication) !?InitialWork {
        const target: InitialWork.Target = switch (self.phase) {
            .preparing_support => .seal_support,
            .provisioning_child => if (self.plan.partition_birth != null and self.child_provisioned.len == self.plan.child_ranges.len)
                .{ .partition = if (self.partition_journal == null) .prepare else .reconcile }
            else
                try self.nextChild(self.child_provisioned, .provision),
            .staging_parents, .activating_parents, .acknowledging_parents => self.parentFrontier(self.phase) orelse return error.InvalidGenerationPublication,
            .published_hidden => try self.nextChild(self.child_released, .release),
            .publishing_child => .publish_child,
            .canceling => blk: {
                if (self.nextParent(self.parent_canceled, .cancel)) |parent| break :blk parent;
                if (self.lost_native_boot != null) return error.InvalidGenerationPublication;
                break :blk try self.nextChild(self.child_canceled, .cancel);
            },
            .published, .canceled => return null,
        };
        const native_owner = switch (target) {
            .child => if (self.plan.retirement_scope == .hosted_store) self.plan.child.sql_persistence else null,
            .parent => |selected| for (self.plan.parents) |parent| {
                if (parent.table.table_id == selected.table_id) break parent.table.sql_persistence;
            } else return error.InvalidGenerationPublication,
            else => null,
        };
        return .{ .native_owner = native_owner, .catalog_coverage = self.plan.catalog_coverage, .plan_id = self.plan.id, .child_table_id = self.plan.child.table_id, .child_table_name = self.plan.child.name, .revision = self.revision, .phase = self.phase, .target = target };
    }

    fn nextChild(self: InitialPublication, receipts: []const Receipt, action: @import("../api/relational_fk_generation_publication.zig").InitialChildAction) !InitialWork.Target {
        for (self.plan.child_ranges) |range| {
            if (!hasReceipt(receipts, range.group_id)) return .{ .child = .{ .group_id = range.group_id, .action = action } };
        }
        return error.InvalidGenerationPublication;
    }

    fn nextParent(self: InitialPublication, receipts: []const Receipt, action: @import("../api/relational_fk_generation_publication.zig").Action) ?InitialWork.Target {
        for (self.plan.parents) |parent| for (parent.ranges) |range| {
            if (action == .cancel and !self.mustCancelParent(parent.table)) continue;
            if (!hasReceipt(receipts, range.group_id)) return .{ .parent = .{
                .table_name = parent.table.name,
                .table_id = parent.table.table_id,
                .group_id = range.group_id,
                .action = action,
            } };
        };
        return null;
    }
};

pub const InitialWork = struct {
    parent_boot_loss: ?ParentBootLoss = null,
    catalog_coverage: CatalogCoverage = .legacy,
    plan_id: Id,
    child_table_id: u64,
    child_table_name: []const u8,
    revision: u64,
    phase: InitialPhase,
    target: Target,
    request_mldsa87: bool = false,
    native_owner: ?records.RelationPersistence.Descriptor = null,

    pub fn jsonStringify(self: InitialWork, writer: anytype) !void {
        try writeCoverageFields(self, writer);
    }

    pub const Target = union(enum) {
        seal_support,
        cancel_native_lost,
        partition: enum { prepare, reconcile },
        child: struct { group_id: u64, action: @import("../api/relational_fk_generation_publication.zig").InitialChildAction },
        parent: struct { table_name: []const u8, table_id: u64, group_id: u64, action: @import("../api/relational_fk_generation_publication.zig").Action },
        publish_child,
    };
};

fn requireReceiptRange(ranges: []const records.RangeRecord, group_id: u64) !void {
    // Catalog ranges are in key order, not group-ID order. A receipt can
    // belong to any range; a mismatch with the first range is not rejection.
    for (ranges) |range| {
        if (range.group_id == group_id) return;
    }
    return error.InvalidGenerationPublication;
}

test "FK generation publication parent receipts require membership across every owner range" {
    const ranges: []const records.RangeRecord = &.{
        .{ .table_id = 101, .group_id = 700, .start_key = "", .end_key = "m" },
        .{ .table_id = 101, .group_id = 400, .start_key = "m", .end_key = "" },
    };
    try requireReceiptRange(ranges, 700);
    try requireReceiptRange(ranges, 400);
    try std.testing.expectError(error.InvalidGenerationPublication, requireReceiptRange(ranges, 500));
    try std.testing.expectError(error.InvalidGenerationPublication, requireReceiptRange(&.{}, 700));
}

fn hasReceipt(receipts: []const Receipt, group_id: u64) bool {
    var low: usize = 0;
    var high = receipts.len;
    while (low < high) {
        const mid = low + (high - low) / 2;
        if (receipts[mid].group_id < group_id) low = mid + 1 else high = mid;
    }
    return low < receipts.len and receipts[low].group_id == group_id;
}

fn generationEqual(lhs: ?integrity.Generation, rhs: ?integrity.Generation) bool {
    if (lhs == null or rhs == null) return lhs == null and rhs == null;
    return std.mem.eql(u8, &lhs.?, &rhs.?);
}

fn foreignParent(foreign: anytype, name: []const u8) ?[]const u8 {
    for (foreign) |fk| if (std.mem.eql(u8, fk.name, name)) return fk.parent_table;
    return null;
}

pub const compileCatalog = @import("antfly_local_sources").schema_relational_declarations.compileCatalog;
pub const compileCatalogWithCoverage = @import("antfly_local_sources").schema_relational_declarations.compileCatalogWithCoverage;

/// Canonical helper for the API plan builder. Names in the returned slice are
/// owned by `alloc`; a request arena can release them with the full plan.
pub const DerivedTransition = struct {
    parent_table_name: []const u8,
    transition: Transition,
};

fn rangeGroupLess(_: void, left: records.RangeRecord, right: records.RangeRecord) bool {
    return left.group_id < right.group_id;
}

fn transitionLess(_: void, lhs: DerivedTransition, rhs: DerivedTransition) bool {
    const parent_order = std.mem.order(u8, lhs.parent_table_name, rhs.parent_table_name);
    return if (parent_order == .eq) std.mem.order(u8, lhs.transition.constraint_name, rhs.transition.constraint_name) == .lt else parent_order == .lt;
}

pub fn freeDerivedTransitions(alloc: std.mem.Allocator, transitions: []const DerivedTransition) void {
    for (transitions) |entry| {
        alloc.free(entry.parent_table_name);
        alloc.free(entry.transition.child_table_name);
        alloc.free(entry.transition.constraint_name);
    }
    alloc.free(transitions);
}

fn appendDerived(result: *std.ArrayList(DerivedTransition), alloc: std.mem.Allocator, parent_name: []const u8, child_id: u64, child_name: []const u8, constraint_name: []const u8, expected: ?integrity.Generation, next: ?integrity.Generation) !void {
    const parent_copy = try alloc.dupe(u8, parent_name);
    errdefer alloc.free(parent_copy);
    const child_copy = try alloc.dupe(u8, child_name);
    errdefer alloc.free(child_copy);
    const constraint_copy = try alloc.dupe(u8, constraint_name);
    errdefer alloc.free(constraint_copy);
    try result.append(alloc, .{ .parent_table_name = parent_copy, .transition = .{
        .child_table_id = child_id,
        .child_table_name = child_copy,
        .constraint_name = constraint_copy,
        .expected_generation = expected,
        .next_generation = next,
    } });
}

pub fn deriveTransitions(alloc: std.mem.Allocator, child_table_id: u64, child_table_name: []const u8, before_json: []const u8, after_json: []const u8, old_catalog_b64: []const u8) ![]const DerivedTransition {
    if (child_table_id == 0 or child_table_name.len == 0 or child_table_name.len > 256) return error.InvalidGenerationPublication;
    const schema = @import("antfly_local_sources").schema_mod;
    var before = try schema.parseValidatedTableSchema(alloc, before_json);
    defer before.deinit(alloc);
    var after = try schema.parseValidatedTableSchema(alloc, after_json);
    defer after.deinit(alloc);
    const catalog_len = std.base64.standard.Decoder.calcSizeForSlice(old_catalog_b64) catch return error.InvalidGenerationPublication;
    if (catalog_len == 0 or catalog_len > integrity_catalog.max_catalog_bytes) return error.InvalidGenerationPublication;
    const old_bytes = try alloc.alloc(u8, catalog_len);
    defer alloc.free(old_bytes);
    std.base64.standard.Decoder.decode(old_bytes, old_catalog_b64) catch return error.InvalidGenerationPublication;
    var old_catalog = try integrity_catalog.decode(alloc, old_bytes);
    defer old_catalog.deinit();
    if (old_catalog.schema_version != before.version or
        !std.mem.eql(u8, &old_catalog.incarnation, &(try integrity_catalog.incarnationFromTableId(child_table_id)))) return error.InvalidGenerationPublication;
    var next_catalog = try compileCatalog(alloc, after, child_table_id, old_bytes);
    defer next_catalog.deinit();
    const before_fks = try before.relationalForeignKeyDefinitions(alloc);
    defer if (before_fks.len > 0) alloc.free(before_fks);
    const after_fks = try after.relationalForeignKeyDefinitions(alloc);
    defer if (after_fks.len > 0) alloc.free(after_fks);
    var result: std.ArrayList(DerivedTransition) = .empty;
    errdefer {
        for (result.items) |entry| {
            alloc.free(entry.parent_table_name);
            alloc.free(entry.transition.child_table_name);
            alloc.free(entry.transition.constraint_name);
        }
        result.deinit(alloc);
    }
    for (before_fks) |fk| {
        const old = old_catalog.find(.foreign_key, fk.name) orelse return error.InvalidGenerationPublication;
        const new = next_catalog.catalog.find(.foreign_key, fk.name);
        const new_parent = foreignParent(after_fks, fk.name);
        const same_parent = if (new_parent) |name| std.mem.eql(u8, fk.parent_table, name) else false;
        if (same_parent and new != null and std.mem.eql(u8, &old.generation, &new.?.generation)) continue;
        try appendDerived(&result, alloc, fk.parent_table, child_table_id, child_table_name, fk.name, old.generation, if (same_parent and new != null) new.?.generation else null);
    }
    for (after_fks) |fk| {
        const old_parent = foreignParent(before_fks, fk.name);
        if (old_parent != null and std.mem.eql(u8, old_parent.?, fk.parent_table)) continue;
        const new = next_catalog.catalog.find(.foreign_key, fk.name) orelse return error.InvalidGenerationPublication;
        try appendDerived(&result, alloc, fk.parent_table, child_table_id, child_table_name, fk.name, null, new.generation);
    }
    stable_sort.sort(DerivedTransition, result.items, {}, transitionLess);
    return result.toOwnedSlice(alloc);
}

pub fn deriveInitialTransitions(alloc: std.mem.Allocator, child_table_id: u64, child_table_name: []const u8, schema_json: []const u8) ![]const DerivedTransition {
    if (child_table_id == 0 or child_table_name.len == 0 or child_table_name.len > 256) return error.InvalidGenerationPublication;
    var parsed = try @import("antfly_local_sources").schema_mod.parseValidatedTableSchema(alloc, schema_json);
    defer parsed.deinit(alloc);
    if (parsed.storage_mode != .relational) return error.InvalidGenerationPublication;
    const fks = try parsed.relationalForeignKeyDefinitions(alloc);
    defer if (fks.len > 0) alloc.free(fks);
    if (fks.len == 0 and parsed.sql_partition != null) return &.{};
    if (fks.len == 0 or fks.len > max_constraints) return error.InvalidGenerationPublication;
    var compiled = try compileCatalog(alloc, parsed, child_table_id, null);
    defer compiled.deinit();
    var result: std.ArrayList(DerivedTransition) = .empty;
    errdefer {
        for (result.items) |entry| {
            alloc.free(entry.parent_table_name);
            alloc.free(entry.transition.child_table_name);
            alloc.free(entry.transition.constraint_name);
        }
        result.deinit(alloc);
    }
    for (fks) |fk| {
        const binding = compiled.catalog.find(.foreign_key, fk.name) orelse return error.InvalidGenerationPublication;
        try appendDerived(&result, alloc, fk.parent_table, child_table_id, child_table_name, fk.name, null, binding.generation);
    }
    stable_sort.sort(DerivedTransition, result.items, {}, transitionLess);
    return result.toOwnedSlice(alloc);
}

fn validateOwnerFences(id: Id, table: records.TableRecord, ranges: []const records.RangeRecord, fences: []const topology.Fence, role: topology.Role) !void {
    for (ranges, fences) |range, fence| {
        if (range.table_id != table.table_id or fence.role != role or
            fence.owner_group_id != range.group_id or fence.peer_group_id != range.group_id or
            fence.namespace.table_id != table.table_id or
            fence.namespace.shard_id != table_manager.rangeDocIdentityShardId(range) or
            fence.namespace.range_id != table_manager.rangeDocIdentityRangeId(range) or
            fence.transition_id != std.mem.readInt(u64, id[0..8], .little) or
            fence.attempt != std.mem.readInt(u64, id[8..16], .little)) return error.InvalidGenerationPublication;
        _ = try fence.encode();
    }
}

pub const Phase = enum { fencing_child, staging_parents, activating_parents, acknowledging_parents, publishing_child, installing_child, published, canceling, canceled, acknowledging_reference_coverage };
pub const Receipt = struct { group_id: u64, digest: Digest };

pub const Command = struct {
    plan_id: Id,
    child_table_id: u64,
    expected_revision: u64,
    action: enum { begin, child_fenced, parent_staged, parent_activated, parent_acknowledged, publish_child, child_installed, cancel, child_canceled, parent_canceled },
    plan: ?Plan = null,
    source_receipt: ?@import("../api/relational_fk_generation_publication.zig").SourceReceipt = null,
    parent_receipt: ?@import("../api/relational_fk_generation_publication.zig").Receipt = null,
    catalog_coverage: CatalogCoverage = .legacy,

    pub fn requireObserved(self: Command, alloc: std.mem.Allocator, observed: []const u8) !void {
        var parsed = record_reader.parseFromSlice(Publication, alloc, observed, .{}) catch return error.MetadataMutationOutcomeUnknown;
        defer parsed.deinit();
        if (!parsed.value.commandObserved(self)) return error.MetadataMutationOutcomeUnknown;
        if (self.plan) |plan| {
            const expected_digest = plan.digest(alloc) catch return error.MetadataMutationOutcomeUnknown;
            if (!std.mem.eql(u8, &parsed.value.plan_digest, &expected_digest)) return error.MetadataMutationOutcomeUnknown;
        }
    }

    pub fn jsonStringify(self: Command, writer: anytype) !void {
        try writeCoverageFields(self, writer);
    }

    pub fn validateShape(self: Command) !void {
        if (std.mem.allEqual(u8, &self.plan_id, 0) or self.child_table_id == 0) return error.InvalidGenerationPublication;
        if (self.plan) |plan| if (plan.catalog_coverage != self.catalog_coverage) return error.InvalidGenerationPublication;
        switch (self.action) {
            .begin => if (self.expected_revision != 0 or self.plan == null or self.source_receipt != null or self.parent_receipt != null or
                !std.mem.eql(u8, &self.plan_id, &self.plan.?.id) or self.child_table_id != self.plan.?.child_before.table_id) return error.InvalidGenerationPublication,
            .child_fenced, .child_installed, .child_canceled => if (self.expected_revision == 0 or self.plan != null or self.source_receipt == null or self.parent_receipt != null) return error.InvalidGenerationPublication,
            .parent_staged, .parent_activated, .parent_acknowledged, .parent_canceled => if (self.expected_revision == 0 or self.plan != null or self.source_receipt != null or self.parent_receipt == null) return error.InvalidGenerationPublication,
            .publish_child, .cancel => if (self.expected_revision == 0 or self.plan != null or self.source_receipt != null or self.parent_receipt != null) return error.InvalidGenerationPublication,
        }
    }
};

pub const Publication = struct {
    plan: Plan,
    plan_digest: Digest,
    child_identity: Plan.ChildIdentity,
    revision: u64,
    phase: Phase,
    child_fenced: []const Receipt = &.{},
    parent_staged: []const Receipt = &.{},
    parent_activated: []const Receipt = &.{},
    parent_acknowledged: []const Receipt = &.{},
    parent_coverage_acknowledged: []const Receipt = &.{},
    child_installed: []const Receipt = &.{},
    child_canceled: []const Receipt = &.{},
    parent_canceled: []const Receipt = &.{},

    /// Restore reservation that retired this unpublished, single-root job.
    /// A lost root cannot author a source or parent cancellation receipt.
    native_loss_reset: ?Id = null,

    pub fn jsonStringify(self: Publication, writer: anytype) !void {
        try writeCoverageFields(self, writer);
    }

    fn confinedToUnloggedRoot(self: Plan) bool {
        const owner = self.child_before.sql_persistence orelse return false;
        if (owner.kind != .unlogged or self.sql_drop != null or self.table_retirement != null or self.child_ranges.len != 1) return false;
        for (self.parents) |parent| {
            if (parent.scope_retirement != null or !table_manager.tableDefinitionsEqual(self.child_before, parent.table) or parent.ranges.len != 1 or
                !table_manager.rangeRecordsEqual(self.child_ranges[0], parent.ranges[0])) return false;
        }
        return true;
    }

    pub fn cancelForNativeLoss(self: Publication, a: std.mem.Allocator, reset_id: Id) !?Publication {
        if (!confinedToUnloggedRoot(self.plan)) return null;
        switch (self.phase) {
            .fencing_child, .staging_parents, .activating_parents, .acknowledging_parents, .publishing_child, .canceling => {},
            else => return null,
        }
        var next = self;
        next.revision = try std.math.add(u64, self.revision, 1);
        next.phase = .canceled;
        next.native_loss_reset = reset_id;
        try next.validateState(a);
        return next;
    }

    pub fn validate(self: Publication, alloc: std.mem.Allocator) !void {
        if (self.revision == 0 or !std.mem.eql(u8, &self.plan_digest, &try self.plan.digest(alloc))) return error.InvalidGenerationPublication;
        try self.validateState(alloc);
    }

    /// ACK application never reparses or recompiles the immutable plan. The
    /// metadata transaction loads it from the durable publication record and
    /// compares its stored digest/revision before calling this bounded check.
    pub fn validateState(self: Publication, alloc: std.mem.Allocator) !void {
        if (self.revision == 0 or std.mem.allEqual(u8, &self.plan_digest, 0)) return error.InvalidGenerationPublication;
        const child_groups = try alloc.dupe(records.RangeRecord, self.plan.child_ranges);
        defer alloc.free(child_groups);
        stable_sort.sort(records.RangeRecord, child_groups, {}, rangeGroupLess);
        try validateReceipts(child_groups, self.child_fenced);
        try validateReceipts(child_groups, self.child_installed);
        try validateReceipts(child_groups, self.child_canceled);
        var parent_groups: std.ArrayList(records.RangeRecord) = .empty;
        defer parent_groups.deinit(alloc);
        for (self.plan.parents) |parent| try parent_groups.appendSlice(alloc, parent.ranges);
        stable_sort.sort(records.RangeRecord, parent_groups.items, {}, rangeGroupLess);
        for (parent_groups.items[@min(parent_groups.items.len, 1)..], 1..) |range, i| if (parent_groups.items[i - 1].group_id == range.group_id) return error.InvalidGenerationPublication;
        try validateReceipts(parent_groups.items, self.parent_staged);
        try validateReceipts(parent_groups.items, self.parent_activated);
        try validateReceipts(parent_groups.items, self.parent_acknowledged);
        var coverage_groups: std.ArrayList(records.RangeRecord) = .empty;
        defer coverage_groups.deinit(alloc);
        for (parent_groups.items) |range| {
            if (self.plan.sql_drop != null and range.table_id == self.plan.child_before.table_id) continue;
            try coverage_groups.append(alloc, range);
        }
        try validateReceipts(coverage_groups.items, self.parent_coverage_acknowledged);
        if (self.parent_coverage_acknowledged.len != 0 and (!self.plan.historical_reference_coverage or (self.phase != .acknowledging_reference_coverage and self.phase != .published and !(self.plan.sql_drop != null and self.phase == .publishing_child)))) return error.InvalidGenerationPublication;
        try validateReceipts(parent_groups.items, self.parent_canceled);
        if (self.native_loss_reset) |reset| {
            if (self.phase != .canceled or std.mem.allEqual(u8, &reset, 0) or !confinedToUnloggedRoot(self.plan) or
                self.child_installed.len != 0 or self.parent_coverage_acknowledged.len != 0) return error.InvalidGenerationPublication;
            return;
        }
        if (self.phase != .canceling and self.phase != .canceled and (self.child_canceled.len != 0 or self.parent_canceled.len != 0)) return error.InvalidGenerationPublication;
        switch (self.phase) {
            .fencing_child => if (self.parent_staged.len != 0 or self.parent_activated.len != 0 or self.parent_acknowledged.len != 0 or self.child_installed.len != 0) return error.InvalidGenerationPublication,
            .staging_parents => if (self.child_fenced.len != self.plan.child_ranges.len or self.parent_activated.len != 0 or self.parent_acknowledged.len != 0 or self.child_installed.len != 0) return error.InvalidGenerationPublication,
            .activating_parents => if (self.child_fenced.len != self.plan.child_ranges.len or self.parent_staged.len != parent_groups.items.len or self.parent_acknowledged.len != 0 or self.child_installed.len != 0) return error.InvalidGenerationPublication,
            .acknowledging_parents => if (self.parent_activated.len != parent_groups.items.len or self.child_installed.len != 0) return error.InvalidGenerationPublication,
            .publishing_child, .installing_child => if (self.child_fenced.len != self.plan.child_ranges.len or self.parent_acknowledged.len != parent_groups.items.len) return error.InvalidGenerationPublication,
            .acknowledging_reference_coverage => if (!self.plan.historical_reference_coverage or self.child_installed.len != (if (self.plan.sql_drop != null) @as(usize, 0) else self.plan.child_ranges.len) or self.child_fenced.len != self.plan.child_ranges.len or self.parent_acknowledged.len != parent_groups.items.len) return error.InvalidGenerationPublication,
            .published => if (self.plan.sql_drop != null) {
                if (self.child_fenced.len != self.plan.child_ranges.len or self.parent_acknowledged.len != parent_groups.items.len or self.parent_coverage_acknowledged.len != coverage_groups.items.len or self.child_installed.len != 0) return error.InvalidGenerationPublication;
            } else if (self.child_installed.len != self.plan.child_ranges.len or (self.plan.historical_reference_coverage and self.parent_coverage_acknowledged.len != parent_groups.items.len)) return error.InvalidGenerationPublication,
            .canceling, .canceled => if (self.parent_activated.len != 0 or self.parent_acknowledged.len != 0 or self.child_installed.len != 0) return error.InvalidGenerationPublication,
        }
        if (self.phase == .canceled and (self.child_canceled.len != self.plan.child_ranges.len or self.parent_canceled.len != parent_groups.items.len)) return error.InvalidGenerationPublication;
    }

    /// A revision alone cannot distinguish competing owner ACKs. Confirm the
    /// exact durable effect before reporting an idempotent command as applied.
    pub fn commandObserved(self: Publication, command: Command) bool {
        const next_revision = std.math.add(u64, command.expected_revision, 1) catch return false;
        if (self.revision != next_revision or self.plan.child_before.table_id != command.child_table_id or
            self.plan.catalog_coverage != command.catalog_coverage or !std.mem.eql(u8, &self.plan.id, &command.plan_id)) return false;
        switch (command.action) {
            .begin => return self.revision == 1,
            .publish_child => return if (self.plan.sql_drop != null) self.phase == .published else self.phase == .installing_child,
            .cancel => return self.phase == .canceling or self.phase == .canceled,
            .child_fenced, .child_installed, .child_canceled => {
                const receipt = command.source_receipt orelse return false;
                const receipts = switch (command.action) {
                    .child_fenced => self.child_fenced,
                    .child_installed => self.child_installed,
                    .child_canceled => self.child_canceled,
                    else => unreachable,
                };
                return matchingReceipt(receipts, receipt.child_group_id, receipt.digest());
            },
            .parent_staged, .parent_activated, .parent_acknowledged, .parent_canceled => {
                const receipt = command.parent_receipt orelse return false;
                const receipts = switch (command.action) {
                    .parent_staged => self.parent_staged,
                    .parent_activated => self.parent_activated,
                    .parent_acknowledged => if (receipt.reference_coverage_ready) self.parent_coverage_acknowledged else self.parent_acknowledged,
                    .parent_canceled => self.parent_canceled,
                    else => unreachable,
                };
                return matchingReceipt(receipts, receipt.parent_group_id, receipt.digest());
            },
        }
    }

    fn matchingReceipt(receipts: []const Receipt, group_id: u64, digest: Digest) bool {
        var left: usize = 0;
        var right = receipts.len;
        while (left < right) {
            const mid = left + (right - left) / 2;
            if (receipts[mid].group_id < group_id) left = mid + 1 else right = mid;
        }
        return left < receipts.len and receipts[left].group_id == group_id and std.mem.eql(u8, &receipts[left].digest, &digest);
    }

    pub fn apply(self: Publication, alloc: std.mem.Allocator, command: Command) !Publication {
        try command.validateShape();
        if (command.action == .begin or command.child_table_id != self.plan.child_before.table_id or
            command.catalog_coverage != self.plan.catalog_coverage or
            !std.mem.eql(u8, &command.plan_id, &self.plan.id) or
            command.expected_revision != self.revision) return error.GenerationPublicationChanged;
        var next = self;
        next.revision = std.math.add(u64, self.revision, 1) catch return error.GenerationPublicationChanged;
        switch (command.action) {
            .begin => unreachable,
            .child_fenced => {
                if (self.phase != .fencing_child or command.source_receipt.?.action != .fence) return error.GenerationPublicationChanged;
                try self.plan.verifySourceReceipt(self.child_identity, self.plan_digest, command.source_receipt.?);
                next.child_fenced = try appendReceipt(alloc, self.child_fenced, .{ .group_id = command.source_receipt.?.child_group_id, .digest = command.source_receipt.?.digest() });
                if (next.child_fenced.len == self.plan.child_ranges.len) next.phase = if (self.plan.sql_drop != null and self.plan.parents.len == 0) .publishing_child else .staging_parents;
            },
            .parent_staged => {
                if (self.phase != .staging_parents or command.parent_receipt.?.action != .stage) return error.GenerationPublicationChanged;
                try self.plan.verifyParentReceipt(alloc, self.plan_digest, command.parent_receipt.?);
                next.parent_staged = try appendReceipt(alloc, self.parent_staged, .{ .group_id = command.parent_receipt.?.parent_group_id, .digest = command.parent_receipt.?.digest() });
                var count: usize = 0;
                for (self.plan.parents) |parent| count += parent.ranges.len;
                if (next.parent_staged.len == count) next.phase = .activating_parents;
            },
            .parent_activated => {
                if (self.phase != .activating_parents or command.parent_receipt.?.action != .activate) return error.GenerationPublicationChanged;
                try self.plan.verifyParentReceipt(alloc, self.plan_digest, command.parent_receipt.?);
                next.parent_activated = try appendReceipt(alloc, self.parent_activated, .{ .group_id = command.parent_receipt.?.parent_group_id, .digest = command.parent_receipt.?.digest() });
                var count: usize = 0;
                for (self.plan.parents) |parent| count += parent.ranges.len;
                if (next.parent_activated.len == count) next.phase = .acknowledging_parents;
            },
            .parent_acknowledged => {
                const covering = self.phase == .acknowledging_reference_coverage;
                if ((!covering and self.phase != .acknowledging_parents) or command.parent_receipt.?.action != .acknowledge or command.parent_receipt.?.reference_coverage_ready != covering) return error.GenerationPublicationChanged;
                try self.plan.verifyParentReceipt(alloc, self.plan_digest, command.parent_receipt.?);
                const receipt: Receipt = .{ .group_id = command.parent_receipt.?.parent_group_id, .digest = command.parent_receipt.?.digest() };
                var count: usize = 0;
                for (self.plan.parents) |parent| count += parent.ranges.len;
                if (covering) {
                    next.parent_coverage_acknowledged = try appendReceipt(alloc, self.parent_coverage_acknowledged, receipt);
                    if (next.parent_coverage_acknowledged.len == self.plan.parentCoverageOwnerCount()) next.phase = if (self.plan.sql_drop != null) .publishing_child else .published;
                } else {
                    next.parent_acknowledged = try appendReceipt(alloc, self.parent_acknowledged, receipt);
                    if (next.parent_acknowledged.len == count) next.phase = if (self.plan.sql_drop != null and self.plan.parentCoverageOwnerCount() != 0) .acknowledging_reference_coverage else .publishing_child;
                }
            },
            .publish_child => {
                if (self.phase != .publishing_child) return error.GenerationPublicationChanged;
                if (self.plan.sql_drop != null and self.parent_coverage_acknowledged.len != self.plan.parentCoverageOwnerCount()) return error.InvalidGenerationPublication;
                next.phase = if (self.plan.sql_drop != null) .published else .installing_child;
            },
            .child_installed => {
                if (self.phase != .installing_child or command.source_receipt.?.action != .install) return error.GenerationPublicationChanged;
                try self.plan.verifySourceReceipt(self.child_identity, self.plan_digest, command.source_receipt.?);
                next.child_installed = try appendReceipt(alloc, self.child_installed, .{ .group_id = command.source_receipt.?.child_group_id, .digest = command.source_receipt.?.digest() });
                if (next.child_installed.len == self.plan.child_ranges.len) next.phase = if (self.plan.historical_reference_coverage) .acknowledging_reference_coverage else .published;
            },
            .cancel => {
                const zero_parent_drop = self.plan.sql_drop != null and self.plan.parents.len == 0 and self.phase == .publishing_child;
                if ((!zero_parent_drop and self.phase != .fencing_child and self.phase != .staging_parents and self.phase != .activating_parents) or
                    self.parent_activated.len != 0) return error.GenerationPublicationChanged;
                next.phase = .canceling;
            },
            .child_canceled => {
                if (self.phase != .canceling or command.source_receipt.?.action != .cancel) return error.GenerationPublicationChanged;
                try self.plan.verifySourceReceipt(self.child_identity, self.plan_digest, command.source_receipt.?);
                next.child_canceled = try appendReceipt(alloc, self.child_canceled, .{ .group_id = command.source_receipt.?.child_group_id, .digest = command.source_receipt.?.digest() });
            },
            .parent_canceled => {
                if (self.phase != .canceling or command.parent_receipt.?.action != .cancel) return error.GenerationPublicationChanged;
                try self.plan.verifyParentReceipt(alloc, self.plan_digest, command.parent_receipt.?);
                next.parent_canceled = try appendReceipt(alloc, self.parent_canceled, .{ .group_id = command.parent_receipt.?.parent_group_id, .digest = command.parent_receipt.?.digest() });
            },
        }
        if (next.phase == .canceling and next.child_canceled.len == self.plan.child_ranges.len) {
            var parent_count: usize = 0;
            for (self.plan.parents) |parent| parent_count += parent.ranges.len;
            if (next.parent_canceled.len == parent_count) next.phase = .canceled;
        }
        try next.validateState(alloc);
        return next;
    }
};

fn validateReceipts(ranges: []const records.RangeRecord, receipts: []const Receipt) !void {
    if (receipts.len > ranges.len) return error.InvalidGenerationPublication;
    for (receipts, 0..) |receipt, index| {
        if (receipt.group_id == 0 or std.mem.allEqual(u8, &receipt.digest, 0)) return error.InvalidGenerationPublication;
        if (index != 0 and receipts[index - 1].group_id >= receipt.group_id) return error.InvalidGenerationPublication;
        var lo: usize = 0;
        var hi = ranges.len;
        while (lo < hi) {
            const mid = lo + (hi - lo) / 2;
            if (ranges[mid].group_id < receipt.group_id) lo = mid + 1 else hi = mid;
        }
        if (lo == ranges.len or ranges[lo].group_id != receipt.group_id) return error.InvalidGenerationPublication;
    }
}

fn appendReceipt(alloc: std.mem.Allocator, receipts: []const Receipt, incoming: Receipt) ![]const Receipt {
    for (receipts) |receipt| if (receipt.group_id == incoming.group_id) return error.GenerationPublicationChanged;
    const result = try alloc.alloc(Receipt, receipts.len + 1);
    var inserted = false;
    var out: usize = 0;
    for (receipts) |receipt| {
        if (!inserted and incoming.group_id < receipt.group_id) {
            result[out] = incoming;
            out += 1;
            inserted = true;
        }
        result[out] = receipt;
        out += 1;
    }
    if (!inserted) result[out] = incoming;
    return result;
}

pub const DecisionRequest = struct {
    plan_id: Id,
    parent_table_id: u64,
    parent_group_id: u64,
    child_table_id: u64,
    child_table_name: []const u8,
    action: @import("../api/relational_fk_generation_publication.zig").Action,
};

pub const SourceDecisionRequest = struct {
    plan_id: Id,
    child_table_id: u64,
    child_table_name: []const u8,
    child_group_id: u64,
    action: @import("../api/relational_fk_generation_publication.zig").SourceAction,
};

pub const Decision = struct {
    sql_drop_control: bool = false,
    historical_reference_coverage: bool = false,
    reference_coverage_ready: bool = false,
    phase: Phase,
    metadata_group_id: u64,
    metadata_incarnation: @import("antfly_local_sources").metadata_incarnation.MetadataClusterIncarnation,
    metadata_epoch: u64,
    plan_digest: Digest,
    fence: topology.Fence,
    transitions: []const Transition,
    parent_table: records.TableRecord,
    parent_range: records.RangeRecord,
    pub fn jsonStringify(self: @This(), writer: anytype) !void {
        try writeCoverageFields(self, writer);
    }
};

pub const SourceDecision = struct {
    document_source: bool = false,
    sql_drop_control: bool = false,
    historical_reference_coverage: bool = false,
    phase: Phase,
    metadata_group_id: u64,
    metadata_incarnation: @import("antfly_local_sources").metadata_incarnation.MetadataClusterIncarnation,
    metadata_epoch: u64,
    plan_digest: Digest,
    fence: topology.Fence,
    child_before: records.TableRecord,
    child_after: records.TableRecord,
    child_catalog_before_b64: []const u8,
    child_range: records.RangeRecord,
    catalog_coverage: CatalogCoverage = .legacy,

    pub fn jsonStringify(self: SourceDecision, writer: anytype) !void {
        try writeCoverageFields(self, writer);
    }
};

test "system catalog schema reader table FK discovery includes child and all parent support images" {
    const table: records.TableRecord = .{ .table_id = 1, .name = "rows" };
    var marked = table;
    marked.schema_reader_requirements = .{ .semantic_version = 14, .encoding_version = 31 };
    var parents = [_]Parent{.{ .table = table, .ranges = &.{}, .fences = &.{}, .transitions = &.{} }};
    var plan: Plan = .{ .id = @splat(1), .child_before = table, .child_after = table, .child_catalog_before_b64 = "", .child_ranges = &.{}, .child_fences = &.{}, .parents = &parents };
    var initial: InitialCreatePlan = .{ .id = @splat(1), .retirement_scope = .local_owner, .catalog_id = 1, .expected_catalog_revision = 0, .child = table, .child_ranges = &.{}, .parents = &parents, .logical_name = "rows", .namespace_id = 1 };
    try std.testing.expect(!plan.readerPublicationRequired());
    try std.testing.expect(!initial.readerPublicationRequired());
    plan.child_after = marked;
    initial.child = marked;
    try std.testing.expect(plan.readerPublicationRequired());
    try std.testing.expect(initial.readerPublicationRequired());
    plan.child_after = table;
    initial.child = table;
    inline for (.{ "table", "support_before", "support_after" }) |field| {
        const prior = parents[0];
        @field(parents[0], field) = marked;
        try std.testing.expect(plan.readerPublicationRequired());
        try std.testing.expect(initial.readerPublicationRequired());
        parents[0] = prior;
    }
}

test "native FK layout retirement requires one unchanged owner and no independent migration" {
    const owner: records.RelationPersistence.Descriptor = .{ .kind = .unlogged, .owner_node_id = 9, .owner_store_id = 11, .generation_instance = @splat(3), .data_generation = 1 };
    const plan: Plan = .{
        .id = @splat(1),
        .historical_reference_coverage = true,
        .child_before = .{ .table_id = 1, .name = "child", .sql_persistence = owner, .schema_json = "before" },
        .child_after = .{ .table_id = 1, .name = "child", .sql_persistence = owner, .schema_json = "after", .read_schema_json = "before" },
        .child_catalog_before_b64 = "",
        .child_ranges = &.{.{ .table_id = 1, .group_id = 2, .range_id = 2, .start_key = "" }},
        .child_fences = &.{},
        .parents = &.{},
    };
    try std.testing.expect(plan.nativeReadLayoutTransition());
    var changed = plan;
    changed.child_after.sql_persistence.?.data_generation += 1;
    try std.testing.expect(!changed.nativeReadLayoutTransition());
    changed = plan;
    changed.child_before.read_schema_json = "older";
    try std.testing.expect(!changed.nativeReadLayoutTransition());
    changed = plan;
    changed.child_after.indexes_json = "changed";
    try std.testing.expect(!changed.nativeReadLayoutTransition());
    changed = plan;
    changed.historical_reference_coverage = false;
    try std.testing.expect(!changed.nativeReadLayoutTransition());
    changed = plan;
    changed.child_ranges = &.{};
    try std.testing.expect(!changed.nativeReadLayoutTransition());
}

test "FK generation publication rejects an unbound or empty plan" {
    try std.testing.expect(try schemaHasForeignKeys(std.testing.allocator, "{\"foreign_keys\":[{}]}"));
    try std.testing.expect(try schemaHasForeignKeys(std.testing.allocator, "{\"foreign_\\u006beys\":[{}]}"));
    try std.testing.expect(!try schemaHasForeignKeys(std.testing.allocator, "{\"foreign_keys\":[]}"));
    const plan: Plan = .{
        .id = @splat(0),
        .child_before = .{ .table_id = 1, .name = "child" },
        .child_after = .{ .table_id = 1, .name = "child" },
        .child_catalog_before_b64 = "",
        .child_ranges = &.{},
        .child_fences = &.{},
        .parents = &.{},
    };
    try std.testing.expectError(error.InvalidGenerationPublication, plan.validate(std.testing.allocator));
}

test "FK generation publication catalog preserves independently compiled owner CHECK coverage" {
    const alloc = std.testing.allocator;
    const schema_api = @import("antfly_local_sources").schema_mod;
    const schema_json =
        \\{"version":1,"storage_mode":"relational","default_type":"row","checks":[{"name":"positive","column":"id","op":"gt","value":0}],"unique_constraints":[{"name":"pk","columns":["id"]}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"}},"additionalProperties":false}}}}
    ;
    var parsed = try schema_api.parseValidatedTableSchema(alloc, schema_json);
    defer parsed.deinit(alloc);
    var owner_validator = try schema_api.CompiledTableValidator.initParsed(alloc, parsed);
    defer owner_validator.deinit(alloc);
    const owner_digest = owner_validator.execution.checks.?.fingerprint();
    try std.testing.expect(!std.mem.allEqual(u8, &owner_digest, 0));
    var compiled = try compileCatalog(alloc, parsed, 101, null);
    defer compiled.deinit();
    try std.testing.expectEqualSlices(u8, &owner_digest, &compiled.catalog.checks_digest);
    var legacy = try compileCatalogWithCoverage(alloc, parsed, 101, null, .legacy);
    defer legacy.deinit();
    try std.testing.expect(std.mem.allEqual(u8, &legacy.catalog.checks_digest, 0));
    try std.testing.expect(!std.mem.eql(u8, legacy.value, compiled.value));
    // A harmless schema epoch change must retain CHECK and UNIQUE coverage.
    parsed.version = 2;
    var next = try compileCatalog(alloc, parsed, 101, compiled.value);
    defer next.deinit();
    try std.testing.expectEqualSlices(u8, &owner_digest, &next.catalog.checks_digest);
    try std.testing.expectEqual(compiled.catalog.find(.unique, "pk").?.generation, next.catalog.find(.unique, "pk").?.generation);
}

test "FK generation publication catalog coverage preserves legacy plan and command bytes" {
    const a = std.testing.allocator;
    const plan: Plan = .{
        .id = @splat(1),
        .child_before = .{ .table_id = 101, .name = "child" },
        .child_after = .{ .table_id = 101, .name = "child" },
        .child_catalog_before_b64 = "catalog",
        .child_ranges = &.{},
        .child_fences = &.{},
        .parents = &.{},
    };
    const before = try std.json.Stringify.valueAlloc(a, .{ .id = plan.id, .child_before = plan.child_before, .child_after = plan.child_after, .child_catalog_before_b64 = plan.child_catalog_before_b64, .child_ranges = plan.child_ranges, .child_fences = plan.child_fences, .parents = plan.parents }, .{});
    defer a.free(before);
    const after = try std.json.Stringify.valueAlloc(a, plan, .{});
    defer a.free(after);
    try std.testing.expectEqualSlices(u8, before, after);
    var marked = plan;
    marked.catalog_coverage = .checks_v1;
    const marked_bytes = try std.json.Stringify.valueAlloc(a, marked, .{});
    defer a.free(marked_bytes);
    try std.testing.expect(std.mem.indexOf(u8, marked_bytes, "\"catalog_coverage\":\"checks_v1\"") != null);
    var command: Command = .{ .plan_id = plan.id, .child_table_id = 101, .expected_revision = 0, .action = .begin, .plan = plan };
    const command_bytes = try std.json.Stringify.valueAlloc(a, command, .{});
    defer a.free(command_bytes);
    const command_before = try std.json.Stringify.valueAlloc(a, .{ .plan_id = command.plan_id, .child_table_id = command.child_table_id, .expected_revision = command.expected_revision, .action = command.action, .plan = command.plan, .source_receipt = command.source_receipt, .parent_receipt = command.parent_receipt }, .{});
    defer a.free(command_before);
    try std.testing.expectEqualSlices(u8, command_before, command_bytes);
    command.plan = marked;
    try std.testing.expectError(error.InvalidGenerationPublication, command.validateShape());
    command.catalog_coverage = .checks_v1;
    try command.validateShape();
}

test "initial FK lost boot waits for every surviving parent range before retiring" {
    const a = std.testing.allocator;
    const local: records.RelationPersistence.Descriptor = .{ .kind = .unlogged, .owner_node_id = 4, .owner_store_id = 4, .generation_instance = @splat(5), .data_generation = 1 };
    var remote = local;
    remote.owner_node_id = 5;
    remote.owner_store_id = 5;
    const parents = [_]Parent{
        .{ .table = .{ .table_id = 100, .name = "local", .sql_persistence = local }, .ranges = &.{.{ .table_id = 100, .group_id = 10, .range_id = 10, .start_key = "" }}, .fences = &.{}, .transitions = &.{} },
        .{ .table = .{ .table_id = 101, .name = "remote", .sql_persistence = remote }, .ranges = &.{ .{ .table_id = 101, .group_id = 11, .range_id = 11, .start_key = "" }, .{ .table_id = 101, .group_id = 12, .range_id = 12, .start_key = "m" } }, .fences = &.{}, .transitions = &.{} },
    };
    const receipts = [_]Receipt{ .{ .group_id = 11, .digest = @splat(1) }, .{ .group_id = 12, .digest = @splat(2) } };
    var job: InitialPublication = .{
        .plan = .{ .id = @splat(1), .retirement_scope = .hosted_store, .catalog_id = 3, .expected_catalog_revision = 1, .child = .{ .table_id = 102, .name = "child", .sql_persistence = local }, .child_ranges = &.{.{ .table_id = 102, .group_id = 13, .range_id = 13, .start_key = "" }}, .parents = &parents, .logical_name = "child", .namespace_id = 2 },
        .candidate = .{ .schema_version = 1, .schema_digest = @splat(2), .public_schema_json_digest = @splat(3), .catalog_digest = @splat(4) },
        .plan_digest = @splat(5),
        .lost_native_boot = .{ .phase = .staging_parents, .generation = 2, .physical_root_incarnation = 7, .claim_digest = @splat(8), .child_digest = @splat(9) },
        .revision = 3,
        .phase = .canceling,
        .child_provisioned = &.{.{ .group_id = 13, .digest = @splat(1) }},
    };
    try std.testing.expect(job.plan.needsNativeLifetime());
    var variant = job.plan;
    variant.parents = &.{};
    try std.testing.expect(!variant.needsNativeLifetime());
    var replicated = parents;
    for (&replicated) |*parent| parent.table.sql_persistence = null;
    variant.parents = &replicated;
    try std.testing.expect(!variant.needsNativeLifetime());
    variant = job.plan;
    variant.retirement_scope = .local_owner;
    try std.testing.expect(!variant.needsNativeLifetime());
    var mixed = job;
    replicated[0] = parents[0];
    mixed.plan.parents = &replicated;
    mixed.plan.track_native_lifetime = true;
    try std.testing.expect(mixed.plan.needsNativeLifetime());
    try std.testing.expect(!mixed.remoteParent(replicated[1].table));
    try std.testing.expect(mixed.requiresParentRetirement(replicated[1].table));
    try std.testing.expect(mixed.hasRemoteParent());
    try mixed.validateState(a);
    const work_replicated = (try mixed.nextWork()).?;
    try std.testing.expectEqual(@as(u64, 11), work_replicated.target.parent.group_id);
    try std.testing.expect(work_replicated.target.parent.action == .cancel and work_replicated.native_owner == null);
    mixed.lost_parent_boots = &.{.{ .table_id = 101, .generation = 3, .claim_digest = @splat(10), .image_digest = @splat(11) }};
    try std.testing.expectError(error.InvalidGenerationPublication, mixed.validateState(a));
    mixed.lost_parent_boots = &.{};
    mixed.parent_canceled = &receipts;
    try std.testing.expect(!mixed.needsParentRetirement());
    const original = try std.json.Stringify.valueAlloc(a, job.plan, .{});
    defer a.free(original);
    try std.testing.expect(std.mem.indexOf(u8, original, "track_native_lifetime") == null);
    job.plan.track_native_lifetime = true;
    const pinned = try std.json.Stringify.valueAlloc(a, job.plan, .{});
    defer a.free(pinned);
    try std.testing.expect(std.mem.indexOf(u8, pinned, "\"track_native_lifetime\":true") != null);
    var loss_command: InitialCommand = .{
        .action = .cancel,
        .expected_revision = job.revision,
        .child_table_id = job.plan.child.table_id,
        .plan_id = job.plan.id,
        .parent_boot_loss = .{ .table_id = 100, .generation = 3, .claim_digest = @splat(10), .image_digest = @splat(11) },
    };
    try std.testing.expectError(error.GenerationPublicationChanged, job.apply(a, loss_command));
    loss_command.parent_boot_loss.?.table_id = 101;
    var ordinary = job;
    ordinary.lost_native_boot = null;
    try std.testing.expectError(error.GenerationPublicationChanged, ordinary.apply(a, loss_command));
    var malformed = loss_command;
    malformed.parent_boot_loss.?.image_digest = @splat(0);
    try std.testing.expectError(error.InvalidGenerationPublication, job.apply(a, malformed));
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    for (receipts, 0..) |receipt, index| {
        job.parent_canceled = receipts[0..index];
        try job.validateState(a);
        const work = (try job.nextWork()).?;
        try std.testing.expect(work.target.parent.action == .cancel);
        try std.testing.expectEqual(receipt.group_id, work.target.parent.group_id);
        try std.testing.expect(work.native_owner.?.eql(remote));
        var retired = try job.apply(arena.allocator(), loss_command);
        try std.testing.expect(retired.phase == .canceled and retired.parentLost(101));
        try std.testing.expectEqual(index, retired.parent_canceled.len);
        try std.testing.expect(try retired.nextWork() == null);
        try std.testing.expectError(error.GenerationPublicationChanged, retired.apply(a, loss_command));
        retired.lost_parent_boots = &.{ loss_command.parent_boot_loss.?, loss_command.parent_boot_loss.? };
        try std.testing.expectError(error.InvalidGenerationPublication, retired.validateState(a));
        job.phase = .canceled;
        try std.testing.expectError(error.InvalidGenerationPublication, job.validateState(a));
        job.phase = .canceling;
    }
    job.parent_canceled = &receipts;
    try std.testing.expectError(error.InvalidGenerationPublication, job.validateState(a));
    job.phase = .canceled;
    try job.validateState(a);
    try std.testing.expect(try job.nextWork() == null);
}

test "initial FK live child retires surviving parents before cancellation" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const local: records.RelationPersistence.Descriptor = .{ .kind = .unlogged, .owner_node_id = 4, .owner_store_id = 4, .generation_instance = @splat(5), .data_generation = 1 };
    var remote = local;
    remote.owner_node_id = 5;
    remote.owner_store_id = 5;
    const parents = [_]Parent{
        .{ .table = .{ .table_id = 100, .name = "lost", .sql_persistence = remote }, .ranges = &.{.{ .table_id = 100, .group_id = 10, .range_id = 10, .start_key = "" }}, .fences = &.{}, .transitions = &.{} },
        .{ .table = .{ .table_id = 101, .name = "local", .sql_persistence = local }, .ranges = &.{.{ .table_id = 101, .group_id = 11, .range_id = 11, .start_key = "" }}, .fences = &.{}, .transitions = &.{} },
        .{ .table = .{ .table_id = 102, .name = "replicated" }, .ranges = &.{.{ .table_id = 102, .group_id = 12, .range_id = 12, .start_key = "" }}, .fences = &.{}, .transitions = &.{} },
    };
    const owners = [_]Receipt{ .{ .group_id = 10, .digest = @splat(1) }, .{ .group_id = 11, .digest = @splat(2) }, .{ .group_id = 12, .digest = @splat(3) } };
    // State machine fixture. Metadata checks the actual retained signatures
    // and live boot registrations in its read and apply transactions.
    const pair = try std.crypto.sign.Ed25519.KeyPair.generateDeterministic(@splat(7));
    var job: InitialPublication = .{
        .plan = .{ .id = @splat(1), .track_native_lifetime = true, .retirement_scope = .hosted_store, .catalog_id = 3, .expected_catalog_revision = 1, .child = .{ .table_id = 103, .name = "child", .sql_persistence = local }, .child_ranges = &.{.{ .table_id = 103, .group_id = 13, .range_id = 13, .start_key = "" }}, .parents = &parents, .logical_name = "child", .namespace_id = 2 },
        .candidate = .{ .schema_version = 1, .schema_digest = @splat(2), .public_schema_json_digest = @splat(3), .catalog_digest = @splat(4) },
        .plan_digest = @splat(5),
        .revision = 3,
        .phase = .staging_parents,
        .child_provisioned = &.{.{ .group_id = 13, .digest = @splat(6) }},
        .native_initialized = .{
            .version = 2,
            .kind = .initialized,
            .metadata_group_id = 1,
            .boot_generation = 1,
            .reporter_incarnation = 3,
            .identity = .{ .metadata_incarnation = @splat('a'), .node_id = 4, .store_id = 4, .root_incarnation = 11, .public_key = pair.public_key.toBytes() },
            .binding = .{ .descriptor = local, .native_instance = @splat(2), .table_id = 103, .shard_id = 13, .range_id = 13, .physical_root_incarnation = 7, .schema_version = 0, .schema_digest = @splat(1), .catalog_generation = 1, .catalog_fingerprint = @splat(3) },
        },
    };
    var command: InitialCommand = .{
        .action = .cancel,
        .plan_id = job.plan.id,
        .child_table_id = 103,
        .expected_revision = job.revision,
        .parent_boot_loss = .{ .table_id = 100, .generation = 3, .claim_digest = @splat(10), .image_digest = @splat(11) },
    };
    try std.testing.expectError(error.GenerationPublicationChanged, job.apply(a, command));
    command.track_native_lifetime = true;
    {
        // A signed empty bootstrap can precede the first provision ACK.
        // Neither catalog may reinterpret its loss as a generic cancellation.
        var bootstrap = job;
        bootstrap.phase = .provisioning_child;
        bootstrap.child_provisioned = &.{};
        try bootstrap.validateState(a);
        try std.testing.expect(!bootstrap.canCancelUnpublished());
        try std.testing.expect(!bootstrap.canCancelNativeUnpublished());
        var plain: InitialCommand = .{ .action = .cancel, .plan_id = job.plan.id, .child_table_id = job.plan.child.table_id, .expected_revision = job.revision };
        try std.testing.expect(plain.isPlainCancel());
        try std.testing.expectError(error.GenerationPublicationChanged, bootstrap.apply(a, plain));
        plain.action = .cancel_unpublished;
        try std.testing.expectError(error.GenerationPublicationChanged, bootstrap.apply(a, plain));
        try std.testing.expect(!command.isPlainCancel());
        plain.action = .cancel;
        plain.lost_native_boot = .{ .phase = .provisioning_child, .generation = 2, .physical_root_incarnation = 7, .claim_digest = @splat(8), .child_digest = try bootstrap.native_initialized.?.digest() };
        plain.remote_parent_loss = true;
        try std.testing.expect(!plain.isPlainCancel());
        const retiring = try bootstrap.apply(a, plain);
        try std.testing.expect(retiring.phase == .canceling and retiring.lost_native_boot != null);
    }
    var invalid = job;
    invalid.native_initialized = null;
    try std.testing.expectError(error.GenerationPublicationChanged, invalid.apply(a, command));
    invalid = job;
    invalid.plan.track_native_lifetime = false;
    try std.testing.expectError(error.GenerationPublicationChanged, invalid.apply(a, command));
    invalid = job;
    invalid.parent_staged = owners[0..1];
    try std.testing.expectError(error.GenerationPublicationChanged, invalid.apply(a, command));
    try std.testing.expect(!invalid.canLoseParent(101));

    for ([_]InitialPhase{ .staging_parents, .activating_parents, .acknowledging_parents }) |phase| {
        job.phase = phase;
        if (phase == .activating_parents) job.parent_staged = &owners;
        if (phase == .acknowledging_parents) job.parent_activated = &owners;
        try job.validateState(a);
        var pending = try job.apply(a, command);
        try std.testing.expect(pending.phase == .canceling and pending.parent_retirement.?.phase == phase and pending.lost_native_boot == null);
        try std.testing.expect(pending.parentLost(100) and pending.parent_canceled.len == 0);
        const encoded = try std.json.Stringify.valueAlloc(a, pending, .{});
        pending = try std.json.parseFromSliceLeaky(InitialPublication, a, encoded, .{});
        try pending.validateState(a);
        var forged = pending;
        forged.parent_retirement.?.physical_root_incarnation += 1;
        try std.testing.expectError(error.InvalidGenerationPublication, forged.validateState(a));
        forged = pending;
        forged.parent_retirement = null;
        try std.testing.expectError(error.InvalidGenerationPublication, forged.validateState(a));
        forged = pending;
        forged.phase = .canceled;
        forged.child_canceled = job.child_provisioned;
        try std.testing.expectError(error.InvalidGenerationPublication, forged.validateState(a));
        const first = (try pending.nextWork()).?;
        try std.testing.expect(first.target.parent.group_id == 11 and first.target.parent.action == .cancel and first.native_owner.?.eql(local));

        // If the child also loses its boot, only its colocated parent is
        // fenced. The replicated parent still needs an ordered cancellation.
        const both = try pending.apply(a, .{
            .action = .cancel,
            .plan_id = job.plan.id,
            .child_table_id = 103,
            .expected_revision = pending.revision,
            .remote_parent_loss = true,
            .lost_native_boot = .{ .phase = .canceling, .generation = 2, .physical_root_incarnation = 7, .claim_digest = @splat(8), .child_digest = try pending.native_initialized.?.digest() },
        });
        try std.testing.expect((try both.nextWork()).?.target.parent.group_id == 12);

        pending.parent_canceled = owners[1..2];
        try pending.validateState(a);
        const second = (try pending.nextWork()).?;
        try std.testing.expect(second.target.parent.group_id == 12 and second.native_owner == null);
        pending.parent_canceled = owners[1..];
        try pending.validateState(a);
        const child = (try pending.nextWork()).?;
        try std.testing.expect(child.target.child.group_id == 13 and child.target.child.action == .cancel);
        pending.phase = .canceled;
        try std.testing.expectError(error.InvalidGenerationPublication, pending.validateState(a));
        pending.native_initialized = null;
        pending.child_canceled = job.child_provisioned;
        try pending.validateState(a);
        try std.testing.expect(try pending.nextWork() == null);
    }
    job.parent_acknowledged = &owners;
    job.phase = .published_hidden;
    try std.testing.expectError(error.GenerationPublicationChanged, job.apply(a, command));
    job.child_released = job.child_provisioned;
    job.phase = .publishing_child;
    try std.testing.expectError(error.GenerationPublicationChanged, job.apply(a, command));
}

test "initial FK catalog coverage is immutable and legacy bytes retain their digest" {
    const a = std.testing.allocator;
    const plan: InitialCreatePlan = .{
        .id = @splat(1),
        .retirement_scope = .hosted_store,
        .catalog_id = 3,
        .expected_catalog_revision = 1,
        .child = .{ .table_id = 101, .name = "child" },
        .child_ranges = &.{},
        .parents = &.{},
        .logical_name = "child",
        .namespace_id = 2,
    };
    const legacy = try std.json.Stringify.valueAlloc(a, plan, .{});
    defer a.free(legacy);
    try std.testing.expect(std.mem.indexOf(u8, legacy, "catalog_coverage") == null);
    var restored = try std.json.parseFromSlice(InitialCreatePlan, a, legacy, .{});
    defer restored.deinit();
    const roundtrip = try std.json.Stringify.valueAlloc(a, restored.value, .{});
    defer a.free(roundtrip);
    try std.testing.expectEqualStrings(legacy, roundtrip);
    var marked = plan;
    marked.catalog_coverage = .checks_v1;
    const command: InitialCommand = .{ .catalog_coverage = .checks_v1, .plan_id = plan.id, .child_table_id = plan.child.table_id, .expected_revision = 0, .action = .begin, .plan = marked };
    try command.validateShape();
    const encoded = try std.json.Stringify.valueAlloc(a, command, .{});
    defer a.free(encoded);
    try std.testing.expect(@import("constraint_name_wire.zig").requiresCatalogChecks(encoded, max_bytes));
    var forged = command;
    forged.catalog_coverage = .legacy;
    try std.testing.expectError(error.InvalidGenerationPublication, forged.validateShape());
}

test "FK generation publication catalog rejects new CHECK blind admission without reinterpreting old plans" {
    var plan: Plan = .{
        .id = @splat(1),
        .child_before = .{ .table_id = 101, .name = "child", .schema_json = "{\"checks\":[]}" },
        .child_after = .{ .table_id = 101, .name = "child", .schema_json = "{}" },
        .child_catalog_before_b64 = "catalog",
        .child_ranges = &.{},
        .child_fences = &.{},
        .parents = &.{},
    };
    try plan.requireAdmissionCoverage();
    plan.child_before.schema_json = "{\"checks\":[{\"name\":\"positive\"}]}";
    try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, plan.requireAdmissionCoverage());
    plan.child_before.schema_json = "{}";
    plan.child_after.schema_json = "{\"checks\":[{\"name\":\"positive\"}]}";
    try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, plan.requireAdmissionCoverage());
    plan.catalog_coverage = .checks_v1;
    try plan.requireAdmissionCoverage();
}

test "FK generation publication catalog gates native historical coverage with or without a SQL fence" {
    var plan: Plan = .{
        .id = @splat(1),
        .child_before = .{ .table_id = 101, .name = "child" },
        .child_after = .{ .table_id = 101, .name = "child" },
        .child_catalog_before_b64 = "",
        .child_ranges = &.{},
        .child_fences = &.{},
        .parents = &.{},
        .catalog_coverage = .checks_v1,
        .historical_reference_coverage = true,
        .command_fence = .{
            .backend = .{ .incarnation = @splat(1), .id = @splat(2), .fence = 1 },
            .command = .{ .sequence = 1, .nonce = @splat(3), .executor = @splat(4) },
            .principal = @splat(5),
            .database = 1,
            .standalone = false,
        },
    };
    try plan.requireAdmissionCoverage();
    plan.child_before.sql_persistence = .{
        .kind = .unlogged,
        .owner_node_id = 7,
        .owner_store_id = 7,
        .generation_instance = @splat(6),
        .data_generation = 1,
    };
    try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, plan.requireAdmissionCoverage());
    plan.command_fence = null;
    try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, plan.requireAdmissionCoverage());
}

test "self-FK generation plan binds both roles to one exact dual owner fence" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const alloc = arena.allocator();
    const before_json =
        \\{"version":1,"storage_mode":"relational","default_type":"row","unique_constraints":[{"name":"pk","columns":["id"]}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"},"parent_id":{"type":"integer","nullable":true}},"additionalProperties":false}}}}
    ;
    const after_json =
        \\{"version":2,"storage_mode":"relational","default_type":"row","unique_constraints":[{"name":"pk","columns":["id"]}],"foreign_keys":[{"name":"self_fk","child_columns":["parent_id"],"parent_table":"nodes","parent_columns":["id"]}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"},"parent_id":{"type":"integer","nullable":true}},"additionalProperties":false}}}}
    ;
    var before = try @import("antfly_local_sources").schema_mod.parseValidatedTableSchema(alloc, before_json);
    defer before.deinit(alloc);
    var compiled = try compileCatalog(alloc, before, 101, null);
    defer compiled.deinit();
    const old_b64 = try alloc.alloc(u8, std.base64.standard.Encoder.calcSize(compiled.value.len));
    _ = std.base64.standard.Encoder.encode(old_b64, compiled.value);
    const derived = try deriveTransitions(alloc, 101, "nodes", before_json, after_json, old_b64);
    try std.testing.expectEqual(@as(usize, 1), derived.len);
    try std.testing.expectEqualStrings("nodes", derived[0].parent_table_name);
    var id: Id = @splat(0);
    std.mem.writeInt(u64, id[0..8], 7, .little);
    std.mem.writeInt(u64, id[8..16], 1, .little);
    const table: records.TableRecord = .{ .table_id = 101, .name = "nodes", .schema_json = before_json };
    const range: records.RangeRecord = .{ .table_id = 101, .group_id = 301, .range_id = 301, .doc_identity_shard_id = 301, .doc_identity_range_id = 301, .start_key = "" };
    var digest: [32]u8 = undefined;
    std.crypto.hash.Blake3.hash(compiled.value, &digest, .{});
    const fence: topology.Fence = .{ .transition_id = 7, .attempt = 1, .peer_group_id = 301, .owner_group_id = 301, .role = .child_generation_dual, .namespace = .{ .table_id = 101, .shard_id = 301, .range_id = 301 }, .catalog_digest = digest };
    const plan: Plan = .{
        .id = id,
        .child_before = table,
        .child_after = .{ .table_id = 101, .name = "nodes", .schema_json = after_json },
        .child_catalog_before_b64 = old_b64,
        .child_ranges = &.{range},
        .child_fences = &.{fence},
        .parents = &.{.{ .table = table, .ranges = &.{range}, .fences = &.{fence}, .transitions = &.{derived[0].transition} }},
    };
    try plan.validate(alloc);
    // The new coverage contract also binds the whole schema-only postimage,
    // not just its table ID and FK/index generation digests.
    var checked = plan;
    checked.catalog_coverage = .checks_v1;
    checked.child_after.read_schema_json = before_json;
    try checked.validate(alloc);
    var native = checked;
    const persistence: records.RelationPersistence.Descriptor = .{ .kind = .unlogged, .owner_node_id = 9, .owner_store_id = 11, .generation_instance = @splat(2), .data_generation = 1 };
    native.child_before.sql_persistence = persistence;
    native.child_after.sql_persistence = persistence;
    var native_parent = native.parents[0];
    native_parent.table.sql_persistence = persistence;
    native.parents = &.{native_parent};
    try native.validate(alloc);
    var historical = native;
    historical.historical_reference_coverage = true;
    try historical.requireAdmissionCoverage();
    try std.testing.expectEqual(@import("topology_protocol.zig").native_fk_loss_version, historical.historicalCoverageAdmissionVersion());
    var active: Publication = .{ .plan = native, .plan_digest = try native.digest(alloc), .child_identity = try native.childIdentity(alloc), .revision = 1, .phase = .fencing_child };
    const absent_marker = try std.json.Stringify.valueAlloc(alloc, active, .{});
    try std.testing.expect(std.mem.indexOf(u8, absent_marker, "native_loss_reset") == null);
    const reset_id: Id = @splat(42);
    const canceled = (try active.cancelForNativeLoss(alloc, reset_id)).?;
    try std.testing.expectEqual(Phase.canceled, canceled.phase);
    try std.testing.expectEqual(@as(u64, 2), canceled.revision);
    try std.testing.expectEqual(reset_id, canceled.native_loss_reset.?);
    try std.testing.expectEqual(@as(usize, 0), canceled.child_canceled.len);
    try std.testing.expectEqual(@as(usize, 0), canceled.parent_canceled.len);
    try canceled.validate(alloc);
    const encoded_cancellation = try std.json.Stringify.valueAlloc(alloc, canceled, .{});
    const recovered_cancellation = try std.json.parseFromSliceLeaky(Publication, alloc, encoded_cancellation, .{ .allocate = .alloc_always });
    try recovered_cancellation.validate(alloc);
    try std.testing.expectEqual(reset_id, recovered_cancellation.native_loss_reset.?);
    try std.testing.expectError(error.GenerationPublicationChanged, recovered_cancellation.apply(alloc, .{
        .plan_id = active.plan.id,
        .child_table_id = active.plan.child_before.table_id,
        .expected_revision = active.revision,
        .action = .cancel,
        .catalog_coverage = active.plan.catalog_coverage,
    }));
    try std.testing.expect((try canceled.cancelForNativeLoss(alloc, reset_id)) == null);
    active.phase = .installing_child;
    try std.testing.expect((try active.cancelForNativeLoss(alloc, reset_id)) == null);
    active.phase = .fencing_child;
    native_parent.table.table_id += 1;
    active.plan.parents = &.{native_parent};
    try std.testing.expect((try active.cancelForNativeLoss(alloc, reset_id)) == null);
    historical.parents = active.plan.parents;
    try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, historical.requireAdmissionCoverage());

    var forged_images = checked;
    forged_images.child_after.description = "unrelated metadata mutation";
    try std.testing.expectError(error.InvalidGenerationPublication, forged_images.validate(alloc));
    forged_images = checked;
    forged_images.child_after.read_schema_json = after_json;
    try std.testing.expectError(error.InvalidGenerationPublication, forged_images.validate(alloc));
    forged_images = checked;
    forged_images.child_after.read_schema_json = "";
    try std.testing.expectError(error.InvalidGenerationPublication, forged_images.validate(alloc));
    for ([_]struct { from: []const u8, to: []const u8 }{
        .{ .from = "\"type\":\"integer\"", .to = "\"type\":\"number\"" },
        .{ .from = "\"foreign_keys\"", .to = "\"checks\":[{\"name\":\"extra\",\"column\":\"id\",\"op\":\"gt\",\"value\":0}],\"foreign_keys\"" },
    }) |edit| {
        forged_images = checked;
        forged_images.child_after.schema_json = try std.mem.replaceOwned(u8, alloc, after_json, edit.from, edit.to);
        try std.testing.expectError(error.InvalidGenerationPublication, forged_images.validate(alloc));
    }
    // Adding a nullable field must not change already issued digest inputs.
    const legacy_json = try std.json.Stringify.valueAlloc(alloc, .{ .id = plan.id, .child_before = plan.child_before, .child_after = plan.child_after, .child_catalog_before_b64 = plan.child_catalog_before_b64, .child_ranges = plan.child_ranges, .child_fences = plan.child_fences, .parents = plan.parents }, .{});
    try std.testing.expectEqualStrings(legacy_json, try std.json.Stringify.valueAlloc(alloc, plan, .{}));
    var named = plan;
    var schema_digest: [32]u8 = undefined;
    std.crypto.hash.Blake3.hash(before_json, &schema_digest, .{});
    named.constraint_name_guard = .{
        .target = .{ .name = "nodes" },
        .logical_table = "nodes",
        .owner = .{ .table_id = 101, .schema_version = 1, .schema_digest = schema_digest, .kind = .table },
        .incarnation = @splat(1),
        .constraint_name_admission = .{ .namespace_id = 1, .names = &.{.{ .name = "self_fk", .kind = .foreign_key }} },
    };
    try named.validate(alloc);
    const named_json = try std.json.Stringify.valueAlloc(alloc, named, .{});
    const recovered = try std.json.parseFromSliceLeaky(Plan, alloc, named_json, .{ .allocate = .alloc_always });
    try recovered.validate(alloc);
    try std.testing.expectEqualStrings("self_fk", recovered.constraint_name_guard.?.constraint_name_admission.?.names[0].name);
    try std.testing.expectEqualDeep(try named.digest(alloc), try recovered.digest(alloc));
    try std.testing.expect(!std.mem.eql(u8, &(try plan.digest(alloc)), &(try named.digest(alloc))));
    var bad_named = named;
    bad_named.constraint_name_guard.?.owner.schema_digest[0] ^= 1;
    try std.testing.expectError(error.InvalidGenerationPublication, bad_named.validate(alloc));
    bad_named = named;
    bad_named.constraint_name_guard.?.constraint_name_admission.?.names = &.{.{ .name = "pk", .kind = .unique }};
    try std.testing.expectError(error.InvalidGenerationPublication, bad_named.validate(alloc));
    bad_named = named;
    bad_named.constraint_name_guard.?.constraint_name_admission.?.names = &.{.{ .name = "missing_fk", .kind = .foreign_key }};
    try std.testing.expectError(error.InvalidGenerationPublication, bad_named.validate(alloc));
    var wrong_role = fence;
    wrong_role.role = .child_generation_source;
    var invalid = plan;
    invalid.child_fences = &.{wrong_role};
    try std.testing.expectError(error.InvalidGenerationPublication, invalid.validate(alloc));
    invalid = plan;
    const changed_range: records.RangeRecord = .{ .table_id = 101, .group_id = 302, .range_id = 301, .doc_identity_shard_id = 301, .doc_identity_range_id = 301, .start_key = "" };
    invalid.parents = &.{.{ .table = table, .ranges = &.{changed_range}, .fences = &.{fence}, .transitions = &.{derived[0].transition} }};
    try std.testing.expectError(error.InvalidGenerationPublication, invalid.validate(alloc));

    const dropped_json =
        \\{"version":3,"storage_mode":"relational","default_type":"row","unique_constraints":[{"name":"pk","columns":["id"]}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"},"parent_id":{"type":"integer","nullable":true}},"additionalProperties":false}}}}
    ;
    var added = try @import("antfly_local_sources").schema_mod.parseValidatedTableSchema(alloc, after_json);
    defer added.deinit(alloc);
    var added_catalog = try compileCatalog(alloc, added, 101, compiled.value);
    defer added_catalog.deinit();
    const added_b64 = try alloc.alloc(u8, std.base64.standard.Encoder.calcSize(added_catalog.value.len));
    _ = std.base64.standard.Encoder.encode(added_b64, added_catalog.value);
    const dropped = try deriveTransitions(alloc, 101, "nodes", after_json, dropped_json, added_b64);
    try std.testing.expectEqual(@as(usize, 1), dropped.len);
    try std.testing.expect(dropped[0].transition.expected_generation != null and dropped[0].transition.next_generation == null);
    var added_digest: [32]u8 = undefined;
    std.crypto.hash.Blake3.hash(added_catalog.value, &added_digest, .{});
    var drop_fence = fence;
    drop_fence.catalog_digest = added_digest;
    const added_table: records.TableRecord = .{ .table_id = 101, .name = "nodes", .schema_json = after_json };
    const drop_plan: Plan = .{
        .id = id,
        .child_before = added_table,
        .child_after = .{ .table_id = 101, .name = "nodes", .schema_json = dropped_json },
        .child_catalog_before_b64 = added_b64,
        .child_ranges = &.{range},
        .child_fences = &.{drop_fence},
        .parents = &.{.{ .table = added_table, .ranges = &.{range}, .fences = &.{drop_fence}, .transitions = &.{dropped[0].transition} }},
    };
    try drop_plan.validate(alloc);
    try exerciseSelfPublicationRecovery(alloc, plan);
    try exerciseSelfPublicationRecovery(alloc, drop_plan);
}

fn exerciseSelfPublicationRecovery(alloc: std.mem.Allocator, plan: Plan) !void {
    const control = @import("../api/relational_fk_generation_publication.zig");
    const admission = @import("antfly_local_sources").storage_db_relational_integrity_generation_admission;
    const digest = try plan.digest(alloc);
    const identity = try plan.childIdentity(alloc);
    const range = plan.child_ranges[0];
    const fence_bytes = try plan.child_fences[0].encode();
    var fence_digest: Digest = undefined;
    std.crypto.hash.Blake3.hash(&fence_bytes, &fence_digest, .{});
    var source: control.SourceReceipt = .{
        .plan_id = plan.id,
        .child_table_id = plan.child_before.table_id,
        .child_group_id = range.group_id,
        .action = .fence,
        .plan_digest = digest,
        .fence_digest = fence_digest,
        .before_schema_version = identity.before_schema_version,
        .before_schema_digest = identity.before_schema_digest,
        .before_catalog_digest = identity.before_catalog_digest,
        .after_schema_version = identity.after_schema_version,
        .after_schema_digest = identity.after_schema_digest,
        .after_catalog_digest = identity.after_catalog_digest,
        .applied_term = 1,
        .applied_index = 1,
    };
    const transition = plan.parents[0].transitions[0];
    const transitions_digest = try admission.transitionsDigest(&.{.{
        .child_table_id = transition.child_table_id,
        .child_table_name = transition.child_table_name,
        .constraint_name = transition.constraint_name,
        .expected_generation = transition.expected_generation,
        .next_generation = transition.next_generation,
        .plan_id = plan.id,
        .decision_digest = digest,
    }});
    var parent: control.Receipt = .{
        .plan_id = plan.id,
        .parent_table_id = plan.child_before.table_id,
        .parent_group_id = range.group_id,
        .child_table_id = plan.child_before.table_id,
        .action = .stage,
        .transitions_digest = transitions_digest,
        .decision_digest = digest,
        .applied_term = 1,
        .applied_index = 2,
    };
    const make = struct {
        fn command(state: Publication, action: @FieldType(Command, "action"), source_receipt: ?control.SourceReceipt, parent_receipt: ?control.Receipt) Command {
            return .{ .plan_id = state.plan.id, .child_table_id = state.plan.child_before.table_id, .expected_revision = state.revision, .action = action, .source_receipt = source_receipt, .parent_receipt = parent_receipt };
        }
    }.command;
    var value: Publication = .{ .plan = plan, .plan_digest = digest, .child_identity = identity, .revision = 1, .phase = .fencing_child };
    try value.validate(alloc);
    var wrong_source = source;
    wrong_source.fence_digest = @splat(99);
    try std.testing.expectError(error.InvalidGenerationPublication, value.apply(alloc, make(value, .child_fenced, wrong_source, null)));
    value = try value.apply(alloc, make(value, .child_fenced, source, null));
    value = try value.apply(alloc, make(value, .parent_staged, null, parent));
    {
        // A pre-decision cancellation may retire both roles, but a delayed
        // activation receipt cannot revive the canceled publication.
        var canceled = try value.apply(alloc, make(value, .cancel, null, null));
        var canceled_parent = parent;
        canceled_parent.action = .cancel;
        canceled_parent.applied_index = 3;
        canceled = try canceled.apply(alloc, make(canceled, .parent_canceled, null, canceled_parent));
        var canceled_source = source;
        canceled_source.action = .cancel;
        canceled_source.applied_index = 4;
        canceled = try canceled.apply(alloc, make(canceled, .child_canceled, canceled_source, null));
        try std.testing.expectEqual(Phase.canceled, canceled.phase);
        try canceled.validateState(alloc);
        var late_parent = parent;
        late_parent.action = .activate;
        late_parent.applied_index = 5;
        try std.testing.expectError(error.GenerationPublicationChanged, canceled.apply(alloc, make(canceled, .parent_activated, null, late_parent)));
    }
    parent.action = .activate;
    parent.applied_index = 3;
    value = try value.apply(alloc, make(value, .parent_activated, null, parent));
    try std.testing.expectEqual(Phase.acknowledging_parents, value.phase);
    try std.testing.expectError(error.GenerationPublicationChanged, value.apply(alloc, make(value, .publish_child, null, null)));
    try std.testing.expectError(error.GenerationPublicationChanged, value.apply(alloc, make(value, .cancel, null, null)));

    // Recover after activation, then prove the exact parent ACK is required.
    const activated_bytes = try std.json.Stringify.valueAlloc(alloc, value, .{});
    value = try record_reader.parseFromSliceLeaky(Publication, alloc, activated_bytes, .{});
    try value.validate(alloc);
    parent.action = .acknowledge;
    parent.applied_index = 4;
    var wrong_parent = parent;
    wrong_parent.parent_group_id += 1;
    try std.testing.expectError(error.InvalidGenerationPublication, value.apply(alloc, make(value, .parent_acknowledged, null, wrong_parent)));
    const ack = make(value, .parent_acknowledged, null, parent);
    value = try value.apply(alloc, ack);
    try std.testing.expectEqual(Phase.publishing_child, value.phase);
    try std.testing.expectError(error.GenerationPublicationChanged, value.apply(alloc, ack));

    // Recover after ACK, then ensure replay cannot advance the same revision.
    const acknowledged_bytes = try std.json.Stringify.valueAlloc(alloc, value, .{});
    value = try record_reader.parseFromSliceLeaky(Publication, alloc, acknowledged_bytes, .{});
    try value.validate(alloc);
    value = try value.apply(alloc, make(value, .publish_child, null, null));
    source.action = .install;
    source.applied_index = 5;
    const install = make(value, .child_installed, source, null);
    value = try value.apply(alloc, install);
    try std.testing.expectEqual(Phase.published, value.phase);
    try std.testing.expectError(error.GenerationPublicationChanged, value.apply(alloc, install));
}

test "initial MATCH PARTIAL publication pins parent witness support" {
    const alloc = std.testing.allocator;
    const child_json =
        \\{"version":1,"storage_mode":"relational","default_type":"row","foreign_keys":[{"name":"fk","child_columns":["a","b"],"parent_table":"parent","parent_columns":["a","b"],"match":"partial"}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"a":{"type":"integer","nullable":true},"b":{"type":"integer","nullable":true}},"additionalProperties":false}}}}
    ;
    const parent_json =
        \\{"version":1,"x-antfly-column-lineage":{"version":1,"start":0},"storage_mode":"relational","default_type":"row","unique_constraints":[{"name":"pk","columns":["a","b"]}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"a":{"type":"integer","nullable":true},"b":{"type":"integer","nullable":true}},"additionalProperties":false}}}}
    ;
    var child = try @import("antfly_local_sources").schema_mod.parseValidatedTableSchema(alloc, child_json);
    defer child.deinit(alloc);
    const fks = try child.relationalForeignKeyDefinitions(alloc);
    defer alloc.free(fks);
    var validation_arena = std.heap.ArenaAllocator.init(alloc);
    defer validation_arena.deinit();
    const validation = try @import("antfly_local_sources").schema_relational_foreign_key_target.ChildTargets.init(validation_arena.allocator(), child, fks);
    try std.testing.expectError(error.ForeignKeyPartialSupportIndexRequired, validation.validateParent(alloc, "parent", parent_json));
    const supported = (try @import("antfly_local_sources").schema_relational_witness_indexes.ensureCoverage(alloc, parent_json, &.{ "a", "b" })).?;
    defer alloc.free(supported);
    const no_full_text: records.TableRecord = .{
        .table_id = 201,
        .name = "parent",
        .schema_json = parent_json,
        .indexes_json = "{}",
    };
    const no_full_text_after = try @import("../api/tables.zig").applySchemaUpdateRecord(alloc, &no_full_text, supported);
    defer table_manager.freeTable(alloc, no_full_text_after);
    try std.testing.expect((try supportIndexIncarnation(alloc, no_full_text, no_full_text_after)) == null);
    const recomputed = try @import("../api/tables.zig").applySchemaUpdateRecordWithIncarnation(alloc, &no_full_text, supported, 1);
    defer table_manager.freeTable(alloc, recomputed);
    try std.testing.expect(table_manager.tableDefinitionsEqual(no_full_text_after, recomputed));
    // A pre-upgrade lineage_v1 support plan retained the normalized
    // predecessor without binding history, even for a stamped parent.
    try std.testing.expectEqualStrings(parent_json, no_full_text_after.read_schema_json);
    const tables = @import("../api/tables.zig");
    const prepared = try tables.witnessSupportRecord(alloc, &no_full_text, supported, null, .lineage_v1);
    defer table_manager.freeTable(alloc, prepared);
    const historical_read = try tables.normalizeSchemaVersion(alloc, parent_json, 1);
    defer alloc.free(historical_read);
    try std.testing.expectEqualStrings(historical_read, prepared.read_schema_json);
    var historical = no_full_text_after;
    historical.read_schema_json = historical_read;
    try std.testing.expect(try supportUpdateMatches(alloc, no_full_text, historical, supported, 1, .lineage_v1));
    try std.testing.expect(!try supportUpdateMatches(alloc, no_full_text, no_full_text_after, supported, 1, .lineage_v1));
    try validation.validateParent(alloc, "parent", supported);
    var names_arena = std.heap.ArenaAllocator.init(alloc);
    defer names_arena.deinit();
    const names = try initialPartialSupportNames(names_arena.allocator(), child_json, .{ .table_id = 201, .name = "parent", .schema_json = supported });
    try std.testing.expectEqual(@as(usize, 2), names.len);
    try std.testing.expectEqualStrings(&@import("antfly_local_sources").schema_relational_witness_indexes.supportName("a"), names[0]);
    try std.testing.expectEqualStrings(&@import("antfly_local_sources").schema_relational_witness_indexes.supportName("b"), names[1]);
    try std.testing.expectError(error.ForeignKeyTargetNotUnique, validation.validateParent(alloc, "parent", child_json));
}

test "FK generation publication derives history-bound replacement and reparenting" {
    const alloc = std.testing.allocator;
    const before_json =
        \\{"version":1,"storage_mode":"relational","default_type":"row","foreign_keys":[{"name":"fk","child_columns":["id"],"parent_table":"parent_a","parent_columns":["id"]}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"}},"additionalProperties":false}}}}
    ;
    const changed_json =
        \\{"version":2,"storage_mode":"relational","default_type":"row","foreign_keys":[{"name":"fk","child_columns":["id"],"parent_table":"parent_a","parent_columns":["id"],"on_delete":"cascade"}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"}},"additionalProperties":false}}}}
    ;
    const reparent_json =
        \\{"version":2,"storage_mode":"relational","default_type":"row","foreign_keys":[{"name":"fk","child_columns":["id"],"parent_table":"parent_b","parent_columns":["id"]}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"}},"additionalProperties":false}}}}
    ;
    try std.testing.expectEqual(@as(usize, 0), (try initialPartialSupportNames(alloc, before_json, .{ .table_id = 202, .name = "parent_a" })).len);
    var before = try @import("antfly_local_sources").schema_mod.parseValidatedTableSchema(alloc, before_json);
    defer before.deinit(alloc);
    var compiled = try compileCatalog(alloc, before, 101, null);
    defer compiled.deinit();
    const old_b64 = try alloc.alloc(u8, std.base64.standard.Encoder.calcSize(compiled.value.len));
    defer alloc.free(old_b64);
    _ = std.base64.standard.Encoder.encode(old_b64, compiled.value);
    const changed = try deriveTransitions(alloc, 101, "child", before_json, changed_json, old_b64);
    defer freeDerivedTransitions(alloc, changed);
    try std.testing.expectEqual(@as(usize, 1), changed.len);
    try std.testing.expectEqualStrings("parent_a", changed[0].parent_table_name);
    try std.testing.expect(changed[0].transition.expected_generation != null);
    try std.testing.expect(changed[0].transition.next_generation != null);
    try std.testing.expect(!generationEqual(changed[0].transition.expected_generation, changed[0].transition.next_generation));
    const reparented = try deriveTransitions(alloc, 101, "child", before_json, reparent_json, old_b64);
    defer freeDerivedTransitions(alloc, reparented);
    try std.testing.expectEqual(@as(usize, 2), reparented.len);
    try std.testing.expectEqualStrings("parent_a", reparented[0].parent_table_name);
    try std.testing.expectEqualStrings("parent_b", reparented[1].parent_table_name);
    try std.testing.expect(reparented[0].transition.expected_generation != null and reparented[0].transition.next_generation == null);
    try std.testing.expect(reparented[1].transition.expected_generation == null and reparented[1].transition.next_generation != null);

    var id: Id = @splat(0);
    std.mem.writeInt(u64, id[0..8], 7, .little);
    std.mem.writeInt(u64, id[8..16], 1, .little);
    const child_range: records.RangeRecord = .{ .table_id = 101, .group_id = 301, .range_id = 301, .doc_identity_shard_id = 301, .doc_identity_range_id = 301, .start_key = "" };
    const parent_range: records.RangeRecord = .{ .table_id = 202, .group_id = 401, .range_id = 401, .doc_identity_shard_id = 401, .doc_identity_range_id = 401, .start_key = "" };
    const child_fence: topology.Fence = .{ .transition_id = 7, .attempt = 1, .peer_group_id = 301, .owner_group_id = 301, .role = .child_generation_source, .namespace = .{ .table_id = 101, .shard_id = 301, .range_id = 301 }, .catalog_digest = @splat(1) };
    const parent_fence: topology.Fence = .{ .transition_id = 7, .attempt = 1, .peer_group_id = 401, .owner_group_id = 401, .role = .child_generation_parent, .namespace = .{ .table_id = 202, .shard_id = 401, .range_id = 401 }, .catalog_digest = @splat(2) };
    const plan: Plan = .{
        .id = id,
        .child_before = .{ .table_id = 101, .name = "child", .schema_json = before_json },
        .child_after = .{ .table_id = 101, .name = "child", .schema_json = changed_json },
        .child_catalog_before_b64 = old_b64,
        .child_ranges = &.{child_range},
        .child_fences = &.{child_fence},
        .parents = &.{.{ .table = .{ .table_id = 202, .name = "parent_a" }, .ranges = &.{parent_range}, .fences = &.{parent_fence}, .transitions = &.{changed[0].transition} }},
    };
    const digest = try plan.digest(alloc);
    const publication: Publication = .{ .plan = plan, .plan_digest = digest, .child_identity = try plan.childIdentity(alloc), .revision = 1, .phase = .fencing_child };
    try publication.validate(alloc);
    try std.testing.expectError(error.GenerationPublicationChanged, publication.apply(alloc, .{ .plan_id = id, .child_table_id = 101, .expected_revision = 2, .action = .cancel }));
    var forged = plan;
    var wrong = changed[0].transition;
    wrong.next_generation = @splat(9);
    forged.parents = &.{.{ .table = .{ .table_id = 202, .name = "parent_a" }, .ranges = &.{parent_range}, .fences = &.{parent_fence}, .transitions = &.{wrong} }};
    try std.testing.expectError(error.InvalidGenerationPublication, forged.validate(alloc));
}

test "FK generation DROP requires drained child receipt and parent ACK before schema publication" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const alloc = arena.allocator();
    const before_json =
        \\{"version":1,"storage_mode":"relational","default_type":"row","foreign_keys":[{"name":"fk","child_columns":["id"],"parent_table":"parent","parent_columns":["id"]}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"}},"additionalProperties":false}}}}
    ;
    const after_json =
        \\{"version":2,"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"}},"additionalProperties":false}}}}
    ;
    var before = try @import("antfly_local_sources").schema_mod.parseValidatedTableSchema(alloc, before_json);
    defer before.deinit(alloc);
    var compiled = try compileCatalog(alloc, before, 101, null);
    defer compiled.deinit();
    const old_b64 = try alloc.alloc(u8, std.base64.standard.Encoder.calcSize(compiled.value.len));
    _ = std.base64.standard.Encoder.encode(old_b64, compiled.value);
    const derived = try deriveTransitions(alloc, 101, "child", before_json, after_json, old_b64);
    try std.testing.expectEqual(@as(usize, 1), derived.len);
    try std.testing.expectEqualStrings("parent", derived[0].parent_table_name);
    try std.testing.expect(derived[0].transition.expected_generation != null);
    try std.testing.expect(derived[0].transition.next_generation == null);

    var id: Id = @splat(0);
    std.mem.writeInt(u64, id[0..8], 7, .little);
    std.mem.writeInt(u64, id[8..16], 1, .little);
    const child_range: records.RangeRecord = .{ .table_id = 101, .group_id = 301, .range_id = 301, .doc_identity_shard_id = 301, .doc_identity_range_id = 301, .start_key = "" };
    const parent_range: records.RangeRecord = .{ .table_id = 202, .group_id = 401, .range_id = 401, .doc_identity_shard_id = 401, .doc_identity_range_id = 401, .start_key = "" };
    const child_fence: topology.Fence = .{ .transition_id = 7, .attempt = 1, .peer_group_id = 301, .owner_group_id = 301, .role = .child_generation_source, .namespace = .{ .table_id = 101, .shard_id = 301, .range_id = 301 }, .catalog_digest = @splat(1) };
    const parent_fence: topology.Fence = .{ .transition_id = 7, .attempt = 1, .peer_group_id = 401, .owner_group_id = 401, .role = .child_generation_parent, .namespace = .{ .table_id = 202, .shard_id = 401, .range_id = 401 }, .catalog_digest = @splat(2) };
    const plan: Plan = .{
        .id = id,
        .child_before = .{ .table_id = 101, .name = "child", .schema_json = before_json },
        .child_after = .{ .table_id = 101, .name = "child", .schema_json = after_json },
        .child_catalog_before_b64 = old_b64,
        .child_ranges = &.{child_range},
        .child_fences = &.{child_fence},
        .parents = &.{.{ .table = .{ .table_id = 202, .name = "parent" }, .ranges = &.{parent_range}, .fences = &.{parent_fence}, .transitions = &.{derived[0].transition} }},
    };
    const digest = try plan.digest(alloc);
    const identity = try plan.childIdentity(alloc);
    var value: Publication = .{ .plan = plan, .plan_digest = digest, .child_identity = identity, .revision = 1, .phase = .fencing_child };
    try value.validate(alloc);
    const command = struct {
        fn make(state: Publication, action: @FieldType(Command, "action"), source: ?@import("../api/relational_fk_generation_publication.zig").SourceReceipt, parent: ?@import("../api/relational_fk_generation_publication.zig").Receipt) Command {
            return .{ .plan_id = state.plan.id, .child_table_id = state.plan.child_before.table_id, .expected_revision = state.revision, .action = action, .source_receipt = source, .parent_receipt = parent };
        }
    }.make;
    try std.testing.expectError(error.GenerationPublicationChanged, value.apply(alloc, command(value, .publish_child, null, null)));
    const control = @import("../api/relational_fk_generation_publication.zig");
    const admission = @import("antfly_local_sources").storage_db_relational_integrity_generation_admission;
    const fence_bytes = try child_fence.encode();
    var fence_digest: Digest = undefined;
    std.crypto.hash.Blake3.hash(&fence_bytes, &fence_digest, .{});
    var source: control.SourceReceipt = .{
        .plan_id = id,
        .child_table_id = 101,
        .child_group_id = 301,
        .action = .fence,
        .plan_digest = digest,
        .fence_digest = fence_digest,
        .before_schema_version = identity.before_schema_version,
        .before_schema_digest = identity.before_schema_digest,
        .before_catalog_digest = identity.before_catalog_digest,
        .after_schema_version = identity.after_schema_version,
        .after_schema_digest = identity.after_schema_digest,
        .after_catalog_digest = identity.after_catalog_digest,
        .applied_term = 1,
        .applied_index = 1,
    };
    value = try value.apply(alloc, command(value, .child_fenced, source, null));
    try std.testing.expectEqual(Phase.staging_parents, value.phase);
    try std.testing.expectError(error.GenerationPublicationChanged, value.apply(alloc, command(value, .publish_child, null, null)));
    const transition = derived[0].transition;
    const transitions_digest = try admission.transitionsDigest(&.{.{
        .child_table_id = transition.child_table_id,
        .child_table_name = transition.child_table_name,
        .constraint_name = transition.constraint_name,
        .expected_generation = transition.expected_generation,
        .next_generation = transition.next_generation,
        .plan_id = id,
        .decision_digest = digest,
    }});
    var parent: control.Receipt = .{
        .plan_id = id,
        .parent_table_id = 202,
        .parent_group_id = 401,
        .child_table_id = 101,
        .action = .stage,
        .transitions_digest = transitions_digest,
        .decision_digest = digest,
        .applied_term = 1,
        .applied_index = 2,
    };
    value = try value.apply(alloc, command(value, .parent_staged, null, parent));
    try std.testing.expectEqual(Phase.activating_parents, value.phase);
    parent.action = .activate;
    parent.applied_index = 3;
    value = try value.apply(alloc, command(value, .parent_activated, null, parent));
    try std.testing.expectEqual(Phase.acknowledging_parents, value.phase);
    try std.testing.expectError(error.GenerationPublicationChanged, value.apply(alloc, command(value, .publish_child, null, null)));
    const serialized = try std.json.Stringify.valueAlloc(alloc, value, .{});
    value = try std.json.parseFromSliceLeaky(Publication, alloc, serialized, .{});
    parent.action = .acknowledge;
    parent.applied_index = 4;
    value = try value.apply(alloc, command(value, .parent_acknowledged, null, parent));
    try std.testing.expectEqual(Phase.publishing_child, value.phase);
    value = try value.apply(alloc, command(value, .publish_child, null, null));
    try std.testing.expectEqual(Phase.installing_child, value.phase);
    source.action = .install;
    source.applied_index = 5;
    value = try value.apply(alloc, command(value, .child_installed, source, null));
    try std.testing.expectEqual(Phase.published, value.phase);
}

pub fn schemaHasUnvalidatedForeignKeys(alloc: std.mem.Allocator, bytes: []const u8) !bool {
    if (bytes.len == 0) return false;
    const Shape = struct { foreign_keys: ?[]const struct { not_valid: ?bool = null } = null };
    var parsed = record_reader.parseFromSlice(Shape, alloc, bytes, .{ .ignore_unknown_fields = true }) catch |err| return if (err == error.OutOfMemory) err else error.InvalidGenerationPublication;
    defer parsed.deinit();
    if (parsed.value.foreign_keys) |rules| for (rules) |rule| if (rule.not_valid orelse false) return true;
    return false;
}

test "FK historical reference coverage requires independent durable completion ACK after child install" {
    try exerciseHistoricalReferenceCoverage(false);
}

test "SQL drop retirement requires durable parent coverage completion before catalog deletion" {
    try exerciseHistoricalReferenceCoverage(true);
}

fn exerciseHistoricalReferenceCoverage(sql_drop: bool) !void {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const alloc = arena.allocator();
    const before_json =
        \\{"version":1,"storage_mode":"relational","default_type":"row","foreign_keys":[{"name":"fk","child_columns":["id"],"parent_table":"parent","parent_columns":["id"]}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"}},"additionalProperties":false}}}}
    ;
    const after_json =
        \\{"version":2,"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"}},"additionalProperties":false}}}}
    ;
    var before = try @import("antfly_local_sources").schema_mod.parseValidatedTableSchema(alloc, before_json);
    defer before.deinit(alloc);
    var compiled = try compileCatalogWithCoverage(alloc, before, 101, null, if (sql_drop) .checks_v1 else .legacy);
    defer compiled.deinit();
    const old_b64 = try alloc.alloc(u8, std.base64.standard.Encoder.calcSize(compiled.value.len));
    _ = std.base64.standard.Encoder.encode(old_b64, compiled.value);
    const derived = try deriveTransitions(alloc, 101, "child", before_json, after_json, old_b64);
    try std.testing.expectEqual(@as(usize, 1), derived.len);
    try std.testing.expectEqualStrings("parent", derived[0].parent_table_name);
    try std.testing.expect(derived[0].transition.expected_generation != null);
    try std.testing.expect(derived[0].transition.next_generation == null);

    var id: Id = @splat(0);
    std.mem.writeInt(u64, id[0..8], 7, .little);
    std.mem.writeInt(u64, id[8..16], 1, .little);
    const child_range: records.RangeRecord = .{ .table_id = 101, .group_id = 301, .range_id = 301, .doc_identity_shard_id = 301, .doc_identity_range_id = 301, .start_key = "" };
    const parent_range: records.RangeRecord = .{ .table_id = 202, .group_id = 401, .range_id = 401, .doc_identity_shard_id = 401, .doc_identity_range_id = 401, .start_key = "" };
    const child_fence: topology.Fence = .{ .transition_id = 7, .attempt = 1, .peer_group_id = 301, .owner_group_id = 301, .role = .child_generation_source, .namespace = .{ .table_id = 101, .shard_id = 301, .range_id = 301 }, .catalog_digest = @splat(1) };
    const parent_fence: topology.Fence = .{ .transition_id = 7, .attempt = 1, .peer_group_id = 401, .owner_group_id = 401, .role = .child_generation_parent, .namespace = .{ .table_id = 202, .shard_id = 401, .range_id = 401 }, .catalog_digest = @splat(2) };
    var source_digest: Digest = undefined;
    std.crypto.hash.Blake3.hash(before_json, &source_digest, .{});
    const plan: Plan = .{
        .historical_reference_coverage = true,
        .catalog_coverage = if (sql_drop) .checks_v1 else .legacy,
        .sql_drop = if (sql_drop) .{ .target = .{ .name = "child" }, .logical_table = "child", .owner = .{ .table_id = 101, .schema_version = 1, .schema_digest = source_digest, .kind = .table }, .incarnation = @splat(1) } else null,
        .id = id,
        .child_before = .{ .table_id = 101, .name = "child", .schema_json = before_json },
        .child_after = .{ .table_id = 101, .name = "child", .schema_json = after_json, .read_schema_json = if (sql_drop) before_json else "" },
        .child_catalog_before_b64 = old_b64,
        .child_ranges = &.{child_range},
        .child_fences = &.{child_fence},
        .parents = &.{.{ .table = .{ .table_id = 202, .name = "parent" }, .ranges = &.{parent_range}, .fences = &.{parent_fence}, .transitions = &.{derived[0].transition} }},
    };
    const digest = try plan.digest(alloc);
    const identity = try plan.childIdentity(alloc);
    var value: Publication = .{ .plan = plan, .plan_digest = digest, .child_identity = identity, .revision = 1, .phase = .fencing_child };
    try value.validate(alloc);
    const command = struct {
        fn make(state: Publication, action: @FieldType(Command, "action"), source: ?@import("../api/relational_fk_generation_publication.zig").SourceReceipt, parent: ?@import("../api/relational_fk_generation_publication.zig").Receipt) Command {
            return .{ .plan_id = state.plan.id, .child_table_id = state.plan.child_before.table_id, .expected_revision = state.revision, .action = action, .source_receipt = source, .parent_receipt = parent, .catalog_coverage = state.plan.catalog_coverage };
        }
    }.make;
    try std.testing.expectError(error.GenerationPublicationChanged, value.apply(alloc, command(value, .publish_child, null, null)));
    const control = @import("../api/relational_fk_generation_publication.zig");
    const admission = @import("antfly_local_sources").storage_db_relational_integrity_generation_admission;
    const fence_bytes = try child_fence.encode();
    var fence_digest: Digest = undefined;
    std.crypto.hash.Blake3.hash(&fence_bytes, &fence_digest, .{});
    var source: control.SourceReceipt = .{
        .plan_id = id,
        .child_table_id = 101,
        .child_group_id = 301,
        .action = .fence,
        .plan_digest = digest,
        .fence_digest = fence_digest,
        .before_schema_version = identity.before_schema_version,
        .before_schema_digest = identity.before_schema_digest,
        .before_catalog_digest = identity.before_catalog_digest,
        .after_schema_version = identity.after_schema_version,
        .after_schema_digest = identity.after_schema_digest,
        .after_catalog_digest = identity.after_catalog_digest,
        .applied_term = 1,
        .applied_index = 1,
    };
    value = try value.apply(alloc, command(value, .child_fenced, source, null));
    try std.testing.expectEqual(Phase.staging_parents, value.phase);
    try std.testing.expectError(error.GenerationPublicationChanged, value.apply(alloc, command(value, .publish_child, null, null)));
    const transition = derived[0].transition;
    const transitions_digest = try admission.transitionsDigest(&.{.{
        .child_table_id = transition.child_table_id,
        .child_table_name = transition.child_table_name,
        .constraint_name = transition.constraint_name,
        .expected_generation = transition.expected_generation,
        .next_generation = transition.next_generation,
        .plan_id = id,
        .decision_digest = digest,
    }});
    var parent: control.Receipt = .{
        .plan_id = id,
        .parent_table_id = 202,
        .parent_group_id = 401,
        .child_table_id = 101,
        .action = .stage,
        .transitions_digest = transitions_digest,
        .decision_digest = digest,
        .applied_term = 1,
        .applied_index = 2,
    };
    value = try value.apply(alloc, command(value, .parent_staged, null, parent));
    try std.testing.expectEqual(Phase.activating_parents, value.phase);
    parent.action = .activate;
    parent.applied_index = 3;
    value = try value.apply(alloc, command(value, .parent_activated, null, parent));
    try std.testing.expectEqual(Phase.acknowledging_parents, value.phase);
    try std.testing.expectError(error.GenerationPublicationChanged, value.apply(alloc, command(value, .publish_child, null, null)));
    const serialized = try std.json.Stringify.valueAlloc(alloc, value, .{});
    value = try record_reader.parseFromSliceLeaky(Publication, alloc, serialized, .{});
    parent.action = .acknowledge;
    parent.applied_index = 4;
    value = try value.apply(alloc, command(value, .parent_acknowledged, null, parent));
    if (sql_drop) {
        try std.testing.expectEqual(Phase.acknowledging_reference_coverage, value.phase);
        try std.testing.expectError(error.GenerationPublicationChanged, value.apply(alloc, command(value, .publish_child, null, null)));
        try std.testing.expectEqual(@as(usize, 0), value.child_installed.len);
        // A forged publishing phase cannot substitute the early parent ACK
        // for its independent durable coverage-completion receipt.
        var forged = value;
        forged.phase = .publishing_child;
        try std.testing.expectError(error.InvalidGenerationPublication, forged.apply(alloc, command(forged, .publish_child, null, null)));
    } else {
        try std.testing.expectEqual(Phase.publishing_child, value.phase);
        value = try value.apply(alloc, command(value, .publish_child, null, null));
        try std.testing.expectEqual(Phase.installing_child, value.phase);
        source.action = .install;
        source.applied_index = 5;
        try std.testing.expectError(error.InvalidGenerationPublication, value.apply(alloc, command(value, .child_installed, source, null)));
        source.reference_coverage_ready = true;
        value = try value.apply(alloc, command(value, .child_installed, source, null));
    }
    try std.testing.expectEqual(Phase.acknowledging_reference_coverage, value.phase);
    try std.testing.expectError(error.GenerationPublicationChanged, value.apply(alloc, command(value, .parent_acknowledged, null, parent)));
    const pending_bytes = try std.json.Stringify.valueAlloc(alloc, value, .{});
    value = try record_reader.parseFromSliceLeaky(Publication, alloc, pending_bytes, .{});
    try value.validate(alloc);
    parent.reference_coverage_ready = true;
    parent.applied_index = 6;
    const covered = command(value, .parent_acknowledged, null, parent);
    value = try value.apply(alloc, covered);
    try value.validate(alloc);
    try std.testing.expectEqual(if (sql_drop) Phase.publishing_child else Phase.published, value.phase);
    try std.testing.expectEqual(@as(usize, 1), value.parent_coverage_acknowledged.len);
    try std.testing.expectError(error.GenerationPublicationChanged, value.apply(alloc, covered));
    if (sql_drop) {
        const recovered = try std.json.Stringify.valueAlloc(alloc, value, .{});
        value = try record_reader.parseFromSliceLeaky(Publication, alloc, recovered, .{});
        value = try value.apply(alloc, command(value, .publish_child, null, null));
        try std.testing.expectEqual(Phase.published, value.phase);
        try std.testing.expectEqual(@as(usize, 0), value.child_installed.len);
        try value.validate(alloc);
    }
}

test "SQL drop retirement validates zero parent source barriers terminal recovery and cancellation" {
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const schema_api = @import("antfly_local_sources").schema_mod;
    const before_json = "{\"version\":1,\"storage_mode\":\"relational\",\"default_type\":\"row\",\"unique_constraints\":[{\"name\":\"pk\",\"columns\":[\"id\"]}],\"document_schemas\":{\"row\":{\"schema\":{\"type\":\"object\",\"properties\":{\"id\":{\"type\":\"integer\"}}}}}}";
    const after_json = try std.mem.replaceOwned(u8, a, before_json, "\"version\":1", "\"version\":2");
    var before_schema = try schema_api.parseValidatedTableSchema(a, before_json);
    defer before_schema.deinit(a);
    var compiled = try compileCatalogWithCoverage(a, before_schema, 101, null, .checks_v1);
    defer compiled.deinit();
    const encoded = try a.alloc(u8, std.base64.standard.Encoder.calcSize(compiled.value.len));
    _ = std.base64.standard.Encoder.encode(encoded, compiled.value);
    var source_digest: Digest = undefined;
    std.crypto.hash.Blake3.hash(before_json, &source_digest, .{});
    var catalog_digest: Digest = undefined;
    std.crypto.hash.Blake3.hash(compiled.value, &catalog_digest, .{});
    var id: Id = undefined;
    std.mem.writeInt(u64, id[0..8], 7, .little);
    std.mem.writeInt(u64, id[8..16], 1, .little);
    const plan: Plan = .{
        .id = id,
        .historical_reference_coverage = true,
        .catalog_coverage = .checks_v1,
        .sql_drop = .{ .target = .{ .name = "invoices" }, .logical_table = "invoices", .owner = .{ .table_id = 101, .schema_version = 1, .schema_digest = source_digest, .kind = .table }, .incarnation = @splat(1) },
        .child_before = .{ .table_id = 101, .name = "table:101", .schema_json = before_json },
        .child_after = .{ .table_id = 101, .name = "table:101", .schema_json = after_json, .read_schema_json = before_json },
        .child_catalog_before_b64 = encoded,
        .child_ranges = &.{.{ .table_id = 101, .group_id = 301, .range_id = 301, .doc_identity_shard_id = 301, .doc_identity_range_id = 301, .start_key = "" }},
        .child_fences = &.{.{ .transition_id = 7, .attempt = 1, .peer_group_id = 301, .owner_group_id = 301, .role = .child_generation_source, .namespace = .{ .table_id = 101, .shard_id = 301, .range_id = 301 }, .catalog_digest = catalog_digest }},
        .parents = &.{},
    };
    try plan.validate(a);
    var state: Publication = .{ .plan = plan, .plan_digest = try plan.digest(a), .child_identity = try plan.childIdentity(a), .revision = 1, .phase = .fencing_child };
    const request: Command = .{ .child_table_id = 101, .plan_id = id, .expected_revision = 1, .action = .publish_child, .catalog_coverage = .checks_v1 };
    try std.testing.expectError(error.GenerationPublicationChanged, state.apply(a, request));
    state.phase = .publishing_child;
    try std.testing.expectError(error.InvalidGenerationPublication, state.apply(a, request));
    state.child_fenced = &.{.{ .group_id = 301, .digest = @splat(8) }};
    try state.validate(a);
    const done = try state.apply(a, request);
    try std.testing.expectEqual(Phase.published, done.phase);
    try std.testing.expectEqual(@as(usize, 0), done.child_installed.len);
    try done.validate(a);
    const bytes = try std.json.Stringify.valueAlloc(a, done, .{});
    var restored = try std.json.parseFromSlice(Publication, a, bytes, .{ .allocate = .alloc_always });
    defer restored.deinit();
    try restored.value.validate(a);
    try std.testing.expectEqualStrings("invoices", restored.value.plan.sql_drop.?.target.name);
    var cancel = request;
    cancel.action = .cancel;
    const canceled = try state.apply(a, cancel);
    try std.testing.expectEqual(Phase.canceling, canceled.phase);
    try canceled.validate(a);
    var invalid = plan;
    invalid.sql_drop = null;
    try std.testing.expectError(error.InvalidGenerationPublication, invalid.validate(a));
    invalid = plan;
    invalid.sql_drop.?.owner.table_id += 1;
    try std.testing.expectError(error.InvalidGenerationPublication, invalid.validate(a));
}

test "SQL drop retirement policy controls reject grants installs transfers and mixed user batches" {
    const local = @import("antfly_local_sources");
    const contract = local.storage_db_relational_integrity_topology_contract;
    const batch = local.storage_db_types;
    var command: contract.Command = .{ .sql_drop_control = true, .action = .begin, .fence = .{ .transition_id = 7, .attempt = 1, .peer_group_id = 301, .owner_group_id = 301, .role = .child_generation_source, .namespace = .{ .table_id = 101, .shard_id = 301, .range_id = 301 }, .catalog_digest = @splat(1) } };
    try contract.validateSqlDropBatch(batch.BatchRequest{ .relational_topology = command });
    try std.testing.expectError(error.InvalidBatchRequest, contract.validateSqlDropBatch(batch.BatchRequest{ .relational_topology = command, .writes = &.{.{ .key = "forged", .value = "{}" }} }));
    try std.testing.expectError(error.InvalidBatchRequest, contract.validateSqlDropBatch(batch.BatchRequest{ .relational_topology = command, .activate_range_tracking = true }));
    try std.testing.expectError(error.InvalidBatchRequest, contract.validateSqlDropBatch(batch.BatchRequest{ .relational_topology = command, .restore_staging_scope = @splat(8) }));
    command.action = .install_child_schema;
    try std.testing.expect(!command.isSqlDropControl());
    command.action = .transfer;
    try std.testing.expect(!command.isSqlDropControl());
    command.action = .begin;
    command.fence.role = .rewrite_source;
    try std.testing.expect(!command.isSqlDropControl());
    command.fence.role = .child_generation_parent;
    command.action = .stage_child_generation;
    var transition: local.storage_db_relational_integrity_generation_admission.Transition = .{ .child_table_id = 101, .child_table_name = "child", .constraint_name = "fk", .expected_generation = @splat(1), .next_generation = null, .plan_id = @splat(2), .decision_digest = @splat(3) };
    command.child_generations = &.{transition};
    try std.testing.expect(command.isSqlDropControl());
    transition.next_generation = @splat(4);
    command.child_generations = &.{transition};
    try std.testing.expect(!command.isSqlDropControl());
    transition.next_generation = null;
    transition.expected_generation = null;
    command.child_generations = &.{transition};
    try std.testing.expect(!command.isSqlDropControl());
}

test "SQL drop retirement command observations require exact durable owner receipts" {
    const control = @import("../api/relational_fk_generation_publication.zig");
    var receipt = std.mem.zeroes(control.SourceReceipt);
    receipt.plan_id = @splat(1);
    receipt.child_table_id = 7;
    receipt.child_group_id = 11;
    receipt.action = .fence;
    receipt.applied_index = 1;
    const stored = [_]Receipt{.{ .group_id = 11, .digest = receipt.digest() }};
    const state: Publication = .{
        .plan = .{ .id = @splat(1), .child_before = .{ .table_id = 7, .name = "child" }, .child_after = .{ .table_id = 7, .name = "child" }, .child_catalog_before_b64 = "", .child_ranges = &.{}, .child_fences = &.{}, .parents = &.{} },
        .plan_digest = @splat(2),
        .child_identity = std.mem.zeroes(Plan.ChildIdentity),
        .revision = 2,
        .phase = .staging_parents,
        .child_fenced = &stored,
    };
    var command: Command = .{ .plan_id = @splat(1), .child_table_id = 7, .expected_revision = 1, .action = .child_fenced, .source_receipt = receipt };
    const alloc = std.testing.allocator;
    const observed = try std.json.Stringify.valueAlloc(alloc, state, .{});
    defer alloc.free(observed);
    try command.requireObserved(alloc, observed);
    receipt.applied_index = 2;
    command.source_receipt = receipt;
    try std.testing.expectError(error.MetadataMutationOutcomeUnknown, command.requireObserved(alloc, observed));
    command.source_receipt.?.applied_index = 1;
    command.plan_id[0] ^= 1;
    try std.testing.expectError(error.MetadataMutationOutcomeUnknown, command.requireObserved(alloc, observed));
    command.plan_id[0] ^= 1;
    command.expected_revision = 2;
    try std.testing.expectError(error.MetadataMutationOutcomeUnknown, command.requireObserved(alloc, observed));
}

test "schema validation publication initial partition parent binds allocated identity and reader floor" {
    const a = std.testing.allocator;
    const local = @import("antfly_local_sources");
    const source =
        \\{"version":1,"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"created_at":{"type":"datetime"}},"additionalProperties":false}}}}
    ;
    var table: records.TableRecord = .{ .table_id = 7, .name = "partition_parent", .schema_json = source };
    try std.testing.expect(!try initialPartitionParent(a, table));
    var identities = try @import("column_identity_definition.zig").initial(a, table);
    defer identities.deinit();
    const attribute = identities.value.columns[0].id;
    const parent = try local.schema_table_partitions.createParentSchema(a, table.table_id, attribute, source, .{ .key_name = "created_at" });
    defer a.free(parent);
    table.schema_json = parent;
    table.schema_reader_requirements = try local.schema_mod.readerRequirementsForDefinitions(a, parent, "");
    try std.testing.expect(try initialPartitionParent(a, table));
    table.schema_reader_requirements.?.semantic_version -= 1;
    try std.testing.expectError(error.InvalidGenerationPublication, initialPartitionParent(a, table));
    table.schema_reader_requirements.?.semantic_version += 1;
    table.table_id += 1;
    try std.testing.expectError(error.InvalidGenerationPublication, initialPartitionParent(a, table));
}
