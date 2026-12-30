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

//! Durable process admission for native TEMP/UNLOGGED owners. This contains
//! no row payloads. The caller authenticates the registered native context
//! instance before the same metadata transaction changes this boot record.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const persistence = @import("antfly_local_sources").common_topology_records.RelationPersistence;
const enrollment = @import("../../store_root_enrollment.zig");
const A = std.mem.Allocator;
pub const Phase = enum { recovering, ready, draining, clean };
pub const Record = struct {
    version: u8 = 1,
    node_id: u64,
    identity: enrollment.Identity,
    reporter_incarnation: u64,
    generation: u64,
    instance: [16]u8,
    claim_digest: [32]u8,
    unclean_restart: bool,
    phase: Phase,
    recovery_after: ?u64 = null,

    pub fn validate(self: Record) !void {
        try self.identity.validate();
        if (self.version != 1 or self.node_id != self.identity.node_id or self.reporter_incarnation == 0 or self.generation == 0 or
            std.mem.allEqual(u8, &self.instance, 0) or std.mem.allEqual(u8, &self.claim_digest, 0) or
            (self.recovery_after != null and self.phase != .recovering)) return error.InvalidSqlRelationPersistence;
    }
    pub fn boot(self: Record) persistence.Boot {
        return .{ .instance = self.instance, .unclean_restart = self.unclean_restart };
    }
    pub fn requireRegistration(self: Record, current: Registration) !void {
        try self.validate();
        if (self.reporter_incarnation != current.reporter_incarnation or
            !std.mem.eql(u8, &self.instance, &current.instance) or
            !std.mem.eql(u8, &try self.identity.digest(), &try current.identity.digest()))
            return error.SqlRelationOwnerChanged;
    }
    pub fn fingerprint(self: Record) ![32]u8 {
        try self.validate();
        var bytes: [2048]u8 = undefined;
        var writer = std.Io.Writer.fixed(&bytes);
        try std.json.Stringify.value(self, .{}, &writer);
        var digest: [32]u8 = undefined;
        std.crypto.hash.Blake3.hash(writer.buffered(), &digest, .{});
        return digest;
    }
};

pub const Registration = struct {
    identity: enrollment.Identity,
    reporter_incarnation: u64,
    instance: [16]u8,
};

/// Fixed metadata-only maintenance scope. It carries no row key, projection,
/// SQL principal or caller-authored Owner grant.
pub const MaintenanceRequest = struct {
    owner_group_id: u64,
    namespace: @import("antfly_local_sources").storage_db_doc_identity_namespace.Namespace,
    descriptor: @import("antfly_local_sources").common_topology_records.RelationPersistence.Descriptor,
    schema_digest: [32]u8,
    indexes_digest: [32]u8,

    pub fn validate(self: @This()) !void {
        try self.descriptor.validate();
        if (self.descriptor.kind != .temporary or self.owner_group_id == 0 or self.namespace.table_id == 0 or self.namespace.shard_id == 0 or self.namespace.range_id == 0 or
            std.mem.allEqual(u8, &self.schema_digest, 0) or std.mem.allEqual(u8, &self.indexes_digest, 0)) return error.InvalidSqlRelationPersistence;
    }
    pub fn requireTable(self: @This(), table: @import("../../table_manager.zig").TableRecord) !void {
        try self.validate();
        var digest: [32]u8 = undefined;
        if (table.table_id != self.namespace.table_id or table.sql_persistence == null or !table.sql_persistence.?.eql(self.descriptor)) return error.SqlRelationOwnerChanged;
        std.crypto.hash.Blake3.hash(table.schema_json, &digest, .{});
        if (!std.mem.eql(u8, &digest, &self.schema_digest)) return error.CatalogGenerationChanged;
        std.crypto.hash.Blake3.hash(table.indexes_json, &digest, .{});
        if (!std.mem.eql(u8, &digest, &self.indexes_digest)) return error.CatalogGenerationChanged;
    }
};
pub const MaintenanceLease = struct {
    request: MaintenanceRequest,
    metadata_group_id: u64,
    metadata_incarnation: [32]u8,
    binding: @import("../../../system_catalog/temporary_source_binding.zig").Binding,
    expires_at_ms: u64,
    native_pin: @import("antfly_local_sources").common_topology_records.RelationPersistence.PhysicalPin,
    boot_generation: u64,
    execution_instance: [16]u8,

    pub fn requireFor(self: @This(), request: MaintenanceRequest, now_ms: u64) !void {
        try request.validate();
        try self.binding.validate();
        try self.native_pin.validate();
        if (self.boot_generation == 0 or std.mem.allEqual(u8, &self.execution_instance, 0) or
            self.native_pin.table_id != request.namespace.table_id or self.native_pin.shard_id != request.namespace.shard_id or self.native_pin.range_id != request.namespace.range_id or self.native_pin.data_generation != request.descriptor.data_generation or
            !std.mem.eql(u8, &self.execution_instance, &request.descriptor.generation_instance)) return error.SqlTemporaryRelationNotOwned;
        if (!std.meta.eql(self.request, request) or self.metadata_group_id == 0 or self.binding.group != self.metadata_group_id or
            !std.mem.eql(u8, &std.fmt.bytesToHex(self.binding.backend.incarnation, .lower), &self.metadata_incarnation) or
            !self.binding.namespace.owner.eql(request.descriptor.owner.?) or self.expires_at_ms <= now_ms) return error.SqlTemporaryRelationNotOwned;
    }
};

/// A closed read request for the published current table definition. It is
/// delivery evidence only; it authorizes no native rows or generic controls.
pub const PublishedRestoreRequest = struct {
    creation_scope: @import("attestation.zig").CreationScope,
    scope_digest: [32]u8,
    table_id: u64,
    group_id: u64,
    pub fn validate(self: @This()) !void {
        try self.creation_scope.validate();
        if (self.table_id == 0 or self.group_id == 0 or std.mem.allEqual(u8, &self.scope_digest, 0)) return error.RestoreStagingScopeChanged;
    }
};
pub const PublishedRestoreProof = struct {
    request: PublishedRestoreRequest,
    revision: u64,
    pub fn requireFor(self: @This(), expected: PublishedRestoreRequest) !void {
        try expected.validate();
        if (self.revision == 0 or !std.meta.eql(self.request, expected)) return error.RestoreStagingScopeChanged;
    }
};

pub const ReportBasis = struct {
    reporter_incarnation: u64,
    status_generation: u64,
    cursor: ?@import("../../store_report_update.zig").Cursor,
    /// Temporary exclusion while an actual generation upload can activate.
    /// A change here ALONE never proves a prior unknown native call lost.
    pending_baseline: ?@import("../../store_report_update.zig").Cursor = null,
    header_digest: [32]u8,
    pub fn validate(self: @This()) !void {
        if (self.reporter_incarnation == 0 or std.mem.allEqual(u8, &self.header_digest, 0)) return error.InvalidStoreReporterFence;
        if (self.cursor) |cursor| if (cursor.reporter_incarnation != self.reporter_incarnation or cursor.sequence == 0 or std.mem.allEqual(u8, &cursor.digest, 0)) return error.InvalidStoreReporterFence;
        // Reporter replacement can leave an inherited upload awaiting bounded
        // cleanup. Preserve its ACTUAL cursor rather than fabricating this
        // header's incarnation; it is still an exclusion, never an ACK.
        if (self.pending_baseline) |cursor| if (cursor.reporter_incarnation == 0 or cursor.sequence == 0 or std.mem.allEqual(u8, &cursor.digest, 0)) return error.InvalidStoreReporterFence;
    }
    pub fn eql(self: @This(), other: @This()) bool {
        return std.meta.eql(self, other);
    }
    /// Only a durable publication/reporter change can settle a lost native
    /// reply. Upload prepare/displacement/GC may go None→Some→None without
    /// changing the accepted report, so that transient state is excluded.
    pub fn stableEql(self: @This(), other: @This()) bool {
        var left = self;
        var right = other;
        left.pending_baseline = null;
        right.pending_baseline = null;
        return std.meta.eql(left, right);
    }
};

/// One bounded entry from the pending initial FK index. A skipped entry
/// still advances the cursor so another owner's work cannot stall recovery.
pub const InitialFkDiscovery = struct {
    after: ?u64 = null,
    owned: ?struct {
        group_id: u64,
        initialized: @import("attestation.zig").SignedBinding,
    } = null,
};

pub const Observation = struct {
    initial_fk_discovery: ?InitialFkDiscovery = null,
    published_restore: ?PublishedRestoreProof = null,
    maintenance: ?MaintenanceLease = null,
    restore_terminal: ?@import("restore_terminal.zig").Proof = null,
    data_version_ready: ?bool = null,
    record: ?Record,
    registration_current: bool,
    after: ?u64 = null,
    initialized: ?@import("attestation.zig").SignedBinding = null,
    uninitialized: ?@import("antfly_local_sources").common_topology_records.RelationPersistence.UninitializedAdmission = null,
    report_digest: ?[32]u8 = null,
    attempt: ?@import("empty_target.zig").Attempt = null,
    empty_target: ?@import("empty_target.zig").Admission = null,
    sql_binding_pq_key_id: ?[32]u8 = null,
    fk_generation_pq_key_id: ?[32]u8 = null,
    native_restore_pq_key_id: ?[32]u8 = null,
    image_attempt: ?@import("target_images.zig").Attempt = null,
    unpublished_retirement: ?@import("unpublished_retirement.zig").Proof = null,
    unpublished_retirement_committed: bool = false,
    native_settlement_digest: ?[32]u8 = null,
    retired_group: ?@import("../../native_group_retirement.zig").Record = null,
    native_group_active: bool = false,
    native_retired_image: ?struct { metadata_incarnation: [32]u8, namespace: @import("antfly_local_sources").storage_db_doc_identity_namespace.Namespace, descriptor_fingerprint: [32]u8 } = null,
    lost_generation: ?@import("recovery.zig").RetiredGeneration = null,

    pub fn jsonStringify(self: Observation, writer: anytype) !void {
        if (self.native_settlement_digest != null) return writer.write(.{ .record = self.record, .registration_current = self.registration_current, .native_settlement_digest = self.native_settlement_digest });
        if (self.initial_fk_discovery != null) return writer.write(.{ .record = self.record, .registration_current = self.registration_current, .initial_fk_discovery = self.initial_fk_discovery });
        if (self.published_restore != null) return writer.write(.{ .record = self.record, .registration_current = self.registration_current, .initialized = self.initialized, .attempt = self.attempt, .published_restore = self.published_restore });
        if (self.maintenance != null) return writer.write(.{ .record = self.record, .registration_current = self.registration_current, .initialized = self.initialized, .maintenance = self.maintenance });
        if (self.restore_terminal != null) return writer.write(.{ .record = self.record, .registration_current = self.registration_current, .restore_terminal = self.restore_terminal });
        if (self.data_version_ready) |ready| return writer.write(.{ .record = self.record, .registration_current = self.registration_current, .data_version_ready = ready });
        if (self.retired_group != null or self.native_retired_image != null or self.native_group_active) return writer.write(.{ .record = self.record, .registration_current = self.registration_current, .after = self.after, .retired_group = self.retired_group, .native_group_active = self.native_group_active, .native_retired_image = self.native_retired_image });
        if (self.unpublished_retirement != null) return writer.write(.{ .record = self.record, .registration_current = self.registration_current, .after = self.after, .unpublished_retirement = self.unpublished_retirement, .unpublished_retirement_committed = self.unpublished_retirement_committed });
        if (self.fk_generation_pq_key_id) |id| return writer.write(.{ .record = self.record, .registration_current = self.registration_current, .sql_binding_pq_key_id = self.sql_binding_pq_key_id, .fk_generation_pq_key_id = id });
        if (self.sql_binding_pq_key_id) |id| return writer.write(.{ .record = self.record, .registration_current = self.registration_current, .sql_binding_pq_key_id = id });
        if (self.native_restore_pq_key_id) |key_id| return writer.write(.{ .record = self.record, .registration_current = self.registration_current, .after = self.after, .initialized = self.initialized, .attempt = self.attempt, .empty_target = self.empty_target, .image_attempt = self.image_attempt, .native_restore_pq_key_id = key_id });
        if (self.attempt != null or self.empty_target != null or self.image_attempt != null) return writer.write(.{ .record = self.record, .registration_current = self.registration_current, .after = self.after, .initialized = self.initialized, .attempt = self.attempt, .empty_target = self.empty_target, .image_attempt = self.image_attempt });
        if (self.uninitialized != null) return writer.write(.{ .record = self.record, .registration_current = self.registration_current, .after = self.after, .uninitialized = self.uninitialized });
        if (self.lost_generation != null) return writer.write(.{ .record = self.record, .registration_current = self.registration_current, .after = self.after, .lost_generation = self.lost_generation });
        if (self.report_digest != null) return writer.write(.{ .record = self.record, .registration_current = self.registration_current, .after = self.after, .report_digest = self.report_digest });
        if (self.initialized != null) return writer.write(.{ .record = self.record, .registration_current = self.registration_current, .after = self.after, .initialized = self.initialized });
        return writer.write(.{ .record = self.record, .registration_current = self.registration_current, .after = self.after });
    }

    pub fn requireReady(self: Observation) !Record {
        const value = self.record orelse return error.SqlRelationOwnerUnavailable;
        try value.validate();
        if (!self.registration_current) return error.SqlRelationOwnerChanged;
        if (value.phase != .ready) return error.SqlRelationRecoveryIncomplete;
        return value;
    }
};

/// Immutable source selected by the Boot recovery feed, never by SQL name.
pub const LostNativeSelection = struct {
    entry: @import("lifetimes.zig").Entry,
    boot: Record,
};
pub const LostTemporaryTarget = struct {
    retired: bool = false,
    namespace: ?@import("../../../system_catalog/temporary_namespace_index.zig").Target = null,
    held: ?struct { head: @import("../../retirement/scope/ledger.zig").Head, ordinal: u16 } = null,
};
pub const LostNativeWork = struct {
    settlement: ?@import("lost_native_settlement.zig").Request,
};

pub const AbandonedTemporaryPage = struct {
    next: ?u64 = null,
    target: ?struct {
        namespace: @import("../../../system_catalog/temporary_namespace_index.zig").Target,
        guard: @import("../../../system_catalog/temporary_source_binding.zig").AbandonmentGuard,
    } = null,
};

pub const Query = struct {
    initial_fk_after: ?u64 = null,
    initial_fk_replacement: ?[32]u8 = null,
    published_restore: ?PublishedRestoreRequest = null,
    maintenance: ?MaintenanceRequest = null,
    restore_terminal: ?@import("restore_terminal.zig").Query = null,
    required_data_version: ?u16 = null,
    retired_group: ?u64 = null,
    recovery_capture: ?@import("recovery_capture.zig").Request = null,
    node: ?u64 = null,
    preferred_node: ?u64 = null,
    after: ?u64 = null,
    limit: u16 = 128,
    binding_table: ?u64 = null,
    unpublished_retirement: ?struct { scope: @import("attestation.zig").CreationScope, table_id: u64 } = null,
    unpublished_group: ?u64 = null,
    lost_generation: ?@import("recovery.zig").Query = null,
    lost_temporary: ?LostNativeSelection = null,
    lost_native_work: ?LostNativeSelection = null,
    native_settlement: ?[32]u8 = null,
    temporary_abandonment: ?struct { after: ?u64 = null } = null,
    report_group: ?u64 = null,
    temporary_namespaces: ?@import("../../../system_catalog/temporary_namespace_index.zig").Selection = null,
    temporary_retirement: ?@import("../../retirement/scope/wire.zig").TemporaryProbe = null,
    creation_scope: ?@import("attestation.zig").CreationScope = null,

    const Selector = std.meta.FieldEnum(Query);

    fn allowed(comptime selection: []const Selector, comptime field: Selector) bool {
        for (selection) |candidate| if (field == candidate) return true;
        return false;
    }

    /// Each operation lists only the selectors it consumes. Future fields
    /// default to prohibited, even when mixed with a valid recovery query.
    pub fn requireOnly(self: *const Query, comptime selection: []const Selector) !void {
        inline for (@typeInfo(Query).@"struct".field_names) |name| {
            const field = @field(Selector, name);
            if (comptime field != .limit and !allowed(selection, field)) {
                if (@field(self, name) != null) return error.InvalidSqlRelationPersistence;
            }
        }
    }

    pub fn jsonStringify(self: Query, writer: anytype) !void {
        try writer.beginObject();
        // The original page selectors always appear, including nulls.
        // Later optional selectors appear only when the caller uses them.
        inline for (@typeInfo(Query).@"struct".field_names) |name| {
            const field = @field(Selector, name);
            const present = if (comptime allowed(&.{ .node, .preferred_node, .after, .limit }, field)) true else @field(self, name) != null;
            if (present) {
                try writer.objectField(name);
                try writer.write(@field(self, name));
            }
        }
        try writer.endObject();
    }
};

test "SQL relation boot proof preserves original selectors and isolates loss queries" {
    const a = std.testing.allocator;
    var query: Query = .{};
    const original = try std.json.Stringify.valueAlloc(a, query, .{});
    defer a.free(original);
    try std.testing.expectEqualStrings(
        \\{"node":null,"preferred_node":null,"after":null,"limit":128}
    , original);
    query.node = 1;
    query.native_settlement = @splat(1);
    try query.requireOnly(&.{ .node, .native_settlement });
    query.after = 0;
    try std.testing.expectError(error.InvalidSqlRelationPersistence, query.requireOnly(&.{ .node, .native_settlement }));
    query.after = null;
    try std.testing.expectError(error.InvalidSqlRelationPersistence, query.requireOnly(&.{.node}));
}

pub const Claim = struct {
    node_id: u64,
    instance: [16]u8,
    expected_generation: u64,
    expected_instance: ?[16]u8,
    pub fn digest(self: Claim) ![32]u8 {
        if (std.mem.allEqual(u8, &self.instance, 0) or
            ((self.expected_generation == 0) != (self.expected_instance == null))) return error.InvalidSqlRelationPersistence;
        var hash = std.crypto.hash.Blake3.init(.{});
        hash.update("antfly/sql-relation-boot-claim/v1\x00");
        hash.update(&self.instance);
        if (self.expected_instance) |value| hash.update(&value);
        var number: [8]u8 = undefined;
        inline for (.{ self.node_id, self.expected_generation }) |value| {
            std.mem.writeInt(u64, &number, value, .little);
            hash.update(&number);
        }
        var result: [32]u8 = undefined;
        hash.final(&result);
        return result;
    }
};

pub fn prefix(buffer: []u8, group: u64) ![]const u8 {
    if (group == 0) return error.InvalidSqlRelationPersistence;
    return std.fmt.bufPrint(buffer, "\x00\x00__metadata__:system_catalog:{d}:sql_relation_boots:", .{group});
}
pub fn key(buffer: []u8, group: u64, node: u64) ![]const u8 {
    var base: [128]u8 = undefined;
    return std.fmt.bufPrint(buffer, "{s}{x:0>16}", .{ try prefix(&base, group), node });
}
pub fn readyPrefix(buffer: []u8, group: u64) ![]const u8 {
    var base: [128]u8 = undefined;
    return std.fmt.bufPrint(buffer, "{s}ready:", .{try prefix(&base, group)});
}
pub fn readyKey(buffer: []u8, group: u64, node: u64) ![]const u8 {
    var base: [128]u8 = undefined;
    return std.fmt.bufPrint(buffer, "{s}{x:0>16}", .{ try readyPrefix(&base, group), node });
}
pub fn read(a: A, reader: anytype, group: u64, node: u64) !?Record {
    var buffer: [192]u8 = undefined;
    const raw = reader.get(try key(&buffer, group, node)) catch |err| return if (err == error.NotFound) null else err;
    if (raw.len > 2048) return error.InvalidSqlRelationPersistence;
    var parsed = try record_reader.parseFromSlice(Record, a, raw, .{});
    defer parsed.deinit();
    try parsed.value.validate();
    if (parsed.value.node_id != node) return error.InvalidSqlRelationPersistence;
    return parsed.value;
}
fn write(txn: anytype, group: u64, value: Record) !void {
    try value.validate();
    var encoded: [2048]u8 = undefined;
    var writer = std.Io.Writer.fixed(&encoded);
    try std.json.Stringify.value(value, .{}, &writer);
    var buffer: [192]u8 = undefined;
    try txn.put(try key(&buffer, group, value.node_id), writer.buffered());
    if (value.phase == .ready) {
        try txn.put(try readyKey(&buffer, group, value.node_id), &try value.fingerprint());
    } else txn.delete(try readyKey(&buffer, group, value.node_id)) catch |err| if (err != error.NotFound) return err;
}

/// Hidden generation IDs are hashes and can sort before an already verified
/// prefix. Rewind in the SAME table/job admission transaction so a new target
/// cannot be permanently skipped. The process generation itself never changes.
pub fn rewindForInsertion(txn: anytype, group: u64, node: u64, table: u64) !void {
    if (node == 0 or table == 0) return error.InvalidSqlRelationPersistence;
    var storage: [16 * 1024]u8 = undefined;
    var fixed = std.heap.FixedBufferAllocator.init(&storage);
    var before = (try read(fixed.allocator(), txn, group, node)) orelse return;
    if (before.phase != .recovering or before.recovery_after == null or table > before.recovery_after.?) return;
    before.recovery_after = null;
    try write(txn, group, before);
}

pub const ReadyPage = struct { records: []const Record, after: ?u64 };
pub fn listReady(a: A, reader: anytype, group: u64, after: ?u64, limit: u16) !ReadyPage {
    if (limit == 0 or limit > 128) return error.InvalidSqlRelationPersistence;
    var buffer: [192]u8 = undefined;
    const selected = try readyPrefix(&buffer, group);
    var seek_buffer: [192]u8 = undefined;
    const seek = if (after) |node| try readyKey(&seek_buffer, group, node) else selected;
    var cursor = try reader.openCursor();
    defer cursor.close();
    var records: std.ArrayList(Record) = .empty;
    errdefer records.deinit(a);
    var row = try cursor.seekAtOrAfter(seek);
    while (row) |item| : (row = try cursor.next()) {
        if (!std.mem.startsWith(u8, item.key, selected)) break;
        if (item.key.len != selected.len + 16 or item.value.len != 32) return error.InvalidSqlRelationPersistence;
        const node = std.fmt.parseInt(u64, item.key[selected.len..], 16) catch return error.InvalidSqlRelationPersistence;
        if (after != null and node <= after.?) continue;
        if (records.items.len == limit) {
            const next = records.items[records.items.len - 1].node_id;
            return .{ .records = try records.toOwnedSlice(a), .after = next };
        }
        const expected = item.value[0..32].*;
        const record = (try read(a, reader, group, node)) orelse return error.InvalidSqlRelationPersistence;
        if (record.phase != .ready or !std.mem.eql(u8, &expected, &try record.fingerprint())) return error.InvalidSqlRelationPersistence;
        try records.append(a, record);
    }
    return .{ .records = try records.toOwnedSlice(a), .after = null };
}

/// Registration is independently rejoined to current metadata enrollment and
/// reporter, then bound to an actual compiled-context signed instance proof.
pub fn claim(a: A, txn: anytype, group: u64, request: Claim, registration: Registration) !Record {
    try registration.identity.validate();
    if (registration.identity.node_id != request.node_id or registration.reporter_incarnation == 0 or
        !std.mem.eql(u8, &request.instance, &registration.instance)) return error.SqlRelationOwnerChanged;
    var hash = std.crypto.hash.Blake3.init(.{});
    hash.update("antfly/sql-relation-boot/registered-claim/v1\x00");
    hash.update(&try request.digest());
    hash.update(&try registration.identity.digest());
    var number: [8]u8 = undefined;
    std.mem.writeInt(u64, &number, registration.reporter_incarnation, .little);
    hash.update(&number);
    var digest: [32]u8 = undefined;
    hash.final(&digest);
    const previous = try read(a, txn, group, request.node_id);
    if (previous) |old| {
        if (std.mem.eql(u8, &old.instance, &request.instance)) {
            if (!std.mem.eql(u8, &old.claim_digest, &digest)) return error.SqlRelationOwnerChanged;
            return old;
        }
        if (old.generation != request.expected_generation or request.expected_instance == null or
            !std.mem.eql(u8, &old.instance, &request.expected_instance.?)) return error.SqlRelationOwnerChanged;
    } else if (request.expected_generation != 0 or request.expected_instance != null)
        return error.SqlRelationOwnerChanged;
    const unclean = if (previous) |old| old.phase != .clean or
        old.identity.root_incarnation != registration.identity.root_incarnation or
        !std.mem.eql(u8, &old.identity.public_key, &registration.identity.public_key) else false;
    const value: Record = .{
        .node_id = request.node_id,
        .identity = registration.identity,
        .reporter_incarnation = registration.reporter_incarnation,
        .instance = request.instance,
        .generation = std.math.add(u64, request.expected_generation, 1) catch return error.CatalogGenerationExhausted,
        .claim_digest = digest,
        .unclean_restart = unclean,
        // Even clean restarts must retire prior-process TEMP owners before
        // serving. The worker advances a bounded lifetime owner directory.
        .phase = .recovering,
    };
    try write(txn, group, value);
    return value;
}

pub fn requireCurrent(a: A, reader: anytype, group: u64, node: u64, instance: [16]u8, allow_recovery: bool) !Record {
    const value = (try read(a, reader, group, node)) orelse return error.SqlRelationOwnerChanged;
    if (!std.mem.eql(u8, &value.instance, &instance) or
        (value.phase != .ready and !(allow_recovery and value.phase == .recovering))) return error.SqlRelationOwnerChanged;
    return value;
}

/// The caller supplies a transaction-local verifier over actual native root
/// receipts. Advancing the cursor without verifying the whole emitted page
/// would permanently skip crash-left owners and is therefore never allowed.
pub fn advanceRecovery(a: A, txn: anytype, group: u64, expected: Record, after: ?u64, verifier: anytype) !Record {
    const current = (try read(a, txn, group, expected.node_id)) orelse return error.SqlRelationOwnerChanged;
    var next = expected;
    next.recovery_after = after;
    if (after == null) next.phase = .ready;
    // A lost reply may be retried after readiness publication. Exact durable
    // postimage recognition must precede the ordinary recovering-only CAS.
    if (std.meta.eql(current, next)) return current;
    if (!std.meta.eql(current, expected) or current.phase != .recovering or
        (after != null and current.recovery_after != null and after.? <= current.recovery_after.?)) return error.SqlRelationOwnerChanged;
    try verifier.requireRecoveryCut(txn, expected, after);
    try write(txn, group, next);
    return next;
}

pub fn beginDrain(a: A, txn: anytype, group: u64, node: u64, instance: [16]u8) !Record {
    var value = (try read(a, txn, group, node)) orelse return error.SqlRelationOwnerChanged;
    if (!std.mem.eql(u8, &value.instance, &instance) or (value.phase != .ready and value.phase != .draining)) return error.SqlRelationOwnerChanged;
    value.phase = .draining;
    try write(txn, group, value);
    return value;
}

/// A clean shutdown is a native flush/closed-owner proof plus a closed
/// admission record, never a side effect of DB.close's infallible destructor.
pub fn finishDrain(a: A, txn: anytype, group: u64, expected: Record, verifier: anytype) !Record {
    const current = (try read(a, txn, group, expected.node_id)) orelse return error.SqlRelationOwnerChanged;
    var next = expected;
    next.phase = .clean;
    if (std.meta.eql(current, next)) return current;
    if (!std.meta.eql(current, expected) or current.phase != .draining) return error.SqlRelationOwnerChanged;
    try verifier.requireCleanShutdown(txn, expected);
    try write(txn, group, next);
    return next;
}

test "SQL relation boot requires complete recovery and fallible clean shutdown proof" {
    const Store = struct {
        bytes: [2048]u8 = undefined,
        len: usize = 0,
        ready: [32]u8 = undefined,
        has_ready: bool = false,
        fn get(self: *@This(), key_bytes: []const u8) ![]const u8 {
            if (std.mem.indexOf(u8, key_bytes, ":ready:") != null) return if (self.has_ready) &self.ready else error.NotFound;
            if (self.len == 0) return error.NotFound;
            return self.bytes[0..self.len];
        }
        fn put(self: *@This(), key_bytes: []const u8, value: []const u8) !void {
            if (std.mem.indexOf(u8, key_bytes, ":ready:") != null) {
                if (value.len != 32) return error.ValueTooLarge;
                self.ready = value[0..32].*;
                self.has_ready = true;
                return;
            }
            if (value.len > self.bytes.len) return error.ValueTooLarge;
            @memcpy(self.bytes[0..value.len], value);
            self.len = value.len;
        }
        fn delete(self: *@This(), key_bytes: []const u8) !void {
            if (std.mem.indexOf(u8, key_bytes, ":ready:") != null) self.has_ready = false else self.len = 0;
        }
    };
    const Proof = struct {
        ready: bool,
        fn requireRecoveryCut(self: @This(), _: *Store, _: Record, _: ?u64) !void {
            if (!self.ready) return error.NativeRecoveryIncomplete;
        }
        fn requireCleanShutdown(self: @This(), _: *Store, _: Record) !void {
            if (!self.ready) return error.NativeFlushIncomplete;
        }
    };
    const a = std.testing.allocator;
    var store: Store = .{};
    const pair = try std.crypto.sign.Ed25519.KeyPair.generateDeterministic(@splat(7));
    var registration: Registration = .{
        .identity = .{ .metadata_incarnation = "0123456789abcdef0123456789abcdef".*, .node_id = 9, .store_id = 11, .root_incarnation = 19, .public_key = pair.public_key.toBytes() },
        .reporter_incarnation = 1,
        .instance = @splat(1),
    };
    const first: Claim = .{ .node_id = 9, .instance = @splat(1), .expected_generation = 0, .expected_instance = null };
    const initial = try claim(a, &store, 1, first, registration);
    try initial.requireRegistration(registration);
    var stale_registration = registration;
    stale_registration.reporter_incarnation += 1;
    try std.testing.expectError(error.SqlRelationOwnerChanged, initial.requireRegistration(stale_registration));
    try std.testing.expectEqual(Phase.recovering, initial.phase);
    try std.testing.expect(!initial.unclean_restart);
    try std.testing.expectEqualDeep(initial, try claim(a, &store, 1, first, registration));
    var partial = initial;
    partial.recovery_after = 100;
    try write(&store, 1, partial);
    try rewindForInsertion(&store, 1, first.node_id, 101);
    try std.testing.expectEqualDeep(partial, (try read(a, &store, 1, first.node_id)).?);
    try rewindForInsertion(&store, 1, first.node_id, 100);
    try std.testing.expectEqualDeep(initial, (try read(a, &store, 1, first.node_id)).?);
    try std.testing.expectError(error.SqlRelationOwnerChanged, advanceRecovery(a, &store, 1, partial, 200, Proof{ .ready = true }));
    try std.testing.expectError(error.SqlRelationOwnerChanged, requireCurrent(a, &store, 1, 9, first.instance, false));
    try std.testing.expectError(error.NativeRecoveryIncomplete, advanceRecovery(a, &store, 1, initial, null, Proof{ .ready = false }));
    try std.testing.expectEqualDeep(initial, (try read(a, &store, 1, 9)).?);
    const ready = try advanceRecovery(a, &store, 1, initial, null, Proof{ .ready = true });
    try std.testing.expectEqual(Phase.ready, ready.phase);
    try std.testing.expectEqualDeep(ready, try advanceRecovery(a, &store, 1, initial, null, Proof{ .ready = false }));
    const draining = try beginDrain(a, &store, 1, 9, first.instance);
    try std.testing.expectError(error.NativeFlushIncomplete, finishDrain(a, &store, 1, draining, Proof{ .ready = false }));
    try std.testing.expectEqualDeep(draining, (try read(a, &store, 1, 9)).?);
    const clean = try finishDrain(a, &store, 1, draining, Proof{ .ready = true });
    try std.testing.expectEqual(Phase.clean, clean.phase);
    try std.testing.expectEqualDeep(clean, try finishDrain(a, &store, 1, draining, Proof{ .ready = false }));
    const second: Claim = .{ .node_id = 9, .instance = @splat(2), .expected_generation = 1, .expected_instance = first.instance };
    registration.instance = second.instance;
    registration.reporter_incarnation += 1;
    const restart = try claim(a, &store, 1, second, registration);
    try std.testing.expect(!restart.unclean_restart);
    try std.testing.expectEqual(@as(u64, 2), restart.generation);
    try std.testing.expectError(error.SqlRelationOwnerChanged, requireCurrent(a, &store, 1, 9, first.instance, true));
    // Fork the second boot at exactly the durable drain boundary. With the
    // same enrollment and next reporter, only a committed clean proof lets
    // the successor adopt the UNLOGGED image instead of resetting it.
    var interrupted = store;
    _ = try advanceRecovery(a, &interrupted, 1, restart, null, Proof{ .ready = true });
    const pending = try beginDrain(a, &interrupted, 1, 9, second.instance);
    var completed = interrupted;
    _ = try finishDrain(a, &completed, 1, pending, Proof{ .ready = true });

    const third: Claim = .{ .node_id = 9, .instance = @splat(3), .expected_generation = 2, .expected_instance = second.instance };
    registration.instance = third.instance;
    registration.reporter_incarnation += 1;
    const crashed = try claim(a, &store, 1, third, registration);
    try std.testing.expect(crashed.unclean_restart);
    try std.testing.expectEqual(@as(u64, 3), crashed.generation);
    const adopted = try claim(a, &completed, 1, third, registration);
    try std.testing.expect(!adopted.unclean_restart);
    const reset = try claim(a, &interrupted, 1, third, registration);
    try std.testing.expect(reset.unclean_restart);
    try std.testing.expectError(error.SqlRelationOwnerChanged, finishDrain(a, &interrupted, 1, pending, Proof{ .ready = true }));
    try std.testing.expectEqualDeep(reset, (try read(a, &interrupted, 1, 9)).?);
}
