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

//! Private authority for a single unlogged initial FK child. The creation
//! scope binds the sealed plan, while the lifecycle rows prove it still owns
//! the names and range at the metadata cut used by the caller.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const fk = @import("../../fk_generation_publication.zig");
const tables = @import("../../table_manager.zig");
const records = @import("antfly_local_sources").common_topology_records;
const attestation = @import("attestation.zig");
const Scope = attestation.CreationScope;

pub const Use = enum { initialize, recover, attest, publish, cancel };

/// Preserve the binding wire format without giving a restore plan of the
/// same ID authority over an initial FK image.
pub fn scopeFor(id: [16]u8, digest: [32]u8) Scope {
    var hash = std.crypto.hash.Blake3.init(.{});
    hash.update("antfly/sql-relation-initial-fk-child/v1\x00");
    hash.update(&id);
    hash.update(&digest);
    var result: [32]u8 = undefined;
    hash.final(&result);
    return .{ .plan_id = id, .plan_digest = result };
}

pub const Reservation = struct {
    table: records.TableRecord,
    range: records.RangeRecord,
    scope: Scope,
    phase: fk.InitialPhase,
    revision: u64,
    plan_digest: [32]u8,
    // The private bootstrap has no schema. Provisioning installs the target
    // atomically after initialization, before metadata observes its receipt.
    schema_digest: [32]u8,
    schema_version: u32,
    target_schema_digest: [32]u8,
    target_schema_version: u32,
    initialized: ?attestation.SignedBinding,

    /// The caller separately checks the current boot and enrollment for a
    /// new signature, or verifies retained PQ evidence on a stored binding.
    pub fn requireBinding(self: Reservation, group: u64, signed: attestation.SignedBinding) !void {
        try signed.verify();
        if (signed.metadata_group_id != group or !std.meta.eql(self.scope, signed.creation_scope orelse return error.SqlRelationOwnerChanged))
            return error.SqlRelationOwnerChanged;
        try self.requireImage(signed.binding, signed.kind == .adopted);
    }

    fn requireImage(self: Reservation, image: records.RelationPersistence.NativeBinding, adopted: bool) !void {
        try image.validate();
        const descriptor = self.table.sql_persistence orelse return error.InvalidSqlRelationPersistence;
        const bootstrap = image.schema_version == self.schema_version and std.mem.eql(u8, &image.schema_digest, &self.schema_digest);
        const installed = adopted and image.schema_version == self.target_schema_version and std.mem.eql(u8, &image.schema_digest, &self.target_schema_digest);
        if (!descriptor.eql(image.descriptor) or image.table_id != self.table.table_id or
            (!bootstrap and !installed) or image.has_user_data or image.has_transaction_state)
            return error.SqlRelationOwnerChanged;
        if (tables.rangeDocIdentityShardId(self.range) != image.shard_id or tables.rangeDocIdentityRangeId(self.range) != image.range_id)
            return error.IdentityNamespaceMismatch;
    }
};

fn required(reader: anytype, key: []const u8) ![]const u8 {
    return reader.get(key) catch |err| return if (err == error.NotFound) error.SqlRelationOwnerChanged else err;
}

fn requirePhase(job: fk.InitialPublication, use: Use) !void {
    const allowed = switch (use) {
        .initialize => job.phase == .provisioning_child and job.child_provisioned.len == 0,
        .recover => switch (job.phase) {
            .provisioning_child, .staging_parents, .activating_parents, .acknowledging_parents, .published_hidden, .publishing_child, .canceling => true,
            else => false,
        },
        // InitialPublication.apply checks the exact action and receipt.
        .attest => job.phase == .provisioning_child or job.phase == .published_hidden or job.phase == .canceling,
        .publish => job.phase == .publishing_child and job.child_released.len == 1,
        .cancel => job.phase == .canceling,
    };
    if (!allowed or job.plan.support_pending) return error.SqlRelationOwnerChanged;
}

/// The caller supplies an arena and a single transaction for all lookups.
/// No schema, route or owner is selected from caller-provided binding bytes.
pub fn load(a: std.mem.Allocator, reader: anytype, group: u64, table: u64, scope: Scope, use: Use) !Reservation {
    try scope.validate();
    if (group == 0 or table == 0) return error.InvalidSqlRelationPersistence;
    var key: [512]u8 = undefined;
    const raw = try required(reader, try fk.initialKey(&key, group, table));
    if (raw.len > fk.max_bytes) return error.InvalidGenerationPublication;
    const job = try record_reader.parseFromSliceLeaky(fk.InitialPublication, a, raw, .{ .allocate = .alloc_always });
    return validateJob(a, reader, group, table, scope, use, job);
}

/// Reuse a decoded, owned publication from the same snapshot.
pub fn validateJob(a: std.mem.Allocator, reader: anytype, group: u64, table: u64, scope: Scope, use: Use, job: fk.InitialPublication) !Reservation {
    try scope.validate();
    if (group == 0 or table == 0) return error.InvalidSqlRelationPersistence;
    var key: [512]u8 = undefined;
    const plan = job.plan;
    if (plan.retirement_scope != .hosted_store or plan.child.table_id != table or plan.child_ranges.len != 1 or
        !std.meta.eql(scope, scopeFor(plan.id, job.plan_digest))) return error.SqlRelationOwnerChanged;
    try requirePhase(job, use);
    const descriptor = plan.child.sql_persistence orelse return error.InvalidSqlRelationPersistence;
    try descriptor.validate();
    if (descriptor.kind != .unlogged) return error.InvalidSqlRelationPersistence;
    const range = plan.child_ranges[0];
    const expected: fk.InitialGroupReservation = .{
        .plan_id = plan.id,
        .child_table_id = table,
        .range_id = range.range_id,
        .plan_digest = job.plan_digest,
        .retirement_scope = plan.retirement_scope,
    };
    const actual = try fk.InitialGroupReservation.decode(try required(reader, try fk.initialGroupKey(&key, group, range.group_id)));
    if (!std.meta.eql(expected, actual) or
        !std.mem.eql(u8, &plan.id, try required(reader, try fk.initialWorkKey(&key, group, table))) or
        !std.mem.eql(u8, &plan.id, try required(reader, try fk.initialNameKey(&key, group, plan.namespace_id, plan.logical_name))) or
        !std.mem.eql(u8, &plan.id, try required(reader, try fk.initialPhysicalNameKey(&key, group, plan.child.name))))
        return error.SqlRelationOwnerChanged;
    try job.validateState(a);
    if (!std.mem.eql(u8, &job.plan_digest, &try plan.digest(a)) or
        !std.meta.eql(job.candidate, try plan.candidateIdentity(a))) return error.InvalidGenerationPublication;
    return .{
        .table = plan.child,
        .range = range,
        .scope = scope,
        .phase = job.phase,
        .revision = job.revision,
        .plan_digest = job.plan_digest,
        .schema_digest = @import("antfly_local_sources").storage_db_restore_staging_contract.digest(""),
        .schema_version = 0,
        .target_schema_digest = try @import("../../restore_staging.zig").runtimeSchemaDigestForTable(a, plan.child.schema_json),
        .target_schema_version = job.candidate.schema_version,
        .initialized = job.native_initialized,
    };
}

test "SQL relation lifetime initial child requires exact hidden reservation through release" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const name = "table:7";
    const table = std.hash.Wyhash.hash(0x54424c45, name);
    const schema =
        \\{"version":1,"storage_mode":"relational","default_type":"row","unique_constraints":[{"name":"pk","columns":["id"]}],"foreign_keys":[{"name":"fk","child_columns":["parent"],"parent_table":"table:7","parent_columns":["id"]}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"},"parent":{"type":"integer"}},"additionalProperties":false}}}}
    ;
    var parsed = try @import("antfly_local_sources").schema_mod.parseValidatedTableSchema(a, schema);
    defer parsed.deinit(a);
    var compiled = try fk.compileCatalogWithCoverage(a, parsed, table, null, .checks_v1);
    defer compiled.deinit();
    const descriptor: records.RelationPersistence.Descriptor = .{ .kind = .unlogged, .owner_node_id = 9, .owner_store_id = 11, .generation_instance = @splat(3), .data_generation = 1 };
    const plan: fk.InitialCreatePlan = .{
        .id = @splat(2),
        .retirement_scope = .hosted_store,
        .catalog_coverage = .checks_v1,
        .catalog_id = 7,
        .expected_catalog_revision = 4,
        .namespace_id = 2,
        .logical_name = "children",
        .child = .{ .name = name, .table_id = table, .schema_json = schema, .sql_persistence = descriptor },
        .child_ranges = &.{.{ .group_id = 12, .range_id = 16, .table_id = table, .start_key = "", .doc_identity_shard_id = 13, .doc_identity_range_id = 14 }},
        .parents = &.{},
        .self_transitions = &.{.{
            .child_table_id = table,
            .child_table_name = name,
            .constraint_name = "fk",
            .expected_generation = null,
            .next_generation = compiled.catalog.find(.foreign_key, "fk").?.generation,
        }},
    };
    var job: fk.InitialPublication = .{
        .plan = plan,
        .plan_digest = try plan.digest(a),
        .candidate = try plan.candidateIdentity(a),
        .revision = 1,
        .phase = .provisioning_child,
    };
    const scope = scopeFor(plan.id, job.plan_digest);
    const Reader = struct {
        entries: std.StringHashMapUnmanaged([]const u8) = .empty,
        alloc: std.mem.Allocator,
        pub fn put(self: *@This(), key: []const u8, value: []const u8) !void {
            const alloc = self.alloc;
            try self.entries.put(alloc, try alloc.dupe(u8, key), try alloc.dupe(u8, value));
        }
        pub fn delete(self: *@This(), key: []const u8) !void {
            if (!self.entries.remove(key)) return error.NotFound;
        }
        pub fn get(self: *@This(), key: []const u8) ![]const u8 {
            return self.entries.get(key) orelse error.NotFound;
        }
    };
    var reader: Reader = .{ .alloc = a };
    var key: [512]u8 = undefined;
    try reader.put(try fk.initialKey(&key, 1, table), try std.json.Stringify.valueAlloc(a, job, .{}));
    try reader.put(try fk.initialNameKey(&key, 1, 2, "children"), &plan.id);
    try reader.put(try fk.initialPhysicalNameKey(&key, 1, name), &plan.id);
    try reader.put(try fk.initialWorkKey(&key, 1, table), &plan.id);
    var proof: fk.InitialGroupReservation = .{ .plan_id = plan.id, .child_table_id = table, .range_id = 16, .plan_digest = job.plan_digest, .retirement_scope = .hosted_store };
    try reader.put(try fk.initialGroupKey(&key, 1, 12), &proof.encode());
    const reserved = try load(a, &reader, 1, table, scope, .initialize);
    try std.testing.expectError(error.SqlRelationOwnerChanged, load(a, &reader, 1, table, .{ .plan_id = plan.id, .plan_digest = job.plan_digest }, .initialize));
    try std.testing.expectError(error.SqlRelationOwnerChanged, load(a, &reader, 1, table, scope, .publish));
    var image: records.RelationPersistence.NativeBinding = .{
        .descriptor = descriptor,
        .native_instance = @splat(2),
        .table_id = table,
        .shard_id = 13,
        .range_id = 14,
        .physical_root_incarnation = 5,
        .schema_version = 0,
        .schema_digest = reserved.schema_digest,
        .catalog_generation = 1,
        .catalog_fingerprint = @splat(3),
    };
    try reserved.requireImage(image, false);
    const directory = @import("hidden_lifetimes.zig");
    const seed: [32]u8 = @splat(7);
    const pair = try std.crypto.sign.Ed25519.KeyPair.generateDeterministic(seed);
    const root: @import("antfly_local_sources").storage_db_root_signing_identity.State = .{ .root_incarnation = 11, .seed = seed, .public_key = pair.public_key.toBytes() };
    job.native_initialized = try attestation.SignedBinding.sign(.{
        .kind = .initialized,
        .metadata_group_id = 1,
        .boot_generation = 1,
        .reporter_incarnation = 3,
        .identity = .{ .metadata_incarnation = @splat('a'), .node_id = 9, .store_id = 11, .root_incarnation = root.root_incarnation, .public_key = root.public_key },
        .binding = image,
        .creation_scope = scope,
    }, root);
    const enrollment = @import("../../store_root_enrollment.zig");
    const fixture = @import("../../consensus_proof_fixture.zig");
    var pq = try fixture.signer(root);
    defer std.crypto.secureZero(u8, &pq.seed);
    const public = try pq.verifier();
    const signature = try job.native_initialized.?.signHybrid(root, &pq);
    try reserved.requireBinding(1, job.native_initialized.?);
    var enrolled = job.native_initialized.?.identity;
    enrolled.pq_key_id = pq.key_id;
    try reader.put(try enrollment.key(&key, 1, enrolled.store_id, enrolled.root_incarnation), try std.json.Stringify.valueAlloc(a, enrolled, .{}));
    try reader.put(try enrollment.pqKey(&key, 1, enrolled.store_id, enrolled.root_incarnation), &public);
    try reader.put(try attestation.floorKey(&key, 1, enrolled.store_id), &.{2});
    {
        const cold: records.RelationPersistence.UnpublishedImageInspection = .{
            .root_present = true,
            .primary_present = true,
            .catalog_present = true,
            .descriptor = descriptor,
            .physical_root_incarnation = image.physical_root_incarnation,
            .namespace = .{ .table_id = table, .shard_id = image.shard_id, .range_id = image.range_id },
            .has_user_data = false,
            .has_transaction_state = false,
            .pristine_catalog_fingerprint = image.catalog_fingerprint,
        };
        try job.requireUnstampedChild(cold);
        const missing = error.InitialChildRetirementProofUnavailable;
        var changed = cold;
        changed.pristine_catalog_fingerprint = @splat(9);
        try std.testing.expectError(error.InitialChildPublicationChanged, job.requireUnstampedChild(changed));
        changed.pristine_catalog_fingerprint = null;
        try std.testing.expectError(missing, job.requireUnstampedChild(changed));
        changed = cold;
        changed.bootstrap_scope = @splat(4);
        try std.testing.expectError(missing, job.requireUnstampedChild(changed));
        for ([_]?bool{ null, true }) |fact| {
            changed = cold;
            changed.has_user_data = fact;
            try std.testing.expectError(missing, job.requireUnstampedChild(changed));
            changed = cold;
            changed.has_transaction_state = fact;
            try std.testing.expectError(missing, job.requireUnstampedChild(changed));
        }
        var replay = job;
        replay.phase = .canceled;
        replay.native_initialized = null;
        try std.testing.expectError(missing, replay.requireUnstampedChild(cold));
        replay.lost_native_boot = .{ .phase = .provisioning_child, .generation = 2, .physical_root_incarnation = image.physical_root_incarnation, .claim_digest = @splat(8), .child_digest = try job.native_initialized.?.digest() };
        try replay.requireUnstampedChild(cold);
        replay.lost_native_boot.?.phase = .staging_parents;
        try std.testing.expectError(missing, replay.requireUnstampedChild(cold));
        replay.lost_native_boot.?.phase = .provisioning_child;
        replay.child_provisioned = &.{.{ .group_id = 12, .digest = @splat(1) }};
        try std.testing.expectError(missing, replay.requireUnstampedChild(cold));
    }
    try std.testing.expectEqual(@as(usize, 0), try directory.initialIndexRecords(a, &reader, 1, table));
    try reader.put(try fk.initialKey(&key, 1, table), try std.json.Stringify.valueAlloc(a, job, .{}));
    try std.testing.expectError(error.InvalidSqlRelationPersistence, directory.initialIndexRecords(a, &reader, 1, table));
    try directory.stageInitial(&reader, 1, job);
    // Directory addresses alone cannot establish who initialized the image.
    try std.testing.expectError(error.InvalidSqlRelationPersistence, directory.initialIndexRecords(a, &reader, 1, table));
    try reader.put(try job.native_initialized.?.proofKey(&key), &signature);
    try std.testing.expectEqual(@as(usize, 2), try directory.initialIndexRecords(a, &reader, 1, table));
    var installed = image;
    installed.schema_version = 1;
    installed.schema_digest = reserved.target_schema_digest;
    try std.testing.expectError(error.SqlRelationOwnerChanged, reserved.requireImage(installed, false));
    try reserved.requireImage(installed, true);
    installed.schema_digest[0] ^= 1;
    try std.testing.expectError(error.SqlRelationOwnerChanged, reserved.requireImage(installed, true));
    image.range_id = 16;
    try std.testing.expectError(error.IdentityNamespaceMismatch, reserved.requireImage(image, false));
    image.range_id = 14;
    image.descriptor.owner_store_id += 1;
    try std.testing.expectError(error.SqlRelationOwnerChanged, reserved.requireImage(image, false));
    job.phase = .publishing_child;
    job.child_provisioned = &.{.{ .group_id = 12, .digest = @splat(1) }};
    try std.testing.expectError(error.SqlRelationOwnerChanged, requirePhase(job, .publish));
    job.child_released = &.{.{ .group_id = 12, .digest = @splat(3) }};
    try reader.put(try fk.initialKey(&key, 1, table), try std.json.Stringify.valueAlloc(a, job, .{}));
    _ = try load(a, &reader, 1, table, scope, .publish);
    try std.testing.expectError(error.SqlRelationOwnerChanged, load(a, &reader, 1, table, scope, .initialize));
    try std.testing.expectEqual(@as(usize, 2), try directory.initialIndexRecords(a, &reader, 1, table));
    try directory.removeInitial(&reader, 1, job);
    try std.testing.expectError(error.InvalidSqlRelationPersistence, directory.initialIndexRecords(a, &reader, 1, table));
    proof.canceled = true;
    try reader.put(try fk.initialGroupKey(&key, 1, 12), &proof.encode());
    try std.testing.expectError(error.SqlRelationOwnerChanged, load(a, &reader, 1, table, scope, .recover));
    job.phase = .published;
    try std.testing.expectError(error.SqlRelationOwnerChanged, requirePhase(job, .recover));
}
