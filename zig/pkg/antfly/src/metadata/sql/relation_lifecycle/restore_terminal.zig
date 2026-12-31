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

//! A published restore can outlive its final physical delivery when a later
//! native generation is irreversibly lost. This is metadata delivery evidence,
//! never a fabricated native Progress.published marker or row/transaction ACK.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const local = @import("antfly_local_sources");
const stages = @import("../../restore_staging.zig");
const images = @import("target_images.zig");
const attest = @import("attestation.zig");
const loss = @import("recovery.zig");
const A = std.mem.Allocator;
pub const Query = struct {
    creation_scope: attest.CreationScope,
    table_id: u64,
    group_id: u64,
    scope_digest: [32]u8,
    pub fn validate(self: Query) !void {
        try self.creation_scope.validate();
        if (self.table_id == 0 or self.group_id == 0 or std.mem.allEqual(u8, &self.scope_digest, 0)) return error.InvalidRestoreStaging;
    }
};
pub const Proof = struct {
    metadata_group_id: u64,
    metadata_incarnation: [32]u8,
    creation_scope: attest.CreationScope,
    scope_digest: [32]u8,
    group_id: u64,
    publication_revision: u64,
    initialized: attest.SignedBinding,
    retirement: loss.RetiredGeneration,

    pub fn require(self: Proof, query: Query, descriptor: local.common_topology_records.RelationPersistence.Descriptor) !void {
        try query.validate();
        try self.initialized.verify();
        const binding = self.initialized.binding;
        const pin = try local.common_topology_records.RelationPersistence.PhysicalPin.fromBinding(binding);
        try self.retirement.requireCaptured(self.metadata_group_id, self.metadata_incarnation, self.group_id, pin);
        const last = self.retirement.beforeBinding();
        if (!try last.retainsImage(&self.initialized)) return error.RestoreStagingScopeChanged;
        if (self.publication_revision == 0 or self.metadata_group_id != self.initialized.metadata_group_id or
            !std.mem.eql(u8, &self.metadata_incarnation, &self.initialized.identity.metadata_incarnation) or
            !std.meta.eql(self.creation_scope, query.creation_scope) or !std.meta.eql(self.initialized.creation_scope, @as(?attest.CreationScope, query.creation_scope)) or
            !std.mem.eql(u8, &self.scope_digest, &query.scope_digest) or binding.table_id != query.table_id or self.group_id != query.group_id or
            !binding.descriptor.eql(descriptor)) return error.RestoreStagingScopeChanged;
    }
};
fn optional(reader: anytype, key: []const u8) !?[]const u8 {
    return reader.get(key) catch |err| return if (err == error.NotFound) null else err;
}
/// Read only through an actual metadata read cut. The immutable published job,
/// initialized image and canonical loss checkpoint must all agree together.
pub fn read(a: A, reader: anytype, group: u64, incarnation: [32]u8, query: Query) !?Proof {
    try query.validate();
    var buffer: [384]u8 = undefined;
    const raw = (try optional(reader, try stages.jobKey(&buffer, group, query.creation_scope.plan_id))) orelse return null;
    if (raw.len > stages.max_encoded_bytes) return error.InvalidRestoreStaging;
    const job = try record_reader.parseFromSliceLeaky(stages.Job, a, raw, .{});
    if (!std.mem.eql(u8, &job.plan.id, &query.creation_scope.plan_id) or !std.mem.eql(u8, &job.plan_digest, &query.creation_scope.plan_digest) or
        !std.mem.eql(u8, &try job.plan.digest(a), &job.plan_digest)) return error.RestoreStagingScopeChanged;
    const target = for (job.plan.targets) |value| {
        if (value.table.table_id == query.table_id) break value;
    } else return error.RestoreStagingScopeChanged;
    const descriptor = target.table.sql_persistence orelse return null;
    const range = for (target.ranges) |value| {
        if (value.group_id == query.group_id) break value;
    } else return error.RestoreStagingScopeChanged;
    const scope = try stages.ownerScope(a, job.plan, job.plan_digest, target, range);
    if (!std.mem.eql(u8, &scope.digest(), &query.scope_digest)) return error.RestoreStagingScopeChanged;
    const progress_raw = (try optional(reader, try stages.progressKey(&buffer, group, job.plan.id))) orelse return error.InvalidRestoreStaging;
    const progress = try record_reader.parseFromSliceLeaky(stages.Progress, a, progress_raw, .{});
    if (progress.state != .published) return null;
    const initialized = (try images.effectiveInitialized(a, reader, group, query.creation_scope, query.table_id)) orelse return error.InvalidSqlRelationPersistence;
    const pin = try local.common_topology_records.RelationPersistence.PhysicalPin.fromBinding(initialized.binding);
    const retired = (try @import("recovery_store.zig").read(a, reader, group, incarnation, .{ .table_id = query.table_id, .physical_pin = pin })) orelse return null;
    const result: Proof = .{ .metadata_group_id = group, .metadata_incarnation = incarnation, .creation_scope = query.creation_scope, .scope_digest = query.scope_digest, .group_id = query.group_id, .publication_revision = progress.revision, .initialized = initialized, .retirement = retired };
    try result.require(query, descriptor);
    return result;
}

test "SQL native restore terminal delivery rejoins published job and exact irreversible image loss across cold reopen" {
    try testTerminalReopen(false, false, null);
    try testTerminalReopen(true, false, null);
    try testTerminalReopen(false, true, null);
    try testTerminalReopen(true, true, null);
}

const DeliveryCheck = *const fn (stages.Job, Query, Proof, Proof) anyerror!void;

pub const testing = if (@import("builtin").is_test) struct {
    /// Keep the plan's borrowed slices alive while exercising the delivery
    /// consumer with the cold read and a separately signed physical image.
    pub fn withPublishedLoss(check: DeliveryCheck) !void {
        try testTerminalReopen(true, true, check);
    }
} else struct {};

fn testTerminalReopen(hybrid: bool, adopted: bool, check_delivery: ?DeliveryCheck) !void {
    const signing = local.storage_db_root_signing_identity;
    const enrollment = @import("../../store_root_enrollment.zig");
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const working = arena.allocator();
    const p = local.common_topology_records.RelationPersistence;
    const docstore = local.storage_docstore;
    const seed: [32]u8 = @splat(7);
    const pair = try std.crypto.sign.Ed25519.KeyPair.generateDeterministic(seed);
    const root: local.storage_db_root_signing_identity.State = .{ .root_incarnation = 11, .seed = seed, .public_key = pair.public_key.toBytes() };
    const incarnation: [32]u8 = @splat('a');
    const descriptor: p.Descriptor = .{ .kind = .unlogged, .owner_node_id = 9, .owner_store_id = 11, .generation_instance = @splat(1), .data_generation = 1 };
    const namespace: local.storage_db_doc_identity_namespace.Namespace = .{ .table_id = 201, .shard_id = 202, .range_id = 202 };
    const schema_digest = try stages.runtimeSchemaDigestForTable(working, "{}");
    const table: local.common_topology_records.TableRecord = .{ .table_id = namespace.table_id, .name = "terminal-target", .schema_json = "{}", .sql_persistence = descriptor, .desired_replica_count = 1 };
    const ranges = [_]local.common_topology_records.RangeRecord{.{ .table_id = namespace.table_id, .group_id = 202, .range_id = namespace.range_id, .doc_identity_shard_id = namespace.shard_id, .doc_identity_range_id = namespace.range_id, .start_key = "" }};
    const targets = [_]stages.Target{.{ .source_table_id = 7, .empty_generation = true, .schema_only_snapshot = .{ .manifest_digest = @splat(3), .schema_digest = schema_digest, .source_table_id = 7 }, .table = table, .ranges = &ranges }};
    const plan: stages.Plan = .{ .id = @splat(1), .cohort_digest = @splat(2), .targets = &targets };
    try plan.validate(working);
    const creation: attest.CreationScope = .{ .plan_id = plan.id, .plan_digest = try plan.digest(working) };
    const owner_scope = try stages.ownerScope(working, plan, creation.plan_digest, targets[0], ranges[0]);
    const query: Query = .{ .creation_scope = creation, .table_id = namespace.table_id, .group_id = 202, .scope_digest = owner_scope.digest() };
    var initialized = try attest.SignedBinding.sign(.{ .kind = .initialized, .metadata_group_id = 1, .boot_generation = 1, .identity = .{ .metadata_incarnation = incarnation, .node_id = 9, .store_id = 11, .root_incarnation = root.root_incarnation, .public_key = root.public_key }, .reporter_incarnation = 1, .creation_scope = creation, .binding = .{ .descriptor = descriptor, .native_instance = @splat(1), .table_id = namespace.table_id, .shard_id = namespace.shard_id, .range_id = namespace.range_id, .physical_root_incarnation = std.math.maxInt(u128) - 17, .schema_version = 1, .schema_digest = schema_digest, .catalog_generation = 1, .catalog_fingerprint = @splat(6) } }, root);
    const pq_seed: [32]u8 = @splat(42);
    var pq_pair = try signing.MLDSA87.KeyPair.generateDeterministic(pq_seed);
    defer std.crypto.secureZero(u8, std.mem.asBytes(&pq_pair.secret_key));
    const public = pq_pair.public_key.toBytes();
    const pq: signing.PqIdentity = .{ .root_incarnation = root.root_incarnation, .seed = pq_seed, .key_id = signing.pqKeyId(&public) };
    const signature = if (hybrid) try initialized.signHybrid(root, &pq) else null;
    var enrolled = initialized.identity;
    enrolled.pq_key_id = pq.key_id;
    // Enroll a successor root for the same store. Both keys remain known
    // during cold recovery, but the successor cannot certify the old image.
    const next_seed: [32]u8 = @splat(19);
    const next_pair = try std.crypto.sign.Ed25519.KeyPair.generateDeterministic(next_seed);
    const next_root: signing.State = .{ .root_incarnation = root.root_incarnation + 1, .seed = next_seed, .public_key = next_pair.public_key.toBytes() };
    const next_pq_seed: [32]u8 = @splat(81);
    var next_pq_pair = try signing.MLDSA87.KeyPair.generateDeterministic(next_pq_seed);
    defer std.crypto.secureZero(u8, std.mem.asBytes(&next_pq_pair.secret_key));
    const next_public = next_pq_pair.public_key.toBytes();
    const next_pq: signing.PqIdentity = .{ .root_incarnation = next_root.root_incarnation, .seed = next_pq_seed, .key_id = signing.pqKeyId(&next_public) };
    var replacement = initialized;
    replacement.identity.root_incarnation = next_root.root_incarnation;
    replacement.identity.public_key = next_root.public_key;
    replacement = try replacement.sign(next_root);
    const next_signature = try replacement.signHybrid(next_root, &next_pq);
    var next_enrolled = replacement.identity;
    next_enrolled.pq_key_id = next_pq.key_id;
    const pin = try p.PhysicalPin.fromBinding(initialized.binding);
    var last = initialized;
    const adopted_signature = if (adopted) blk: {
        last.kind = .adopted;
        last.boot_generation += 1;
        last.reporter_incarnation += 1;
        last.binding.native_instance = @splat(2);
        last.previous_binding_digest = try initialized.digest();
        last.previous_descriptor_fingerprint = try descriptor.fingerprint();
        last = try last.sign(root);
        const sig = try last.signHybrid(root, &pq);
        try @import("lifetimes.zig").requireAdoption(initialized, last);
        break :blk sig;
    } else null;
    const guard: loss.Guard = .{ .before = last, .source_group_id = 202, .lost_boot_generation = last.boot_generation + 1, .lost_native_instance = @splat(3), .catalog_revision = 1 };
    var successor = table;
    successor.table_id = 301;
    successor.name = table.name;
    successor.sql_persistence.?.data_generation = 2;
    successor.sql_persistence.?.generation_instance = guard.lost_native_instance;
    const successor_ranges = [_]local.common_topology_records.RangeRecord{.{ .table_id = 301, .group_id = 302, .range_id = 302, .doc_identity_shard_id = 302, .doc_identity_range_id = 302, .start_key = "" }};
    var reset_targets = [_]stages.Target{.{ .source_table_id = table.table_id, .empty_generation = true, .native_reset = guard, .table = successor, .ranges = &successor_ranges, .replace = .{ .table = table, .ranges = &ranges } }};
    try stages.prepareNativeLossGenerationsAlloc(working, &reset_targets);
    const reset: stages.Plan = .{ .id = @splat(3), .cohort_digest = @splat(4), .targets = &reset_targets };
    try reset.validate(working);
    const reset_digest = try reset.digest(working);
    var checkpoint: loss.LossFence = .{ .metadata_group_id = 1, .metadata_incarnation = incarnation, .plan_id = reset.id, .plan_digest = reset_digest, .source = guard, .revision = 1, .checkpoint_digest = @splat(0) };
    checkpoint.checkpoint_digest = try checkpoint.checkpointDigest();
    try checkpoint.validate();
    const pointer = try loss.PointerRecord.init(.{ .reset = .{ .plan_id = reset.id, .plan_digest = reset_digest, .source_table_id = table.table_id } });
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrintSentinel(a, ".zig-cache/tmp/{s}/restore-terminal-proof", .{tmp.sub_path}, 0);
    defer a.free(path);
    var store = try docstore.DocStore.open(a, path.ptr, .{});
    var store_open = true;
    defer if (store_open) store.close();
    const ReadOnly = struct {
        txn: *docstore.DocStore.Txn,
        pub fn get(self: *@This(), key: []const u8) anyerror![]const u8 {
            return self.txn.get(key);
        }
    };
    var buffer: [384]u8 = undefined;
    const published: stages.Progress = .{ .state = .published, .revision = 3, .completed_owners = 1 };
    {
        var txn = try store.beginWriteTxn();
        errdefer txn.abort();
        var cut: ReadOnly = .{ .txn = &txn };
        try std.testing.expectEqual(@as(?Proof, null), try read(working, &cut, 1, incarnation, query));
        if (signature) |*sig| try txn.put(try initialized.proofKey(&buffer), sig);
        if (adopted_signature) |*sig| try txn.put(try last.proofKey(&buffer), sig);
        if (hybrid or adopted) {
            try txn.put(try attest.floorKey(&buffer, 1, enrolled.store_id), &.{2});
            try txn.put(try enrollment.key(&buffer, 1, enrolled.store_id, enrolled.root_incarnation), try std.json.Stringify.valueAlloc(working, enrolled, .{}));
            try txn.put(try enrollment.pqKey(&buffer, 1, enrolled.store_id, enrolled.root_incarnation), &public);
        }
        try txn.put(try stages.jobKey(&buffer, 1, plan.id), try std.json.Stringify.valueAlloc(working, stages.Job{ .plan = plan, .plan_digest = creation.plan_digest }, .{}));
        try txn.put(try stages.progressKey(&buffer, 1, plan.id), try std.json.Stringify.valueAlloc(working, stages.Progress{}, .{}));
        try txn.put(try stages.nativeBindingKey(&buffer, 1, plan.id, namespace.table_id), try std.json.Stringify.valueAlloc(working, initialized, .{}));
        _ = try images.stageImage(&txn, 1, creation, initialized, 1, try images.originalAttemptDigest(creation, initialized));
        try std.testing.expectEqual(@as(?Proof, null), try read(working, &cut, 1, incarnation, query));
        try txn.put(try stages.progressKey(&buffer, 1, plan.id), try std.json.Stringify.valueAlloc(working, published, .{}));
        try std.testing.expectEqual(@as(?Proof, null), try read(working, &cut, 1, incarnation, query)); // No loss inferred from publication.
        try txn.put(try stages.jobKey(&buffer, 1, reset.id), try std.json.Stringify.valueAlloc(working, stages.Job{ .plan = reset, .plan_digest = reset_digest }, .{}));
        try txn.put(try stages.progressKey(&buffer, 1, reset.id), try std.json.Stringify.valueAlloc(working, stages.Progress{}, .{}));
        try txn.put(try loss.indexKey(&buffer, 1, pin), pointer.slice());
        // An index pointer alone cannot certify irreversible source loss.
        try std.testing.expectError(error.InvalidCatalogRecord, read(working, &cut, 1, incarnation, query));
        const fenced = try loss.LossFenceRecord.init(checkpoint);
        try txn.put(try loss.resetFenceKey(&buffer, 1, reset.id, table.table_id), fenced.slice());
        const proof = (try read(working, &cut, 1, incarnation, query)).?;
        try proof.require(query, descriptor);
        try std.testing.expectEqual(@as(u64, 3), proof.publication_revision);
        var wrong = query;
        wrong.scope_digest[0] ^= 1;
        try std.testing.expectError(error.RestoreStagingScopeChanged, read(working, &cut, 1, incarnation, wrong));
        try txn.put(try attest.floorKey(&buffer, 1, enrolled.store_id), &.{2});
        try txn.put(try enrollment.key(&buffer, 1, next_enrolled.store_id, next_enrolled.root_incarnation), try std.json.Stringify.valueAlloc(working, next_enrolled, .{}));
        try txn.put(try enrollment.pqKey(&buffer, 1, next_enrolled.store_id, next_enrolled.root_incarnation), &next_public);
        try txn.put(try replacement.proofKey(&buffer), &next_signature);
        try txn.commit();
    }
    try store.sync(true);
    store.close();
    store_open = false;
    store = try docstore.DocStore.open(a, path.ptr, .{});
    store_open = true;
    var other = initialized;
    {
        var txn = try store.beginWriteTxn();
        defer txn.abort();
        var cut: ReadOnly = .{ .txn = &txn };
        const proof = (try read(working, &cut, 1, incarnation, query)).?;
        try proof.require(query, descriptor);
        // A valid successor key cannot be substituted at the old root's
        // address, including for images created before PQ enrollment.
        const original_key = try enrollment.key(&buffer, 1, enrolled.store_id, enrolled.root_incarnation);
        try txn.put(original_key, try std.json.Stringify.valueAlloc(working, next_enrolled, .{}));
        try std.testing.expectError(error.StoreRootEnrollmentChanged, read(working, &cut, 1, incarnation, query));
        try txn.put(original_key, try std.json.Stringify.valueAlloc(working, enrolled, .{}));
        _ = (try read(working, &cut, 1, incarnation, query)).?;
        try std.testing.expectError(error.InvalidSqlRelationPersistence, initialized.verifyRetainedPq(&cut, 2));
        var damaged_image = initialized;
        damaged_image.signature[0] ^= 1;
        try std.testing.expectError(error.InvalidSqlRelationPersistence, damaged_image.verifyRetainedPq(&cut, 1));
        if (signature) |*sig| {
            try txn.delete(try initialized.proofKey(&buffer));
            try std.testing.expectError(error.InvalidSqlRelationPersistence, read(working, &cut, 1, incarnation, query));
            var damaged = sig.*;
            damaged[0] ^= 1;
            try txn.put(try initialized.proofKey(&buffer), &damaged);
            try std.testing.expectError(error.InvalidSqlRelationPersistence, read(working, &cut, 1, incarnation, query));
            try txn.put(try initialized.proofKey(&buffer), sig);
            var foreign = enrolled;
            foreign.pq_key_id.?[0] ^= 1;
            try txn.put(try enrollment.key(&buffer, 1, enrolled.store_id, enrolled.root_incarnation), try std.json.Stringify.valueAlloc(working, foreign, .{}));
            try std.testing.expectError(error.StoreRootEnrollmentChanged, read(working, &cut, 1, incarnation, query));
            try txn.put(try enrollment.key(&buffer, 1, enrolled.store_id, enrolled.root_incarnation), try std.json.Stringify.valueAlloc(working, enrolled, .{}));
        }
        if (adopted) {
            var changed = proof;
            const modified = &changed.retirement.unlogged_loss_fenced;
            modified.source.before.previous_binding_digest.?[0] ^= 1;
            modified.source.before = try modified.source.before.sign(root);
            modified.checkpoint_digest = try modified.checkpointDigest();
            try std.testing.expectError(error.RestoreStagingScopeChanged, changed.require(query, descriptor));
            if (hybrid) {
                modified.source.before = last;
                modified.source.before.version = 1;
                modified.source.before = try modified.source.before.sign(root);
                modified.checkpoint_digest = try modified.checkpointDigest();
                try std.testing.expectError(error.RestoreStagingScopeChanged, changed.require(query, descriptor));
            }
        }
        try replacement.verifyRetainedPq(&cut, 1);
        try txn.put(try stages.nativeBindingKey(&buffer, 1, plan.id, namespace.table_id), try std.json.Stringify.valueAlloc(working, replacement, .{}));
        try std.testing.expectError(error.RestoreStagingScopeChanged, read(working, &cut, 1, incarnation, query));
        other.binding.physical_root_incarnation -= 1;
        other = try other.sign(root);
        if (hybrid) {
            const other_sig = try other.signHybrid(root, &pq);
            try txn.put(try other.proofKey(&buffer), &other_sig);
        }
        try txn.put(try stages.nativeBindingKey(&buffer, 1, plan.id, namespace.table_id), try std.json.Stringify.valueAlloc(working, other, .{}));
        _ = try images.stageImage(&txn, 1, creation, other, 1, try images.originalAttemptDigest(creation, other));
        try std.testing.expectEqual(@as(?Proof, null), try read(working, &cut, 1, incarnation, query)); // Old loss cannot cover a different real image.
        const other_pin = try p.PhysicalPin.fromBinding(other.binding);
        try txn.put(try loss.indexKey(&buffer, 1, other_pin), pointer.slice());
        try std.testing.expectError(error.ExternalTransactionDecisionChanged, read(working, &cut, 1, incarnation, query));
    }
    {
        var txn = try store.beginReadTxn();
        defer txn.abort();
        var cut: ReadOnly = .{ .txn = &txn };
        const proof = (try read(working, &cut, 1, incarnation, query)).?;
        try proof.require(query, descriptor);
        if (check_delivery) |check| {
            var wrong_pin = proof;
            wrong_pin.initialized = other;
            try check(.{
                .plan = plan,
                .plan_digest = creation.plan_digest,
                .state = published.state,
                .revision = published.revision,
                .completed_owners = published.completed_owners,
            }, query, proof, wrong_pin);
        }
    }
}
