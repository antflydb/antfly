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

//! One hidden parent-owner transaction remaps sealed source FK admission proof
//! to the target incarnation. Imported proof keys are evidence, not authority.
const std = @import("std");
const stable_sort = @import("../../common/stable_sort.zig");
const contract = @import("restore_staging_contract.zig");
const admission = @import("relational/integrity/generation_admission.zig");
const portable = @import("../portable_backup.zig");
const authority = @import("../source_authority.zig");
const stamp = @import("receipt_position.zig");
const Namespace = @import("doc_identity_namespace.zig").Namespace;

pub fn loadReceipt(txn: anytype) !?contract.GenerationAdmissionReceipt {
    const bytes = txn.get(contract.generation_admission_receipt_key) catch |err| switch (err) {
        error.NotFound => return null,
        else => return err,
    };
    return try contract.GenerationAdmissionReceipt.decode(bytes);
}

/// Seal proof-only metadata before the restore can enter cutover. A missing,
/// extra, or modified scope must fail while cancellation is still safe.
pub fn verifyImportedProofSummary(
    alloc: std.mem.Allocator,
    txn: anytype,
    namespace: @import("doc_identity_namespace.zig").Namespace,
    expected: [32]u8,
) !void {
    var entries: std.ArrayListUnmanaged(portable.SourceGenerationAdmissionSummaryEntry) = .empty;
    defer {
        for (entries.items) |entry| {
            alloc.free(entry.child_table_name);
            alloc.free(entry.constraint_name);
        }
        entries.deinit(alloc);
    }
    var cursor = try txn.openCursor();
    defer cursor.close();
    var item = try cursor.seekAtOrAfter(portable.source_generation_admission_prefix);
    while (item) |record| : (item = try cursor.next()) {
        if (!std.mem.startsWith(u8, record.key, portable.source_generation_admission_prefix)) break;
        if (entries.items.len >= portable.max_source_generation_admissions or
            record.key.len != portable.source_generation_admission_prefix.len + 32)
            return error.RestoreSourceProofMissing;
        const scope = admission.Scope.decode(record.value) catch return error.RestoreSourceProofMissing;
        const key = try admission.scopeKey(scope.child_table_name, scope.constraint_name);
        if (scope.phase != .active or
            !std.mem.eql(u8, record.key[portable.source_generation_admission_prefix.len..], key[admission.prefix.len..]))
            return error.RestoreSourceProofMissing;
        var digest: [32]u8 = undefined;
        std.crypto.hash.Blake3.hash(record.value, &digest, .{});
        const child_name = try alloc.dupe(u8, scope.child_table_name);
        errdefer alloc.free(child_name);
        const constraint_name = try alloc.dupe(u8, scope.constraint_name);
        errdefer alloc.free(constraint_name);
        try entries.append(alloc, .{
            .child_table_id = scope.child_table_id,
            .child_table_name = child_name,
            .constraint_name = constraint_name,
            .active_generation = scope.active_generation,
            .source_scope_digest = digest,
        });
    }
    stable_sort.sort(portable.SourceGenerationAdmissionSummaryEntry, entries.items, {}, struct {
        fn less(_: void, lhs: portable.SourceGenerationAdmissionSummaryEntry, rhs: portable.SourceGenerationAdmissionSummaryEntry) bool {
            const order = std.mem.order(u8, lhs.child_table_name, rhs.child_table_name);
            return order == .lt or (order == .eq and std.mem.order(u8, lhs.constraint_name, rhs.constraint_name) == .lt);
        }
    }.less);
    if (!std.mem.eql(u8, &expected, &try portable.sourceGenerationAdmissionSummaryDigest(namespace, entries.items)))
        return error.RestoreSourceProofMissing;
}

/// An existing receipt is an admission proof only for the owner that
/// committed it. Check the clock even when serving a lost-reply retry.
pub fn ownerReceipt(txn: anytype, namespace: Namespace) !?contract.GenerationAdmissionReceipt {
    const receipt = (try loadReceipt(txn)) orelse return null;
    const position = try receipt.position();
    try position.requireNamespace(namespace);
    switch (position) {
        .raft => try authority.requireRaftMarkerAllowed(txn),
        .native => |value| {
            const state = try authority.require(txn, .native, @import("online_source_contract.zig").namespaceBytes(namespace));
            if (value.sequence > state.sequence) return error.InvalidControlReceiptPosition;
        },
    }
    return receipt;
}

/// Reserve the native position in the transaction that consumes the imported
/// proof. An aborted install consumes no sequence. A replay must use the
/// primary's exact next sequence, while a retry keeps the original receipt.
pub fn nativePosition(txn: anytype, namespace: Namespace, replay: ?stamp.Native) !stamp.Native {
    if (replay) |value| {
        try value.validate();
        if (!value.namespace.eql(namespace)) return error.IdentityNamespaceMismatch;
    }
    if (try ownerReceipt(txn, namespace)) |prior| {
        const original = prior.native_position orelse return error.InvalidControlReceiptPosition;
        if (replay) |value| if (value.sequence != original.sequence) return error.InvalidControlReceiptPosition;
        return original;
    }
    const bytes = @import("online_source_contract.zig").namespaceBytes(namespace);
    return .{ .namespace = namespace, .sequence = try authority.advance(txn, bytes, if (replay) |value| value.sequence else null) };
}

pub fn stageInstall(
    alloc: std.mem.Allocator,
    txn: anytype,
    command: contract.InstallGenerationAdmissions,
    position: stamp.Position,
) !contract.GenerationAdmissionReceipt {
    try command.validate();
    const logical_digest = try contract.admissionReceiptDigest(command);
    const raw_progress = txn.get(contract.key) catch |err| switch (err) {
        error.NotFound => return error.RestoreStagingScopeChanged,
        else => return err,
    };
    var progress = try contract.Progress.decode(alloc, raw_progress);
    defer progress.deinit();
    if (!std.mem.eql(u8, &progress.value.scope.digest(), &command.scope) or
        progress.value.scope.empty_generation or progress.value.scope.rewrite != null)
        return error.RestoreStagingScopeChanged;
    try position.requireNamespace(progress.value.scope.target_namespace);
    if (try loadReceipt(txn)) |existing| {
        if (!std.meta.eql(existing.native_position, position.nativePosition())) return error.InvalidControlReceiptPosition;
        if (!std.mem.eql(u8, &existing.scope, &command.scope) or
            !std.mem.eql(u8, &existing.source_summary_digest, &command.source_summary_digest) or
            !std.mem.eql(u8, &existing.logical_digest, &logical_digest) or
            progress.value.phase == .canceled) return error.RestoreStagingScopeChanged;
        for (command.mappings) |mapping| {
            const accepted = (try admission.load(txn, mapping.target_child_table_name, mapping.constraint_name)) orelse
                return error.GenerationAdmissionChanged;
            if (accepted.phase != .active or accepted.child_table_id != mapping.target_child_table_id or
                !std.meta.eql(accepted.active_generation, mapping.target_generation) or
                !std.mem.eql(u8, &accepted.plan_id, &progress.value.scope.plan_id) or
                !std.mem.eql(u8, &accepted.decision_digest, &logical_digest))
                return error.GenerationAdmissionChanged;
        }
        return existing;
    }
    if (progress.value.phase != .validated or !progress.value.source_generation_proofs_complete)
        return error.RestoreStagingInProgress;

    const source_entries = try alloc.alloc(portable.SourceGenerationAdmissionSummaryEntry, command.mappings.len);
    defer alloc.free(source_entries);
    var source_keys: std.AutoHashMapUnmanaged([32]u8, usize) = .empty;
    defer source_keys.deinit(alloc);
    var target_keys: std.AutoHashMapUnmanaged([32]u8, void) = .empty;
    defer target_keys.deinit(alloc);
    for (command.mappings, 0..) |mapping, index| {
        source_entries[index] = .{
            .child_table_id = mapping.source_child_table_id,
            .child_table_name = mapping.source_child_table_name,
            .constraint_name = mapping.constraint_name,
            .active_generation = mapping.source_generation,
            .source_scope_digest = mapping.source_scope_digest,
        };
        const source_key = try admission.scopeKey(mapping.source_child_table_name, mapping.constraint_name);
        const source_slot = try source_keys.getOrPut(alloc, source_key[admission.prefix.len..].*);
        if (source_slot.found_existing) return error.InvalidRestoreStagingCommand;
        source_slot.value_ptr.* = index;
        const target_key = try admission.scopeKey(mapping.target_child_table_name, mapping.constraint_name);
        if ((try target_keys.getOrPut(alloc, target_key[admission.prefix.len..].*)).found_existing)
            return error.InvalidRestoreStagingCommand;
        if (try admission.load(txn, mapping.target_child_table_name, mapping.constraint_name) != null)
            return error.GenerationAdmissionChanged;
    }
    if (!std.mem.eql(u8, &command.source_summary_digest, &try portable.sourceGenerationAdmissionSummaryDigest(progress.value.scope.source_namespace, source_entries)))
        return error.RestoreSourceProofMissing;

    var seen: std.AutoHashMapUnmanaged([32]u8, void) = .empty;
    defer seen.deinit(alloc);
    var cursor = try txn.openCursor();
    defer cursor.close();
    var item = try cursor.seekAtOrAfter(portable.source_generation_admission_prefix);
    while (item) |record| : (item = try cursor.next()) {
        if (!std.mem.startsWith(u8, record.key, portable.source_generation_admission_prefix)) break;
        if (record.key.len != portable.source_generation_admission_prefix.len + 32)
            return error.RestoreSourceProofMissing;
        const key_hash = record.key[portable.source_generation_admission_prefix.len..][0..32].*;
        const index = source_keys.get(key_hash) orelse return error.RestoreSourceProofMissing;
        if ((try seen.getOrPut(alloc, key_hash)).found_existing) return error.RestoreSourceProofMissing;
        const mapping = command.mappings[index];
        const source_scope = admission.Scope.decode(record.value) catch return error.RestoreSourceProofMissing;
        var digest: [32]u8 = undefined;
        std.crypto.hash.Blake3.hash(record.value, &digest, .{});
        if (source_scope.phase != .active or source_scope.child_table_id != mapping.source_child_table_id or
            !std.mem.eql(u8, source_scope.child_table_name, mapping.source_child_table_name) or
            !std.mem.eql(u8, source_scope.constraint_name, mapping.constraint_name) or
            !std.meta.eql(source_scope.active_generation, mapping.source_generation) or
            !std.mem.eql(u8, &digest, &mapping.source_scope_digest))
            return error.RestoreSourceProofMissing;
    }
    if (seen.count() != command.mappings.len) return error.RestoreSourceProofMissing;

    for (command.mappings) |mapping| {
        const target: admission.Scope = .{
            .child_table_id = mapping.target_child_table_id,
            .child_table_name = mapping.target_child_table_name,
            .constraint_name = mapping.constraint_name,
            .revision = 1,
            .phase = .active,
            .active_generation = mapping.target_generation,
            .plan_id = progress.value.scope.plan_id,
            .decision_digest = logical_digest,
        };
        const encoded = try target.encode(alloc);
        defer alloc.free(encoded);
        const key = try admission.scopeKey(mapping.target_child_table_name, mapping.constraint_name);
        try txn.put(&key, encoded);
        const source_key = try admission.scopeKey(mapping.source_child_table_name, mapping.constraint_name);
        var proof_key: [portable.source_generation_admission_prefix.len + 32]u8 = undefined;
        @memcpy(proof_key[0..portable.source_generation_admission_prefix.len], portable.source_generation_admission_prefix);
        @memcpy(proof_key[portable.source_generation_admission_prefix.len..], source_key[admission.prefix.len..]);
        try txn.delete(&proof_key);
    }
    const receipt: contract.GenerationAdmissionReceipt = .{
        .scope = command.scope,
        .source_summary_digest = command.source_summary_digest,
        .logical_digest = logical_digest,
        .applied_term = position.term(),
        .applied_index = position.index(),
        .native_position = position.nativePosition(),
    };
    const encoded_receipt = try receipt.encode();
    try txn.put(contract.generation_admission_receipt_key, &encoded_receipt);
    return receipt;
}

test "mapped restore admission install requires exact imported proof and persists atomically" {
    try exerciseMappedInstall(.ordered);
}

test "mapped restore admission preserves the native receipt on retry and standby replay" {
    try exerciseMappedInstall(.native);
    try exerciseMappedInstall(.standby);
}

fn exerciseMappedInstall(mode: enum { ordered, native, standby }) !void {
    const db_mod = @import("antfly_source_root").antfly_sources.physical_db;
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/mapped-admission", .{tmp.sub_path});
    defer alloc.free(path);
    const options: db_mod.OpenOptions = .{
        .identity_namespace = .{ .table_id = 20, .shard_id = 21, .range_id = 21 },
        .online_source_authority = if (mode == .ordered) .raft else .native,
        .primary_backend = .{ .lsm = .{} },
        .start_index_workers = false,
        .start_optional_runtimes = false,
    };
    var db = try db_mod.DB.open(alloc, path, options);
    defer db.close();
    const scope: contract.Scope = .{
        .plan_id = @splat(1),
        .plan_digest = @splat(2),
        .source_artifact_digest = @splat(3),
        .source_namespace = .{ .table_id = 10, .shard_id = 11, .range_id = 11 },
        .target_namespace = options.identity_namespace.?,
        .target_schema_digest = @splat(4),
    };
    const source: admission.Scope = .{
        .child_table_id = 10,
        .child_table_name = "source_child",
        .constraint_name = "fk_parent",
        .revision = 7,
        .phase = .active,
        .active_generation = @splat(5),
        .plan_id = @splat(6),
        .decision_digest = @splat(7),
    };
    const source_bytes = try source.encode(alloc);
    defer alloc.free(source_bytes);
    var source_digest: [32]u8 = undefined;
    std.crypto.hash.Blake3.hash(source_bytes, &source_digest, .{});
    const entries = [_]portable.SourceGenerationAdmissionSummaryEntry{.{
        .child_table_id = source.child_table_id,
        .child_table_name = source.child_table_name,
        .constraint_name = source.constraint_name,
        .active_generation = source.active_generation,
        .source_scope_digest = source_digest,
    }};
    const mapping = [_]contract.GenerationAdmissionMapping{.{
        .source_child_table_id = source.child_table_id,
        .source_child_table_name = source.child_table_name,
        .target_child_table_id = 20,
        .target_child_table_name = "target_child",
        .constraint_name = source.constraint_name,
        .source_generation = source.active_generation,
        .target_generation = @splat(8),
        .source_scope_digest = source_digest,
    }};
    const command: contract.InstallGenerationAdmissions = .{
        .scope = scope.digest(),
        .source_summary_digest = try portable.sourceGenerationAdmissionSummaryDigest(scope.source_namespace, &entries),
        .mappings = &mapping,
    };
    const source_key = try admission.scopeKey(source.child_table_name, source.constraint_name);
    var proof_key: [portable.source_generation_admission_prefix.len + 32]u8 = undefined;
    @memcpy(proof_key[0..portable.source_generation_admission_prefix.len], portable.source_generation_admission_prefix);
    @memcpy(proof_key[portable.source_generation_admission_prefix.len..], source_key[admission.prefix.len..]);
    const progress = try (contract.Progress{ .scope = scope, .phase = .validated, .source_generation_proofs_complete = true }).encode(alloc);
    defer alloc.free(progress);
    {
        var txn = try db.core.store.beginWriteTxn();
        var open = true;
        defer if (open) txn.abort();
        try txn.put(contract.key, progress);
        const bootstrap = try (contract.OwnerBootstrap{
            .scope = scope,
            .table_name = "parent",
            .schema_json = "{}",
            .indexes_json = "{}",
            .byte_range = .{ .start = "", .end = "" },
            .source_generation_proof_digest = command.source_summary_digest,
            .generation_admission = .{
                .source_summary_digest = command.source_summary_digest,
                .expected_receipt_digest = try contract.admissionReceiptDigest(command),
            },
        }).encode(alloc);
        defer alloc.free(bootstrap);
        try txn.put(contract.bootstrap_key, bootstrap);
        try txn.put(&proof_key, source_bytes);
        try txn.commit();
        open = false;
    }
    const request: @import("types.zig").BatchRequest = .{
        .restore_staging = .{ .install_generation_admissions = command },
        .restore_staging_scope = command.scope,
        .restore_staging_plan_id = scope.plan_id,
    };
    const namespace = scope.target_namespace;
    const native: stamp.Native = .{ .namespace = namespace, .sequence = 1 };
    if (mode != .ordered) {
        // Roll back both the receipt clock and proof consumption on an invalid
        // install, even if a native position has already been reserved.
        {
            var txn = try db.core.store.beginWriteTxn();
            defer txn.abort();
            const position = try nativePosition(&txn, namespace, null);
            try std.testing.expectEqualDeep(native, position);
            try txn.delete(&proof_key);
            try std.testing.expectError(error.RestoreSourceProofMissing, stageInstall(alloc, &txn, command, .{ .native = position }));
        }
        if (mode == .native) {
            const publisher = @import("replication_contract.zig");
            const outbox = @import("durable_outbox.zig");
            const Journal = struct {
                cluster_id: u64 = 1,
                blocked: bool = true,
                emitted: usize = 0,

                fn next(_: *anyopaque) u64 {
                    return 1;
                }
                fn identity(ptr: *anyopaque) publisher.Publisher.Identity {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    return .{ .cluster_id = self.cluster_id, .table_id = 20, .shard_id = 21, .timeline_id = 1, .epoch = 1 };
                }
                fn publish(_: publisher.AsyncEffectMirror, _: outbox.Kind, _: []const u8, _: Namespace) !u64 {
                    return error.UnexpectedPublish;
                }
                fn recover(mirror: publisher.AsyncEffectMirror, kind: outbox.Kind, pending: outbox.DurableReplicationOutbox, ns: Namespace) !u64 {
                    const self: *@This() = @ptrCast(@alignCast(mirror.publisher.ptr));
                    try std.testing.expectEqual(outbox.Kind.restore_batch, kind);
                    if (self.blocked) return error.TestPublisherUnavailable;
                    const effects = @import("replication_effects.zig");
                    var decoded = try effects.decodeBatchMutationRequest(std.testing.allocator, .{
                        .kind = .batch_mutation,
                        .payload_codec = .json,
                        .cluster_id = 1,
                        .timeline_id = 1,
                        .epoch = 1,
                        .lsn = pending.from_lsn,
                        .previous_lsn = 0,
                        .payload = pending.payload,
                    });
                    defer decoded.deinit();
                    const original = decoded.value.native_topology_position orelse return error.InvalidControlReceiptPosition;
                    try std.testing.expect(original.namespace.eql(ns));
                    try std.testing.expectEqual(1, original.sequence);
                    self.emitted += 1;
                    return pending.from_lsn;
                }
                fn preflight(_: publisher.AsyncEffectMirror, _: bool) !void {}
                fn complete(_: publisher.AsyncEffectMirror, _: u64) !void {}
                fn bind(self: *@This()) publisher.AsyncEffectMirror {
                    return .{ .publisher = .{ .ptr = self, .vtable = &.{
                        .next_lsn = next,
                        .identity = identity,
                        .publish = publish,
                        .recover = recover,
                        .preflight = preflight,
                        .complete = complete,
                    } } };
                }
            };
            var journal: Journal = .{};
            db.local_execution.replication_async_batch_mirror = journal.bind();
            defer db.local_execution.replication_async_batch_mirror = null;
            try std.testing.expectError(error.TestPublisherUnavailable, db.batch(request));
            // A status probe must not turn a failed append into a successful
            // install just because the data and local receipt committed.
            try std.testing.expectError(error.TestPublisherUnavailable, db.restoreGenerationAdmissionReceipt());
            journal.blocked = false;
            // A replacement with the same local table, timeline and epoch
            // cannot claim the original cluster's pending publication.
            journal.cluster_id = 2;
            try std.testing.expectError(error.PrimaryFenced, db.restoreGenerationAdmissionReceipt());
            try std.testing.expectEqual(0, journal.emitted);
            journal.cluster_id = 1;
            try std.testing.expect(try db.restoreGenerationAdmissionReceipt() != null);
            try std.testing.expectEqual(1, journal.emitted);
            try db.batch(request);
            try std.testing.expectEqual(1, journal.emitted);
        } else {
            const effects = @import("replication_effects.zig");
            const payload = try effects.encodeNativeRestoreAdmissionAlloc(alloc, request, native);
            defer alloc.free(payload);
            const record: @import("replication_record.zig").RecordView = .{
                .kind = .batch_mutation,
                .payload_codec = .json,
                .cluster_id = 1,
                .timeline_id = 1,
                .epoch = 1,
                .lsn = 1,
                .previous_lsn = 0,
                .payload = payload,
            };
            var decoded = try effects.decodeBatchMutationRequest(alloc, record);
            defer decoded.deinit();
            const batch = try @import("replication_ingress.zig").normalizeBatch(decoded.value);
            try std.testing.expectEqualDeep(native, batch.receipt.native);
            var invalid = batch;
            invalid.receipt = .none;
            try std.testing.expectError(error.InvalidControlReceiptPosition, db.applyReplicatedBatch(invalid, 1));
            invalid = batch;
            invalid.receipt.native.namespace.shard_id += 1;
            try std.testing.expectError(error.IdentityNamespaceMismatch, db.applyReplicatedBatch(invalid, 1));
            invalid = batch;
            invalid.receipt.native.sequence += 1;
            try std.testing.expectError(error.OnlineSourceScopeChanged, db.applyReplicatedBatch(invalid, 1));
            try std.testing.expectEqual(@as(u64, 0), try db.replicationAppliedSequence());
            try std.testing.expect(try db.restoreGenerationAdmissionReceipt() == null);
            try @import("replication_ingress.zig").applyRecord(&db, record);
            try @import("replication_ingress.zig").applyRecord(&db, record);
            try std.testing.expectEqual(@as(u64, 1), try db.replicationAppliedSequence());
        }
        const receipt = (try db.restoreGenerationAdmissionReceipt()) orelse return error.TestUnexpectedResult;
        try std.testing.expectEqualDeep(native, receipt.native_position.?);
        try std.testing.expectEqual(0, receipt.applied_index);
        try std.testing.expectEqual(0, receipt.applied_term);
        try std.testing.expectEqualDeep(try contract.admissionReceiptDigest(command), receipt.logical_digest);
        var txn = try db.core.store.beginReadTxn();
        defer txn.abort();
        try std.testing.expectEqual(1, (try authority.load(&txn)).?.sequence);
        try std.testing.expectError(error.NotFound, txn.get(&proof_key));
        const target = (try admission.load(&txn, "target_child", "fk_parent")) orelse return error.TestUnexpectedResult;
        try std.testing.expectEqual(@as(u64, 20), target.child_table_id);
        return;
    }
    try std.testing.expectError(error.OnlineSourceScopeChanged, db.batch(request));
    {
        var txn = try db.core.store.beginWriteTxn();
        defer txn.abort();
        var damaged = mapping;
        damaged[0].source_scope_digest[0] ^= 1;
        var bad = command;
        bad.mappings = &damaged;
        try std.testing.expectError(error.RestoreSourceProofMissing, stageInstall(alloc, &txn, bad, .{ .raft = .{ .term = 2, .index = 3 } }));
    }
    {
        var txn = try db.core.store.beginWriteTxn();
        defer txn.abort();
        var changed = source;
        changed.revision += 1;
        const changed_bytes = try changed.encode(alloc);
        defer alloc.free(changed_bytes);
        try txn.put(&proof_key, changed_bytes);
        try std.testing.expectError(error.RestoreSourceProofMissing, stageInstall(alloc, &txn, command, .{ .raft = .{ .term = 2, .index = 3 } }));
    }
    {
        var txn = try db.core.store.beginWriteTxn();
        defer txn.abort();
        var extra = source;
        extra.constraint_name = "unlisted_fk";
        const extra_key = try admission.scopeKey(extra.child_table_name, extra.constraint_name);
        var extra_proof_key: [portable.source_generation_admission_prefix.len + 32]u8 = undefined;
        @memcpy(extra_proof_key[0..portable.source_generation_admission_prefix.len], portable.source_generation_admission_prefix);
        @memcpy(extra_proof_key[portable.source_generation_admission_prefix.len..], extra_key[admission.prefix.len..]);
        const extra_bytes = try extra.encode(alloc);
        defer alloc.free(extra_bytes);
        try txn.put(&extra_proof_key, extra_bytes);
        try std.testing.expectError(error.RestoreSourceProofMissing, stageInstall(alloc, &txn, command, .{ .raft = .{ .term = 2, .index = 3 } }));
    }
    {
        var txn = try db.core.store.beginWriteTxn();
        var open = true;
        defer if (open) txn.abort();
        const receipt = try stageInstall(alloc, &txn, command, .{ .raft = .{ .term = 2, .index = 3 } });
        try std.testing.expectEqual(@as(u64, 3), receipt.applied_index);
        try txn.commit();
        open = false;
    }
    {
        var txn = try db.core.store.beginWriteTxn();
        defer txn.abort();
        const receipt = try stageInstall(alloc, &txn, command, .{ .raft = .{ .term = 2, .index = 4 } });
        try std.testing.expectEqual(@as(u64, 3), receipt.applied_index);
        const target = (try admission.load(&txn, "target_child", "fk_parent")) orelse return error.TestUnexpectedResult;
        try std.testing.expectEqual(@as(u64, 20), target.child_table_id);
        try std.testing.expect(std.meta.eql(@as(?@TypeOf(source.active_generation.?), @splat(8)), target.active_generation));
        try std.testing.expectError(error.NotFound, txn.get(&proof_key));
    }
}
