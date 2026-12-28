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
pub const antfly_sources = @import("source_owner_physical.zig");
const shard = @import("raft/shard_ops.zig");
const errors = @import("antfly_runtime_abi").error_abi;
extern fn shard_adapter_test_provider(*shard.ShardOperationAdapter, *errors.Status) callconv(.c) void;
extern fn shard_adapter_test_error_ordinal(errors.Status) callconv(.c) u16;
const database = @import("metadata/shard_db_adapter.zig");
extern fn shard_database_test_provider(*database.ShardDbAdapter, *errors.Status) callconv(.c) void;
extern fn shard_adapter_test_call_contract(*@import("antfly_runtime_abi").native_abi.CallContract) callconv(.c) void;
extern fn shard_adapter_test_callback_name(*usize) callconv(.c) [*]const u8;
extern fn restore_persistence_test_provider(*@import("api/restore_jobs.zig").ReplicatedPersistence) callconv(.c) void;
extern fn routed_batch_test_provider(*@import("api/internal_group_operations.zig").RoutedBatchWriter, *errors.Status) callconv(.c) void;
extern fn replicated_batcher_test_provider(*@import("api/table_writes.zig").ReplicatedBatcher, *errors.Status) callconv(.c) void;

test "shard adapter archive boundary replicated batcher translates mutation and status callbacks" {
    var failure: errors.Status = .ok;
    var batcher: @import("api/table_writes.zig").ReplicatedBatcher = undefined;
    replicated_batcher_test_provider(&batcher, &failure);
    const alloc = std.testing.allocator;
    const fence: @import("metadata/api.zig").CatalogRouteFence = .{ .metadata_group_id = 1, .catalog_revision = 1, .table_id = 7, .topology_epoch = 1, .route = .{ .group_id = 17, .range_id = 19, .identity_namespace = .{ .table_id = 7, .shard_id = 17, .range_id = 19 } } };
    const txn: antfly_sources.selected_db.types.TxnId = @splat(3);
    var distinct = false;
    inline for (.{ error.UniqueConstraintViolation, error.ForeignKeyParentMissing, error.ForeignKeyReferenced, error.IntegrityTopologyBusy, error.TopologyChanged, error.ShardWorkChanged, error.RaftBatchWriteOutcomeUnknown, error.RetainedEffectsFull, error.VersionConflict, error.IntentConflict, error.MergePageRequired, error.InvalidResponse, error.InvalidEmbeddingDimensions }) |err| {
        failure = errors.statusFromError(err);
        distinct = distinct or shard_adapter_test_error_ordinal(failure) != @intFromError(err);
        try std.testing.expectError(err, batcher.batchGroup(alloc, 17, "rows", .{}));
        try std.testing.expectError(err, batcher.batchGroupWithCancellation(alloc, 17, "rows", .{}, .none));
        try std.testing.expectError(err, batcher.batchGroupRoutedWithCancellation(alloc, fence, "rows", .{}, .none));
        try std.testing.expectError(err, batcher.batchGroupParticipant(alloc, fence, "rows", .{}, .none));
        try std.testing.expectError(err, batcher.batchGroupLocal(alloc, 17, "rows", .{}));
        try std.testing.expectError(err, batcher.batchGroupLocalWithCancellation(alloc, 17, "rows", .{}, .none));
        try std.testing.expectError(err, batcher.batchGroupLocalWithPreDecisionContext(alloc, 17, "rows", .{}, .{}));
        try std.testing.expectError(err, batcher.txnStatusGroup(alloc, 17, "rows", txn));
        try std.testing.expectError(err, batcher.txnStatusGroupUntil(alloc, 17, "rows", txn, 100));
        try std.testing.expectError(err, batcher.txnStatusGroupLocal(alloc, 17, "rows", txn));
        try std.testing.expectError(err, batcher.txnStatusGroupLocalUntil(alloc, 17, "rows", txn, 100));
    }
    try std.testing.expect(distinct);
    failure = .ok;
    try batcher.batchGroup(alloc, 17, "rows", .{});
    try batcher.batchGroupWithCancellation(alloc, 17, "rows", .{}, .none);
    try batcher.batchGroupRoutedWithCancellation(alloc, fence, "rows", .{}, .none);
    try batcher.batchGroupParticipant(alloc, fence, "rows", .{}, .none);
    try batcher.batchGroupLocal(alloc, 17, "rows", .{});
    try batcher.batchGroupLocalWithCancellation(alloc, 17, "rows", .{}, .none);
    try batcher.batchGroupLocalWithPreDecisionContext(alloc, 17, "rows", .{}, .{});
    try std.testing.expectEqual(antfly_sources.selected_db.types.TxnStatus.committed, try batcher.txnStatusGroup(alloc, 17, "rows", txn));
    try std.testing.expectEqual(antfly_sources.selected_db.types.TxnStatus.committed, try batcher.txnStatusGroupUntil(alloc, 17, "rows", txn, 100));
    try std.testing.expectEqual(antfly_sources.selected_db.types.TxnStatus.committed, try batcher.txnStatusGroupLocal(alloc, 17, "rows", txn));
    try std.testing.expectEqual(antfly_sources.selected_db.types.TxnStatus.committed, try batcher.txnStatusGroupLocalUntil(alloc, 17, "rows", txn, 100));
}

test "shard adapter archive boundary routed writes preserve deterministic errors and optional success" {
    var failure: errors.Status = .ok;
    var writer: @import("api/internal_group_operations.zig").RoutedBatchWriter = undefined;
    routed_batch_test_provider(&writer, &failure);
    const request: @import("antfly_source_root").antfly_sources.selected_db.types.BatchRequest = .{ .writes = &.{.{ .key = "key", .value = "{\"id\":1}" }} };
    const forwarding: @import("api/internal_batch_forwarding.zig").Context = .{ .remaining_ms = 123, .forwards_remaining = 1, .campaign_allowed = false };
    var exhausted = forwarding;
    exhausted.remaining_ms = 0;
    try std.testing.expectError(error.DeadlineExceeded, writer.write(std.testing.allocator, .transaction, 17, "rows", request, exhausted, .{}));
    const other: @import("metadata/api.zig").CatalogRouteFence = .{ .metadata_group_id = 1, .catalog_revision = 1, .table_id = 7, .topology_epoch = 1, .route = .{ .group_id = 18, .range_id = 19, .identity_namespace = .{ .table_id = 7, .shard_id = 18, .range_id = 19 } } };
    try std.testing.expectError(error.TopologyChanged, writer.write(std.testing.allocator, .{ .catalog = other }, 17, "rows", request, forwarding, .{}));
    const earlier = @import("antfly_platform").time.monotonicNs() +| 50 * std.time.ns_per_ms;
    const bounded = try @TypeOf(writer).boundedRequest(.{ .deadline_ns = earlier }, forwarding);
    try std.testing.expectEqual(earlier, bounded.deadline_ns.?);
    var distinct = false;
    inline for (.{ error.UniqueConstraintViolation, error.ForeignKeyParentMissing, error.ForeignKeyReferenced, error.IntegrityTopologyBusy, error.TopologyChanged, error.ShardWorkChanged, error.RaftBatchWriteOutcomeUnknown, error.RetainedEffectsFull, error.VersionConflict, error.IntentConflict, error.MergePageRequired, error.InvalidResponse, error.InvalidEmbeddingDimensions }) |err| {
        failure = errors.statusFromError(err);
        distinct = distinct or shard_adapter_test_error_ordinal(failure) != @intFromError(err);
        try std.testing.expectError(err, writer.write(std.testing.allocator, .transaction, 17, "rows", request, forwarding, .{}));
    }
    try std.testing.expect(distinct);
    failure = .ok;
    try std.testing.expect((try writer.write(std.testing.allocator, .transaction, 17, "rows", request, forwarding, .{})) != null);
    try std.testing.expect((try writer.write(std.testing.allocator, .transaction, 18, "rows", request, forwarding, .{})) == null);
    var canceled: std.atomic.Value(bool) = .init(true);
    try std.testing.expectError(error.Canceled, writer.write(std.testing.allocator, .transaction, 17, "rows", request, forwarding, .{ .cancellation = .fromAtomic(&canceled) }));
    try std.testing.expectError(error.DeadlineExceeded, writer.write(std.testing.allocator, .transaction, 17, "rows", request, forwarding, .{ .deadline_ns = 0 }));
}

test "shard adapter archive boundary restore persistence attaches ABI5 and transports compound staging" {
    const Jobs = @import("api/restore_jobs.zig");
    var persistence: Jobs.ReplicatedPersistence = undefined;
    restore_persistence_test_provider(&persistence);
    try std.testing.expectEqual(Jobs.ReplicatedPersistence.abi_version, persistence.version);
    var store = Jobs.Store.initWithIo(std.testing.allocator, std.testing.io);
    defer store.deinit();
    try store.attachReplicated(persistence);
    const value = try persistence.createWithStaging(std.testing.allocator, "job", "compact-row", "full-plan", 7);
    defer std.testing.allocator.free(value);
    try std.testing.expectEqualStrings("compact-row", value);
    var old = persistence;
    old.version = 4;
    try std.testing.expectError(error.UnsupportedVersion, old.load(std.testing.allocator));
}

test "shard adapter archive boundary preserves activation admission, schema, split and restore decisions" {
    const alloc = std.testing.allocator;
    var failure: errors.Status = .ok;
    var adapter: database.ShardDbAdapter = undefined;
    shard_database_test_provider(&adapter, &failure);
    const target: database.IndexActivationTarget = .{
        .metadata_group_id = 1,
        .metadata_incarnation = @splat(1),
        .metadata_epoch = 2,
        .table_id = 7,
        .group_id = 42,
        .identity_namespace = .{ .table_id = 7, .shard_id = 42, .range_id = 42 },
        .table_name = "rows",
        .index_name = "search",
        .indexes_json = "{}",
        .indexes_digest = @splat(0),
    };
    const progress = try adapter.activateIndex(alloc, target);
    try std.testing.expect(progress.state == .observed and progress.serviceable);
    const median = (try adapter.fetchMedianKey(alloc, 42)).?;
    defer alloc.free(median);
    try std.testing.expectEqualStrings("middle", median);
    try std.testing.expect(try adapter.schemaIndexReady(alloc, "rows", 42, 3, 2));
    try std.testing.expect(try adapter.restoreState(alloc, "rows", 42) == null);
    var distinct = false;
    for ([_]anyerror{
        error.GroupLeaderUnavailable,        error.NotLeader,                      error.UnknownGroup,
        error.InvalidIndexActivationTarget,  error.StaleIndexActivationTarget,     error.ConflictingIndexActivationTarget,
        error.IndexActivationTargetConflict, error.RuntimeStatusPublicationFenced, error.StorageKernelOwnerTransitionRequired,
        error.GenerationTransitionActive,    error.CatalogRoutingSnapshotTimeout,  error.BackgroundOwnerClosing,
        error.ConcurrencyUnavailable,
    }) |err| {
        failure = errors.statusFromError(err);
        distinct = distinct or shard_adapter_test_error_ordinal(failure) != @intFromError(err);
        try std.testing.expectError(err, adapter.activateIndex(alloc, target));
    }
    try std.testing.expect(distinct);
    failure = errors.statusFromError(error.StorageReadTemporarilyUnavailable);
    try std.testing.expectError(error.StorageReadTemporarilyUnavailable, adapter.fetchMedianKey(alloc, 42));
    try std.testing.expectError(error.StorageReadTemporarilyUnavailable, adapter.schemaIndexReady(alloc, "rows", 42, 3, 2));
    try std.testing.expectError(error.StorageReadTemporarilyUnavailable, adapter.restoreState(alloc, "rows", 42));
}

test "shard adapter archive boundary preserves busy retry and topology read errors with independent ordinals" {
    var failure: errors.Status = .ok;
    var adapter: shard.ShardOperationAdapter = undefined;
    shard_adapter_test_provider(&adapter, &failure);
    var owned = try shard.OwnedShardOperationAdapter.init(std.testing.allocator, adapter);
    defer owned.deinit();
    const retained = owned.adapter();
    const Callback = @FieldType(shard.ShardOperationAdapter.VTable, "catch_up_merge_receiver");
    const Args = std.meta.ArgsTuple(@typeInfo(Callback).pointer.child);
    const local_contract = @import("antfly_runtime_abi").native_abi.CallContract.of("catch_up_merge_receiver", Callback, Args, void);
    var provider_name_len: usize = 0;
    const provider_name = shard_adapter_test_callback_name(&provider_name_len);
    try std.testing.expectEqualStrings(@typeName(Callback), provider_name[0..provider_name_len]);
    var provider_contract: @import("antfly_runtime_abi").native_abi.CallContract = undefined;
    shard_adapter_test_call_contract(&provider_contract);
    try std.testing.expectEqualDeep(local_contract, provider_contract);
    const request: shard.TopologyReadRequest = .{ .transition_id = 9, .attempt_epoch = 3, .mode = .merge_copy_receipt };
    const action: @import("metadata/transition_actions.zig").TransitionAction = .{ .catch_up_merge_receiver = .{ .transition_id = 9, .donor_group_id = 17, .receiver_group_id = 18 } };
    const record: @import("metadata/transition_state.zig").MergeTransitionRecord = .{ .transition_id = 9, .donor_group_id = 17, .receiver_group_id = 18 };
    var different_ordinal = false;
    // A read-only catalog timeout must survive the independent archive's
    // error domain so callers can classify predecision availability safely.
    failure = errors.statusFromError(error.CatalogRoutingSnapshotTimeout);
    try std.testing.expectError(error.CatalogRoutingSnapshotTimeout, retained.topologyRead(std.testing.allocator, 17, "rows", request, .none));
    // Nonfinite numeric casts are definite PostgreSQL rejections, not an
    // unknown archive-local error or a retryable committed-log failure.
    failure = errors.statusFromError(error.SqlFeatureNotSupported);
    try std.testing.expectEqual(@backingInt(errors.Code.unsupported), failure.code);
    try std.testing.expectEqual(@backingInt(errors.Detail.sql_feature_not_supported), failure.detail);
    try std.testing.expectError(error.SqlFeatureNotSupported, adapter.execute(action));
    try std.testing.expectError(error.SqlFeatureNotSupported, retained.execute(action));
    try std.testing.expectError(error.SqlFeatureNotSupported, retained.topologyRead(std.testing.allocator, 17, "rows", request, .none));
    for ([_]anyerror{ error.TransitionOperationBusy, error.GroupLeaderUnavailable, error.ShardWorkChanged, error.MergeTransitionNotReady, error.MergeReceiverProjectionNotReady, error.MergeSourceProjectionNotReady, error.MergeSourceProjectionAdvanced, error.StorageBusy, error.OnlineSourcePinMissing, error.Canceled, error.RelationalRewriteTypeChange, error.RelationalRewriteColumnDrop, error.RelationalRewriteRequiresRelational, error.RelationalRewriteBudgetExceeded, error.RelationalExpressionOverflow, error.RelationalExpressionDivisionByZero, error.RelationalExpressionBudgetExceeded, error.InvalidRelationalExpressionInput, error.InvalidRelationalGeneratedValue, error.GeneratedColumnRewriteRequired }) |expected| {
        failure = errors.statusFromError(expected);
        different_ordinal = different_ordinal or shard_adapter_test_error_ordinal(failure) != @intFromError(expected);
        try std.testing.expectError(expected, adapter.execute(action));
        try std.testing.expectError(expected, retained.execute(action));
        try std.testing.expectError(expected, retained.topologyRead(std.testing.allocator, 17, "rows", request, .none));
        inline for (@typeInfo(@import("metadata/transition_actions.zig").TransitionAction).@"union".field_names, @typeInfo(@import("metadata/transition_actions.zig").TransitionAction).@"union".field_types) |reflected_name, field_type| {
            if (comptime !std.mem.eql(u8, reflected_name, "none")) {
                const op = @unionInit(@import("metadata/transition_actions.zig").TransitionAction, reflected_name, std.mem.zeroes(field_type));
                try std.testing.expectError(expected, adapter.execute(op));
            }
        }
        try std.testing.expectError(expected, adapter.observeMerge(record));
        try std.testing.expectError(expected, adapter.topologyRead(std.testing.allocator, 17, "rows", request, .none));
        const runtime = adapter.metadataRuntime();
        try std.testing.expectError(expected, runtime.execute(action));
        switch (expected) {
            error.RelationalRewriteTypeChange,
            error.RelationalRewriteColumnDrop,
            error.RelationalRewriteRequiresRelational,
            error.RelationalRewriteBudgetExceeded,
            error.RelationalExpressionOverflow,
            error.RelationalExpressionDivisionByZero,
            error.RelationalExpressionBudgetExceeded,
            error.InvalidRelationalExpressionInput,
            error.InvalidRelationalGeneratedValue,
            => try std.testing.expect(@import("api/restore_source_errors.zig").permanent(errors.errorFromStatus(failure))),
            else => {},
        }
    }
    // This assertion proves the test would not pass by accidentally relying
    // on equal compilation-local error integers in the two archives.
    try std.testing.expect(different_ordinal);
    failure = .ok;
    try adapter.execute(action);
    try retained.execute(action);
    inline for (@typeInfo(@import("metadata/transition_actions.zig").TransitionAction).@"union".field_names, @typeInfo(@import("metadata/transition_actions.zig").TransitionAction).@"union".field_types) |reflected_name, field_type| {
        if (comptime !std.mem.eql(u8, reflected_name, "none")) {
            const op = @unionInit(@import("metadata/transition_actions.zig").TransitionAction, reflected_name, std.mem.zeroes(field_type));
            try adapter.execute(op);
        }
    }
    const observed = try adapter.observeMerge(record);
    try std.testing.expect(observed.donor_local_leader);
    try std.testing.expect(!observed.receiver_local_leader);
    const payload = try adapter.topologyRead(std.testing.allocator, 17, "rows", request, .none);
    defer std.testing.allocator.free(payload);
    try std.testing.expectEqualStrings("{\"receipt\":\"owned payload\",\"index\":9007199254740993}", payload);
    var canceled: std.atomic.Value(bool) = .init(true);
    try std.testing.expectError(error.Canceled, adapter.topologyRead(std.testing.allocator, 17, "rows", request, .fromAtomic(&canceled)));
}

extern fn schema_preparation_test_provider(*@import("api/schema_validation/preparation.zig").Port, *errors.Status) callconv(.c) void;

test "shard adapter archive boundary schema preparation retains actual admission errors and validates owned responses" {
    const preparation = @import("api/schema_validation/preparation.zig");
    var failure: errors.Status = .ok;
    var port: preparation.Port = undefined;
    schema_preparation_test_provider(&port, &failure);
    const request: preparation.Request = .{
        .group_id = 17,
        .metadata_incarnation = @splat('a'),
        .id = @splat(1),
        .provisional_plan = @splat(2),
        .transition_id = 3,
        .namespace = .{ .table_id = 7, .shard_id = 17, .range_id = 19 },
        .before_schema = "{}",
        .after_schema = "{}",
        .selection = .{ .not_null = &.{"status"} },
    };
    try request.validate(17);
    var distinct = false;
    inline for (.{ error.CatalogPublicationFenceUnavailable, error.StoreRegistrationRequired, error.StoreRootEnrollmentChanged, error.SchemaValidationJobChanged, error.SchemaValidationRuntimeRecoveryRequired, error.SchemaValidationPreparationChanged, error.SchemaValidationInputsRequired, error.SchemaValidationNotReady, error.InvalidSchemaValidationJob, error.ResourceBudgetExceeded, error.Forbidden, error.Canceled, error.OutOfMemory }) |err| {
        failure = errors.statusFromError(err);
        try std.testing.expect(errors.errorHasStableDetail(err));
        distinct = distinct or shard_adapter_test_error_ordinal(failure) != @intFromError(err);
        try std.testing.expectError(err, port.prepare(std.testing.allocator, 17, "rows", request, .{ .schema_validation_authority = true }));
    }
    // Require independently numbered error sets so a raw Zig callback cannot
    // accidentally satisfy this regression through matching test ordinals.
    try std.testing.expect(distinct);
    failure = .ok;
    try std.testing.expectError(error.InvalidSchemaValidationJob, port.prepare(std.testing.allocator, 17, "rows", request, .{ .schema_validation_authority = true }));
}

/// Server fixtures retain this compilation root's source and type identity.
pub const local_test_sources = if (@import("builtin").is_test) @import("local_test_sources.zig") else struct {};

test "shard adapter archive boundary replicated route execution accepts and preserves the historical wire tag" {
    const local = @import("antfly_local_sources");
    const RouteExecution = local.metadata_catalog_route_contract.RouteExecution;
    const a = std.testing.allocator;
    const wire = "{\"raft\":{}}";
    const parsed = try std.json.parseFromSlice(RouteExecution, a, wire, .{});
    defer parsed.deinit();
    try std.testing.expect(parsed.value == .replicated);

    const value = try std.json.parseFromSlice(std.json.Value, a, wire, .{});
    defer value.deinit();
    try std.testing.expect((try RouteExecution.jsonParseFromValue(a, value.value, .{})) == .replicated);

    const ordinary = try std.json.Stringify.valueAlloc(a, parsed.value, .{});
    defer a.free(ordinary);
    try std.testing.expectEqualStrings(wire, ordinary);

    const Durable = struct {
        value: RouteExecution,
        pub fn jsonStringify(self: @This(), stream: anytype) !void {
            return local.storage_db_relational_integrity_json.write(self.value, stream);
        }
    };
    const durable = try std.json.Stringify.valueAlloc(a, Durable{ .value = parsed.value }, .{});
    defer a.free(durable);
    try std.testing.expectEqualStrings(wire, durable);
}
