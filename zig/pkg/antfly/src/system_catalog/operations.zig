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

//! Transport-independent system catalog admission, capability fencing, and
//! exact receipt completion. Logical and physical table identities are separate.
const GroupFloor = @import("../metadata/hybrid_proof.zig").GroupFloor;
const std = @import("std");
const domain = @import("antfly_local_sources").system_catalog_domain;
const storage = @import("../metadata/storage/apply_store.zig");
const protocol = @import("../metadata/topology_protocol.zig");
const ProofPolicy = @import("../metadata/hybrid_proof.zig").Policy;
const operation = @import("antfly_local_sources").api_operation;
const tables_api = @import("../api/tables.zig");
const indexes_api = @import("../api/indexes.zig");
const managed_embedder = @import("antfly_local_sources").inference_managed_embedder;
const table_manager = @import("../metadata/table_manager.zig");
const settings = @import("antfly_local_sources").system_catalog_settings;

pub const Request = domain.Request;

/// Negotiate the complete default-proof decoder before observing a binding.
/// Existing ordinary sequence reads do not need this additional capability.
fn readSqlSequenceSnapshot(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, request: @import("sequence_catalog.zig").SnapshotRequest) ![]u8 {
    if (!context.setting_admin) return error.Forbidden;
    try context.ensureActive();
    try request.validate();
    if (request.column_default != null or request.prepare_retirement) {
        if (request.prepare_retirement and !context.schema_validation_authority) return error.Forbidden;
        const readiness = try svc.ensureTableTopologyProtocolReadyWithContext(context, if (request.prepare_retirement) protocol.sql_sequence_retirement_version else protocol.sql_column_default_proof_version);
        try svc.ensureLinearizableReadWithContext(context);
        try svc.validateTableTopologyProtocolReadinessWithContext(context, readiness);
    } else {
        try svc.ensureLinearizableReadWithContext(context);
    }
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    const bytes = try store.sqlSequenceSnapshot(alloc, svc.metadata_group_id, request, context);
    errdefer alloc.free(bytes);
    try context.ensureActive();
    return bytes;
}

test "system catalog creation sources default proofs negotiate capability before snapshot reads" {
    const sequences = @import("sequence_catalog.zig");
    const Spy = struct {
        metadata_group_id: u64 = 41,
        default_mode: bool,
        retirement_mode: bool = false,
        allow_upgrade: bool = true,
        version: u16 = protocol.sql_column_default_proof_version - 1,
        phase: u8 = 0,
        reads: usize = 0,

        pub fn ensureTableTopologyProtocolReadyWithContext(self: *@This(), _: operation.RequestContext, minimum: u16) !bool {
            try std.testing.expect(self.default_mode or self.retirement_mode);
            try std.testing.expectEqual(@as(u8, 0), self.phase);
            try std.testing.expectEqual(if (self.retirement_mode) protocol.sql_sequence_retirement_version else protocol.sql_column_default_proof_version, minimum);
            self.phase = 1;
            if (!self.allow_upgrade) return error.TableTopologyProtocolUpgradeRequired;
            self.version = minimum;
            return true;
        }
        pub fn ensureLinearizableReadWithContext(self: *@This(), _: operation.RequestContext) !void {
            try std.testing.expectEqual(@as(u8, if (self.default_mode or self.retirement_mode) 1 else 0), self.phase);
            self.phase = 2;
        }
        pub fn validateTableTopologyProtocolReadinessWithContext(self: *@This(), _: operation.RequestContext, ready: bool) !void {
            try std.testing.expect(ready and (self.default_mode or self.retirement_mode));
            try std.testing.expectEqual(@as(u8, 2), self.phase);
            self.phase = 3;
        }
        pub fn projectedStore(self: *@This()) ?*@This() {
            return self;
        }
        pub fn sqlSequenceSnapshot(self: *@This(), a: std.mem.Allocator, group: u64, request: sequences.SnapshotRequest, _: operation.RequestContext) ![]u8 {
            try std.testing.expectEqual(self.metadata_group_id, group);
            try std.testing.expectEqual(self.default_mode, request.column_default != null);
            try std.testing.expectEqual(self.retirement_mode, request.prepare_retirement);
            try std.testing.expectEqual(@as(u8, if (self.default_mode or self.retirement_mode) 3 else 2), self.phase);
            if (self.default_mode) try std.testing.expectEqual(protocol.sql_column_default_proof_version, self.version);
            self.reads += 1;
            self.phase = 4;
            return a.dupe(u8, "{}");
        }
    };
    const a = std.testing.allocator;
    const context: operation.RequestContext = .{ .setting_admin = true };
    const request: sequences.SnapshotRequest = .{ .targets = &.{.{ .table = "counter" }}, .sequence_ids = &.{11}, .incarnation = @splat(1), .column_default = .{ .scope = .{ .table_id = 7, .storage_name = "table:7", .schema_version = 1 }, .column = "id" } };
    var upgraded: Spy = .{ .default_mode = true };
    const bytes = try readSqlSequenceSnapshot(&upgraded, a, context, request);
    defer a.free(bytes);
    try std.testing.expectEqual(@as(u8, 4), upgraded.phase);
    try std.testing.expectEqual(@as(usize, 1), upgraded.reads);
    var denied: Spy = .{ .default_mode = true, .allow_upgrade = false };
    try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, readSqlSequenceSnapshot(&denied, a, context, request));
    try std.testing.expectEqual(@as(usize, 0), denied.reads);
    var unauthenticated: Spy = .{ .default_mode = true };
    try std.testing.expectError(error.Forbidden, readSqlSequenceSnapshot(&unauthenticated, a, .{}, request));
    try std.testing.expectEqual(@as(u8, 0), unauthenticated.phase);
    var ordinary: Spy = .{ .default_mode = false };
    const ordinary_bytes = try readSqlSequenceSnapshot(&ordinary, a, context, .{ .targets = request.targets });
    defer a.free(ordinary_bytes);
    try std.testing.expectEqual(protocol.sql_column_default_proof_version - 1, ordinary.version);
    try std.testing.expectEqual(@as(usize, 1), ordinary.reads);
    const retirement_request: sequences.SnapshotRequest = .{ .targets = request.targets, .prepare_retirement = true };
    const retirement_context: operation.RequestContext = .{ .setting_admin = true, .schema_validation_authority = true };
    var retiring: Spy = .{ .default_mode = false, .retirement_mode = true };
    const retired_bytes = try readSqlSequenceSnapshot(&retiring, a, retirement_context, retirement_request);
    defer a.free(retired_bytes);
    try std.testing.expectEqual(@as(usize, 1), retiring.reads);
    var denied_retirement: Spy = .{ .default_mode = false, .retirement_mode = true, .allow_upgrade = false };
    try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, readSqlSequenceSnapshot(&denied_retirement, a, retirement_context, retirement_request));
    try std.testing.expectEqual(@as(usize, 0), denied_retirement.reads);
    var missing_authority: Spy = .{ .default_mode = false, .retirement_mode = true };
    try std.testing.expectError(error.Forbidden, readSqlSequenceSnapshot(&missing_authority, a, context, retirement_request));
    try std.testing.expectEqual(@as(u8, 0), missing_authority.phase);
}

/// One ordinary metadata proposal. The read-only preview is never returned
/// as the allocated identity; only its transactionally stored outcome is.
pub fn mutateSqlSequence(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, request: @import("sequence_catalog.zig").Mutation) ![]u8 {
    if (!context.setting_admin) return error.Forbidden;
    try context.ensureActive();
    try request.validate();
    try svc.ensureSqlSequenceDecoderReadyWithContext(context);
    const readiness = try svc.ensureTableTopologyProtocolReadyWithContext(context, protocol.sql_sequence_catalog_version);
    // Decoder activation can obtain an applied prefix for this request.
    // Bind preflight to that prefix or establish a fresh cut before reading.
    try @import("../metadata/service.zig").ensureCatalogMutationRead(svc, context);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    const preview = try store.sqlSequencePreflight(alloc, svc.metadata_group_id, request);
    if (preview == .rejected) return std.json.Stringify.valueAlloc(alloc, preview, .{});
    const bytes = try std.json.Stringify.valueAlloc(alloc, @import("sequence_catalog.zig").command(request), .{});
    defer alloc.free(bytes);
    if (bytes.len > domain.max_command_bytes) return error.CatalogCommandTooLarge;
    try context.ensureActive();
    // Object guards and the bounded admission window are checked again by
    // native apply. Network waits, preparation and encoding need no catalog
    // serialization; hold its gate only for capability validation/proposal.
    svc.lockCatalogMutation();
    var locked = true;
    defer if (locked) svc.unlockCatalogMutation();
    try svc.validateTableTopologyProtocolReadinessWithContext(context, readiness);
    try context.ensureActive();
    const receipt = try @import("../metadata/service.zig").proposeJournaledCatalogWithContext(svc, context, .{ .apply_system_catalog = bytes });
    svc.unlockCatalogMutation();
    locked = false;
    svc.waitForTransitionAppliedWithContext(receipt, context) catch return error.MetadataMutationOutcomeUnknown;
    const outcome = store.sqlSequenceOutcome(alloc, svc.metadata_group_id, request) catch return error.MetadataMutationOutcomeUnknown;
    return std.json.Stringify.valueAlloc(alloc, outcome, .{}) catch error.MetadataMutationOutcomeUnknown;
}

pub fn callQueryPopulationJob(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, request: @import("../metadata/query_population_job.zig").Request, jobs: ?@import("../metadata/query_population_job.zig").Port) ![]u8 {
    if (!context.setting_admin) return error.Forbidden;
    try request.validate(alloc);
    _ = try svc.ensureTableTopologyProtocolReadyWithContext(context, protocol.sql_population_coordinator_version);
    // No job has been dispatched while the catalog barrier is pending.
    // Keep execution outside the loop even if it returns the same error.
    var attempt: usize = 0;
    while (true) : (attempt += 1) {
        try context.ensureActive();
        svc.ensureLinearizableReadWithContext(context) catch |err| {
            if (err != error.MetadataSnapshotUnavailable or attempt >= 2) return err;
            continue;
        };
        break;
    }
    try context.ensureActive();
    const port = jobs orelse return error.AsyncRestoreUnavailable;
    return port.execute(port.ptr, alloc, context, request);
}

pub fn prepareSqlCatalog(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, request: @import("catalog_mutations.zig").Preparation) ![]u8 {
    if (!context.setting_admin) return error.Forbidden;
    if (std.mem.allEqual(u8, &request.nonce, 0)) return error.InvalidCatalogMutation;
    try request.requireCommandFence(context.sql_command_fence);
    // Capability observation cannot substitute for the durable apply barrier.
    // Complete this control transition before capturing the user's command.
    try @import("../metadata/service.zig").ensureSqlCatalogCapabilityWithContext(svc, context);
    if (request.security_label) |intent| {
        const version = @import("security_labels.zig").decoderVersion(std.mem.eql(u8, intent.provider orelse "", "selinux"));
        try @import("../metadata/service.zig").ensureSqlSecurityLabelCapabilityWithContext(svc, context, version);
        const readiness = try svc.ensureTableTopologyProtocolReadyWithContext(context, version);
        try svc.ensureLinearizableReadWithContext(context);
        try svc.validateTableTopologyProtocolReadinessWithContext(context, readiness);
        const store = svc.projectedStore() orelse return error.MissingMetadataStore;
        return store.prepareSqlSecurityLabel(alloc, svc.metadata_group_id, request);
    }
    if (request.view != null or request.relation != null) {
        try context.ensureActive();
        const readiness = try svc.ensureTableTopologyProtocolReadyWithContext(context, protocol.sql_catalog_journal_version);
        try svc.ensureLinearizableReadWithContext(context);
        try svc.validateTableTopologyProtocolReadinessWithContext(context, readiness);
        const store = svc.projectedStore() orelse return error.MissingMetadataStore;
        return if (request.relation != null) @import("relations.zig").prepare(alloc, store, svc.metadata_group_id, request) else @import("catalog_mutations.zig").prepareView(alloc, store, svc.metadata_group_id, request);
    }
    if (request.request.mutation.kind == .subscription) {
        var scratch = std.heap.ArenaAllocator.init(alloc);
        defer scratch.deinit();
        const features = try @import("replication/logical_replication.zig").subscriptionFeatures(scratch.allocator(), request.request.mutation);
        const version = features.decoderVersion();
        try @import("../metadata/service.zig").ensureSqlReplicationCatalogCapabilityWithContext(svc, context, version);
        const readiness = try svc.ensureTableTopologyProtocolReadyWithContext(context, version);
        try svc.ensureLinearizableReadWithContext(context);
        try svc.validateTableTopologyProtocolReadinessWithContext(context, readiness);
        const store = svc.projectedStore() orelse return error.MissingMetadataStore;
        return @import("catalog_mutations.zig").prepareSubscriptionDdl(alloc, store, svc.metadata_group_id, request);
    }
    if (request.request.mutation.kind == .collation) {
        try @import("../metadata/service.zig").ensureSqlCollationCapabilityWithContext(svc, context);
        const readiness = try svc.ensureTableTopologyProtocolReadyWithContext(context, protocol.sql_collation_catalog_version);
        try svc.ensureLinearizableReadWithContext(context);
        try svc.validateTableTopologyProtocolReadinessWithContext(context, readiness);
        const store = svc.projectedStore() orelse return error.MissingMetadataStore;
        return @import("catalog_mutations.zig").prepareCollation(alloc, store, svc.metadata_group_id, request);
    }
    return mutateOrPrepare(svc, alloc, context, request.request, request);
}

pub fn mutateSqlCatalog(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, command: storage.SystemCatalogCommand) ![]u8 {
    const catalog = @import("catalog_mutations.zig");
    if (!context.setting_admin) return error.Forbidden;
    try context.ensureActive();
    try catalog.validate(command);
    try @import("../metadata/service.zig").ensureSqlCatalogCapabilityWithContext(svc, context);
    const label_version = if (command.sql_security_label) |label| @import("security_labels.zig").decoderVersion(label.selinux_approval != null) else null;
    if (label_version) |version| try @import("../metadata/service.zig").ensureSqlSecurityLabelCapabilityWithContext(svc, context, version);
    if (command.sql_collation_ddl != null) try @import("../metadata/service.zig").ensureSqlCollationCapabilityWithContext(svc, context);
    if (command.sql_subscription_ddl != null) {
        var scratch = std.heap.ArenaAllocator.init(alloc);
        defer scratch.deinit();
        const features = try @import("replication/logical_replication.zig").subscriptionFeatures(scratch.allocator(), command.mutation);
        const ddl = command.sql_subscription_ddl.?;
        if (ddl.subscription_apply != features.apply or ddl.subscription_credential_issuer != features.credential_issuer)
            return error.InvalidCatalogMutation;
        try @import("../metadata/service.zig").ensureSqlReplicationCatalogCapabilityWithContext(svc, context, catalog.subscriptionDecoderVersion(command));
    }
    if (command.sql_publication_ddl != null) try @import("../metadata/service.zig").ensureSqlPublicationCaptureCapabilityWithContext(svc, context);
    const readiness = try svc.ensureTableTopologyProtocolReadyWithContext(context, if (command.sql_publication_ddl != null) protocol.sql_publication_capture_version else if (command.sql_subscription_ddl != null) catalog.subscriptionDecoderVersion(command) else if (command.sql_collation_ddl != null) protocol.sql_collation_catalog_version else label_version orelse protocol.sql_catalog_journal_version);
    try @import("../metadata/service.zig").ensureCatalogMutationRead(svc, context);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    const observation = try catalog.observation(alloc, command);
    const previous = try store.sqlCatalogOutcome(alloc, svc.metadata_group_id, observation);
    defer alloc.free(previous);
    if (!std.mem.eql(u8, previous, "null")) return alloc.dupe(u8, previous);
    const bytes = try std.json.Stringify.valueAlloc(alloc, command, .{});
    defer alloc.free(bytes);
    if (bytes.len > domain.max_command_bytes) return error.CatalogCommandTooLarge;
    svc.lockCatalogMutation();
    var locked = true;
    defer if (locked) svc.unlockCatalogMutation();
    try svc.validateTableTopologyProtocolReadinessWithContext(context, readiness);
    try preflightPublicationEnrollment(store, alloc, svc.metadata_group_id, command);
    try context.ensureActive();
    const receipt = try @import("../metadata/service.zig").proposeJournaledCatalogWithContext(svc, context, .{ .apply_system_catalog = bytes });
    svc.unlockCatalogMutation();
    locked = false;
    svc.waitForTransitionAppliedWithContext(receipt, context) catch return error.MetadataMutationOutcomeUnknown;
    const result = store.sqlCatalogOutcome(alloc, svc.metadata_group_id, observation) catch return error.MetadataMutationOutcomeUnknown;
    if (std.mem.eql(u8, result, "null")) {
        alloc.free(result);
        return error.MetadataMutationOutcomeUnknown;
    }
    return result;
}

pub fn preflightPublicationEnrollment(store: anytype, alloc: std.mem.Allocator, group: u64, command: storage.SystemCatalogCommand) !void {
    if (command.sql_publication_ddl == null) return;
    const preview = store.prepareSystemCatalogResult(alloc, group, command) catch |err| switch (err) {
        // The reducer retains the nonce outcome for a stale catalog cut.
        error.CatalogGenerationChanged => return,
        else => return err,
    };
    alloc.free(preview);
}

pub fn mutateSqlNativeIndex(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, request: @import("native_indexes.zig").Mutation) ![]u8 {
    const routines = @import("native_indexes.zig");
    if (!context.setting_admin) return error.Forbidden;
    try context.ensureActive();
    try request.validate();
    const required = protocol.sql_gin_index_version;
    try @import("../metadata/service.zig").ensureSqlNativeIndexNamespaceCapabilityWithContext(svc, context);
    const readiness = try svc.ensureTableTopologyProtocolReadyWithContext(context, required);
    try @import("../metadata/service.zig").ensureCatalogMutationRead(svc, context);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    const command = routines.command(request);
    if (store.prepareSystemCatalogResult(alloc, svc.metadata_group_id, command)) |preview| {
        alloc.free(preview);
    } else |err| {
        // Accepted semantic failures need the same retained nonce outcome as
        // success. Only invalid envelopes/capability/IO failures stop admission.
        if (routines.Outcome.fromError(err) == null) return err;
    }
    const observation = try routines.observation(alloc, request);
    const previous = try store.sqlNativeIndexOutcome(alloc, svc.metadata_group_id, observation);
    defer alloc.free(previous);
    if (!std.mem.eql(u8, previous, "null")) return alloc.dupe(u8, previous);
    const bytes = try std.json.Stringify.valueAlloc(alloc, command, .{});
    defer alloc.free(bytes);
    if (bytes.len > domain.max_command_bytes) return error.CatalogCommandTooLarge;
    try context.ensureActive();
    svc.lockCatalogMutation();
    var locked = true;
    defer if (locked) svc.unlockCatalogMutation();
    try svc.validateTableTopologyProtocolReadinessWithContext(context, readiness);
    try context.ensureActive();
    const receipt = try @import("../metadata/service.zig").proposeJournaledCatalogWithContext(svc, context, .{ .apply_system_catalog = bytes });
    svc.unlockCatalogMutation();
    locked = false;
    svc.waitForTransitionAppliedWithContext(receipt, context) catch return error.MetadataMutationOutcomeUnknown;
    const outcome = store.sqlNativeIndexOutcome(alloc, svc.metadata_group_id, observation) catch return error.MetadataMutationOutcomeUnknown;
    if (std.mem.eql(u8, outcome, "null")) {
        alloc.free(outcome);
        return error.MetadataMutationOutcomeUnknown;
    }
    return outcome;
}

pub fn mutateSqlExtension(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, request: @import("sql_extensions.zig").Mutation) ![]u8 {
    const routines = @import("sql_extensions.zig");
    if (!context.setting_admin) return error.Forbidden;
    try context.ensureActive();
    try request.validate();
    try @import("../metadata/service.zig").ensureSqlExtensionCapabilityWithContext(svc, context);
    const required = protocol.sql_extension_version;
    const readiness = try svc.ensureTableTopologyProtocolReadyWithContext(context, required);
    try @import("../metadata/service.zig").ensureCatalogMutationRead(svc, context);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    const command = routines.command(request);
    if (store.prepareSystemCatalogResult(alloc, svc.metadata_group_id, command)) |preview| {
        alloc.free(preview);
    } else |err| {
        // Accepted semantic failures need the same retained nonce outcome as
        // success. Only invalid envelopes/capability/IO failures stop admission.
        if (routines.Outcome.fromError(err) == null) return err;
    }
    const observation = try routines.observation(alloc, request);
    const previous = try store.sqlExtensionOutcome(alloc, svc.metadata_group_id, observation);
    defer alloc.free(previous);
    if (!std.mem.eql(u8, previous, "null")) return alloc.dupe(u8, previous);
    const bytes = try std.json.Stringify.valueAlloc(alloc, command, .{});
    defer alloc.free(bytes);
    if (bytes.len > domain.max_command_bytes) return error.CatalogCommandTooLarge;
    try context.ensureActive();
    svc.lockCatalogMutation();
    var locked = true;
    defer if (locked) svc.unlockCatalogMutation();
    try svc.validateTableTopologyProtocolReadinessWithContext(context, readiness);
    try context.ensureActive();
    const receipt = try @import("../metadata/service.zig").proposeJournaledCatalogWithContext(svc, context, .{ .apply_system_catalog = bytes });
    svc.unlockCatalogMutation();
    locked = false;
    svc.waitForTransitionAppliedWithContext(receipt, context) catch return error.MetadataMutationOutcomeUnknown;
    const outcome = store.sqlExtensionOutcome(alloc, svc.metadata_group_id, observation) catch return error.MetadataMutationOutcomeUnknown;
    if (std.mem.eql(u8, outcome, "null")) {
        alloc.free(outcome);
        return error.MetadataMutationOutcomeUnknown;
    }
    return outcome;
}

pub fn mutateSqlRoutine(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, request: @import("routines.zig").Mutation) ![]u8 {
    const routines = @import("routines.zig");
    if (!context.setting_admin) return error.Forbidden;
    try context.ensureActive();
    try request.validate();
    const required = routines.decoderVersion(request);
    if (required == protocol.sql_trigger_function_version) try @import("../metadata/service.zig").ensureSqlTriggerFunctionCapabilityWithContext(svc, context) else try @import("../metadata/service.zig").ensureSqlRoutineCapabilityWithContext(svc, context);
    const readiness = try svc.ensureTableTopologyProtocolReadyWithContext(context, required);
    try @import("../metadata/service.zig").ensureCatalogMutationRead(svc, context);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    const command = routines.command(request);
    if (store.prepareSystemCatalogResult(alloc, svc.metadata_group_id, command)) |preview| {
        alloc.free(preview);
    } else |err| {
        // Accepted semantic failures need the same retained nonce outcome as
        // success. Only invalid envelopes/capability/IO failures stop admission.
        if (routines.Outcome.fromError(err) == null) return err;
    }
    const observation = try routines.observation(alloc, request);
    const previous = try store.sqlRoutineOutcome(alloc, svc.metadata_group_id, observation);
    defer alloc.free(previous);
    if (!std.mem.eql(u8, previous, "null")) return alloc.dupe(u8, previous);
    const bytes = try std.json.Stringify.valueAlloc(alloc, command, .{});
    defer alloc.free(bytes);
    if (bytes.len > domain.max_command_bytes) return error.CatalogCommandTooLarge;
    try context.ensureActive();
    svc.lockCatalogMutation();
    var locked = true;
    defer if (locked) svc.unlockCatalogMutation();
    try svc.validateTableTopologyProtocolReadinessWithContext(context, readiness);
    try context.ensureActive();
    const receipt = try @import("../metadata/service.zig").proposeJournaledCatalogWithContext(svc, context, .{ .apply_system_catalog = bytes });
    svc.unlockCatalogMutation();
    locked = false;
    svc.waitForTransitionAppliedWithContext(receipt, context) catch return error.MetadataMutationOutcomeUnknown;
    const outcome = store.sqlRoutineOutcome(alloc, svc.metadata_group_id, observation) catch return error.MetadataMutationOutcomeUnknown;
    if (std.mem.eql(u8, outcome, "null")) {
        alloc.free(outcome);
        return error.MetadataMutationOutcomeUnknown;
    }
    return outcome;
}

pub fn mutateSqlLocks(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, request: @import("lock_authority.zig").Request) ![]u8 {
    const types = @import("lock_authority.zig");
    if (!context.setting_admin) return error.Forbidden;
    // Reclamation is scheduled from a catalog observation. Public lock
    // calls cannot synthesize the private authority that guarded that scan.
    if (request.operation == .notification_gc and context.metadata_work == null) return error.NotLeader;
    try context.ensureActive();
    try request.validate();
    if (request.standalone) return error.InvalidCatalogMutation;
    const readiness = try svc.ensureTableTopologyProtocolReadyWithContext(context, request.requiredDecoderVersion());
    try svc.ensureLinearizableReadWithContext(context);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    const previous = try store.sqlLockOutcome(alloc, svc.metadata_group_id, request);
    defer alloc.free(previous);
    if (!std.mem.eql(u8, previous, "null")) return alloc.dupe(u8, previous);
    const bytes = try std.json.Stringify.valueAlloc(alloc, request, .{});
    defer alloc.free(bytes);
    if (bytes.len > types.max_bytes) return error.CatalogCommandTooLarge;
    svc.lockCatalogMutation();
    var locked = true;
    defer if (locked) svc.unlockCatalogMutation();
    try svc.validateTableTopologyProtocolReadinessWithContext(context, readiness);
    try context.ensureActive();
    // Every catalog worker carries its original assignment through admission,
    // including lock expiry and scope retirement.
    const receipt = try @import("../metadata/service.zig").proposeCatalogWithContext(svc, context, .{ .apply_sql_lock_scope = bytes });
    svc.unlockCatalogMutation();
    locked = false;
    svc.waitForTransitionAppliedWithContext(receipt, context) catch return error.MetadataMutationOutcomeUnknown;
    const outcome = store.sqlLockOutcome(alloc, svc.metadata_group_id, request) catch return error.MetadataMutationOutcomeUnknown;
    if (std.mem.eql(u8, outcome, "null")) {
        alloc.free(outcome);
        return error.MetadataMutationOutcomeUnknown;
    }
    return outcome;
}

pub fn callSqlLockAuthority(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, input: @import("server_call.zig").Call) ![]u8 {
    if (!context.setting_admin) return error.Forbidden;
    try context.ensureActive();
    return switch (input) {
        .sql_lock_mutate => |request| mutateSqlLocks(svc, alloc, context, request),
        .sql_lock_read => |request| blk: {
            const readiness = try svc.ensureTableTopologyProtocolReadyWithContext(context, request.requiredDecoderVersion());
            try svc.ensureLinearizableReadWithContext(context);
            try svc.validateTableTopologyProtocolReadinessWithContext(context, readiness);
            const store = svc.projectedStore() orelse return error.MissingMetadataStore;
            break :blk store.sqlLockRead(alloc, svc.metadata_group_id, request, context);
        },
        .sql_lock_outcome => |request| blk: {
            try svc.ensureLinearizableReadWithContext(context);
            const store = svc.projectedStore() orelse return error.MissingMetadataStore;
            break :blk store.sqlLockOutcome(alloc, svc.metadata_group_id, request);
        },
        else => unreachable,
    };
}

/// Preparation reads the projected catalog only. QuePaxa can serve it
/// against an already activated roster without admitting new mutations.
pub fn prepareQueryPopulation(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, request: @import("../metadata/relation_create.zig").Request, comptime decoder: enum { activate, require_active }) ![]u8 {
    if (!context.setting_admin) return error.Forbidden;
    try context.ensureActive();
    const private = request.sql_generation != null;
    const version = if (private) protocol.sql_catalog_atomic_admission_version else if (request.expected_view != null) protocol.sql_materialized_refresh_version else if (request.materialized_view) protocol.sql_materialized_view_version else protocol.sql_population_version;
    if (decoder == .activate) {
        try @import("../metadata/service.zig").ensureDurableDecoderActivation(svc, context, version);
        if (!private) _ = try svc.ensureTableTopologyProtocolReadyWithContext(context, version);
    }
    try svc.ensureLinearizableReadWithContext(context);
    if (decoder == .require_active) try svc.requirePopulationDecoder(context, version);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    const bytes = try store.prepareRelationCreateJsonWithContext(alloc, svc.metadata_group_id, request, if (private) .sql_generation else .query_population, context);
    errdefer alloc.free(bytes);
    try context.ensureActive();
    return bytes;
}

test "system catalog creation sources population preparation checks authority and existing decoder before projection" {
    const creation = @import("../metadata/relation_create.zig");
    const Spy = struct {
        metadata_group_id: u64 = 41,
        reads: usize = 0,
        projections: usize = 0,
        active: u16 = 0,

        pub fn ensureLinearizableReadWithContext(self: *@This(), _: operation.RequestContext) !void {
            self.reads += 1;
        }
        pub fn requirePopulationDecoder(self: *@This(), _: operation.RequestContext, version: u16) !void {
            try std.testing.expect(self.reads != 0);
            if (self.active != version) return error.TableTopologyProtocolUpgradeRequired;
        }
        pub fn projectedStore(self: *@This()) ?*@This() {
            return self;
        }
        pub fn prepareRelationCreateJsonWithContext(self: *@This(), a: std.mem.Allocator, group: u64, request: creation.Request, purpose: creation.Purpose, _: operation.RequestContext) ![]u8 {
            try std.testing.expectEqual(self.metadata_group_id, group);
            try std.testing.expectEqual(request.sql_generation != null, purpose == .sql_generation);
            self.projections += 1;
            return a.dupe(u8, "{}");
        }
    };
    const a = std.testing.allocator;
    var svc: Spy = .{};
    var request: creation.Request = .{ .namespace_id = 2, .logical_name = "projection", .physical_name = "table:11111111111111111111111111111111", .candidate = .{ .table_id = 0, .name = "", .schema_json = "{}" } };
    const admin: operation.RequestContext = .{ .setting_admin = true };
    try std.testing.expectError(error.Forbidden, prepareQueryPopulation(&svc, a, .{}, request, .require_active));
    try std.testing.expectEqual(@as(usize, 0), svc.reads);
    try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, prepareQueryPopulation(&svc, a, admin, request, .require_active));
    try std.testing.expectEqual(@as(usize, 0), svc.projections);
    svc.active = protocol.sql_population_version;
    a.free(try prepareQueryPopulation(&svc, a, admin, request, .require_active));
    request.materialized_view = true;
    svc.active = protocol.sql_materialized_view_version;
    a.free(try prepareQueryPopulation(&svc, a, admin, request, .require_active));
    request.materialized_view = false;
    request.sql_generation = std.mem.zeroes(creation.GenerationScope);
    try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, prepareQueryPopulation(&svc, a, admin, request, .require_active));
    svc.active = protocol.sql_catalog_atomic_admission_version;
    a.free(try prepareQueryPopulation(&svc, a, admin, request, .require_active));
    try std.testing.expectEqual(@as(usize, 5), svc.reads);
    try std.testing.expectEqual(@as(usize, 3), svc.projections);
}

pub fn sqlPopulationLineage(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, request: @import("server_call.zig").SqlPopulationLineageRequest) ![]u8 {
    if (!context.setting_admin) return error.Forbidden;
    try context.ensureActive();
    try svc.ensureLinearizableReadWithContext(context);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    const bytes = try store.sqlPopulationLineage(alloc, svc.metadata_group_id, request);
    errdefer alloc.free(bytes);
    try context.ensureActive();
    return bytes;
}

pub fn sqlSnapshotCohort(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, request: @import("server_call.zig").SqlSnapshotCohortRequest) ![]u8 {
    if (request.owner != null and !context.setting_admin) return error.Forbidden;
    try context.ensureActive();
    try svc.ensureLinearizableReadWithContext(context);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    const bytes = try store.sqlSnapshotCohort(alloc, svc.metadata_group_id, request);
    errdefer alloc.free(bytes);
    try context.ensureActive();
    return bytes;
}

pub fn sqlPublicationCaptureWork(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, request: @import("replication/installation.zig").WorkRequest) ![]u8 {
    try context.ensureActive();
    if (!context.setting_admin) return error.Forbidden;
    try svc.ensureLinearizableReadWithContext(context);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    return store.sqlPublicationCaptureWork(alloc, svc.metadata_group_id, request, context);
}

/// Private relation generations use the same admission and receipt checks
/// regardless of which consensus backend owns the catalog.
pub fn callSqlRestore(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, input: @import("server_call.zig").Call) ![]u8 {
    if (!context.setting_admin) return error.Forbidden;
    const control = @import("../metadata/restore_coordinator_control.zig");
    const service = @import("../metadata/service.zig");
    switch (input) {
        .sql_restore_progress => |command| {
            try service.ensureCatalogRestoreDecoderWithContext(svc, context, command.action);
            try control.acceptCatalogProgress(svc, alloc, command, context);
            return alloc.dupe(u8, "true");
        },
        .sql_restore_reserve => |request| {
            try service.ensureCatalogRestoreDecoderWithContext(svc, context, null);
            var job = try control.reserveCatalog(svc, alloc, request.plan, request.participant, context);
            defer job.deinit();
            return std.json.Stringify.valueAlloc(alloc, job.value, .{});
        },
        else => return error.UnsupportedOperation,
    }
}

pub fn callSqlPrepared(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, input: @import("server_call.zig").Call) ![]u8 {
    return switch (input) {
        .sql_prepared_mutate => |request| mutateSqlPrepared(svc, alloc, context, request),
        .sql_prepared_read => |request| blk: {
            if (!context.setting_admin) return error.Forbidden;
            try context.ensureActive();
            try request.validate();
            try svc.ensureLinearizableReadWithContext(context);
            const store = svc.projectedStore() orelse return error.MissingMetadataStore;
            break :blk store.sqlPreparedRead(alloc, svc.metadata_group_id, request, context);
        },
        .sql_prepared_outcome => |request| blk: {
            if (!context.setting_admin) return error.Forbidden;
            try context.ensureActive();
            try request.validate();
            try svc.ensureLinearizableReadWithContext(context);
            const store = svc.projectedStore() orelse return error.MissingMetadataStore;
            break :blk store.sqlPreparedOutcome(alloc, svc.metadata_group_id, request);
        },
        else => error.UnsupportedOperation,
    };
}

pub fn mutateSqlPrepared(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, request: @import("prepared_transactions.zig").Mutation) ![]u8 {
    const types = @import("prepared_transactions.zig");
    if (!context.setting_admin) return error.Forbidden;
    try context.ensureActive();
    try request.validate();
    if (request.standalone) return error.InvalidCatalogMutation;
    const required = try @import("../metadata/service.zig").ensureSqlPreparedPublicationCapabilityWithContext(svc, context, request);
    const readiness = try svc.ensureTableTopologyProtocolReadyWithContext(context, required);
    try @import("../metadata/service.zig").ensureCatalogMutationRead(svc, context);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    const previous = try store.sqlPreparedOutcome(alloc, svc.metadata_group_id, request);
    defer alloc.free(previous);
    if (!std.mem.eql(u8, previous, "null")) return alloc.dupe(u8, previous);
    const preview = try store.prepareSqlPreparedTransaction(alloc, svc.metadata_group_id, request);
    alloc.free(preview);
    const bytes = try std.json.Stringify.valueAlloc(alloc, request, .{});
    defer alloc.free(bytes);
    if (bytes.len > types.mutationByteLimit(request)) return error.CatalogCommandTooLarge;
    try context.ensureActive();
    svc.lockCatalogMutation();
    var locked = true;
    defer if (locked) svc.unlockCatalogMutation();
    try svc.validateTableTopologyProtocolReadinessWithContext(context, readiness);
    try context.ensureActive();
    if (request.operation == .admit) try (try request.operation.admit.identity.owner(alloc)).requireFreshVoteAt(@import("antfly_platform").clock.Clock.real().nowRealtimeNs());
    if (request.operation == .replication_admit)
        try (try request.operation.replication_admit.input.identity.owner(alloc)).requireFreshVoteAt(@import("antfly_platform").clock.Clock.real().nowRealtimeNs());
    const receipt = try @import("../metadata/service.zig").proposeCatalogWithContext(svc, context, .{ .apply_sql_prepared_transaction = bytes });
    svc.unlockCatalogMutation();
    locked = false;
    svc.waitForTransitionAppliedWithContext(receipt, context) catch return error.MetadataMutationOutcomeUnknown;
    const outcome = store.sqlPreparedOutcome(alloc, svc.metadata_group_id, request) catch return error.MetadataMutationOutcomeUnknown;
    if (std.mem.eql(u8, outcome, "null")) {
        alloc.free(outcome);
        return error.MetadataMutationOutcomeUnknown;
    }
    return outcome;
}

pub fn mutateSqlAuthorization(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, request: @import("authorization.zig").Mutation) ![]u8 {
    const types = @import("authorization.zig");
    if (!context.setting_admin) return error.Forbidden;
    try context.ensureActive();
    try request.validate();
    try @import("../metadata/service.zig").ensureSqlAuthorizationCapabilityWithContext(svc, context);
    const readiness = try svc.ensureTableTopologyProtocolReadyWithContext(context, protocol.sql_authorization_version);
    try @import("../metadata/service.zig").ensureCatalogMutationRead(svc, context);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    const command = types.command(request);
    if (store.prepareSystemCatalogResult(alloc, svc.metadata_group_id, command)) |preview| {
        alloc.free(preview);
    } else |err| {
        // Accepted semantic failures need the same retained nonce outcome as
        // success. Only invalid envelopes/capability/IO failures stop admission.
        if (types.outcomes.Outcome.fromError(err) == null) return err;
    }
    const observation = try types.observation(alloc, request);
    const previous = try store.sqlAuthorizationOutcome(alloc, svc.metadata_group_id, observation);
    defer alloc.free(previous);
    if (!std.mem.eql(u8, previous, "null")) return alloc.dupe(u8, previous);
    const bytes = try std.json.Stringify.valueAlloc(alloc, command, .{});
    defer alloc.free(bytes);
    if (bytes.len > domain.max_command_bytes) return error.CatalogCommandTooLarge;
    try context.ensureActive();
    svc.lockCatalogMutation();
    var locked = true;
    defer if (locked) svc.unlockCatalogMutation();
    try svc.validateTableTopologyProtocolReadinessWithContext(context, readiness);
    try context.ensureActive();
    const receipt = try @import("../metadata/service.zig").proposeJournaledCatalogWithContext(svc, context, .{ .apply_system_catalog = bytes });
    svc.unlockCatalogMutation();
    locked = false;
    svc.waitForTransitionAppliedWithContext(receipt, context) catch return error.MetadataMutationOutcomeUnknown;
    const outcome = store.sqlAuthorizationOutcome(alloc, svc.metadata_group_id, observation) catch return error.MetadataMutationOutcomeUnknown;
    if (std.mem.eql(u8, outcome, "null")) {
        alloc.free(outcome);
        return error.MetadataMutationOutcomeUnknown;
    }
    return outcome;
}

pub fn mutateSqlType(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, request: @import("named_types.zig").Mutation) ![]u8 {
    const types = @import("named_types.zig");
    if (!context.setting_admin) return error.Forbidden;
    try context.ensureActive();
    try request.validate();
    if (request.operation == .set_domain_not_null)
        try @import("../metadata/service.zig").ensureSqlDomainEpochCapabilityWithContext(svc, context)
    else if (request.operation == .create_domain)
        try @import("../metadata/service.zig").ensureSqlDomainCapabilityWithContext(svc, context)
    else if (request.operation == .comment)
        try @import("../metadata/service.zig").ensureSqlTypeCommentCapabilityWithContext(svc, context)
    else
        try @import("../metadata/service.zig").ensureSqlTypeCapabilityWithContext(svc, context);
    const readiness = try svc.ensureTableTopologyProtocolReadyWithContext(context, if (request.operation == .set_domain_not_null) protocol.sql_domain_epoch_version else if (request.operation == .create_domain) protocol.sql_domain_version else if (request.operation == .comment) protocol.sql_type_comment_version else protocol.sql_type_version);
    try @import("../metadata/service.zig").ensureCatalogMutationRead(svc, context);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    const command = types.command(request);
    if (store.prepareSystemCatalogResult(alloc, svc.metadata_group_id, command)) |preview| {
        alloc.free(preview);
    } else |err| {
        // Accepted semantic failures need the same retained nonce outcome as
        // success. Only invalid envelopes/capability/IO failures stop admission.
        if (types.Outcome.fromError(err) == null) return err;
    }
    const observation = try types.observation(alloc, request);
    const previous = try store.sqlTypeOutcome(alloc, svc.metadata_group_id, observation);
    defer alloc.free(previous);
    if (!std.mem.eql(u8, previous, "null")) return alloc.dupe(u8, previous);
    const bytes = try std.json.Stringify.valueAlloc(alloc, command, .{});
    defer alloc.free(bytes);
    if (bytes.len > domain.max_command_bytes) return error.CatalogCommandTooLarge;
    try context.ensureActive();
    svc.lockCatalogMutation();
    var locked = true;
    defer if (locked) svc.unlockCatalogMutation();
    try svc.validateTableTopologyProtocolReadinessWithContext(context, readiness);
    try context.ensureActive();
    const receipt = try @import("../metadata/service.zig").proposeJournaledCatalogWithContext(svc, context, .{ .apply_system_catalog = bytes });
    svc.unlockCatalogMutation();
    locked = false;
    svc.waitForTransitionAppliedWithContext(receipt, context) catch return error.MetadataMutationOutcomeUnknown;
    const outcome = store.sqlTypeOutcome(alloc, svc.metadata_group_id, observation) catch return error.MetadataMutationOutcomeUnknown;
    if (std.mem.eql(u8, outcome, "null")) {
        alloc.free(outcome);
        return error.MetadataMutationOutcomeUnknown;
    }
    return outcome;
}

pub fn mutateSqlCast(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, request: @import("casts.zig").Mutation) ![]u8 {
    const casts = @import("casts.zig");
    if (!context.setting_admin) return error.Forbidden;
    try context.ensureActive();
    try request.validate();
    try @import("../metadata/service.zig").ensureSqlCastCapabilityWithContext(svc, context);
    const readiness = try svc.ensureTableTopologyProtocolReadyWithContext(context, protocol.sql_cast_version);
    try @import("../metadata/service.zig").ensureCatalogMutationRead(svc, context);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    const command = try casts.command(alloc, request);
    if (store.prepareSystemCatalogResult(alloc, svc.metadata_group_id, command)) |preview| {
        alloc.free(preview);
    } else |err| {
        // Accepted semantic failures need the same retained nonce outcome as
        // success. Only invalid envelopes/capability/IO failures stop admission.
        if (casts.Outcome.fromError(err) == null) return err;
    }
    const observation = try casts.observation(alloc, request);
    const previous = try store.sqlCastOutcome(alloc, svc.metadata_group_id, observation);
    defer alloc.free(previous);
    if (!std.mem.eql(u8, previous, "null")) return alloc.dupe(u8, previous);
    const bytes = try std.json.Stringify.valueAlloc(alloc, command, .{});
    defer alloc.free(bytes);
    if (bytes.len > domain.max_command_bytes) return error.CatalogCommandTooLarge;
    try context.ensureActive();
    svc.lockCatalogMutation();
    var locked = true;
    defer if (locked) svc.unlockCatalogMutation();
    try svc.validateTableTopologyProtocolReadinessWithContext(context, readiness);
    try context.ensureActive();
    const receipt = try @import("../metadata/service.zig").proposeJournaledCatalogWithContext(svc, context, .{ .apply_system_catalog = bytes });
    svc.unlockCatalogMutation();
    locked = false;
    svc.waitForTransitionAppliedWithContext(receipt, context) catch return error.MetadataMutationOutcomeUnknown;
    const outcome = store.sqlCastOutcome(alloc, svc.metadata_group_id, observation) catch return error.MetadataMutationOutcomeUnknown;
    if (std.mem.eql(u8, outcome, "null")) {
        alloc.free(outcome);
        return error.MetadataMutationOutcomeUnknown;
    }
    return outcome;
}

pub fn mutateSqlSequenceCounter(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, request: @import("sequence_catalog.zig").CounterRequest) ![]u8 {
    const sequence = @import("sequence_catalog.zig");
    if (!context.setting_admin) return error.Forbidden;
    try context.ensureActive();
    try request.validate();
    try svc.ensureSqlSequenceDecoderReadyWithContext(context);
    const readiness = try svc.ensureTableTopologyProtocolReadyWithContext(context, if (request.request.command_fence != null) protocol.sql_command_fence_version else protocol.sql_sequence_catalog_version);
    try @import("../metadata/service.zig").ensureCatalogMutationRead(svc, context);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    switch (try store.sqlSequenceCounterPreflight(alloc, svc.metadata_group_id, request)) {
        .unknown => return error.MetadataMutationOutcomeUnknown,
        .applied => |value| return std.json.Stringify.valueAlloc(alloc, sequence.CounterOutcome{ .success = value }, .{}) catch error.MetadataMutationOutcomeUnknown,
        .rejected => |value| return std.json.Stringify.valueAlloc(alloc, sequence.CounterOutcome{ .rejected = value }, .{}),
        .ready => {},
    }
    const bytes = try std.json.Stringify.valueAlloc(alloc, request, .{});
    defer alloc.free(bytes);
    if (bytes.len > domain.max_command_bytes) return error.CatalogCommandTooLarge;
    try context.ensureActive();
    svc.lockCatalogMutation();
    var locked = true;
    defer if (locked) svc.unlockCatalogMutation();
    try svc.validateTableTopologyProtocolReadinessWithContext(context, readiness);
    try context.ensureActive();
    const receipt = try @import("../metadata/service.zig").proposeJournaledCatalogWithContext(svc, context, .{ .apply_sql_sequence_counter = bytes });
    svc.unlockCatalogMutation();
    locked = false;
    svc.waitForTransitionAppliedWithContext(receipt, context) catch return error.MetadataMutationOutcomeUnknown;
    const outcome = (store.sqlSequenceCounterOutcome(alloc, svc.metadata_group_id, request) catch return error.MetadataMutationOutcomeUnknown) orelse return error.MetadataMutationOutcomeUnknown;
    return std.json.Stringify.valueAlloc(alloc, outcome, .{}) catch error.MetadataMutationOutcomeUnknown;
}

test "sequence catalog counter service never issues previews or replays ambiguous proposals" {
    const t = std.testing;
    const sequence = @import("sequence_catalog.zig");
    const initial = try sequence.sequence.Record.create(.{ .cache = 4 });
    const request: sequence.CounterRequest = .{ .target = .{ .table = "counter" }, .namespace_id = 2, .sequence_id = 41, .incarnation = @splat(7), .request = .{ .expected = initial.state, .request_id = @splat(1), .operation = .reserve } };
    const actual = (try sequence.journal.prepare(.{ .group = 41, .sequence_id = 41 }, initial.definition, initial.state, request.request, null)).apply;
    const Store = struct {
        admission: sequence.CounterAdmission = .ready,
        observed: ?sequence.CounterOutcome = null,
        reads: usize = 0,
        read_failure: bool = false,
        pub fn sqlSequenceCounterPreflight(self: *@This(), _: std.mem.Allocator, _: u64, _: sequence.CounterRequest) !sequence.CounterAdmission {
            return self.admission;
        }
        pub fn sqlSequenceCounterOutcome(self: *@This(), _: std.mem.Allocator, _: u64, _: sequence.CounterRequest) !?sequence.CounterOutcome {
            self.reads += 1;
            if (self.read_failure) return error.OutOfMemory;
            return self.observed;
        }
    };
    const Svc = struct {
        const Receipt = struct { term: u64, index: u64 };
        metadata_group_id: u64 = 41,
        store: Store = .{},
        locked: bool = false,
        proposals: usize = 0,
        waits: usize = 0,
        wait_failure: bool = false,
        cancel_on_validate: ?*std.atomic.Value(bool) = null,
        fail_reply: ?*t.FailingAllocator = null,
        pub fn ensureSqlSequenceDecoderReadyWithContext(_: *@This(), _: operation.RequestContext) !void {}
        pub fn ensureTableTopologyProtocolReadyWithContext(_: *@This(), _: operation.RequestContext, version: u16) !bool {
            try t.expectEqual(protocol.sql_sequence_catalog_version, version);
            return true;
        }
        pub fn lockCatalogMutation(self: *@This()) void {
            std.debug.assert(!self.locked);
            self.locked = true;
        }
        pub fn unlockCatalogMutation(self: *@This()) void {
            std.debug.assert(self.locked);
            self.locked = false;
        }
        pub fn ensureLinearizableReadWithContext(self: *@This(), _: operation.RequestContext) !void {
            try t.expect(!self.locked);
        }
        pub fn validateTableTopologyProtocolReadinessWithContext(self: *@This(), _: operation.RequestContext, ready: bool) !void {
            try t.expect(ready and self.locked);
            if (self.cancel_on_validate) |signal| signal.store(true, .release);
        }
        pub fn projectedStore(self: *@This()) ?*Store {
            std.debug.assert(!self.locked);
            return &self.store;
        }
        pub fn proposeTransitionCommandWithReceipt(self: *@This(), command: storage.TransitionCommand) !Receipt {
            try t.expect(self.locked and command == .apply_sql_sequence_counter);
            var parsed = try std.json.parseFromSlice(sequence.CounterRequest, t.allocator, command.apply_sql_sequence_counter, .{});
            defer parsed.deinit();
            try parsed.value.validate();
            self.proposals += 1;
            if (self.fail_reply) |failing| failing.fail_index = failing.alloc_index;
            return .{ .term = 3, .index = 99 };
        }
        pub fn waitForTransitionAppliedWithContext(self: *@This(), _: Receipt, _: operation.RequestContext) !void {
            try t.expect(!self.locked);
            self.waits += 1;
            if (self.wait_failure) return error.DeadlineExceeded;
        }
    };
    const context: operation.RequestContext = .{ .setting_admin = true };
    var svc: Svc = .{};
    try t.expectError(error.Forbidden, mutateSqlSequenceCounter(&svc, t.allocator, .{}, request));
    try t.expectError(error.DeadlineExceeded, mutateSqlSequenceCounter(&svc, t.allocator, .{ .setting_admin = true, .deadline_ns = 0 }, request));
    try t.expectEqual(@as(usize, 0), svc.proposals);
    for ([_]sequence.CounterAdmission{ .{ .applied = actual }, .{ .rejected = .SequenceCounterChanged }, .unknown }) |admission| {
        svc = .{ .store = .{ .admission = admission } };
        if (admission == .unknown) {
            try t.expectError(error.MetadataMutationOutcomeUnknown, mutateSqlSequenceCounter(&svc, t.allocator, context, request));
        } else {
            const bytes = try mutateSqlSequenceCounter(&svc, t.allocator, context, request);
            defer t.allocator.free(bytes);
            var parsed = try std.json.parseFromSlice(sequence.CounterOutcome, t.allocator, bytes, .{});
            defer parsed.deinit();
            if (admission == .applied) try t.expectEqualDeep(actual, try parsed.value.result()) else try t.expectError(error.SequenceCounterChanged, parsed.value.result());
        }
        try t.expectEqual(@as(usize, 0), svc.proposals);
        try t.expectEqual(@as(usize, 0), svc.store.reads);
    }
    {
        var signal = std.atomic.Value(bool).init(false);
        var canceled = context;
        canceled.cancellation = operation.CancellationToken.fromAtomic(&signal);
        svc = .{ .cancel_on_validate = &signal };
        try t.expectError(error.Canceled, mutateSqlSequenceCounter(&svc, t.allocator, canceled, request));
        try t.expectEqual(@as(usize, 0), svc.proposals);
        try t.expect(!svc.locked);
    }
    svc = .{ .store = .{ .observed = .{ .success = actual } } };
    {
        const bytes = try mutateSqlSequenceCounter(&svc, t.allocator, context, request);
        defer t.allocator.free(bytes);
        var parsed = try std.json.parseFromSlice(sequence.CounterOutcome, t.allocator, bytes, .{});
        defer parsed.deinit();
        try t.expectEqualDeep(actual, try parsed.value.result());
        try t.expectEqual(@as(usize, 1), svc.proposals);
    }
    for (0..3) |mode| {
        svc = .{ .wait_failure = mode == 0, .store = .{ .read_failure = mode == 1 } };
        try t.expectError(error.MetadataMutationOutcomeUnknown, mutateSqlSequenceCounter(&svc, t.allocator, context, request));
        try t.expectEqual(@as(usize, 1), svc.proposals);
        try t.expectEqual(@as(usize, 1), svc.waits);
        try t.expect(!svc.locked);
    }
    var failing = t.FailingAllocator.init(t.allocator, .{ .fail_index = std.math.maxInt(usize) });
    svc = .{ .store = .{ .observed = .{ .success = actual } }, .fail_reply = &failing };
    try t.expectError(error.MetadataMutationOutcomeUnknown, mutateSqlSequenceCounter(&svc, failing.allocator(), context, request));
    try t.expectEqual(@as(usize, 1), svc.proposals);
}

test "system catalog sequence service uses actual outcomes and preserves proposal ambiguity without retries" {
    const t = std.testing;
    const sequence = @import("sequence_catalog.zig");
    const Store = struct {
        preview: sequence.Outcome = .{ .success = .{ .revision = 1, .identity = .{ .id = 41, .generation = 1 }, .removed = 0 } },
        observed: sequence.Outcome = .{ .success = .{ .revision = 2, .identity = .{ .id = 42, .generation = 1 }, .removed = 0 } },
        reads: usize = 0,
        missing: bool = false,
        unavailable: bool = false,
        pub fn sqlSequencePreflight(self: *@This(), _: std.mem.Allocator, _: u64, _: sequence.Mutation) !sequence.Outcome {
            return self.preview;
        }
        pub fn sqlSequenceOutcome(self: *@This(), _: std.mem.Allocator, _: u64, _: sequence.Mutation) !sequence.Outcome {
            self.reads += 1;
            if (self.unavailable) return error.MetadataSnapshotUnavailable;
            if (self.missing) return error.MetadataMutationOutcomeUnknown;
            return self.observed;
        }
    };
    const Svc = struct {
        const Receipt = struct { term: u64, index: u64 };
        metadata_group_id: u64 = 41,
        store: Store = .{},
        locked: bool = false,
        proposals: usize = 0,
        waits: usize = 0,
        wait_failure: bool = false,
        cancel_on_validate: ?*std.atomic.Value(bool) = null,
        fail_reply: ?*t.FailingAllocator = null,
        pub fn ensureSqlSequenceDecoderReadyWithContext(_: *@This(), _: operation.RequestContext) !void {}
        pub fn ensureTableTopologyProtocolReadyWithContext(_: *@This(), _: operation.RequestContext, version: u16) !bool {
            try t.expectEqual(protocol.sql_sequence_catalog_version, version);
            return true;
        }
        pub fn lockCatalogMutation(self: *@This()) void {
            std.debug.assert(!self.locked);
            self.locked = true;
        }
        pub fn unlockCatalogMutation(self: *@This()) void {
            std.debug.assert(self.locked);
            self.locked = false;
        }
        pub fn ensureLinearizableReadWithContext(self: *@This(), _: operation.RequestContext) !void {
            try t.expect(!self.locked);
        }
        pub fn validateTableTopologyProtocolReadinessWithContext(self: *@This(), _: operation.RequestContext, ready: bool) !void {
            try t.expect(ready and self.locked);
            if (self.cancel_on_validate) |signal| signal.store(true, .release);
        }
        pub fn projectedStore(self: *@This()) ?*Store {
            std.debug.assert(!self.locked);
            return &self.store;
        }
        pub fn proposeTransitionCommandWithReceipt(self: *@This(), command: storage.TransitionCommand) !Receipt {
            try t.expect(self.locked and command == .apply_system_catalog);
            var parsed = try std.json.parseFromSlice(storage.SystemCatalogCommand, t.allocator, command.apply_system_catalog, .{});
            defer parsed.deinit();
            try t.expect(parsed.value.sql_sequence != null);
            self.proposals += 1;
            if (self.fail_reply) |failing| failing.fail_index = failing.alloc_index;
            return .{ .term = 3, .index = 99 };
        }
        pub fn waitForTransitionAppliedWithContext(self: *@This(), receipt: Receipt, _: operation.RequestContext) !void {
            try t.expect(!self.locked);
            try t.expectEqualDeep(Receipt{ .term = 3, .index = 99 }, receipt);
            self.waits += 1;
            if (self.wait_failure) return error.DeadlineExceeded;
        }
    };
    const request: sequence.Mutation = .{ .admission = .{ .nonce = @splat(1), .head = 0 }, .target = .{ .table = "counter" }, .namespace_id = 2, .incarnation = @splat(7), .operation = .{ .create = .{ .options = .{} } } };
    const context: operation.RequestContext = .{ .setting_admin = true };
    var svc: Svc = .{};
    try t.expectError(error.Forbidden, mutateSqlSequence(&svc, t.allocator, .{}, request));
    try t.expectError(error.DeadlineExceeded, mutateSqlSequence(&svc, t.allocator, .{ .setting_admin = true, .deadline_ns = 0 }, request));
    try t.expectEqual(@as(usize, 0), svc.proposals);
    {
        var signal = std.atomic.Value(bool).init(false);
        var canceled = context;
        canceled.cancellation = operation.CancellationToken.fromAtomic(&signal);
        svc = .{ .cancel_on_validate = &signal };
        try t.expectError(error.Canceled, mutateSqlSequence(&svc, t.allocator, canceled, request));
        try t.expectEqual(@as(usize, 0), svc.proposals);
        try t.expect(!svc.locked);
        svc = .{};
    }
    {
        const bytes = try mutateSqlSequence(&svc, t.allocator, context, request);
        defer t.allocator.free(bytes);
        var parsed = try std.json.parseFromSlice(sequence.Outcome, t.allocator, bytes, .{});
        defer parsed.deinit();
        try t.expectEqual(@as(u64, 42), (try parsed.value.result()).identity.?.id);
        try t.expectEqual(@as(usize, 1), svc.proposals);
    }
    svc = .{ .store = .{ .preview = .{ .rejected = .InvalidSequenceDefinition } } };
    {
        const bytes = try mutateSqlSequence(&svc, t.allocator, context, request);
        defer t.allocator.free(bytes);
        var parsed = try std.json.parseFromSlice(sequence.Outcome, t.allocator, bytes, .{});
        defer parsed.deinit();
        try t.expectError(error.InvalidSequenceDefinition, parsed.value.result());
        try t.expectEqual(@as(usize, 0), svc.proposals);
    }
    svc = .{ .store = .{ .observed = .{ .rejected = .CatalogGenerationChanged } } };
    {
        const bytes = try mutateSqlSequence(&svc, t.allocator, context, request);
        defer t.allocator.free(bytes);
        var parsed = try std.json.parseFromSlice(sequence.Outcome, t.allocator, bytes, .{});
        defer parsed.deinit();
        try t.expectError(error.CatalogGenerationChanged, parsed.value.result());
        try t.expectEqual(@as(usize, 1), svc.proposals);
    }
    svc = .{ .wait_failure = true };
    try t.expectError(error.MetadataMutationOutcomeUnknown, mutateSqlSequence(&svc, t.allocator, context, request));
    try t.expectEqual(@as(usize, 1), svc.proposals);
    try t.expectEqual(@as(usize, 0), svc.store.reads);
    svc = .{ .store = .{ .missing = true } };
    try t.expectError(error.MetadataMutationOutcomeUnknown, mutateSqlSequence(&svc, t.allocator, context, request));
    try t.expectEqual(@as(usize, 1), svc.proposals);
    {
        var observer: Svc = .{ .store = .{ .missing = true } };
        const bytes = try readSqlSequenceOutcome(&observer, t.allocator, context, request);
        defer t.allocator.free(bytes);
        try t.expectEqualStrings("null", bytes);
        try t.expectEqual(@as(usize, 0), observer.proposals);
        try t.expectEqual(@as(usize, 1), observer.store.reads);
        observer.store.unavailable = true;
        try t.expectError(error.MetadataSnapshotUnavailable, readSqlSequenceOutcome(&observer, t.allocator, context, request));
    }
    var failing = t.FailingAllocator.init(t.allocator, .{ .fail_index = std.math.maxInt(usize) });
    svc = .{ .fail_reply = &failing };
    try t.expectError(error.MetadataMutationOutcomeUnknown, mutateSqlSequence(&svc, failing.allocator(), context, request));
    try t.expectEqual(@as(usize, 1), svc.proposals);
    try t.expect(!svc.locked);
}

pub fn mutateSqlView(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, request: @import("views.zig").Request) ![]u8 {
    if (!context.setting_admin) return error.Forbidden;
    try context.ensureActive();
    try request.mutation.validate();
    const materialized = request.mutation.operation == .drop and request.mutation.operation.drop.materialized;
    if (materialized) try @import("../metadata/service.zig").ensureMaterializedViewCapabilityWithContext(svc, context);
    const guarded = request.mutation.operation == .publish and request.mutation.operation.publish.definition.requiredFormat() >= 3;
    const version = if (guarded) protocol.sql_document_view_indexes_version else if (materialized) protocol.sql_materialized_view_version else protocol.sql_view_domains_version;
    const readiness = try svc.ensureTableTopologyProtocolReadyWithContext(context, version);
    svc.lockCatalogMutation();
    var locked = true;
    defer if (locked) svc.unlockCatalogMutation();
    try svc.ensureLinearizableReadWithContext(context);
    try svc.validateTableTopologyProtocolReadinessWithContext(context, readiness);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    const command = @import("views.zig").command(request);
    const result = try store.prepareSystemCatalogResult(alloc, svc.metadata_group_id, command);
    errdefer alloc.free(result);
    var parsed = try std.json.parseFromSlice(@import("views.zig").MutationResult, alloc, result, .{});
    defer parsed.deinit();
    if (parsed.value.revision == request.expected_revision) return result;
    const bytes = try std.json.Stringify.valueAlloc(alloc, command, .{});
    defer alloc.free(bytes);
    if (bytes.len > domain.max_command_bytes) return error.CatalogCommandTooLarge;
    try context.ensureActive();
    const receipt = try svc.proposeTransitionCommandWithReceipt(.{ .apply_system_catalog = bytes });
    svc.unlockCatalogMutation();
    locked = false;
    svc.waitForTransitionAppliedWithContext(receipt, context) catch return error.MetadataMutationOutcomeUnknown;
    const meta = store.systemCatalogMeta(alloc, svc.metadata_group_id) catch return error.MetadataMutationOutcomeUnknown;
    var hash: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(bytes, &hash, .{});
    if (meta.revision != parsed.value.revision or !std.mem.eql(u8, &hash, &meta.last_command)) return error.MetadataMutationOutcomeUnknown;
    return result;
}

// Re-enrollment also advances the proof policy for roots staged during a
// rolling upgrade. Only a decoder incompatibility permits an older policy.
fn activateStoreRootProofDecoders(svc: anytype, context: operation.RequestContext) !void {
    const service = @import("../metadata/service.zig");
    for (ProofPolicy.enrollment_versions) |version| {
        service.ensureDurableDecoderActivation(svc, context, version) catch |err| switch (err) {
            error.TableTopologyProtocolUpgradeRequired => continue,
            else => return err,
        };
        return;
    }
    // Older membership can still stage a root at pq_store_root_version.
    // storeRootMutation independently requires that decoder before enrollment.
}

test "store root enrollment activates the newest supported proof policy" {
    const Probe = struct {
        ceiling: u16,
        unavailable_at: ?u16 = null,
        attempts: [ProofPolicy.enrollment_versions.len]u16 = @splat(0),
        count: usize = 0,

        pub fn ensureCatalogDecoderActivation(self: *@This(), _: operation.RequestContext, required: u16) !void {
            self.attempts[self.count] = required;
            self.count += 1;
            if (self.unavailable_at == required) return error.ReadUnavailable;
            if (required > self.ceiling) return error.TableTopologyProtocolUpgradeRequired;
        }
    };
    const versions = [_]u16{
        protocol.native_reporter_pq_version,
        protocol.schema_validation_pq_version,
        protocol.logical_capture_pq_version,
        protocol.logical_collection_pq_version,
        protocol.native_initial_child_version,
        protocol.fk_generation_pq_version,
        protocol.index_ack_pq_version,
        protocol.sql_binding_pq_version,
        protocol.initial_fk_retirement_pq_version,
        protocol.managed_file_installation_pq_version,
        protocol.native_restore_mldsa87_version,
    };
    try std.testing.expectEqualSlices(u16, &versions, &ProofPolicy.enrollment_versions);
    const context: operation.RequestContext = .{ .deadline_ns = 1 };
    for (versions, 1..) |ceiling, expected| {
        var probe: Probe = .{ .ceiling = ceiling };
        try activateStoreRootProofDecoders(&probe, context);
        try std.testing.expectEqualSlices(u16, versions[0..expected], probe.attempts[0..probe.count]);
        var unavailable: Probe = .{ .ceiling = ceiling, .unavailable_at = ceiling };
        try std.testing.expectError(error.ReadUnavailable, activateStoreRootProofDecoders(&unavailable, context));
        try std.testing.expectEqualSlices(u16, versions[0..expected], unavailable.attempts[0..unavailable.count]);
    }
    var staging: Probe = .{ .ceiling = protocol.pq_store_root_version };
    try activateStoreRootProofDecoders(&staging, context);
    try std.testing.expectEqualSlices(u16, &versions, staging.attempts[0..staging.count]);
}

pub fn storeRootMutation(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, input: @import("server_call.zig").Call) ![]u8 {
    const enroll = input == .store_root_enroll;
    if (enroll and !context.setting_admin) return error.Forbidden;
    if (!enroll and input != .fk_initial_retirement_ack) return error.InvalidArgument;
    try context.ensureActive();
    const replacement = enroll and input.store_root_enroll.replaces_root != null;
    if (enroll and input.store_root_enroll.mldsa87 == null) return error.InvalidStoreRootEnrollment;
    if (!enroll and input.fk_initial_retirement_ack.signed.mldsa87 == null) {
        // A released worker can observe an exact terminal outcome. Never
        // append its classical receipt to a new Raft or QuePaxa proposal.
        try input.fk_initial_retirement_ack.validate(svc.metadata_group_id);
        try svc.ensureLinearizableReadWithContext(context);
        const observer = svc.projectedStore() orelse return error.MissingMetadataStore;
        return observer.storeRootControlJson(alloc, svc.metadata_group_id, .{ .ack_status = input.fk_initial_retirement_ack });
    }
    if (enroll) try activateStoreRootProofDecoders(svc, context);
    const required = if (enroll) protocol.pq_store_root_version else ProofPolicy.initial_fk_retirement.version();
    const readiness = try svc.ensureTableTopologyProtocolReadyWithContext(context, @max(required, if (replacement) protocol.store_root_replacement_version else protocol.store_root_enrollment_version));
    try svc.ensureLinearizableReadWithContext(context);
    svc.lockCatalogMutation();
    var gate_held = true;
    defer if (gate_held) svc.unlockCatalogMutation();
    try svc.validateTableTopologyProtocolReadinessWithContext(context, readiness);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    const wire = @import("../metadata/fk_initial_retirement_wire.zig");
    const preflight: wire.Control = if (enroll) .{ .preflight_enrollment = input.store_root_enroll } else .{ .preflight_ack = input.fk_initial_retirement_ack };
    const checked = try store.storeRootControlJson(alloc, svc.metadata_group_id, preflight);
    alloc.free(checked);
    const bytes = if (enroll) try std.json.Stringify.valueAlloc(alloc, input.store_root_enroll, .{}) else try std.json.Stringify.valueAlloc(alloc, input.fk_initial_retirement_ack, .{});
    defer alloc.free(bytes);
    const max_bytes: usize = if (enroll) @import("../metadata/store_root_enrollment.zig").max_command_bytes else 8192;
    if (bytes.len > max_bytes) return error.CatalogCommandTooLarge;
    const command: storage.TransitionCommand = if (enroll) .{ .apply_store_root_enrollment = bytes } else .{ .ack_initial_fk_retirement = bytes };
    const receipt = try @import("../metadata/service.zig").proposeCatalogWithContext(svc, context, command);
    svc.unlockCatalogMutation();
    gate_held = false;
    svc.waitForTransitionAppliedWithContext(receipt, context) catch return error.MetadataMutationOutcomeUnknown;
    const observed: wire.Control = if (replacement)
        .{ .replacement_status = input.store_root_enroll }
    else if (enroll)
        .{ .enrollment_status = input.store_root_enroll.identity }
    else
        .{ .ack_status = input.fk_initial_retirement_ack };
    return store.storeRootControlJson(alloc, svc.metadata_group_id, observed) catch return error.MetadataMutationOutcomeUnknown;
}

pub fn storeRootPage(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, request: @import("../metadata/fk_initial_retirement_wire.zig").SignedPageRequest) ![]u8 {
    try request.verify();
    try context.ensureActive();
    try svc.ensureLinearizableReadWithContext(context);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    return store.storeRootControlJson(alloc, svc.metadata_group_id, .{ .authorized_page = request });
}

pub fn readSqlRelationBoot(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, input: @import("server_call.zig").Call) ![]u8 {
    if (!context.setting_admin) return error.Forbidden;
    _ = try svc.ensureTableTopologyProtocolReadyWithContext(context, protocol.sql_relation_persistence_version);
    try svc.ensureLinearizableReadWithContext(context);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    return switch (input) {
        .sql_relation_boot_read => |query| store.sqlRelationBootJson(alloc, svc.metadata_group_id, query),
        .sql_relation_lifetime_page => |query| store.sqlRelationLifetimesJson(alloc, svc.metadata_group_id, query.selection, query.after, query.limit, query.include_hidden),
        else => error.InvalidArgument,
    };
}

pub fn storeRootEnrollmentStatus(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, identity: @import("../metadata/store_root_enrollment.zig").Identity) ![]u8 {
    if (!context.setting_admin) return error.Forbidden;
    try identity.validate();
    try context.ensureActive();
    try svc.ensureLinearizableReadWithContext(context);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    return store.storeRootControlJson(alloc, svc.metadata_group_id, .{ .enrollment_status = identity });
}

fn storeRootPqPins(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, identities: [2]@import("../metadata/store_root_enrollment.zig").Identity) ![]u8 {
    if (!context.setting_admin) return error.Forbidden;
    for (identities) |identity| try identity.validate();
    try context.ensureActive();
    try svc.ensureLinearizableReadWithContext(context);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    return store.storeRootControlJson(alloc, svc.metadata_group_id, .{ .pq_pins = identities });
}

pub fn commitNativeRaftReturn(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, request: @import("../metadata/native_return_cutover.zig").Command, catalog_floor: u16) ![]u8 {
    if (!context.setting_admin) return error.Forbidden;
    try request.validate();
    if (request.scope.metadata_group != svc.metadata_group_id) return error.InvalidArgument;
    try context.ensureActive();
    const readiness = try svc.ensureTableTopologyProtocolReadyWithContext(context, catalog_floor);
    try svc.ensureLinearizableReadWithContext(context);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    const group = request.scope.target_group;
    const bytes = try std.json.Stringify.valueAlloc(alloc, request, .{});
    defer alloc.free(bytes);

    svc.lockCatalogMutation();
    var locked = true;
    defer if (locked) svc.unlockCatalogMutation();
    try svc.validateTableTopologyProtocolReadinessWithContext(context, readiness);
    if (try store.nativeReturnCutoverDigest(svc.metadata_group_id, group)) |digest|
        return std.json.Stringify.valueAlloc(alloc, .{ .applied = std.mem.eql(u8, &digest, &request.scope.plan_digest) }, .{});
    const receipt = try @import("../metadata/service.zig").proposeCatalogWithContext(svc, context, .{ .apply_native_return_cutover = bytes });
    svc.unlockCatalogMutation();
    locked = false;
    svc.waitForTransitionAppliedWithContext(receipt, context) catch return error.MetadataMutationOutcomeUnknown;
    const observed = store.nativeReturnCutoverDigest(svc.metadata_group_id, group) catch return error.MetadataMutationOutcomeUnknown;
    const applied = if (observed) |digest| std.mem.eql(u8, &digest, &request.scope.plan_digest) else false;
    return std.json.Stringify.valueAlloc(alloc, .{ .applied = applied }, .{});
}

// Own the validated ingress representation across the catalog barrier. JSON
// request parsing and storage validation stay outside the serialized lane;
// name allocation, schema-derived index expansion and placement still use its
// admitted cut. Reparsing also needlessly mints new private index identities.
fn prepareCreateRequest(alloc: std.mem.Allocator, request: Request) !?tables_api.CreateTableRequest {
    const creating_table = request.mutation.kind == .table and request.mutation.action == .create;
    if (creating_table != (request.create_table_json != null)) return error.InvalidCatalogMutation;
    const json = request.create_table_json orelse return null;
    var req = try tables_api.parseStoredCreateTableRequest(alloc, json);
    errdefer req.deinit(alloc);
    const settings_value = req.storage orelse @import("antfly_local_sources").common_table_storage.Settings{};
    try settings_value.validateCreate(req.num_shards, if (req.replication_sources_json) |sources| !std.mem.eql(u8, sources, "[]") else false);
    try tables_api.validateObjectCreateDefinition(alloc, req);
    return req;
}

test "system catalog table create preparation owns one validated request across publication" {
    const alloc = std.testing.allocator;
    var req = blk: {
        const input = try alloc.dupe(u8, "{\"num_shards\":2,\"description\":\"owned create\",\"schema\":{\"version\":0}}");
        defer alloc.free(input);
        const prepared = (try prepareCreateRequest(alloc, .{ .mutation = .{ .kind = .table, .action = .create, .name = "items" }, .create_table_json = input })).?;
        @memset(input, ' ');
        break :blk prepared;
    };
    defer req.deinit(alloc);
    try std.testing.expectEqualStrings("owned create", req.description.?);
    try std.testing.expectEqual(@as(u32, 2), req.num_shards.?);
    try std.testing.expect(req.indexes_json.?.len != 0);
    var schema = try std.json.parseFromSlice(std.json.Value, alloc, req.schema_json.?, .{});
    defer schema.deinit();
    try std.testing.expectEqual(@as(i64, 0), schema.value.object.get("version").?.integer);
    try std.testing.expect((try prepareCreateRequest(alloc, .{ .mutation = .{ .kind = .database, .action = .create, .name = "db" } })) == null);
    try std.testing.expectError(error.InvalidCatalogMutation, prepareCreateRequest(alloc, .{ .mutation = .{ .kind = .table, .action = .create, .name = "items" } }));
    try std.testing.expectError(error.InvalidCatalogMutation, prepareCreateRequest(alloc, .{ .mutation = .{ .kind = .table, .action = .drop, .name = "items" }, .create_table_json = "{}" }));
    try std.testing.expectError(error.InvalidCreateTableRequest, prepareCreateRequest(alloc, .{ .mutation = .{ .kind = .table, .action = .create, .name = "items" }, .create_table_json = "{\"num_shards\":0}" }));
    try std.testing.expectError(error.ManagedPrimaryKeyPolicyUnavailable, prepareCreateRequest(alloc, .{ .mutation = .{ .kind = .table, .action = .create, .name = "items" }, .create_table_json = "{\"storage\":{\"primary_key_policy_id\":\"00112233445566778899aabbccddeeff\"}}" }));
}

pub fn createNativeMemory(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, request: Request) ![]u8 {
    if (!context.setting_admin) return error.Forbidden;
    try (@import("server_call.zig").Call{ .native_memory_create = request }).validateNativeMemoryMutation(context.native_service);
    return mutateNativeMemory(svc, alloc, context, request);
}

pub fn dropNativeMemory(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, drop: @import("server_call.zig").NativeMemoryDrop) ![]u8 {
    if (!context.setting_admin) return error.Forbidden;
    try (@import("server_call.zig").Call{ .native_memory_drop = drop }).validateNativeMemoryMutation(context.native_service);
    if (drop.prepare) {
        try context.ensureActive();
        const readiness = try svc.ensureTableTopologyProtocolReadyWithContext(context, protocol.native_service_tables_version);
        const mutation = drop.request.mutation;
        const target: domain.Target = .{ .database = mutation.database, .namespace = mutation.namespace, .table = mutation.name };
        try svc.ensureLinearizableReadWithContext(context);
        const store = svc.projectedStore() orelse return error.MissingMetadataStore;
        const table = (try store.resolveSystemCatalogIdentity(alloc, svc.metadata_group_id, target)) orelse return error.TableNotFound;
        defer table.deinit(alloc);
        if (table.table_id != mutation.expected_resource_id.? or table.native_service != .memory) return error.CatalogGenerationChanged;
        try svc.validateTableTopologyProtocolReadinessWithContext(context, readiness);
        return alloc.dupe(u8, "null");
    }
    return mutateNativeMemory(svc, alloc, context, drop.request);
}

fn mutateNativeMemory(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, request: Request) ![]u8 {
    var admitted = context;
    admitted.native_service = .memory;
    var owned = request;
    owned.mutation.native_service = .memory;
    return mutate(svc, alloc, admitted, owned);
}

pub fn mutate(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, request: Request) ![]u8 {
    return mutateOrPrepare(svc, alloc, context, request, null);
}

fn mutateOrPrepare(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, request: Request, scoped: ?@import("catalog_mutations.zig").Preparation) ![]u8 {
    if ((request.mutation.action == .comment or request.mutation.sql_owner != null) and !context.setting_admin) return error.Forbidden;
    try context.ensureActive();
    try request.validateBinding();
    if (request.mutation.native_service != null and request.mutation.native_service != context.native_service) return error.Forbidden;
    if (request.mutation.table_id != 0 or request.mutation.storage_name.len != 0) return error.InvalidCatalogMutation;
    if (request.generated_constraint_names.len != 0 and (request.mutation.kind != .table or request.mutation.action != .create)) return error.InvalidCatalogMutation;
    if (request.column_sequences.len > 256 or (request.column_sequences.len != 0 and (request.mutation.kind != .table or request.mutation.action != .create))) return error.InvalidCatalogMutation;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    const create_req = try prepareCreateRequest(a, request);
    const creation_readers = if (create_req) |req|
        try @import("antfly_local_sources").schema_mod.creationReaderRequirementsForDefinitions(a, req.schema_json orelse "", "")
    else
        null;
    const object_create = if (create_req) |req| (req.storage orelse @import("antfly_local_sources").common_table_storage.Settings{}).engine == .object else false;
    if (request.mutation.kind == .collation) return error.InvalidCatalogMutation;
    const ordinary_version = if (request.mutation.kind == .graph) protocol.graph_definition_version else if (request.mutation.action == .comment) protocol.sql_resource_comments_version else if (object_create) protocol.object_table_engine_version else if (request.mutation.kind == .table and request.mutation.action == .drop) protocol.system_catalog_drop_version else protocol.system_catalog_version;
    var resolver_create = false;
    if (create_req) |req| {
        resolver_create = protocol.usesResolverNamespaces(req.indexes_json orelse tables_api.default_indexes_json);
        try @import("../metadata/table_workflow.zig").preflightTableRecordWithContext(svc, context, .{
            .table_id = 0,
            .name = request.physical_name orelse "",
            .indexes_json = req.indexes_json orelse tables_api.default_indexes_json,
            .schema_json = if (creation_readers != null) req.schema_json orelse "" else "",
            .schema_reader_requirements = creation_readers,
        });
    }
    const source_version: u16 = if (request.creation_object_comments.len != 0) protocol.sql_object_annotations_version else if (request.creation_sources.len != 0) protocol.sql_creation_sources_version else 0;
    const required_version = @max(source_version, @max(if (request.mutation.sql_owner != null) protocol.sql_authorization_version else @as(u16, 0), @max(if (request.mutation.native_service != null) protocol.native_service_tables_version else @as(u16, 0), @max(if (resolver_create) protocol.resolver_namespaces_version else @as(u16, 0), if (request.generated_constraint_names.len != 0) @max(ordinary_version, protocol.constraint_occupancy_version) else ordinary_version))));
    const bound_version: u16 = if (request.mutation.expected_parent_id != null) protocol.bound_create_parent_version else if (request.mutation.expected_incarnation != null) protocol.bound_catalog_incarnation_version else if (request.mutation.expected_resource_id != null or request.mutation.expected_tablespace_id != null) protocol.bound_ddl_version else 0;
    const reader_version = if (creation_readers) |requirements|
        if (requirements.semantic_version >= @import("antfly_local_sources").common_schema_readers.sql_view_index_semantic_version)
            protocol.sql_document_view_indexes_version
        else
            protocol.sql_type_version
    else
        0;
    const readiness = try svc.ensureTableTopologyProtocolReadyWithContext(context, @max(bound_version, @max(if (scoped != null) protocol.sql_catalog_journal_version else 0, @max(reader_version, @max(required_version, if (request.column_sequences.len != 0) protocol.sql_column_sequences_version else 0)))));
    if (scoped == null) svc.lockCatalogMutation();
    defer if (scoped == null) svc.unlockCatalogMutation();
    try svc.ensureLinearizableReadWithContext(context);
    try svc.validateTableTopologyProtocolReadinessWithContext(context, readiness);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    // The name/owner proof and current catalog revision share one native
    // transaction. Topology capture and durable proposal follow this check.
    const admission = try store.systemCatalogAdmissionWithBinding(a, svc.metadata_group_id, request.mutation, request.binding_guard);
    if (request.creation_revision) |revision| if (revision != admission.meta.revision) return error.CatalogGenerationChanged;
    var command: storage.SystemCatalogCommand = .{ .expected_revision = admission.meta.revision, .mutation = request.mutation, .column_sequences = request.column_sequences, .creation_sources = request.creation_sources, .creation_comment_sources = request.creation_comment_sources, .creation_object_comments = request.creation_object_comments, .version = if (request.creation_sources.len != 0) storage.SystemCatalogCommand.creation_sources_version else 1 };
    if (request.mutation.action == .create and request.mutation.kind == .table) {
        var req = create_req orelse return error.InvalidCatalogMutation;
        if (request.generated_constraint_names.len != 0) {
            const bytes = try store.prepareConstraintNamesJsonWithContext(a, svc.metadata_group_id, .{ .create = .{ .expected_revision = admission.meta.revision, .namespace_id = admission.namespace_id, .logical_name = request.mutation.name, .schema_json = req.schema_json orelse return error.InvalidCatalogMutation, .generated_names = request.generated_constraint_names } }, context);
            const names = try std.json.parseFromSliceLeaky(domain.ConstraintNamePrepared, a, bytes, .{});
            req.schema_json = try a.dupe(u8, names.schema_json orelse return error.InvalidCatalogRecord);
            command.constraint_name_admission = names.admission;
            command.version = if (request.creation_sources.len != 0) storage.SystemCatalogCommand.creation_sources_version else 2;
        }
        const storage_name = request.physical_name orelse try std.fmt.allocPrint(a, "table:{d}", .{admission.meta.next_id});
        if (!std.mem.startsWith(u8, storage_name, "table:") or storage_name.len > 1024) return error.InvalidCatalogMutation;
        req.indexes_json = try tables_api.expandSchemaDerivedAlgebraicIndexesAlloc(a, storage_name, req.indexes_json orelse tables_api.default_indexes_json, tables_api.effectiveSchemaJson(req.schema_json));
        try indexes_api.validateArtifactEnrichmentsForTableIndexesJson(a, req.indexes_json.?);
        try managed_embedder.validateEmbeddingProducerOwnershipJson(a, req.indexes_json.?);
        var table = tables_api.deriveTableRecord(storage_name, req);
        if (creation_readers) |requirements| table.schema_reader_requirements = requirements;
        if (!try store.resolverProjectionValid(a, svc.metadata_group_id, table)) return error.ResolverCurationConflict;
        if (try fk_publication.schemaHasForeignKeys(a, table.schema_json)) return error.ForeignKeyGenerationPublicationRequired;
        const policy = admission.placement_policy;
        try policy.validate();
        if (table.storage.engine == .local and table.sql_persistence == null) {
            if (policy.placement_role) |role| table.placement_role = role;
            if (policy.desired_replica_count) |count| table.desired_replica_count = count;
            if (req.num_shards == null) if (policy.min_ranges) |count| {
                table.min_ranges = count;
            };
        }
        const generation = try svc.captureTableCreateGeneration(a, table.table_id);
        if (table.storage.engine == .object) table.object_storage_generation = generation;
        const ranges = try tables_api.deriveInitialRangesForGeneration(a, table, generation);
        command.mutation.table_id = table.table_id;
        command.mutation.storage_name = storage_name;
        command.topology = .{ .create = .{ .expected_transition_generation = generation, .table = table, .ranges = ranges } };
        if (command.column_sequences.len != 0) {
            command.version = if (request.creation_sources.len != 0) storage.SystemCatalogCommand.creation_sources_version else 3;
            const bound = try store.bindTableColumnSequences(a, svc.metadata_group_id, command);
            command = try std.json.parseFromSliceLeaky(storage.SystemCatalogCommand, a, bound, .{});
        }
    } else if (request.create_table_json != null) return error.InvalidCatalogMutation;
    if (request.mutation.action == .drop and request.mutation.kind == .table) {
        const target: domain.Target = .{ .database = request.mutation.database, .namespace = request.mutation.namespace, .table = request.mutation.name };
        const table = (try store.resolveSystemCatalogTable(a, svc.metadata_group_id, target)) orelse return error.CatalogNotFound;
        const drop = try svc.captureTableDropAdmission(a, table.name);
        if (drop.table_id != table.table_id) return error.TableGenerationChanged;
        command.mutation.table_id = drop.table_id;
        command.mutation.storage_name = drop.expected_name;
        command.topology = .{ .drop = .{ .table_id = drop.table_id, .expected_name = drop.expected_name, .expected_transition_generation = drop.expected_transition_generation, .range_contract = .{ .membership = drop.range_membership } } };
    }
    if (request.mutation.action == .set_tablespace and request.mutation.kind == .table) {
        const target: domain.Target = .{ .database = request.mutation.database, .namespace = request.mutation.namespace, .table = request.mutation.name };
        const current = (try store.resolveSystemCatalogTable(a, svc.metadata_group_id, target)) orelse return error.TableNotFound;
        const policy = admission.placement_policy;
        var replacement = current;
        replacement.placement_role = policy.placement_role orelse "data";
        replacement.desired_replica_count = if (replacement.storage.engine == .object) 0 else policy.desired_replica_count orelse 3;
        replacement.min_ranges = if (replacement.storage.engine == .object) 0 else policy.min_ranges orelse 1;
        command.placement_update = .{ .expected = current, .replacement = replacement };
    }
    if (scoped) |prepared| {
        command.sql_catalog_admission = .{ .request = .{ .nonce = prepared.nonce, .head = admission.meta.sequence_outcome_head orelse 0, .command_fence = prepared.command_fence }, .incarnation = admission.incarnation };
        try @import("catalog_mutations.zig").validate(command);
        const preview = try store.prepareSystemCatalogResult(a, svc.metadata_group_id, command);
        a.free(preview);
        const encoded = try std.json.Stringify.valueAlloc(alloc, command, .{});
        errdefer alloc.free(encoded);
        if (encoded.len > domain.max_command_bytes) return error.CatalogCommandTooLarge;
        return encoded;
    }
    const result = try store.prepareSystemCatalogResult(alloc, svc.metadata_group_id, command);
    errdefer alloc.free(result);
    const bytes = try std.json.Stringify.valueAlloc(a, command, .{});
    if (bytes.len > domain.max_command_bytes) return error.CatalogCommandTooLarge;
    try context.ensureActive();
    const receipt = try @import("../metadata/service.zig").proposeCatalogWithContext(svc, context, .{ .apply_system_catalog = bytes });
    svc.waitForTransitionAppliedWithContext(receipt, context) catch return error.MetadataMutationOutcomeUnknown;
    const observed = store.systemCatalogMeta(alloc, svc.metadata_group_id) catch return error.MetadataMutationOutcomeUnknown;
    var expected_hash: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(bytes, &expected_hash, .{});
    if (observed.revision != command.expected_revision + 1 or !std.mem.eql(u8, &observed.last_command, &expected_hash)) return error.MetadataMutationOutcomeUnknown;
    if (command.topology) |topology| switch (topology) {
        .create => |create| svc.verifyTableCreateProjection(a, create.table, create.ranges) catch return error.MetadataMutationOutcomeUnknown,
        .drop => |drop| svc.verifyTableDropProjection(a, drop.table_id) catch return error.MetadataMutationOutcomeUnknown,
    };
    return result;
}

pub fn snapshotJson(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext) ![]u8 {
    try svc.ensureLinearizableReadWithContext(context);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    var snapshot = try store.systemCatalogSnapshot(alloc, svc.metadata_group_id);
    defer snapshot.deinit();
    return std.json.Stringify.valueAlloc(alloc, snapshot.value, .{});
}

pub fn settingSnapshotJson(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, scope: settings.Scope) ![]u8 {
    try context.ensureActive();
    try scope.validate();
    // Native callers carry the authenticated principal. The metadata HTTP
    // transport drops that identity, but authenticates the internal service;
    // public API ingress must derive Scope, never accept it from SQL text.
    if (context.principal) |principal| {
        if (scope.role_principal) |role| if (principal.kind != .user or !std.mem.eql(u8, role, principal.subject)) return error.Forbidden;
        const admitted = context.setting_read_principal orelse return error.Forbidden;
        if (!std.mem.eql(u8, admitted, scope.principal)) return error.Forbidden;
    }
    // This read interprets existing records and has no Raft effects. Mutating
    // defaults install the decoder barrier; do not probe or activate membership
    // on every credential-scoped read. The reply must echo the complete scope.
    try svc.ensureLinearizableReadWithContext(context);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    return store.sqlSettingSnapshotJson(alloc, svc.metadata_group_id, scope);
}

pub fn policyDefinitionReadJson(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, request: domain.PolicyRead) ![]u8 {
    if (!context.setting_admin) return error.Forbidden;
    try svc.ensureLinearizableReadWithContext(context);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    return store.policyDefinitionRead(alloc, svc.metadata_group_id, request);
}

pub fn policySnapshotJson(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, request: @import("antfly_local_sources").system_catalog_policies.SnapshotRequest) ![]u8 {
    try context.ensureActive();
    if (request.table_id == 0 or request.principal.len == 0 or request.database.len == 0) return error.InvalidRowPolicyRecord;
    // This principal-independent catalog read cannot assert roles. The API
    // separately mints a short-lived authenticated role proof, which the
    // owner verifies against this immutable serving generation.
    if (request.roles.len != 0) return error.RowPolicyAuthenticationRequired;
    if (context.principal != null) {
        const admitted = context.setting_read_principal orelse return error.Forbidden;
        if (!std.mem.eql(u8, admitted, request.principal)) return error.Forbidden;
    }
    try svc.ensureLinearizableReadWithContext(context);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    return store.sqlPolicySnapshotJson(alloc, svc.metadata_group_id, request.table_id, request.principal, request.database, request.roles);
}

pub fn policyInstallSnapshotJson(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, request: @import("antfly_local_sources").system_catalog_policies.InstallRequest) ![]u8 {
    try context.ensureActive();
    if (!context.row_policy_install_authority or request.table_id == 0 or
        request.expected_generation == 0 or request.expected_catalog_epoch == 0)
        return error.Forbidden;
    try svc.ensureLinearizableReadWithContext(context);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    return store.sqlPolicyInstallSnapshotJson(alloc, svc.metadata_group_id, request);
}

pub fn policyPublicationWorkJson(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, after_table_id: u64) ![]u8 {
    try context.ensureActive();
    if (!context.row_policy_install_authority) return error.Forbidden;
    try svc.ensureLinearizableReadWithContext(context);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    return store.sqlPolicyPublicationWorkJson(alloc, svc.metadata_group_id, after_table_id);
}

pub fn beginPolicyPublication(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, request: @import("antfly_local_sources").system_catalog_policies.BeginRequest) ![]u8 {
    if (!context.setting_admin or !context.row_policy_install_authority or request.table_id == 0) return error.Forbidden;
    try context.ensureActive();
    try svc.ensureLinearizableReadWithContext(context);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    const bytes = try store.sqlPolicyBeginCommandJson(alloc, svc.metadata_group_id, request);
    defer alloc.free(bytes);
    var command = try std.json.parseFromSlice(@import("antfly_local_sources").system_catalog_policies.PublicationCommand, alloc, bytes, .{});
    defer command.deinit();
    return mutatePolicyPublication(svc, alloc, context, command.value);
}

/// The reconciler supplies a precomputed owner cut and durable owner receipt;
/// metadata apply repeats the topology/ACK checks before committing. An
/// ambiguous proposal is reconciled by reading publication status, not by
/// blindly resubmitting a transition.
pub fn mutatePolicyPublication(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, command: @import("antfly_local_sources").system_catalog_policies.PublicationCommand) ![]u8 {
    if (!context.setting_admin or !context.row_policy_install_authority) return error.Forbidden;
    try context.ensureActive();
    const readiness = try svc.ensureTableTopologyProtocolReadyWithContext(context, @max(protocol.sql_row_policy_intent_version, if (command.expected_incarnation != null) protocol.guarded_publication_version else 0));
    svc.lockCatalogMutation();
    defer svc.unlockCatalogMutation();
    try svc.ensureLinearizableReadWithContext(context);
    try svc.validateTableTopologyProtocolReadinessWithContext(context, readiness);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    if (command.expected_incarnation) |incarnation| {
        const guard: operation.RequestContext = .{ .bound_catalog_incarnation = incarnation };
        try guard.checkMetadataIncarnation(try store.getMetadataIncarnation(svc.metadata_group_id));
    }
    const current = try store.systemCatalogMeta(alloc, svc.metadata_group_id);
    if (current.revision != command.expected_revision) return error.RowPolicyCatalogChanged;
    const bytes = try std.json.Stringify.valueAlloc(alloc, command, .{});
    defer alloc.free(bytes);
    if (bytes.len > domain.max_command_bytes) return error.CatalogCommandTooLarge;
    try context.ensureActive();
    const receipt = try @import("../metadata/service.zig").proposeCatalogWithContext(svc, context, .{ .apply_sql_policy_publication = bytes });
    svc.waitForTransitionAppliedWithContext(receipt, context) catch return error.MetadataMutationOutcomeUnknown;
    const observed = store.systemCatalogMeta(alloc, svc.metadata_group_id) catch return error.MetadataMutationOutcomeUnknown;
    var expected_hash: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(bytes, &expected_hash, .{});
    if (observed.revision != command.expected_revision + 1 or !std.mem.eql(u8, &observed.last_command, &expected_hash))
        return error.MetadataMutationOutcomeUnknown;
    return std.json.Stringify.valueAlloc(alloc, observed, .{});
}

pub fn serializePolicyDefinitionCommand(alloc: std.mem.Allocator, command: @import("antfly_local_sources").system_catalog_policies.Command) ![]u8 {
    var output: std.Io.Writer.Allocating = .init(alloc);
    defer output.deinit();
    var stream: std.json.Stringify = .{ .writer = &output.writer, .options = .{} };
    try @import("antfly_local_sources").storage_db_relational_integrity_json.write(command, &stream);
    return output.toOwnedSlice();
}

test "policy definition command serializes logical JSON literals without map pointers" {
    const alloc = std.testing.allocator;
    var literal = try std.json.parseFromSlice(std.json.Value, alloc, "{\"roles\":[\"reader\"],\"enabled\":true}", .{});
    defer literal.deinit();
    const command: @import("antfly_local_sources").system_catalog_policies.Command = .{
        .expected_revision = 1,
        .change = .{ .put = .{
            .id = 1,
            .generation = 1,
            .table_id = 2,
            .schema_version = 1,
            .schema_digest = @splat(1),
            .name = "p",
            .commands = .{ .select = true },
            .roles = &.{"reader"},
            .using = .{ .instructions = &.{.{ .type = .{ .kind = .boolean }, .operation = .{ .literal = literal.value } }}, .root = 0 },
        } },
    };
    const bytes = try serializePolicyDefinitionCommand(alloc, command);
    defer alloc.free(bytes);
    try std.testing.expect(std.mem.indexOf(u8, bytes, "\"enabled\":true") != null);
    var decoded = try std.json.parseFromSlice(@import("antfly_local_sources").system_catalog_policies.Command, alloc, bytes, .{});
    defer decoded.deinit();
    try std.testing.expect(decoded.value.change.put.using.?.instructions[0].operation.literal.object.get("enabled").?.bool);
}

const fk_publication = @import("../metadata/fk_generation_publication.zig");

pub fn fkPublicationCompletionJson(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, request: fk_publication.CompletionRequest) ![]u8 {
    if (!context.fk_generation_publication_authority) return error.Forbidden;
    try context.ensureActive();
    try svc.ensureLinearizableReadWithContext(context);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    return store.fkPublicationCompletionJson(alloc, svc.metadata_group_id, request);
}

pub fn sqlPublicationCompletionDecoder(input: @import("server_call.zig").Call) u16 {
    return switch (input) {
        .sql_completion_ready => protocol.sql_completion_admission_version,
        .sql_completion_reference_mutate => |command| switch (command.action) {
            .prepare, .abandon, .forget => protocol.sql_completion_admission_version,
            else => if (command.managed) protocol.sql_completion_owner_version else protocol.sql_completion_reference_version,
        },
        else => 0,
    };
}

pub fn callSqlPublicationCompletion(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, input: @import("server_call.zig").Call) ![]u8 {
    return switch (input) {
        .sql_completion_ready => blk: {
            if (!context.fk_generation_publication_authority) return error.Forbidden;
            _ = try svc.ensureTableTopologyProtocolReadyWithContext(context, protocol.sql_completion_admission_version);
            break :blk alloc.dupe(u8, "true");
        },
        .sql_completion_reference => |reference| blk: {
            if (!context.fk_generation_publication_authority) return error.Forbidden;
            try svc.ensureLinearizableReadWithContext(context);
            const store = svc.projectedStore() orelse return error.MissingMetadataStore;
            break :blk store.sqlCompletionReferenceJson(alloc, svc.metadata_group_id, reference);
        },
        .sql_completion_reference_mutate => |command| blk: {
            if (!context.fk_generation_publication_authority) return error.Forbidden;
            // Preserve the protocol-69 body for legacy references. Managed
            // retirement/checkpoint commands require every apply peer at v71.
            const bytes = if (command.managed)
                try std.json.Stringify.valueAlloc(alloc, command, .{})
            else
                try std.json.Stringify.valueAlloc(alloc, .{ .reference_id = command.reference_id, .owner = command.owner, .action = command.action }, .{});
            defer alloc.free(bytes);
            const readiness = try svc.ensureTableTopologyProtocolReadyWithContext(context, sqlPublicationCompletionDecoder(input));
            try svc.ensureLinearizableReadWithContext(context);
            svc.lockCatalogMutation();
            var held = true;
            defer if (held) svc.unlockCatalogMutation();
            try svc.validateTableTopologyProtocolReadinessWithContext(context, readiness);
            const store = svc.projectedStore() orelse return error.MissingMetadataStore;
            try store.preflightSqlCompletionReference(svc.metadata_group_id, bytes);
            context.markSQLSubmission();
            const receipt = try svc.proposeTransitionCommandWithReceipt(.{ .apply_sql_completion_reference = bytes });
            svc.unlockCatalogMutation();
            held = false;
            svc.waitForTransitionAppliedWithContext(receipt, context) catch return error.MetadataMutationOutcomeUnknown;
            const observed = try store.sqlCompletionReferenceJson(alloc, svc.metadata_group_id, command.reference_id);
            defer alloc.free(observed);
            const refs = @import("../metadata/sql/completion_references.zig");
            var status = try std.json.parseFromSlice(refs.Status, alloc, observed, .{});
            defer status.deinit();
            try refs.validateApplied(command, status.value);
            break :blk alloc.dupe(u8, "true");
        },
        .fk_publication_completion => |request| fkPublicationCompletionJson(svc, alloc, context, request),
        else => error.UnsupportedOperation,
    };
}

pub fn fkGenerationPublicationStatusJson(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, child_table_id: u64) ![]u8 {
    if (!context.fk_generation_publication_authority) return error.Forbidden;
    try context.ensureActive();
    try svc.ensureLinearizableReadWithContext(context);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    return store.fkGenerationPublicationStatusJson(alloc, svc.metadata_group_id, child_table_id);
}

pub fn fkGenerationPublicationWorkJson(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, after_child_table_id: u64) ![]u8 {
    if (!context.fk_generation_publication_authority) return error.Forbidden;
    try context.ensureActive();
    try svc.ensureLinearizableReadWithContext(context);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    return store.fkGenerationPublicationWorkJson(alloc, svc.metadata_group_id, after_child_table_id);
}

pub fn fkGenerationPublicationDecisionJson(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, request: fk_publication.DecisionRequest) ![]u8 {
    if (!context.fk_generation_publication_authority) return error.Forbidden;
    try context.ensureActive();
    try svc.ensureLinearizableReadWithContext(context);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    return store.fkGenerationPublicationDecisionJson(alloc, svc.metadata_group_id, request);
}

pub fn fkGenerationPublicationSourceDecisionJson(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, request: fk_publication.SourceDecisionRequest) ![]u8 {
    if (!context.fk_generation_publication_authority) return error.Forbidden;
    try context.ensureActive();
    try svc.ensureLinearizableReadWithContext(context);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    return store.fkGenerationPublicationSourceDecisionJson(alloc, svc.metadata_group_id, request);
}

pub fn relationalIndexStatusJson(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, request: @import("../metadata/relational_index/publication.zig").StatusRequest) ![]u8 {
    if (!context.setting_admin or !context.index_publication_authority) return error.Forbidden;
    try context.ensureActive();
    try request.validate();
    try svc.ensureLinearizableReadWithContext(context);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    return store.relationalIndexStatusJson(alloc, svc.metadata_group_id, request);
}

pub fn prepareRelationalIndexPublication(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, request: @import("../metadata/relational_index/publication.zig").PrepareRequest) ![]u8 {
    if (!context.setting_admin or !context.index_publication_authority) return error.Forbidden;
    try context.ensureActive();
    try request.validate();
    try svc.ensureLinearizableReadWithContext(context);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    return store.relationalIndexPrepareCutJson(alloc, svc.metadata_group_id, request);
}

pub fn beginRelationalIndexPublication(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, request: @import("../metadata/relational_index/publication.zig").BeginRequest) ![]u8 {
    const publication = @import("../metadata/relational_index/publication.zig");
    if (!context.setting_admin or !context.index_publication_authority) return error.Forbidden;
    try context.ensureActive();
    var prepared = try request.begin.plan.prepare(alloc);
    defer prepared.deinit();
    const observation = try request.observation(&prepared);
    const bytes = try std.json.Stringify.valueAlloc(alloc, request.begin, .{});
    defer alloc.free(bytes);
    if (bytes.len > publication.max_command_bytes) return error.CatalogCommandTooLarge;
    const readiness = try svc.ensureTableTopologyProtocolReadyWithContext(context, protocol.index_publication_head_version);
    try svc.ensureLinearizableReadWithContext(context);
    svc.lockCatalogMutation();
    var gate_held = true;
    defer if (gate_held) svc.unlockCatalogMutation();
    try svc.validateTableTopologyProtocolReadinessWithContext(context, readiness);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    try store.validateRelationalIndexBegin(svc.metadata_group_id, request, &prepared);
    try context.ensureActive();
    const receipt = try svc.proposeTransitionCommandWithReceipt(.{ .begin_relational_index_publication = bytes });
    svc.unlockCatalogMutation();
    gate_held = false;
    svc.waitForTransitionAppliedWithContext(receipt, context) catch return error.MetadataMutationOutcomeUnknown;
    const observed = store.relationalIndexAdmissionStatusJson(alloc, svc.metadata_group_id, observation) catch return error.MetadataMutationOutcomeUnknown;
    errdefer alloc.free(observed);
    var parsed = std.json.parseFromSlice(publication.AdmissionStatus, alloc, observed, .{}) catch return error.MetadataMutationOutcomeUnknown;
    defer parsed.deinit();
    if (!(parsed.value.isAdmitted(observation) catch return error.MetadataMutationOutcomeUnknown)) return error.MetadataMutationOutcomeUnknown;
    return observed;
}

test "relational index publication admission releases its gate and recovers lost replies without replay" {
    const publication = @import("../metadata/relational_index/publication.zig");
    const Mock = struct {
        metadata_group_id: u64 = 13,
        locked: bool = false,
        proposals: usize = 0,
        lose_reply: bool = false,
        store: Store,
        const Store = struct {
            head: @import("antfly_local_sources").storage_db_relational_index_publication_progress.Head,
            admitted: bool = false,
            pending: bool = false,
            conflict: bool = false,
            pub fn validateRelationalIndexBegin(self: *@This(), _: u64, request: publication.BeginRequest, prepared: *const publication.Prepared) !void {
                _ = try request.observation(prepared);
                if (self.conflict) return error.CatalogAlreadyExists;
                if (self.admitted) return error.GenerationPublicationChanged;
            }
            pub fn relationalIndexAdmissionStatusJson(self: *@This(), a: std.mem.Allocator, _: u64, request: publication.AdmissionRequest) ![]u8 {
                return std.json.Stringify.valueAlloc(a, publication.AdmissionStatus{ .metadata_incarnation = request.metadata_incarnation, .head = if (self.admitted) self.head else null, .replication_pending = self.pending }, .{});
            }
        };
        pub fn ensureTableTopologyProtocolReadyWithContext(_: *@This(), _: operation.RequestContext, version: u16) !u16 {
            return version;
        }
        pub fn ensureLinearizableReadWithContext(_: *@This(), _: operation.RequestContext) !void {}
        pub fn lockCatalogMutation(self: *@This()) void {
            std.debug.assert(!self.locked);
            self.locked = true;
        }
        pub fn unlockCatalogMutation(self: *@This()) void {
            std.debug.assert(self.locked);
            self.locked = false;
        }
        pub fn validateTableTopologyProtocolReadinessWithContext(self: *@This(), _: operation.RequestContext, _: u16) !void {
            try std.testing.expect(self.locked);
        }
        pub fn projectedStore(self: *@This()) ?*Store {
            return &self.store;
        }
        pub fn proposeTransitionCommandWithReceipt(self: *@This(), command: storage.TransitionCommand) !u64 {
            try std.testing.expect(self.locked);
            try std.testing.expect(command == .begin_relational_index_publication);
            self.proposals += 1;
            self.store.admitted = true;
            return 1;
        }
        pub fn waitForTransitionAppliedWithContext(self: *@This(), _: u64, _: operation.RequestContext) !void {
            try std.testing.expect(!self.locked);
            if (self.lose_reply) return error.Timeout;
        }
    };
    const alloc = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const plan = try publication.testing.plan(arena.allocator());
    var prepared = try plan.prepare(alloc);
    defer prepared.deinit();
    const request: publication.BeginRequest = .{ .metadata_incarnation = @splat('1'), .begin = .{ .plan = plan } };
    const observation = try request.observation(&prepared);
    const context: operation.RequestContext = .{ .setting_admin = true, .index_publication_authority = true };
    var svc: Mock = .{ .store = .{ .head = prepared.head } };
    try std.testing.expectError(error.Forbidden, beginRelationalIndexPublication(&svc, alloc, .{ .setting_admin = true }, request));
    try std.testing.expectError(error.Forbidden, beginRelationalIndexPublication(&svc, alloc, .{ .index_publication_authority = true }, request));
    try std.testing.expectEqual(@as(usize, 0), svc.proposals);
    const bytes = try beginRelationalIndexPublication(&svc, alloc, context, request);
    defer alloc.free(bytes);
    var status = try std.json.parseFromSlice(publication.AdmissionStatus, alloc, bytes, .{});
    defer status.deinit();
    try std.testing.expect(try status.value.isAdmitted(observation));
    try std.testing.expectEqual(@as(usize, 1), svc.proposals);
    try std.testing.expect(!svc.locked);
    svc = .{ .store = .{ .head = prepared.head, .conflict = true } };
    try std.testing.expectError(error.CatalogAlreadyExists, beginRelationalIndexPublication(&svc, alloc, context, request));
    try std.testing.expectEqual(@as(usize, 0), svc.proposals);
    try std.testing.expect(!svc.locked);
    svc = .{ .store = .{ .head = prepared.head }, .lose_reply = true };
    try std.testing.expectError(error.MetadataMutationOutcomeUnknown, beginRelationalIndexPublication(&svc, alloc, context, request));
    const recovered = try relationalIndexAdmissionStatusJson(&svc, alloc, context, observation);
    defer alloc.free(recovered);
    var recovered_status = try std.json.parseFromSlice(publication.AdmissionStatus, alloc, recovered, .{});
    defer recovered_status.deinit();
    try std.testing.expect(try recovered_status.value.isAdmitted(observation));
    try std.testing.expectEqual(@as(usize, 1), svc.proposals);
    svc = .{ .store = .{ .head = prepared.head, .pending = true } };
    try std.testing.expectError(error.MetadataMutationOutcomeUnknown, beginRelationalIndexPublication(&svc, alloc, context, request));
    try std.testing.expectEqual(@as(usize, 1), svc.proposals);
    try std.testing.expect(!svc.locked);
}

pub fn relationalIndexAdmissionStatusJson(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, request: @import("../metadata/relational_index/publication.zig").AdmissionRequest) ![]u8 {
    if (!context.index_publication_authority) return error.Forbidden;
    try context.ensureActive();
    try request.validate();
    try svc.ensureLinearizableReadWithContext(context);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    return store.relationalIndexAdmissionStatusJson(alloc, svc.metadata_group_id, request);
}

test "relational index publication admission status requires authority and a linearizable cut" {
    const publication = @import("../metadata/relational_index/publication.zig");
    const Mock = struct {
        metadata_group_id: u64 = 13,
        reads: usize = 0,
        store: Store = .{},
        const Store = struct {
            calls: usize = 0,
            pub fn relationalIndexAdmissionStatusJson(self: *@This(), alloc: std.mem.Allocator, group: u64, request: publication.AdmissionRequest) ![]u8 {
                try std.testing.expectEqual(@as(u64, 13), group);
                try request.validate();
                self.calls += 1;
                return alloc.dupe(u8, "{}");
            }
        };
        pub fn ensureLinearizableReadWithContext(self: *@This(), context: operation.RequestContext) !void {
            try context.ensureActive();
            self.reads += 1;
        }
        pub fn projectedStore(self: *@This()) ?*Store {
            return &self.store;
        }
    };
    var svc: Mock = .{};
    const request: publication.AdmissionRequest = .{ .table_id = 17, .id = @splat(1), .plan_digest = @splat(2), .metadata_incarnation = @splat(3) };
    try std.testing.expectError(error.Forbidden, relationalIndexAdmissionStatusJson(&svc, std.testing.allocator, .{}, request));
    var invalid = request;
    invalid.table_id = 0;
    try std.testing.expectError(error.InvalidGenerationPublication, relationalIndexAdmissionStatusJson(&svc, std.testing.allocator, .{ .index_publication_authority = true }, invalid));
    try std.testing.expectEqual(@as(usize, 0), svc.reads);
    try std.testing.expectEqual(@as(usize, 0), svc.store.calls);
    const bytes = try relationalIndexAdmissionStatusJson(&svc, std.testing.allocator, .{ .index_publication_authority = true }, request);
    defer std.testing.allocator.free(bytes);
    try std.testing.expectEqual(@as(usize, 1), svc.reads);
    try std.testing.expectEqual(@as(usize, 1), svc.store.calls);
}

pub fn relationalIndexOwnerAckStatusJson(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, request: @import("../metadata/relational_index/publication.zig").Ack) ![]u8 {
    if (!context.index_publication_authority) return error.Forbidden;
    try context.ensureActive();
    try request.validate();
    try svc.ensureLinearizableReadWithContext(context);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    return store.relationalIndexOwnerAckStatusJson(alloc, svc.metadata_group_id, request);
}

pub fn relationalIndexPublicationDecisionStatusJson(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, request: @import("../metadata/relational_index/publication.zig").DecidePublish) ![]u8 {
    if (!context.index_publication_authority) return error.Forbidden;
    try context.ensureActive();
    try request.validate();
    try svc.ensureLinearizableReadWithContext(context);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    return store.relationalIndexPublicationDecisionStatusJson(alloc, svc.metadata_group_id, request);
}

pub fn decideRelationalIndexPublication(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, request: @import("../metadata/relational_index/publication.zig").DecidePublish) ![]u8 {
    return decideRelationalIndex(svc, alloc, context, request, false);
}

pub fn cancelRelationalIndexPublication(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, request: @import("../metadata/relational_index/publication.zig").CancelDecision) ![]u8 {
    return decideRelationalIndex(svc, alloc, context, request, true);
}

pub fn relationalIndexCancellationStatusJson(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, request: @import("../metadata/relational_index/publication.zig").CancelDecision) ![]u8 {
    if (!context.index_publication_authority) return error.Forbidden;
    try context.ensureActive();
    try request.validate();
    try svc.ensureLinearizableReadWithContext(context);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    return store.relationalIndexCancellationStatusJson(alloc, svc.metadata_group_id, request);
}

/// Both irreversible publication and pre-publication cancellation share the
/// same proposal/uncertainty boundary. Neither holds the gate while waiting.
fn decideRelationalIndex(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, request: anytype, comptime cancel: bool) ![]u8 {
    if (!context.index_publication_authority) return error.Forbidden;
    try context.ensureActive();
    try request.validate();
    const readiness = try svc.ensureTableTopologyProtocolReadyWithContext(context, protocol.index_publication_decision_version);
    try svc.ensureLinearizableReadWithContext(context);
    svc.lockCatalogMutation();
    var gate_held = true;
    defer if (gate_held) svc.unlockCatalogMutation();
    try svc.validateTableTopologyProtocolReadinessWithContext(context, readiness);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    if (comptime cancel) try store.validateRelationalIndexCancellation(svc.metadata_group_id, request) else try store.validateRelationalIndexPublicationDecision(svc.metadata_group_id, request);
    try context.ensureActive();
    const receipt = try svc.proposeTransitionCommandWithReceipt(if (comptime cancel) .{ .cancel_relational_index_publication = request } else .{ .decide_relational_index_publication = request });
    svc.unlockCatalogMutation();
    gate_held = false;
    svc.waitForTransitionAppliedWithContext(receipt, context) catch return error.MetadataMutationOutcomeUnknown;
    const publication = @import("../metadata/relational_index/publication.zig");
    const observed = (if (comptime cancel) store.relationalIndexCancellationStatusJson(alloc, svc.metadata_group_id, request) else store.relationalIndexPublicationDecisionStatusJson(alloc, svc.metadata_group_id, request)) catch return error.MetadataMutationOutcomeUnknown;
    errdefer alloc.free(observed);
    var parsed = std.json.parseFromSlice(if (cancel) publication.CancellationStatus else publication.DecisionStatus, alloc, observed, .{}) catch return error.MetadataMutationOutcomeUnknown;
    defer parsed.deinit();
    const confirmed = (if (comptime cancel) parsed.value.isCanceled(request) else parsed.value.isDecided(request)) catch return error.MetadataMutationOutcomeUnknown;
    if (!confirmed) return error.MetadataMutationOutcomeUnknown;
    return observed;
}

pub fn acknowledgeRelationalIndexOwner(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, request: @import("../metadata/relational_index/publication.zig").Ack) ![]u8 {
    if (!context.index_publication_authority) return error.Forbidden;
    try context.ensureActive();
    try request.validate();
    const required = if (request.signed.mldsa87 != null or request.owner_mldsa87 != null) ProofPolicy.index_publication.version() else protocol.index_publication_head_version;
    const readiness = try svc.ensureTableTopologyProtocolReadyWithContext(context, required);
    try svc.ensureLinearizableReadWithContext(context);
    svc.lockCatalogMutation();
    var gate_held = true;
    defer if (gate_held) svc.unlockCatalogMutation();
    try svc.validateTableTopologyProtocolReadinessWithContext(context, readiness);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    const bytes = try std.json.Stringify.valueAlloc(alloc, request, .{});
    defer alloc.free(bytes);
    const publication = @import("../metadata/relational_index/publication.zig");
    if (bytes.len > publication.max_ack_bytes) return error.CatalogCommandTooLarge;
    try store.validateRelationalIndexOwnerAck(svc.metadata_group_id, bytes);
    try context.ensureActive();
    const receipt = try svc.proposeTransitionCommandWithReceipt(.{ .ack_relational_index_publication = bytes });
    svc.unlockCatalogMutation();
    gate_held = false;
    svc.waitForTransitionAppliedWithContext(receipt, context) catch return error.MetadataMutationOutcomeUnknown;
    const observed = store.relationalIndexOwnerAckStatusJson(alloc, svc.metadata_group_id, request) catch return error.MetadataMutationOutcomeUnknown;
    errdefer alloc.free(observed);
    var parsed = std.json.parseFromSlice(publication.AckStatus, alloc, observed, .{}) catch return error.MetadataMutationOutcomeUnknown;
    defer parsed.deinit();
    if (!(parsed.value.isAcknowledged(request) catch return error.MetadataMutationOutcomeUnknown)) return error.MetadataMutationOutcomeUnknown;
    return observed;
}

pub fn callScopeRetirement(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, input: @import("server_call.zig").Call) ![]u8 {
    return switch (input) {
        .scope_retirement_work, .scope_retirement_manifest => blk: {
            if (!context.setting_admin or !context.schema_validation_authority) return error.Forbidden;
            try svc.ensureLinearizableReadWithContext(context);
            const store = svc.projectedStore() orelse return error.MissingMetadataStore;
            break :blk if (input == .scope_retirement_work) store.scopeRetirementWorkJson(alloc, svc.metadata_group_id, input.scope_retirement_work) else store.scopeRetirementManifestJson(alloc, svc.metadata_group_id, input.scope_retirement_manifest);
        },
        .scope_retirement_submit => |request| submitScopeRetirement(svc, alloc, context, request),
        .scope_retirement_observation => |query| blk: {
            if (!context.setting_admin or !context.schema_validation_authority) return error.Forbidden;
            try svc.ensureLinearizableReadWithContext(context);
            const store = svc.projectedStore() orelse return error.MissingMetadataStore;
            break :blk store.scopeRetirementObservationJson(alloc, svc.metadata_group_id, query);
        },
        .scope_retirement_prepare => |request| blk: {
            if (!context.setting_admin) return error.Forbidden;
            _ = try svc.ensureTableTopologyProtocolReadyWithContext(context, protocol.foreign_key_directory_version);
            try svc.ensureLinearizableReadWithContext(context);
            const store = svc.projectedStore() orelse return error.MissingMetadataStore;
            break :blk store.prepareScopeRetirementManifestJsonWithContext(alloc, svc.metadata_group_id, request, context);
        },
        else => unreachable,
    };
}

pub fn callSqlRelationLifecycle(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, input: @import("server_call.zig").Call) ![]u8 {
    if (!context.setting_admin) return error.Forbidden;
    if (input == .sql_relation_boot_submit)
        return @import("../metadata/sql/relation_lifecycle/boot_service.zig").submit(svc, alloc, context, input.sql_relation_boot_submit);
    _ = try svc.ensureTableTopologyProtocolReadyWithContext(context, protocol.sql_relation_persistence_version);
    try svc.ensureLinearizableReadWithContext(context);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    return switch (input) {
        .sql_relation_boot_read => |query| store.sqlRelationBootJson(alloc, svc.metadata_group_id, query),
        .sql_relation_lifetime_page => |query| store.sqlRelationLifetimesJson(alloc, svc.metadata_group_id, query.selection, query.after, query.limit, query.include_hidden),
        else => unreachable,
    };
}

/// Submit once, observe exactly, never turn a lost wait/read into nonadmission.
/// Callers retain the immutable command/receipt identity for status recovery.
pub fn submitScopeRetirement(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, request: @import("../metadata/retirement/scope/wire.zig").Request) ![]u8 {
    if (!context.schema_validation_authority or !context.setting_admin) return error.Forbidden;
    try context.ensureActive();
    const command = try request.encodeAlloc(alloc);
    defer alloc.free(command);
    return submitScopeRetirementEncoded(svc, alloc, context, command);
}

pub fn submitScopeRetirementEncoded(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, command: []const u8) ![]u8 {
    const wire = @import("../metadata/retirement/scope/wire.zig");
    if (!context.schema_validation_authority or !context.setting_admin) return error.Forbidden;
    try context.ensureActive();
    const readiness = try svc.ensureTableTopologyProtocolReadyWithContext(context, protocol.sql_scope_retirement_version);
    try svc.ensureLinearizableReadWithContext(context);
    svc.lockCatalogMutation();
    var locked = true;
    defer if (locked) svc.unlockCatalogMutation();
    try svc.validateTableTopologyProtocolReadinessWithContext(context, readiness);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    const checked = try store.scopeRetirementPreflightJson(alloc, svc.metadata_group_id, command);
    defer alloc.free(checked);
    var query = try std.json.parseFromSlice(wire.Query, alloc, checked, .{});
    defer query.deinit();
    const prior = try store.scopeRetirementObservationJson(alloc, svc.metadata_group_id, query.value);
    var owned = true;
    defer if (owned) alloc.free(prior);
    var previous = try std.json.parseFromSlice(wire.Observation, alloc, prior, .{});
    defer previous.deinit();
    if (previous.value.outcome != null) {
        owned = false;
        return prior;
    }
    try context.ensureActive();
    const receipt = try @import("../metadata/service.zig").proposeCatalogWithContext(svc, context, .{ .apply_scope_retirement = command });
    svc.unlockCatalogMutation();
    locked = false;
    svc.waitForTransitionAppliedWithContext(receipt, context) catch return error.MetadataMutationOutcomeUnknown;
    const bytes = store.scopeRetirementObservationJson(alloc, svc.metadata_group_id, query.value) catch return error.MetadataMutationOutcomeUnknown;
    errdefer alloc.free(bytes);
    var observed = std.json.parseFromSlice(wire.Observation, alloc, bytes, .{}) catch return error.MetadataMutationOutcomeUnknown;
    defer observed.deinit();
    observed.value.requireFor(query.value) catch return error.MetadataMutationOutcomeUnknown;
    if (observed.value.outcome == null) return error.MetadataMutationOutcomeUnknown;
    return bytes;
}

pub fn submitTableRetirement(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, command: []const u8) ![]u8 {
    if (!context.schema_validation_authority or !context.setting_admin) return error.Forbidden;
    try context.ensureActive();
    const wire = @import("../metadata/schema_reader_wire.zig");
    const minimum = if (wire.requiresScopeRetirementAuthority(command)) protocol.sql_scope_retirement_version else protocol.table_retirement_public_version;
    const readiness = try svc.ensureTableTopologyProtocolReadyWithContext(context, if (wire.requiresFkGenerationMldsa87(command)) @max(minimum, ProofPolicy.fk_generation.version()) else minimum);
    try svc.ensureLinearizableReadWithContext(context);
    svc.lockCatalogMutation();
    var gate_held = true;
    defer if (gate_held) svc.unlockCatalogMutation();
    try svc.validateTableTopologyProtocolReadinessWithContext(context, readiness);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    const checked = try store.tableRetirementPreflightJson(alloc, svc.metadata_group_id, command);
    defer alloc.free(checked);
    var expected = try std.json.parseFromSlice(@import("../metadata/retirement/table/receipt.zig").Request, alloc, checked, .{});
    defer expected.deinit();
    const prior = try store.tableRetirementReceiptJson(alloc, svc.metadata_group_id, expected.value);
    var prior_owned = true;
    defer if (prior_owned) alloc.free(prior);
    var observed = try std.json.parseFromSlice(@import("../metadata/retirement/table/receipt.zig").Observation, alloc, prior, .{});
    defer observed.deinit();
    try observed.value.requireFor(expected.value);
    if (observed.value.accepted) {
        prior_owned = false;
        return prior;
    }
    try context.ensureActive();
    const receipt = try @import("../metadata/service.zig").proposeCatalogWithContext(svc, context, .{ .apply_table_retirement = command });
    svc.unlockCatalogMutation();
    gate_held = false;
    svc.waitForTransitionAppliedWithContext(receipt, context) catch return error.MetadataMutationOutcomeUnknown;
    const bytes = store.tableRetirementReceiptJson(alloc, svc.metadata_group_id, expected.value) catch return error.MetadataMutationOutcomeUnknown;
    errdefer alloc.free(bytes);
    var accepted = std.json.parseFromSlice(@import("../metadata/retirement/table/receipt.zig").Observation, alloc, bytes, .{}) catch return error.MetadataMutationOutcomeUnknown;
    defer accepted.deinit();
    accepted.value.requireFor(expected.value) catch return error.MetadataMutationOutcomeUnknown;
    if (!accepted.value.accepted) return error.MetadataMutationOutcomeUnknown;
    return bytes;
}

fn readTableRetirement(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, request_call: @import("server_call.zig").Call) ![]u8 {
    if (!context.schema_validation_authority or !context.setting_admin) return error.Forbidden;
    _ = try svc.ensureTableTopologyProtocolReadyWithContext(context, protocol.table_retirement_public_version);
    try svc.ensureLinearizableReadWithContext(context);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    return switch (request_call) {
        .table_retirement_receipt => |r| store.tableRetirementReceiptJson(alloc, svc.metadata_group_id, r),
        .table_retirement_queue => |after| store.tableRetirementQueueJson(alloc, svc.metadata_group_id, after),
        .table_retirement_effects => |lookup| store.tableRetirementEffectsJson(alloc, svc.metadata_group_id, lookup),
        .table_retirement_owner_work => |lookup| store.tableRetirementWorkJson(alloc, svc.metadata_group_id, lookup),
        else => error.InvalidCatalogMutation,
    };
}

pub fn callTableRetirement(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, input: @import("server_call.zig").Call) ![]u8 {
    return switch (input) {
        .table_retirement_submit => |command| submitTableRetirement(svc, alloc, context, command),
        .table_retirement_receipt, .table_retirement_queue, .table_retirement_effects, .table_retirement_owner_work => readTableRetirement(svc, alloc, context, input),
        .table_retirement_prepare => |guard| blk: {
            if (!context.setting_admin) return error.Forbidden;
            _ = try svc.ensureTableTopologyProtocolReadyWithContext(context, protocol.foreign_key_directory_version);
            try svc.ensureLinearizableReadWithContext(context);
            const store = svc.projectedStore() orelse return error.MissingMetadataStore;
            break :blk store.prepareTableRetirementManifestJsonWithContext(alloc, svc.metadata_group_id, guard, context);
        },
        else => error.InvalidCatalogMutation,
    };
}

pub fn submitSchemaValidation(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, command: []const u8) ![]u8 {
    if (!context.schema_validation_authority) return error.Forbidden;
    const ledger = @import("../metadata/schema_validation/ledger.zig");
    const receipts = @import("../metadata/schema_validation/receipt.zig");
    if (ledger.requiresAdmissionAuthority(command) and !context.setting_admin) return error.Forbidden;
    try context.ensureActive();
    if (command.len == 0 or command.len > ledger.max_command_bytes) return error.InvalidGenerationPublication;
    const readiness = try svc.ensureTableTopologyProtocolReadyWithContext(context, ledger.requiredDecoderVersion(command));
    try svc.ensureLinearizableReadWithContext(context);
    svc.lockCatalogMutation();
    var gate_held = true;
    defer if (gate_held) svc.unlockCatalogMutation();
    try svc.validateTableTopologyProtocolReadinessWithContext(context, readiness);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    const preflight = try store.schemaValidationPreflightJson(alloc, svc.metadata_group_id, command);
    defer alloc.free(preflight);
    var expected = try std.json.parseFromSlice(receipts.Request, alloc, preflight, .{});
    defer expected.deinit();
    try expected.value.validate();
    if (expected.value.lookup.group != svc.metadata_group_id) return error.InvalidGenerationPublication;
    // Preflight is read-only. Repeated exact acceptance needs neither a new
    // proposal nor another durable receipt key, even after later phases.
    const prior = try store.schemaValidationReceiptJson(alloc, svc.metadata_group_id, expected.value);
    var prior_owned = true;
    defer if (prior_owned) alloc.free(prior);
    var observed = try std.json.parseFromSlice(receipts.Observation, alloc, prior, .{});
    defer observed.deinit();
    if (try observed.value.isAcknowledged(expected.value)) {
        prior_owned = false;
        return prior;
    }
    try context.ensureActive();
    const receipt = try @import("../metadata/service.zig").proposeCatalogWithContext(svc, context, .{ .apply_schema_validation = command });
    svc.unlockCatalogMutation();
    gate_held = false;
    svc.waitForTransitionAppliedWithContext(receipt, context) catch return error.MetadataMutationOutcomeUnknown;
    const bytes = store.schemaValidationReceiptJson(alloc, svc.metadata_group_id, expected.value) catch return error.MetadataMutationOutcomeUnknown;
    errdefer alloc.free(bytes);
    var accepted = std.json.parseFromSlice(receipts.Observation, alloc, bytes, .{}) catch return error.MetadataMutationOutcomeUnknown;
    defer accepted.deinit();
    if (!(accepted.value.isAcknowledged(expected.value) catch return error.MetadataMutationOutcomeUnknown)) return error.MetadataMutationOutcomeUnknown;
    return bytes;
}

test "system catalog schema validation submissions preflight once observe exact acceptance and never replay uncertainty" {
    const receipts = @import("../metadata/schema_validation/receipt.zig");
    const ledger = @import("../metadata/schema_validation/ledger.zig");
    const barriers = @import("../metadata/schema_validation/publication.zig");
    const Fixture = struct {
        request: receipts.Request,
        initial: barriers.Head,
        terminal: barriers.Head,
        command: []const u8,
        readiness_error: ?anyerror = null,
        stale: bool = false,
        absent: bool = false,
        preflight_error: ?anyerror = null,
        proposal_error: ?anyerror = null,
        wait_error: bool = false,
        read_error: bool = false,
        malformed: bool = false,
        mismatched: bool = false,
        accepted: bool = false,
        locked: bool = false,
        readiness: usize = 0,
        barriers: usize = 0,
        preflights: usize = 0,
        reads: usize = 0,
        proposals: usize = 0,
        waits: usize = 0,
        metadata_group_id: u64 = 21,
        fn ensureTableTopologyProtocolReadyWithContext(self: *@This(), _: operation.RequestContext, version: u16) !u64 {
            try std.testing.expectEqual(protocol.schema_validation_publication_version, version);
            self.readiness += 1;
            if (self.readiness_error) |err| return err;
            return 42;
        }
        fn ensureLinearizableReadWithContext(self: *@This(), _: operation.RequestContext) !void {
            try std.testing.expect(!self.locked);
            self.barriers += 1;
        }
        fn lockCatalogMutation(self: *@This()) void {
            std.debug.assert(!self.locked);
            self.locked = true;
        }
        fn unlockCatalogMutation(self: *@This()) void {
            std.debug.assert(self.locked);
            self.locked = false;
        }
        fn validateTableTopologyProtocolReadinessWithContext(self: *@This(), _: operation.RequestContext, value: u64) !void {
            try std.testing.expect(self.locked);
            try std.testing.expectEqual(@as(u64, 42), value);
            if (self.stale) return error.GenerationPublicationChanged;
        }
        fn projectedStore(self: *@This()) ?*@This() {
            return if (self.absent) null else self;
        }
        fn schemaValidationPreflightJson(self: *@This(), alloc: std.mem.Allocator, group: u64, bytes: []const u8) ![]u8 {
            try std.testing.expect(self.locked);
            try std.testing.expectEqual(self.metadata_group_id, group);
            try std.testing.expectEqualSlices(u8, self.command, bytes);
            self.preflights += 1;
            if (self.preflight_error) |err| return err;
            return std.json.Stringify.valueAlloc(alloc, self.request, .{});
        }
        fn schemaValidationReceiptJson(self: *@This(), alloc: std.mem.Allocator, _: u64, request: receipts.Request) ![]u8 {
            try std.testing.expectEqualDeep(self.request, request);
            try std.testing.expectEqual(self.proposals == 0, self.locked);
            self.reads += 1;
            if (self.proposals != 0) {
                if (self.read_error) return error.MetadataReplicationPending;
                if (self.malformed) return alloc.dupe(u8, "{}");
            }
            var result: receipts.Observation = .{ .lookup = self.request.lookup, .head = if (self.accepted) self.terminal else self.initial, .observed = if (self.accepted) self.request.expected else null };
            if (self.mismatched and self.proposals != 0) result.lookup.plan_digest[0] ^= 1;
            return std.json.Stringify.valueAlloc(alloc, result, .{});
        }
        pub fn proposeTransitionCommandWithReceipt(self: *@This(), command: storage.TransitionCommand) !u64 {
            try std.testing.expect(self.locked);
            try std.testing.expect(command == .apply_schema_validation);
            try std.testing.expectEqualSlices(u8, self.command, command.apply_schema_validation);
            self.proposals += 1;
            if (self.proposal_error) |err| return err;
            self.accepted = true;
            return 9;
        }
        fn waitForTransitionAppliedWithContext(self: *@This(), receipt: u64, _: operation.RequestContext) !void {
            try std.testing.expect(!self.locked);
            try std.testing.expectEqual(@as(u64, 9), receipt);
            self.waits += 1;
            if (self.wait_error) return error.DeadlineExceeded;
        }
    };
    const a = std.testing.allocator;
    const head: barriers.Head = .{ .metadata_group_id = 21, .metadata_incarnation = @splat('1'), .id = @splat(1), .plan_digest = @splat(2), .table_id = 7, .owner_count = 2 };
    const terminal = try head.cancel(1, .requested);
    const lookup = ledger.Lookup.fromHead(head);
    const command = try std.json.Stringify.valueAlloc(a, ledger.Command{ .cancel = .{ .decision = .{ .lookup = lookup, .revision = 1 }, .failure = .requested } }, .{});
    defer a.free(command);
    const request: receipts.Request = .{ .lookup = lookup, .expected = .{ .cancellation = .{ .decision = .{ .revision = 1, .digest = try terminal.cancellationDecision() }, .failure = .requested } } };
    const initial: Fixture = .{ .request = request, .initial = head, .terminal = terminal, .command = command };
    const context: operation.RequestContext = .{ .schema_validation_authority = true };
    var svc = initial;
    for ([_]operation.RequestContext{ .{}, .{ .setting_admin = true }, .{ .index_publication_authority = true } }) |denied| {
        try std.testing.expectError(error.Forbidden, submitSchemaValidation(&svc, a, denied, command));
    }
    try std.testing.expectError(error.Forbidden, submitSchemaValidation(&svc, a, context, "SVBI\x01\x00\x00\x00"));
    try std.testing.expectEqual(@as(usize, 0), svc.readiness);
    var expired = context;
    expired.deadline_ns = 0;
    try std.testing.expectError(error.DeadlineExceeded, submitSchemaValidation(&svc, a, expired, command));
    svc.readiness_error = error.TableTopologyProtocolUpgradeRequired;
    try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, submitSchemaValidation(&svc, a, context, command));
    try std.testing.expectEqual(@as(usize, 0), svc.preflights);
    svc = initial;
    svc.stale = true;
    try std.testing.expectError(error.GenerationPublicationChanged, submitSchemaValidation(&svc, a, context, command));
    try std.testing.expect(!svc.locked);
    try std.testing.expectEqual(@as(usize, 0), svc.proposals);
    svc = initial;
    svc.preflight_error = error.StoreRootEnrollmentChanged;
    try std.testing.expectError(error.StoreRootEnrollmentChanged, submitSchemaValidation(&svc, a, context, command));
    try std.testing.expect(!svc.locked);
    try std.testing.expectEqual(@as(usize, 0), svc.proposals);
    var submitted = false;
    var tracked = context;
    tracked.sql_completion_submission = &submitted;
    svc = initial;
    svc.preflight_error = error.CatalogOccupancyNotReady;
    try std.testing.expectError(error.CatalogOccupancyNotReady, submitSchemaValidation(&svc, a, tracked, command));
    try std.testing.expect(!submitted);
    svc = initial;
    svc.wait_error = true;
    try std.testing.expectError(error.MetadataMutationOutcomeUnknown, submitSchemaValidation(&svc, a, tracked, command));
    try std.testing.expect(submitted);
    for (0..7) |mode| {
        svc = initial;
        svc.wait_error = mode == 1;
        svc.read_error = mode == 2;
        svc.malformed = mode == 3;
        svc.mismatched = mode == 4;
        svc.accepted = mode == 5;
        svc.proposal_error = if (mode == 6) error.NotLeader else null;
        if (mode >= 1 and mode <= 4) {
            try std.testing.expectError(error.MetadataMutationOutcomeUnknown, submitSchemaValidation(&svc, a, context, command));
        } else if (mode == 6) {
            try std.testing.expectError(error.NotLeader, submitSchemaValidation(&svc, a, context, command));
        } else {
            const bytes = try submitSchemaValidation(&svc, a, context, command);
            defer a.free(bytes);
            var accepted = try std.json.parseFromSlice(receipts.Observation, a, bytes, .{});
            defer accepted.deinit();
            try std.testing.expect(try accepted.value.isAcknowledged(request));
        }
        try std.testing.expect(!svc.locked);
        try std.testing.expectEqual(@as(usize, 1), svc.preflights);
        try std.testing.expectEqual(@as(usize, if (mode == 5) 0 else 1), svc.proposals);
        try std.testing.expectEqual(@as(usize, if (mode == 5 or mode == 6) 0 else 1), svc.waits);
    }
}

pub fn schemaValidationReceiptRead(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, request: @import("../metadata/schema_validation/receipt.zig").Request) ![]u8 {
    if (!context.schema_validation_authority) return error.Forbidden;
    try request.validate();
    try context.ensureActive();
    if (request.lookup.group != svc.metadata_group_id) return error.InvalidGenerationPublication;
    try svc.ensureLinearizableReadWithContext(context);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    return store.schemaValidationReceiptJson(alloc, svc.metadata_group_id, request);
}

test "system catalog schema validation receipts require narrow authority without proposing mutations" {
    const receipts = @import("../metadata/schema_validation/receipt.zig");
    const Fake = struct {
        metadata_group_id: u64 = 21,
        barriers: usize = 0,
        available: bool = true,
        store: Store = .{},
        const Store = struct {
            reads: usize = 0,
            pub fn schemaValidationReceiptJson(self: *@This(), a: std.mem.Allocator, _: u64, request: receipts.Request) ![]u8 {
                self.reads += 1;
                return std.json.Stringify.valueAlloc(a, receipts.Observation{ .lookup = request.lookup }, .{});
            }
        };
        pub fn ensureLinearizableReadWithContext(self: *@This(), context: operation.RequestContext) !void {
            try context.ensureActive();
            self.barriers += 1;
        }
        pub fn projectedStore(self: *@This()) ?*Store {
            return if (self.available) &self.store else null;
        }
    };
    const a = std.testing.allocator;
    var svc: Fake = .{};
    const request: receipts.Request = .{ .lookup = .{ .group = 21, .table = 7, .id = @splat(1), .metadata_incarnation = @splat('1'), .plan_digest = @splat(2) }, .expected = .admission };
    for ([_]operation.RequestContext{ .{}, .{ .setting_admin = true }, .{ .index_publication_authority = true } }) |untrusted|
        try std.testing.expectError(error.Forbidden, schemaValidationReceiptRead(&svc, a, untrusted, request));
    try std.testing.expectEqual(0, svc.barriers);
    const context: operation.RequestContext = .{ .schema_validation_authority = true };
    try std.testing.expectError(error.DeadlineExceeded, schemaValidationReceiptRead(&svc, a, .{ .schema_validation_authority = true, .deadline_ns = 0 }, request));
    svc.metadata_group_id = 22;
    try std.testing.expectError(error.InvalidGenerationPublication, schemaValidationReceiptRead(&svc, a, context, request));
    svc.metadata_group_id = 21;
    svc.available = false;
    try std.testing.expectError(error.MissingMetadataStore, schemaValidationReceiptRead(&svc, a, context, request));
    svc.available = true;
    const bytes = try schemaValidationReceiptRead(&svc, a, context, request);
    defer a.free(bytes);
    var observed = try std.json.parseFromSlice(receipts.Observation, a, bytes, .{});
    defer observed.deinit();
    try std.testing.expect(!try observed.value.isAcknowledged(request));
    try std.testing.expectEqual(1, svc.store.reads);
    try std.testing.expectEqual(2, svc.barriers);
}

pub fn schemaValidationPrepare(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, request: @import("../metadata/schema_validation/admission.zig").Request) ![]u8 {
    if (!context.setting_admin or !context.schema_validation_authority) return error.Forbidden;
    try request.validate();
    try context.ensureActive();
    // Activate only the decoder cohort, never a table/job reservation. A new
    // cluster must not need a previous job to make its first preparation legal.
    _ = try svc.ensureTableTopologyProtocolReadyWithContext(context, if (request.selection == .object_rename) protocol.sql_object_annotations_version else protocol.schema_validation_publication_version);
    try svc.ensureLinearizableReadWithContext(context);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    return store.schemaValidationPrepareCut(alloc, svc.metadata_group_id, request);
}

pub fn schemaValidationWork(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, request: @import("../metadata/schema_validation/work.zig").Query) ![]u8 {
    if (!context.schema_validation_authority) return error.Forbidden;
    try request.validate();
    try context.ensureActive();
    if (request.group != svc.metadata_group_id) return error.InvalidGenerationPublication;
    try svc.ensureLinearizableReadWithContext(context);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    return store.schemaValidationWork(alloc, svc.metadata_group_id, request);
}

pub fn schemaValidationDiscover(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, request: @import("../metadata/schema_validation/read.zig").DiscoveryRequest) ![]u8 {
    if (!context.schema_validation_authority) return error.Forbidden;
    try request.validate();
    try context.ensureActive();
    if (request.group != svc.metadata_group_id) return error.InvalidGenerationPublication;
    try svc.ensureLinearizableReadWithContext(context);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    return store.schemaValidationDiscover(alloc, svc.metadata_group_id, request);
}

pub fn schemaValidationOwnerRead(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, request: @import("../metadata/schema_validation/read.zig").OwnerReadRequest) ![]u8 {
    if (!context.schema_validation_authority) return error.Forbidden;
    try request.validate();
    try context.ensureActive();
    if (request.lookup.group != svc.metadata_group_id) return error.InvalidGenerationPublication;
    try svc.ensureLinearizableReadWithContext(context);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    return store.schemaValidationOwnerRead(alloc, svc.metadata_group_id, request);
}

pub fn callSchemaValidation(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, input: @import("server_call.zig").Call) ![]u8 {
    return switch (input) {
        .schema_validation_owner_read => |request| schemaValidationOwnerRead(svc, alloc, context, request),
        .schema_validation_discover => |request| schemaValidationDiscover(svc, alloc, context, request),
        .schema_validation_work => |request| schemaValidationWork(svc, alloc, context, request),
        .schema_validation_status => |request| blk: {
            if (!context.setting_admin or !context.schema_validation_authority) return error.Forbidden;
            try request.validate();
            try context.ensureActive();
            try svc.ensureLinearizableReadWithContext(context);
            const store = svc.projectedStore() orelse return error.MissingMetadataStore;
            break :blk store.schemaValidationStatusJson(alloc, svc.metadata_group_id, request);
        },
        .schema_validation_prepare => |request| schemaValidationPrepare(svc, alloc, context, request),
        .schema_validation_receipt_read => |request| schemaValidationReceiptRead(svc, alloc, context, request),
        .schema_validation_submit => |command| submitSchemaValidation(svc, alloc, context, command),
        else => error.InvalidCatalogMutation,
    };
}

test "system catalog schema validation owner reads require narrow authority and preserve binary projection" {
    const ledger = @import("../metadata/schema_validation/read.zig");
    const Fake = struct {
        metadata_group_id: u64 = 21,
        barriers: usize = 0,
        available: bool = true,
        store: Store = .{},
        const Store = struct {
            control: usize = 0,
            inputs: usize = 0,
            pub fn schemaValidationDiscover(self: *@This(), a: std.mem.Allocator, _: u64, _: ledger.DiscoveryRequest) ![]u8 {
                self.control += 1;
                return a.dupe(u8, "null");
            }
            pub fn schemaValidationWork(self: *@This(), a: std.mem.Allocator, _: u64, _: @import("../metadata/schema_validation/work.zig").Query) ![]u8 {
                self.control += 1;
                return std.json.Stringify.valueAlloc(a, @import("../metadata/schema_validation/work.zig").Page{}, .{});
            }
            pub fn schemaValidationOwnerRead(self: *@This(), a: std.mem.Allocator, group: u64, request: ledger.OwnerReadRequest) ![]u8 {
                return switch (request.projection) {
                    .control => self.schemaValidationOwnerControlJson(a, group, request.lookup, request.ordinal, request.action),
                    .inputs => self.schemaValidationOwnerInputBytes(a, group, request.lookup, request.ordinal),
                    .parent => self.schemaValidationParentJson(a, group, request.lookup, request.source_image.?),
                    .recovery_inputs => self.schemaValidationRecoveryInputBytes(a, group, request.lookup, request.ordinal, request.source_image.?),
                    .replay => a.dupe(u8, "null"),
                    .replay_inputs => self.schemaValidationOwnerInputBytes(a, group, request.lookup, request.ordinal),
                };
            }
            pub fn schemaValidationOwnerControlJson(self: *@This(), a: std.mem.Allocator, _: u64, _: ledger.Lookup, _: u16, _: @import("antfly_local_sources").storage_db_relational_schema_owner_contract.Action) ![]u8 {
                self.control += 1;
                return a.dupe(u8, "{}");
            }
            pub fn schemaValidationOwnerInputBytes(self: *@This(), a: std.mem.Allocator, _: u64, _: ledger.Lookup, _: u16) ![]u8 {
                self.inputs += 1;
                return a.dupe(u8, "\x00\xffASVI-transport-fixture");
            }
            pub fn schemaValidationParentJson(_: *@This(), a: std.mem.Allocator, _: u64, _: ledger.Lookup, _: ledger.ImageIdentity) ![]u8 {
                return a.dupe(u8, "null");
            }
            pub fn schemaValidationRecoveryInputBytes(self: *@This(), a: std.mem.Allocator, group: u64, lookup: ledger.Lookup, ordinal: u16, _: ledger.ImageIdentity) ![]u8 {
                return self.schemaValidationOwnerInputBytes(a, group, lookup, ordinal);
            }
        };
        pub fn ensureLinearizableReadWithContext(self: *@This(), context: operation.RequestContext) !void {
            try context.ensureActive();
            self.barriers += 1;
        }
        pub fn projectedStore(self: *@This()) ?*Store {
            return if (self.available) &self.store else null;
        }
    };
    const a = std.testing.allocator;
    var svc: Fake = .{};
    var request: ledger.OwnerReadRequest = .{ .lookup = .{ .group = 21, .table = 7, .id = @splat(1), .metadata_incarnation = @splat('1'), .plan_digest = @splat(2) }, .ordinal = 0 };
    for ([_]operation.RequestContext{ .{}, .{ .setting_admin = true }, .{ .index_publication_authority = true }, .{ .fk_generation_publication_authority = true } }) |untrusted|
        try std.testing.expectError(error.Forbidden, schemaValidationOwnerRead(&svc, a, untrusted, request));
    try std.testing.expectEqual(0, svc.barriers);
    const context: operation.RequestContext = .{ .schema_validation_authority = true };
    const discovery: ledger.DiscoveryRequest = .{ .group = request.lookup.group, .table = request.lookup.table, .metadata_incarnation = request.lookup.metadata_incarnation };
    try std.testing.expectError(error.Forbidden, schemaValidationDiscover(&svc, a, .{ .setting_admin = true }, discovery));
    var foreign_discovery = discovery;
    foreign_discovery.group += 1;
    try std.testing.expectError(error.InvalidGenerationPublication, schemaValidationDiscover(&svc, a, context, foreign_discovery));
    const no_job = try schemaValidationDiscover(&svc, a, context, discovery);
    defer a.free(no_job);
    try std.testing.expectEqualStrings("null", no_job);
    const work_query: @import("../metadata/schema_validation/work.zig").Query = .{ .group = request.lookup.group, .metadata_incarnation = request.lookup.metadata_incarnation };
    for ([_]operation.RequestContext{ .{}, .{ .setting_admin = true }, .{ .index_publication_authority = true }, .{ .fk_generation_publication_authority = true } }) |untrusted|
        try std.testing.expectError(error.Forbidden, schemaValidationWork(&svc, a, untrusted, work_query));
    try std.testing.expectError(error.DeadlineExceeded, schemaValidationWork(&svc, a, .{ .schema_validation_authority = true, .deadline_ns = 0 }, work_query));
    var foreign_work = work_query;
    foreign_work.group += 1;
    try std.testing.expectError(error.InvalidGenerationPublication, schemaValidationWork(&svc, a, context, foreign_work));
    const work_page = try schemaValidationWork(&svc, a, context, work_query);
    defer a.free(work_page);
    var parsed_work = try std.json.parseFromSlice(@import("../metadata/schema_validation/work.zig").Page, a, work_page, .{});
    defer parsed_work.deinit();
    try parsed_work.value.validate(work_query);
    try std.testing.expectEqual(@as(u8, 0), parsed_work.value.len);
    // Keep the existing owner-read operation-count assertions independent.
    svc.barriers = 0;
    svc.store.control = 0;
    try std.testing.expectError(error.DeadlineExceeded, schemaValidationOwnerRead(&svc, a, .{ .schema_validation_authority = true, .deadline_ns = 0 }, request));
    svc.metadata_group_id = 22;
    try std.testing.expectError(error.InvalidGenerationPublication, schemaValidationOwnerRead(&svc, a, context, request));
    svc.metadata_group_id = 21;
    try std.testing.expectEqual(0, svc.barriers);
    svc.available = false;
    try std.testing.expectError(error.MissingMetadataStore, schemaValidationOwnerRead(&svc, a, context, request));
    svc.available = true;
    const control = try schemaValidationOwnerRead(&svc, a, context, request);
    defer a.free(control);
    try std.testing.expectEqualStrings("{}", control);
    request.projection = .inputs;
    const inputs = try schemaValidationOwnerRead(&svc, a, context, request);
    defer a.free(inputs);
    try std.testing.expectEqualSlices(u8, "\x00\xffASVI-transport-fixture", inputs);
    try std.testing.expectEqual(1, svc.store.control);
    try std.testing.expectEqual(1, svc.store.inputs);
    try std.testing.expectEqual(3, svc.barriers);
}

pub fn relationalIndexOwnerDecisionJson(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, request: @import("../metadata/relational_index/publication.zig").OwnerRequest) ![]u8 {
    if (!context.index_publication_authority) return error.Forbidden;
    try request.validate();
    try context.ensureActive();
    try svc.ensureLinearizableReadWithContext(context);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    return store.relationalIndexOwnerDecisionJson(alloc, svc.metadata_group_id, request);
}

pub fn relationalIndexSourceAcceptanceStatusJson(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, query: @import("../metadata/relational_index/delivery_journal.zig").Query) ![]u8 {
    if (!context.index_publication_authority) return error.Forbidden;
    try context.ensureActive();
    try query.validate();
    try svc.ensureLinearizableReadWithContext(context);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    return store.relationalIndexSourceAcceptanceStatusJson(alloc, svc.metadata_group_id, query);
}
pub fn acceptRelationalIndexSource(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, request: @import("../metadata/relational_index/delivery_journal.zig").Request) ![]u8 {
    const journal = @import("../metadata/relational_index/delivery_journal.zig");
    if (!context.index_publication_authority) return error.Forbidden;
    try context.ensureActive();
    try request.signed.verify();
    const required: u16 = if (request.signed.closure_mldsa87 != null or (request.consumed != null and request.consumed.?.consumption_mldsa87 != null)) ProofPolicy.index_publication.version() else for (request.signed.data.parts.items) |part| {
        if (part.target.claim_mldsa87 != null) break ProofPolicy.index_publication.version();
    } else protocol.index_delivery_version;
    const readiness = try svc.ensureTableTopologyProtocolReadyWithContext(context, @max(request.decoderVersion(), required));
    try svc.ensureLinearizableReadWithContext(context);
    svc.lockCatalogMutation();
    var gate_held = true;
    defer if (gate_held) svc.unlockCatalogMutation();
    try svc.validateTableTopologyProtocolReadinessWithContext(context, readiness);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    const bytes = try std.json.Stringify.valueAlloc(alloc, request, .{});
    defer alloc.free(bytes);
    if (bytes.len > journal.max_command_bytes) return error.CatalogCommandTooLarge;
    const preflight = try store.validateRelationalIndexSourceAcceptance(svc.metadata_group_id, bytes);
    try context.ensureActive();
    const receipt = if (preflight.submit) try svc.proposeTransitionCommandWithReceipt(.{ .accept_relational_index_delivery = bytes }) else null;
    svc.unlockCatalogMutation();
    gate_held = false;
    if (receipt) |pending| svc.waitForTransitionAppliedWithContext(pending, context) catch return error.MetadataMutationOutcomeUnknown;
    const observed = store.relationalIndexSourceAcceptanceStatusJson(alloc, svc.metadata_group_id, journal.Query.from(request)) catch return error.MetadataMutationOutcomeUnknown;
    errdefer alloc.free(observed);
    var parsed = std.json.parseFromSlice(journal.Status, alloc, observed, .{}) catch return error.MetadataMutationOutcomeUnknown;
    defer parsed.deinit();
    if (!(parsed.value.isAccepted(request) catch return error.MetadataMutationOutcomeUnknown)) return error.MetadataMutationOutcomeUnknown;
    return observed;
}

pub fn completeRelationalIndexSource(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, request: @import("../metadata/relational_index/delivery_journal.zig").CompletionRequest) ![]u8 {
    const journal = @import("../metadata/relational_index/delivery_journal.zig");
    if (!context.index_publication_authority) return error.Forbidden;
    try context.ensureActive();
    try request.validate();
    const readiness = try svc.ensureTableTopologyProtocolReadyWithContext(context, @max(request.decoderVersion(), if (request.consumed.consumption_mldsa87 != null) ProofPolicy.index_publication.version() else protocol.index_delivery_version));
    try svc.ensureLinearizableReadWithContext(context);
    svc.lockCatalogMutation();
    var gate_held = true;
    defer if (gate_held) svc.unlockCatalogMutation();
    try svc.validateTableTopologyProtocolReadinessWithContext(context, readiness);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    const bytes = try std.json.Stringify.valueAlloc(alloc, request, .{});
    defer alloc.free(bytes);
    if (bytes.len > journal.max_completion_bytes) return error.CatalogCommandTooLarge;
    const preflight = try store.validateRelationalIndexSourceCompletion(svc.metadata_group_id, bytes);
    try context.ensureActive();
    const receipt = if (preflight.submit) try svc.proposeTransitionCommandWithReceipt(.{ .complete_relational_index_source = bytes }) else null;
    svc.unlockCatalogMutation();
    gate_held = false;
    if (receipt) |pending| svc.waitForTransitionAppliedWithContext(pending, context) catch return error.MetadataMutationOutcomeUnknown;
    const observed = store.relationalIndexSourceAcceptanceStatusJson(alloc, svc.metadata_group_id, request.query) catch return error.MetadataMutationOutcomeUnknown;
    errdefer alloc.free(observed);
    var parsed = std.json.parseFromSlice(journal.Status, alloc, observed, .{}) catch return error.MetadataMutationOutcomeUnknown;
    defer parsed.deinit();
    if (!(parsed.value.isCompleted(request) catch return error.MetadataMutationOutcomeUnknown)) return error.MetadataMutationOutcomeUnknown;
    return observed;
}

test "relational index publication decision dispatch preserves authority gates and uncertain outcomes" {
    const publication = @import("../metadata/relational_index/publication.zig");
    const Mock = struct {
        metadata_group_id: u64 = 13,
        locked: bool = false,
        proposals: usize = 0,
        wait_failure: bool = false,
        store: Store,
        const Store = struct {
            observed: publication.DecisionStatus,
            reject: bool = false,
            pub fn validateRelationalIndexPublicationDecision(self: *@This(), _: u64, _: publication.DecidePublish) !void {
                if (self.reject) return error.GenerationPublicationChanged;
            }
            pub fn relationalIndexPublicationDecisionStatusJson(self: *@This(), alloc: std.mem.Allocator, _: u64, _: publication.DecidePublish) ![]u8 {
                return std.json.Stringify.valueAlloc(alloc, self.observed, .{});
            }
        };
        pub fn ensureTableTopologyProtocolReadyWithContext(_: *@This(), _: operation.RequestContext, version: u16) !u16 {
            try std.testing.expectEqual(protocol.index_publication_decision_version, version);
            return version;
        }
        pub fn ensureLinearizableReadWithContext(_: *@This(), _: operation.RequestContext) !void {}
        pub fn validateTableTopologyProtocolReadinessWithContext(self: *@This(), _: operation.RequestContext, _: u16) !void {
            try std.testing.expect(self.locked);
        }
        pub fn lockCatalogMutation(self: *@This()) void {
            std.debug.assert(!self.locked);
            self.locked = true;
        }
        pub fn unlockCatalogMutation(self: *@This()) void {
            std.debug.assert(self.locked);
            self.locked = false;
        }
        pub fn projectedStore(self: *@This()) ?*Store {
            return &self.store;
        }
        pub fn proposeTransitionCommandWithReceipt(self: *@This(), command: storage.TransitionCommand) !u64 {
            try std.testing.expect(self.locked);
            try std.testing.expect(command == .decide_relational_index_publication);
            self.proposals += 1;
            if (self.store.observed.head.phase == .building) self.store.observed.head = try self.store.observed.head.decidePublish(command.decide_relational_index_publication.expected_revision);
            return 1;
        }
        pub fn waitForTransitionAppliedWithContext(self: *@This(), _: u64, _: operation.RequestContext) !void {
            try std.testing.expect(!self.locked);
            if (self.wait_failure) return error.Timeout;
        }
    };
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const plan = try publication.testing.plan(arena.allocator());
    var prepared = try plan.prepare(std.testing.allocator);
    defer prepared.deinit();
    var head = prepared.head;
    head.phase = .building;
    head.revision = 4;
    head.completed_sources = head.owner_count;
    head.completion_revision = 3;
    for (head.counts[0..3]) |*count| count.* = head.owner_count;
    const request: publication.DecidePublish = .{ .table_id = head.table_id, .id = head.plan_id, .expected_revision = head.revision };
    var svc: Mock = .{ .store = .{ .observed = .{ .head = head } } };
    const context: operation.RequestContext = .{ .index_publication_authority = true };
    try std.testing.expectError(error.Forbidden, decideRelationalIndexPublication(&svc, std.testing.allocator, .{}, undefined));
    try std.testing.expectError(error.Forbidden, relationalIndexPublicationDecisionStatusJson(&svc, std.testing.allocator, .{}, undefined));
    try std.testing.expectError(error.DeadlineExceeded, decideRelationalIndexPublication(&svc, std.testing.allocator, .{ .index_publication_authority = true, .deadline_ns = 0 }, undefined));
    try std.testing.expectEqual(@as(usize, 0), svc.proposals);
    const bytes = try decideRelationalIndexPublication(&svc, std.testing.allocator, context, request);
    defer std.testing.allocator.free(bytes);
    try std.testing.expect(!svc.locked);
    var observed = try std.json.parseFromSlice(publication.DecisionStatus, std.testing.allocator, bytes, .{});
    defer observed.deinit();
    try std.testing.expect(try observed.value.isDecided(request));
    svc.store.reject = true;
    try std.testing.expectError(error.GenerationPublicationChanged, decideRelationalIndexPublication(&svc, std.testing.allocator, context, request));
    try std.testing.expect(!svc.locked);
    try std.testing.expectEqual(@as(usize, 1), svc.proposals);
    svc.store.reject = false;
    svc.wait_failure = true;
    try std.testing.expectError(error.MetadataMutationOutcomeUnknown, decideRelationalIndexPublication(&svc, std.testing.allocator, context, request));
    try std.testing.expect(!svc.locked);
    svc.wait_failure = false;
    svc.store.observed.replication_pending = true;
    try std.testing.expectError(error.MetadataMutationOutcomeUnknown, decideRelationalIndexPublication(&svc, std.testing.allocator, context, request));
    const pending_json = try relationalIndexPublicationDecisionStatusJson(&svc, std.testing.allocator, context, request);
    defer std.testing.allocator.free(pending_json);
    var pending = try std.json.parseFromSlice(publication.DecisionStatus, std.testing.allocator, pending_json, .{});
    defer pending.deinit();
    try std.testing.expect(!try pending.value.isDecided(request));
}

test "relational index publication cancellation dispatch fences authority and preserves uncertain outcomes" {
    const publication = @import("../metadata/relational_index/publication.zig");
    const Mock = struct {
        metadata_group_id: u64 = 13,
        locked: bool = false,
        proposals: usize = 0,
        wait_failure: bool = false,
        store: Store,
        const Store = struct {
            observed: publication.CancellationStatus,
            reject: bool = false,
            pub fn validateRelationalIndexCancellation(self: *@This(), _: u64, _: publication.CancelDecision) !void {
                if (self.reject) return error.GenerationPublicationChanged;
            }
            pub fn relationalIndexCancellationStatusJson(self: *@This(), alloc: std.mem.Allocator, _: u64, _: publication.CancelDecision) ![]u8 {
                return std.json.Stringify.valueAlloc(alloc, self.observed, .{});
            }
        };
        pub fn ensureTableTopologyProtocolReadyWithContext(_: *@This(), _: operation.RequestContext, version: u16) !u16 {
            try std.testing.expectEqual(protocol.index_publication_head_version, version);
            return version;
        }
        pub fn ensureLinearizableReadWithContext(_: *@This(), _: operation.RequestContext) !void {}
        pub fn validateTableTopologyProtocolReadinessWithContext(self: *@This(), _: operation.RequestContext, _: u16) !void {
            try std.testing.expect(self.locked);
        }
        pub fn lockCatalogMutation(self: *@This()) void {
            std.debug.assert(!self.locked);
            self.locked = true;
        }
        pub fn unlockCatalogMutation(self: *@This()) void {
            std.debug.assert(self.locked);
            self.locked = false;
        }
        pub fn projectedStore(self: *@This()) ?*Store {
            return &self.store;
        }
        pub fn proposeTransitionCommandWithReceipt(self: *@This(), command: storage.TransitionCommand) !u64 {
            try std.testing.expect(self.locked);
            try std.testing.expect(command == .cancel_relational_index_publication);
            self.proposals += 1;
            const request = command.cancel_relational_index_publication;
            if (self.store.observed.head.phase == .fencing) self.store.observed.head = try self.store.observed.head.cancel(request.expected_revision, request.failure);
            return 1;
        }
        pub fn waitForTransitionAppliedWithContext(self: *@This(), _: u64, _: operation.RequestContext) !void {
            try std.testing.expect(!self.locked);
            if (self.wait_failure) return error.Timeout;
        }
    };
    const request: publication.CancelDecision = .{ .table_id = 9, .id = @splat(1), .expected_revision = 1, .failure = .duplicate_key };
    var svc: Mock = .{ .store = .{ .observed = .{ .head = .{ .table_id = 9, .plan_id = request.id, .plan_digest = @splat(2), .candidate_digest = @splat(3), .reservation_digest = @splat(4), .owner_count = 1 } } } };
    const context: operation.RequestContext = .{ .index_publication_authority = true };
    try std.testing.expectError(error.Forbidden, cancelRelationalIndexPublication(&svc, std.testing.allocator, .{}, undefined));
    try std.testing.expectError(error.Forbidden, relationalIndexCancellationStatusJson(&svc, std.testing.allocator, .{}, undefined));
    try std.testing.expectError(error.DeadlineExceeded, cancelRelationalIndexPublication(&svc, std.testing.allocator, .{ .index_publication_authority = true, .deadline_ns = 0 }, undefined));
    try std.testing.expectEqual(@as(usize, 0), svc.proposals);
    const bytes = try cancelRelationalIndexPublication(&svc, std.testing.allocator, context, request);
    defer std.testing.allocator.free(bytes);
    var status = try std.json.parseFromSlice(publication.CancellationStatus, std.testing.allocator, bytes, .{});
    defer status.deinit();
    try std.testing.expect(try status.value.isCanceled(request));
    try std.testing.expect(!svc.locked);
    svc.store.reject = true;
    try std.testing.expectError(error.GenerationPublicationChanged, cancelRelationalIndexPublication(&svc, std.testing.allocator, context, request));
    try std.testing.expectEqual(@as(usize, 1), svc.proposals);
    svc.store.reject = false;
    svc.wait_failure = true;
    try std.testing.expectError(error.MetadataMutationOutcomeUnknown, cancelRelationalIndexPublication(&svc, std.testing.allocator, context, request));
    try std.testing.expect(!svc.locked);
    svc.wait_failure = false;
    svc.store.observed.replication_pending = true;
    try std.testing.expectError(error.MetadataMutationOutcomeUnknown, cancelRelationalIndexPublication(&svc, std.testing.allocator, context, request));
    const pending_bytes = try relationalIndexCancellationStatusJson(&svc, std.testing.allocator, context, request);
    defer std.testing.allocator.free(pending_bytes);
    var pending = try std.json.parseFromSlice(publication.CancellationStatus, std.testing.allocator, pending_bytes, .{});
    defer pending.deinit();
    try std.testing.expect(!try pending.value.isCanceled(request));
}

test "relational index publication ACK submission fences capabilities releases mutation gates and preserves ambiguous outcomes" {
    const publication = @import("../metadata/relational_index/publication.zig");
    const Mock = struct {
        metadata_group_id: u64 = 13,
        locked: bool = false,
        proposals: usize = 0,
        waits: usize = 0,
        wait_failure: bool = false,
        store: Store,
        const Store = struct {
            observed: publication.AckStatus,
            reject: bool = false,
            pub fn validateRelationalIndexOwnerAck(self: *@This(), _: u64, _: []const u8) !void {
                if (self.reject) return error.IndexOwnerReceiptChanged;
            }
            pub fn relationalIndexOwnerAckStatusJson(self: *@This(), alloc: std.mem.Allocator, _: u64, _: publication.Ack) ![]u8 {
                return std.json.Stringify.valueAlloc(alloc, self.observed, .{});
            }
        };
        pub fn ensureTableTopologyProtocolReadyWithContext(_: *@This(), _: operation.RequestContext, version: u16) !u16 {
            try std.testing.expectEqual(protocol.index_publication_head_version, version);
            return version;
        }
        pub fn ensureLinearizableReadWithContext(_: *@This(), _: operation.RequestContext) !void {}
        pub fn validateTableTopologyProtocolReadinessWithContext(self: *@This(), _: operation.RequestContext, _: u16) !void {
            try std.testing.expect(self.locked);
        }
        pub fn lockCatalogMutation(self: *@This()) void {
            std.debug.assert(!self.locked);
            self.locked = true;
        }
        pub fn unlockCatalogMutation(self: *@This()) void {
            std.debug.assert(self.locked);
            self.locked = false;
        }
        pub fn projectedStore(self: *@This()) ?*Store {
            return &self.store;
        }
        pub fn proposeTransitionCommandWithReceipt(self: *@This(), command: storage.TransitionCommand) !u64 {
            try std.testing.expect(self.locked);
            try std.testing.expect(command == .ack_relational_index_publication);
            self.proposals += 1;
            return 1;
        }
        pub fn waitForTransitionAppliedWithContext(self: *@This(), _: u64, _: operation.RequestContext) !void {
            try std.testing.expect(!self.locked);
            self.waits += 1;
            if (self.wait_failure) return error.Timeout;
        }
    };
    const request = try publication.testing.fencedAck();
    var svc: Mock = .{ .store = .{ .observed = try publication.testing.completeAckStatus(request) } };
    const context: operation.RequestContext = .{ .index_publication_authority = true };
    try std.testing.expectError(error.Forbidden, acknowledgeRelationalIndexOwner(&svc, std.testing.allocator, .{}, undefined));
    try std.testing.expectError(error.Forbidden, relationalIndexOwnerAckStatusJson(&svc, std.testing.allocator, .{}, undefined));
    try std.testing.expectError(error.DeadlineExceeded, acknowledgeRelationalIndexOwner(&svc, std.testing.allocator, .{ .index_publication_authority = true, .deadline_ns = 0 }, undefined));
    try std.testing.expectEqual(@as(usize, 0), svc.proposals);
    const bytes = try acknowledgeRelationalIndexOwner(&svc, std.testing.allocator, context, request);
    std.testing.allocator.free(bytes);
    try std.testing.expect(!svc.locked);
    try std.testing.expectEqual(@as(usize, 1), svc.proposals);
    svc.store.reject = true;
    try std.testing.expectError(error.IndexOwnerReceiptChanged, acknowledgeRelationalIndexOwner(&svc, std.testing.allocator, context, request));
    try std.testing.expect(!svc.locked);
    try std.testing.expectEqual(@as(usize, 1), svc.proposals);
    svc.store.reject = false;
    svc.wait_failure = true;
    try std.testing.expectError(error.MetadataMutationOutcomeUnknown, acknowledgeRelationalIndexOwner(&svc, std.testing.allocator, context, request));
    try std.testing.expect(!svc.locked);
    svc.wait_failure = false;
    svc.store.observed = publication.testing.pendingAckStatus(request);
    try std.testing.expectError(error.MetadataMutationOutcomeUnknown, acknowledgeRelationalIndexOwner(&svc, std.testing.allocator, context, request));
    try std.testing.expect(!svc.locked);
    try std.testing.expectEqual(@as(usize, 3), svc.proposals);
    try std.testing.expectEqual(@as(usize, 3), svc.waits);
}

test "system catalog relational index publication read requires authority before a linearizable barrier" {
    const Mock = struct {
        metadata_group_id: u64 = 13,
        reads: usize = 0,
        const Store = struct {
            pub fn relationalIndexOwnerDecisionJson(_: *@This(), _: std.mem.Allocator, _: u64, _: @import("../metadata/relational_index/publication.zig").OwnerRequest) ![]u8 {
                return error.UnexpectedRead;
            }
        };
        pub fn ensureLinearizableReadWithContext(self: *@This(), _: operation.RequestContext) !void {
            self.reads += 1;
        }
        pub fn projectedStore(_: *@This()) ?*Store {
            return null;
        }
    };
    var svc: Mock = .{};
    const request: @import("../metadata/relational_index/publication.zig").OwnerRequest = .{ .table_id = 1, .group_id = 2, .id = @splat(3), .operation = .fence };
    try std.testing.expectError(error.Forbidden, relationalIndexOwnerDecisionJson(&svc, std.testing.allocator, .{}, request));
    try std.testing.expectEqual(@as(usize, 0), svc.reads);
    try std.testing.expectError(error.MissingMetadataStore, relationalIndexOwnerDecisionJson(&svc, std.testing.allocator, .{ .index_publication_authority = true }, request));
    try std.testing.expectEqual(@as(usize, 1), svc.reads);
}

fn fkGenerationProofMinimum(source: @FieldType(fk_publication.Command, "source_receipt"), parent: @FieldType(fk_publication.Command, "parent_receipt")) u16 {
    if (source != null and source.?.fk_generation_mldsa87 != null) return ProofPolicy.fk_generation.version();
    if (parent != null and parent.?.fk_generation_mldsa87 != null) return ProofPolicy.fk_generation.version();
    return 0;
}

pub fn mutateFkGenerationPublication(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, command: fk_publication.Command) ![]u8 {
    if (!context.fk_generation_publication_authority) return error.Forbidden;
    try command.validateShape();
    try context.ensureActive();
    if (command.plan) |plan| try plan.requireAdmissionCoverage();
    // The full generation lifecycle shares one decoder floor, including
    // recovery commands which do not repeat the immutable plan.
    const ordinary = if (command.plan != null and command.plan.?.command_fence != null)
        protocol.fenced_fk_generation_version
    else if (command.plan != null and command.plan.?.sql_drop != null)
        protocol.sql_drop_generation_version
    else
        protocol.fk_generation_column_addition_version;
    const historical = if (command.plan) |plan| plan.historicalCoverageAdmissionVersion() else 0;
    const finalization: u16 = if (command.plan != null and command.plan.?.nativeReadLayoutTransition()) protocol.native_fk_finalization_version else 0;
    if (finalization != 0) try @import("../metadata/service.zig").ensureDurableDecoderActivation(svc, context, finalization);
    const required = @max(ordinary, historical, finalization, fkGenerationProofMinimum(command.source_receipt, command.parent_receipt));
    const readiness = try svc.ensureTableTopologyProtocolReadyWithContext(context, required);
    try svc.ensureLinearizableReadWithContext(context);
    svc.lockCatalogMutation();
    var gate_held = true;
    defer if (gate_held) svc.unlockCatalogMutation();
    try svc.validateTableTopologyProtocolReadinessWithContext(context, readiness);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    if (command.plan) |plan| if (plan.command_fence != null or plan.constraint_name_guard != null or plan.sql_drop != null)
        try store.preflightFkGenerationNameAdmission(svc.metadata_group_id, plan);
    if (command.plan) |plan| try store.requireMetadataIncarnation(svc.metadata_group_id, plan.expected_incarnation);
    const bytes = try std.json.Stringify.valueAlloc(alloc, command, .{});
    defer alloc.free(bytes);
    if (bytes.len > fk_publication.max_bytes) return error.CatalogCommandTooLarge;
    try context.ensureActive();
    const receipt = try @import("../metadata/service.zig").proposeCatalogWithContext(svc, context, .{ .apply_fk_generation_publication = bytes });
    svc.unlockCatalogMutation();
    gate_held = false;
    svc.waitForTransitionAppliedWithContext(receipt, context) catch return error.MetadataMutationOutcomeUnknown;
    const observed = store.fkGenerationPublicationStatusJson(alloc, svc.metadata_group_id, command.child_table_id) catch return error.MetadataMutationOutcomeUnknown;
    errdefer alloc.free(observed);
    var parsed = std.json.parseFromSlice(fk_publication.Publication, alloc, observed, .{}) catch return error.MetadataMutationOutcomeUnknown;
    defer parsed.deinit();
    if (!parsed.value.commandObserved(command)) return error.MetadataMutationOutcomeUnknown;
    if (command.plan) |plan| {
        const expected_digest = plan.digest(alloc) catch return error.MetadataMutationOutcomeUnknown;
        if (!std.mem.eql(u8, &parsed.value.plan_digest, &expected_digest)) return error.MetadataMutationOutcomeUnknown;
    }
    return observed;
}

pub fn prepareFkInitialCreate(svc: anytype, a: std.mem.Allocator, context: operation.RequestContext, request: fk_publication.InitialCreatePrepareRequest) ![]u8 {
    const reads = @import("replicated_reads.zig");
    const input: @import("server_call.zig").Call = .{ .fk_initial_create_prepare = request };
    try reads.authorize(context, input);
    var minimum: u16 = 0;
    if (request.creation_copy != null) minimum = protocol.initial_fk_creation_copy_version;
    if (request.column_sequences.len != 0) minimum = @max(minimum, protocol.initial_fk_column_sequences_version);
    if (request.generated_constraint_names.len != 0) minimum = @max(minimum, protocol.constraint_occupancy_version);
    if (minimum != 0) _ = try svc.ensureTableTopologyProtocolReadyWithContext(context, minimum);
    try svc.ensureLinearizableReadWithContext(context);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    return reads.project(store, a, svc.metadata_group_id, null, context, input);
}

pub fn selectNativeInitialFkCancel(store: anytype, alloc: std.mem.Allocator, metadata_group: u64, request: fk_publication.InitialCommand) !fk_publication.InitialCommand {
    if (request.action != .cancel) return request;
    const state = try store.fkInitialCreateStatusJson(alloc, metadata_group, request.child_table_id);
    defer alloc.free(state);
    const parsed = try std.json.parseFromSlice(fk_publication.InitialPublication, alloc, state, .{});
    defer parsed.deinit();
    if (parsed.value.plan.child.sql_persistence == null) return request;
    if (!parsed.value.canCancelNativeUnpublished()) return error.GenerationPublicationChanged;
    var selected = request;
    selected.action = .cancel_native_unpublished;
    return selected;
}

pub fn mutateFkInitialCreate(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, requested: fk_publication.InitialCommand, allow_unpublished_cancel: bool) ![]u8 {
    if (requested.action == .cancel_unpublished and !allow_unpublished_cancel) return error.UnsupportedOperation;
    if (!context.fk_generation_publication_authority) return error.Forbidden;
    try requested.validateShape();
    if (requested.child_receipt) |receipt| {
        if (receipt.root_attestation != null and (receipt.action == .cancel or !requested.hasHybridChildProof()))
            return error.InitialChildRootReceiptChanged;
    }
    try context.ensureActive();
    const command = if (requested.action == .cancel) command: {
        try svc.ensureLinearizableReadWithContext(context);
        const store = svc.projectedStore() orelse return error.MissingMetadataStore;
        break :command try selectNativeInitialFkCancel(store, alloc, svc.metadata_group_id, requested);
    } else requested;
    const naming = if (command.plan) |plan| plan.constraint_name_admission != null else false;
    const ordinary_minimum = if (command.catalog_coverage == .checks_v1) protocol.initial_fk_checks_catalog_version else if (naming) @max(protocol.fk_initial_create_version, protocol.constraint_occupancy_version) else protocol.fk_initial_create_version;
    const owner_minimum: u16 = if (command.plan) |plan| (if (plan.sql_owner != null) protocol.sql_authorization_version else 0) else 0;
    const guarded_minimum: u16 = if (command.plan) |plan| (if (plan.expected_incarnation != null) protocol.guarded_generation_admission_version else if (plan.support_schema_format != .legacy or fk_publication.hasStampedSupport(plan.parents)) protocol.guarded_publication_version else 0) else 0;
    const fence_minimum: u16 = if (command.plan != null and command.plan.?.command_fence != null) protocol.fenced_initial_create_version else 0;
    const receipt_minimum: u16 = if (command.child_receipt) |receipt|
        (if (receipt.native_attestation) |native|
            (if (native.binding.kind == .adopted) protocol.native_initial_fk_adoption_version else protocol.native_initial_fk_receipt_version)
        else
            0)
    else
        0;
    const cancel_minimum: u16 = if (command.action == .cancel_native_unpublished or command.action == .cancel_native_lost) protocol.native_initial_fk_cancel_version else 0;
    const native_begin_minimum: u16 = if (command.plan) |plan|
        if (plan.child.sql_persistence != null)
            (if (plan.parents.len == 0) protocol.native_initial_fk_cancel_version else protocol.store_root_replacement_version)
        else
            0
    else
        0;
    const adoption_minimum: u16 = switch (command.action) {
        .adopt_native_child => protocol.native_initial_fk_adoption_version,
        .recover_native_child => protocol.native_initial_fk_provision_recovery_version,
        .resume_native_child => protocol.native_initial_fk_forward_recovery_version,
        .replace_native_child => protocol.native_initial_fk_image_replacement_version,
        .replace_native_child_store => protocol.store_root_replacement_version,
        else => 0,
    };
    const native_initial = command.requiresNativeChildActivation();
    const proof_minimum = @max(if (command.parent_boot_loss != null) protocol.parent_boot_loss_version else if (command.remote_parent_loss) protocol.remote_parent_loss_version else if (command.lost_native_boot != null) protocol.lost_initial_child_version else @as(u16, 0), if (native_initial) ProofPolicy.native_initial_child.version() else @as(u16, 0), if (command.hasHybridChildProof()) GroupFloor.initial_child.version() else @as(u16, 0), fkGenerationProofMinimum(null, command.parent_receipt));
    const minimum = @max(ordinary_minimum, owner_minimum, guarded_minimum, fence_minimum, proof_minimum, receipt_minimum, cancel_minimum, native_begin_minimum, adoption_minimum);
    if (proof_minimum != 0) try @import("../metadata/service.zig").ensureDurableDecoderActivation(svc, context, proof_minimum);
    const readiness = try svc.ensureTableTopologyProtocolReadyWithContext(context, minimum);
    try svc.ensureLinearizableReadWithContext(context);
    svc.lockCatalogMutation();
    var gate_held = true;
    defer if (gate_held) svc.unlockCatalogMutation();
    try svc.validateTableTopologyProtocolReadinessWithContext(context, readiness);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    if (command.plan) |plan| try store.requireMetadataIncarnation(svc.metadata_group_id, plan.expected_incarnation);
    const bytes = try std.json.Stringify.valueAlloc(alloc, command, .{});
    defer alloc.free(bytes);
    if (bytes.len > fk_publication.max_bytes) return error.CatalogCommandTooLarge;
    // A rejected begin must never become a failing Raft apply entry. Keep
    // the mutation lock across this exact aborting-txn preflight and proposal;
    // a competing metadata leader may still win, in which case committed
    // stale begin entries are deterministic no-ops at apply.
    try store.preflightFkInitialCreateCommand(svc.metadata_group_id, bytes);
    try context.ensureActive();
    const receipt = try @import("../metadata/service.zig").proposeCatalogWithContext(svc, context, .{ .apply_fk_initial_create = bytes });
    svc.unlockCatalogMutation();
    gate_held = false;
    svc.waitForTransitionAppliedWithContext(receipt, context) catch return error.MetadataMutationOutcomeUnknown;
    const observed = store.fkInitialCreateStatusJson(alloc, svc.metadata_group_id, command.child_table_id) catch return error.MetadataMutationOutcomeUnknown;
    errdefer alloc.free(observed);
    var parsed = std.json.parseFromSlice(fk_publication.InitialPublication, alloc, observed, .{}) catch return error.MetadataMutationOutcomeUnknown;
    defer parsed.deinit();
    if (!std.mem.eql(u8, &parsed.value.plan.id, &command.plan_id) or parsed.value.revision != command.expected_revision + 1)
        return error.MetadataMutationOutcomeUnknown;
    return observed;
}

fn projectInitialChildWork(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, after: u64) ![]u8 {
    try @import("replicated_reads.zig").authorize(context, .{ .fk_initial_create_work = after });
    try svc.ensureLinearizableReadWithContext(context);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    return store.fkInitialCreateWorkJson(alloc, svc.metadata_group_id, after);
}

pub fn requirePolicyCapacity(store: anytype, group: u64, command: @import("antfly_local_sources").system_catalog_policies.Command) !void {
    if (command.createsDefinition() and !try store.policyCreateHasCapacity(group))
        return error.RowPolicyLimitExceeded;
}

pub fn validateBoundPolicy(alloc: std.mem.Allocator, store: anytype, group: u64, command: @import("antfly_local_sources").system_catalog_policies.Command) !void {
    if (command.expected_incarnation) |incarnation| {
        const guard: operation.RequestContext = .{ .bound_catalog_incarnation = incarnation };
        try guard.checkMetadataIncarnation(try store.getMetadataIncarnation(group));
    }
    const expected = command.expected_schema_version orelse return;
    if (command.change != .put or command.change.put.schema_version != expected) return error.CatalogGenerationChanged;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const table = (try store.getTable(arena.allocator(), group, command.change.put.table_id)) orelse return error.CatalogGenerationChanged;
    if (try tables_api.schemaVersion(table.schema_json) != expected) return error.CatalogGenerationChanged;
}

/// A body-bound administrator grant can store a draft or enqueue installation
/// with the definition. Only owner acknowledgments can advance serving state.
/// Ambiguous outcomes require a status read before retrying.
pub fn mutatePolicyDefinition(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, command: @import("antfly_local_sources").system_catalog_policies.Command) ![]u8 {
    if (!context.setting_admin or (command.enable_on_put and !context.row_policy_install_authority)) return error.Forbidden;
    try context.ensureActive();
    const readiness = try svc.ensureTableTopologyProtocolReadyWithContext(context, protocol.sql_row_policy_intent_version);
    svc.lockCatalogMutation();
    defer svc.unlockCatalogMutation();
    try svc.ensureLinearizableReadWithContext(context);
    try svc.validateTableTopologyProtocolReadinessWithContext(context, readiness);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    try validateBoundPolicy(alloc, store, svc.metadata_group_id, command);
    const current = try store.systemCatalogMeta(alloc, svc.metadata_group_id);
    if (current.revision != command.expected_revision) return error.RowPolicyCatalogChanged;
    try requirePolicyCapacity(store, svc.metadata_group_id, command);
    const bytes = try store.sqlPolicyDefinitionCommandJson(alloc, svc.metadata_group_id, command);
    defer alloc.free(bytes);
    if (bytes.len > domain.max_command_bytes) return error.CatalogCommandTooLarge;
    const receipt = try @import("../metadata/service.zig").proposeCatalogWithContext(svc, context, .{ .apply_sql_policies = bytes });
    svc.waitForTransitionAppliedWithContext(receipt, context) catch return error.MetadataMutationOutcomeUnknown;
    return policyDefinitionReceipt(alloc, store, svc.metadata_group_id, command.expected_revision, bytes);
}

pub fn policyDefinitionReceipt(alloc: std.mem.Allocator, store: anytype, group: u64, expected_revision: u64, bytes: []const u8) ![]u8 {
    const observed = store.systemCatalogMeta(alloc, group) catch return error.MetadataMutationOutcomeUnknown;
    var expected_hash: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(bytes, &expected_hash, .{});
    if (observed.revision != expected_revision + 1 or !std.mem.eql(u8, &observed.last_command, &expected_hash))
        return error.MetadataMutationOutcomeUnknown;
    return std.json.Stringify.valueAlloc(alloc, observed, .{}) catch error.MetadataMutationOutcomeUnknown;
}

pub fn mutateSetting(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, request: settings.Request) ![]u8 {
    if (!context.setting_admin) return error.Forbidden;
    try context.ensureActive();
    const fence: ?settings.CommandFence = switch (request) {
        .database_default => |change| change.command_fence,
        .role_default => |change| change.command_fence,
        .put, .drop => null,
    };
    if (fence) |value| try value.validate();
    if (context.sql_command_fence) |current| if (!std.meta.eql(fence, @as(?settings.CommandFence, current.*))) return error.InvalidCatalogMutation;
    const required = if (request == .database_default or fence != null) protocol.sql_database_defaults_version else if (request == .role_default or (request == .put and requiresRoleDefaultReaders(request.put.role_defaults))) protocol.sql_role_defaults_version else protocol.sql_setting_catalog_version;
    const readiness = try svc.ensureTableTopologyProtocolReadyWithContext(context, required);
    svc.lockCatalogMutation();
    defer svc.unlockCatalogMutation();
    try svc.ensureLinearizableReadWithContext(context);
    try svc.validateTableTopologyProtocolReadinessWithContext(context, readiness);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    const database: ?[]const u8 = if (request == .database_default) request.database_default.database else if (request == .role_default and request.role_default.database.len != 0) request.role_default.database else null;
    var snapshot = try store.sqlSettingMutationCut(alloc, svc.metadata_group_id, database);
    defer snapshot.deinit();
    const state = .{ .revision = snapshot.meta.revision, .next_id = snapshot.meta.next_id, .settings = snapshot.records };
    var command: settings.Command = .{ .expected_revision = state.revision, .command_fence = fence, .change = undefined };
    var patched_database_defaults: ?[]settings.DatabaseDefault = null;
    defer if (patched_database_defaults) |owned| alloc.free(owned);
    var patched_defaults: ?[]settings.RoleDefault = null;
    defer if (patched_defaults) |owned| alloc.free(owned);
    switch (request) {
        .put => |input| {
            const prior = for (state.settings) |record| {
                if (std.ascii.eqlIgnoreCase(record.name, input.name)) break record;
            } else null;
            if (!settings.databaseBindingsRetained(input.role_defaults, prior)) return error.InvalidSettingRecord;
            if (prior) |record| if (input.matches(record)) return std.json.Stringify.valueAlloc(alloc, snapshot.meta, .{});
            const identity: settings.Identity = if (prior) |record|
                .{ .id = record.identity.id, .generation = try std.math.add(u64, record.identity.generation, 1) }
            else
                .{ .id = state.next_id, .generation = 1 };
            const record = input.record(identity);
            try record.validate();
            command.change = .{ .put = record };
        },
        .drop => |name| {
            try settings.validateName(name);
            const prior = for (state.settings) |record| {
                if (std.ascii.eqlIgnoreCase(record.name, name)) break record;
            } else return std.json.Stringify.valueAlloc(alloc, snapshot.meta, .{});
            command.change = .{ .drop = prior.identity };
        },
        .database_default => |change| {
            try change.validate();
            if (!snapshot.database_exists) return error.DatabaseNotFound;
            if (change.all) {
                if (change.value != null) return error.InvalidSettingValue;
                var needed = false;
                for (state.settings) |record| for (record.database_defaults) |entry| {
                    if (!std.mem.eql(u8, entry.database, change.database)) continue;
                    if (record.policy_sensitive) return error.SettingWriteForbidden;
                    needed = true;
                    break;
                };
                if (!needed) return std.json.Stringify.valueAlloc(alloc, snapshot.meta, .{});
                command.change = .{ .reset_database_defaults = change.database };
            } else {
                const existing = for (state.settings) |record| {
                    if (std.ascii.eqlIgnoreCase(record.name, change.name)) break record;
                } else null;
                const prior = existing orelse blk: {
                    const builtin = settings.builtinInput(change.name) orelse return error.UnknownSetting;
                    if (change.value == null) return std.json.Stringify.valueAlloc(alloc, snapshot.meta, .{});
                    break :blk builtin.record(.{ .id = state.next_id, .generation = 1 });
                };
                const defaults = try change.applyAlloc(alloc, prior);
                patched_database_defaults = defaults;
                const input: settings.Input = .{ .name = prior.name, .kind = prior.kind, .policy_sensitive = prior.policy_sensitive, .session_writable = prior.session_writable, .default = prior.default, .database_defaults = defaults, .role_defaults = prior.role_defaults };
                if (input.matches(prior)) return std.json.Stringify.valueAlloc(alloc, snapshot.meta, .{});
                const record = input.record(prior.identity);
                try record.validate();
                command.change = .{ .put = record };
            }
            command.database_defaults_only = true;
        },
        .role_default => |change| {
            try change.validate();
            if (!snapshot.database_exists) return error.DatabaseNotFound;
            const existing = for (state.settings) |record| {
                if (std.ascii.eqlIgnoreCase(record.name, change.name)) break record;
            } else null;
            const prior = existing orelse blk: {
                const builtin = settings.builtinInput(change.name) orelse return error.UnknownSetting;
                // RESET of an unconfigured builtin is already its base value.
                if (change.value == null) return std.json.Stringify.valueAlloc(alloc, snapshot.meta, .{});
                break :blk builtin.record(.{ .id = state.next_id, .generation = 1 });
            };
            var bound_change = change;
            bound_change.database_id = snapshot.database_id;
            const defaults = try bound_change.applyAlloc(alloc, prior);
            patched_defaults = defaults;
            const input: settings.Input = .{ .name = prior.name, .kind = prior.kind, .policy_sensitive = prior.policy_sensitive, .session_writable = prior.session_writable, .default = prior.default, .database_defaults = prior.database_defaults, .role_defaults = defaults };
            if (input.matches(prior)) return std.json.Stringify.valueAlloc(alloc, snapshot.meta, .{});
            const record = input.record(prior.identity);
            try record.validate();
            // Keep the changed slice alive through serialization below. The
            // enclosing snapshot owns all the unchanged nested values.
            command.change = .{ .put = record };
            command.role_defaults_only = true;
        },
    }
    if (command.database_defaults_only) try settings.requireCapacity(state.settings, switch (command.change) {
        .put => |record| record,
        .reset_database_defaults => null,
        .drop => unreachable,
    });
    const bytes = try std.json.Stringify.valueAlloc(alloc, command, .{});
    defer alloc.free(bytes);
    if (bytes.len > domain.max_command_bytes) return error.CatalogCommandTooLarge;
    try context.ensureActive();
    const receipt = try @import("../metadata/service.zig").proposeCatalogWithContext(svc, context, .{ .apply_sql_settings = bytes });
    svc.waitForTransitionAppliedWithContext(receipt, context) catch return error.MetadataMutationOutcomeUnknown;
    const observed = store.systemCatalogMeta(alloc, svc.metadata_group_id) catch return error.MetadataMutationOutcomeUnknown;
    var expected_hash: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(bytes, &expected_hash, .{});
    if (observed.revision != command.expected_revision + 1 or !std.mem.eql(u8, &observed.last_command, &expected_hash)) return error.MetadataMutationOutcomeUnknown;
    return std.json.Stringify.valueAlloc(alloc, observed, .{});
}

fn requiresRoleDefaultReaders(defaults: []const settings.RoleDefault) bool {
    return settings.roleDefaultsRequireReaders(defaults);
}

pub fn resolve(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, target: domain.Target) !?table_manager.TableRecord {
    try svc.ensureLinearizableReadWithContext(context);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    return store.resolveSystemCatalogTable(alloc, svc.metadata_group_id, target);
}

/// Execute a sequence request whose command fence was bound at admission.
pub fn callSqlSequence(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, input: @import("server_call.zig").Call) ![]u8 {
    return switch (input) {
        .sql_sequence_prepare => blk: {
            if (!context.setting_admin) return error.Forbidden;
            try context.ensureActive();
            try svc.ensureSqlSequenceDecoderReadyWithContext(context);
            try context.ensureActive();
            break :blk alloc.dupe(u8, "null");
        },
        .sql_sequence_mutate => |request| mutateSqlSequence(svc, alloc, context, request),
        .sql_column_sequence_handoffs => |request| blk: {
            if (!context.setting_admin) return error.Forbidden;
            try context.ensureActive();
            const readiness = try svc.ensureTableTopologyProtocolReadyWithContext(context, protocol.sql_column_sequences_version);
            try svc.ensureLinearizableReadWithContext(context);
            try svc.validateTableTopologyProtocolReadinessWithContext(context, readiness);
            const store = svc.projectedStore() orelse return error.MissingMetadataStore;
            const bytes = try store.prepareColumnSequenceHandoffs(alloc, svc.metadata_group_id, request);
            errdefer alloc.free(bytes);
            try context.ensureActive();
            break :blk bytes;
        },
        .sql_sequence_snapshot => |request| readSqlSequenceSnapshot(svc, alloc, context, request),
        .sql_sequence_admission_head => blk: {
            if (!context.setting_admin) return error.Forbidden;
            try svc.ensureLinearizableReadWithContext(context);
            const store = svc.projectedStore() orelse return error.MissingMetadataStore;
            const head = try store.sqlSequenceAdmissionHead(svc.metadata_group_id);
            try context.ensureActive();
            break :blk std.json.Stringify.valueAlloc(alloc, head, .{});
        },
        .sql_sequence_outcome => |request| readSqlSequenceOutcome(svc, alloc, context, request),
        .sql_sequence_counter_mutate => |request| mutateSqlSequenceCounter(svc, alloc, context, request),
        .sql_sequence_counter_outcome => |request| blk: {
            if (!context.setting_admin) return error.Forbidden;
            try request.validate();
            try svc.ensureLinearizableReadWithContext(context);
            const store = svc.projectedStore() orelse return error.MissingMetadataStore;
            const result = try store.sqlSequenceCounterOutcome(alloc, svc.metadata_group_id, request);
            try context.ensureActive();
            break :blk std.json.Stringify.valueAlloc(alloc, result, .{});
        },
        else => error.UnsupportedOperation,
    };
}

fn readSqlSequenceOutcome(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, request: @import("sequence_catalog.zig").Mutation) ![]u8 {
    if (!context.setting_admin) return error.Forbidden;
    try request.validate();
    try svc.ensureLinearizableReadWithContext(context);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    const outcome: ?@import("sequence_catalog.zig").Outcome = store.sqlSequenceOutcome(alloc, svc.metadata_group_id, request) catch |err| switch (err) {
        error.MetadataMutationOutcomeUnknown => null,
        else => return err,
    };
    try context.ensureActive();
    return std.json.Stringify.valueAlloc(alloc, outcome, .{});
}

pub fn callLakeIndex(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, input: @import("server_call.zig").Call) ![]u8 {
    return switch (input) {
        .lake_source_owner_read => |table_id| @import("../metadata/lake_source_owner_view.zig").readOnService(svc, alloc, table_id, context),
        .lake_index_lifecycle_read => |table_id| @import("../metadata/lake_index_lifecycle.zig").readOnService(svc, alloc, table_id, context),
        .lake_index_lifecycle_work => |after| @import("../metadata/lake_index_lifecycle.zig").workOnService(svc, alloc, after, context),
        .lake_index_lifecycle_mutate => |write| blk: {
            if (!context.setting_admin) return error.Forbidden;
            try @import("../metadata/lake_index_lifecycle.zig").mutateOnService(svc, alloc, write, context);
            break :blk alloc.dupe(u8, "{}");
        },
        else => unreachable,
    };
}

pub fn callBackupRestore(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, input: @import("server_call.zig").Call) ![]u8 {
    if (!context.setting_admin) return error.Forbidden;
    return switch (input) {
        .restore_coordinator_read, .restore_coordinator_progress, .restore_coordinator_receipt, .restore_coordinator_apply, .restore_coordinator_ack => blk: {
            const control = @import("../metadata/restore_coordinator_control.zig");
            if (input == .restore_coordinator_apply)
                break :blk control.apply(svc, alloc, input.restore_coordinator_apply, context, false);
            if (input == .restore_coordinator_ack)
                break :blk control.apply(svc, alloc, input.restore_coordinator_ack, context, true);
            try svc.ensureLinearizableReadWithContext(context);
            const store = svc.projectedStore() orelse return error.MissingMetadataStore;
            break :blk switch (input) {
                .restore_coordinator_read => |id| (try control.read(store, alloc, svc.metadata_group_id, id)) orelse try alloc.dupe(u8, "null"),
                .restore_coordinator_progress => |id| try std.json.Stringify.valueAlloc(alloc, try store.loadRestoreStagingProgress(alloc, svc.metadata_group_id, id), .{}),
                .restore_coordinator_receipt => |query| receipt: {
                    const bytes = (try store.loadRestoreStagingReceipt(alloc, svc.metadata_group_id, query.id, query.state, query.owner_group)) orelse break :receipt try alloc.dupe(u8, "null");
                    defer alloc.free(bytes);
                    break :receipt try std.json.Stringify.valueAlloc(alloc, bytes, .{});
                },
                else => unreachable,
            };
        },
        .backup_cohort_read, .backup_cohort_first, .backup_cohort_write => blk: {
            if (input == .backup_cohort_write) {
                const response = try alloc.dupe(u8, "true");
                errdefer alloc.free(response);
                try @import("../metadata/backup_cohort_control.zig").compareAndSet(svc, alloc, input.backup_cohort_write, context);
                break :blk response;
            }
            try svc.ensureLinearizableReadWithContext(context);
            const store = svc.projectedStore() orelse return error.MissingMetadataStore;
            if (input == .backup_cohort_read) {
                if (input.backup_cohort_read == 0) return error.InvalidBackupCohort;
                break :blk (try store.getBackupCohort(alloc, svc.metadata_group_id, input.backup_cohort_read)) orelse try alloc.dupe(u8, "null");
            }
            const rows = try store.listBackupCohorts(alloc, svc.metadata_group_id, input.backup_cohort_first.after, 1);
            defer @import("antfly_local_sources").storage_docstore.DocStore.freeResults(alloc, rows);
            if (rows.len == 0) break :blk try alloc.dupe(u8, "null");
            break :blk try std.json.Stringify.valueAlloc(alloc, rows[0], .{});
        },
        else => unreachable,
    };
}

pub fn callSqlExtension(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, input: @import("server_call.zig").Call) ![]u8 {
    return switch (input) {
        .sql_extension_mutate => |request| mutateSqlExtension(svc, alloc, context, request),
        .sql_extension_snapshot => |request| blk: {
            if (!context.setting_admin) return error.Forbidden;
            try @import("../metadata/service.zig").ensureSqlExtensionCapabilityWithContext(svc, context);
            try context.ensureActive();
            try request.validate();
            try svc.ensureLinearizableReadWithContext(context);
            const store = svc.projectedStore() orelse return error.MissingMetadataStore;
            break :blk store.sqlExtensionSnapshot(alloc, svc.metadata_group_id, request, context);
        },
        .sql_extension_outcome => |request| blk: {
            if (!context.setting_admin) return error.Forbidden;
            try context.ensureActive();
            try request.validate();
            try svc.ensureLinearizableReadWithContext(context);
            const store = svc.projectedStore() orelse return error.MissingMetadataStore;
            break :blk store.sqlExtensionOutcome(alloc, svc.metadata_group_id, request);
        },
        else => unreachable,
    };
}

pub fn callSqlNativeIndex(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, input: @import("server_call.zig").Call) ![]u8 {
    return switch (input) {
        .sql_native_index_mutate => |request| mutateSqlNativeIndex(svc, alloc, context, request),
        .sql_native_index_prepare => |request| blk: {
            if (!context.setting_admin) return error.Forbidden;
            try context.ensureActive();
            try svc.ensureLinearizableReadWithContext(context);
            const store = svc.projectedStore() orelse return error.MissingMetadataStore;
            break :blk store.sqlNativeIndexPrepare(alloc, svc.metadata_group_id, request);
        },
        .sql_native_index_outcome => |request| blk: {
            if (!context.setting_admin) return error.Forbidden;
            try context.ensureActive();
            try svc.ensureLinearizableReadWithContext(context);
            const store = svc.projectedStore() orelse return error.MissingMetadataStore;
            break :blk store.sqlNativeIndexOutcome(alloc, svc.metadata_group_id, request);
        },
        else => unreachable,
    };
}

pub fn callSqlAuthorization(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, input: @import("server_call.zig").Call) ![]u8 {
    return switch (input) {
        .sql_authorization_mutate => |request| mutateSqlAuthorization(svc, alloc, context, request),
        .sql_authorization_read => |request| blk: {
            if (!context.setting_admin) return error.Forbidden;
            try context.ensureActive();
            try request.validate();
            try svc.ensureLinearizableReadWithContext(context);
            const store = svc.projectedStore() orelse return error.MissingMetadataStore;
            break :blk store.sqlAuthorizationRead(alloc, svc.metadata_group_id, request, context);
        },
        .sql_authorization_outcome => |request| blk: {
            if (!context.setting_admin) return error.Forbidden;
            try context.ensureActive();
            try request.validate();
            try svc.ensureLinearizableReadWithContext(context);
            const store = svc.projectedStore() orelse return error.MissingMetadataStore;
            break :blk store.sqlAuthorizationOutcome(alloc, svc.metadata_group_id, request);
        },
        else => unreachable,
    };
}

pub fn callSqlTypeCatalog(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, input: @import("server_call.zig").Call) ![]u8 {
    return switch (input) {
        .sql_type_mutate => |request| mutateSqlType(svc, alloc, context, request),
        .sql_collation_snapshot => |request| blk: {
            if (!context.setting_admin) return error.Forbidden;
            try request.validate();
            try svc.ensureLinearizableReadWithContext(context);
            const store = svc.projectedStore() orelse return error.MissingMetadataStore;
            break :blk store.sqlCollationSnapshot(alloc, svc.metadata_group_id, request);
        },
        .sql_type_snapshot => |request| blk: {
            if (!context.setting_admin) return error.Forbidden;
            try context.ensureActive();
            try request.validate();
            if (request.prepare_activation) _ = try svc.ensureTableTopologyProtocolReadyWithContext(context, protocol.sql_type_epoch_version);
            if (request.prepare_retirement) _ = try svc.ensureTableTopologyProtocolReadyWithContext(context, protocol.sql_type_retirement_version);
            try svc.ensureLinearizableReadWithContext(context);
            const store = svc.projectedStore() orelse return error.MissingMetadataStore;
            break :blk store.sqlTypeSnapshot(alloc, svc.metadata_group_id, request, context);
        },
        .sql_type_bindings => |request| blk: {
            if (!context.setting_admin) return error.Forbidden;
            try context.ensureActive();
            try request.validate();
            try svc.ensureLinearizableReadWithContext(context);
            const store = svc.projectedStore() orelse return error.MissingMetadataStore;
            break :blk store.sqlTypeBindings(alloc, svc.metadata_group_id, request, context);
        },
        .sql_type_outcome => |request| blk: {
            if (!context.setting_admin) return error.Forbidden;
            try context.ensureActive();
            try request.validate();
            try svc.ensureLinearizableReadWithContext(context);
            const store = svc.projectedStore() orelse return error.MissingMetadataStore;
            break :blk store.sqlTypeOutcome(alloc, svc.metadata_group_id, request);
        },
        .sql_cast_mutate => |request| mutateSqlCast(svc, alloc, context, request),
        .sql_cast_outcome => |request| blk: {
            if (!context.setting_admin) return error.Forbidden;
            try context.ensureActive();
            try request.validate();
            try svc.ensureLinearizableReadWithContext(context);
            const store = svc.projectedStore() orelse return error.MissingMetadataStore;
            break :blk store.sqlCastOutcome(alloc, svc.metadata_group_id, request);
        },
        .sql_routine_mutate => |request| mutateSqlRoutine(svc, alloc, context, request),
        .sql_routine_outcome => |request| blk: {
            if (!context.setting_admin) return error.Forbidden;
            try context.ensureActive();
            try request.validate();
            try svc.ensureLinearizableReadWithContext(context);
            const store = svc.projectedStore() orelse return error.MissingMetadataStore;
            break :blk store.sqlRoutineOutcome(alloc, svc.metadata_group_id, request);
        },
        else => unreachable,
    };
}

/// Trusted pgwire sessions require the same completion admission and
/// durable reference checks on both replicated catalog backends.
pub fn callSqlCompletion(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, input: @import("server_call.zig").Call) ![]u8 {
    if (!context.fk_generation_publication_authority) return error.Forbidden;
    return switch (input) {
        .sql_completion_ready => blk: {
            _ = try svc.ensureTableTopologyProtocolReadyWithContext(context, protocol.sql_completion_admission_version);
            break :blk alloc.dupe(u8, "true");
        },
        .sql_completion_reference => |reference| blk: {
            try svc.ensureLinearizableReadWithContext(context);
            const store = svc.projectedStore() orelse return error.MissingMetadataStore;
            break :blk store.sqlCompletionReferenceJson(alloc, svc.metadata_group_id, reference);
        },
        .sql_completion_reference_mutate => |command| blk: {
            // Preserve the protocol-69 body for legacy references. Managed
            // retirement/checkpoint commands require every apply peer at v71.
            const bytes = if (command.managed)
                try std.json.Stringify.valueAlloc(alloc, command, .{})
            else
                try std.json.Stringify.valueAlloc(alloc, .{ .reference_id = command.reference_id, .owner = command.owner, .action = command.action }, .{});
            defer alloc.free(bytes);
            const readiness = try svc.ensureTableTopologyProtocolReadyWithContext(context, if (command.action == .prepare or command.action == .abandon or command.action == .forget) protocol.sql_completion_admission_version else if (command.managed) protocol.sql_completion_owner_version else protocol.sql_completion_reference_version);
            try svc.ensureLinearizableReadWithContext(context);
            svc.lockCatalogMutation();
            var held = true;
            defer if (held) svc.unlockCatalogMutation();
            try svc.validateTableTopologyProtocolReadinessWithContext(context, readiness);
            const store = svc.projectedStore() orelse return error.MissingMetadataStore;
            try store.preflightSqlCompletionReference(svc.metadata_group_id, bytes);
            context.markSQLSubmission();
            const receipt = try svc.proposeTransitionCommandWithReceipt(.{ .apply_sql_completion_reference = bytes });
            svc.unlockCatalogMutation();
            held = false;
            svc.waitForTransitionAppliedWithContext(receipt, context) catch return error.MetadataMutationOutcomeUnknown;
            const observed = try store.sqlCompletionReferenceJson(alloc, svc.metadata_group_id, command.reference_id);
            defer alloc.free(observed);
            const refs = @import("../metadata/sql/completion_references.zig");
            var status = try std.json.parseFromSlice(refs.Status, alloc, observed, .{});
            defer status.deinit();
            try refs.validateApplied(command, status.value);
            break :blk alloc.dupe(u8, "true");
        },
        else => unreachable,
    };
}

pub fn callRelationalIndex(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, input: @import("server_call.zig").Call) ![]u8 {
    return switch (input) {
        .relational_index_status => |request| relationalIndexStatusJson(svc, alloc, context, request),
        .relational_index_prepare => |request| prepareRelationalIndexPublication(svc, alloc, context, request),
        .relational_index_begin => |request| beginRelationalIndexPublication(svc, alloc, context, request),
        .relational_index_admission_status => |request| relationalIndexAdmissionStatusJson(svc, alloc, context, request),
        .relational_index_owner_decision => |request| relationalIndexOwnerDecisionJson(svc, alloc, context, request),
        .relational_index_owner_ack => |request| acknowledgeRelationalIndexOwner(svc, alloc, context, request),
        .relational_index_owner_ack_status => |request| relationalIndexOwnerAckStatusJson(svc, alloc, context, request),
        .relational_index_publish_decide => |request| decideRelationalIndexPublication(svc, alloc, context, request),
        .relational_index_publish_status => |request| relationalIndexPublicationDecisionStatusJson(svc, alloc, context, request),
        .relational_index_cancel => |request| cancelRelationalIndexPublication(svc, alloc, context, request),
        .relational_index_cancel_status => |request| relationalIndexCancellationStatusJson(svc, alloc, context, request),
        .relational_index_source_accept => |request| acceptRelationalIndexSource(svc, alloc, context, request),
        .relational_index_source_complete => |request| completeRelationalIndexSource(svc, alloc, context, request),
        .relational_index_source_accept_status => |request| relationalIndexSourceAcceptanceStatusJson(svc, alloc, context, request),
        else => unreachable,
    };
}

pub fn readConstraintNames(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, input: @import("server_call.zig").Call) ![]u8 {
    if (!context.setting_admin) return error.Forbidden;
    _ = try svc.ensureTableTopologyProtocolReadyWithContext(context, protocol.constraint_occupancy_version);
    try svc.ensureLinearizableReadWithContext(context);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    return switch (input) {
        .constraint_name_prepare => |request| store.prepareConstraintNamesJsonWithContext(alloc, svc.metadata_group_id, .{ .addition = request }, context),
        .constraint_name_check => |request| blk: {
            try store.checkConstraintNamesWithContext(alloc, svc.metadata_group_id, request, context);
            break :blk alloc.dupe(u8, "true");
        },
        else => unreachable,
    };
}

pub fn callRelationMutation(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, input: @import("server_call.zig").Call) ![]u8 {
    return switch (input) {
        .relation_schema_mutate => |request| blk: {
            if (!context.setting_admin) return error.Forbidden;
            try context.ensureActive();
            try request.validate();
            try @import("../metadata/service.zig").ensureCatalogMutationRead(svc, context);
            const store = svc.projectedStore() orelse return error.MissingMetadataStore;
            const before = (try store.getTable(alloc, svc.metadata_group_id, request.guard.owner.table_id)) orelse return error.CatalogGenerationChanged;
            defer table_manager.freeTable(alloc, before);
            if (try tables_api.schemaVersion(before.schema_json) != request.guard.owner.schema_version) return error.CatalogGenerationChanged;
            const after = try tables_api.applySchemaMutationRecord(alloc, &before, .replace, request.schema_json);
            defer table_manager.freeTable(alloc, after);
            break :blk replaceRelation(svc, alloc, context, .{ .guard = request.guard, .expected = before, .replacement = after });
        },
        .relation_description_mutate => |request| blk: {
            if (!context.setting_admin) return error.Forbidden;
            try context.ensureActive();
            try request.validate();
            try @import("../metadata/service.zig").ensureCatalogMutationRead(svc, context);
            const store = svc.projectedStore() orelse return error.MissingMetadataStore;
            if (request.object) |key| {
                const stamp = try svc.commentObjectWithContext(context, .{ .guard = request.guard, .key = key }, request.description);
                break :blk std.json.Stringify.valueAlloc(alloc, @import("server_call.zig").RelationReplacementResult{ .schema_version = request.guard.owner.schema_version, .stamp = stamp }, .{}) catch return error.MetadataMutationOutcomeUnknown;
            }
            if (request.column) |column| {
                const stamp = try svc.commentColumnWithContext(context, request.guard, .{ .name = column, .value = request.description });
                break :blk std.json.Stringify.valueAlloc(alloc, @import("server_call.zig").RelationReplacementResult{ .schema_version = request.guard.owner.schema_version, .stamp = stamp }, .{}) catch return error.MetadataMutationOutcomeUnknown;
            }
            const before = (try store.getTable(alloc, svc.metadata_group_id, request.guard.owner.table_id)) orelse return error.CatalogGenerationChanged;
            defer table_manager.freeTable(alloc, before);
            var after = try table_manager.cloneTable(alloc, before);
            defer table_manager.freeTable(alloc, after);
            const description = try alloc.dupe(u8, request.description);
            alloc.free(after.description);
            after.description = description;
            break :blk replaceRelation(svc, alloc, context, .{ .guard = request.guard, .expected = before, .replacement = after });
        },
        .relation_replace => |request| replaceRelation(svc, alloc, context, request),
        else => unreachable,
    };
}

fn replaceRelation(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, request: @import("server_call.zig").RelationReplacement) ![]u8 {
    if (!context.setting_admin) return error.Forbidden;
    try context.ensureActive();
    try request.validate();
    try indexes_api.validateArtifactEnrichmentsForTableIndexesJson(alloc, request.replacement.indexes_json);
    try managed_embedder.validateEmbeddingProducerOwnershipJson(alloc, request.replacement.indexes_json);
    const version = try tables_api.schemaVersion(request.replacement.schema_json);
    const stamp = try svc.replaceRelationTableDefinitionStampedWithContext(context, request.expected, request.replacement, request.guard);
    // A response allocation failure after the durable receipt cannot
    // become a replayable pre-admission error on the forwarding hop.
    return std.json.Stringify.valueAlloc(alloc, @import("server_call.zig").RelationReplacementResult{ .schema_version = version, .stamp = stamp }, .{}) catch return error.MetadataMutationOutcomeUnknown;
}

pub fn callSqlPublication(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, input: @import("server_call.zig").Call) ![]u8 {
    return switch (input) {
        .sql_publication_slot_control => |request| blk: {
            if (!context.setting_admin) return error.Forbidden;
            try context.ensureActive();
            try request.validate();
            const service = @import("../metadata/service.zig");
            const version = request.minimumDecoderVersion();
            try service.ensureSqlReplicationCatalogCapabilityWithContext(svc, context, version);
            const readiness = try svc.ensureTableTopologyProtocolReadyWithContext(context, version);
            try svc.ensureLinearizableReadWithContext(context);
            const store = svc.projectedStore() orelse return error.MissingMetadataStore;
            const lookup: @import("replication/installation.zig").WorkRequest = .{ .slot = .{ .outcome = request } };
            const previous = try store.sqlPublicationCaptureWork(alloc, svc.metadata_group_id, lookup, context);
            if (!std.mem.eql(u8, previous, "null")) break :blk previous;
            alloc.free(previous);
            const observed: ?u64 = switch (request.action) {
                .acquire => |value| value.observed_at_unix_ns,
                .acknowledge => |value| value.observed_at_unix_ns,
                .feed => |value| value.observed_at_unix_ns,
                .expire => |value| value.observed_at_unix_ns,
                .claim_subscription => |value| value.observed_at_unix_ns,
                .start_subscription => |value| value.observed_at_unix_ns,
                .bind_subscription_origin => |value| value.observed_at_unix_ns,
                .bind_subscription_export => |value| value.observed_at_unix_ns,
                .transition_subscription_export => |value| value.observed_at_unix_ns,
                else => null,
            };
            if (observed) |value| {
                const now = @import("antfly_platform").time.realtimeNs();
                if (value == 0 or (now -| value) > 5 * std.time.ns_per_s or (value -| now) > 5 * std.time.ns_per_s)
                    return error.ReplicationSlotLeaseChanged;
            }
            const command = @import("catalog_mutations.zig").publicationSlotControlCommand(request);
            const bytes = try std.json.Stringify.valueAlloc(alloc, command, .{});
            defer alloc.free(bytes);
            if (bytes.len > domain.max_command_bytes) return error.CatalogCommandTooLarge;
            const receipt = proposed: {
                svc.lockCatalogMutation();
                defer svc.unlockCatalogMutation();
                try svc.validateTableTopologyProtocolReadinessWithContext(context, readiness);
                break :proposed try service.proposeCatalogWithContext(svc, context, .{ .apply_system_catalog = bytes });
            };
            svc.waitForTransitionAppliedWithContext(receipt, context) catch return error.MetadataMutationOutcomeUnknown;
            const outcome = store.sqlPublicationCaptureWork(alloc, svc.metadata_group_id, lookup, context) catch return error.MetadataMutationOutcomeUnknown;
            if (std.mem.eql(u8, outcome, "null")) {
                alloc.free(outcome);
                return error.MetadataMutationOutcomeUnknown;
            }
            break :blk outcome;
        },
        .sql_publication_collection_ack => |ack| blk: {
            if (!context.setting_admin) return error.Forbidden;
            try context.ensureActive();
            try ack.validate(alloc);
            const service = @import("../metadata/service.zig");
            const version = if (ack.proof.quepaxa_prefix == null) protocol.sql_publication_collection_version else protocol.quepaxa_logical_publication_version;
            const minimum = if (ack.logical_collection_mldsa87 != null) ProofPolicy.logical_collection.version() else protocol.sql_publication_collection_version;
            try service.ensureSqlReplicationCatalogCapabilityWithContext(svc, context, @max(minimum, version));
            const readiness = try svc.ensureTableTopologyProtocolReadyWithContext(context, @max(minimum, version));
            const command = @import("catalog_mutations.zig").publicationCollectionAckCommand(ack);
            const bytes = try std.json.Stringify.valueAlloc(alloc, command, .{});
            defer alloc.free(bytes);
            if (bytes.len > domain.max_command_bytes) return error.CatalogCommandTooLarge;
            const receipt = proposed: {
                svc.lockCatalogMutation();
                defer svc.unlockCatalogMutation();
                try svc.validateTableTopologyProtocolReadinessWithContext(context, readiness);
                break :proposed try service.proposeCatalogWithContext(svc, context, .{ .apply_system_catalog = bytes });
            };
            try svc.waitForTransitionAppliedWithContext(receipt, context);
            break :blk alloc.dupe(u8, "null");
        },
        .sql_publication_advance => |request| blk: {
            if (!context.setting_admin) return error.Forbidden;
            try context.ensureActive();
            try request.validate();
            const service = @import("../metadata/service.zig");
            const version = if (request.hasQuePaxaReceipt()) protocol.quepaxa_logical_publication_version else protocol.sql_publication_capture_version;
            const minimum = if (request.hasHybridReceipt()) ProofPolicy.logical_capture.version() else protocol.sql_publication_capture_version;
            try service.ensureSqlReplicationCatalogCapabilityWithContext(svc, context, @max(minimum, version));
            const readiness = try svc.ensureTableTopologyProtocolReadyWithContext(context, @max(minimum, version));
            const command = @import("catalog_mutations.zig").publicationAdvanceCommand(request);
            const bytes = try std.json.Stringify.valueAlloc(alloc, command, .{});
            defer alloc.free(bytes);
            if (bytes.len > domain.max_command_bytes) return error.CatalogCommandTooLarge;
            const receipt = proposed: {
                svc.lockCatalogMutation();
                defer svc.unlockCatalogMutation();
                try svc.validateTableTopologyProtocolReadinessWithContext(context, readiness);
                break :proposed try service.proposeCatalogWithContext(svc, context, .{ .apply_system_catalog = bytes });
            };
            try svc.waitForTransitionAppliedWithContext(receipt, context);
            break :blk alloc.dupe(u8, "null");
        },
        .sql_publication_capture_work => |request| sqlPublicationCaptureWork(svc, alloc, context, request),
        else => error.UnsupportedOperation,
    };
}

pub fn callGraphPreparation(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, input: @import("server_call.zig").Call) ![]u8 {
    return switch (input) {
        .sql_graph_preparation_read => |request| blk: {
            if (!context.setting_admin) return error.Forbidden;
            try context.ensureActive();
            try request.validate();
            try svc.ensureLinearizableReadWithContext(context);
            const store = svc.projectedStore() orelse return error.MissingMetadataStore;
            break :blk store.sqlGraphPreparationRead(alloc, svc.metadata_group_id, request, context);
        },
        .sql_graph_preparation_outcome => |request| blk: {
            if (!context.setting_admin) return error.Forbidden;
            try context.ensureActive();
            try request.validate(alloc);
            try svc.ensureLinearizableReadWithContext(context);
            const store = svc.projectedStore() orelse return error.MissingMetadataStore;
            break :blk store.sqlGraphPreparationOutcome(alloc, svc.metadata_group_id, request);
        },
        .sql_graph_preparation_admit => |request| @import("graph_preparation_service.zig").admit(svc, alloc, context, request),
        else => unreachable,
    };
}

pub fn readResolverCatalog(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, request: @import("../metadata/resolver_catalog_read.zig").Request) ![]u8 {
    try svc.ensureLinearizableReadWithContext(context);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    const bytes = try store.resolverCatalogRead(alloc, svc.metadata_group_id, request);
    errdefer alloc.free(bytes);
    try context.ensureActive();
    return bytes;
}

pub fn mutateLakeIndexLifecycle(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, write: @import("../metadata/lake_index_lifecycle.zig").Write) ![]u8 {
    if (!context.setting_admin) return error.Forbidden;
    try @import("../metadata/lake_index_lifecycle.zig").mutateOnService(svc, alloc, write, context);
    return alloc.dupe(u8, "{}");
}

pub fn callSqlRestoreControl(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, input: @import("server_call.zig").Call) ![]u8 {
    if (!context.setting_admin) return error.Forbidden;
    const control = @import("../metadata/restore_coordinator_control.zig");
    const metadata_service = @import("../metadata/service.zig");
    switch (input) {
        .sql_restore_progress => |command| {
            try metadata_service.ensureCatalogRestoreDecoderWithContext(svc, context, command.action);
            try control.acceptCatalogProgress(svc, alloc, command, context);
            return alloc.dupe(u8, "true");
        },
        .sql_restore_reserve => |request| {
            try metadata_service.ensureCatalogRestoreDecoderWithContext(svc, context, null);
            var job = try control.reserveCatalog(svc, alloc, request.plan, request.participant, context);
            defer job.deinit();
            return std.json.Stringify.valueAlloc(alloc, job.value, .{});
        },
        else => unreachable,
    }
}

pub fn call(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, unbound: @import("server_call.zig").Call) anyerror![]u8 {
    const input = try unbound.requireCommandFence(context.sql_command_fence);
    return switch (input) {
        .restore_worker_apply, .transaction_session_read, .transaction_session_compare => error.UnsupportedOperation,
        .sql_population_lineage => |request| sqlPopulationLineage(svc, alloc, context, request),
        .sql_snapshot_cohort => |request| sqlSnapshotCohort(svc, alloc, context, request),
        .resolver_authority_mutate => |write| @import("../metadata/resolver_authority.zig").mutateOnService(svc, alloc, write, context),
        .resolver_catalog_read => |read| readResolverCatalog(svc, alloc, context, read),
        .lake_source_owner_read => |table_id| @import("../metadata/lake_source_owner_view.zig").readOnService(svc, alloc, table_id, context),
        .lake_index_lifecycle_read => |table_id| @import("../metadata/lake_index_lifecycle.zig").readOnService(svc, alloc, table_id, context),
        .lake_index_lifecycle_work => |after| @import("../metadata/lake_index_lifecycle.zig").workOnService(svc, alloc, after, context),
        .lake_index_lifecycle_mutate => |write| mutateLakeIndexLifecycle(svc, alloc, context, write),
        .setting_snapshot => |scope| settingSnapshotJson(svc, alloc, context, scope),
        .policy_definition_read => |request| policyDefinitionReadJson(svc, alloc, context, request),
        .policy_snapshot => |request| policySnapshotJson(svc, alloc, context, request),
        .policy_install_snapshot => |request| policyInstallSnapshotJson(svc, alloc, context, request),
        .policy_publication_work => |after_table_id| policyPublicationWorkJson(svc, alloc, context, after_table_id),
        .policy_publication_begin => |request| beginPolicyPublication(svc, alloc, context, request),
        .policy_definition_mutate => |command| mutatePolicyDefinition(svc, alloc, context, command),
        .policy_publication_mutate => |command| mutatePolicyPublication(svc, alloc, context, command),
        .table_retirement_prepare,
        .table_retirement_submit,
        .table_retirement_receipt,
        .table_retirement_queue,
        .table_retirement_effects,
        .table_retirement_owner_work,
        => callTableRetirement(svc, alloc, context, input),
        .scope_retirement_work,
        .scope_retirement_manifest,
        .scope_retirement_submit,
        .scope_retirement_observation,
        .scope_retirement_prepare,
        => callScopeRetirement(svc, alloc, context, input),
        .restore_coordinator_read,
        .restore_coordinator_progress,
        .restore_coordinator_receipt,
        .restore_coordinator_apply,
        .restore_coordinator_ack,
        .backup_cohort_read,
        .backup_cohort_first,
        .backup_cohort_write,
        => if (comptime @TypeOf(svc) == *@import("../metadata/service.zig").MetadataHttpService)
            callBackupRestore(svc, alloc, context, input)
        else
            error.UnsupportedOperation,
        .sql_relation_boot_read,
        .sql_relation_lifetime_page,
        .sql_relation_boot_submit,
        => callSqlRelationLifecycle(svc, alloc, context, input),
        .fk_generation_publication_begin => |plan| mutateFkGenerationPublication(svc, alloc, context, .{ .plan_id = plan.id, .child_table_id = plan.child_before.table_id, .expected_revision = 0, .action = .begin, .plan = plan, .catalog_coverage = plan.catalog_coverage }),
        .fk_generation_publication_mutate => |command| mutateFkGenerationPublication(svc, alloc, context, command),
        .sql_completion_ready, .sql_completion_reference, .sql_completion_reference_mutate, .fk_publication_completion => callSqlPublicationCompletion(svc, alloc, context, input),
        .fk_generation_publication_status => |child_table_id| fkGenerationPublicationStatusJson(svc, alloc, context, child_table_id),
        .fk_generation_publication_work => |after_child_table_id| fkGenerationPublicationWorkJson(svc, alloc, context, after_child_table_id),
        .fk_generation_publication_decision => |request| fkGenerationPublicationDecisionJson(svc, alloc, context, request),
        .fk_generation_publication_source_decision => |request| fkGenerationPublicationSourceDecisionJson(svc, alloc, context, request),
        .relational_index_status,
        .relational_index_prepare,
        .relational_index_begin,
        .relational_index_admission_status,
        .relational_index_owner_decision,
        .relational_index_owner_ack,
        .relational_index_owner_ack_status,
        .relational_index_publish_decide,
        .relational_index_publish_status,
        .relational_index_cancel,
        .relational_index_cancel_status,
        .relational_index_source_accept,
        .relational_index_source_complete,
        .relational_index_source_accept_status,
        => callRelationalIndex(svc, alloc, context, input),
        .schema_validation_owner_read,
        .schema_validation_discover,
        .schema_validation_work,
        .schema_validation_status,
        .schema_validation_prepare,
        .schema_validation_receipt_read,
        .schema_validation_submit,
        => callSchemaValidation(svc, alloc, context, input),
        .query_population_job => |request| callQueryPopulationJob(svc, alloc, context, request, svc.query_population_jobs),
        .query_population_prepare => |request| prepareQueryPopulation(svc, alloc, context, request, .activate),
        .fk_initial_create_prepare => |request| prepareFkInitialCreate(svc, alloc, context, request),
        .constraint_name_prepare, .constraint_name_check => readConstraintNames(svc, alloc, context, input),
        .fk_initial_create_begin => |plan| mutateFkInitialCreate(svc, alloc, context, .{ .catalog_coverage = plan.catalog_coverage, .plan_id = plan.id, .child_table_id = plan.child.table_id, .expected_revision = 0, .action = .begin, .plan = plan }, false),
        .fk_initial_create_mutate => |command| mutateFkInitialCreate(svc, alloc, context, command.*, false),
        // A shared internal catalog read capability cannot attest to the
        // requested physical store. Leave the durable projection available to
        // a future store-bound transport, but never serve it through this
        // generic operation.
        .fk_initial_retirement_page => error.InitialFkRetirementNotActivated,
        .managed_table_point_route => |request| blk: {
            if (!context.setting_admin) return error.Forbidden;
            try context.ensureActive();
            try svc.ensureLinearizableReadWithContext(context);
            const store = svc.projectedStore() orelse return error.MissingMetadataStore;
            break :blk (try store.managedTablePointRouteJson(alloc, svc.metadata_group_id, request)) orelse try alloc.dupe(u8, "null");
        },
        .managed_table_range_plan => |request| blk: {
            if (!context.setting_admin) return error.Forbidden;
            try context.ensureActive();
            try svc.ensureLinearizableReadWithContext(context);
            const store = svc.projectedStore() orelse return error.MissingMetadataStore;
            break :blk (try store.managedTableRangePlanJson(alloc, svc.metadata_group_id, request)) orelse try alloc.dupe(u8, "null");
        },
        .managed_table_enrollment_status => |request| blk: {
            if (!context.setting_admin) return error.Forbidden;
            try context.ensureActive();
            try svc.ensureLinearizableReadWithContext(context);
            const store = svc.projectedStore() orelse return error.MissingMetadataStore;
            break :blk std.json.Stringify.valueAlloc(alloc, try store.managedTableEnrollmentStatus(svc.metadata_group_id, request), .{});
        },
        .managed_table_readiness => |request| blk: {
            if (!context.setting_admin) return error.Forbidden;
            try context.ensureActive();
            try svc.ensureLinearizableReadWithContext(context);
            const store = svc.projectedStore() orelse return error.MissingMetadataStore;
            break :blk std.json.Stringify.valueAlloc(alloc, try store.managedTableReadiness(svc.metadata_group_id, request), .{});
        },
        .managed_file_work_page => |request| blk: {
            try context.ensureActive();
            try svc.ensureLinearizableReadWithContext(context);
            const store = svc.projectedStore() orelse return error.MissingMetadataStore;
            break :blk store.managedFileWorkPageJson(alloc, svc.metadata_group_id, request);
        },
        .managed_file_offer_assignment => |request| blk: {
            try context.ensureActive();
            try svc.ensureLinearizableReadWithContext(context);
            const store = svc.projectedStore() orelse return error.MissingMetadataStore;
            break :blk std.json.Stringify.valueAlloc(alloc, try store.managedFileOfferAssignment(svc.metadata_group_id, request), .{});
        },
        .advance_managed_table => |request| @import("../metadata/service.zig").advanceManagedTable(svc, alloc, context, request),
        .reserve_managed_cohort_files => |request| @import("../metadata/service.zig").reserveManagedCohortFiles(svc, alloc, context, request),
        .publish_native_primary_routes => |table_id| blk: {
            const services = @import("../metadata/service.zig");
            const Service = @TypeOf(svc.*);
            if (comptime Service == services.MetadataService or Service == services.MetadataHttpService)
                break :blk services.publishNativePrimaryRoutes(svc, alloc, context, table_id);
            return error.UnsupportedOperation;
        },
        .advance_native_canceled_restore_range => |data_group| blk: {
            const services = @import("../metadata/service.zig");
            const Service = @TypeOf(svc.*);
            if (comptime Service == services.MetadataService or Service == services.MetadataHttpService)
                break :blk services.advanceNativeCanceledRestoreRange(svc, alloc, context, data_group);
            return error.UnsupportedOperation;
        },
        .confirm_native_canceled_restore_drained_voter => |proof| blk: {
            const services = @import("../metadata/service.zig");
            const Service = @TypeOf(svc.*);
            if (comptime Service == services.MetadataService or Service == services.MetadataHttpService)
                break :blk services.confirmNativeCanceledRestoreDrainedVoter(svc, alloc, context, proof);
            return error.UnsupportedOperation;
        },
        .confirm_native_restore_range => |evidence| blk: {
            const services = @import("../metadata/service.zig");
            const Service = @TypeOf(svc.*);
            if (comptime Service == services.MetadataService or Service == services.MetadataHttpService)
                break :blk services.confirmNativeRestoreRange(svc, alloc, context, evidence);
            return error.UnsupportedOperation;
        },
        .publish_native_restore_table => |request| blk: {
            const services = @import("../metadata/service.zig");
            const Service = @TypeOf(svc.*);
            if (comptime Service == services.MetadataService or Service == services.MetadataHttpService)
                break :blk services.publishNativeRestoreTable(svc, alloc, context, request);
            return error.UnsupportedOperation;
        },
        .observe_native_restore_publication => |request| blk: {
            if (!context.setting_admin) return error.Forbidden;
            try svc.ensureLinearizableReadWithContext(context);
            const store = svc.projectedStore() orelse return error.MissingMetadataStore;
            break :blk std.json.Stringify.valueAlloc(alloc, try store.observeNativeRestorePublication(svc.metadata_group_id, request), .{});
        },
        .begin_native_primary_retirement => |publication| blk: {
            const services = @import("../metadata/service.zig");
            const Service = @TypeOf(svc.*);
            if (comptime Service == services.MetadataService or Service == services.MetadataHttpService)
                break :blk services.beginNativePrimaryRetirement(svc, alloc, context, publication);
            return error.UnsupportedOperation;
        },
        .release_native_primary_name => |publication| blk: {
            const services = @import("../metadata/service.zig");
            const Service = @TypeOf(svc.*);
            if (comptime Service == services.MetadataService or Service == services.MetadataHttpService)
                break :blk services.releaseNativePrimaryName(svc, alloc, context, publication);
            return error.UnsupportedOperation;
        },
        .drop_native_primary_table => |publication| blk: {
            const services = @import("../metadata/service.zig");
            const Service = @TypeOf(svc.*);
            if (comptime Service == services.MetadataService or Service == services.MetadataHttpService)
                break :blk services.dropNativePrimaryTable(svc, alloc, context, publication);
            return error.UnsupportedOperation;
        },
        .drain_native_primary_table => |publication| blk: {
            const services = @import("../metadata/service.zig");
            const Service = @TypeOf(svc.*);
            if (comptime Service == services.MetadataService or Service == services.MetadataHttpService)
                break :blk services.drainNativePrimaryTable(svc, alloc, context, publication);
            return error.UnsupportedOperation;
        },
        .advance_native_primary_retirement => |publication| blk: {
            const services = @import("../metadata/service.zig");
            const Service = @TypeOf(svc.*);
            if (comptime Service == services.MetadataService or Service == services.MetadataHttpService)
                break :blk services.advanceNativePrimaryRetirement(svc, alloc, context, publication);
            return error.UnsupportedOperation;
        },
        .fence_native_primary_range => |data_group| blk: {
            const services = @import("../metadata/service.zig");
            const Service = @TypeOf(svc.*);
            if (comptime Service == services.MetadataService or Service == services.MetadataHttpService)
                break :blk services.fenceNativePrimaryRange(svc, alloc, context, data_group);
            return error.UnsupportedOperation;
        },
        .verify_native_primary_retirement_support => |proof| blk: {
            try context.ensureActive();
            try svc.ensureLinearizableReadWithContext(context);
            const store = svc.projectedStore() orelse return error.MissingMetadataStore;
            try store.verifyNativePrimaryRetirementSupport(alloc, svc.metadata_group_id, proof);
            break :blk try alloc.dupe(u8, "true");
        },
        .native_primary_drain_scope => |request| blk: {
            try context.ensureActive();
            try svc.ensureLinearizableReadWithContext(context);
            const store = svc.projectedStore() orelse return error.MissingMetadataStore;
            break :blk store.nativePrimaryDrainScopeJson(alloc, svc.metadata_group_id, request);
        },
        .native_primary_retirement_route => |data_group| blk: {
            try context.ensureActive();
            try svc.ensureLinearizableReadWithContext(context);
            const store = svc.projectedStore() orelse return error.MissingMetadataStore;
            break :blk store.nativePrimaryRetirementRouteJson(alloc, svc.metadata_group_id, data_group);
        },
        .native_primary_canceled_restore_range => |data_group| blk: {
            try context.ensureActive();
            try svc.ensureLinearizableReadWithContext(context);
            const store = svc.projectedStore() orelse return error.MissingMetadataStore;
            break :blk store.nativeCanceledRestoreRangeJson(alloc, svc.metadata_group_id, data_group);
        },
        .native_primary_canceled_restore_mount => |data_group| blk: {
            try context.ensureActive();
            try svc.ensureLinearizableReadWithContext(context);
            const store = svc.projectedStore() orelse return error.MissingMetadataStore;
            break :blk store.nativeCanceledRestoreMountCutJson(alloc, svc.metadata_group_id, data_group);
        },
        .native_primary_point_route => |request| blk: {
            try context.ensureActive();
            try svc.ensureLinearizableReadWithContext(context);
            const store = svc.projectedStore() orelse return error.MissingMetadataStore;
            break :blk store.nativePrimaryPointRouteJson(alloc, svc.metadata_group_id, request);
        },
        .native_primary_backup_route => |request| blk: {
            try context.ensureActive();
            try request.validate();
            try svc.ensureLinearizableReadWithContext(context);
            const store = svc.projectedStore() orelse return error.MissingMetadataStore;
            break :blk store.nativePrimaryBackupRouteJson(alloc, svc.metadata_group_id, request);
        },
        .native_primary_backup_plan => |name| blk: {
            try context.ensureActive();
            try @import("../api/tables.zig").validateInternalTableMutationName(name);
            try svc.ensureLinearizableReadWithContext(context);
            const store = svc.projectedStore() orelse return error.MissingMetadataStore;
            break :blk store.nativePrimaryBackupPlanJson(alloc, svc.metadata_group_id, name);
        },
        .native_primary_restore_route => |request| blk: {
            if (!context.setting_admin) return error.Forbidden;
            try context.ensureActive();
            try request.validate();
            try svc.ensureLinearizableReadWithContext(context);
            const store = svc.projectedStore() orelse return error.MissingMetadataStore;
            break :blk store.nativePrimaryRestoreRouteJson(alloc, svc.metadata_group_id, request);
        },
        .native_primary_drop_target => |name| blk: {
            try context.ensureActive();
            try svc.ensureLinearizableReadWithContext(context);
            const store = svc.projectedStore() orelse return error.MissingMetadataStore;
            break :blk std.json.Stringify.valueAlloc(alloc, try store.nativePrimaryDropTarget(alloc, svc.metadata_group_id, name), .{});
        },
        .prepare_native_primary_mounts => |table_id| blk: {
            const services = @import("../metadata/service.zig");
            const Service = @TypeOf(svc.*);
            if (comptime Service == services.MetadataService or Service == services.MetadataHttpService)
                break :blk services.prepareNativePrimaryMounts(svc, alloc, context, table_id);
            return error.UnsupportedOperation;
        },
        .prepare_native_primary_create => |request| blk: {
            const services = @import("../metadata/service.zig");
            const Service = @TypeOf(svc.*);
            if (comptime Service == services.MetadataService or Service == services.MetadataHttpService)
                break :blk services.prepareNativePrimaryCreate(svc, alloc, context, request);
            return error.UnsupportedOperation;
        },
        .native_primary_writer_resume_cut => |data_group| blk: {
            try context.ensureActive();
            try svc.ensureLinearizableReadWithContext(context);
            const store = svc.projectedStore() orelse return error.MissingMetadataStore;
            break :blk store.nativePrimaryWriterResumeCutJson(alloc, svc.metadata_group_id, data_group);
        },
        .native_primary_writer_cut => |data_group| blk: {
            try context.ensureActive();
            try svc.ensureLinearizableReadWithContext(context);
            const store = svc.projectedStore() orelse return error.MissingMetadataStore;
            break :blk store.nativePrimaryWriterCutJson(alloc, svc.metadata_group_id, data_group);
        },
        .native_primary_canceled_restore_reclaim_cut => |request| blk: {
            try context.ensureActive();
            try svc.ensureLinearizableReadWithContext(context);
            const store = svc.projectedStore() orelse return error.MissingMetadataStore;
            break :blk store.nativeCanceledRestoreReclaimCutJson(alloc, svc.metadata_group_id, request);
        },
        .native_primary_reclaim_cut => |request| blk: {
            try context.ensureActive();
            try svc.ensureLinearizableReadWithContext(context);
            const store = svc.projectedStore() orelse return error.MissingMetadataStore;
            break :blk std.json.Stringify.valueAlloc(alloc, try store.nativePrimaryReclaimCut(alloc, svc.metadata_group_id, request), .{});
        },
        .native_primary_preparation_cut => |data_group| blk: {
            try context.ensureActive();
            try svc.ensureLinearizableReadWithContext(context);
            const store = svc.projectedStore() orelse return error.MissingMetadataStore;
            break :blk store.nativePrimaryPreparationCutJson(alloc, svc.metadata_group_id, data_group);
        },
        .managed_cohort_attestation_scope => |request| blk: {
            try context.ensureActive();
            try svc.ensureLinearizableReadWithContext(context);
            const store = svc.projectedStore() orelse return error.MissingMetadataStore;
            break :blk std.json.Stringify.valueAlloc(alloc, try store.managedCohortAttestationScope(svc.metadata_group_id, request), .{});
        },
        .managed_file_provision_ticket => |request| blk: {
            try context.ensureActive();
            try svc.ensureLinearizableReadWithContext(context);
            const store = svc.projectedStore() orelse return error.MissingMetadataStore;
            break :blk store.managedFileProvisionTicketJson(alloc, svc.metadata_group_id, request);
        },
        .managed_raft_bootstrap_ticket => |request| blk: {
            try context.ensureActive();
            try svc.ensureLinearizableReadWithContext(context);
            const store = svc.projectedStore() orelse return error.MissingMetadataStore;
            break :blk store.managedRaftBootstrapTicketJson(alloc, svc.metadata_group_id, request);
        },
        .managed_table_file => |command| @import("../metadata/service.zig").mutateManagedTableFile(svc, alloc, context, command),
        .reserve_managed_table => |request| @import("../metadata/service.zig").reserveManagedTable(svc, alloc, context, request),
        .seal_managed_table => |ready| @import("../metadata/service.zig").sealManagedTable(svc, alloc, context, ready),
        .publish_managed_table => |publish| @import("../metadata/service.zig").publishManagedTable(svc, alloc, context, publish),
        .advance_managed_table_grants => |update| @import("../metadata/service.zig").advanceManagedTableGrants(svc, alloc, context, update),
        .assemble_managed_replica_cohort => |request| @import("../metadata/service.zig").assembleManagedReplicaCohort(svc, alloc, context, request),
        .admit_managed_replica_cohort => |request| @import("../metadata/service.zig").admitManagedReplicaCohort(svc, alloc, context, request),
        .start_managed_checkpoint_policy => |request| @import("../metadata/service.zig").startManagedCheckpointPolicy(svc, alloc, context, request),
        .change_managed_checkpoint => |bytes| @import("../metadata/service.zig").changeManagedCheckpoint(svc, alloc, context, bytes),
        .activate_managed_checkpoint_policy => |request| @import("../metadata/service.zig").activateManagedCheckpointPolicy(svc, alloc, context, request),
        .store_root_enroll, .fk_initial_retirement_ack => storeRootMutation(svc, alloc, context, input),
        .store_root_enrollment_status => |identity| storeRootEnrollmentStatus(svc, alloc, context, identity),
        .store_root_pq_pins => |identities| storeRootPqPins(svc, alloc, context, identities),
        .managed_checkpoint_authority => |query| blk: {
            if (!context.setting_admin) return error.Forbidden;
            try context.ensureActive();
            try svc.ensureLinearizableReadWithContext(context);
            const store = svc.projectedStore() orelse return error.MissingMetadataStore;
            break :blk store.storeRootControlJson(alloc, svc.metadata_group_id, .{ .managed_checkpoint_authority = query });
        },
        .native_raft_return_cutover => |command| commitNativeRaftReturn(svc, alloc, context, command, protocol.native_return_cutover_version),
        .reserve_quepaxa_successor, .quepaxa_replacement_candidate, .quepaxa_successor_plan, .record_quepaxa_successor_readiness, .quepaxa_successor_ready_cut, .activate_quepaxa_successor => error.UnsupportedOperation,
        .fk_initial_retirement_signed_page => |request| storeRootPage(svc, alloc, context, request),
        .setting_mutate => |request| mutateSetting(svc, alloc, context, request),
        .store_report_basis, .write_validation_revision, .write_validation, .query_definition, .table_record_read, .resolve, .resolve_many, .sql_cast_snapshot, .sql_routine_snapshot, .sql_trigger_snapshot, .sql_index_annotations, .policy_publication_status, .quepaxa_replica_admission, .table_status, .list_tables, .fk_initial_child_decision, .fk_initial_create_status, .fk_generation_table_locked, .fk_initial_create_work, .fk_initial_parent_decision, .export_snapshot, .graph_authority, .read => blk: {
            const reads = @import("replicated_reads.zig");
            try reads.authorize(context, input);
            try svc.ensureLinearizableReadWithContext(context);
            const store = svc.projectedStore() orelse return error.MissingMetadataStore;
            const identity = if (input == .write_validation_revision) try svc.metadataIncarnation() else null;
            break :blk reads.project(store, alloc, svc.metadata_group_id, identity, context, input);
        },
        .published_table_listing => |request| blk: {
            try svc.ensureLinearizableReadWithContext(context);
            const store = svc.projectedStore() orelse return error.MissingMetadataStore;
            const result = try store.listPublishedSystemCatalogTables(alloc, svc.metadata_group_id, request);
            errdefer alloc.free(result);
            try context.ensureActive();
            break :blk result;
        },
        .snapshot => snapshotJson(svc, alloc, context),
        .relation_schema_mutate, .relation_description_mutate, .relation_replace => callRelationMutation(svc, alloc, context, input),
        .sql_view_mutate => |request| mutateSqlView(svc, alloc, context, request),
        .sql_lock_mutate, .sql_lock_read, .sql_lock_outcome => callSqlLockAuthority(svc, alloc, context, input),
        .sql_prepared_mutate, .sql_prepared_read, .sql_prepared_outcome => callSqlPrepared(svc, alloc, context, input),
        .sql_restore_progress, .sql_restore_reserve => callSqlRestoreControl(svc, alloc, context, input),
        .sql_authorization_mutate,
        .sql_authorization_read,
        .sql_authorization_outcome,
        => callSqlAuthorization(svc, alloc, context, input),
        .sql_type_mutate,
        .sql_type_snapshot,
        .sql_type_bindings,
        .sql_type_outcome,
        .sql_collation_snapshot,
        .sql_cast_mutate,
        .sql_cast_outcome,
        .sql_routine_mutate,
        .sql_routine_outcome,
        => callSqlTypeCatalog(svc, alloc, context, input),
        .sql_publication_slot_control,
        .sql_publication_collection_ack,
        .sql_publication_advance,
        .sql_publication_capture_work,
        => callSqlPublication(svc, alloc, context, input),
        .sql_catalog_prepare => |request| prepareSqlCatalog(svc, alloc, context, request),
        .sql_catalog_mutate => |command| mutateSqlCatalog(svc, alloc, context, command),
        .sql_catalog_outcome => |request| blk: {
            if (!context.setting_admin) return error.Forbidden;
            try context.ensureActive();
            try svc.ensureLinearizableReadWithContext(context);
            const store = svc.projectedStore() orelse return error.MissingMetadataStore;
            break :blk store.sqlCatalogOutcome(alloc, svc.metadata_group_id, request);
        },
        .sql_native_index_mutate,
        .sql_native_index_prepare,
        .sql_native_index_outcome,
        => callSqlNativeIndex(svc, alloc, context, input),
        .sql_extension_mutate,
        .sql_extension_snapshot,
        .sql_extension_outcome,
        => callSqlExtension(svc, alloc, context, input),
        .sql_graph_preparation_read, .sql_graph_preparation_outcome, .sql_graph_preparation_admit => callGraphPreparation(svc, alloc, context, input),
        .sql_sequence_prepare,
        .sql_sequence_mutate,
        .sql_column_sequence_handoffs,
        .sql_sequence_snapshot,
        .sql_sequence_admission_head,
        .sql_sequence_outcome,
        .sql_sequence_counter_mutate,
        .sql_sequence_counter_outcome,
        => callSqlSequence(svc, alloc, context, input),
        .native_memory_create => |request| createNativeMemory(svc, alloc, context, request),
        .native_memory_drop => |drop| dropNativeMemory(svc, alloc, context, drop),
        .mutate => |request| mutate(svc, alloc, context, request),
    };
}

/// Publish the restored physical incarnation and its logical binding together.
/// Job retries are accepted only when both projections match exactly.
pub fn restore(svc: anytype, alloc: std.mem.Allocator, context: operation.RequestContext, target: domain.Target, table: table_manager.TableRecord, source_ranges: []const table_manager.RangeRecord) !void {
    try table.storage.requireServerPrimaryAvailable();
    const readiness = try svc.ensureTableTopologyProtocolReadyWithContext(context, protocol.restoreAdmissionDecoderVersion(source_ranges, protocol.system_catalog_version));
    svc.lockCatalogMutation();
    defer svc.unlockCatalogMutation();
    try svc.ensureLinearizableReadWithContext(context);
    try svc.validateTableTopologyProtocolReadinessWithContext(context, readiness);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    const meta = try store.systemCatalogMeta(alloc, svc.metadata_group_id);
    const admission = try svc.captureTableRestoreAdmission(alloc, table);
    const ranges = try @import("../metadata/table_topology_mutations.zig").deriveRestoreDestinationRanges(alloc, table, source_ranges, admission.incarnation_generation);
    defer {
        for (ranges) |range| table_manager.freeRange(alloc, range);
        alloc.free(ranges);
    }
    if (admission.already_applied) {
        const bound = (try store.resolveSystemCatalogTable(alloc, svc.metadata_group_id, target)) orelse return error.MetadataMutationOutcomeUnknown;
        defer table_manager.freeTable(alloc, bound);
        if (bound.table_id != table.table_id) return error.TableAlreadyExists;
        return svc.verifyTableCreateProjection(alloc, table, ranges);
    }
    const command: storage.SystemCatalogCommand = .{
        .expected_revision = meta.revision,
        .mutation = .{ .action = .create, .kind = .table, .database = target.database, .namespace = target.namespace, .name = target.table, .table_id = table.table_id, .storage_name = table.name },
        .topology = .{ .create = .{ .expected_transition_generation = admission.expected_transition_generation, .table = table, .ranges = ranges } },
    };
    try store.validateSystemCatalog(svc.metadata_group_id, command);
    const bytes = try std.json.Stringify.valueAlloc(alloc, command, .{});
    defer alloc.free(bytes);
    if (bytes.len > domain.max_command_bytes) return error.CatalogCommandTooLarge;
    try context.ensureActive();
    const receipt = try @import("../metadata/service.zig").proposeCatalogWithContext(svc, context, .{ .apply_system_catalog = bytes });
    svc.waitForTransitionAppliedWithContext(receipt, context) catch return error.MetadataMutationOutcomeUnknown;
    const bound = (store.resolveSystemCatalogTable(alloc, svc.metadata_group_id, target) catch return error.MetadataMutationOutcomeUnknown) orelse return error.MetadataMutationOutcomeUnknown;
    defer table_manager.freeTable(alloc, bound);
    if (bound.table_id != table.table_id) return error.MetadataMutationOutcomeUnknown;
    svc.verifyTableCreateProjection(alloc, table, ranges) catch return error.MetadataMutationOutcomeUnknown;
}
