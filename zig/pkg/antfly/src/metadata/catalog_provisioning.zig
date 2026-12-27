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

//! Shared managed and native-primary workflows. Each step operates on a
//! certified catalog session and consumes a conditional commit receipt.
//! Prefer the host's injected replica transport. Embedded sessions may
//! construct an executor scoped to a single operation.
const std = @import("std");
const CatalogSession = @import("catalog_session.zig");
const ActivationPolicy = @import("catalog_lifecycle.zig").ActivationPolicy;
const ProofPolicy = @import("hybrid_proof.zig").Policy;
const metadata_api = @import("api.zig");
const metadata_topology_protocol = @import("topology_protocol.zig");
const metadata_storage = @import("storage/mod.zig");
const platform_clock = @import("antfly_platform").clock;
const api_operation = @import("antfly_local_sources").api_operation;
const coherentLinearizableAdminSnapshot = @import("service.zig").coherentLinearizableAdminSnapshot;

/// The coordinator must have administrative authority to create a reservation.
/// Installation independently requires the enrolled storage root signature.
pub fn reserveManagedTable(service: anytype, a: std.mem.Allocator, context: api_operation.RequestContext, request: @import("managed_table_birth.zig").Request) ![]u8 {
    if (!context.setting_admin) return error.Forbidden;
    try context.ensureActive();
    const group = service.metadata_group_id;
    const version = try request.reservationProtocolVersion(a);
    const required = ActivationPolicy.forSession(service).required(.reserve_managed_table, version);
    try CatalogSession.ensureDecoderActivation(service, context, required);
    const store = try CatalogSession.readConsistent(service, context);
    service.lockCatalogMutation();
    var locked = true;
    defer if (locked) service.unlockCatalogMutation();
    const bytes = try store.prepareManagedTableReservation(a, group, request);
    errdefer a.free(bytes);
    if (request.command_fence != null) {
        if (store.managedTableReservationControl(group, bytes, true)) |_| {
            return bytes;
        } else |err| if (err != error.MetadataMutationOutcomeUnknown) return err;
    }
    try store.managedTableReservationControl(group, bytes, false);
    const receipt = try CatalogSession.commitConditional(service, context, .{ .reserve_managed_table = bytes });
    service.unlockCatalogMutation();
    locked = false;
    try CatalogSession.awaitApplied(service, context, receipt);
    store.managedTableReservationControl(group, bytes, true) catch return error.MetadataMutationOutcomeUnknown;
    return bytes;
}

pub fn advanceManagedTable(service: anytype, a: std.mem.Allocator, input: api_operation.RequestContext, request: @import("managed_table_birth.zig").AdvanceRequest) ![]u8 {
    return std.json.Stringify.valueAlloc(a, try advanceManagedTableProgress(service, a, input, request), .{});
}

pub fn advanceManagedTableProgress(service: anytype, a: std.mem.Allocator, input: api_operation.RequestContext, request: @import("managed_table_birth.zig").AdvanceRequest) !@import("managed_table_birth.zig").AdvanceProgress {
    if (!input.setting_admin) return error.Forbidden;
    const birth = @import("managed_table_birth.zig");
    const cohort = @import("managed_replica_cohort.zig");
    const Driver = struct {
        svc: @TypeOf(service),
        alloc: std.mem.Allocator,

        fn setupPage(ptr: *anyopaque, context: api_operation.RequestContext, query: birth.AdvanceRequest) !?birth.SetupPage {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const store = try CatalogSession.readConsistent(self.svc, context);
            return store.managedTableSetupPage(self.svc.metadata_group_id, query);
        }

        fn setupRange(ptr: *anyopaque, context: api_operation.RequestContext, query: cohort.AssemblyRequest) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const assembled = try assembleManagedReplicaCohort(self.svc, self.alloc, context, query);
            self.alloc.free(assembled);
            const reserved = try reserveManagedCohortFiles(self.svc, self.alloc, context, query);
            self.alloc.free(reserved);
        }

        fn readiness(ptr: *anyopaque, context: api_operation.RequestContext, query: birth.ReadyRequest) !?birth.Ready {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const store = try CatalogSession.readConsistent(self.svc, context);
            return store.managedTableReadiness(self.svc.metadata_group_id, query);
        }

        fn seal(ptr: *anyopaque, context: api_operation.RequestContext, ready: birth.Ready) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const sealed = try sealManagedTable(self.svc, self.alloc, context, ready);
            self.alloc.free(sealed);
        }

        fn publish(ptr: *anyopaque, context: api_operation.RequestContext, plan: birth.Publish) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const installed = try publishManagedTable(self.svc, self.alloc, context, plan);
            self.alloc.free(installed);
        }
    };
    var driver: Driver = .{ .svc = service, .alloc = a };
    const port: @import("managed_table_coordinator.zig").Port = .{
        .ptr = &driver,
        .setup_page = Driver.setupPage,
        .setup_range = Driver.setupRange,
        .readiness = Driver.readiness,
        .seal = Driver.seal,
        .publish = Driver.publish,
    };
    const context = try @import("managed_cohort_coordinator.zig").setupDeadline(input);
    return port.advance(context, request);
}

pub fn publishManagedTable(service: anytype, a: std.mem.Allocator, context: api_operation.RequestContext, publish: @import("managed_table_birth.zig").Publish) ![]u8 {
    if (!context.setting_admin) return error.Forbidden;
    try context.ensureActive();
    try publish.validate();
    const group = service.metadata_group_id;
    const required = ActivationPolicy.forSession(service).required(.publish_managed_table, metadata_topology_protocol.managed_table_publish_version);
    try CatalogSession.ensureDecoderActivation(service, context, required);
    const store = try CatalogSession.readConsistent(service, context);
    service.lockCatalogMutation();
    var locked = true;
    defer if (locked) service.unlockCatalogMutation();
    try store.managedTablePublishControl(group, publish, false);
    const receipt = try CatalogSession.commitConditional(service, context, .{ .publish_managed_table = publish });
    service.unlockCatalogMutation();
    locked = false;
    try CatalogSession.awaitApplied(service, context, receipt);
    store.managedTablePublishControl(group, publish, true) catch return error.MetadataMutationOutcomeUnknown;
    return std.json.Stringify.valueAlloc(a, publish, .{});
}

pub fn advanceManagedTableGrants(service: anytype, a: std.mem.Allocator, context: api_operation.RequestContext, update: @import("managed_table_birth.zig").GrantRevisionUpdate) ![]u8 {
    if (!context.setting_admin) return error.Forbidden;
    try context.ensureActive();
    try update.validate();
    const group = service.metadata_group_id;
    try CatalogSession.ensureDecoderActivation(service, context, metadata_topology_protocol.managed_table_grant_revision_version);
    const store = try CatalogSession.readConsistent(service, context);
    service.lockCatalogMutation();
    var locked = true;
    defer if (locked) service.unlockCatalogMutation();
    try store.managedTableGrantControl(group, update, false);
    const receipt = try CatalogSession.commitConditional(service, context, .{ .advance_managed_table_grants = update });
    service.unlockCatalogMutation();
    locked = false;
    try CatalogSession.awaitApplied(service, context, receipt);
    store.managedTableGrantControl(group, update, true) catch return error.MetadataMutationOutcomeUnknown;
    return std.json.Stringify.valueAlloc(a, .{ .grant_revision = update.expected_revision + 1 }, .{});
}

pub fn sealManagedTable(service: anytype, a: std.mem.Allocator, context: api_operation.RequestContext, ready: @import("managed_table_birth.zig").Ready) ![]u8 {
    if (!context.setting_admin) return error.Forbidden;
    try context.ensureActive();
    try ready.validate();
    const group = service.metadata_group_id;
    try CatalogSession.ensureDecoderActivation(service, context, metadata_topology_protocol.managed_table_seal_version);
    const store = try CatalogSession.readConsistent(service, context);
    service.lockCatalogMutation();
    var locked = true;
    defer if (locked) service.unlockCatalogMutation();
    try store.managedTableSealControl(group, ready, false);
    const receipt = try CatalogSession.commitConditional(service, context, .{ .seal_managed_table = ready });
    service.unlockCatalogMutation();
    locked = false;
    try CatalogSession.awaitApplied(service, context, receipt);
    store.managedTableSealControl(group, ready, true) catch return error.MetadataMutationOutcomeUnknown;
    return std.json.Stringify.valueAlloc(a, ready.publication(), .{});
}

const CohortHttp = @import("../common/http/std_http_executor.zig").StdHttpExecutor;

const ReplicaTransport = @import("managed_cohort_coordinator.zig").ReplicaTransport;

fn catalogTransport(session: anytype, local: *?CohortHttp) !ReplicaTransport {
    if (comptime @hasDecl(@TypeOf(session.*), "catalogReplicaTransport"))
        return session.catalogReplicaTransport();
    local.* = CohortHttp.init(session.alloc, try @import("../replication/transport/mod.zig").peerHttpExecutorConfig(.{}));
    return .{ .executor = local.*.?.executor(), .secret = session.internal_service_secret, .issuer = session.internal_service_issuer };
}

pub fn assembleManagedReplicaCohort(service: anytype, a: std.mem.Allocator, context: api_operation.RequestContext, request: @import("managed_replica_cohort.zig").AssemblyRequest) ![]u8 {
    if (!context.setting_admin) return error.Forbidden;
    try CatalogSession.ensureDecoderActivation(service, context, ProofPolicy.managed_file.version());
    const cohort = @import("managed_replica_cohort.zig");
    const Catalog = struct {
        fn read(ptr: *anyopaque, alloc: std.mem.Allocator, input: api_operation.RequestContext, query: cohort.CandidateQuery) ![]u8 {
            const svc: @TypeOf(service) = @ptrCast(@alignCast(ptr));
            const store = try CatalogSession.readConsistent(svc, input);
            return store.managedCohortAssemblyPageJson(alloc, svc.metadata_group_id, query);
        }

        fn prepare(ptr: *anyopaque, input: api_operation.RequestContext, version: u16) !void {
            const svc: @TypeOf(service) = @ptrCast(@alignCast(ptr));
            try CatalogSession.ensureDecoderActivation(svc, input, version);
        }

        fn admit(ptr: *anyopaque, alloc: std.mem.Allocator, input: api_operation.RequestContext, assembled: cohort.Cohort) ![]u8 {
            const svc: @TypeOf(service) = @ptrCast(@alignCast(ptr));
            return admitManagedReplicaCohort(svc, alloc, input, assembled);
        }
    };
    var local: ?CohortHttp = null;
    defer if (local) |*executor| executor.deinit();
    const coordinator: @import("managed_cohort_coordinator.zig").Coordinator = .{
        .catalog = .{ .ptr = service, .read_page = Catalog.read, .prepare = Catalog.prepare, .admit = Catalog.admit },
        .transport = try catalogTransport(service, &local),
    };
    return coordinator.run(a, context, request);
}

pub fn startManagedCheckpointPolicy(service: anytype, a: std.mem.Allocator, context: api_operation.RequestContext, request: @import("managed_checkpoint_rollout.zig").Start) ![]u8 {
    if (!context.setting_admin) return error.Forbidden;
    try request.validate();
    try context.ensureActive();
    try CatalogSession.ensureDecoderActivation(service, context, metadata_topology_protocol.managed_checkpoint_pq_version);
    const store = try CatalogSession.readConsistent(service, context);
    const response = store.storeRootControlJson(a, service.metadata_group_id, .{ .plan_checkpoint_policy = request }) catch |err| switch (err) {
        error.ReadUnavailable => return error.CheckpointLeaderUnavailable,
        else => return err,
    };
    defer a.free(response);
    const rollout = @import("managed_checkpoint_rollout.zig");
    const parsed = try std.json.parseFromSlice(rollout.StartPlan, a, response, .{});
    defer parsed.deinit();
    const plan = parsed.value;
    if (plan.needs_proposal) {
        const committed = try activateManagedCheckpointPolicy(service, a, context, .{ .begin = plan.result.collecting });
        a.free(committed);
    }
    return std.json.Stringify.valueAlloc(a, plan.result, .{});
}

pub fn activateManagedCheckpointPolicy(service: anytype, a: std.mem.Allocator, context: api_operation.RequestContext, command: @import("managed_checkpoint_rollout.zig").Command) ![]u8 {
    if (!context.setting_admin) return error.Forbidden;
    try context.ensureActive();
    try CatalogSession.ensureDecoderActivation(service, context, metadata_topology_protocol.managed_checkpoint_pq_version);
    const store = try CatalogSession.readConsistent(service, context);
    const bytes = try std.json.Stringify.valueAlloc(a, command, .{});
    defer a.free(bytes);
    if (bytes.len > @import("managed_checkpoint_rollout.zig").max_command_bytes) return error.CatalogCommandTooLarge;
    service.lockCatalogMutation();
    var locked = true;
    defer if (locked) service.unlockCatalogMutation();
    const checked = try store.storeRootControlJson(a, service.metadata_group_id, .{ .preflight_checkpoint_policy = command });
    a.free(checked);
    const receipt = try CatalogSession.commitConditional(service, context, .{ .apply_managed_checkpoint_policy = bytes });
    service.unlockCatalogMutation();
    locked = false;
    try CatalogSession.awaitApplied(service, context, receipt);
    return store.storeRootControlJson(a, service.metadata_group_id, .{ .checkpoint_policy_status = command }) catch return error.MetadataMutationOutcomeUnknown;
}

pub fn admitManagedReplicaCohort(service: anytype, a: std.mem.Allocator, context: api_operation.RequestContext, cohort: @import("managed_replica_cohort.zig").Cohort) ![]u8 {
    if (!context.setting_admin) return error.Forbidden;
    try context.ensureActive();
    try cohort.validate(a);
    const group = service.metadata_group_id;
    if (cohort.scope.range.metadata_group_id != group) return error.StoreRootEnrollmentChanged;
    const bytes = try std.json.Stringify.valueAlloc(a, cohort, .{});
    errdefer a.free(bytes);
    try CatalogSession.ensureDecoderActivation(service, context, ProofPolicy.managed_file.version());
    const store = try CatalogSession.readConsistent(service, context);
    service.lockCatalogMutation();
    var locked = true;
    defer if (locked) service.unlockCatalogMutation();
    try store.managedReplicaCohortControl(group, bytes, false);
    const receipt = try CatalogSession.commitConditional(service, context, .{ .apply_managed_replica_cohort = bytes });
    service.unlockCatalogMutation();
    locked = false;
    try CatalogSession.awaitApplied(service, context, receipt);
    store.managedReplicaCohortControl(group, bytes, true) catch return error.MetadataMutationOutcomeUnknown;
    return bytes;
}

pub fn reserveManagedCohortFiles(service: anytype, a: std.mem.Allocator, input: api_operation.RequestContext, request: @import("managed_replica_cohort.zig").AssemblyRequest) ![]u8 {
    if (!input.setting_admin) return error.Forbidden;
    const coordinator = @import("managed_cohort_coordinator.zig");
    const files = @import("managed_table_file.zig");
    const context = try coordinator.setupDeadline(input);
    const store = try CatalogSession.readConsistent(service, context);
    try CatalogSession.ensureDecoderActivation(service, context, ProofPolicy.managed_file.version());
    const bytes = try store.managedCohortFileWorkJson(a, service.metadata_group_id, request);
    defer a.free(bytes);
    if (bytes.len > files.ReservationWork.max_bytes) return error.InvalidCatalogRecord;
    const work = try std.json.parseFromSlice(files.ReservationWork, a, bytes, .{});
    defer work.deinit();
    if (work.value.missing.len == 0) return std.json.Stringify.valueAlloc(a, files.ReservationProgress{ .reserved = 0, .pending = 0 }, .{});
    const Writer = struct {
        fn reserve(ptr: *anyopaque, alloc: std.mem.Allocator, active: api_operation.RequestContext, offer: files.ReservationOffer) !void {
            const svc: @TypeOf(service) = @ptrCast(@alignCast(ptr));
            const response = try mutateManagedTableFile(svc, alloc, active, offer.command());
            alloc.free(response);
        }
    };
    var local: ?CohortHttp = null;
    defer if (local) |*executor| executor.deinit();
    const progress = try coordinator.reserveFiles(a, context, try catalogTransport(service, &local), work.value, .{ .ptr = service, .reserve = Writer.reserve });
    return std.json.Stringify.valueAlloc(a, progress, .{});
}

pub fn nativePrimaryTableReadiness(service: anytype, a: std.mem.Allocator, context: api_operation.RequestContext, table_id: u64) !@import("native_primary_readiness.zig").TableStatus {
    if (!context.setting_admin) return error.Forbidden;
    const store = try CatalogSession.readConsistent(service, context);
    return store.nativePrimaryTableReadiness(a, service.metadata_group_id, table_id);
}

/// Run the private reservation and encrypted preparation for a CREATE
/// definition. Retries after partial admission resume the committed roster.
pub fn prepareNativePrimaryCreate(service: anytype, a: std.mem.Allocator, input: api_operation.RequestContext, request: @import("native_primary_birth.zig").CreateRequest) ![]u8 {
    if (!input.setting_admin) return error.Forbidden;
    const context = try @import("managed_cohort_coordinator.zig").setupDeadline(input);
    var table = try @import("table_topology_mutations.zig").prepareNativePrimaryDefinition(a, request);
    defer a.free(table.indexes_json);
    const version = if (request.restore_source) |source|
        if (source.job_id != null) metadata_topology_protocol.native_primary_restore_verification_version else metadata_topology_protocol.native_primary_restore_reservation_version
    else if (request.protect_public_name)
        metadata_topology_protocol.native_primary_public_create_version
    else
        metadata_topology_protocol.native_primary_birth_version;
    try CatalogSession.ensureDecoderActivation(service, context, version);
    try service.ensureLinearizableReadWithContext(context);
    table.table_id = try service.resolveTableCreateIdentity(table.table_id);
    const store = service.projectedStore() orelse return error.MissingMetadataStore;
    const bytes = if (request.restore_source) |source|
        try store.nativePrimaryRestorePlanJson(a, service.metadata_group_id, .{ .table = table, .source = source })
    else
        try store.nativePrimaryCreatePlanJson(a, service.metadata_group_id, table);
    defer a.free(bytes);
    var plan = try std.json.parseFromSlice(@import("native_primary_birth.zig").CreatePlan, a, bytes, .{});
    defer plan.deinit();
    const table_id = switch (plan.value) {
        .reserve => |reservation| blk: {
            try reserveNativePrimaryTable(service, a, context, reservation);
            break :blk reservation.table.table_id;
        },
        .reserved => |table_id| table_id,
    };
    var status = try advanceNativePrimaryTable(service, a, context, table_id);
    defer status.deinit(a);
    return std.json.Stringify.valueAlloc(a, status, .{});
}

pub fn reserveNativePrimaryTable(service: anytype, a: std.mem.Allocator, context: api_operation.RequestContext, request: @import("native_primary_birth.zig").Reserve) !void {
    if (!context.setting_admin) return error.Forbidden;
    try context.ensureActive();
    const bytes = try std.json.Stringify.valueAlloc(a, request, .{});
    defer a.free(bytes);
    try CatalogSession.ensureDecoderActivation(service, context, request.requiredVersion());
    const store = try CatalogSession.readConsistent(service, context);
    const receipt = blk: {
        service.lockCatalogMutation();
        defer service.unlockCatalogMutation();
        try store.nativePrimaryBirthControl(service.metadata_group_id, bytes, false);
        break :blk try CatalogSession.commitConditional(service, context, .{ .reserve_native_primary_table = bytes });
    };
    try CatalogSession.awaitApplied(service, context, receipt);
    return store.nativePrimaryBirthControl(service.metadata_group_id, bytes, true) catch error.MetadataMutationOutcomeUnknown;
}

/// Resume preparation from committed range status. Nothing in this round
/// publishes the table or enables a data route.
pub fn advanceNativePrimaryTable(service: anytype, a: std.mem.Allocator, input: api_operation.RequestContext, table_id: u64) !@import("native_primary_readiness.zig").TableStatus {
    if (!input.setting_admin) return error.Forbidden;
    const transport_mod = @import("managed_cohort_coordinator.zig");
    const context = try transport_mod.setupDeadline(input);
    try CatalogSession.ensureDecoderActivation(service, context, metadata_topology_protocol.native_primary_readiness_version);
    var status = try nativePrimaryTableReadiness(service, a, context, table_id);
    if (status.pending_groups.len == 0) return status;
    defer status.deinit(a);

    const native_birth = @import("native_primary_birth.zig");
    const store = service.projectedStore() orelse return error.MissingMetadataStore;
    var legacy_cut: ?metadata_api.AdminSnapshot = null;
    defer if (legacy_cut) |*cut| service.freeAdminSnapshot(cut);

    var local: ?CohortHttp = null;
    defer if (local) |*executor| executor.deinit();
    const transport: transport_mod.ReplicaTransport = try catalogTransport(service, &local);
    for (status.pending_groups) |group| {
        const bytes = try store.nativePrimaryPreparationCutJson(a, service.metadata_group_id, group);
        defer a.free(bytes);
        var parsed = try std.json.parseFromSlice(?native_birth.PreparationCut, a, bytes, .{});
        defer parsed.deinit();
        const collector = @import("native_primary_coordinator.zig");
        const admission = if (parsed.value) |*preparation| blk: {
            const cut = preparation.snapshot();
            break :blk try collector.collectRange(a, context, transport, preparation.authority, &cut, table_id, group);
        } else blk: {
            if (legacy_cut == null) legacy_cut = if (comptime @hasDecl(@TypeOf(service.*), "catalogSnapshot"))
                try service.catalogSnapshot(context)
            else
                try coherentLinearizableAdminSnapshot(@TypeOf(service.*), service, context);
            const cut = &legacy_cut.?;
            const incarnation = cut.status.metadata_incarnation orelse return error.InvalidNativePrimaryReadiness;
            break :blk try collector.collectRange(a, context, transport, .{ .metadata_group_id = service.metadata_group_id, .metadata_incarnation = incarnation }, cut, table_id, group);
        };
        defer a.free(admission.receipts);
        try admitNativePrimary(service, a, context, admission);
    }
    return nativePrimaryTableReadiness(service, a, context, table_id);
}

/// Retain one verified mount record per range. Each range is independent,
/// so retries resume the same reservation without collecting old proofs.
pub fn prepareNativePrimaryMounts(service: anytype, a: std.mem.Allocator, input: api_operation.RequestContext, table_id: u64) ![]u8 {
    if (!input.setting_admin) return error.Forbidden;
    const coordinator = @import("managed_cohort_coordinator.zig");
    const context = try coordinator.setupDeadline(input);
    try CatalogSession.ensureDecoderActivation(service, context, metadata_topology_protocol.native_primary_mount_version);
    const store = try CatalogSession.readConsistent(service, context);
    const group = service.metadata_group_id;
    const prepared = try store.nativePrimaryTableReadiness(a, group, table_id);
    defer a.free(prepared.pending_groups);
    if (prepared.plan == null) return error.StorageOwnerAdmissionPending;
    const pending = try store.nativePrimaryMountReadiness(a, group, table_id);
    defer a.free(pending.pending_groups);
    if (pending.pending_groups.len == 0) return std.json.Stringify.valueAlloc(a, pending, .{});

    var local: ?CohortHttp = null;
    defer if (local) |*executor| executor.deinit();
    const transport: coordinator.ReplicaTransport = try catalogTransport(service, &local);
    const wire = @import("native_primary_readiness.zig");
    for (pending.pending_groups) |data_group| {
        try context.ensureActive();
        const bytes = try store.nativePrimaryWriterCutJson(a, group, data_group);
        defer a.free(bytes);
        var parsed = try std.json.parseFromSlice(?@import("native_primary_birth.zig").PreparationCut, a, bytes, .{});
        defer parsed.deinit();
        const cut = if (parsed.value) |*value| value else return error.CatalogGenerationChanged;
        if (cut.table.table_id != table_id or cut.authority.metadata_group_id != group)
            return error.CatalogGenerationChanged;
        var nonce: [32]u8 = undefined;
        try std.Io.Threaded.global_single_threaded.io().randomSecure(&nonce);
        const proof: wire.MountedRange = @import("native_primary_coordinator.zig").collectMountedRange(a, context, transport, cut.authority, cut, data_group, nonce) catch |err| switch (err) {
            error.StorageOwnerAdmissionPending, error.ReadUnavailable => continue,
            else => return err,
        };
        defer a.free(proof.receipts);
        try confirmNativePrimaryMount(service, a, context, proof);
    }
    try service.ensureLinearizableReadWithContext(context);
    const status = try store.nativePrimaryMountReadiness(a, group, table_id);
    defer a.free(status.pending_groups);
    return std.json.Stringify.valueAlloc(a, status, .{});
}

fn confirmNativePrimaryMount(service: anytype, a: std.mem.Allocator, context: api_operation.RequestContext, proof: @import("native_primary_readiness.zig").MountedRange) !void {
    try context.ensureActive();
    const bytes = try std.json.Stringify.valueAlloc(a, proof, .{});
    defer a.free(bytes);
    const store = try CatalogSession.readConsistent(service, context);
    const receipt = blk: {
        service.lockCatalogMutation();
        defer service.unlockCatalogMutation();
        try store.nativePrimaryMountControl(service.metadata_group_id, bytes, false);
        break :blk try CatalogSession.commitConditional(service, context, .{ .confirm_native_primary_mount = bytes });
    };
    try CatalogSession.awaitApplied(service, context, receipt);
    return store.nativePrimaryMountControl(service.metadata_group_id, bytes, true) catch error.MetadataMutationOutcomeUnknown;
}

pub fn confirmNativeRestoreRange(service: anytype, a: std.mem.Allocator, input: api_operation.RequestContext, evidence: @import("native_primary_birth.zig").RestoreRangeCompletion) ![]u8 {
    if (!input.setting_admin) return error.Forbidden;
    try evidence.validate();
    const context = try @import("managed_cohort_coordinator.zig").setupDeadline(input);
    const bytes = try std.json.Stringify.valueAlloc(a, evidence, .{});
    defer a.free(bytes);
    try CatalogSession.ensureDecoderActivation(service, context, metadata_topology_protocol.native_primary_restore_verification_version);
    const store = try CatalogSession.readConsistent(service, context);
    const group = service.metadata_group_id;
    const receipt = blk: {
        service.lockCatalogMutation();
        defer service.unlockCatalogMutation();
        try store.nativeRestoreRangeControl(group, bytes, false);
        break :blk try CatalogSession.commitConditional(service, context, .{ .confirm_native_restore_range = bytes });
    };
    try CatalogSession.awaitApplied(service, context, receipt);
    store.nativeRestoreRangeControl(group, bytes, true) catch return error.MetadataMutationOutcomeUnknown;
    return a.dupe(u8, "{}");
}

pub fn confirmNativeCanceledRestoreDrainedVoter(service: anytype, a: std.mem.Allocator, input: api_operation.RequestContext, proof: @import("native_primary_birth.zig").CanceledRestoreRange.DrainProof) ![]u8 {
    if (!input.setting_admin) return error.Forbidden;
    const context = try @import("managed_cohort_coordinator.zig").setupDeadline(input);
    try recordNativeCanceledRestoreDrainedVoter(service, a, context, proof);
    return a.dupe(u8, "{}");
}

fn recordNativeCanceledRestoreDrainedVoter(service: anytype, a: std.mem.Allocator, context: api_operation.RequestContext, proof: @import("native_primary_birth.zig").CanceledRestoreRange.DrainProof) !void {
    try proof.request.validate();
    const bytes = try std.json.Stringify.valueAlloc(a, proof, .{});
    defer a.free(bytes);
    try CatalogSession.ensureDecoderActivation(service, context, metadata_topology_protocol.native_primary_restore_cleanup_version);
    const store = try CatalogSession.readConsistent(service, context);
    const group = service.metadata_group_id;
    const receipt = blk: {
        service.lockCatalogMutation();
        defer service.unlockCatalogMutation();
        if (store.nativeCanceledRestoreDrainedControl(group, bytes, true)) |_| {
            return;
        } else |err| switch (err) {
            error.MetadataMutationOutcomeUnknown => {},
            else => return err,
        }
        try store.nativeCanceledRestoreDrainedControl(group, bytes, false);
        break :blk try CatalogSession.commitConditional(service, context, .{ .confirm_native_canceled_restore_drained_voter = bytes });
    };
    try CatalogSession.awaitApplied(service, context, receipt);
    store.nativeCanceledRestoreDrainedControl(group, bytes, true) catch return error.MetadataMutationOutcomeUnknown;
}

/// Make all native point routes visible at one committed catalog position.
pub fn publishNativePrimaryRoutes(service: anytype, a: std.mem.Allocator, input: api_operation.RequestContext, table_id: u64) ![]u8 {
    return publishNativeTable(service, a, input, table_id, null);
}

pub fn publishNativeRestoreTable(service: anytype, a: std.mem.Allocator, input: api_operation.RequestContext, request: @import("native_primary_birth.zig").RestorePublicationRequest) ![]u8 {
    return publishNativeTable(service, a, input, request.table_id, request.source);
}

fn publishNativeTable(service: anytype, a: std.mem.Allocator, input: api_operation.RequestContext, table_id: u64, restore_source: ?@import("native_primary_birth.zig").RestoreSource) ![]u8 {
    if (!input.setting_admin) return error.Forbidden;
    const context = try @import("managed_cohort_coordinator.zig").setupDeadline(input);
    try CatalogSession.ensureDecoderActivation(service, context, if (restore_source != null)
        metadata_topology_protocol.native_primary_restore_verification_version
    else
        metadata_topology_protocol.native_primary_publication_version);
    const store = try CatalogSession.readConsistent(service, context);
    const group = service.metadata_group_id;
    const publication = if (restore_source) |source|
        try store.nativeRestorePublicationPlan(group, .{ .table_id = table_id, .source = source })
    else
        try store.nativePrimaryPublicationPlan(group, table_id);
    const receipt = blk: {
        service.lockCatalogMutation();
        defer service.unlockCatalogMutation();
        if (restore_source != null)
            try store.nativeRestorePublicationControl(group, publication, false)
        else
            try store.nativePrimaryPublicationControl(group, publication, false);
        break :blk try CatalogSession.commitConditional(service, context, if (restore_source != null)
            .{ .publish_native_restore_table = .{ .publication = publication, .completed_at_ms = platform_clock.Clock.real().nowRealtimeMs() } }
        else
            .{ .publish_native_primary_routes = publication });
    };
    try CatalogSession.awaitApplied(service, context, receipt);
    const observed = if (restore_source != null)
        store.nativeRestorePublicationControl(group, publication, true)
    else
        store.nativePrimaryPublicationControl(group, publication, true);
    observed catch return error.MetadataMutationOutcomeUnknown;
    return std.json.Stringify.valueAlloc(a, publication, .{});
}

/// Withdraw the exact publication in metadata before asking data voters to
/// fence it. An exact retry recovers the same intent while routes stay closed.
pub fn beginNativePrimaryRetirement(service: anytype, a: std.mem.Allocator, input: api_operation.RequestContext, publication: @import("native_primary_birth.zig").Publication) ![]u8 {
    if (!input.setting_admin) return error.Forbidden;
    const context = try @import("managed_cohort_coordinator.zig").setupDeadline(input);
    try commitNativePrimaryRetirementIntent(service, context, publication);
    return std.json.Stringify.valueAlloc(a, publication, .{});
}

fn commitNativePrimaryRetirementIntent(service: anytype, context: api_operation.RequestContext, publication: @import("native_primary_birth.zig").Publication) !void {
    try publication.validate();
    try CatalogSession.ensureDecoderActivation(service, context, metadata_topology_protocol.native_primary_retirement_version);
    const store = try CatalogSession.readConsistent(service, context);
    const group = service.metadata_group_id;
    const receipt = blk: {
        service.lockCatalogMutation();
        defer service.unlockCatalogMutation();
        if (store.nativePrimaryRetirementControl(group, publication, true)) |_| {
            return;
        } else |err| switch (err) {
            error.MetadataMutationOutcomeUnknown => {},
            else => return err,
        }
        try store.nativePrimaryRetirementControl(group, publication, false);
        break :blk try CatalogSession.commitConditional(service, context, .{ .begin_native_primary_retirement = publication });
    };
    try CatalogSession.awaitApplied(service, context, receipt);
    store.nativePrimaryRetirementControl(group, publication, true) catch return error.MetadataMutationOutcomeUnknown;
}

/// Qualify the current roster, then send the proof only to its observed
/// leader. A retry can observe the same fence after a leadership change.
pub fn fenceNativePrimaryRange(service: anytype, a: std.mem.Allocator, input: api_operation.RequestContext, data_group: u64) ![]u8 {
    if (!input.setting_admin) return error.Forbidden;
    const context = try @import("managed_cohort_coordinator.zig").setupDeadline(input);
    return std.json.Stringify.valueAlloc(a, try fenceNativePrimaryRangeForIntent(service, a, context, data_group, null), .{});
}

fn fenceNativePrimaryRangeForIntent(service: anytype, a: std.mem.Allocator, context: api_operation.RequestContext, data_group: u64, expected_intent: ?[32]u8) !@import("native_primary_readiness.zig").RetirementFenceReceipt {
    const coordinator = @import("managed_cohort_coordinator.zig");
    const store = try CatalogSession.readConsistent(service, context);
    const group = service.metadata_group_id;
    if (try store.nativePrimaryFencedRange(a, group, data_group)) |durable| {
        if (expected_intent) |expected| {
            if (!std.crypto.timing_safe.eql([32]u8, expected, durable.intent)) return error.CatalogGenerationChanged;
        }
        return durable;
    }
    const bytes = try store.nativePrimaryRetirementRouteJson(a, group, data_group);
    defer a.free(bytes);
    const birth = @import("native_primary_birth.zig");
    const route = try std.json.parseFromSlice(?birth.Retirement.Route, a, bytes, .{});
    defer route.deinit();
    var canceled_route: ?std.json.Parsed(?birth.CanceledRestoreRange) = null;
    defer if (canceled_route) |parsed| parsed.deinit();
    const scope = if (route.value) |published| published.fenceScope() else canceled: {
        const canceled_bytes = try store.nativeCanceledRestoreRangeJson(a, group, data_group);
        defer a.free(canceled_bytes);
        const parsed = try std.json.parseFromSlice(?birth.CanceledRestoreRange, a, canceled_bytes, .{ .allocate = .alloc_always });
        canceled_route = parsed;
        const range = parsed.value orelse return error.CatalogGenerationChanged;
        break :canceled try range.fenceScope();
    };
    if (scope.group_id != data_group) return error.CatalogGenerationChanged;
    if (expected_intent) |expected| {
        if (!std.crypto.timing_safe.eql([32]u8, expected, scope.intent)) return error.CatalogGenerationChanged;
    } else {
        // The table-scoped caller already activated the decoder for its cut.
        try CatalogSession.ensureDecoderActivation(service, context, metadata_topology_protocol.native_primary_fenced_range_version);
    }

    var local: ?CohortHttp = null;
    defer if (local) |*executor| executor.deinit();
    const transport: coordinator.ReplicaTransport = try catalogTransport(service, &local);
    var nonce: [32]u8 = undefined;
    try std.Io.Threaded.global_single_threaded.io().randomSecure(&nonce);
    const native = @import("native_primary_coordinator.zig");
    const proof = try native.collectRetirementSupport(a, context, transport, scope, nonce);
    defer a.free(proof.receipts);
    try service.ensureLinearizableReadWithContext(context);
    try store.verifyNativePrimaryRetirementSupport(a, group, proof);
    const leader = proof.binding.mount.position.leader_id;
    for (scope.endpoints) |endpoint| {
        if (endpoint.target.node_id != leader) continue;
        const uri = endpoint.api_url orelse return error.StoreRootEnrollmentChanged;
        try context.ensureActive();
        context.markSQLSubmission();
        const receipt = (transport.submitNativeRetirementFence(a, context, uri, proof) catch return error.MetadataMutationOutcomeUnknown) orelse
            return error.MetadataMutationOutcomeUnknown;
        receipt.validate() catch return error.MetadataMutationOutcomeUnknown;
        // Use another challenge so the apply receipts can only be collected
        // for this observation, after the leader returned the fence position.
        var applied_nonce: [32]u8 = undefined;
        std.Io.Threaded.global_single_threaded.io().randomSecure(&applied_nonce) catch return error.MetadataMutationOutcomeUnknown;
        const applied = native.collectRetirementApplied(a, context, transport, scope, .{
            .fence = receipt,
            .nonce = applied_nonce,
        }) catch return error.MetadataMutationOutcomeUnknown;
        defer a.free(applied.receipts);
        service.ensureLinearizableReadWithContext(context) catch return error.MetadataMutationOutcomeUnknown;
        const encoded = try std.json.Stringify.valueAlloc(a, applied, .{});
        defer a.free(encoded);
        const proposal = blk: {
            service.lockCatalogMutation();
            defer service.unlockCatalogMutation();
            if (store.nativePrimaryFencedRangeControl(group, encoded, true)) |_| {
                return receipt;
            } else |err| switch (err) {
                error.MetadataMutationOutcomeUnknown => {},
                else => return error.MetadataMutationOutcomeUnknown,
            }
            store.nativePrimaryFencedRangeControl(group, encoded, false) catch return error.MetadataMutationOutcomeUnknown;
            break :blk CatalogSession.commitConditional(service, context, .{ .confirm_native_primary_fenced_range = encoded }) catch return error.MetadataMutationOutcomeUnknown;
        };
        try CatalogSession.awaitApplied(service, context, proposal);
        store.nativePrimaryFencedRangeControl(group, encoded, true) catch return error.MetadataMutationOutcomeUnknown;
        return receipt;
    }
    return error.StoreRootEnrollmentChanged;
}

/// Fence a canceled admitted range and retire its outstanding local owners.
/// Each acknowledgement commits independently so a retry skips completed voters.
pub fn advanceNativeCanceledRestoreRange(service: anytype, a: std.mem.Allocator, input: api_operation.RequestContext, data_group: u64) ![]u8 {
    if (!input.setting_admin) return error.Forbidden;
    const Scope = @import("native_primary_birth.zig").CanceledRestoreRange;
    const coordinator = @import("managed_cohort_coordinator.zig");
    const context = try coordinator.setupDeadline(input);
    const store = try CatalogSession.readConsistent(service, context);
    const group = service.metadata_group_id;
    const bytes = try store.nativeCanceledRestoreRangeJson(a, group, data_group);
    defer a.free(bytes);
    if (bytes.len > Scope.max_encoded_bytes) return error.CatalogCommandTooLarge;
    const parsed = try std.json.parseFromSlice(?Scope, a, bytes, .{});
    defer parsed.deinit();
    const scope = parsed.value orelse return error.CatalogGenerationChanged;
    if (scope.admitted_plan != null and scope.fenced == null) {
        context.markSQLSubmission();
        _ = try fenceNativePrimaryRangeForIntent(service, a, context, data_group, scope.intent);
    }
    if (scope.pending_store_ids.len == 0) return a.dupe(u8, bytes);
    var local: ?CohortHttp = null;
    defer if (local) |*executor| executor.deinit();
    const transport: coordinator.ReplicaTransport = try catalogTransport(service, &local);
    var nonce: [32]u8 = undefined;
    try std.Io.Threaded.global_single_threaded.io().randomSecure(&nonce);
    for (scope.endpoints) |endpoint| {
        if (std.mem.indexOfScalar(u64, scope.pending_store_ids, endpoint.target.store_id) == null) continue;
        const uri = endpoint.api_url orelse continue;
        context.ensureActive() catch break;
        const request: Scope.DrainRequest = .{ .group_id = data_group, .target = endpoint.target, .intent = scope.intent, .nonce = nonce };
        context.markSQLSubmission();
        const receipt = transport.drainNativeCanceledRestore(a, context, uri, request) catch |err| switch (err) {
            error.OutOfMemory => return error.MetadataMutationOutcomeUnknown,
            else => continue,
        };
        recordNativeCanceledRestoreDrainedVoter(service, a, context, .{ .request = request, .receipt = receipt }) catch |err| switch (err) {
            error.OutOfMemory => return error.MetadataMutationOutcomeUnknown,
            else => continue,
        };
    }
    service.ensureLinearizableReadWithContext(context) catch return error.MetadataMutationOutcomeUnknown;
    return store.nativeCanceledRestoreRangeJson(a, group, data_group) catch return error.MetadataMutationOutcomeUnknown;
}

/// Advance the exact table publication once under a single request budget.
/// Independent ranges can make progress when another voter is still catching
/// up. Only a fresh metadata cut can report the whole table fenced.
pub fn advanceNativePrimaryRetirement(service: anytype, a: std.mem.Allocator, input: api_operation.RequestContext, publication: @import("native_primary_birth.zig").Publication) ![]u8 {
    if (!input.setting_admin) return error.Forbidden;
    const wire = @import("native_primary_birth.zig").Retirement;
    const context = try @import("managed_cohort_coordinator.zig").setupDeadline(input);
    try publication.validate();
    const store = try CatalogSession.readConsistent(service, context);
    const group = service.metadata_group_id;
    const initial_json = try store.nativePrimaryRetirementProgressJson(a, group, publication);
    defer a.free(initial_json);
    if (initial_json.len > wire.Progress.max_encoded_bytes) return error.CatalogCommandTooLarge;
    const initial = try std.json.parseFromSlice(wire.Progress, a, initial_json, .{});
    defer initial.deinit();
    if (!std.meta.eql(initial.value.publication, publication)) return error.CatalogGenerationChanged;
    // All metadata readers must enforce the terminal writer cut before
    // issuing table-wide drain authority, including on completed retries.
    try CatalogSession.ensureDecoderActivation(service, context, metadata_topology_protocol.native_primary_drain_version);
    if (initial.value.retiring and initial.value.pending_groups.len == 0)
        return a.dupe(u8, initial_json);
    if (!initial.value.retiring) try commitNativePrimaryRetirementIntent(service, context, publication);
    // From here the intent is known durable even if this request was a retry.
    context.markSQLSubmission();
    for (initial.value.pending_groups) |data_group| {
        context.ensureActive() catch break;
        _ = fenceNativePrimaryRangeForIntent(service, a, context, data_group, initial.value.intent) catch |err| switch (err) {
            error.MetadataMutationOutcomeUnknown, error.MetadataUnavailable, error.ReadUnavailable, error.NotLeader, error.StorageOwnerAdmissionPending, error.StoreRootEnrollmentChanged => continue,
            else => return error.MetadataMutationOutcomeUnknown,
        };
    }
    service.ensureLinearizableReadWithContext(context) catch return error.MetadataMutationOutcomeUnknown;
    return store.nativePrimaryRetirementProgressJson(a, group, publication) catch return error.MetadataMutationOutcomeUnknown;
}

/// Ask only unresolved physical roots to close the exact assignment.
/// Return a fresh read of stores still missing a committed acknowledgement.
pub fn drainNativePrimaryTable(service: anytype, a: std.mem.Allocator, input: api_operation.RequestContext, publication: @import("native_primary_birth.zig").Publication) ![]u8 {
    if (!input.setting_admin) return error.Forbidden;
    const birth = @import("native_primary_birth.zig");
    const coordinator = @import("managed_cohort_coordinator.zig");
    const context = try coordinator.setupDeadline(input);
    try publication.validate();
    const store = try CatalogSession.readConsistent(service, context);
    const group = service.metadata_group_id;
    const bytes = try store.nativePrimaryDrainEndpointsJson(a, group, publication);
    defer a.free(bytes);
    if (bytes.len > birth.max_cut_bytes) return error.CatalogCommandTooLarge;
    const endpoints = try std.json.parseFromSlice([]const birth.PointRoute.Endpoint, a, bytes, .{});
    defer endpoints.deinit();
    if (endpoints.value.len == 0)
        return std.json.Stringify.valueAlloc(a, birth.Retirement.DrainProgress{ .publication = publication, .pending_targets = &.{} }, .{});
    try CatalogSession.ensureDecoderActivation(service, context, metadata_topology_protocol.native_primary_drain_receipt_version);

    var local: ?CohortHttp = null;
    defer if (local) |*executor| executor.deinit();
    const transport: coordinator.ReplicaTransport = try catalogTransport(service, &local);
    var nonce: [32]u8 = undefined;
    try std.Io.Threaded.global_single_threaded.io().randomSecure(&nonce);
    for (endpoints.value) |endpoint| {
        const uri = endpoint.api_url orelse continue;
        context.ensureActive() catch break;
        const request: birth.Retirement.DrainRequest = .{ .publication = publication, .target = endpoint.target, .nonce = nonce };
        context.markSQLSubmission();
        const receipt = transport.drainNativePrimary(a, context, uri, request) catch continue;
        const encoded = try std.json.Stringify.valueAlloc(a, birth.Retirement.DrainProof{ .request = request, .receipt = receipt }, .{});
        defer a.free(encoded);
        confirmNativePrimaryDrainedStore(service, context, encoded) catch continue;
    }

    service.ensureLinearizableReadWithContext(context) catch return error.MetadataMutationOutcomeUnknown;
    const remaining = store.nativePrimaryDrainEndpointsJson(a, group, publication) catch return error.MetadataMutationOutcomeUnknown;
    defer a.free(remaining);
    const unresolved = try std.json.parseFromSlice([]const birth.PointRoute.Endpoint, a, remaining, .{});
    defer unresolved.deinit();
    const pending = try a.alloc(birth.Target, unresolved.value.len);
    defer a.free(pending);
    for (pending, unresolved.value) |*target, endpoint| target.* = endpoint.target;
    return std.json.Stringify.valueAlloc(a, birth.Retirement.DrainProgress{ .publication = publication, .pending_targets = pending }, .{});
}

fn confirmNativePrimaryDrainedStore(service: anytype, context: api_operation.RequestContext, encoded: []const u8) !void {
    const store = try CatalogSession.readConsistent(service, context);
    const group = service.metadata_group_id;
    const proposal = blk: {
        service.lockCatalogMutation();
        defer service.unlockCatalogMutation();
        if (store.nativePrimaryDrainedStoreControl(group, encoded, true)) |_| {
            return;
        } else |err| switch (err) {
            error.MetadataMutationOutcomeUnknown => {},
            else => return err,
        }
        try store.nativePrimaryDrainedStoreControl(group, encoded, false);
        break :blk try CatalogSession.commitConditional(service, context, .{ .confirm_native_primary_drained_store = encoded });
    };
    try CatalogSession.awaitApplied(service, context, proposal);
    store.nativePrimaryDrainedStoreControl(group, encoded, true) catch return error.MetadataMutationOutcomeUnknown;
}

/// Make the exact retired publication disappear from name-based lookups.
pub fn releaseNativePrimaryName(service: anytype, a: std.mem.Allocator, input: api_operation.RequestContext, publication: @import("native_primary_birth.zig").Publication) ![]u8 {
    if (!input.setting_admin) return error.Forbidden;
    const context = try @import("managed_cohort_coordinator.zig").setupDeadline(input);
    try publication.validate();
    try CatalogSession.ensureDecoderActivation(service, context, metadata_topology_protocol.native_primary_name_release_version);
    const store = try CatalogSession.readConsistent(service, context);
    const group = service.metadata_group_id;
    const proposal = blk: {
        service.lockCatalogMutation();
        defer service.unlockCatalogMutation();
        if (store.nativePrimaryReleaseControl(group, publication, true)) |_| {
            return std.json.Stringify.valueAlloc(a, publication, .{});
        } else |err| switch (err) {
            error.MetadataMutationOutcomeUnknown => {},
            else => return err,
        }
        try store.nativePrimaryReleaseControl(group, publication, false);
        break :blk try CatalogSession.commitConditional(service, context, .{ .release_native_primary_name = publication });
    };
    try CatalogSession.awaitApplied(service, context, proposal);
    store.nativePrimaryReleaseControl(group, publication, true) catch return error.MetadataMutationOutcomeUnknown;
    return std.json.Stringify.valueAlloc(a, publication, .{});
}

/// Retire the captured owner under a shared deadline and resume from each
/// committed stage. A replay only acts on this exact publication.
pub fn dropNativePrimaryTable(service: anytype, a: std.mem.Allocator, input: api_operation.RequestContext, publication: @import("native_primary_birth.zig").Publication) ![]u8 {
    if (!input.setting_admin) return error.Forbidden;
    const birth = @import("native_primary_birth.zig");
    const context = try @import("managed_cohort_coordinator.zig").setupDeadline(input);
    try publication.validate();
    try CatalogSession.ensureDecoderActivation(service, context, metadata_topology_protocol.native_primary_name_release_version);
    const store = try CatalogSession.readConsistent(service, context);
    if (store.nativePrimaryReleaseControl(service.metadata_group_id, publication, true)) |_| {
        return std.json.Stringify.valueAlloc(a, publication, .{});
    } else |err| switch (err) {
        error.MetadataMutationOutcomeUnknown => {},
        else => return err,
    }

    const retired = try advanceNativePrimaryRetirement(service, a, context, publication);
    defer a.free(retired);
    context.markSQLSubmission();
    const retirement = std.json.parseFromSlice(birth.Retirement.Progress, a, retired, .{}) catch return error.MetadataMutationOutcomeUnknown;
    defer retirement.deinit();
    if (!std.meta.eql(retirement.value.publication, publication) or !retirement.value.retiring or retirement.value.pending_groups.len != 0)
        return error.MetadataMutationOutcomeUnknown;

    const drained = drainNativePrimaryTable(service, a, context, publication) catch return error.MetadataMutationOutcomeUnknown;
    defer a.free(drained);
    const drain = std.json.parseFromSlice(birth.Retirement.DrainProgress, a, drained, .{}) catch return error.MetadataMutationOutcomeUnknown;
    defer drain.deinit();
    if (!std.meta.eql(drain.value.publication, publication) or drain.value.pending_targets.len != 0)
        return error.MetadataMutationOutcomeUnknown;
    return releaseNativePrimaryName(service, a, context, publication) catch return error.MetadataMutationOutcomeUnknown;
}

/// Record verified native storage readiness through a conditional catalog
/// transition. Serving and table publication consume a separate admission decision.
pub fn admitNativePrimary(service: anytype, a: std.mem.Allocator, context: api_operation.RequestContext, request: @import("native_primary_readiness.zig").Admission) !void {
    if (!context.setting_admin) return error.Forbidden;
    try context.ensureActive();
    const bytes = try std.json.Stringify.valueAlloc(a, request, .{});
    defer a.free(bytes);
    try CatalogSession.ensureDecoderActivation(service, context, metadata_topology_protocol.native_primary_readiness_version);
    const store = try CatalogSession.readConsistent(service, context);
    const receipt = blk: {
        service.lockCatalogMutation();
        defer service.unlockCatalogMutation();
        try store.nativePrimaryReadinessControl(service.metadata_group_id, bytes, false);
        break :blk try CatalogSession.commitConditional(service, context, .{ .admit_native_primary = bytes });
    };
    try CatalogSession.awaitApplied(service, context, receipt);
    return store.nativePrimaryReadinessControl(service.metadata_group_id, bytes, true) catch error.MetadataMutationOutcomeUnknown;
}

pub fn mutateManagedTableFile(service: anytype, a: std.mem.Allocator, context: api_operation.RequestContext, command: @import("managed_table_file.zig").Command) ![]u8 {
    if (command.requiresAdmin() and !context.setting_admin) return error.Forbidden;
    try context.ensureActive();
    const bytes = try std.json.Stringify.valueAlloc(a, command, .{});
    defer a.free(bytes);
    try @import("managed_table_file.zig").validateCommand(a, bytes);
    if (command.plan().group.metadata_group_id != service.metadata_group_id) return error.StoreRootEnrollmentChanged;
    // An administrative request may advance the voter floor. Store-issued
    // acknowledgments and cutover decisions require an active decoder.
    if (command.proofProtocolVersion()) |version| {
        if (context.setting_admin) try CatalogSession.ensureDecoderActivation(service, context, version);
    }
    if (command == .reserve) try CatalogSession.ensureDecoderActivation(service, context, ProofPolicy.managed_file.version());
    const store = try CatalogSession.readConsistent(service, context);
    service.lockCatalogMutation();
    var locked = true;
    defer if (locked) service.unlockCatalogMutation();
    const checked = try store.managedTableFileControlJson(a, service.metadata_group_id, .{ .preflight = command });
    a.free(checked);
    const receipt = try CatalogSession.commitConditional(service, context, .{ .apply_managed_table_file = bytes });
    service.unlockCatalogMutation();
    locked = false;
    try CatalogSession.awaitApplied(service, context, receipt);
    return store.managedTableFileControlJson(a, service.metadata_group_id, .{ .observe = command }) catch return error.MetadataMutationOutcomeUnknown;
}
