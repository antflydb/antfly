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

//! Shared managed storage and native primary lifecycle. Both catalog
//! adapters dispatch their remaining Call tags here at compile time.
//! Register a handler once. An unhandled tag fails compilation.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const provisioning = @import("catalog_provisioning.zig");
const protocol = @import("topology_protocol.zig");
const proof = @import("hybrid_proof.zig");
const Command = @import("storage/mod.zig").TransitionCommand;
const Request = @import("antfly_local_sources").api_operation.RequestContext;
const roots = @import("catalog_store_root.zig");

const Handlers = struct {
    pub const advance_managed_table = provisioning.advanceManagedTable;
    pub const reserve_managed_cohort_files = provisioning.reserveManagedCohortFiles;
    pub const publish_native_primary_routes = provisioning.publishNativePrimaryRoutes;
    pub const advance_native_canceled_restore_range = provisioning.advanceNativeCanceledRestoreRange;
    pub const confirm_native_canceled_restore_drained_voter = provisioning.confirmNativeCanceledRestoreDrainedVoter;
    pub const confirm_native_restore_range = provisioning.confirmNativeRestoreRange;
    pub const publish_native_restore_table = provisioning.publishNativeRestoreTable;
    pub const begin_native_primary_retirement = provisioning.beginNativePrimaryRetirement;
    pub const release_native_primary_name = provisioning.releaseNativePrimaryName;
    pub const drop_native_primary_table = provisioning.dropNativePrimaryTable;
    pub const drain_native_primary_table = provisioning.drainNativePrimaryTable;
    pub const advance_native_primary_retirement = provisioning.advanceNativePrimaryRetirement;
    pub const fence_native_primary_range = provisioning.fenceNativePrimaryRange;
    pub const prepare_native_primary_mounts = provisioning.prepareNativePrimaryMounts;
    pub const prepare_native_primary_create = provisioning.prepareNativePrimaryCreate;
    pub const managed_table_file = provisioning.mutateManagedTableFile;
    pub const reserve_managed_table = provisioning.reserveManagedTable;
    pub const seal_managed_table = provisioning.sealManagedTable;
    pub const publish_managed_table = provisioning.publishManagedTable;
    pub const advance_managed_table_grants = provisioning.advanceManagedTableGrants;
    pub const assemble_managed_replica_cohort = provisioning.assembleManagedReplicaCohort;
    pub const admit_managed_replica_cohort = provisioning.admitManagedReplicaCohort;
    pub const start_managed_checkpoint_policy = roots.startManagedCheckpointPolicy;
    pub const activate_managed_checkpoint_policy = roots.activateManagedCheckpointPolicy;
    pub const change_managed_checkpoint = roots.changeManagedCheckpoint;
};

pub fn dispatch(session: anytype, a: std.mem.Allocator, request: Request, comptime tag: std.meta.Tag(@import("../system_catalog/server_call.zig").Call), payload: anytype) anyerror![]u8 {
    if (comptime !@hasDecl(Handlers, @tagName(tag))) @compileError("catalog operation lacks shared dispatch or protocol requirement: " ++ @tagName(tag));
    const handler = @field(Handlers, @tagName(tag));
    return handler(session, a, request, payload);
}

/// An enrollment can outlive the caller and any one voter. Protect the
/// decoder needed to finish it before reserving files. The command itself
/// retains its exact wire version. Other commands sharing a wire version
/// (including cohort attestations) do not inherit this requirement.
pub const ActivationPolicy = struct {
    managed_publication: u16 = 0,

    pub fn forSession(backend: anytype) ActivationPolicy {
        const Session = @TypeOf(backend.*);
        return if (@hasDecl(Session, "lifecycle_activation")) Session.lifecycle_activation else .{};
    }

    pub fn required(self: ActivationPolicy, tag: std.meta.Tag(Command), wire: u16) u16 {
        return switch (tag) {
            .reserve_managed_table, .publish_managed_table => @max(wire, self.managed_publication),
            else => wire,
        };
    }
};

/// These versions identify storage protocols. Reserved and unrelated
/// versions must never become admissible through this registry.
pub fn supportsDecoder(version: u16) bool {
    return switch (version) {
        protocol.managed_table_file_version...protocol.managed_field_roles_version,
        protocol.managed_sql_grant_cut_version,
        protocol.managed_document_confirmation_version,
        protocol.managed_checkpoint_pq_version,
        protocol.managed_checkpoint_successor_version,
        protocol.managed_table_file_cipher_version,
        protocol.native_primary_readiness_version...protocol.native_primary_restore_cleanup_version,
        protocol.signed_native_backup_restore_version,
        proof.GroupFloor.signed_manifest.version(),
        protocol.managed_initial_wrapping_keys_version,
        protocol.managed_file_rotation_version,
        protocol.managed_file_rotation_cutover_pq_version...proof.Policy.managed_file.version(),
        => true,
        else => false,
    };
}

/// The marker raises the minimum decoder even on a malformed envelope.
/// Only a reservation of an empty native successor may use this activation.
/// The owning transaction verifies the signed archive and the full plan.
pub fn hasNativeDropReservation(a: std.mem.Allocator, command: Command) error{OutOfMemory}!bool {
    const wire = @import("schema_reader_wire.zig");
    const Target = struct {
        native_drop_settlement: ?[32]u8 = null,
        native_reset: ?struct { source_group_id: u64 } = null,
        empty_generation: bool = false,
    };
    const Plan = struct { targets: []const Target };
    const Reservation = struct { plan: Plan, action: enum { reserve } };
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const opts: std.json.ParseOptions = .{ .ignore_unknown_fields = true };
    const plan = switch (command) {
        .create_restore_job_with_staging => |value| blk: {
            if (!wire.requiresNativeDropSettlement(value.plan_json)) return false;
            break :blk record_reader.parseFromSliceLeaky(Plan, arena.allocator(), value.plan_json, opts) catch |err| return if (err == error.OutOfMemory) error.OutOfMemory else false;
        },
        .apply_restore_staging => |bytes| blk: {
            if (!wire.requiresNativeDropSettlement(bytes)) return false;
            const reservation = record_reader.parseFromSliceLeaky(Reservation, arena.allocator(), bytes, opts) catch |err| return if (err == error.OutOfMemory) error.OutOfMemory else false;
            break :blk reservation.plan;
        },
        else => return false,
    };
    var found = false;
    for (plan.targets) |target| if (target.native_drop_settlement) |digest| {
        const guard = target.native_reset orelse return false;
        if (!target.empty_generation or guard.source_group_id == 0 or std.mem.allEqual(u8, &digest, 0)) return false;
        found = true;
    };
    return found;
}

/// All encrypted native operations require voters able to enforce
/// the admitted repository identity through retries and restore cleanup.
pub fn nativeRestoreJobDecoder(a: std.mem.Allocator, command: Command) error{OutOfMemory}!?u16 {
    const inputs = @import("../api/restore_job_inputs.zig");
    const record = switch (command) {
        .create_restore_job, .upsert_restore_job => |job| job,
        .create_restore_job_with_staging => return if (try hasNativeDropReservation(a, command)) protocol.lost_native_settlement_version else null,
        else => return null,
    };
    if (!try inputs.requiresNativeBackupVersion(a, record.value)) return null;
    return proof.GroupFloor.signed_manifest.version();
}

/// Both voter admission and conditional submission use the wire payload's
/// decoder floor. A null result leaves admission to another command family.
pub fn decoder(a: std.mem.Allocator, command: Command) error{OutOfMemory}!?u16 {
    switch (command) {
        .admit_native_primary => return protocol.native_primary_readiness_version,
        .confirm_native_primary_mount => return protocol.native_primary_mount_version,
        .confirm_native_canceled_restore_drained_voter => return protocol.native_primary_restore_cleanup_version,
        .confirm_native_restore_range, .publish_native_restore_table => return protocol.native_primary_restore_verification_version,
        .publish_native_primary_routes => return protocol.native_primary_publication_version,
        .begin_native_primary_retirement => return protocol.native_primary_retirement_version,
        .confirm_native_primary_fenced_range => return protocol.native_primary_fenced_range_version,
        .confirm_native_primary_drained_store => return protocol.native_primary_drain_receipt_version,
        .release_native_primary_name => return protocol.native_primary_name_release_version,
        .reserve_native_primary_table => |bytes| {
            const birth = @import("native_primary_birth.zig");
            const fields = struct { restore_source: ?birth.RestoreSource = null };
            const decoded = record_reader.parseFromSlice(fields, a, bytes, .{ .ignore_unknown_fields = true }) catch |err| switch (err) {
                error.OutOfMemory => return error.OutOfMemory,
                else => return protocol.native_primary_restore_reservation_version,
            };
            defer decoded.deinit();
            return if (decoded.value.restore_source) |source|
                if (source.job_id != null) protocol.native_primary_restore_verification_version else protocol.native_primary_restore_reservation_version
            else
                protocol.native_primary_birth_version;
        },
        .apply_managed_table_file => |bytes| {
            const parsed = record_reader.parseFromSlice(@import("managed_table_file.zig").Command, a, bytes, .{}) catch |err| switch (err) {
                error.OutOfMemory => return error.OutOfMemory,
                else => return protocol.managed_file_provision_ticket_version,
            };
            defer parsed.deinit();
            if (parsed.value.proofProtocolVersion()) |version| return version;
            return if (parsed.value.plan().cohort_digest != null)
                protocol.managed_file_provision_ticket_version
            else
                protocol.managed_table_file_version;
        },
        .apply_managed_checkpoint_policy => return protocol.managed_checkpoint_pq_version,
        .apply_managed_checkpoint_successor => return protocol.managed_checkpoint_successor_version,
        .apply_managed_replica_cohort => |bytes| {
            const parsed = record_reader.parseFromSlice(@import("managed_replica_cohort.zig").Cohort, a, bytes, .{}) catch |err| switch (err) {
                error.OutOfMemory => return error.OutOfMemory,
                else => return protocol.managed_cohort_row_bounds_version,
            };
            defer parsed.deinit();
            return parsed.value.requiredVersion();
        },
        .reserve_managed_table => |bytes| {
            const parsed = record_reader.parseFromSlice(@import("managed_table_birth.zig").Pending, a, bytes, .{}) catch |err| switch (err) {
                error.OutOfMemory => return error.OutOfMemory,
                else => return protocol.managed_sql_reservation_version,
            };
            defer parsed.deinit();
            return @max(parsed.value.protocolVersion(), protocol.managed_table_range_reservation_version);
        },
        .seal_managed_table => return protocol.managed_table_seal_version,
        .publish_managed_table => return protocol.managed_table_publish_version,
        .advance_managed_table_grants => return protocol.managed_table_grant_revision_version,
        else => return null,
    }
}

pub fn enrollmentDeferred(err: anyerror) bool {
    return @import("authority.zig").isRetryableError(err) or switch (err) {
        error.MetadataMutationNotApplied,
        error.CatalogPublicationProofPending,
        error.CatalogGenerationChanged,
        error.MetadataMutationOutcomeUnknown,
        error.TableTopologyProtocolUpgradeRequired,
        error.Canceled,
        error.Cancelled,
        error.DeadlineExceeded,
        => true,
        else => false,
    };
}

/// One bounded page per dispatch. Both schedulers bind a fresh request to
/// the captured assignment, including cancellation and the setup deadline.
pub fn enrollNext(svc: anytype, a: std.mem.Allocator, sweep: *@import("managed_table_coordinator.zig").Sweep, context: Request) !void {
    if (context.metadata_work == null or !std.meta.eql(context.metadata_work, sweep.owner)) return error.NotLeader;
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    // The local index only selects a candidate. Advance reads the
    // reservation at an authorized cut before acting, so idle polls need no
    // quorum round trip and a stale candidate cannot advance enrollment.
    const bytes = (try store.nextManagedEnrollmentWorkJson(a, svc.metadata_group_id, sweep.after_table)) orelse {
        _ = try sweep.begin(null);
        return;
    };
    defer a.free(bytes);
    const Work = @import("managed_table_birth.zig").EnrollmentWork;
    if (bytes.len > Work.max_encoded_bytes) return error.InvalidCatalogRecord;
    const parsed = try record_reader.parseFromSlice(Work, a, bytes, .{});
    defer parsed.deinit();
    try @import("catalog_session.zig").validateWorkAuthority(svc, context);
    const request = (try sweep.begin(parsed.value)) orelse return;
    _ = try provisioning.advanceManagedTableProgress(svc, a, context, request);
}
