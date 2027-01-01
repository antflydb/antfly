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

//! CDC snapshot and stream delivery through an incarnation-scoped catalog worker.
const std = @import("std");
const api = @import("api.zig");
const storage = @import("storage/mod.zig");
const manager = @import("table_manager.zig");
const control = @import("source_control.zig");
const native = @import("native_source_delivery.zig");
const backfill = @import("replication_backfill.zig");
const LakeOwner = @import("../serverless/lake_ingestion.zig").StreamOwner;
const LakeOptions = @import("../api/lake_source_owner.zig").Options;
const Context = @import("antfly_local_sources").api_operation.RequestContext;
const Token = @import("antfly_local_sources").api_operation.GroupWorkToken;
const Hosted = @import("../api/hosted_completion.zig").Hosted;
const Retained = @import("../api/source_payload_retention.zig").Store;
const Authorizer = @import("antfly_local_sources").api_stored_destination_authorization.Authorizer;
const A = std.mem.Allocator;
const Table = manager.TableRecord;
const Status = manager.ReplicationSourceStatusRecord;

pub const LakeResolver = struct {
    ptr: *anyopaque,
    resolve: *const fn (*anyopaque, A, backfill.ExternalStreamDestination.Request) anyerror!LakeOptions,
};

pub fn Worker(comptime Session: type) type {
    return struct {
        const Self = @This();
        pub const native_bootstrap_admission: backfill.NativeBootstrapAdmission = .all_native_sources;

        session: *Session,
        metadata_group_id: u64,
        alloc: A,
        authorizer: ?Authorizer,
        hosted: *Hosted,
        retained: ?Retained,
        lake_resolver: ?LakeResolver = null,
        request: Context,

        pub fn permit(self: *Self) backfill.WorkPermit {
            return .{ .ptr = self, .catalog_work = self.session.catalog_worker, .checkpoint_fn = checkpoint, .deadline_fn = deadline };
        }

        pub fn policyGuard(self: *Self) @import("../api/history_policy_provisioning.zig").Guard {
            return .{ .ptr = self, .check_fn = checkPolicyAuthority };
        }

        fn checkPolicyAuthority(raw: *anyopaque, request: Context) !void {
            const self: *Self = @ptrCast(@alignCast(raw));
            try self.ensureLinearizableReadWithContext(request);
        }

        fn checkpoint(raw: *anyopaque, _: backfill.WorkKind) !void {
            const self: *Self = @ptrCast(@alignCast(raw));
            try self.ensureLinearizableReadWithContext(self.request);
        }

        fn deadline(raw: *anyopaque) !u64 {
            const self: *Self = @ptrCast(@alignCast(raw));
            try self.request.ensureActive();
            return self.request.deadline_ns orelse error.DeadlineExceeded;
        }

        pub fn projectedStore(self: *Self) ?*storage.ApplyStore {
            return self.session.projectedStore();
        }

        pub fn ensureLinearizableReadWithContext(self: *Self, context: Context) !void {
            try self.session.ensureLinearizableReadWithContext(context);
        }

        pub fn ensureTableTopologyProtocolReadyWithContext(self: *Self, context: Context, required: u16) !u16 {
            // A running source can first need this decoder long after its
            // bootstrap. Enroll under the current catalog worker's fence.
            return self.session.ensureTableTopologyProtocolReadyWithContext(context, required) catch |err| {
                // A resumed source may predate the streaming clock. Only
                // upgrade when its current membership lacks this proof.
                if (err != error.TableTopologyProtocolUpgradeRequired or required != control.stream_progress_protocol_version) return err;
                try self.session.activateNativeSourceDecoder(context, required);
                return required;
            };
        }

        pub fn commitSourceControlWithContext(self: *Self, bytes: []const u8, context: Context) !void {
            try self.session.commitSourceControlWithContext(bytes, context);
        }

        pub fn commitNativeBootstrapTransition(self: *Self, command: storage.TransitionCommand, context: Context) !void {
            try self.ensureLinearizableReadWithContext(context);
            try self.session.commitNativeSourceWorkerTransition(command, context);
        }

        fn boundedRequest(self: *Self, limit: ?u64) Context {
            var request = self.request;
            if (limit) |deadline_ns| request.deadline_ns = @min(request.deadline_ns orelse deadline_ns, deadline_ns);
            return request;
        }

        pub fn captureReplicationSnapshot(self: *Self) !api.AdminSnapshot {
            try self.ensureLinearizableReadWithContext(self.request);
            return self.session.adminSnapshot();
        }

        pub fn freeReplicationSnapshot(self: *Self, snapshot: *api.AdminSnapshot) void {
            self.session.freeAdminSnapshot(snapshot);
        }

        pub fn listProjectedTables(self: *Self, a: A) ![]Table {
            return self.projectedStore().?.listTables(a, self.metadata_group_id);
        }

        pub fn freeProjectedTables(self: *Self, a: A, tables: []Table) void {
            self.projectedStore().?.freeTables(a, tables);
        }

        pub fn listProjectedReplicationSourceStatuses(self: *Self, a: A) ![]Status {
            return self.projectedStore().?.listReplicationSourceStatuses(a, self.metadata_group_id);
        }

        pub fn freeProjectedReplicationSourceStatuses(self: *Self, a: A, statuses: []Status) void {
            self.projectedStore().?.freeReplicationSourceStatuses(a, statuses);
        }

        pub fn lakeOwner(self: *Self) LakeOwner {
            return .{ .ptr = self, .resolve = resolveLake, .check = checkLake };
        }

        fn resolveLake(raw: *anyopaque, a: A, request: backfill.ExternalStreamDestination.Request) !LakeOptions {
            const self: *Self = @ptrCast(@alignCast(raw));
            const resolver = self.lake_resolver orelse return error.UnsupportedReplicationRoute;
            return resolver.resolve(resolver.ptr, a, request);
        }

        fn checkLake(raw: *anyopaque, request: backfill.ExternalStreamDestination.Request) !void {
            const self: *Self = @ptrCast(@alignCast(raw));
            const context = self.boundedRequest(request.deadline_ns);
            try self.ensureLinearizableReadWithContext(context);
            try backfill.requireLakeDestinationAuthority(self.alloc, self.projectedStore().?, self.metadata_group_id, request);
            try context.ensureActive();
        }

        fn lakeEnabled(self: *const Self, table: Table) bool {
            return self.lake_resolver != null and table.storage.engine == .object;
        }

        pub fn supportsSnapshotSource(self: *Self, table: Table, ordinal: u32, status: ?Status) !bool {
            if (self.lakeEnabled(table)) return true;
            if (self.retained == null) return false;
            if (status) |record| {
                if (control.isNativeBootstrapPhase(record.phase)) return true;
                return false;
            }
            return backfill.supportsProtectedNativeBootstrap(self.alloc, table, ordinal, self.authorizer, native_bootstrap_admission);
        }

        pub fn admitFreshNativeReplicationBootstrap(self: *Self, limit: ?u64) !void {
            const request = self.boundedRequest(limit);
            try self.session.activateNativeSourceDecoder(request, control.native_bootstrap_decoder_floor);
        }

        pub fn legacyReplicationSourceIntakeAllowed(self: *Self, table: u64, ordinal: u32, definition: control.Digest) !bool {
            try self.ensureLinearizableReadWithContext(self.request);
            return self.projectedStore().?.legacyReplicationSourceIntakeAllowed(self.alloc, self.metadata_group_id, table, ordinal, definition);
        }

        fn requireLakeStatusTarget(self: *Self, record: Status) !void {
            if (self.lake_resolver == null or control.isNativeBootstrapPhase(record.phase))
                return error.UnsupportedDurableReplicationStatusSink;
            try self.ensureLinearizableReadWithContext(self.request);
            const table = (try self.projectedStore().?.getTable(self.alloc, self.metadata_group_id, record.table_id)) orelse return error.ReplicationSourceConfigChanged;
            defer manager.freeTable(self.alloc, table);
            if (!self.lakeEnabled(table)) return error.UnsupportedDurableReplicationStatusSink;
            const definition = try control.definitionDigest(self.alloc, table.replication_sources_json, record.source_ordinal);
            if (!try self.projectedStore().?.legacyReplicationSourceIntakeAllowed(self.alloc, self.metadata_group_id, table.table_id, record.source_ordinal, definition))
                return error.SourcePendingWork;
        }

        fn requireAssignment(self: *Self, owner: Token) !void {
            try self.request.ensureActive();
            if (!std.meta.eql(owner, self.request.metadata_work orelse return error.NotLeader) or
                !std.meta.eql(owner, self.session.catalog_worker orelse return error.NotLeader)) return error.NotLeader;
        }

        pub fn upsertReplicationSourceStatusOwned(self: *Self, owner: Token, record: Status) !void {
            try self.requireAssignment(owner);
            try self.upsertReplicationSourceStatus(record);
        }

        pub fn upsertReplicationSourceStatus(self: *Self, record: Status) !void {
            const command: storage.TransitionCommand = .{ .upsert_replication_source_status = record };
            if (record.accepted_stream_checkpoint != null)
                try self.session.ensureCatalogDecoderActivation(self.request, @import("topology_protocol.zig").iceberg_acceptance_status_version);
            try self.requireLakeStatusTarget(record);
            try self.session.commitNativeSourceWorkerTransition(command, self.request);
        }

        pub fn claimReplicationSourceCutoverDurableOwned(self: *Self, owner: Token, expected_config: []const u8, expected_authority: u64, record: Status) !void {
            try self.requireAssignment(owner);
            try self.claimReplicationSourceCutoverDurable(expected_config, expected_authority, record);
        }

        pub fn claimReplicationSourceCutoverDurable(self: *Self, expected_config: []const u8, expected_authority: u64, record: Status) !void {
            if (record.cutover_intent_id == 0 or record.cutover_authority_id == 0 or std.mem.allEqual(u8, &record.cutover_provider_identity, 0))
                return error.InvalidReplicationCutoverIntent;
            try self.requireLakeStatusTarget(record);
            try self.session.commitNativeSourceWorkerTransition(.{ .claim_replication_source_cutover = .{
                .expected_replication_sources_json = expected_config,
                .expected_authority_id = expected_authority,
                .record = record,
            } }, self.request);
            const applied = (try self.projectedStore().?.getReplicationSourceStatus(self.alloc, self.metadata_group_id, record.table_id, record.source_ordinal)) orelse return error.ReplicationCutoverAuthorityLost;
            defer manager.freeReplicationSourceStatus(self.alloc, applied);
            if (!@import("service.zig").replicationCutoverIntentApplied(applied, record))
                return error.ReplicationCutoverAuthorityLost;
        }

        pub fn replicationSourceAuthorityCurrent(self: *Self, source_config: []const u8, expected: Status) !void {
            try self.ensureLinearizableReadWithContext(self.request);
            try native.requireProviderAuthority(self.alloc, self.projectedStore().?, self.metadata_group_id, source_config, expected);
        }

        pub fn completeReplicationSourceCutoverRetirementDurableOwned(self: *Self, owner: Token, expected: Status) !void {
            try self.requireAssignment(owner);
            try self.completeReplicationSourceCutoverRetirementDurable(expected);
        }

        pub fn completeReplicationSourceCutoverRetirementDurable(self: *Self, expected: Status) !void {
            try self.commitNativeBootstrapTransition(.{ .complete_replication_source_retirement = expected }, self.request);
            const store = self.projectedStore().?;
            const current = (try store.getReplicationSourceStatus(self.alloc, self.metadata_group_id, expected.table_id, expected.source_ordinal)) orelse return error.ReplicationCutoverAuthorityLost;
            defer manager.freeReplicationSourceStatus(self.alloc, current);
            if (!control.cutoverAuthorityMatches(current, expected) or current.retired_cutover_authority_id != 0 or
                current.retired_slot_name.len != 0 or current.retired_publication_name.len != 0) return error.ReplicationCutoverAuthorityLost;
        }

        pub fn captureNativeReplicationSnapshotPage(self: *Self, table: Table, record: Status, rows: []const u8, work: Context) !void {
            try native.captureSnapshotPage(self, self.alloc, table, record, rows, self.boundedRequest(work.deadline_ns));
        }

        pub fn publishNativeReplicationBootstrapDurable(self: *Self, table: Table, record: Status, completed: ?control.Digest, rows: []const u8, work: Context) !void {
            const published = try native.publishBootstrap(self, self.alloc, table, record, completed, rows, self.boundedRequest(work.deadline_ns));
            defer manager.freeReplicationSourceStatus(self.alloc, published);
            if (published.snapshot_cleanup_job.len != 0) return error.SourcePendingWork;
        }

        const StatusGuard = struct {
            table: Table,
            record: Status,

            pub fn check(self: @This(), a: A, store: anytype, group_id: u64) !void {
                try native.requireBootstrapStatus(a, store, group_id, self.table, self.record);
            }
        };

        pub fn advanceNativeReplicationSnapshotActor(self: *Self, a: A, table: Table, record: Status, request: Context) !void {
            const guard: StatusGuard = .{ .table = table, .record = record };
            try self.ensureLinearizableReadWithContext(request);
            try guard.check(a, self.projectedStore().?, self.metadata_group_id);
            const write = (try native.prepareActorWrite(self, a, table, record, null, self.hosted, request)) orelse return;
            try control.mutateOnServiceGuarded(self, a, write, request, guard);
        }

        pub fn replayNativeReplicationSnapshotCapture(self: *Self, a: A, table: Table, record: Status, work: Context) !bool {
            if (record.snapshot_cleanup_job.len != 0) return false;
            if (record.pending_snapshot_page) |page| if (page.recovery_job.len != 0) return false;
            const request = self.boundedRequest(work.deadline_ns);
            try self.ensureLinearizableReadWithContext(request);
            try native.requireBootstrapStatus(a, self.projectedStore().?, self.metadata_group_id, table, record);
            return native.replayCapturedSnapshotPage(self, a, table, record, request, false);
        }

        pub fn supportsStreamingSource(self: *Self, table: Table, status: ?Status) bool {
            const record = status orelse return false;
            if (self.lakeEnabled(table))
                return record.cutover_authority_id != 0 and backfill.phaseAllowsStreaming(record.phase);
            if (self.retained == null) return false;
            // The read projection overlays the actor's frontier on the
            // prepared record after the first stream commit or failure.
            if (std.mem.allEqual(u8, &record.native_bootstrap_catalog_digest, 0)) return false;
            return std.mem.eql(u8, record.phase, control.native_bootstrap_prepared_phase) or
                std.mem.eql(u8, record.phase, "streaming") or
                std.mem.eql(u8, record.phase, "streaming_failed");
        }

        pub fn ensureNativeSourceWork(self: *Self, request: Context) !void {
            try self.ensureLinearizableReadWithContext(request);
        }

        pub fn sealNativeRootProducerCohort(self: *Self, name: []const u8, owner: @import("antfly_local_sources").storage_transaction_completion.RoutedOwner, request: Context) !void {
            try owner.validate();
            try self.ensureLinearizableReadWithContext(request);
            const catalog = (try self.session.metadataIncarnation()) orelse return error.MetadataIncarnationUnavailable;
            if (owner.metadata_group_id != self.metadata_group_id or !std.meta.eql(owner.metadata_incarnation, catalog))
                return error.SourceBindingConflict;
            const store = self.projectedStore().?;
            if (try store.nativeRootProducerCohortSealed(self.metadata_group_id, name, owner.table_binding)) return;
            try self.session.commitNativeSourceWorkerTransition(.{ .seal_native_root_producer_cohort = .{
                .table_id = std.mem.readInt(u64, owner.namespace[0..8], .big),
                .table_binding = owner.table_binding,
            } }, request);
            if (!try store.nativeRootProducerCohortSealed(self.metadata_group_id, name, owner.table_binding))
                return error.SourcePendingWork;
        }

        pub fn recoverNativeReplicationSource(self: *Self, a: A, runner: *backfill.StreamingReplicationRunner, table: Table, ordinal: u32, limit: ?u64) !void {
            const request = self.boundedRequest(limit);
            try self.ensureNativeSourceWork(request);
            const store = self.projectedStore().?;
            const definition = try control.definitionDigest(a, table.replication_sources_json, ordinal);
            const scope = (try store.nativeSourceRecoveryScope(a, self.metadata_group_id, table.table_id, ordinal, definition)) orelse return;
            const raw = try store.getSourceControl(a, self.metadata_group_id, scope.table_id, scope.source_id);
            defer a.free(raw);
            var actor = try control.parse(a, raw);
            defer actor.deinit();
            if (!std.meta.eql(actor.value.scope, @as(?control.Scope, scope)) or !actor.value.scope_fencing)
                return error.SourceBindingConflict;
            const stream = @import("native_source_stream.zig");
            const work = try stream.scopedWorkContext(request);
            var hosted = self.hosted.*;
            hosted.provision_policy = false;
            hosted.policy_guard = null;
            stream.advanceScopedReplicationSource(self, a, runner, table, ordinal, actor.value, hosted.catalog, &hosted, self.retained, work) catch |err| {
                stream.recordScopedStreamError(self, a, table, actor.value, err, request) catch |report_err|
                    std.log.debug("QuePaxa scoped CDC health update deferred table={s} err={s}", .{ table.name, @errorName(report_err) });
                return err;
            };
        }

        pub fn deliverNativeScopedSnapshotPage(self: *Self, a: A, table: Table, record: Status, rows: []const u8, state: control.State, request: Context) !bool {
            var admission = self.hosted.sourceAdmission();
            admission.retained_payload_store = self.retained;
            return native.deliverScopedSnapshotPage(self, a, table, record, rows, state, admission, self.authorizer, request);
        }
    };
}
