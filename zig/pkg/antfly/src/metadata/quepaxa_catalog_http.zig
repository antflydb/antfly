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

//! Metadata routing and table lifecycle backed by the hosted QuePaxa catalog.
const std = @import("std");
const api = @import("api.zig");
const AdminSnapshotSource = @import("admin_snapshot_source.zig");
const http = @import("http_server.zig");
const operation = @import("antfly_local_sources").api_operation;
const RoutingBudget = @import("../api/table_catalog.zig").RoutingBudget;
const topology = @import("table_topology_mutations.zig");
const topology_protocol = @import("topology_protocol.zig");
const topology_projection = @import("table_topology_projection.zig");
const Catalog = @import("quepaxa_catalog.zig");
const tables = @import("../api/tables.zig");
const manager = @import("table_manager.zig");
const storage = @import("storage/mod.zig");
const service = @import("service.zig");
const node_operations = @import("node_operations.zig");
const report_baseline = @import("store_report_baseline.zig");
const report_update = @import("store_report_update.zig");
const runtime_status_protocol = @import("runtime_status_protocol.zig");
const transition_commit = @import("transition_commit.zig");
const AppliedCommand = @import("../common/replicated_write.zig").AppliedCommand;

/// Retry the same immutable command after a lost prefix race. Each attempt
/// recaptures the projection and reruns the operation's own validation.
fn retryUnapplied(session: anytype, request: operation.RequestContext, comptime submit: anytype, args: anytype) ![]u8 {
    const previously_submitted = if (request.sql_completion_submission) |observed| observed.* else false;
    const max_attempts = 4;
    for (0..max_attempts) |attempt| {
        try request.ensureActive();
        return @call(.auto, submit, .{session} ++ args) catch |err| {
            if (err != error.MetadataMutationNotApplied) return err;
            if (request.sql_completion_submission) |observed| observed.* = previously_submitted;
            if (attempt + 1 == max_attempts) return err;
            session.cut = null;
            continue;
        };
    }
    unreachable;
}

pub const TestDriver = if (@import("builtin").is_test) struct {
    pub const retry = retryUnapplied;
} else struct {};

fn AdapterFor(comptime Group: type) type {
    return struct {
        const Adapter = @This();

        fn runRequest(comptime T: type, self: *Group, request: operation.RequestContext, comptime call: anytype, args: anytype) !T {
            try request.ensureActive();
            const io = self.peer.io;
            const remaining = try request.remainingTimeoutMs();
            if (remaining == null and request.cancellation.ptr == null) {
                return @call(.auto, call, args);
            }
            const Task = struct {
                fn run(task_io: std.Io, arguments: @TypeOf(args), done: *std.Io.Event) anyerror!T {
                    defer done.set(task_io);
                    return @call(.auto, call, arguments);
                }
            };
            const end = if (remaining) |ms| std.Io.Clock.Timestamp.fromNow(io, .{ .clock = .awake, .raw = .fromMilliseconds(ms) }) else null;
            var done: std.Io.Event = .unset;
            var task = io.concurrent(Task.run, .{ io, args, &done }) catch return error.MetadataSnapshotUnavailable;
            defer _ = task.cancel(io) catch {};
            while (!done.isSet()) {
                try request.ensureActive();
                const limit = if (request.cancellation.ptr != null) blk: {
                    const next_poll = std.Io.Clock.Timestamp.fromNow(io, .{ .clock = .awake, .raw = .fromMilliseconds(10) });
                    break :blk if (end) |deadline| (if (deadline.compare(.lt, next_poll)) deadline else next_poll) else next_poll;
                } else end.?;
                done.waitTimeout(io, .{ .deadline = limit }) catch |err| switch (err) {
                    error.Timeout => continue,
                    else => return err,
                };
            }
            try request.ensureActive();
            return task.await(io);
        }

        fn read(self: *Group, request: operation.RequestContext) !void {
            return runRequest(void, self, request, quorum, .{self});
        }

        fn quorum(self: *Group) !void {
            _ = self.readBarrier() catch |err| switch (err) {
                error.QuorumUnavailable, error.ReadSlotUnavailable, error.PayloadUnavailable, error.ProposalBudgetExhausted, error.ReadApplyBudgetExhausted, error.ConfigurationSealed, error.CatalogGenerationChanged, error.CatalogPublicationProofPending => return error.MetadataSnapshotUnavailable,
                else => return err,
            };
        }

        fn snapshot(self: *Group, name: ?[]const u8, request: operation.RequestContext, comptime with_definition: bool) !api.CatalogRoutingSnapshot {
            try read(self, request);
            return projectedRouting(self, name, request, with_definition);
        }

        fn projectedRouting(self: *Group, name: ?[]const u8, request: operation.RequestContext, comptime with_definition: bool) !api.CatalogRoutingSnapshot {
            try request.ensureActive();
            const deadline = (try request.platformDeadline()).deadline_ns;
            const cfg = self.peer.log.config;
            const point = (if (name) |table|
                if (with_definition)
                    self.store.captureCatalogTableDefinition(self.peer.alloc, cfg.group, table, deadline)
                else
                    self.store.captureCatalogTableProjection(self.peer.alloc, cfg.group, table, deadline)
            else
                self.store.captureCatalogProjection(self.peer.alloc, cfg.group, deadline)) catch |err| switch (err) {
                error.InvalidDerivedCatalogIndex => return error.MetadataSnapshotUnavailable,
                else => return err,
            };
            var result: api.CatalogRoutingSnapshot = .{
                .metadata_group_id = cfg.group,
                .metadata_incarnation = point.metadata_incarnation,
                .catalog_revision = point.catalog_revision,
                .tables = point.tables,
                .ranges = point.ranges,
            };
            errdefer freeSnapshot(self, &result);
            if (!std.meta.eql(result.metadata_incarnation, cfg.incarnation)) return error.MetadataSnapshotUnavailable;
            result.change_token = .fromSnapshot(result);
            try request.ensureActive();
            return result;
        }

        fn observedRoutingSnapshot(raw: *anyopaque, deadline: ?u64) !api.CatalogRoutingSnapshot {
            return projectedRouting(@ptrCast(@alignCast(raw)), null, .{ .deadline_ns = deadline }, false);
        }

        fn routingSnapshot(raw: *anyopaque, request: operation.RequestContext) !api.CatalogRoutingSnapshot {
            return snapshot(@ptrCast(@alignCast(raw)), null, request, false);
        }

        fn tableSnapshot(raw: *anyopaque, name: []const u8, request: operation.RequestContext) !api.CatalogRoutingSnapshot {
            return snapshot(@ptrCast(@alignCast(raw)), name, request, true);
        }

        fn tableProjection(raw: *anyopaque, name: []const u8, request: operation.RequestContext) !api.CatalogRoutingSnapshot {
            return snapshot(@ptrCast(@alignCast(raw)), name, request, false);
        }

        fn matchesPublication(raw: *anyopaque, contract: anytype) !bool {
            const self: *Group = @ptrCast(@alignCast(raw));
            // Publication compares authored definitions and exact ranges. The
            // compact table routing projection carries only identity and bounds.
            var view = try snapshot(self, null, .{}, false);
            defer freeSnapshot(self, &view);
            return contract.matchesProjection(view.metadata_group_id, view.metadata_incarnation, view.tables, view.ranges);
        }

        fn validatePublication(raw: *anyopaque, contract: api.CatalogPublicationContract) !bool {
            return matchesPublication(raw, contract);
        }

        fn validateTablePublication(raw: *anyopaque, contract: api.CatalogTablePublicationContract) !bool {
            return matchesPublication(raw, contract);
        }

        fn observedTableSnapshot(raw: *anyopaque, name: []const u8, deadline_ns: ?u64) !api.CatalogRoutingSnapshot {
            return tableSnapshot(raw, name, .{ .deadline_ns = deadline_ns });
        }

        const PrivacyCapture = struct {
            group: *Group,
            name: []const u8,
            binding: api.PrivacyPolicyBinding = undefined,

            pub fn open(self: *@This(), _: u64) !void {
                const group = self.group.peer.log.config.group;
                const cursor = try self.group.store.captureCatalogCursor(group);
                const a = self.group.peer.alloc;
                const table = try self.group.store.tableByName(a, group, self.name);
                defer if (table) |record| manager.freeTable(a, record);
                self.binding = .{
                    .metadata_group_id = group,
                    .metadata_incarnation = cursor.metadata_incarnation,
                    .catalog_revision = cursor.revision,
                    .policy_version = if (table) |record|
                        @import("antfly_local_sources").privacy_catalog.policyBinding(a, record.indexes_json) catch |err| switch (err) {
                            error.OutOfMemory => return err,
                            else => return error.InvalidPrivacyCatalog,
                        }
                    else
                        @splat(0),
                };
            }
        };

        fn readPrivacy(self: *Group, capture: *PrivacyCapture) !void {
            _ = try self.captureReadCut(capture);
        }

        fn privacyPolicyBinding(raw: *anyopaque, name: []const u8, request: operation.RequestContext) !api.PrivacyPolicyBinding {
            const self: *Group = @ptrCast(@alignCast(raw));
            var capture: PrivacyCapture = .{ .group = self, .name = name };
            try runRequest(void, self, request, readPrivacy, .{ self, &capture });
            return capture.binding;
        }

        fn freeSnapshot(raw: *anyopaque, result: *api.CatalogRoutingSnapshot) void {
            const self: *Group = @ptrCast(@alignCast(raw));
            self.store.freeTables(self.peer.alloc, result.tables);
            self.store.freeRanges(self.peer.alloc, result.ranges);
            result.* = undefined;
        }

        fn token(raw: *anyopaque, request: operation.RequestContext) !api.CatalogRoutingChangeToken {
            const self: *Group = @ptrCast(@alignCast(raw));
            try read(self, request);
            const cfg = self.peer.log.config;
            const point = try self.store.captureCatalogCursor(cfg.group);
            if (!std.meta.eql(point.metadata_incarnation, cfg.incarnation)) return error.MetadataSnapshotUnavailable;
            return .{ .metadata_group_id = cfg.group, .metadata_incarnation = point.metadata_incarnation, .revision = point.revision };
        }

        fn budget(request: operation.RequestContext) !RoutingBudget {
            return .{ .deadline_ns = (try request.platformDeadline()).deadline_ns, .cancellation = request.cancellation };
        }

        fn ownerReadiness(raw: *anyopaque, input: api.OwnerReadinessRequest, request: operation.RequestContext) !api.OwnerReadiness {
            const self: *Group = @ptrCast(@alignCast(raw));
            try read(self, request);
            return self.store.ownerReadiness(self.peer.alloc, self.peer.log.config.group, input, try budget(request));
        }

        fn decisionAdmission(raw: *anyopaque, input: api.DecisionAdmissionRequest, request: operation.RequestContext) !api.DecisionAdmission {
            const self: *Group = @ptrCast(@alignCast(raw));
            try read(self, request);
            return self.store.decisionAdmission(self.peer.alloc, self.peer.log.config.group, input, try budget(request));
        }

        const CatalogMutation = struct {
            group: *Group,
            request: operation.RequestContext,
            alloc: std.mem.Allocator,
            metadata_group_id: u64,
            cut: ?Catalog.ReadCut = null,

            fn init(group: *Group, request: operation.RequestContext) @This() {
                return .{ .group = group, .request = request, .alloc = group.peer.alloc, .metadata_group_id = group.peer.log.config.group };
            }

            fn lane(self: *@This(), name: []const u8) *std.Io.Mutex {
                const index = std.hash.Wyhash.hash(0, name) % self.group.table_mutation_lanes.len;
                return &self.group.table_mutation_lanes[index];
            }

            pub fn lockTableCatalogMutation(self: *@This(), name: []const u8) void {
                self.lane(name).lockUncancelable(self.group.peer.io);
            }

            pub fn unlockTableCatalogMutation(self: *@This(), name: []const u8) void {
                self.lane(name).unlock(self.group.peer.io);
            }

            pub fn lockCatalogMutation(self: *@This()) void {
                self.group.catalog_mutation_mutex.lockUncancelable(self.group.peer.io);
            }

            pub fn unlockCatalogMutation(self: *@This()) void {
                self.group.catalog_mutation_mutex.unlock(self.group.peer.io);
            }

            pub fn ensureTableTopologyProtocolReadyWithContext(_: *@This(), request: operation.RequestContext, required: u16) !u16 {
                try request.ensureActive();
                if (required > Catalog.table_topology_version) return error.TableTopologyProtocolUpgradeRequired;
                return required;
            }

            pub fn validateTableTopologyProtocolReadinessWithContext(_: *@This(), request: operation.RequestContext, ready: u16) !void {
                try request.ensureActive();
                if (ready > Catalog.table_topology_version) return error.TableTopologyProtocolUpgradeRequired;
            }

            pub fn ensureLinearizableReadWithContext(self: *@This(), request: operation.RequestContext) !void {
                self.cut = runRequest(Catalog.ReadCut, self.group, request, Group.readCut, .{self.group}) catch |err| switch (err) {
                    error.QuorumUnavailable, error.ReadSlotUnavailable, error.PayloadUnavailable, error.ProposalBudgetExhausted, error.ReadApplyBudgetExhausted, error.ConfigurationSealed, error.CatalogGenerationChanged, error.CatalogPublicationProofPending => return error.MetadataSnapshotUnavailable,
                    else => return err,
                };
            }

            pub fn ensureTableDefinitionReadWithContext(self: *@This(), request: operation.RequestContext) !void {
                try request.ensureActive();
                // Refreshing here would detach earlier validation from the
                // prefix that the conditional proposal checks.
                if (self.cut == null) try self.ensureLinearizableReadWithContext(request);
            }

            pub fn ensureCatalogDecoderActivation(self: *@This(), request: operation.RequestContext, required: u16) !void {
                try self.ensureTableDefinitionReadWithContext(request);
                _ = try self.ensureDecoderActivation(required);
            }

            fn ensureSubmissionDecoder(self: *@This(), request: operation.RequestContext, required: u16) !void {
                self.ensureCatalogDecoderActivation(request, required) catch |err| switch (err) {
                    // Only protocol activation may have been proposed yet.
                    error.MetadataMutationOutcomeUnknown => return error.MetadataMutationNotApplied,
                    else => return err,
                };
            }

            pub fn ensureSqlSequenceDecoderReadyWithContext(self: *@This(), request: operation.RequestContext) !void {
                const version = if (request.sql_command_fence == null) topology_protocol.sql_sequence_catalog_version else topology_protocol.sql_command_fence_version;
                return self.ensureCatalogDecoderActivation(request, version);
            }

            pub fn projectedStore(self: *@This()) ?*storage.ApplyStore {
                return self.group.store;
            }

            pub fn metadataIncarnation(self: *@This()) !?api.MetadataClusterIncarnation {
                return self.group.peer.log.config.incarnation;
            }

            pub fn tableDefinitionApplyPosition(self: *@This(), receipt: Catalog.CommittedReceipt) service.MetadataProposalReceipt {
                // The store's replay position uses the QuePaxa configuration
                // in the same field that carries the Raft term.
                return .{ .term = self.group.peer.log.config.epoch, .index = receipt.index };
            }

            pub fn tableRecord(self: *@This(), a: std.mem.Allocator, name: []const u8) !?manager.TableRecord {
                try self.ensureTableDefinitionReadWithContext(self.request);
                return self.group.store.tableByName(a, self.metadata_group_id, name);
            }

            pub fn adminSnapshot(self: *@This()) !api.AdminSnapshot {
                return adminSnapshotAtCut(self.group, self.request, &self.cut);
            }

            pub fn freeAdminSnapshot(self: *@This(), owned: *api.AdminSnapshot) void {
                Adapter.freeAdminSnapshot(self.group, owned);
            }

            pub fn replaceTableDefinitionStamped(self: *@This(), expected: manager.TableRecord, replacement: manager.TableRecord) !api.CatalogMutationStamp {
                return service.replaceTableDefinitionGuardedWithContextReceipt(self, expected, replacement, null, self.request);
            }

            pub fn replaceTableDefinition(self: *@This(), expected: manager.TableRecord, replacement: manager.TableRecord) !void {
                _ = try self.replaceTableDefinitionStamped(expected, replacement);
            }

            pub fn resolveTableCreateIdentity(self: *@This(), initial: u64) !u64 {
                return self.group.store.resolveTableCreateIdentity(self.group.peer.log.config.group, initial);
            }

            pub fn captureTableCreateGeneration(self: *@This(), a: std.mem.Allocator, table_id: u64) !u64 {
                return topology_projection.captureCreateGeneration(self.group.store, a, self.group.peer.log.config.group, table_id);
            }

            pub fn captureTableDropAdmission(self: *@This(), a: std.mem.Allocator, name: []const u8) !topology_projection.DropAdmission {
                return topology_projection.captureDrop(self.group.store, a, self.group.peer.log.config.group, name);
            }

            pub fn verifyTableCreateProjection(self: *@This(), a: std.mem.Allocator, table: manager.TableRecord, ranges: []const manager.RangeRecord) !void {
                return topology_projection.verifyCreate(self.group.store, a, self.group.peer.log.config.group, table, ranges);
            }

            pub fn verifyTableDropProjection(self: *@This(), a: std.mem.Allocator, table_id: u64) !void {
                return topology_projection.verifyDrop(self.group.store, a, self.group.peer.log.config.group, table_id);
            }

            fn ensureDecoderActivation(self: *@This(), required_version: u16) !u16 {
                try self.request.ensureActive();
                _ = try self.ensureTableTopologyProtocolReadyWithContext(self.request, required_version);
                const cut = self.cut orelse return error.MetadataSnapshotUnavailable;
                const current = try self.group.store.topologyActivation(cut.group);
                const required = self.group.topologyActivation(if (current) |activation| @max(activation.version, required_version) else required_version);
                if (required.version > Catalog.table_topology_version) return error.TableTopologyProtocolUpgradeRequired;
                if (current) |activation| if (activation.satisfies(required)) return activation.version;
                const a = self.group.peer.alloc;
                const bytes = try std.json.Stringify.valueAlloc(a, required, .{});
                defer a.free(bytes);
                _ = try transition_commit.apply(self, self.request, .{ .activate_topology_protocol = bytes });
                const activated = (self.group.store.topologyActivation(cut.group) catch |err|
                    return transition_commit.outcomeUnknown(err)) orelse return error.MetadataMutationOutcomeUnknown;
                if (!activated.satisfies(required)) return error.MetadataMutationOutcomeUnknown;
                return activated.version;
            }

            pub fn proposeTransitionCommandWithReceipt(self: *@This(), command: storage.TransitionCommand) !Catalog.CommittedReceipt {
                try self.request.ensureActive();
                const cut = self.cut orelse return error.MetadataSnapshotUnavailable;
                try storage.raft_apply_store.validateTransitionCommandSchemaReaderRequirements(command);
                const required = try service.transitionRequiredCoordinatedDecoderVersion(self.group.peer.alloc, command);
                const activation = try self.group.store.topologyActivation(cut.group);
                if (required > Catalog.table_topology_version or
                    (activation != null and activation.?.version > Catalog.table_topology_version)) return error.TableTopologyProtocolUpgradeRequired;
                const entropy: std.Random.IoSource = .{ .io = self.group.peer.io };
                const id = entropy.interface().int(u128) | 1;
                return runRequest(Catalog.CommittedReceipt, self.group, self.request, Group.proposeAfter, .{ self.group, cut, id, command }) catch |err| switch (err) {
                    error.PrefixChanged => return error.MetadataMutationNotApplied,
                    error.FrameTooLarge, error.MetadataTopologyCommandTooLarge => return error.MetadataTopologyCommandTooLarge,
                    else => return error.MetadataMutationOutcomeUnknown,
                };
            }

            pub fn waitForTransitionAppliedWithContext(self: *@This(), receipt: Catalog.CommittedReceipt, request: operation.RequestContext) !void {
                _ = try runRequest(AppliedCommand, self.group, request, Group.waitForApplied, .{ self.group, receipt });
                self.cut = .{
                    .group = receipt.group,
                    .incarnation = receipt.incarnation,
                    .index = receipt.index,
                    .prefix = receipt.prefix,
                };
            }
        };

        const StoreReportMutation = struct {
            mutation: CatalogMutation,
            alloc: std.mem.Allocator,
            metadata_group_id: u64,

            fn init(group: *Group, a: std.mem.Allocator, request: operation.RequestContext) @This() {
                return .{
                    .mutation = CatalogMutation.init(group, request),
                    .alloc = a,
                    .metadata_group_id = group.peer.log.config.group,
                };
            }

            pub fn projectedStore(self: *@This()) ?*storage.ApplyStore {
                return self.mutation.group.store;
            }

            pub fn storeReportGroup(self: *@This()) u64 {
                return self.metadata_group_id;
            }

            pub fn storeReportIo(self: *@This()) std.Io {
                return self.mutation.group.peer.io;
            }

            pub fn storeReportLane(self: *@This(), store_id: u64) *std.Io.Mutex {
                const lanes = &self.mutation.group.store_report_lanes;
                return &lanes[store_id % lanes.len];
            }

            pub fn reportFragmentMutex(self: *@This()) *std.atomic.Mutex {
                return &self.mutation.group.report_fragment_mutex;
            }

            // Every proposal compares the complete catalog prefix used to
            // prepare it, including changes committed by another proposer.
            pub fn lockReportProjection(_: *@This()) void {}
            pub fn unlockReportProjection(_: *@This()) void {}
            pub fn lockCatalogMutation(_: *@This()) void {}
            pub fn unlockCatalogMutation(_: *@This()) void {}

            pub fn ensureLinearizableReadWithContext(self: *@This(), request: operation.RequestContext) !void {
                try self.mutation.ensureLinearizableReadWithContext(request);
            }

            pub fn ensureTableTopologyProtocolReadyWithContext(self: *@This(), request: operation.RequestContext, required: u16) !u16 {
                return self.mutation.ensureTableTopologyProtocolReadyWithContext(request, required);
            }

            pub fn validateTableTopologyProtocolReadinessWithContext(self: *@This(), request: operation.RequestContext, ready: u16) !void {
                return self.mutation.validateTableTopologyProtocolReadinessWithContext(request, ready);
            }

            pub fn runtimeStatusProtocolReady(_: *@This(), version: u16) bool {
                return runtime_status_protocol.isSupported(version);
            }

            pub fn proposeTransitionCommandWithReceipt(self: *@This(), command: storage.TransitionCommand) !Catalog.CommittedReceipt {
                return self.mutation.proposeTransitionCommandWithReceipt(command);
            }

            pub fn waitForTransitionAppliedWithContext(self: *@This(), receipt: Catalog.CommittedReceipt, request: operation.RequestContext) !void {
                try self.mutation.waitForTransitionAppliedWithContext(receipt, request);
            }

            pub fn proposeTransitionCommand(self: *@This(), command: storage.TransitionCommand) !void {
                _ = try transition_commit.apply(self, self.mutation.request, command);
            }

            pub fn upsertStore(self: *@This(), record: manager.StoreRecord) !void {
                var source: RegistrationSource = .{
                    .store = self.projectedStore().?,
                    .alloc = self.alloc,
                    .metadata_group_id = self.metadata_group_id,
                };
                try service.validateObservedStoreAdmission(&source, record);
                try self.proposeTransitionCommand(.{ .upsert_store = record });
            }

            pub fn ensureStoreTelemetryAuthority(_: *@This()) !void {
                return error.UnsupportedOperation;
            }

            pub fn observeSparseReportActivity(_: *@This(), _: std.mem.Allocator, _: report_update.Update) !void {}
        };

        fn reportStoreStatus(raw: *anyopaque, a: std.mem.Allocator, report: manager.StoreStatusReport) !void {
            defer node_operations.freeStoreStatusReport(a, report);
            var session = StoreReportMutation.init(@ptrCast(@alignCast(raw)), a, .{});
            const lane = session.storeReportLane(report.store_id);
            lane.lockUncancelable(session.storeReportIo());
            defer lane.unlock(session.storeReportIo());
            try session.ensureLinearizableReadWithContext(.{});
            if (report.runtime_reference) return service.reportReferencedStoreStatus(&session, report);
            const store = session.projectedStore().?;
            const stores = try store.listStores(a, session.metadata_group_id);
            defer store.freeStores(a, stores);
            _ = try service.reportStoreStatusesWithProjected(&session, stores, &.{report});
        }

        fn reportStoreBaseline(raw: *anyopaque, a: std.mem.Allocator, request: operation.RequestContext, bytes: []const u8) !report_baseline.Progress {
            var session = StoreReportMutation.init(@ptrCast(@alignCast(raw)), a, request);
            return service.applyStoreReportBaseline(&session, a, request, bytes);
        }

        fn reportStoreUpdate(raw: *anyopaque, a: std.mem.Allocator, request: operation.RequestContext, bytes: []const u8) !report_update.Cursor {
            var session = StoreReportMutation.init(@ptrCast(@alignCast(raw)), a, request);
            return service.applyStoreReportUpdate(&session, a, request, bytes);
        }

        fn catalogIdentity(raw: *anyopaque) !api.CatalogIdentity {
            const self: *Group = @ptrCast(@alignCast(raw));
            const cfg = self.peer.log.config;
            return .{ .metadata_group_id = cfg.group, .metadata_incarnation = cfg.incarnation orelse return error.MetadataSnapshotUnavailable };
        }

        fn supportsTableCatalogMutation(mutation: @import("antfly_local_sources").system_catalog_domain.Mutation) bool {
            return mutation.kind == .table and (mutation.action == .create or mutation.action == .drop);
        }

        fn supportsPreparedCatalogMutation(mutation: @import("antfly_local_sources").system_catalog_domain.Mutation, view: ?@import("../system_catalog/views.zig").Mutation) bool {
            if (mutation.kind != .view) return supportsTableCatalogMutation(mutation);
            const change = (view orelse return false).operation;
            return switch (change) {
                .publish => |publish| publish.definition.requiredFormat() < 3 or
                    Catalog.table_topology_version >= topology_protocol.sql_document_view_indexes_version,
                .rename => true,
                // Cascading drops can retire a dependent materialized view's
                // physical backing, which needs shard retirement.
                .drop => |drop| !drop.materialized and !drop.cascade,
            };
        }

        fn submitTableRetirement(session: *CatalogMutation, a: std.mem.Allocator, request: operation.RequestContext, command: []const u8) ![]u8 {
            const operations = @import("../system_catalog/operations.zig");
            if (!request.setting_admin or !request.schema_validation_authority) return error.Forbidden;
            const required = try service.transitionRequiredCoordinatedDecoderVersion(a, .{ .apply_table_retirement = command });
            // A document source also needs the scope-retirement decoder
            // when the manifest has no explicit mode marker.
            try session.ensureSubmissionDecoder(request, @max(required, topology_protocol.sql_scope_retirement_version));
            return operations.submitTableRetirement(session, a, request, command);
        }

        fn submitSchemaValidation(session: *CatalogMutation, a: std.mem.Allocator, request: operation.RequestContext, command: []const u8) ![]u8 {
            const ledger = @import("schema_validation/ledger.zig");
            if (!request.schema_validation_authority or (ledger.requiresAdmissionAuthority(command) and !request.setting_admin)) return error.Forbidden;
            if (command.len == 0 or command.len > ledger.max_command_bytes) return error.InvalidGenerationPublication;
            const required = try service.transitionRequiredCoordinatedDecoderVersion(a, .{ .apply_schema_validation = command });
            try session.ensureSubmissionDecoder(request, required);
            return @import("../system_catalog/operations.zig").submitSchemaValidation(session, a, request, command);
        }

        fn callSqlLockAuthority(session: *CatalogMutation, a: std.mem.Allocator, request: operation.RequestContext, input: @import("../system_catalog/server_call.zig").Call) ![]u8 {
            if (!request.setting_admin) return error.Forbidden;
            const required = switch (input) {
                .sql_lock_read => |query| blk: {
                    try query.validate();
                    if (query.standalone) return error.InvalidCatalogMutation;
                    break :blk query.requiredDecoderVersion();
                },
                .sql_lock_mutate => |command| blk: {
                    try command.validate();
                    if (command.standalone) return error.InvalidCatalogMutation;
                    break :blk command.requiredDecoderVersion();
                },
                .sql_lock_outcome => unreachable,
                else => unreachable,
            };
            try session.ensureSubmissionDecoder(request, required);
            return @import("../system_catalog/operations.zig").callSqlLockAuthority(session, a, request, input);
        }

        fn mutateFkInitialCreate(session: *CatalogMutation, a: std.mem.Allocator, request: operation.RequestContext, command: @import("fk_generation_publication.zig").InitialCommand) ![]u8 {
            if (!request.fk_generation_publication_authority) return error.Forbidden;
            try command.validateShape();
            if (command.plan) |plan| {
                if (plan.retirement_scope != .hosted_store or plan.child.sql_persistence != null or
                    plan.partition_parent or plan.partition_birth != null or plan.creation_copy != null or
                    plan.counter_effects != null or plan.support_pending or plan.historical_reference_coverage)
                    return error.UnsupportedOperation;
            }
            const bytes = try std.json.Stringify.valueAlloc(a, command, .{});
            defer a.free(bytes);
            if (bytes.len > @import("fk_generation_publication.zig").max_bytes) return error.CatalogCommandTooLarge;
            const required = try service.transitionRequiredCoordinatedDecoderVersion(a, .{ .apply_fk_initial_create = bytes });
            const operations = @import("../system_catalog/operations.zig");
            const previously_submitted = if (request.sql_completion_submission) |observed| observed.* else false;
            // Store reports and other catalog commands can advance the prefix
            // between preflight and submission. Revalidate the original plan
            // against a fresh cut only after a proven non-application.
            const max_attempts = 4;
            for (0..max_attempts) |attempt| {
                session.cut = null;
                session.ensureCatalogDecoderActivation(request, required) catch |err| {
                    if (err != error.MetadataMutationNotApplied or attempt + 1 == max_attempts) return err;
                    continue;
                };
                return operations.mutateFkInitialCreate(session, a, request, command) catch |err| {
                    if (err != error.MetadataMutationNotApplied or attempt + 1 == max_attempts) return err;
                    if (request.sql_completion_submission) |observed| observed.* = previously_submitted;
                    continue;
                };
            }
            unreachable;
        }

        fn systemCatalog(raw: *anyopaque, a: std.mem.Allocator, request: operation.RequestContext, unbound: @import("../system_catalog/server_call.zig").Call) ![]u8 {
            const reads = @import("../system_catalog/replicated_reads.zig");
            const operations = @import("../system_catalog/operations.zig");
            const self: *Group = @ptrCast(@alignCast(raw));
            const input = try unbound.requireCommandFence(request.sql_command_fence);
            var session = CatalogMutation.init(self, request);
            switch (input) {
                .sql_lock_read, .sql_lock_mutate => return retryUnapplied(&session, request, callSqlLockAuthority, .{ a, request, input }),
                .sql_lock_outcome => return operations.callSqlLockAuthority(&session, a, request, input),
                .sql_snapshot_cohort => |scope| return operations.sqlSnapshotCohort(&session, a, request, scope),
                .setting_snapshot => |scope| return operations.settingSnapshotJson(&session, a, request, scope),
                .mutate => |mutation| {
                    if (!supportsTableCatalogMutation(mutation.mutation)) return error.UnsupportedOperation;
                    return operations.mutate(&session, a, request, mutation);
                },
                .sql_catalog_prepare => |prepare| {
                    if (!supportsPreparedCatalogMutation(prepare.request.mutation, if (prepare.view) |view| view.mutation else null)) return error.UnsupportedOperation;
                    return operations.prepareSqlCatalog(&session, a, request, prepare);
                },
                .sql_catalog_mutate => |command| {
                    if (!supportsPreparedCatalogMutation(command.mutation, command.sql_view)) return error.UnsupportedOperation;
                    return retryUnapplied(&session, request, operations.mutateSqlCatalog, .{ a, request, command });
                },
                .sql_sequence_prepare,
                .sql_sequence_mutate,
                .sql_sequence_counter_mutate,
                => return retryUnapplied(&session, request, operations.callSqlSequence, .{ a, request, input }),
                .sql_column_sequence_handoffs,
                .sql_sequence_snapshot,
                .sql_sequence_admission_head,
                .sql_sequence_outcome,
                .sql_sequence_counter_outcome,
                => return operations.callSqlSequence(&session, a, request, input),
                .table_retirement_prepare,
                .table_retirement_receipt,
                .table_retirement_queue,
                .table_retirement_effects,
                .table_retirement_owner_work,
                => return operations.callTableRetirement(&session, a, request, input),
                .table_retirement_submit => |command| return retryUnapplied(&session, request, submitTableRetirement, .{ a, request, command }),
                .schema_validation_owner_read,
                .schema_validation_discover,
                .schema_validation_work,
                .schema_validation_status,
                .schema_validation_prepare,
                .schema_validation_receipt_read,
                => return operations.callSchemaValidation(&session, a, request, input),
                .schema_validation_submit => |command| return retryUnapplied(&session, request, submitSchemaValidation, .{ a, request, command }),
                .store_root_enroll => {
                    if (!request.setting_admin) return error.Forbidden;
                    try input.store_root_enroll.validate();
                    try session.ensureCatalogDecoderActivation(request, topology_protocol.store_root_enrollment_version);
                    return operations.storeRootMutation(&session, a, request, input);
                },
                .store_root_enrollment_status => |identity| return operations.storeRootEnrollmentStatus(&session, a, request, identity),
                .fk_initial_create_prepare => |prepare| return operations.prepareFkInitialCreate(&session, a, request, prepare),
                .fk_initial_create_begin => |plan| return mutateFkInitialCreate(&session, a, request, .{
                    .catalog_coverage = plan.catalog_coverage,
                    .plan_id = plan.id,
                    .child_table_id = plan.child.table_id,
                    .expected_revision = 0,
                    .action = .begin,
                    .plan = plan,
                }),
                .fk_initial_create_mutate => |command| {
                    if (command.action == .begin) return error.UnsupportedOperation;
                    return mutateFkInitialCreate(&session, a, request, command);
                },
                .fk_generation_publication_begin => |plan| {
                    if (!request.fk_generation_publication_authority) return error.Forbidden;
                    // This profile implements the relational shard source controls.
                    if (plan.sql_drop == null or plan.table_retirement != null or plan.isDocumentSource()) return error.UnsupportedOperation;
                    try session.ensureCatalogDecoderActivation(request, topology_protocol.sql_drop_generation_version);
                    return operations.mutateFkGenerationPublication(&session, a, request, .{
                        .plan_id = plan.id,
                        .child_table_id = plan.child_before.table_id,
                        .expected_revision = 0,
                        .action = .begin,
                        .plan = plan,
                        .catalog_coverage = plan.catalog_coverage,
                    });
                },
                .fk_generation_publication_mutate => |command| {
                    if (command.action == .begin) return error.UnsupportedOperation;
                    return operations.mutateFkGenerationPublication(&session, a, request, command);
                },
                else => {},
            }
            try reads.authorize(request, input);
            try read(self, request);
            const cfg = self.peer.log.config;
            return reads.project(self.store, a, cfg.group, cfg.incarnation, request, input);
        }

        fn createTable(raw: *anyopaque, a: std.mem.Allocator, request: operation.RequestContext, name: []const u8, definition: tables.CreateTableRequest) !void {
            var session = CatalogMutation.init(@ptrCast(@alignCast(raw)), request);
            return topology.create(&session, a, request, name, definition);
        }

        fn dropTable(raw: *anyopaque, a: std.mem.Allocator, request: operation.RequestContext, name: []const u8) !topology.DropResult {
            var session = CatalogMutation.init(@ptrCast(@alignCast(raw)), request);
            return topology.drop(&session, a, request, name);
        }

        fn replaceTableDefinition(raw: *anyopaque, request: operation.RequestContext, expected: manager.TableRecord, replacement: manager.TableRecord) !api.CatalogMutationStamp {
            var session = CatalogMutation.init(@ptrCast(@alignCast(raw)), request);
            return http.AdminSource.replaceTableDefinitionOnServiceStamped(&session, expected, replacement);
        }

        fn mutateSchema(raw: *anyopaque, a: std.mem.Allocator, request: operation.RequestContext, name: []const u8, mode: tables.SchemaMutationMode, body: []const u8, expected_version: ?u32) !tables.SchemaMutationResult {
            var session = CatalogMutation.init(@ptrCast(@alignCast(raw)), request);
            return http.AdminSource.mutateSchemaOnService(&session, a, name, mode, body, expected_version);
        }

        fn upsertSchemaProgressBatch(raw: *anyopaque, request: operation.RequestContext, records: []const manager.SchemaProgressRecord) !void {
            var session = CatalogMutation.init(@ptrCast(@alignCast(raw)), request);
            try session.ensureTableDefinitionReadWithContext(request);
            try service.applySchemaProgressBatch(&session, request, records);
        }

        fn upsertSchemaProgress(raw: *anyopaque, _: std.mem.Allocator, record: manager.SchemaProgressRecord) !void {
            return upsertSchemaProgressBatch(raw, .{}, &.{record});
        }

        fn updateSchema(raw: *anyopaque, a: std.mem.Allocator, name: []const u8, body: []const u8) !void {
            var result = try mutateSchema(raw, a, .{}, name, .replace, body, null);
            result.deinit(a);
        }

        fn mutateIndex(raw: *anyopaque, a: std.mem.Allocator, request: operation.RequestContext, table_name: []const u8, index_name: []const u8, definition: ?[]const u8) !void {
            var session = CatalogMutation.init(@ptrCast(@alignCast(raw)), request);
            return http.AdminSource.mutateIndexOnService(&session, a, table_name, index_name, definition);
        }

        fn storeDecoderReadiness(comptime required_version: u16) *const fn (*anyopaque, operation.RequestContext) anyerror!api.StoreDecoderReadiness {
            return struct {
                fn call(raw: *anyopaque, request: operation.RequestContext) !api.StoreDecoderReadiness {
                    const self: *Group = @ptrCast(@alignCast(raw));
                    var session = CatalogMutation.init(self, request);
                    try session.ensureLinearizableReadWithContext(request);
                    return .{ .activated_version = try session.ensureDecoderActivation(required_version) };
                }
            }.call;
        }

        const RegistrationSource = struct {
            store: *storage.ApplyStore,
            alloc: std.mem.Allocator,
            metadata_group_id: u64,

            pub fn projectedStore(self: *@This()) ?*storage.ApplyStore {
                return self.store;
            }

            pub fn listProjectedTables(self: *@This(), a: std.mem.Allocator) ![]manager.TableRecord {
                return self.store.listTables(a, self.metadata_group_id);
            }

            pub fn freeProjectedTables(self: *@This(), a: std.mem.Allocator, records: []manager.TableRecord) void {
                self.store.freeTables(a, records);
            }
        };

        fn registerNode(raw: *anyopaque, a: std.mem.Allocator, request: operation.RequestContext, registration: *node_operations.Registration) !void {
            const self: *Group = @ptrCast(@alignCast(raw));
            var session = CatalogMutation.init(self, request);
            const node_id = registration.node.?.node_id;
            try session.ensureLinearizableReadWithContext(request);
            const cut = session.cut.?;
            var source: RegistrationSource = .{ .store = self.store, .alloc = a, .metadata_group_id = cut.group };
            const nodes = try self.store.listNodes(a, cut.group);
            defer self.store.freeNodes(a, nodes);
            const stores: []manager.StoreRecord = if (registration.store != null) try self.store.listStores(a, cut.group) else &.{};
            defer self.store.freeStores(a, stores);
            try node_operations.preserveLifecycleAndDrainIntent(a, nodes, stores, registration);
            if (registration.store) |record| {
                const version = try service.requiredStoreRegistrationDecoderVersion(&source, record);
                if (version > Catalog.table_topology_version) return error.TableTopologyProtocolUpgradeRequired;
                try service.validateStoreRegistrationAdmission(&source, stores, record);
                for (stores) |prior| {
                    if (prior.store_id != node_id) continue;
                    if (prior.replica_root_incarnation == record.replica_root_incarnation and
                        !std.mem.allEqual(u8, &prior.replica_root_public_key, 0) and
                        !std.mem.eql(u8, &prior.replica_root_public_key, &record.replica_root_public_key))
                        return error.StoreIdentityMismatch;
                    break;
                }
                if (version != 0) _ = try session.ensureDecoderActivation(version);
            }

            _ = try transition_commit.apply(&session, request, .{ .register_node = registration.node.? });
            if (registration.store) |record| {
                // The store command follows the exact committed node prefix.
                // A competing mutation can leave the node registration durable.
                _ = transition_commit.apply(&session, request, .{ .register_store = record }) catch |err| return transition_commit.outcomeUnknown(err);
                const applied = (self.store.readStore(a, cut.group, record.store_id, false) catch |err|
                    return transition_commit.outcomeUnknown(err)) orelse return error.MetadataMutationOutcomeUnknown;
                defer manager.freeStore(a, applied);
                if (applied.reporter_incarnation != record.reporter_incarnation or
                    !manager.storeRegistrationVisible(&.{applied}, record) or
                    !std.mem.eql(u8, applied.failure_domain, record.failure_domain) or
                    applied.live != record.live)
                    return error.MetadataMutationOutcomeUnknown;
            }
        }

        fn head(raw: *anyopaque) !api.MetadataHead {
            const self: *Group = @ptrCast(@alignCast(raw));
            const cfg = self.peer.log.config;
            const point = try self.store.captureCatalogCursor(cfg.group);
            if (!std.meta.eql(point.metadata_incarnation, cfg.incarnation)) return error.MetadataSnapshotUnavailable;
            return .{
                .metadata_group_id = cfg.group,
                .metadata_incarnation = point.metadata_incarnation,
                .metadata_epoch = point.revision,
            };
        }

        fn linearizableHead(raw: *anyopaque, request: operation.RequestContext) !api.MetadataHead {
            const self: *Group = @ptrCast(@alignCast(raw));
            try read(self, request);
            return head(raw);
        }

        fn status(raw: *anyopaque) !api.MetadataStatus {
            const self: *Group = @ptrCast(@alignCast(raw));
            const cfg = self.peer.log.config;
            try self.peer.mutex.lock(self.peer.io);
            defer self.peer.mutex.unlock(self.peer.io);
            const index = try self.appliedIndex(cfg.group);
            try self.store.requireMetadataIncarnation(cfg.group, cfg.incarnation);
            return snapshotSource(self, index).snapshot_status;
        }

        fn runtimeTopology(raw: *anyopaque) !api.MetadataRuntimeTopology {
            const self: *Group = @ptrCast(@alignCast(raw));
            const cfg = self.peer.log.config;
            return .{ .metadata_group_id = cfg.group, .metadata_incarnation = cfg.incarnation };
        }
        fn snapshotSource(self: *Group, index: u64) AdminSnapshotSource {
            const cfg = self.peer.log.config;
            return .{
                .store = self.store,
                .io = self.peer.io,
                .snapshot_status = .{
                    .metadata_group_id = cfg.group,
                    .metadata_incarnation = cfg.incarnation,
                    .metadata_epoch = index,
                    .table_topology_protocol_version = Catalog.table_topology_version,
                    .runtime_status_protocol_ready_version = runtime_status_protocol.current_record_version,
                    .metrics = .{},
                },
            };
        }

        const AdminCapture = struct {
            group: *Group,
            budget: RoutingBudget,
            result: ?api.AdminSnapshot = null,

            pub fn open(self: *@This(), index: u64) !void {
                const cfg = self.group.peer.log.config;
                try self.group.store.requireMetadataIncarnation(cfg.group, cfg.incarnation);
                self.result = try api.captureSnapshotProjection(self.group.peer.alloc, snapshotSource(self.group, index), self.budget);
            }
        };

        fn captureAdmin(self: *Group, capture: *AdminCapture) !Catalog.ReadCut {
            return self.captureReadCut(capture) catch |err| switch (err) {
                error.QuorumUnavailable, error.ReadSlotUnavailable, error.PayloadUnavailable, error.ProposalBudgetExhausted, error.ReadApplyBudgetExhausted, error.ConfigurationSealed, error.CatalogGenerationChanged, error.CatalogPublicationProofPending => return error.MetadataSnapshotUnavailable,
                else => return err,
            };
        }

        fn linearizableAdminSnapshot(raw: *anyopaque, request: operation.RequestContext) !api.AdminSnapshot {
            const self: *Group = @ptrCast(@alignCast(raw));
            return adminSnapshotAtCut(self, request, null);
        }

        fn adminSnapshotAtCut(self: *Group, request: operation.RequestContext, cut: ?*?Catalog.ReadCut) !api.AdminSnapshot {
            var capture: AdminCapture = .{ .group = self, .budget = try budget(request) };
            errdefer if (capture.result) |*owned| freeAdminSnapshot(self, owned);
            const observed = try runRequest(Catalog.ReadCut, self, request, captureAdmin, .{ self, &capture });
            const result = &capture.result.?;
            try api.finishSnapshot(self.peer.alloc, result, capture.budget);
            if (cut) |out| out.* = observed;
            return result.*;
        }

        fn adminSnapshot(raw: *anyopaque) !api.AdminSnapshot {
            return linearizableAdminSnapshot(raw, .{});
        }

        fn freeAdminSnapshot(raw: *anyopaque, owned: *api.AdminSnapshot) void {
            const self: *Group = @ptrCast(@alignCast(raw));
            api.freeSnapshot(self.peer.alloc, snapshotSource(self, 0), owned);
        }
    };
}

pub fn nodeRegistrationBackend(group: anytype) node_operations.RegistrationBackend {
    return .{ .ptr = group, .call = AdapterFor(@TypeOf(group.*)).registerNode };
}

pub fn adminSource(group: anytype) http.AdminSource {
    const Adapter = AdapterFor(@TypeOf(group.*));
    const Dispatch = struct {
        const methods: http.AdminSource.VTable = .{
            .head = Adapter.head,
            .linearizable_head = Adapter.linearizableHead,
            .status = Adapter.status,
            .runtime_topology = Adapter.runtimeTopology,
            .report_store_status = Adapter.reportStoreStatus,
            .report_store_update = Adapter.reportStoreUpdate,
            .upsert_schema_progress_batch = Adapter.upsertSchemaProgressBatch,
            .upsert_schema_progress = Adapter.upsertSchemaProgress,
            .report_store_baseline = Adapter.reportStoreBaseline,
            .catalog_identity = Adapter.catalogIdentity,
            .system_catalog = Adapter.systemCatalog,
            .admin_snapshot = Adapter.adminSnapshot,
            .control_snapshot = Adapter.adminSnapshot,
            .linearizable_snapshot = Adapter.linearizableAdminSnapshot,
            .ensure_store_root_readiness = Adapter.storeDecoderReadiness(topology_protocol.privacy_version),
            .ensure_store_root_signing_readiness = Adapter.storeDecoderReadiness(topology_protocol.store_root_signing_decoder_version),
            .ensure_schema_reader_readiness = Adapter.storeDecoderReadiness(topology_protocol.clock_defaults_reader_version),
            .free_admin_snapshot = Adapter.freeAdminSnapshot,
            .table_routing_snapshot = Adapter.observedTableSnapshot,
            .privacy_policy_binding = Adapter.privacyPolicyBinding,
            .routing_snapshot = Adapter.observedRoutingSnapshot,
            .linearizable_routing_snapshot = Adapter.routingSnapshot,
            .linearizable_table_routing_snapshot = Adapter.tableSnapshot,
            .linearizable_table_projection = Adapter.tableProjection,
            .linearizable_routing_token = Adapter.token,
            .free_routing_snapshot = Adapter.freeSnapshot,
            .owner_readiness = Adapter.ownerReadiness,
            .decision_admission = Adapter.decisionAdmission,
            .validate_publication = Adapter.validatePublication,
            .validate_table_publication = Adapter.validateTablePublication,
            .create_table_with_context = Adapter.createTable,
            .drop_table_exact_with_context = Adapter.dropTable,
            .replace_table_definition_stamped_with_context = Adapter.replaceTableDefinition,
            .update_schema = Adapter.updateSchema,
            .mutate_schema_with_context = Adapter.mutateSchema,
            .mutate_index_with_context = Adapter.mutateIndex,
        };
    };
    return .{ .ptr = group, .vtable = &Dispatch.methods };
}
