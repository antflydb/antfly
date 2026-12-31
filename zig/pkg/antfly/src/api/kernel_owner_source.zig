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

//! Provisioned group-local read/write adapters for the compiled storage owner.
//! Distributed sources retain routing, admission, consistency, aggregation,
//! and lifecycle; this source owns only coarse physical operations.

const server_coordinated_ttl = @import("../storage/server_coordinated_ttl.zig");
const std = @import("std");
const request_operation = @import("antfly_local_sources").api_operation;
const platform_sync = @import("antfly_platform").sync;
const platform_time = @import("antfly_platform").time;
const abi = @import("kernel_owner_abi");
const kernel_error_identity = @import("kernel_error_identity");
const client = @import("../storage/kernel_owner_client.zig");
const data_apply_client = @import("../storage/data_raft_apply_client.zig");
const descriptor_contract = @import("../storage/kernel_owner_descriptor.zig");
const backend_types = @import("antfly_local_sources").storage_backend_types;
const db_types = @import("antfly_local_sources").storage_db_types;
const runtime_callbacks = @import("antfly_local_sources").storage_db_runtime_callbacks;
const replication_contract = @import("antfly_local_sources").storage_db_replication_contract;
const document_artifact_child_range = @import("antfly_local_sources").storage_db_document_artifact_child_range;
const text_memory = @import("antfly_local_sources").storage_db_text_memory_stats;
const replication_effects = @import("antfly_local_sources").storage_db_replication_effects;
const hot_standby_replication_record = @import("antfly_local_sources").storage_db_replication_record;
const runtime_preflight = @import("antfly_local_sources").storage_db_runtime_preflight;
const metadata_api = @import("../metadata/api.zig");
const metadata_domain = @import("../metadata/domain.zig");
const backup_contract = @import("antfly_local_sources").api_backup_contract;
const distributed_graph = @import("distributed_graph.zig");
const query_response = @import("antfly_local_sources").api_query_response;
const runtime_status = @import("antfly_local_sources").api_runtime_status;
const restore_state_contract = @import("../storage/restore_state_contract.zig");
const read_gate = @import("../raft/read_gate.zig");
const feature_reads = @import("../raft/feature_reads.zig");
const table_catalog = @import("table_catalog.zig");
const table_read_source = @import("antfly_local_sources").api_table_read_source;
const table_reads = @import("antfly_local_sources").api_local_query_contract;
const storage_snapshot_source = @import("storage_snapshot_source.zig");
const storage_maintenance_source = @import("storage_maintenance_source.zig");
const table_write_source = @import("antfly_local_sources").api_table_write_source;
const table_writes = @import("antfly_source_root").antfly_sources.table_writes;
const transaction_recovery_source = @import("transaction_recovery_source.zig");
const common_config = @import("antfly_local_sources").common_config;
const scraping = @import("antfly_scraping");

/// Native owner controls use the platform monotonic clock. In particular on
/// Darwin that clock is not std.Io's awake clock. Translate the remaining
/// budget once, before both cold owner acquisition and the compiled boundary.
fn platformDeadlineContext(context: request_operation.RequestContext) !request_operation.RequestContext {
    return context.platformDeadline();
}

test "owner publication retries after temporary exclusion without another notification" {
    const Source = ProvisionedKernelOwnerSource;
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try tmp.dir.realPathFileAlloc(std.testing.io, ".", a);
    defer a.free(path);
    var source = Source.init(a, path, table_catalog.emptyCatalogSource(), read_gate.alreadyReadSafeBarrier());
    defer source.deinit();
    var lease = try source.acquireDescriptor(1, "docs", path, .{
        .lsm_root_generation = table_reads.backend_current_root_generation,
        .identity = .{ .table_id = 1, .shard_id = 1, .range_id = 1 },
        .schema_json = "{\"version\":0}",
    });
    defer lease.deinit();
    const users = lease.entry.active_users;
    lease.entry.bulk_ingest_active.store(true, .release);
    const bulk = try Source.publishDenseCheckpoints(&source);
    lease.entry.bulk_ingest_active.store(false, .release);
    try std.testing.expect(bulk.deferred);
    try std.testing.expectEqual(users, lease.entry.active_users);
    lease.entry.exclusive_pending = true;
    const blocked = try Source.publishDenseCheckpoints(&source);
    lease.entry.exclusive_pending = false;
    try std.testing.expect(blocked.deferred);
    lease.entry.retired = true;
    const retired = try Source.publishDenseCheckpoints(&source);
    lease.entry.retired = false;
    try std.testing.expect(!retired.deferred and !retired.busy);
    const drained = try Source.publishDenseCheckpoints(&source);
    try std.testing.expect(!drained.deferred and !drained.busy);
    try std.testing.expectEqual(users, lease.entry.active_users);
}

test "owner shutdown reports owner destruction separately from lease drain" {
    const Source = ProvisionedKernelOwnerSource;
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try tmp.dir.realPathFileAlloc(std.testing.io, ".", a);
    defer a.free(path);
    var source = Source.init(a, path, table_catalog.emptyCatalogSource(), read_gate.alreadyReadSafeBarrier());
    defer source.deinit();
    const Probe = struct {
        supervisor: Source.ShutdownSupervisor = .init(30000),
        observed: bool = false,
        fn beforeClose(raw: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.observed = self.supervisor.currentShutdownStage() == .provider_owner_close;
        }
    };
    var probe = Probe{};
    source.test_apply_control_hooks = .{ .ptr = &probe, .before_close = Probe.beforeClose };
    var lease = try source.acquireDescriptor(1, "docs", path, .{
        .lsm_root_generation = table_reads.backend_current_root_generation,
        .identity = .{ .table_id = 1, .shard_id = 1, .range_id = 1 },
        .schema_json = "{\"version\":0}",
    });
    lease.deinit();
    try source.quiesceTracked(std.testing.io, &probe.supervisor);
    try std.testing.expect(probe.observed);
    try std.testing.expect(probe.supervisor.currentShutdownStage() == .provider_owner_close);
    try std.testing.expectEqual(0, source.entries.items.len);
}

test "cold serving document lookups join recovery without enlisting maintenance" {
    const Controls = ProvisionedKernelOwnerSource.ReadControls;
    const foreground = Controls.forLookup(.{ .fields = &.{"title"}, .execution_deadline_ns = 123 });
    try std.testing.expectEqual(.join, foreground.recovery);
    try std.testing.expectEqual(@as(?u64, 123), foreground.execution_deadline_ns);
    try std.testing.expectEqual(.serialize, Controls.forLookup(.{ .relational_topology_json = "{\"mode\":\"generation_gc\"}" }).recovery);
    try std.testing.expectEqual(.serialize, Controls.forLookup(.{ .cypher_prepare = true }).recovery);
}

test "query joins cold owner recovery while staged configuration admits an acknowledged batch" {
    try runColdOwnerBatch(.staged);
}

test "query joins cold owner recovery before a public document batch past the transition timeout" {
    try runColdOwnerBatch(.foreground);
}

const ColdBatchScenario = enum { staged, foreground };

fn runColdOwnerBatch(comptime scenario: ColdBatchScenario) !void {
    // Cold dense opens use a 32 MiB Debug stack in the embedded runtime.
    // Mach-O linked test executables can inherit a smaller main-thread stack.
    if (@import("builtin").os.tag == .macos and @import("builtin").mode == .debug) {
        const Worker = struct {
            fn run(result: *anyerror!void) void {
                result.* = exerciseStagedColdOwnerBatch(scenario);
            }
        };
        var result: anyerror!void = undefined;
        const worker = try std.Thread.spawn(.{ .stack_size = 32 * 1024 * 1024 }, Worker.run, .{&result});
        worker.join();
        return result;
    }
    try exerciseStagedColdOwnerBatch(scenario);
}

fn exerciseStagedColdOwnerBatch(comptime scenario: ColdBatchScenario) !void {
    const Source = ProvisionedKernelOwnerSource;
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", a);
    defer a.free(root);
    const Fixture = struct {
        source: *Source = undefined,
        revision: u64 = 42,
        change_catalog: bool = false,
        calls: usize = 0,
        cold_open_active: bool = false,
        cold_opens: usize = 0,
        abandoned: usize = 0,
        observed_abandoned_close: bool = false,
        batch_acknowledged: bool = false,
        prior_reader: ?Source.Lease = null,
        inspections: usize = 0,
        entered_inspection: bool = false,
        reader_fenced_publication: bool = false,
        failure: ?anyerror = null,

        fn admitInspection(_: *anyopaque) bool {
            return true;
        }

        fn refusePublication(_: *anyopaque) bool {
            return false;
        }

        // Pause a real scoped query after owner admission. Model one recovery
        // turn per observed refusal without depending on wall time or slow I/O.
        fn inspectWhilePinned(ptr: *anyopaque) anyerror!void {
            const f: *@This() = @ptrCast(@alignCast(ptr));
            if (f.inspections != 0) return;
            const source = f.source.pairedWriteSource();
            const options: db_types.ArtifactRepairRunOptions = .{
                .startup_publication = .{ .ptr = f, .try_begin = refusePublication, .try_inspect = admitInspection },
            };
            const deadline = platform_time.monotonicNs() + 5 * std.time.ns_per_s;
            while (f.inspections < 67) {
                try f.expectLiveInspection(source, options, deadline);
                f.inspections += 1;
            }
        }

        fn expectLiveInspection(f: *@This(), source: anytype, options: db_types.ArtifactRepairRunOptions, deadline_ns: i128) !void {
            while (true) {
                f.entered_inspection = false;
                var observation = (try source.reconcileTableGroupLocalObserved(std.testing.allocator, 2, "docs", null, false, options, false)) orelse return error.MissingTable;
                defer observation.deinit(std.testing.allocator);
                // Fail immediately if the reader blocked shared inspection.
                // Inside the kernel, the child fence and the optional runtime
                // sample each try shared DB admission against background apply.
                if (!f.entered_inspection) return error.ConfiguredInspectionBlockedByQuery;
                try std.testing.expectEqual(0, observation.result.indexes_added);
                if (observation.result.state != .busy and observation.runtime_status != null) return;
                if (platform_time.monotonicNs() >= deadline_ns) return error.MissingLiveOwnerStatus;
                try std.testing.io.sleep(.fromMilliseconds(1), .awake);
            }
        }

        fn releaseReader(f: *@This()) void {
            if (f.prior_reader) |*lease| lease.deinit();
            f.prior_reader = null;
        }

        const tables = [_]@import("../metadata/table_manager.zig").TableRecord{.{ .table_id = 1, .name = "docs", .schema_json = "{}", .indexes_json = "{\"dense\":{\"type\":\"embeddings\",\"external\":true,\"dimension\":2}}" }};
        const ranges = [_]@import("../metadata/table_manager.zig").RangeRecord{.{ .table_id = 1, .group_id = 2, .range_id = 3, .doc_identity_shard_id = 2, .start_key = "" }};
        fn capture(ptr: *anyopaque, _: []const u8, _: ?u64) !metadata_api.CatalogRoutingSnapshot {
            const f: *@This() = @ptrCast(@alignCast(ptr));
            return .{ .metadata_group_id = 11, .catalog_revision = f.revision, .tables = @constCast(&tables), .ranges = @constCast(&ranges) };
        }
        fn freeRouting(_: *anyopaque, _: *metadata_api.CatalogRoutingSnapshot) void {}
        fn admin(_: *anyopaque) !metadata_api.AdminSnapshot {
            if (scenario != .foreground) return error.UnexpectedCatalogCall;
            var snapshot = try table_catalog.emptyCatalogSource().adminSnapshot();
            snapshot.status.metadata_group_id = 11;
            snapshot.tables = @constCast(&tables);
            snapshot.ranges = @constCast(&ranges);
            return snapshot;
        }
        fn free(_: *anyopaque, _: *metadata_api.AdminSnapshot) void {}
        fn beginColdOpen(ptr: *anyopaque) bool {
            const f: *@This() = @ptrCast(@alignCast(ptr));
            std.debug.assert(!f.cold_open_active);
            f.cold_open_active = true;
            f.cold_opens += 1;
            return true;
        }
        fn endColdOpen(ptr: *anyopaque) void {
            const f: *@This() = @ptrCast(@alignCast(ptr));
            std.debug.assert(f.cold_open_active);
            f.cold_open_active = false;
        }
        fn beforeClose(ptr: *anyopaque) void {
            const f: *@This() = @ptrCast(@alignCast(ptr));
            if (f.calls == 1 and f.change_catalog) {
                if (f.abandoned != 1) f.failure = error.PublicationHeldDuringPhysicalClose;
                f.observed_abandoned_close = true;
            }
        }
        fn abandon(ptr: *anyopaque) void {
            const f: *@This() = @ptrCast(@alignCast(ptr));
            f.abandoned += 1;
            Source.lock(&f.source.mutex.state);
            defer f.source.mutex.unlock();
            std.debug.assert(f.source.entries.items[0].active_users == @as(usize, 1) + @intFromBool(f.prior_reader != null));
        }
        fn publication(ptr: *anyopaque) bool {
            const f: *@This() = @ptrCast(@alignCast(ptr));
            std.debug.assert(!f.cold_open_active);
            f.calls += 1;
            f.interleave() catch |err| {
                f.failure = err;
                return false;
            };
            return true;
        }
        fn interleave(f: *@This()) !void {
            {
                Source.lock(&f.source.mutex.state);
                defer f.source.mutex.unlock();
                const entry = f.source.entries.items[0];
                try std.testing.expectEqual(@as(usize, 1), entry.active_users);
                try std.testing.expect(!entry.exclusive_active);
            }
            if (f.change_catalog) {
                f.revision += 1;
            } else if (!f.batch_acknowledged) {
                // Keep the original owner borrowed across the acknowledgement
                // and the attempted promotion. A later read must still join.
                var binding = try f.source.loadDescriptorWithDeadline(std.testing.allocator, 2, "docs", null);
                defer binding.deinit(std.testing.allocator);
                f.prior_reader = f.source.tryPinStartupOwner(2, "docs", binding.view()) orelse return error.MissingPriorReader;
                var known = try f.prior_reader.?.owner().lookupJson("docs", "{\"key\":\"seed\",\"include_all_fields\":true}");
                defer known.deinit();
                try std.testing.expect(std.mem.indexOf(u8, known.bytes(), "\"stable\"") != null);
                _ = (try f.source.writeSource().batchGroupLocal(std.testing.allocator, 2, "docs", .{
                    .writes = &.{
                        .{ .key = "other", .value = "{\"tenant\":\"audit\",\"title\":\"private\",\"_embeddings\":{\"dense\":[0,1]}}" },
                        .{ .key = "last", .value = "{\"tenant\":\"archive\",\"title\":\"ack\",\"_embeddings\":{\"dense\":[0.1,0.9]}}" },
                    },
                    .sync_level = .write,
                })) orelse return error.MissingTable;
                f.batch_acknowledged = true;
            }
        }
    };
    var f: Fixture = .{};
    const catalog: table_catalog.CatalogSource = .{ .ptr = &f, .vtable = &.{ .admin_snapshot = Fixture.admin, .free_admin_snapshot = Fixture.free, .table_routing_snapshot = Fixture.capture, .linearizable_table_routing_snapshot = Fixture.capture, .free_routing_snapshot = Fixture.freeRouting } };
    {
        var owner = Source.init(a, root, catalog, read_gate.alreadyReadSafeBarrier());
        defer owner.deinit();
        f.source = &owner;
        const src = owner.pairedWriteSource();
        _ = (try src.batchGroupLocal(a, 2, "docs", .{ .writes = &.{.{ .key = "seed", .value = "{\"tenant\":\"archive\",\"title\":\"stable\"}" }}, .sync_level = .write })) orelse return error.MissingTable;
    }
    {
        var owner = Source.init(a, root, catalog, read_gate.alreadyReadSafeBarrier());
        defer owner.deinit();
        f.source = &owner;
        const src = owner.pairedWriteSource();
        if (scenario == .foreground) return exerciseForegroundColdBatch(&owner, root, catalog);
        defer f.releaseReader();
        owner.test_apply_control_hooks = .{ .ptr = &f, .before_close = Fixture.beforeClose, .entered_inspection = &f.entered_inspection };
        for ([_]bool{ true, false, true }) |change| {
            f.change_catalog = change;
            const deadline = platform_time.monotonicNs() +| 5 * std.time.ns_per_s;
            while (true) {
                var result = (try src.reconcileTableGroupLocalObserved(a, 2, "docs", null, false, .{
                    .startup_publication = .{ .ptr = &f, .try_begin = Fixture.publication, .abandon = Fixture.abandon, .cold_open = .{ .try_begin = Fixture.beginColdOpen, .end = Fixture.endColdOpen } },
                }, false)) orelse return error.MissingTable;
                defer result.deinit(a);
                if (f.failure) |err| return err;
                if (change) {
                    try std.testing.expectEqual(.busy, result.result.state);
                    break;
                }
                // The acknowledged batch can leave background work holding
                // the DB writer. Startup publication retries this busy state.
                try std.testing.expect(f.batch_acknowledged);
                if (f.prior_reader) |*lease| {
                    defer f.releaseReader();
                    try std.testing.expectEqual(.busy, result.result.state);
                    var old = try lease.owner().lookupJson("docs", "{\"key\":\"seed\",\"include_all_fields\":true}");
                    defer old.deinit();
                    try std.testing.expect(std.mem.indexOf(u8, old.bytes(), "\"stable\"") != null);
                    var fresh = (try Source.lookupGroupLocal(&owner, a, 2, "docs", "last", .{ .include_all_fields = true }, .stale)) orelse return error.MissingAcknowledgedDocument;
                    defer fresh.deinit(a);
                    try std.testing.expect(std.mem.indexOf(u8, fresh.json, "\"ack\"") != null);
                    f.reader_fenced_publication = true;
                }
                if (result.result.state == .busy) {
                    if (platform_time.monotonicNs() >= deadline) return error.SchemaPublicationDidNotComplete;
                    try std.testing.io.sleep(.fromMilliseconds(1), .awake);
                    continue;
                }
                var binding = try owner.loadDescriptorWithDeadline(a, 2, "docs", null);
                defer binding.deinit(a);
                {
                    var held = owner.tryPinStartupOwner(2, "docs", binding.view()) orelse return error.MissingReaderPin;
                    defer held.deinit();
                    try expectDenseCatchUp(&owner);
                }
                owner.test_apply_control_hooks.?.before_kernel_query = Fixture.inspectWhilePinned;
                try expectDenseCatchUp(&owner);
                owner.test_apply_control_hooks.?.before_kernel_query = null;
                try std.testing.expectEqual(@as(usize, 67), f.inspections);
                // Even the sole owner must use shared inspection admission.
                try f.expectLiveInspection(src, .{
                    .startup_publication = .{ .ptr = &f, .try_begin = Fixture.refusePublication, .try_inspect = Fixture.admitInspection },
                }, platform_time.monotonicNs() + 5 * std.time.ns_per_s);
                var held = owner.tryPinStartupOwner(2, "docs", binding.view()) orelse return error.MissingReaderPin;
                defer held.deinit();
                // Repeating startup discovery under a retained reader must
                // inspect live debt without re-publishing an unchanged owner.
                const Check = struct {
                    fn admit(_: *anyopaque) bool {
                        return true;
                    }
                };
                const options: db_types.ArtifactRepairRunOptions = .{
                    .startup_publication = .{ .ptr = &f, .try_begin = Check.admit },
                };
                try f.expectLiveInspection(src, options, platform_time.monotonicNs() + 5 * std.time.ns_per_s);
                try std.testing.expect(!held.entry.exclusive_active);
                f.revision += 1;
                var stale = (try src.reconcileTableGroupLocalObserved(a, 2, "docs", null, false, options, false)) orelse return error.MissingTable;
                defer stale.deinit(a);
                try std.testing.expectEqual(.busy, stale.result.state);
                var old_read = try held.owner().lookupJson("docs", "{\"key\":\"last\",\"include_all_fields\":true}");
                defer old_read.deinit();
                try std.testing.expect(std.mem.indexOf(u8, old_read.bytes(), "\"ack\"") != null);
                break;
            }
        }
        try std.testing.expect(f.reader_fenced_publication);
        if (!f.observed_abandoned_close) return error.MissingStaleCandidateRetirement;
        try std.testing.expectEqual(@as(usize, 2), f.cold_opens);
        try std.testing.expect(f.abandoned >= 2);
        try std.testing.expectEqual(f.abandoned + 1, f.calls);
    }
    var reopened = Source.init(a, root, catalog, read_gate.alreadyReadSafeBarrier());
    defer reopened.deinit();
    var doc = (try Source.lookupGroupLocal(&reopened, a, 2, "docs", "last", .{ .include_all_fields = true }, .stale)) orelse return error.MissingAcknowledgedDocument;
    defer doc.deinit(a);
    try std.testing.expect(std.mem.indexOf(u8, doc.json, "\"ack\"") != null);
    try expectDenseCatchUp(&reopened);
}

fn expectDenseCatchUp(owner: *ProvisionedKernelOwnerSource) !void {
    const a = std.testing.allocator;
    const src = owner.pairedWriteSource();
    var reached_target = false;
    const deadline = platform_time.monotonicNs() + 5 * std.time.ns_per_s;
    while (platform_time.monotonicNs() < deadline) {
        // Interleave foreground lookups with the same incremental repair call
        // used by startup. The write above has already drained.
        var read = (try ProvisionedKernelOwnerSource.lookupGroupLocal(owner, a, 2, "docs", "last", .{ .include_all_fields = true }, .stale)) orelse return error.MissingAcknowledgedDocument;
        read.deinit(a);
        var observation = (try src.reconcileTableGroupLocalObserved(a, 2, "docs", "dense", true, .{}, false)) orelse return error.MissingTable;
        defer observation.deinit(a);
        if (observation.runtime_status) |status| {
            for (status.stats.indexes) |index| {
                if (std.mem.eql(u8, index.name, "dense") and index.replay_target_sequence >= 2 and
                    index.replay_applied_sequence >= index.replay_target_sequence) reached_target = true;
            }
        }
        if (reached_target) break;
        try std.testing.io.sleep(.fromMilliseconds(1), .awake);
    }
    if (!reached_target) return error.ReplacementDidNotCoverAcknowledgedSequence;
    // The foreign vector is closer. Each scoped search must return exactly
    // its own projected document, both during same-process catch-up and on reopen.
    for ([_][]const u8{ "audit", "archive" }, [_][]const u8{ "other", "last" }, [_][]const u8{ "private", "ack" }) |tenant, expected_id, title| {
        const predicate = try std.fmt.allocPrint(a, "{{\"term\":{{\"tenant\":\"{s}\"}}}}", .{tenant});
        defer a.free(predicate);
        var ranked = (try ProvisionedKernelOwnerSource.searchResultGroupLocal(owner, a, 2, "docs", .{
            .index_name = "dense",
            .dense = .{ .vector = &.{ 0, 1 }, .k = 2 },
            .limit = 2,
            .filter_query_json = predicate,
            .fields = &.{"title"},
            .include_all_fields = false,
        }, .stale)) orelse return error.MissingTable;
        defer ranked.deinit();
        try std.testing.expectEqual(@as(usize, 1), ranked.hits.len);
        try std.testing.expectEqualStrings(expected_id, ranked.hits[0].id);
        const payload = ranked.hits[0].stored_data orelse return error.MissingProjectedTitle;
        const projected = try std.json.parseFromSlice(std.json.Value, a, payload, .{});
        defer projected.deinit();
        try std.testing.expect(projected.value == .object);
        try std.testing.expectEqual(@as(usize, 1), projected.value.object.count());
        const field = projected.value.object.get("title") orelse return error.MissingProjectedTitle;
        try std.testing.expect(field == .string);
        try std.testing.expectEqualStrings(title, field.string);
    }
}

fn exerciseForegroundColdBatch(owner: *ProvisionedKernelOwnerSource, root: []const u8, catalog: table_catalog.CatalogSource) !void {
    const Gate = struct {
        entered: std.Io.Event = .unset,
        release: std.Io.Event = .unset,
        opens: std.atomic.Value(usize) = .init(0),
        result: anyerror!void = undefined,

        fn cancelOnceSubscribed(ptr: *const anyopaque) bool {
            const source: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(@constCast(ptr)));
            return source.cold_open.hasPendingRechecks();
        }

        fn expireOnceSubscribed(ptr: *const anyopaque) !void {
            if (cancelOnceSubscribed(ptr)) return error.DeadlineExceeded;
        }

        fn pause(ptr: *anyopaque, group: u64) void {
            const gate: *@This() = @ptrCast(@alignCast(ptr));
            std.debug.assert(group == 2);
            _ = gate.opens.fetchAdd(1, .monotonic);
            gate.entered.set(std.testing.io);
            gate.release.waitTimeout(std.testing.io, .{ .duration = .{ .clock = .awake, .raw = .fromSeconds(6) } }) catch {};
        }

        fn open(gate: *@This(), source: *ProvisionedKernelOwnerSource) void {
            var lease = source.acquireWithControls(2, "docs", .forQuery(.{})) catch |err| {
                gate.result = err;
                return;
            };
            lease.deinit();
            gate.result = {};
        }
    };
    const a = std.testing.allocator;
    var router = table_writes.ProvisionedTableWriteSource.init(root, catalog);
    defer router.deinit();
    router.local_write_source = owner.pairedWriteSource();
    var gate: Gate = .{};
    owner.test_apply_control_hooks = .{ .ptr = &gate, .in_recovery = Gate.pause };
    defer owner.test_apply_control_hooks = null;
    {
        const opener = try std.Thread.spawn(.{ .stack_size = 32 * 1024 * 1024 }, Gate.open, .{ &gate, owner });
        defer {
            gate.release.set(std.testing.io);
            opener.join();
        }
        try gate.entered.waitTimeout(std.testing.io, .{ .duration = .{ .clock = .awake, .raw = .fromSeconds(5) } });
        // Cancel only once the writer has registered its wait. It must release
        // its claim and leave the database untouched for the next request.
        try std.testing.expectError(error.Canceled, router.source().commitBatchWithCancellation(a, &.{.{
            .table_name = "docs",
            .writes = &.{.{ .key = "cancelled", .value = "{\"title\":\"discard\"}" }},
        }}, .write, .{ .ptr = owner, .is_cancelled_fn = Gate.cancelOnceSubscribed }));
        try std.testing.expect(!owner.cold_open.hasPendingRechecks());
        try std.testing.expectError(error.DeadlineExceeded, router.source().commitBatchWithCancellation(a, &.{.{
            .table_name = "docs",
            .writes = &.{.{ .key = "cancelled", .value = "{\"title\":\"expired\"}" }},
        }}, .write, .{ .ptr = owner, .check_fn = Gate.expireOnceSubscribed }));
        try std.testing.expect(!owner.cold_open.hasPendingRechecks());
        const outcome = (try router.source().commitBatchWithCancellation(a, &.{.{
            .table_name = "docs",
            .writes = &.{.{ .key = "during-open", .value = "{\"title\":\"joined\",\"_embeddings\":{\"dense\":[1,0]}}" }},
        }}, .write, .none)) orelse return error.MissingTable;
        try std.testing.expect(outcome == .committed);
    }
    try gate.result;
    try std.testing.expectEqual(1, gate.opens.load(.acquire));
    try std.testing.expect(!owner.cold_open.hasPendingRechecks());
    if (try ProvisionedKernelOwnerSource.lookupGroupLocal(owner, a, 2, "docs", "cancelled", .{ .include_all_fields = true }, .stale)) |hit| {
        var unexpected = hit;
        defer unexpected.deinit(a);
        return error.UnexpectedDocument;
    }
    var lease = try owner.acquire(2, "docs");
    defer lease.deinit();
    var response = try lease.owner().lookupJson("docs", "{\"key\":\"during-open\",\"include_all_fields\":true}");
    defer response.deinit();
    try std.testing.expect(std.mem.indexOf(u8, response.bytes(), "\"joined\"") != null);
}

test "query joins cold owner recovery and reads its acknowledged document before dense open returns" {
    try exerciseRecoveringPointReader(false, .ordinary);
}

test "restored primary fences old tenant point reads while dense recovery remains paused" {
    try exerciseRecoveringPointReader(true, .ordinary);
}

test "query joins cold owner recovery during the first successful transient inspection" {
    try exerciseRecoveringPointReader(false, .retain);
}

test "query joins cold owner recovery during the first successful transient inspection without demand handoff" {
    try exerciseRecoveringPointReader(false, .discard);
}

fn exerciseRecoveringPointReader(comptime publish_restore: bool, comptime handoff: enum { ordinary, retain, discard }) !void {
    const previous_log_level = std.testing.log_level;
    if (db_types.write_stall_trace.enabled()) std.testing.log_level = .info;
    defer std.testing.log_level = previous_log_level;
    const startup = handoff != .ordinary;
    const Source = ProvisionedKernelOwnerSource;
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);

    const Fixture = struct {
        done: std.Io.Event = .unset,
        entered: std.Io.Event = .unset,
        expired: std.atomic.Value(bool) = .init(false),
        published: std.atomic.Value(bool) = .init(false),
        paused_once: std.atomic.Value(bool) = .init(false),
        closing: std.Io.Event = .unset,
        resume_close: std.Io.Event = .unset,
        proof_calls: usize = 0,
        proof_available: bool = true,
        release_borrowers: std.Io.Event = .unset,
        saturated: std.atomic.Value(usize) = .init(0),
        release_on_retry: std.atomic.Value(bool) = .init(false),

        fn pauseClose(ptr: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.closing.set(std.testing.io);
            self.resume_close.waitTimeout(std.testing.io, .{ .duration = .{ .raw = .fromSeconds(45), .clock = .awake } }) catch self.expired.store(true, .release);
        }

        fn onSaturation(ptr: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            _ = self.saturated.fetchAdd(1, .monotonic);
            if (self.release_on_retry.load(.acquire)) self.release_borrowers.set(std.testing.io);
        }
        const tables = [_]@import("../metadata/table_manager.zig").TableRecord{.{ .table_id = 1, .name = "docs", .schema_json = "{}", .indexes_json = "{\"dense\":{\"type\":\"embeddings\",\"external\":true,\"dimension\":2}}" }};
        const ranges = [_]@import("../metadata/table_manager.zig").RangeRecord{.{ .table_id = 1, .group_id = 2, .range_id = 3, .doc_identity_shard_id = 2, .start_key = "" }};
        const restored_ranges = [_]@import("../metadata/table_manager.zig").RangeRecord{.{ .table_id = 1, .group_id = 4, .range_id = 3, .doc_identity_shard_id = 2, .start_key = "" }};
        fn capture(ptr: *anyopaque, _: []const u8, _: ?u64) !metadata_api.CatalogRoutingSnapshot {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const restored = self.published.load(.acquire);
            return .{ .metadata_group_id = 11, .catalog_revision = if (restored) 43 else 42, .tables = @constCast(&tables), .ranges = if (restored) @constCast(&restored_ranges) else @constCast(&ranges) };
        }
        fn routing(ptr: *anyopaque, deadline: ?u64) !metadata_api.CatalogRoutingSnapshot {
            return capture(ptr, "docs", deadline);
        }
        fn freeRouting(_: *anyopaque, _: *metadata_api.CatalogRoutingSnapshot) void {}
        fn admin(ptr: *anyopaque) !metadata_api.AdminSnapshot {
            var snapshot = try table_catalog.emptyCatalogSource().adminSnapshot();
            snapshot.status.metadata_group_id = 11;
            snapshot.tables = @constCast(&tables);
            snapshot.ranges = (try capture(ptr, "docs", null)).ranges;
            return snapshot;
        }
        fn free(_: *anyopaque, _: *metadata_api.AdminSnapshot) void {}
        fn reportedGroups(self: *@This(), cache: *runtime_status.TableRuntimeSnapshotCache, source: table_read_source.TableReadSource) !usize {
            const alloc = std.testing.allocator;
            const snapshot = try admin(self);
            var statuses = try cache.snapshot(alloc, "docs");
            source.observeOpeningGroups("docs", 1, &statuses);
            defer if (statuses) |*list| list.deinit(alloc);
            const raw = (try @import("indexes.zig").encodeSingleIndex(alloc, &snapshot, "docs", "dense", if (statuses) |*list| list else null)) orelse return error.MissingIndex;
            defer alloc.free(raw);
            const Counts = struct {
                expected_groups: usize,
                reported_groups: usize,
                missing_groups: usize,
                recovering_groups: usize,
                primary_readable_recovering_groups: usize,
                readiness: struct { queryable: bool },
            };
            var parsed = try std.json.parseFromSlice(struct { status: Counts }, alloc, raw, .{ .ignore_unknown_fields = true });
            defer parsed.deinit();
            try std.testing.expectEqual(@as(usize, 1), parsed.value.status.expected_groups);
            const reported = parsed.value.status.reported_groups;
            try std.testing.expect(reported <= 1);
            const status = parsed.value.status;
            try std.testing.expectEqual(1 - reported, status.missing_groups + status.recovering_groups);
            if (!self.done.isSet()) {
                try std.testing.expectEqual(1, status.recovering_groups);
                try std.testing.expectEqual(1, status.primary_readable_recovering_groups);
                try std.testing.expect(!status.readiness.queryable);
            }
            return reported;
        }
        fn waitReadSafe(ptr: *anyopaque, group: u64, _: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqual(@as(u64, if (self.published.load(.acquire)) 4 else 2), group);
            self.proof_calls += 1;
            if (!self.proof_available) return error.ReadIndexTimeout;
        }
        fn pause(ptr: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (self.paused_once.swap(true, .acq_rel)) return;
            self.entered.set(std.testing.io);
            self.done.waitTimeout(std.testing.io, .{ .duration = .{ .raw = .fromSeconds(30), .clock = .awake } }) catch self.expired.store(true, .release);
        }
    };
    var f: Fixture = .{};
    const catalog: table_catalog.CatalogSource = .{ .ptr = &f, .vtable = &.{ .admin_snapshot = Fixture.admin, .free_admin_snapshot = Fixture.free, .routing_snapshot = Fixture.routing, .linearizable_routing_snapshot = Fixture.routing, .table_routing_snapshot = Fixture.capture, .linearizable_table_routing_snapshot = Fixture.capture, .free_routing_snapshot = Fixture.freeRouting } };
    {
        var writer = Source.init(a, root, catalog, read_gate.alreadyReadSafeBarrier());
        defer writer.deinit();
        _ = (try writer.writeSource().batchGroupLocal(a, 2, "docs", .{ .writes = &.{ .{ .key = "last", .value = "{\"tenant\":\"east\",\"title\":\"ack\"}" }, .{ .key = "other", .value = "{\"tenant\":\"west\"}" } }, .sync_level = .write })) orelse return error.MissingTable;
    }
    {
        var bounded = std.Io.Threaded.init(a, .{ .concurrent_limit = .limited(1) });
        defer bounded.deinit();
        var reader = Source.init(a, root, catalog, read_gate.alreadyReadSafeBarrier());
        defer reader.deinit();
        try reader.startApplyControl(bounded.io());
        var doc = (try Source.lookupGroupLocal(&reader, a, 2, "docs", "last", .{ .include_all_fields = true }, .stale)) orelse return error.MissingAcknowledgedDocument;
        defer doc.deinit(a);
        try std.testing.expectEqualStrings("{\"tenant\":\"east\",\"title\":\"ack\"}", doc.json);
    }
    var cache = runtime_status.TableRuntimeSnapshotCache.init(a);
    defer cache.deinit();
    const barrier: read_gate.ReadSafetyBarrier = .{ .ptr = &f, .vtable = &.{ .wait_read_safe = Fixture.waitReadSafe } };
    var reader = Source.init(a, root, catalog, barrier);
    _ = reader.withRuntimeStatusCache(&cache);
    defer reader.deinit();
    if (startup or publish_restore) {
        try reader.startApplyControl(io);
    } else {
        // Standalone has no Raft control worker. Its initiating request
        // must borrow the primary before the recovery task is released.
        reader.configureStandalonePointOpens(io);
        try std.testing.expect(!reader.apply_control_started.load(.acquire));
    }
    const coordinator = @import("antfly_source_root").antfly_sources.table_reads;
    var routed = coordinator.ProvisionedTableReadSource.init(root, catalog, barrier);
    _ = routed.withLocalReadSource(reader.readSource());
    const probe = try a.create(@import("httpx_handler.zig").RecoveryDocumentProbe);
    defer a.destroy(probe);
    try probe.init(routed.source());
    defer probe.deinit();
    reader.test_apply_control_hooks = .{ .ptr = &f, .primary_available = Fixture.pause, .primary_saturated = Fixture.onSaturation, .before_close = if (handoff == .discard) Fixture.pauseClose else null };
    defer f.done.set(io);
    if (startup) {
        const Inspection = struct {
            fn run(src: *Source) !void {
                var descriptor = try src.loadDescriptorForAdmission(src.alloc, 2, "docs", src.catalog.budget(null), true);
                defer descriptor.deinit(src.alloc);
                var controls = descriptor.readControls(.{});
                controls.startup_shared_open = true;
                controls.allow_deferred_catalog = true;
                var lease = try src.acquireDescriptorOnce(2, "docs", descriptor.path, descriptor.view(), .shared, .transient, controls);
                defer lease.deinit();
                _ = lease.finishIdleInspection(true);
            }
        };
        var inspection = try io.concurrent(Inspection.run, .{&reader});
        defer {
            f.done.set(io);
            f.resume_close.set(io);
            _ = inspection.await(io) catch {};
        }
        try f.entered.waitTimeout(io, .{ .duration = .{ .raw = .fromSeconds(2), .clock = .awake } });
        try probe.check("", false);
        try probe.check("?consistency=stale", false);
        {
            // Restore the former disposition in the negative control. Only
            // forget demand after both read modes have served the real primary.
            Source.lock(&reader.mutex.state);
            defer reader.mutex.unlock();
            const slot = reader.mutex.reservations.forGroup(2) orelse return error.OpeningOwnerReleasedEarly;
            const opening = slot.lookup orelse return error.MissingPrimaryReader;
            try std.testing.expect(opening.resident_requested);
            if (handoff == .discard) opening.resident_requested = false;
        }
        f.done.set(io);
        if (handoff == .discard) {
            try f.closing.waitTimeout(io, .{ .duration = .{ .raw = .fromSeconds(5), .clock = .awake } });
            // The handler has a valid route and can complete a consistency
            // barrier, but the closing root cannot admit another point read.
            for ([_][]const u8{ "", "?consistency=stale" }) |mode| {
                for ([_][]const u8{ "last", "absent" }) |key| {
                    const calls = f.proof_calls;
                    const started = platform_time.monotonicNs();
                    try probe.checkStorageBusy(key, mode);
                    try std.testing.expect(platform_time.monotonicNs() -| started >= 5 * std.time.ns_per_s);
                    if (mode.len == 0) try std.testing.expect(f.proof_calls > calls) else try std.testing.expectEqual(calls, f.proof_calls);
                }
            }
            try std.testing.expect(!f.expired.load(.acquire));
            f.resume_close.set(io);
            try inspection.await(io);
            try probe.check("", false);
            try probe.check("?consistency=stale", false);
            return;
        }
        try inspection.await(io);
        // A reopen can mask the outage when close is fast on the tiny fixture.
        try std.testing.expectEqual(@as(usize, 1), reader.ownerCountForTest());
        const opens = reader.owner_cache_misses.load(.monotonic);
        const until = platform_time.monotonicNs() + 6 * std.time.ns_per_s;
        while (true) {
            try probe.check("", false);
            try probe.check("?consistency=stale", false);
            try std.testing.expectEqual(opens, reader.owner_cache_misses.load(.monotonic));
            if (platform_time.monotonicNs() >= until) break;
            try std.Io.sleep(io, .fromMilliseconds(500), .awake);
        }
        return;
    }
    var doc = (try Source.lookupGroupLocal(&reader, a, 2, "docs", "last", .{ .include_all_fields = true }, .stale)) orelse return error.MissingAcknowledgedDocument;
    defer doc.deinit(a);
    try f.entered.waitTimeout(io, .{ .duration = .{ .raw = .fromSeconds(2), .clock = .awake } });
    // Reproduce a registry collision *after* primaryAvailable woke the
    // first read. Waiting for that signal again would strand this lookup
    // until dense recovery finishes, even though the primary is readable.
    {
        var descriptor = try reader.loadDescriptorForAdmission(a, 2, "docs", catalog.budget(null), true);
        defer descriptor.deinit(a);
        const encoded = try table_reads.encodeStorageKernelLookupRequest(a, "last", .{ .include_all_fields = true });
        defer a.free(encoded);
        var point = Source.OpeningPointRequest{ .json = encoded, .consistency = .stale };
        defer if (point.found) point.response.deinit();
        const controls = descriptor.readControls(.{
            .recovery = .join,
            .point_request = &point,
            .execution_deadline_ns = platform_time.monotonicNs() +| std.time.ns_per_s,
        });
        const RetryPrimary = struct {
            read: abi.OpeningLookup,
            ctx: ?*anyopaque,
            attempts: usize = 0,

            fn lookup(raw: ?*anyopaque, request: *const abi.JsonOperationRequest, out: *abi.VersionedOwnedBytes) callconv(.c) abi.Status {
                const self: *@This() = @ptrCast(@alignCast(raw.?));
                self.attempts += 1;
                if (self.attempts == 1) return .storage_read_temporarily_unavailable;
                return self.read(self.ctx, request, out);
            }
        };
        Source.lock(&reader.mutex.state);
        const opening = reader.mutex.reservations.forGroup(2).?.lookup.?;
        var retry: RetryPrimary = .{ .read = opening.read.?, .ctx = opening.ctx };
        opening.read = RetryPrimary.lookup;
        opening.ctx = &retry;
        reader.mutex.unlock();
        defer {
            Source.lock(&reader.mutex.state);
            opening.read = retry.read;
            opening.ctx = retry.ctx;
            reader.mutex.unlock();
        }
        // These requests require the activated owner. They must wait on
        // recovery without consuming a borrower or retrying the callback.
        for ([_]db_types.LookupOptions{ .{ .include_primary_digest = true }, .{ .fields = &.{"_embeddings.*"} } }) |options| {
            var full = options;
            full.execution_deadline_ns = platform_time.monotonicNs() +| 25 * std.time.ns_per_ms;
            try std.testing.expectError(error.Timeout, Source.lookupGroupLocal(&reader, a, 2, "docs", "last", full, .stale));
            try std.testing.expectEqual(@as(usize, 0), retry.attempts);
            try std.testing.expect(!reader.cold_open.hasPendingRechecks());
        }
        try std.testing.expectError(error.OpeningPointReadCompleted, reader.acquireDescriptorAfterTransition(
            2,
            "docs",
            descriptor.path,
            descriptor.view(),
            false,
            .resident,
            controls,
            error.StorageKernelOwnerRegistryContended,
        ));
        try std.testing.expectEqual(@as(usize, 2), retry.attempts);
        try std.testing.expect(point.found);
        try std.testing.expectEqualStrings(doc.json, point.response.bytes());
    }
    if (try Source.lookupGroupLocal(&reader, a, 2, "docs", "absent", .{ .include_all_fields = true }, .stale)) |hit| {
        var unexpected = hit;
        defer unexpected.deinit(a);
        return error.UnexpectedDocument;
    }
    // Keep the filter field out of the projection. An opening primary must
    // apply credentials to the full row, even if a later request changes the filter.
    {
        var options: db_types.LookupOptions = .{
            .fields = &.{"title"},
            .include_all_fields = false,
            .credential_filter_json = "{\"term\":{\"tenant\":\"east\"}}",
            .execution_deadline_ns = platform_time.monotonicNs() +| std.time.ns_per_s,
        };
        var visible = (try Source.lookupGroupLocal(&reader, a, 2, "docs", "last", options, .stale)) orelse return error.MissingAcknowledgedDocument;
        defer visible.deinit(a);
        try std.testing.expectEqualStrings("{\"title\":\"ack\"}", visible.json);
        options.credential_filter_json = "{\"term\":{\"tenant\":\"west\"}}";
        if (try Source.lookupGroupLocal(&reader, a, 2, "docs", "last", options, .stale)) |hit| {
            var unauthorized = hit;
            defer unauthorized.deinit(a);
            return error.UnexpectedDocument;
        }
    }
    // Exercise the status cache miss while recovery still owns the slot.
    // The observer must yield to the opening-group report before the watchdog.
    {
        var observed = try Source.localRuntimeStatusGroupLocal(&reader, a, 2, "docs");
        defer if (observed) |*status| status.deinit(a);
        try std.testing.expect(observed == null);
        try std.testing.expect(!f.expired.load(.acquire));
    }
    Source.publishRuntimeStatuses(&reader);
    try std.testing.expectEqual(@as(usize, 0), try f.reportedGroups(&cache, routed.source()));
    try probe.check("?consistency=stale", false);
    try std.testing.expectEqual(@as(usize, 0), f.proof_calls);
    try probe.check("", false);
    try std.testing.expect(f.proof_calls >= 6);
    try std.testing.expectEqual(@as(usize, 0), try f.reportedGroups(&cache, routed.source()));
    if (!publish_restore) {
        // Negative control. Hold every primary borrower inside the actual
        // opening callback. A ninth read exhausts the admission budget even
        // though this owner has already returned an authorized document.
        const Pool = struct {
            fixture: *Fixture,
            read: abi.OpeningLookup,
            ctx: ?*anyopaque,
            entered: std.atomic.Value(usize) = .init(0),
            full: std.Io.Event = .unset,

            fn hold(ptr: ?*anyopaque, req: *const abi.JsonOperationRequest, out: *abi.VersionedOwnedBytes) callconv(.c) abi.Status {
                const self: *@This() = @ptrCast(@alignCast(ptr.?));
                if (self.entered.fetchAdd(1, .monotonic) + 1 == Source.OpeningLookup.max_borrowers) self.full.set(std.testing.io);
                self.fixture.release_borrowers.waitTimeout(std.testing.io, .{ .duration = .{ .raw = .fromSeconds(12), .clock = .awake } }) catch return .storage_read_temporarily_unavailable;
                return self.read(self.ctx, req, out);
            }

            fn readOne(source: *Source) anyerror!void {
                var row = (try Source.lookupGroupLocal(source, std.testing.allocator, 2, "docs", "last", .{ .include_all_fields = true }, .stale)) orelse return error.MissingAcknowledgedDocument;
                defer row.deinit(std.testing.allocator);
                try std.testing.expectEqualStrings("{\"tenant\":\"east\",\"title\":\"ack\"}", row.json);
            }
        };
        Source.lock(&reader.mutex.state);
        const opening = reader.mutex.reservations.forGroup(2).?.lookup.?;
        var pool: Pool = .{ .fixture = &f, .read = opening.read.?, .ctx = opening.ctx };
        opening.read = Pool.hold;
        opening.ctx = &pool;
        reader.mutex.unlock();
        defer {
            Source.lock(&reader.mutex.state);
            opening.read = pool.read;
            opening.ctx = pool.ctx;
            reader.mutex.unlock();
        }
        var tasks: [Source.OpeningLookup.max_borrowers]std.Io.Future(anyerror!void) = undefined;
        var started: usize = 0;
        defer {
            f.release_borrowers.set(io);
            for (tasks[0..started]) |*task| task.await(io) catch {};
        }
        for (&tasks) |*task| {
            task.* = try io.concurrent(Pool.readOne, .{&reader});
            started += 1;
        }
        try pool.full.waitTimeout(io, .{ .duration = .{ .raw = .fromSeconds(2), .clock = .awake } });
        const before = platform_time.monotonicNs();
        try probe.checkStorageBusy("last", "");
        try std.testing.expect(platform_time.monotonicNs() -| before >= 5 * std.time.ns_per_s);
        const observed = f.saturated.load(.acquire);
        try std.testing.expect(observed > 1);
        // Release only after a new point read actually observes saturation.
        // No primaryAvailable notification follows. Retrying must suffice.
        f.release_on_retry.store(true, .release);
        try probe.check("?consistency=stale", false);
        try std.testing.expect(f.saturated.load(.acquire) > observed);
        try std.testing.expect(f.release_borrowers.isSet());
        while (started != 0) {
            started -= 1;
            try tasks[started].await(io);
        }
        try probe.check("", false);
        try std.testing.expect(!f.done.isSet() and !f.expired.load(.acquire));
    }
    // The retained start served the document once before both read modes
    // failed about five seconds later. Keep dense open paused across that window.
    const probe_until = platform_time.monotonicNs() + 6 * std.time.ns_per_s;
    while (platform_time.monotonicNs() < probe_until) {
        try std.Io.sleep(io, .fromMilliseconds(500), .awake);
        try probe.check("", false);
        try probe.check("?consistency=stale", false);
        try std.testing.expectEqual(@as(usize, 0), try f.reportedGroups(&cache, routed.source()));
        try std.testing.expect(!f.expired.load(.acquire));
    }
    // Keep the original API keys and primary reader across a policy revision.
    try probe.setEastVisible(false);
    try probe.checkPolicy("", false, false);
    try probe.checkPolicy("?consistency=stale", false, false);
    try probe.setEastVisible(true);
    try probe.check("", false);
    try probe.check("?consistency=stale", false);
    f.proof_available = false;
    const previous_calls = f.proof_calls;
    try probe.check("", true);
    try std.testing.expect(f.proof_calls >= previous_calls + 6);
    const failed_calls = f.proof_calls;
    try probe.check("?consistency=stale", false);
    try std.testing.expectEqual(failed_calls, f.proof_calls);
    try std.testing.expectError(error.ReadIndexTimeout, Source.lookupGroupLocal(&reader, a, 2, "docs", "absent", .{}, .read_index));
    try std.testing.expectEqual(@as(usize, 0), try f.reportedGroups(&cache, routed.source()));
    try std.testing.expect(!f.expired.load(.acquire));
    f.proof_available = true;
    if (publish_restore) {
        const replica = try metadata_domain.groupDbPathFromReplicaRoot(a, root, 4);
        defer a.free(replica);
        const snapshot = try @import("../data/storage/shard_state_store.zig").encodeGroupStateSnapshot(a, .{ .start = "", .end = "" }, &.{
            .{ .key = "last", .value = "{\"tenant\":\"west\",\"title\":\"restored\"}" },
            .{ .key = "other", .value = "{\"tenant\":\"east\",\"title\":\"restored\"}" },
        }, &.{});
        defer a.free(snapshot);
        {
            const source = reader.snapshotSource();
            // A separate root may publish, but replacing this very root
            // must still wait for the in-progress open and all borrowed reads.
            try std.testing.expectError(error.StorageBusy, source.beginPublication(.{
                .io = io,
                .group_id = 2,
                .table_name = "docs",
                .drain_timeout_ns = 0,
            }));
            var staged = try source.prepare(.{
                .path = replica,
                .table_name = "docs",
                .group_id = 4,
                .lsm_root_generation = 0,
                .identity = .{ .table_id = 1, .shard_id = 2, .range_id = 3 },
                .schema_json = Fixture.tables[0].schema_json,
                .indexes_json = Fixture.tables[0].indexes_json,
                .encoded_snapshot = snapshot,
            });
            defer staged.deinit();
            var publication = try source.beginPublication(.{ .io = io, .group_id = 4, .table_name = "docs" });
            defer publication.deinit();
            try staged.promote();
            try std.testing.expect(!try staged.publishPrepared());
            try staged.commit();
        }
        // Model the catalog publication only after the restored primary is durable.
        // The original owner remains open at the old route on the same logical range.
        const prior = try table_catalog.routedGroupIdSnapshotUntil(a, catalog, "docs", 2, null);
        const old_fence: metadata_api.CatalogRouteFence = .{
            .metadata_group_id = prior.metadata_group_id,
            .metadata_incarnation = prior.metadata_incarnation,
            .catalog_revision = prior.catalog_revision,
            .table_id = 1,
            .topology_epoch = prior.topology_epoch,
            .route = prior.route.?,
        };
        f.published.store(true, .release);
        try std.testing.expectError(error.TopologyChanged, Source.lookupGroupLocalRouted(&reader, a, old_fence, 2, "docs", "last", .{}, .stale));
        for (0..3) |_| {
            try probe.checkPrimary("", false, true, true);
            try probe.checkPrimary("?consistency=stale", false, true, true);
        }
        f.proof_available = false;
        try probe.checkPrimary("", true, true, true);
        try probe.checkPrimary("?consistency=stale", false, true, true);
        try std.testing.expect(!f.expired.load(.acquire));
        return;
    }
    f.done.set(io);
    // The periodic publisher can decline a busy DB observation. Exercise its
    // normal retry after releasing recovery, with no lease held between turns.
    const report_deadline = platform_time.monotonicNs() + 5 * std.time.ns_per_s;
    while (true) {
        Source.publishRuntimeStatuses(&reader);
        if (try f.reportedGroups(&cache, routed.source()) == 1) break;
        if (platform_time.monotonicNs() >= report_deadline) return error.RecoveredGroupDidNotReport;
        try std.Io.sleep(io, .fromMilliseconds(5), .awake);
    }
    try probe.check("", false);
    try probe.check("?consistency=stale", false);
    try std.testing.expectEqualStrings("{\"tenant\":\"east\",\"title\":\"ack\"}", doc.json);
}

test "query joins cold owner recovery while a warm shard serves and releases" {
    const Source = ProvisionedKernelOwnerSource;
    const io = std.testing.io;
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const a_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/a", .{tmp.sub_path});
    defer alloc.free(a_path);
    const b_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/b", .{tmp.sub_path});
    defer alloc.free(b_path);
    var source = Source.init(alloc, a_path, table_catalog.emptyCatalogSource(), read_gate.alreadyReadSafeBarrier());
    defer source.deinit();
    const Fixture = struct {
        entered: std.Io.Event = .unset,
        proceed: std.Io.Event = .unset,
        opens: std.atomic.Value(usize) = .init(0),
        expired: std.atomic.Value(bool) = .init(false),

        fn pause(ptr: *anyopaque, group: u64) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (group != 2) return;
            _ = self.opens.fetchAdd(1, .monotonic);
            self.entered.set(std.testing.io);
            self.proceed.waitTimeout(std.testing.io, .{ .duration = .{ .raw = .fromSeconds(10), .clock = .awake } }) catch self.expired.store(true, .release);
        }

        fn query(src: *Source, group: u64, path: []const u8, document: bool) anyerror!void {
            const desc: descriptor_contract.Descriptor = .{
                .lsm_root_generation = table_reads.backend_current_root_generation,
                .identity = .{ .table_id = group, .shard_id = group, .range_id = group },
            };
            // Exercise both ordinary query execution and the shared admission
            // used for distributed text statistics and aggregation partials.
            const controls: Source.ReadControls = if (document) .forLookup(.{}) else if (group == 1) .{ .recovery = .reuse_warm } else .forQuery(.{});
            var lease = try src.acquireDescriptorWithMode(group, "docs", path, desc, false, .resident, controls);
            defer lease.deinit();
            var child = lease.cloneRead();
            defer child.deinit();
            if (document) {
                if (child.owner().lookupJson("docs", "{\"key\":\"missing\"}")) |value| {
                    var response = value;
                    response.deinit();
                } else |err| if (err != error.NotFound) return err;
                return;
            }
            var response = try child.owner().queryJson("docs", "{\"query\":{\"match_all\":{}},\"limit\":1}");
            defer response.deinit();
        }
    };
    try Fixture.query(&source, 1, a_path, false);
    const warm_descriptor: descriptor_contract.Descriptor = .{
        .lsm_root_generation = table_reads.backend_current_root_generation,
        .identity = .{ .table_id = 1, .shard_id = 1, .range_id = 1 },
    };
    var inspection = try source.acquireDescriptorWithMode(1, "docs", a_path, warm_descriptor, true, .resident, .{});
    defer inspection.deinit();
    const c_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/c", .{tmp.sub_path});
    defer alloc.free(c_path);
    var transient = try source.acquireDescriptorWithMode(3, "docs", c_path, .{
        .lsm_root_generation = table_reads.backend_current_root_generation,
        .identity = .{ .table_id = 3, .shard_id = 3, .range_id = 3 },
    }, true, .transient, .{});
    defer transient.deinit();
    transient.requestTransientRetirement();
    var gate: Fixture = .{};
    source.test_apply_control_hooks = .{ .ptr = &gate, .in_recovery = Fixture.pause };
    defer source.test_apply_control_hooks = null;
    var first = try io.concurrent(Fixture.query, .{ &source, 2, b_path, false });
    defer {
        gate.proceed.set(io);
        first.await(io) catch {};
    }
    try gate.entered.waitTimeout(io, .{ .duration = .{ .raw = .fromSeconds(5), .clock = .awake } });
    // Final release drains C's physical owner while B is paused inside open.
    transient.deinit();
    try std.testing.expect(!gate.expired.load(.acquire));
    // The retained cold wave has eight callers. Hold the physical opener
    // until every other caller has joined, then release them together.
    var joiners: [7]std.Io.Future(anyerror!void) = undefined;
    var started: usize = 0;
    defer {
        gate.proceed.set(io);
        for (joiners[0..started]) |*reader| reader.await(io) catch {};
    }
    for (&joiners, 0..) |*reader, index| {
        reader.* = try io.concurrent(Fixture.query, .{ &source, 2, b_path, index == 0 });
        started += 1;
    }
    const deadline = platform_time.monotonicNs() + 5 * std.time.ns_per_s;
    while (true) {
        Source.lock(&source.cold_open.mutex);
        const joined = source.cold_open.pending_rechecks;
        source.cold_open.mutex.unlock();
        if (joined == joiners.len) break;
        if (platform_time.monotonicNs() >= deadline) return error.ColdReaderDidNotJoin;
        try io.sleep(.fromMilliseconds(1), .awake);
    }
    // The inspection still excludes the warm query during configuration.
    // It can publish completion and downgrade its pin before the other
    // shard's physical open returns. Release the inspection after querying.
    try std.testing.expectError(error.StorageKernelOwnerTransitionRequired, source.acquireDescriptorOnce(1, "docs", a_path, warm_descriptor, .shared, .resident, .forQuery(.{})));
    source.noteWholeCatalogReconciled(inspection.entry, null, .complete);
    inspection.retain();
    inspection.requestTransientRetirement();
    inspection.downgrade();
    try Fixture.query(&source, 1, a_path, false);
    inspection.deinit();
    // A's initial attempt saw a busy cold slot. A has since become warm,
    // and B now owns the slot before the retry registers a waiter.
    var retry = try source.acquireDescriptorAfterTransition(1, "docs", a_path, .{
        .lsm_root_generation = table_reads.backend_current_root_generation,
        .identity = .{ .table_id = 1, .shard_id = 1, .range_id = 1 },
    }, false, .resident, .forQuery(.{}), error.StorageKernelColdSlotBusy);
    retry.deinit();
    try std.testing.expect(!gate.expired.load(.acquire));
    gate.proceed.set(io);
    try first.await(io);
    for (&joiners) |*reader| try reader.await(io);
    try std.testing.expectEqual(@as(usize, 1), gate.opens.load(.acquire));
    try std.testing.expectEqual(@as(usize, 2), source.ownerCountForTest());
}

test "query joins cold owner recovery without waiting for an unrelated shard's startup inspection" {
    const Source = ProvisionedKernelOwnerSource;
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const bg_path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/replacement", .{tmp.sub_path});
    defer a.free(bg_path);
    const fg_path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/serving", .{tmp.sub_path});
    defer a.free(fg_path);
    var source = Source.init(a, bg_path, table_catalog.emptyCatalogSource(), read_gate.alreadyReadSafeBarrier());
    defer source.deinit();

    const Fixture = ColdOwnerOverlapFixture;
    var transient = try source.acquireDescriptorOnce(1, "docs", fg_path, Fixture.descriptor(1), .shared, .transient, .{});
    defer transient.deinit();
    transient.requestTransientRetirement();
    var gate: Fixture = .{};
    source.test_apply_control_hooks = .{ .ptr = &gate, .in_recovery = Fixture.pause, .before_close = Fixture.pauseClose };
    defer source.test_apply_control_hooks = null;
    var bg = try io.concurrent(Fixture.inspect, .{ &source, bg_path });
    defer {
        gate.resume_close.set(io);
        gate.resume_open.set(io);
        bg.await(io) catch {};
    }
    try gate.entered.waitTimeout(io, .{ .duration = .{ .raw = .fromSeconds(5), .clock = .awake } });
    try std.testing.expectError(error.StorageKernelColdSlotBusy, source.acquireDescriptorOnce(2, "docs", bg_path, Fixture.descriptor(2), .shared, .resident, .forQuery(.{})));
    try std.testing.expectError(error.StorageKernelColdSlotBusy, source.acquireDescriptorOnce(3, "docs", bg_path, Fixture.descriptor(3), .shared, .resident, .forQuery(.{})));
    // A transient serving owner starts closing while a different root is opening.
    // Completing the close must let the serving root reopen before inspection ends.
    {
        var closing = try io.concurrent(Fixture.release, .{&transient});
        defer {
            gate.resume_close.set(io);
            closing.await(io);
        }
        try gate.closing.waitTimeout(io, .{ .duration = .{ .raw = .fromSeconds(5), .clock = .awake } });
        try std.testing.expectError(error.StorageKernelOwnerTransitionRequired, source.acquireDescriptorOnce(1, "docs", fg_path, Fixture.descriptor(1), .shared, .resident, .forQuery(.{})));
    }
    var fg = try source.acquireDescriptorOnce(1, "docs", fg_path, Fixture.descriptor(1), .shared, .resident, .forQuery(.{}));
    defer fg.deinit();
    var response = try fg.owner().queryJson("docs", "{\"query\":{\"match_all\":{}},\"limit\":1}");
    defer response.deinit();
    gate.resume_open.set(io);
    try bg.await(io);
}

const ColdOwnerOverlapFixture = struct {
    const Source = ProvisionedKernelOwnerSource;
    entered: std.Io.Event = .unset,
    resume_open: std.Io.Event = .unset,
    finished_close: std.Io.Event = .unset,
    closing: std.Io.Event = .unset,
    resume_close: std.Io.Event = .unset,
    fn pauseClose(ptr: *anyopaque) void {
        const f: *@This() = @ptrCast(@alignCast(ptr));
        f.closing.set(std.testing.io);
        f.resume_close.waitUncancelable(std.testing.io);
    }
    fn release(lease: *Source.Lease) void {
        lease.deinit();
    }
    fn pause(ptr: *anyopaque, group: u64) void {
        if (group != 2) return;
        const f: *@This() = @ptrCast(@alignCast(ptr));
        f.entered.set(std.testing.io);
        f.resume_open.waitUncancelable(std.testing.io);
    }
    fn descriptor(group: u64) descriptor_contract.Descriptor {
        return .{ .lsm_root_generation = table_reads.backend_current_root_generation, .identity = .{ .table_id = group, .shard_id = group, .range_id = group } };
    }
    fn retireStale(self: *@This(), src: *Source, path: []const u8) !void {
        defer self.finished_close.set(std.testing.io);
        var next = descriptor(1);
        next.identity.range_id += 1;
        try std.testing.expectError(error.StorageKernelOwnerTransitionRequired, src.acquireDescriptorOnce(1, "docs", path, next, .shared, .resident, .forQuery(.{})));
    }
    fn inspect(src: *Source, path: []const u8) !void {
        var lease = try src.acquireDescriptorOnce(2, "docs", path, descriptor(2), .shared, .transient, .{ .startup_shared_open = true, .allow_deferred_catalog = true });
        defer lease.deinit();
    }
};

test "startup reconciliation keeps an admitted busy owner for the next read and idle retirement" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try tmp.dir.realPathFileAlloc(std.testing.io, ".", a);
    defer a.free(path);
    var source = ProvisionedKernelOwnerSource.init(a, path, table_catalog.emptyCatalogSource(), read_gate.alreadyReadSafeBarrier());
    defer source.deinit();
    const descriptor = ColdOwnerOverlapFixture.descriptor(1);
    var pin = try source.acquireDescriptorOnce(1, "docs", path, descriptor, .exclusive_if_idle, .transient, .{});
    defer pin.deinit();
    try std.testing.expect(pin.exclusive);
    var ack = try pin.owner().batchJson("docs", "{\"inserts\":{\"marker\":{\"page\":\"persisted-page\"}},\"sync_level\":\"write\"}");
    ack.deinit();
    const original = pin.entry;
    pin.releaseStartupPreparation(true, .busy);
    try std.testing.expectEqual(@as(usize, 1), source.ownerCountForTest());
    var next = try source.acquireDescriptorOnce(1, "docs", path, descriptor, .shared, .transient, .forLookup(.{}));
    defer next.deinit();
    try std.testing.expect(next.entry == original);
    try std.testing.expect(!next.entry.resident);
    var found = try next.owner().lookupJson("docs", "{\"key\":\"marker\",\"include_all_fields\":true}");
    defer found.deinit();
    try std.testing.expect(std.mem.indexOf(u8, found.bytes(), "persisted-page") != null);
    // A successful retry used to request physical close here. Leave
    // the same owner available through the next foreground lookup.
    try std.testing.expect(next.finishIdleInspection(true));
    next.deinit();
    try std.testing.expectEqual(@as(usize, 1), source.ownerCountForTest());
    var foreground = try source.acquireDescriptorOnce(1, "docs", path, descriptor, .shared, .transient, .forLookup(.{}));
    defer foreground.deinit();
    try std.testing.expect(foreground.entry == original);
    var after = try foreground.owner().lookupJson("docs", "{\"key\":\"marker\",\"include_all_fields\":true}");
    defer after.deinit();
    try std.testing.expect(std.mem.indexOf(u8, after.bytes(), "persisted-page") != null);
    try std.testing.expect(!foreground.finishIdleInspection(true));
    foreground.deinit();
    try std.testing.expectEqual(@as(usize, 0), source.ownerCountForTest());
    // Control: replay the former unpromoted-busy disposition against the
    // same root. Hold physical close where storage would drain workers.
    {
        const io = std.testing.io;
        var gate: ColdOwnerOverlapFixture = .{};
        source.test_apply_control_hooks = .{ .ptr = &gate, .before_close = ColdOwnerOverlapFixture.pauseClose };
        defer {
            gate.resume_close.set(io);
            source.test_apply_control_hooks = null;
        }
        var old = try source.acquireDescriptorOnce(1, "docs", path, descriptor, .shared, .transient, .{});
        defer old.deinit();
        var last = try source.acquireDescriptorOnce(1, "docs", path, descriptor, .shared, .transient, .forLookup(.{}));
        // Always unblock the closer, even when spawning its worker fails.
        defer {
            gate.resume_close.set(io);
            last.deinit();
        }
        old.releaseStartupPreparation(true, .busy);
        var closing = try io.concurrent(ColdOwnerOverlapFixture.release, .{&last});
        defer {
            gate.resume_close.set(io);
            closing.await(io);
        }
        try gate.closing.waitTimeout(io, .{ .duration = .{ .raw = .fromSeconds(2), .clock = .awake } });
        // A lone read now exhausts the real owner transition budget.
        const start = platform_time.monotonicNs();
        var point: ProvisionedKernelOwnerSource.OpeningPointRequest = .{ .json = "{}", .consistency = .stale };
        var controls = ProvisionedKernelOwnerSource.ReadControls.forLookup(.{});
        controls.point_request = &point;
        try std.testing.expectError(error.StorageBusy, source.acquireDescriptorWithMode(
            1,
            "docs",
            path,
            descriptor,
            false,
            .resident,
            controls,
        ));
        try std.testing.expect(point.closing > 1 and point.transient_reads == 0 and point.saturated == 0);
        try std.testing.expect(platform_time.monotonicNs() -| start >= 5 * std.time.ns_per_s);
    }
    try std.testing.expectEqual(@as(usize, 0), source.ownerCountForTest());

    // A transient peer prevents promotion. The last peer's departure used
    // to close the primary, synchronously draining its background work.
    var inspection = try source.acquireDescriptorOnce(1, "docs", path, descriptor, .shared, .transient, .{});
    defer inspection.deinit();
    var peer = try source.acquireDescriptorOnce(1, "docs", path, descriptor, .shared, .transient, .forLookup(.{}));
    defer peer.deinit();
    var loaded: ProvisionedKernelOwnerSource.LoadedDescriptor = .{
        .path = @constCast(path),
        .generation = inspection.entry.generation,
        .identity = inspection.entry.identity,
        .schema_json = inspection.entry.schema_json,
        .indexes_json = inspection.entry.indexes_json,
    };
    var publication: ProvisionedKernelOwnerSource.StartupOwnerPublication = .{
        .source = &source,
        .group = 1,
        .table = "docs",
        .descriptor = &loaded,
        .options = .{},
        .trace_id = null,
    };
    try std.testing.expectEqualStrings("other_owner_leases", publication.tryPromote(&inspection).?);
    try std.testing.expect(publication.reader_conflict);
    const held = inspection.entry;
    inspection.releaseStartupPreparation(true, if (publication.reader_conflict) .reader_conflict else .busy);
    peer.deinit();
    try std.testing.expectEqual(@as(usize, 1), source.ownerCountForTest());
    var fresh = source.tryPinStartupOwner(1, "docs", descriptor) orelse return error.PrimaryRetiredDuringRetry;
    defer fresh.deinit();
    try std.testing.expect(fresh.entry == held and !fresh.entry.resident);
    var verified = try fresh.owner().lookupJson("docs", "{\"key\":\"marker\",\"include_all_fields\":true}");
    defer verified.deinit();
    try std.testing.expect(std.mem.indexOf(u8, verified.bytes(), "persisted-page") != null);
    var second = try source.acquireDescriptorOnce(1, "docs", path, descriptor, .shared, .transient, .forLookup(.{}));
    defer second.deinit();
    // Even with another reader present, a generation change wins.
    loaded.generation +%= 1;
    try std.testing.expectEqualStrings("owner_descriptor", publication.tryPromote(&fresh).?);
    try std.testing.expect(!publication.reader_conflict and !fresh.exclusive);
    second.deinit();
    loaded.generation = fresh.entry.generation;
    try std.testing.expect(publication.tryPromote(&fresh) == null);
    try std.testing.expect(fresh.exclusive);
    fresh.requestTransientRetirement();
    fresh.deinit();
    try std.testing.expectEqual(@as(usize, 0), source.ownerCountForTest());

    // An unpromoted candidate cannot be carried across a failed publication
    // fence. An admitted reconciliation error must also retire the new owner.
    var stale = try source.acquireDescriptorOnce(1, "docs", path, descriptor, .shared, .transient, .{});
    stale.releaseStartupPreparation(true, .busy);
    try std.testing.expectEqual(@as(usize, 0), source.ownerCountForTest());
    var failed = try source.acquireDescriptorOnce(1, "docs", path, descriptor, .exclusive_if_idle, .transient, .{});
    failed.releaseStartupPreparation(true, .abandon);
    try std.testing.expectEqual(@as(usize, 0), source.ownerCountForTest());
}

test "query joins cold owner recovery after stale descriptor close during peer open" {
    const Source = ProvisionedKernelOwnerSource;
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const bg_path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/replacement", .{tmp.sub_path});
    defer a.free(bg_path);
    const fg_path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/serving", .{tmp.sub_path});
    defer a.free(fg_path);
    var source = Source.init(a, bg_path, table_catalog.emptyCatalogSource(), read_gate.alreadyReadSafeBarrier());
    defer source.deinit();

    const Fixture = ColdOwnerOverlapFixture;
    var seed = try source.acquireDescriptorOnce(1, "docs", fg_path, Fixture.descriptor(1), .shared, .resident, .{});
    seed.deinit();
    var gate: Fixture = .{};
    source.test_apply_control_hooks = .{ .ptr = &gate, .in_recovery = Fixture.pause, .before_close = Fixture.pauseClose };
    defer source.test_apply_control_hooks = null;
    var retirement = try io.concurrent(Fixture.retireStale, .{ &gate, &source, fg_path });
    defer {
        gate.resume_close.set(io);
        retirement.await(io) catch {};
    }
    const timeout: std.Io.Timeout = .{ .duration = .{ .raw = .fromSeconds(5), .clock = .awake } };
    try gate.closing.waitTimeout(io, timeout);
    var inspection = try io.concurrent(Fixture.inspect, .{ &source, bg_path });
    defer {
        gate.resume_open.set(io);
        inspection.await(io) catch {};
    }
    try gate.entered.waitTimeout(io, timeout);
    gate.resume_close.set(io);
    try gate.finished_close.waitTimeout(io, timeout);
    try retirement.await(io);
    gate.resume_open.set(io);
    try inspection.await(io);
}

test "query joins cold owner recovery and rechecks admission on wake" {
    const Source = ProvisionedKernelOwnerSource;
    const Job = struct {
        fn observe(ptr: *const anyopaque) bool {
            const checks: *std.atomic.Value(usize) = @ptrCast(@alignCast(@constCast(ptr)));
            _ = checks.fetchAdd(1, .release);
            return false;
        }
        fn run(source: *Source, checks: *std.atomic.Value(usize)) !void {
            const descriptor: descriptor_contract.Descriptor = .{
                .lsm_root_generation = 2,
                .identity = .{ .table_id = 1, .shard_id = 1, .range_id = 1 },
            };
            var lease = try source.acquireDescriptorWithMode(7, "docs", "unused", descriptor, false, .resident, .{
                .recovery = .join,
                .cancellation = .{ .ptr = checks, .is_cancelled_fn = observe },
                .execution_deadline_ns = platform_time.monotonicNs() +| 15 * std.time.ns_per_s,
            });
            defer lease.deinit();
            return error.UnexpectedAdmission;
        }
    };
    const io = std.testing.io;
    var source = Source.init(std.testing.allocator, "unused", undefined, read_gate.alreadyReadSafeBarrier());
    defer source.deinit();
    Source.lock(&source.mutex);
    source.cold_open.begin(7);
    var checks = std.atomic.Value(usize).init(0);
    var job = io.concurrent(Job.run, .{ &source, &checks }) catch |err| {
        source.cold_open.finish(7);
        source.mutex.unlock();
        return err;
    };
    const deadline = platform_time.monotonicNs() +| 5 * std.time.ns_per_s;
    const subscribed = while (platform_time.monotonicNs() < deadline) {
        Source.lock(&source.cold_open.mutex);
        const registered = source.cold_open.waiters.first != null;
        source.cold_open.mutex.unlock();
        if (registered) break true;
        io.sleep(.fromMilliseconds(1), .awake) catch break false;
    } else false;
    // Quiescence wins even though recovery finished. A wake cannot grant a
    // lease, bypass a fence, or return an unpublished handle.
    source.quiescing = true;
    source.cold_open.finish(7);
    // Hold the registry across several retries after the wake. The opener
    // still owns it, so none of those retries can consume the admission claim.
    const target = checks.load(.acquire) + 16;
    while (checks.load(.acquire) < target and platform_time.monotonicNs() < deadline)
        io.sleep(.fromMilliseconds(1), .awake) catch break;
    const retained = source.cold_open.hasPendingRechecks();
    source.mutex.unlock();
    try std.testing.expectError(error.Canceled, job.await(io));
    try std.testing.expect(subscribed);
    try std.testing.expect(checks.load(.acquire) >= target);
    try std.testing.expect(retained);
    try std.testing.expect(!source.cold_open.hasPendingRechecks());
}

test "query joins cold owner recovery with bounded cancellation and a foreground handoff" {
    const Source = ProvisionedKernelOwnerSource;
    const Open = Source.ColdOwnerOpen;
    var recovery: Open = .{};
    const io = std.testing.io;
    var waiter: Open.Waiter = .{ .io = io };
    try std.testing.expect(!recovery.subscribe(&waiter, 7));
    recovery.begin(7);
    try std.testing.expect(recovery.subscribe(&waiter, 7));
    var cancelled = std.atomic.Value(bool).init(true);
    try std.testing.expectError(error.Cancelled, Source.waitForColdOpen(&waiter, .{ .cancellation = .fromAtomic(&cancelled) }));
    recovery.unsubscribe(&waiter);
    try std.testing.expect(!recovery.hasPendingRechecks());
    try std.testing.expect(recovery.subscribe(&waiter, 7));
    try std.testing.expectError(error.Timeout, Source.waitForColdOpen(&waiter, .{ .execution_deadline_ns = platform_time.monotonicNs() + std.time.ns_per_ms }));
    recovery.finish(7);
    try Source.waitForColdOpen(&waiter, .{});
    // Completion preserves foreground priority until the admission retry.
    try std.testing.expect(recovery.hasPendingRechecks());
    recovery.unsubscribe(&waiter);
    try std.testing.expect(!recovery.hasPendingRechecks());
    try std.testing.expect(recovery.waiters.first == null);
}

test "query joins cold owner recovery before another shard can start a background open" {
    const Source = ProvisionedKernelOwnerSource;
    var source = Source.init(std.testing.allocator, "unused", undefined, read_gate.alreadyReadSafeBarrier());
    defer source.deinit();
    var waiter: Source.ColdOwnerOpen.Waiter = .{ .io = std.testing.io };
    source.cold_open.begin(7);
    try std.testing.expect(source.cold_open.subscribe(&waiter, 7));
    defer source.cold_open.unsubscribe(&waiter);
    source.cold_open.finish(7);
    const other: descriptor_contract.Descriptor = .{
        .lsm_root_generation = 2,
        .identity = .{ .table_id = 2, .shard_id = 2, .range_id = 2 },
    };
    try std.testing.expectError(error.StorageKernelOwnerTransitionRequired, source.acquireDescriptorOnce(
        8,
        "other",
        "unused",
        other,
        .exclusive_if_idle,
        .resident,
        .{},
    ));
    try std.testing.expectEqual(@as(usize, 0), source.entries.items.len);

    // Another foreground open can be joined with the same claim.
    source.cold_open.begin(7);
    try std.testing.expect(source.cold_open.subscribe(&waiter, 7));
    try std.testing.expect(!waiter.done.isSet());
    source.cold_open.finish(7);
    source.cold_open.unsubscribe(&waiter);
    try std.testing.expect(!source.cold_open.hasPendingRechecks());
}

test "distributed txn native lookup read-index rejects leader loss before storage execution" {
    const Barrier = struct {
        calls: usize = 0,
        fn wait(ptr: *anyopaque, _: u64, _: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            return error.NotLeader;
        }
    };
    var barrier: Barrier = .{};
    // The gate must fail before touching any owner/catalog/storage fields.
    var source: ProvisionedKernelOwnerSource = undefined;
    source.read_safety_barrier = .{ .ptr = &barrier, .vtable = &.{ .wait_read_safe = Barrier.wait } };
    const reader = source.readSource();
    try std.testing.expect(reader.strict_read_index_absence);
    try std.testing.expectError(error.NotLeader, reader.lookupGroupLocal(std.testing.allocator, 7, "rows", "missing", .{}, .read_index));
    try std.testing.expectEqual(@as(usize, 1), barrier.calls);
    try source.prepareLookupRead(7, "missing", .{}, .stale);
    try std.testing.expectEqual(@as(usize, 1), barrier.calls);
}

test "SQL retained native scan rejects leader loss without stale retry" {
    const Barrier = struct {
        calls: usize = 0,
        fn wait(ptr: *anyopaque, _: u64, _: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            return error.NotLeader;
        }
    };
    var barrier: Barrier = .{};
    var source: ProvisionedKernelOwnerSource = undefined;
    source.read_safety_barrier = .{ .ptr = &barrier, .vtable = &.{ .wait_read_safe = Barrier.wait } };
    try std.testing.expectError(error.NotLeader, source.prepareRetainedScanRead(7, "", "", .{}, .read_index));
    try std.testing.expectEqual(@as(usize, 1), barrier.calls);
    // Already-prepared local routing explicitly requests stale; only that
    // caller-provided consistency may omit an additional read-index barrier.
    try source.prepareRetainedScanRead(7, "", "", .{}, .stale);
    try std.testing.expectEqual(@as(usize, 1), barrier.calls);
}

test "source owner deadlines normalize executor clock epochs without extending budgets" {
    const FakeClock = struct {
        fn now(raw: ?*anyopaque, _: std.Io.Clock) std.Io.Timestamp {
            const value: *const u64 = @ptrCast(@alignCast(raw.?));
            return .{ .nanoseconds = value.* };
        }
    };
    var clock_now: u64 = 10;
    var vtable = std.testing.io.vtable.*;
    vtable.now = FakeClock.now;
    const io: std.Io = .{ .userdata = &clock_now, .vtable = &vtable };
    const context: request_operation.RequestContext = .{ .deadline_ns = 10 + std.time.ns_per_s, .deadline_io = @import("antfly_runtime_abi").io_abi.Borrow.init(&io) };
    const before = platform_time.monotonicNs();
    const normalized = try platformDeadlineContext(context);
    const after = platform_time.monotonicNs();
    try std.testing.expect(normalized.deadline_io == null);
    try std.testing.expect(normalized.deadline_ns.? >= before + std.time.ns_per_s);
    try std.testing.expect(normalized.deadline_ns.? <= after + std.time.ns_per_s);
    try normalized.ensureActive();
    clock_now = context.deadline_ns.?;
    try std.testing.expectError(error.DeadlineExceeded, platformDeadlineContext(context));
    try std.testing.expect((try platformDeadlineContext(.{})).deadline_ns == null);
    const native_context: request_operation.RequestContext = .{ .deadline_ns = after + std.time.ns_per_s };
    try std.testing.expectEqual(native_context.deadline_ns, (try platformDeadlineContext(native_context)).deadline_ns);
}

test "source owner routed admission preserves the fence clock" {
    const Fixture = struct {
        now: u64,
        io: std.Io = undefined,
        calls: usize = 0,
        fn clock(raw: ?*anyopaque, _: std.Io.Clock) std.Io.Timestamp {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            return .{ .nanoseconds = self.now };
        }
        fn resolve(raw: *anyopaque, _: std.mem.Allocator, _: []const u8, _: table_catalog.RouteQuery, deadline: ?u64) !table_catalog.RouteResult {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try table_catalog.RoutingBudget.initIo(deadline, self.io).checkpoint();
            try std.testing.expectEqual(self.now + std.time.ns_per_s, deadline.?);
            self.calls += 1;
            return .not_found;
        }
        fn admin(_: *anyopaque) !metadata_api.AdminSnapshot {
            return error.TestUnexpectedResult;
        }
        fn free(_: *anyopaque, _: *metadata_api.AdminSnapshot) void {}
    };
    var vtable = std.testing.io.vtable.*;
    vtable.now = Fixture.clock;
    var request: Fixture = .{ .now = 10 };
    request.io = .{ .userdata = &request, .vtable = &vtable };
    var catalog: Fixture = .{ .now = 1000 * std.time.ns_per_s };
    catalog.io = .{ .userdata = &catalog, .vtable = &vtable };
    var source: ProvisionedKernelOwnerSource = undefined;
    source.catalog = .{ .ptr = &catalog, .io = @import("antfly_runtime_abi").io_abi.Borrow.init(&catalog.io), .vtable = &.{ .admin_snapshot = Fixture.admin, .free_admin_snapshot = Fixture.free, .validate_route = Fixture.resolve } };
    const fence: metadata_api.CatalogRouteFence = .{
        .metadata_group_id = 1,
        .catalog_revision = 1,
        .table_id = 1,
        .topology_epoch = 1,
        .route = .{ .group_id = 2, .range_id = 2, .identity_namespace = .{ .table_id = 1, .shard_id = 2, .range_id = 2 } },
        .admission_deadline_ns = request.now + std.time.ns_per_s,
        .admission_deadline_io = @import("antfly_runtime_abi").io_abi.Borrow.init(&request.io),
    };
    try std.testing.expectError(error.TopologyChanged, source.validateRoutedRead(std.testing.allocator, fence, 2, "rows"));
    try std.testing.expectEqual(@as(usize, 1), catalog.calls);
    try std.testing.expectError(error.TopologyChanged, ProvisionedKernelOwnerSource.openStatementSnapshotRouted(&source, std.testing.allocator, fence, 2, "rows", .read_index, null, fence.admission_deadline_ns));
    try std.testing.expectEqual(@as(usize, 2), catalog.calls);
    request.now = fence.admission_deadline_ns.?;
    try std.testing.expectError(error.CatalogRoutingSnapshotTimeout, source.validateRoutedRead(std.testing.allocator, fence, 2, "rows"));
    try std.testing.expectEqual(@as(usize, 2), catalog.calls);
}

test "source owner lookup and descriptor admission preserve one cancellable catalog budget" {
    const Fixture = struct {
        request_now: u64 = 10,
        catalog_now: u64 = 1000 * std.time.ns_per_s,
        canceled: std.atomic.Value(bool) = .init(false),
        mode: enum { confirm, cancel, expire } = .confirm,
        captures: usize = 0,
        confirmations: usize = 0,
        fn now(ptr: ?*anyopaque, _: std.Io.Clock) std.Io.Timestamp {
            const value: *const u64 = @ptrCast(@alignCast(ptr.?));
            return .{ .nanoseconds = value.* };
        }
        fn capture(ptr: *anyopaque, _: []const u8, deadline: ?u64) !metadata_api.CatalogRoutingSnapshot {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqual(@as(?u64, 1001 * std.time.ns_per_s), deadline);
            self.captures += 1;
            const elapsed: u64 = if (self.mode == .expire) std.time.ns_per_s else 250 * std.time.ns_per_ms;
            self.request_now += elapsed;
            self.catalog_now += elapsed;
            if (self.mode == .cancel) self.canceled.store(true, .release);
            return .{ .metadata_group_id = 1, .catalog_revision = 1, .tables = &.{}, .ranges = &.{} };
        }
        fn confirm(ptr: *anyopaque, _: []const u8, deadline: ?u64) !metadata_api.CatalogRoutingSnapshot {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            // The eventual miss used 250 ms. Confirmation keeps the original
            // absolute deadline, rather than receiving a fresh second.
            try std.testing.expectEqual(@as(?u64, 1001 * std.time.ns_per_s), deadline);
            self.confirmations += 1;
            return error.DescriptorProbeComplete;
        }
        fn freeRouting(_: *anyopaque, _: *metadata_api.CatalogRoutingSnapshot) void {}
        fn admin(_: *anyopaque) !metadata_api.AdminSnapshot {
            return error.UnbudgetedDescriptorFallback;
        }
        fn free(_: *anyopaque, _: *metadata_api.AdminSnapshot) void {}
    };
    var vtable = std.testing.io.vtable.*;
    vtable.now = Fixture.now;
    for ([_]@FieldType(Fixture, "mode"){ .confirm, .cancel, .expire }) |mode| {
        for ([_]bool{ false, true }) |lookup| {
            var fixture: Fixture = .{ .mode = mode };
            const request_io: std.Io = .{ .userdata = &fixture.request_now, .vtable = &vtable };
            const catalog_io: std.Io = .{ .userdata = &fixture.catalog_now, .vtable = &vtable };
            var source = ProvisionedKernelOwnerSource.init(std.testing.allocator, "unused", .{ .ptr = &fixture, .io = @import("antfly_runtime_abi").io_abi.Borrow.init(&catalog_io), .vtable = &.{ .admin_snapshot = Fixture.admin, .free_admin_snapshot = Fixture.free, .table_routing_snapshot = Fixture.capture, .linearizable_table_routing_snapshot = Fixture.confirm, .free_routing_snapshot = Fixture.freeRouting } }, read_gate.alreadyReadSafeBarrier());
            const opts: db_types.LookupOptions = .{ .execution_deadline_ns = fixture.request_now + std.time.ns_per_s, .execution_io = @import("antfly_runtime_abi").io_abi.Borrow.init(&request_io), .cancellation = .fromAtomic(&fixture.canceled) };
            const expected: anyerror = switch (mode) {
                .confirm => error.StorageReadTemporarilyUnavailable,
                .cancel => error.Canceled,
                .expire => error.CatalogRoutingSnapshotTimeout,
            };
            if (lookup) {
                try std.testing.expectError(expected, ProvisionedKernelOwnerSource.lookupGroupLocal(&source, std.testing.allocator, 7, "rows", "a", opts, .stale));
            } else {
                try std.testing.expectError(expected, source.acquireWithControls(7, "rows", .from(opts)));
            }
            try std.testing.expectEqual(@as(usize, 1), fixture.captures);
            try std.testing.expectEqual(@as(usize, 0), fixture.confirmations);
        }
    }
}

test "source owner fenced descriptor disappearance is availability not absence" {
    const Fixture = struct {
        fn resolve(_: *anyopaque, alloc: std.mem.Allocator, _: []const u8, _: table_catalog.RouteQuery, _: ?u64) !table_catalog.RouteResult {
            const groups = try alloc.alloc(table_catalog.CatalogGroupRoute, 1);
            groups[0] = .{ .group_id = 7, .range_id = 7, .identity_namespace = .{ .table_id = 1, .shard_id = 7, .range_id = 7 } };
            return .{ .found = .{ .metadata_group_id = 1, .metadata_incarnation = null, .catalog_revision = 1, .table_id = 1, .topology_epoch = 1, .groups = groups } };
        }
        fn point(_: *anyopaque, _: []const u8, _: ?u64) !metadata_api.CatalogRoutingSnapshot {
            return .{ .metadata_group_id = 1, .catalog_revision = 1, .tables = &.{}, .ranges = &.{} };
        }
        fn freePoint(_: *anyopaque, _: *metadata_api.CatalogRoutingSnapshot) void {}
        fn admin(_: *anyopaque) !metadata_api.AdminSnapshot {
            return .{ .status = .{ .metadata_group_id = 1, .metrics = .{} }, .tables = &.{}, .ranges = &.{}, .stores = &.{}, .placement_intents = &.{}, .split_transitions = &.{}, .merge_transitions = &.{} };
        }
        fn free(_: *anyopaque, _: *metadata_api.AdminSnapshot) void {}
    };
    var fixture: u8 = 0;
    var source = ProvisionedKernelOwnerSource.init(std.testing.allocator, "unused", .{ .ptr = &fixture, .vtable = &.{ .admin_snapshot = Fixture.admin, .free_admin_snapshot = Fixture.free, .validate_route = Fixture.resolve } }, read_gate.alreadyReadSafeBarrier());
    const fence: metadata_api.CatalogRouteFence = .{ .metadata_group_id = 1, .catalog_revision = 1, .table_id = 1, .topology_epoch = 1, .route = .{ .group_id = 7, .range_id = 7, .identity_namespace = .{ .table_id = 1, .shard_id = 7, .range_id = 7 } } };
    // The authenticated public route exists. A later descriptor projection
    // cannot certify that its row is absent without admitting an owner.
    try std.testing.expectError(error.StorageReadTemporarilyUnavailable, ProvisionedKernelOwnerSource.lookupGroupLocalRouted(&source, std.testing.allocator, fence, 7, "rows", "a", .{}, .read_index));
    // An unfenced physical lookup still identifies a genuinely missing table.
    try std.testing.expectError(error.TableNotFound, ProvisionedKernelOwnerSource.lookupGroupLocal(&source, std.testing.allocator, 7, "rows", "a", .{}, .read_index));
    var point_vtable = source.catalog.vtable.*;
    point_vtable.table_routing_snapshot = Fixture.point;
    point_vtable.free_routing_snapshot = Fixture.freePoint;
    source.catalog.vtable = &point_vtable;
    try std.testing.expectError(error.StorageReadTemporarilyUnavailable, ProvisionedKernelOwnerSource.queryGroupLocalRouted(&source, std.testing.allocator, fence, 7, "rows", .{}, .stale));
}

pub const ProvisionedKernelOwnerSource = struct {
    alloc: std.mem.Allocator,
    replica_root_dir: []const u8,
    catalog: table_catalog.CatalogSource,
    read_safety_barrier: read_gate.ReadSafetyBarrier,
    /// Selected once by the hosting runtime before any owner is opened.
    online_source_authority: @import("antfly_local_sources").storage_db_online_source_contract.Authority = .raft,
    row_policy_authority_secret: ?[]const u8 = null,
    row_policy_authority_issuer: ?[]const u8 = null,
    group_visible_root_generation: ?table_reads.GroupVisibleRootGenerationSource = null,
    transaction_recovery_source: ?transaction_recovery_source.Source = null,
    restore_descriptor_recovery: ?RestoreDescriptorRecovery = null,
    document_child_range_dispatch_source: ?table_write_source.TableWriteSource = null,
    resolution_candidate_source: ?runtime_callbacks.CandidateSource = null,
    candidate_bridge: CandidateBridge = .{},
    coordinated_ttl: ?server_coordinated_ttl.Port = null,
    artifact_publications: ?@import("../storage/artifact_publication_dispatch.zig").Port = null,
    entity_sink: ?runtime_callbacks.EntitySink = null,
    runtime_status_cache: ?*runtime_status.TableRuntimeSnapshotCache = null,
    runtime_status_change_hook: ?table_writes.ProvisionedTableWriteSource.LocalChangeHook = null,
    native_migration_policy: ?runtime_callbacks.DenseNativeMigrationPolicySource = null,
    promotion_leadership_source: ?table_writes.PromotionLeadershipSource = null,
    replication_write_gate: ?replication_contract.WriteGate = null,
    hot_standby_async_mirror: ?replication_contract.AsyncEffectMirror = null,
    remote_content: ?*const scraping.RemoteContentConfig = null,
    remote_content_configured: bool = false,
    secret_store: ?*anyopaque = null,
    context: client.Context = .{},
    owns_context: bool = true,
    context_init_mutex: std.atomic.Mutex = .unlocked,
    mutex: OwnerRegistryMutex = .{},
    physical_catalogs: @import("owner_catalog_projection.zig").Cache = .{},
    cold_open: ColdOwnerOpen = .{},
    point_opens: [point_open_capacity]PointOpen = @splat(.{}),
    standalone_point_io: ?std.Io = null,
    quiescing: bool = false,
    entries: std.ArrayListUnmanaged(*Entry) = .empty,
    // Ordered removals can shift an unvisited owner behind a sweep cursor.
    maintenance_removals: u64 = 0,
    // Retain per-group admission watermarks across owner close/reopen gaps. Otherwise
    // a delayed pre-DDL descriptor can remove a newer index and its artifacts
    // without changing the schema version or physical root generation.
    catalog_observations: std.AutoHashMapUnmanaged(u64, metadata_api.CatalogRoutingChangeToken) = .empty,
    publications: std.ArrayListUnmanaged(*PendingPublication) = .empty,
    owner_cache_hits: std.atomic.Value(u64) = .init(0),
    owner_cache_misses: std.atomic.Value(u64) = .init(0),
    /// Only the control worker may open or close an owner on behalf of Raft
    /// apply. The bounded queue holds owned, exact committed descriptors.
    apply_control_io: ?std.Io = null,
    apply_control_future: ?std.Io.Future(void) = null,
    apply_control_started: std.atomic.Value(bool) = .init(false),
    apply_control_wake: std.Io.Event = .unset,
    apply_control_pending: std.ArrayListUnmanaged(*ApplyOpen) = .empty,
    apply_control_requests: std.HashMapUnmanaged(ApplyOpenKey, *ApplyOpen, ApplyOpenKey.Context, std.hash_map.default_max_load_percentage) = .empty,
    apply_control_active: ?*ApplyOpen = null,
    apply_control_stopping: bool = false,
    apply_ready_wake: ?ApplyReadyWake = null,
    apply_ready_wake_inflight: usize = 0,
    test_apply_control_hooks: ?ApplyControlTestHooks = null,

    const ApplyControlTestHooks = struct {
        in_recovery: ?*const fn (*anyopaque, u64) void = null,
        primary_available: ?*const fn (*anyopaque) void = null,
        before_kernel_query: ?*const fn (*anyopaque) anyerror!void = null,
        entered_inspection: ?*bool = null,
        primary_saturated: ?*const fn (*anyopaque) void = null,
        ptr: *anyopaque,
        before_open: ?*const fn (*anyopaque) void = null,
        before_close: ?*const fn (*anyopaque) void = null,
    };

    pub const ApplyReadyWake = struct {
        ptr: *anyopaque,
        notify_fn: *const fn (*anyopaque) void,

        fn notify(self: ApplyReadyWake) void {
            self.notify_fn(self.ptr);
        }
    };

    const apply_control_max_pending = 64;
    const ApplyOpenKey = struct {
        group_id: u64,
        table_name: []const u8,

        const Context = struct {
            pub fn hash(_: Context, key: ApplyOpenKey) u64 {
                return std.hash.Wyhash.hash(key.group_id, key.table_name);
            }

            pub fn eql(_: Context, a: ApplyOpenKey, b: ApplyOpenKey) bool {
                return a.group_id == b.group_id and std.mem.eql(u8, a.table_name, b.table_name);
            }
        };
    };

    const ApplyOpen = struct {
        group_id: u64,
        table_name: []u8,
        path: []u8,
        descriptor: descriptor_contract.Descriptor,
        entry: ?db_types.OrderedApplyReceipt = null,
        claimed: bool = false, // Protected by the owner registry mutex.
        projection_failure: ?anyerror = null, // Completed result, protected by the registry mutex.
        prepare_graph_indexes: bool = false,
        retry_delay_ms: u32 = 2,
        next_log_ns: u64 = 0,

        fn key(self: *const ApplyOpen) ApplyOpenKey {
            return .{ .group_id = self.group_id, .table_name = self.table_name };
        }

        fn init(alloc: std.mem.Allocator, replica_root_dir: []const u8, group_id: u64, table_name: []const u8, descriptor: descriptor_contract.Descriptor) !*ApplyOpen {
            const pending = try alloc.create(ApplyOpen);
            errdefer alloc.destroy(pending);
            const owned_name = try alloc.dupe(u8, table_name);
            errdefer alloc.free(owned_name);
            const owned_path = try std.fmt.allocPrint(alloc, "{s}/group-{d}/table-db", .{ replica_root_dir, group_id });
            errdefer alloc.free(owned_path);
            const schema = try alloc.dupe(u8, descriptor.schema_json);
            errdefer alloc.free(schema);
            const indexes = try alloc.dupe(u8, descriptor.indexes_json);
            errdefer alloc.free(indexes);
            const restore_bootstrap = try alloc.dupe(u8, descriptor.restore_bootstrap_json);
            errdefer alloc.free(restore_bootstrap);
            const child_bootstrap = try alloc.dupe(u8, descriptor.initial_child_bootstrap_json);
            errdefer alloc.free(child_bootstrap);
            const range = try descriptor_contract.cloneInitialRange(alloc, descriptor.initial_range);
            errdefer descriptor_contract.freeInitialRange(alloc, range);
            var restore = if (descriptor.restore) |identity| try identity.clone(alloc) else null;
            errdefer if (restore) |*identity| identity.deinit(alloc);
            pending.* = .{
                .group_id = group_id,
                .table_name = owned_name,
                .path = owned_path,
                .descriptor = .{
                    .lsm_root_generation = descriptor.lsm_root_generation,
                    .identity = descriptor.identity,
                    .schema_json = schema,
                    .indexes_json = indexes,
                    .restore_bootstrap_json = restore_bootstrap,
                    .initial_child_bootstrap_json = child_bootstrap,
                    .initial_range = range,
                    .restore_cancel_recovery = descriptor.restore_cancel_recovery,
                    .restore_ha_replay = descriptor.restore_ha_replay,
                    .table_storage = descriptor.table_storage,
                    .restore = restore,
                },
            };
            return pending;
        }

        pub fn deinit(self: *ApplyOpen, alloc: std.mem.Allocator) void {
            alloc.free(self.table_name);
            alloc.free(self.path);
            alloc.free(self.descriptor.schema_json);
            alloc.free(self.descriptor.indexes_json);
            alloc.free(self.descriptor.restore_bootstrap_json);
            alloc.free(self.descriptor.initial_child_bootstrap_json);
            descriptor_contract.freeInitialRange(alloc, self.descriptor.initial_range);
            if (self.descriptor.restore) |*identity| identity.deinit(alloc);
            alloc.destroy(self);
        }
    };

    const PendingPublication = struct {
        group_id: u64,
        table_name: []u8,
    };

    const Identity = descriptor_contract.Identity;

    pub const CacheStats = struct {
        hit_count: u64 = 0,
        miss_count: u64 = 0,
    };

    pub const LoadedDescriptor = struct {
        catalog_observation: ?metadata_api.CatalogRoutingChangeToken = null,
        path: []u8,
        schema_json: []u8,
        indexes_json: []u8,
        table_storage: ?@import("antfly_local_sources").common_table_storage.Settings = null,
        generation: u64,
        initial_range: ?db_types.ByteRange = null,
        identity: descriptor_contract.Identity,
        restore: ?@import("../storage/restore_identity.zig").Identity = null,
        initial_child_bootstrap_json: ?[]u8 = null,

        pub fn view(self: *const LoadedDescriptor) descriptor_contract.Descriptor {
            return .{
                .lsm_root_generation = self.generation,
                .identity = self.identity,
                .schema_json = self.schema_json,
                .indexes_json = self.indexes_json,
                .table_storage = self.table_storage,
                .initial_range = self.initial_range,
                .restore = self.restore,
                .initial_child_bootstrap_json = self.initial_child_bootstrap_json orelse "",
            };
        }

        fn readControls(self: *const LoadedDescriptor, base: ReadControls) ReadControls {
            var controls = base;
            controls.catalog_observation = self.catalog_observation;
            return controls;
        }

        pub fn deinit(self: *LoadedDescriptor, alloc: std.mem.Allocator) void {
            alloc.free(self.path);
            alloc.free(self.schema_json);
            alloc.free(self.indexes_json);
            descriptor_contract.freeInitialRange(alloc, self.initial_range);
            if (self.restore) |*identity| identity.deinit(alloc);
            if (self.initial_child_bootstrap_json) |value| alloc.free(value);
            self.* = undefined;
        }
    };

    const LeaseAdmission = enum { shared, exclusive, exclusive_if_idle };

    const Entry = struct {
        // A matching warm lease can prove a newer projection without a
        // reopen, even if removal and recreation coalesced to identical
        // descriptor bytes. Historical apply cannot advance this clock.
        fn observeInstalledCatalog(self: *Entry, controls: ReadControls) void {
            if (controls.historical_raft_apply or self.opened_for_historical_apply or self.catalog_deferred) return;
            const observation = controls.catalog_observation orelse return;
            if (observation.revision > @atomicLoad(u64, &self.artifact_catalog_revision, .monotonic))
                @atomicStore(u64, &self.artifact_catalog_revision, observation.revision, .release);
        }

        artifact_catalog_revision: u64 = 0,
        group_id: u64,
        table_name: []u8,
        generation: u64,
        identity: Identity,
        schema_json: []u8,
        indexes_json: []u8,
        // A prepared apply must remain resumable after cache replacement.
        apply_projection: ?@import("owner_catalog_projection.zig").Cache.Lease = null,
        apply_handoff_until_ns: std.atomic.Value(u64) = .init(0),
        restore_bootstrap_json: []u8,
        initial_child_bootstrap_json: []u8,
        initial_range: ?db_types.ByteRange = null,
        restore_cancel_recovery: bool = false,
        restore_ha_replay: bool = false,
        table_storage: ?@import("antfly_local_sources").common_table_storage.Settings = null,
        restore: ?@import("../storage/restore_identity.zig").Identity = null,
        owner: client.Owner,
        /// A Raft entry's pinned descriptor did not authorize current-catalog
        /// reconciliation. The next ordinary acquisition must reopen against
        /// the catalog, even when the descriptor bytes happen to match.
        opened_for_historical_apply: bool = false,
        graph_replay_indexes_prepared: bool = false,
        // Exact descriptor/target proof, owned by this physical generation.
        // Shared repair steps may reuse it until a structural follow-up is due.
        repair_target: ?[]u8 = null,
        repair_configuration: ?abi.ReconcileResult = null,
        repair_catalog: ?metadata_api.CatalogRoutingChangeToken = null,
        active_users: usize = 0,
        /// A source/dual FK fence permits exact topology control to reopen the
        /// durable owner, but forbids public reads until a whole-table catalog
        /// reconcile completes after the fence is released.
        catalog_deferred: bool = false,
        /// Apply drops its pin without waiting for the registry mutex: a cold
        /// open can hold that mutex while recovery reenters data Raft.
        pending_apply_releases: std.atomic.Value(usize) = .init(0),
        /// Foreground admission or durable background debt owns residency.
        /// Status and maintenance leases only borrow it until their release.
        resident: bool = false,
        transient_retirement_pending: bool = false,
        // A transient opened by recovery can need a second inspection
        // immediately before its first foreground request arrives.
        startup_handoff: enum { none, retry, waiting } = .none,
        /// Writer preference for structural reconciliation. Once an exclusive
        /// caller observes live readers, new observational/foreground readers
        /// must stop entering so the existing leases can drain.
        exclusive_pending: bool = false,
        exclusive_active: bool = false,
        retired: bool = false,
        closing: bool = false,
        bulk_ingest_active: std.atomic.Value(bool) = .init(false),
    };

    const Lease = struct {
        source: *ProvisionedKernelOwnerSource,
        entry: *Entry,
        exclusive: bool = false,
        apply_only: bool = false,
        active: bool = true,

        fn owner(self: *Lease) *client.Owner {
            return &self.entry.owner;
        }

        /// Extend an already-admitted read capability without entering the
        /// owner admission queue again while its statement fence is held.
        fn cloneRead(self: *Lease) Lease {
            lock(&self.source.mutex.state);
            defer self.source.mutex.unlock();
            std.debug.assert(self.active and !self.exclusive);
            self.entry.active_users += 1;
            return .{ .source = self.source, .entry = self.entry };
        }

        // An active lease pins this entry. These updates change its admission
        // flags under the state lock. Only final teardown needs lifecycle
        // serialization with physical opens on other groups.
        fn downgrade(self: *Lease) void {
            lock(&self.source.mutex.state);
            defer self.source.mutex.unlock();
            std.debug.assert(self.active and self.exclusive and self.entry.active_users == 1);
            self.entry.exclusive_active = false;
            self.exclusive = false;
        }

        fn retireAfterConfigurationFailure(self: *Lease) void {
            lock(&self.source.mutex.state);
            self.entry.retired = true;
            self.source.mutex.unlock();
        }

        fn releaseStartupPreparation(self: *Lease, opened_transient: bool, retry: StartupRetry) void {
            // Promotion checks the catalog, generation and restore fences.
            // A busy storage pass after promotion still needs this owner for
            // the next inspection. Releasing the exclusive lease admits a
            // foreground reader without closing and reopening the same root.
            // Keep it transient so a completed idle pass can retire it.
            const keep = switch (retry) {
                .abandon => false,
                .busy => self.exclusive,
                .reader_conflict => true,
            };
            if (opened_transient and keep) {
                lock(&self.source.mutex.state);
                defer self.source.mutex.unlock();
                if (!self.entry.resident and !self.entry.retired and !self.entry.transient_retirement_pending)
                    self.entry.startup_handoff = .retry;
            }
            if (opened_transient and !keep) self.requestTransientRetirement();
            self.deinit();
        }

        // Give a successful startup retry one handoff to foreground
        // admission. Bound idle retention to one owner per source. The next
        // idle inspection retires it normally. A real foreground acquisition
        // still goes through descriptor, generation and restore validation.
        fn finishIdleInspection(self: *Lease, startup_retry: bool) bool {
            lock(&self.source.mutex.state);
            defer self.source.mutex.unlock();
            const entry = self.entry;
            if (entry.resident or entry.retired or entry.transient_retirement_pending) return false;
            if (startup_retry and entry.startup_handoff == .retry and !entry.catalog_deferred and
                !entry.opened_for_historical_apply and !entry.exclusive_pending)
            {
                for (self.source.entries.items) |other| {
                    if (other.startup_handoff == .waiting and !other.resident and !other.retired) break;
                } else {
                    entry.startup_handoff = .waiting;
                    return true;
                }
            }
            entry.startup_handoff = .none;
            entry.transient_retirement_pending = true;
            return false;
        }

        fn requestTransientRetirement(self: *Lease) void {
            lock(&self.source.mutex.state);
            defer self.source.mutex.unlock();
            if (!self.entry.resident) self.entry.transient_retirement_pending = true;
        }

        fn retain(self: *Lease) void {
            lock(&self.source.mutex.state);
            defer self.source.mutex.unlock();
            self.entry.resident = true;
            self.entry.transient_retirement_pending = false;
        }

        pub fn deinit(self: *Lease) void {
            if (!self.active) return;
            self.source.release(self.entry, self.exclusive, self.apply_only);
            self.active = false;
        }
    };

    pub fn init(
        alloc: std.mem.Allocator,
        replica_root_dir: []const u8,
        catalog: table_catalog.CatalogSource,
        read_safety_barrier: read_gate.ReadSafetyBarrier,
    ) ProvisionedKernelOwnerSource {
        return .{
            .alloc = alloc,
            .replica_root_dir = replica_root_dir,
            .catalog = catalog,
            .read_safety_barrier = read_safety_barrier,
        };
    }

    /// Called on the hosting control path before linked data-Raft apply starts.
    /// The borrowed lane is independent of Raft progress and is joined before
    /// its worker lease is released.
    pub fn startApplyControl(self: *ProvisionedKernelOwnerSource, io: std.Io) !void {
        lock(&self.mutex);
        defer self.mutex.unlock();
        if (self.apply_control_future != null) return;
        if (self.quiescing) return error.Canceled;
        // Apply admission never grows the queue under the Raft mutex.
        try self.apply_control_pending.ensureTotalCapacity(self.alloc, apply_control_max_pending);
        try self.apply_control_requests.ensureTotalCapacity(self.alloc, apply_control_max_pending);
        self.apply_control_io = io;
        errdefer self.apply_control_io = null;
        self.apply_control_future = try io.concurrent(applyControlMain, .{self});
        self.apply_control_started.store(true, .release);
    }

    pub fn setApplyReadyWake(self: *ProvisionedKernelOwnerSource, wake: ?ApplyReadyWake) void {
        while (true) {
            lock(&self.mutex);
            self.apply_ready_wake = wake;
            const drained = wake != null or self.apply_ready_wake_inflight == 0;
            self.mutex.unlock();
            if (drained) return;
            platform_time.yieldBriefly();
        }
    }

    /// Publish the control worker's stop without joining it. A deployment
    /// sharing one cooperative scheduler must wake all owners before driving
    /// their tasks to completion and reclaiming the sources.
    pub fn beginApplyControlShutdown(self: *ProvisionedKernelOwnerSource) void {
        lock(&self.mutex);
        self.apply_control_stopping = true;
        self.apply_control_started.store(false, .release);
        const io = self.apply_control_io;
        if (io) |control_io| self.apply_control_wake.set(control_io);
        self.mutex.unlock();
    }

    const ShutdownSupervisor = @import("../common/runtime_lifecycle.zig").RuntimeSupervisor;

    fn stopApplyControl(self: *ProvisionedKernelOwnerSource, supervisor: ?*ShutdownSupervisor) void {
        self.beginApplyControlShutdown();
        const io = self.apply_control_io;
        if (supervisor) |owner| owner.enterShutdownStage(.provider_point_opens);
        if (self.standalone_point_io orelse io) |executor| for (&self.point_opens) |*task| task.join(executor);
        if (supervisor) |owner| owner.enterShutdownStage(.provider_apply_join);
        if (self.apply_control_future) |*future| future.await(io.?);
        self.apply_control_future = null;
        // Keep the borrowed Io value stable until source destruction: an
        // apply-only release that observed started=true before shutdown may
        // still load it while stop waits for attached apply work to drain.
        self.apply_ready_wake = null;
        var requests = self.apply_control_requests.valueIterator();
        while (requests.next()) |request| request.*.deinit(self.alloc);
        self.apply_control_requests.deinit(self.alloc);
        self.apply_control_requests = .empty;
        self.apply_control_pending.deinit(self.alloc);
        self.apply_control_pending = .empty;
    }

    fn applyControlMain(self: *ProvisionedKernelOwnerSource) void {
        const io = self.apply_control_io.?;
        while (true) {
            lock(&self.mutex);
            self.apply_control_wake.reset();
            self.reconcileApplyReleasesLocked();
            if (self.apply_control_stopping) {
                self.mutex.unlock();
                return;
            }
            const retired_index = for (self.entries.items, 0..) |entry, index| {
                if (entry.retired and !entry.closing and entry.active_users == 0) break index;
            } else null;
            if (retired_index) |index| {
                self.destroyEntryAtIndexLocked(index);
                self.mutex.unlock();
                continue;
            }
            const pending: ?*ApplyOpen = if (self.apply_control_pending.items.len != 0)
                self.apply_control_pending.orderedRemove(0)
            else
                null;
            self.apply_control_active = pending;
            self.mutex.unlock();
            const request = pending orelse {
                self.apply_control_wake.wait(io) catch {};
                continue;
            };
            if (@import("builtin").is_test) if (self.test_apply_control_hooks) |hooks| {
                if (hooks.before_open) |before_open| before_open(hooks.ptr);
            };
            var projection_failure: ?anyerror = null;
            const opened = blk: {
                var lease = self.acquireApplyControlOwner(request, &projection_failure) catch |err| {
                    if (projection_failure != null) break :blk false;
                    switch (err) {
                        error.StorageKernelOwnerTransitionRequired,
                        error.StorageReadTemporarilyUnavailable,
                        error.StorageBusy,
                        => request.retry_delay_ms = 2,
                        error.Canceled => {},
                        else => {
                            const now_ns = platform_time.monotonicNs();
                            if (now_ns >= request.next_log_ns) {
                                std.log.warn("data raft owner control deferred group_id={} table={s} err={s}", .{ request.group_id, request.table_name, @errorName(err) });
                                request.next_log_ns = now_ns +| std.time.ns_per_s;
                            }
                            request.retry_delay_ms = @min(request.retry_delay_ms *| 2, 1_000);
                        },
                    }
                    break :blk false;
                };
                lease.deinit();
                break :blk true;
            };
            if (opened or projection_failure != null) {
                lock(&self.mutex);
                self.apply_control_active = null;
                const publish_failure = projection_failure != null and request.entry != null and
                    !request.claimed and !self.apply_control_stopping;
                if (publish_failure) {
                    request.projection_failure = projection_failure;
                } else {
                    self.forgetApplyOpenLocked(request);
                }
                const wake = self.apply_ready_wake;
                if (wake != null) self.apply_ready_wake_inflight += 1;
                self.mutex.unlock();
                if (!publish_failure) request.deinit(self.alloc);
                if (wake) |callback| {
                    callback.notify();
                    lock(&self.mutex);
                    self.apply_ready_wake_inflight -= 1;
                    self.mutex.unlock();
                }
                continue;
            }
            lock(&self.mutex);
            self.apply_control_active = null;
            if (self.apply_control_stopping) {
                self.forgetApplyOpenLocked(request);
                self.mutex.unlock();
                request.deinit(self.alloc);
                return;
            }
            if (request.claimed) {
                self.mutex.unlock();
                request.deinit(self.alloc);
                continue;
            }
            // A queued group owns one slot until its exact descriptor opens;
            // retrying a transition does not allocate or grow the backlog.
            const retry_delay_ms = request.retry_delay_ms;
            self.apply_control_pending.appendAssumeCapacity(request);
            self.mutex.unlock();
            io.sleep(.fromMilliseconds(retry_delay_ms), .awake) catch {};
        }
    }

    fn acquireApplyControlOwner(self: *ProvisionedKernelOwnerSource, request: *ApplyOpen, projection_failure: *?anyerror) !Lease {
        var physical = self.physical_catalogs.acquire(self.alloc, request.group_id, request.descriptor.indexes_json) catch |err| switch (err) {
            error.CatalogProjectionBusy => return error.StorageKernelOwnerTransitionRequired,
            error.OutOfMemory => return err,
            else => {
                projection_failure.* = err;
                return err;
            },
        };
        defer physical.deinit();
        return self.acquireProjectedDescriptorOnce(request.group_id, request.table_name, request.path, request.descriptor, &physical, .shared, .resident, .{
            .historical_raft_apply = true,
            .apply_open = request,
            .prepare_graph_indexes = request.prepare_graph_indexes,
        });
    }

    pub fn withGroupVisibleRootGeneration(
        self: *ProvisionedKernelOwnerSource,
        source: ?table_reads.GroupVisibleRootGenerationSource,
    ) *ProvisionedKernelOwnerSource {
        self.group_visible_root_generation = source;
        return self;
    }

    pub fn withReadSafetyBarrier(
        self: *ProvisionedKernelOwnerSource,
        read_safety_barrier: read_gate.ReadSafetyBarrier,
    ) *ProvisionedKernelOwnerSource {
        self.read_safety_barrier = read_safety_barrier;
        return self;
    }

    pub fn withTransactionRecoverySource(
        self: *ProvisionedKernelOwnerSource,
        source: ?transaction_recovery_source.Source,
    ) *ProvisionedKernelOwnerSource {
        self.transaction_recovery_source = source;
        return self;
    }

    /// Generated child-range artifacts are routed by the distributed table
    /// source while the physical owner retains the durable outbox. The source
    /// is borrowed for synchronous batch calls and is never retained by the
    /// compiled provider.
    pub fn withDocumentChildRangeDispatchSource(
        self: *ProvisionedKernelOwnerSource,
        source: table_write_source.TableWriteSource,
    ) *ProvisionedKernelOwnerSource {
        self.document_child_range_dispatch_source = source;
        return self;
    }

    /// Runtime callbacks are retained by every compiled owner and therefore
    /// must be installed before the first owner is opened.
    pub fn withRuntimeHooks(
        self: *ProvisionedKernelOwnerSource,
        candidate_source: ?runtime_callbacks.CandidateSource,
        entity_sink: ?runtime_callbacks.EntitySink,
        leadership_source: ?table_writes.PromotionLeadershipSource,
    ) *ProvisionedKernelOwnerSource {
        std.debug.assert(self.entries.items.len == 0);
        self.resolution_candidate_source = candidate_source;
        self.candidate_bridge = .{ .alloc = self.alloc, .source = candidate_source };
        self.entity_sink = entity_sink;
        self.promotion_leadership_source = leadership_source;
        return self;
    }

    /// HA policy stays in distributed control. The compiled owner performs the
    /// physical commit; this adapter fences before it and appends the exact
    /// coarse batch plus its provider-produced derived effect only after that
    /// commit succeeds.
    pub fn withHotStandbyControls(
        self: *ProvisionedKernelOwnerSource,
        gate: ?replication_contract.WriteGate,
        mirror: ?replication_contract.AsyncEffectMirror,
    ) *ProvisionedKernelOwnerSource {
        self.replication_write_gate = gate;
        self.hot_standby_async_mirror = mirror;
        return self;
    }

    pub fn withSecretStore(self: *ProvisionedKernelOwnerSource, store: ?*anyopaque) *ProvisionedKernelOwnerSource {
        std.debug.assert(self.entries.items.len == 0);
        self.secret_store = store;
        self.remote_content_configured = false;
        return self;
    }

    pub fn withRemoteContent(
        self: *ProvisionedKernelOwnerSource,
        remote_content: ?*const scraping.RemoteContentConfig,
    ) *ProvisionedKernelOwnerSource {
        std.debug.assert(self.entries.items.len == 0);
        self.remote_content = remote_content;
        self.remote_content_configured = false;
        return self;
    }

    fn ensureContextConfigured(self: *ProvisionedKernelOwnerSource) !void {
        // Cold hidden-owner reads can arrive concurrently with one another or
        // with an owner acquisition. Context creation and configuration must
        // publish as one operation before any caller uses the handle.
        lock(&self.context_init_mutex);
        defer self.context_init_mutex.unlock();
        try self.context.ensure();
        if (self.remote_content_configured) return;
        try self.context.configureRemoteContent(self.remote_content);
        try self.context.configureSecrets(self.secret_store);
        self.remote_content_configured = true;
    }

    pub fn withStorageContextHandle(
        self: *ProvisionedKernelOwnerSource,
        handle: ?*anyopaque,
    ) *ProvisionedKernelOwnerSource {
        std.debug.assert(self.entries.items.len == 0);
        std.debug.assert(self.context.handle == null);
        self.context.handle = handle;
        self.owns_context = false;
        // A borrowed process context must be fully configured before any
        // system store or table owner acquires it. Reconfiguring it lazily
        // here would race those existing owners and correctly return busy.
        self.remote_content_configured = true;
        return self;
    }

    /// Call only after every attached read/write source has drained. Owner
    /// closure is deliberately centralized here so one live DB serves both
    /// operation families for its full group lifecycle.
    pub fn deinit(self: *ProvisionedKernelOwnerSource) void {
        self.stopApplyControl(null);
        lock(&self.mutex);
        self.reconcileApplyReleasesLocked();
        for (self.entries.items) |entry| {
            std.debug.assert(entry.active_users == 0 and !entry.closing);
            entry.retired = true;
        }
        self.drainRetiredLocked(null, null);
        std.debug.assert(self.publications.items.len == 0);
        self.publications.deinit(self.alloc);
        self.entries.deinit(self.alloc);
        self.entries = .empty;
        self.catalog_observations.deinit(self.alloc);
        self.catalog_observations = .empty;
        self.mutex.unlock();
        self.physical_catalogs.deinit(self.alloc);
        if (self.owns_context) self.context.deinit();
    }

    /// Close admission and join every DB-owned worker while its Raft,
    /// candidate, sink, and provider callback contexts are still alive.
    /// Attached request/apply sources must already be stopped. Keep the
    /// registry and context valid until their ordinary final deinit.
    pub fn quiesce(self: *ProvisionedKernelOwnerSource, io: std.Io) !void {
        return self.quiesceTracked(io, null);
    }

    pub fn quiesceTracked(self: *ProvisionedKernelOwnerSource, io: std.Io, supervisor: ?*ShutdownSupervisor) !void {
        self.stopApplyControl(supervisor);
        if (supervisor) |owner| owner.enterShutdownStage(.provider_owner_registry);
        while (true) {
            const drained = blk: {
                lock(&self.mutex);
                defer self.mutex.unlock();
                self.reconcileApplyReleasesLocked();
                self.quiescing = true;
                for (self.entries.items) |entry| entry.retired = true;
                self.drainRetiredWithLock(null, null, .lifecycle, supervisor);
                if (self.entries.items.len == 0) break :blk true;
                // Keep the first wait timestamp across one-millisecond retries.
                if (supervisor) |owner| {
                    if (owner.currentShutdownStage() != .provider_owner_wait)
                        owner.enterShutdownStage(.provider_owner_wait);
                }
                break :blk false;
            };
            if (drained) return;
            try io.sleep(.fromMilliseconds(1), .awake);
        }
    }

    fn openingGroups(ptr: *anyopaque, table: []const u8, table_id: u64) runtime_status.OpeningGroups {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        var result: runtime_status.OpeningGroups = .{};
        // Status cannot wait for an owner transition or initiate a cold open.
        if (table_id == 0 or !self.mutex.state.tryLock()) return result;
        defer self.mutex.unlock();
        if (self.quiescing) return result;
        for (self.mutex.reservations.openings, &result.slots) |slot, *out| {
            const active = slot orelse continue;
            if (active.table_id != table_id) continue;
            out.* = .{ .id = active.group, .primary_readable = false };
            const opening = active.lookup orelse continue;
            const current = self.catalog_observations.get(active.group) orelse continue;
            if (opening.observation.eql(current) and std.mem.eql(u8, opening.table, table) and
                !self.publicationPendingLocked(active.group, table))
                out.*.?.primary_readable = true;
        }
        return result;
    }

    pub fn readSource(self: *ProvisionedKernelOwnerSource) table_read_source.TableReadSource {
        return .{
            .supports_credential_filtered_lookup = true,
            .opening_observer = .{ .ptr = self, .sample = openingGroups },
            .ptr = self,
            .strict_read_index_absence = true,
            .remote_statement_fences_safe = self.read_safety_barrier.vtable.capture_frozen != null and self.read_safety_barrier.vtable.validate_frozen != null,
            .supports_sql_range_guards = true,
            .vtable = &.{
                .lookup = unsupportedTopLevelLookup,
                .scan = unsupportedTopLevelScan,
                .open_relational_read_group_local_routed = openRelationalReadRouted,
                .try_statement_read_fence_group_local_routed = tryStatementReadFenceRouted,
                .open_relational_statement_snapshot_group_local_routed = openStatementSnapshotRouted,
                .query = unsupportedTopLevelQuery,
                .preflight_query_group_local = preflightQueryGroupLocal,
                .preflight_query_group_local_routed = preflightQueryGroupLocalRouted,
                .lookup_group_local = lookupGroupLocal,
                .lookup_group_local_routed = lookupGroupLocalRouted,
                .scan_group_local_stream = scanGroupLocalStream,
                .scan_group_local = scanGroupLocal,
                .scan_group_local_routed_stream = scanGroupLocalRoutedStream,
                .scan_group_local_routed = scanGroupLocalRouted,
                .query_group_local = queryGroupLocal,
                .query_group_local_routed = queryGroupLocalRouted,
                .search_result_group_local = searchResultGroupLocal,
                .search_result_group_local_routed = searchResultGroupLocalRouted,
                .text_stats_group_local = textStatsGroupLocal,
                .text_stats_group_local_routed = textStatsGroupLocalRouted,
                .algebraic_partials_group_local = algebraicPartialsGroupLocal,
                .algebraic_partials_group_local_routed = algebraicPartialsGroupLocalRouted,
                .graph_expand_group_local = graphExpandGroupLocal,
                .graph_expand_group_local_routed = graphExpandGroupLocalRouted,
                .graph_hydrate_group_local = graphHydrateGroupLocal,
                .graph_hydrate_group_local_routed = graphHydrateGroupLocalRouted,
                .graph_edges_group_local = graphEdgesGroupLocal,
                .graph_edges_group_local_routed = graphEdgesGroupLocalRouted,
                .observed_dynamic_field_capability_sets = observedDynamicFieldCapabilitySets,
                .document_artifact_manifest_group_local = documentArtifactManifestGroupLocal,
                .document_artifact_manifest_group_local_controlled = documentArtifactManifestGroupLocalControlled,
                .document_artifact_manifest_group_local_routed = documentArtifactManifestGroupLocalRouted,
                .document_artifact_manifest_group_local_routed_controlled = documentArtifactManifestGroupLocalRoutedControlled,
                .document_artifact_manifests_group_local = documentArtifactManifestsGroupLocal,
                .document_artifact_manifests_group_local_routed = documentArtifactManifestsGroupLocalRouted,
            },
        };
    }

    /// Use when the public reader is wired to this same registry.
    pub fn pairedWriteSource(self: *ProvisionedKernelOwnerSource) table_write_source.TableWriteSource {
        var source = self.writeSource();
        source.shares_group_owner_with_reads = true;
        source.stages_startup_reconciliation = true;
        return source;
    }

    fn concurrentDocumentBatches(ptr: *anyopaque) bool {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        return self.hot_standby_async_mirror == null and self.replication_write_gate == null;
    }

    pub fn writeSource(self: *ProvisionedKernelOwnerSource) table_write_source.TableWriteSource {
        return .{
            .ptr = self,
            .vtable = &.{
                .batch = unsupportedTopLevelBatch,
                .concurrent_document_batches = concurrentDocumentBatches,
                .foreground_document_batch = foregroundDocumentBatch,
                .batch_group_local = batchGroupLocal,
                .replicated_batch_group_local = replicatedBatchGroupLocal,
                .backup_table_group_local = backupTableGroupLocal,
                .backup_pin_control = backupPinControl,
                .txn_begin_group_local = txnBeginGroupLocal,
                .txn_begin_group_local_with_pre_decision_context = txnBeginGroupLocalWithPreDecisionContext,
                .txn_prepare_group_local = txnPrepareGroupLocal,
                .txn_resolve_group_local = txnResolveGroupLocal,
                .txn_status_group_local = txnStatusGroupLocal,
                .txn_status_group_local_with_request = txnStatusGroupLocalWithRequest,
                .txn_acknowledge_group_local = txnAcknowledgeGroupLocal,
                .begin_bulk_ingest_group_local = beginBulkIngestGroupLocal,
                .finish_bulk_ingest_group_local = finishBulkIngestGroupLocal,
                .abort_bulk_ingest_group_local = abortBulkIngestGroupLocal,
                .corrupt_embedding_artifact_group_local = corruptEmbeddingArtifactGroupLocal,
                .reprocess_document_artifact_group_local = reprocessDocumentArtifactGroupLocal,
                .reprocess_document_artifact_range_group_local = reprocessDocumentArtifactRangeGroupLocal,
                .list_artifact_repair_issues_group_local = listArtifactRepairIssuesGroupLocal,
                .vector_migration_group_local = vectorMigrationGroupLocal,
                .graph_metric_maintenance_group_local = graphMetricMaintenanceGroupLocal,
                .resolver_operation_group_local = resolverOperationGroupLocal,
                .repair_artifact_issues_group_local = repairArtifactIssuesGroupLocal,
                .repair_artifact_issues_group_local_controlled = repairArtifactIssuesGroupLocalControlled,
                .update_document_artifact_child_range_placement_group_local = updateDocumentArtifactChildRangePlacementGroupLocal,
                .apply_document_artifact_child_range_batch_group_local = applyDocumentArtifactChildRangeBatchGroupLocal,
                .local_runtime_statuses = localRuntimeStatuses,
                .text_memory_attribution_stats_best_effort = textMemoryAttributionStatsBestEffort,
                .preflight_write_admission_group_local = preflightWriteAdmissionGroupLocal,
                .preflight_grouped_source_batch_group_local = preflightGroupedSourceBatchGroupLocal,
                .prepare_hot_standby_seed_snapshot_group_local = prepareHotStandbySeedSnapshotGroupLocal,
                .capture_hot_standby_seed_snapshot_group_local = captureHotStandbySeedSnapshotGroupLocal,
                .find_median_key_group_local = findMedianKeyGroupLocal,
                .reconcile_table_group_local = reconcileTableGroupLocal,
                .refresh_artifact_publishers = refreshArtifactPublishers,
                .reconcile_table_group_local_transient = reconcileTableGroupLocalTransient,
                .retire_table_group_local = retireTableGroupLocal,
                .reconcile_table_group_local_observed = reconcileTableGroupLocalObserved,
                .local_runtime_status_group_local = localRuntimeStatusGroupLocal,
            },
        };
    }

    pub fn captureNativeRaftSnapshot(self: *ProvisionedKernelOwnerSource, group_id: u64, applied_index: u64) !*anyopaque {
        // Keep the owner and its runtime alive across deferred materialization.
        // The compiled capture destroys its pin before releasing this lease.
        var catalog = try self.catalog.adminSnapshot();
        const table_name = blk: {
            defer self.catalog.freeAdminSnapshot(&catalog);
            const range = metadata_domain.findAdminRange(&catalog, group_id) orelse return error.UnknownGroup;
            const table = metadata_domain.findAdminTable(&catalog, range.table_id) orelse return error.TableNotFound;
            break :blk try self.alloc.dupe(u8, table.name);
        };
        defer self.alloc.free(table_name);
        const lease = try self.alloc.create(Lease);
        errdefer self.alloc.destroy(lease);
        lease.* = try self.acquire(group_id, table_name);
        errdefer lease.deinit();
        var capture = try lease.owner().captureNativeRaftSnapshot(group_id, applied_index);
        errdefer capture.deinit();
        try capture.bindLease(lease, struct {
            fn release(ptr: ?*anyopaque) callconv(.c) void {
                const held: *Lease = @ptrCast(@alignCast(ptr.?));
                const alloc = held.source.alloc;
                held.deinit();
                alloc.destroy(held);
            }
        }.release);
        return capture.handle orelse unreachable;
    }

    pub fn snapshotSource(self: *ProvisionedKernelOwnerSource) storage_snapshot_source.Source {
        return .{
            .ptr = self,
            .vtable = &.{
                .begin_publication = beginPublication,
                .end_publication = endPublication,
                .prepare = prepareSnapshot,
                .prepare_restore = prepareRestore,
                .reconcile_restore = reconcileRestore,
                .repair_published_restore = repairPublishedRestore,
                .promote = promoteSnapshot,
                .publish_prepared = publishPreparedSnapshot,
                .commit = commitSnapshot,
                .rollback = rollbackSnapshot,
                .destroy = destroySnapshot,
            },
        };
    }

    pub fn maintenanceSource(self: *ProvisionedKernelOwnerSource) storage_maintenance_source.Source {
        return .{
            .ptr = self,
            .vtable = &.{
                .run_lsm_round = runLsmMaintenanceRound,
                .run_dense_posting_round = runDensePostingMaintenanceRound,
                .publish_dense_checkpoints = publishDenseCheckpoints,
                .run_vector_block_round = runVectorBlockRound,
                .snapshot = maintenanceSnapshot,
                .publish_runtime_statuses = publishRuntimeStatuses,
            },
        };
    }

    /// Process-owner reuse replaces the legacy read/write cache split. Report
    /// one shared acquisition counter to both compatibility metric names until
    /// those public metrics are renamed around the owner model.
    pub fn cacheStats(self: *const ProvisionedKernelOwnerSource) CacheStats {
        return .{
            .hit_count = self.owner_cache_hits.load(.monotonic),
            .miss_count = self.owner_cache_misses.load(.monotonic),
        };
    }

    /// Borrow the already configured context only. Background reclamation
    /// must not create a cold owner or wait behind its initialization. The
    /// server joins maintenance workers before releasing this source.
    pub fn trimDuringQueries(self: *ProvisionedKernelOwnerSource) u64 {
        if (!self.context_init_mutex.tryLock()) return 0;
        const context = self.context;
        const ready = self.remote_content_configured;
        self.context_init_mutex.unlock();
        if (!ready or context.handle == null) return 0;
        return context.trimDuringQueries();
    }

    pub fn contextMetrics(self: *ProvisionedKernelOwnerSource) !abi.ContextMetricsResult {
        try self.ensureContextConfigured();
        return try self.context.metrics();
    }

    pub fn storageContextHandle(self: *ProvisionedKernelOwnerSource) !?*anyopaque {
        try self.ensureContextConfigured();
        return self.context.handle;
    }

    /// Read one durable restore marker through the compiled storage owner.
    /// The returned wire value is fully owned by `alloc` and contains no DB
    /// implementation types.
    pub fn restoreState(
        self: *ProvisionedKernelOwnerSource,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
    ) !?restore_state_contract.State {
        var descriptor = try self.loadDescriptor(self.alloc, group_id, table_name);
        defer descriptor.deinit(self.alloc);
        var lease = try self.acquireDescriptorWithMode(group_id, table_name, descriptor.path, descriptor.view(), false, .transient, descriptor.readControls(.{}));
        defer lease.deinit();
        defer lease.requestTransientRetirement();
        var response = (try lease.owner().restoreStateJson(table_name)) orelse return null;
        defer response.deinit();
        var parsed = try std.json.parseFromSlice(
            restore_state_contract.State,
            alloc,
            response.bytes(),
            .{},
        );
        defer parsed.deinit();
        return try parsed.value.cloneAlloc(alloc);
    }

    /// Run one bounded projection reconciliation while borrowing the same
    /// resident physical owner used by table reads and writes.
    /// Holds a generation for an admitted transition without exposing its DB.
    pub const TransitionLease = struct {
        lease: Lease,

        pub fn deinit(self: *TransitionLease) void {
            self.lease.deinit();
        }

        pub fn reconcile(self: *TransitionLease, apply_store: *data_apply_client.RaftApplyStore, alloc: std.mem.Allocator, expected: ?data_apply_client.AppliedDataBatch) !data_apply_client.RaftApplyStore.ReconcileResult {
            return try apply_store.reconcileAuthoritativeOwner(alloc, self.lease.owner().handle, self.lease.entry.group_id, expected, false, 256, 2 * 1024 * 1024);
        }

        pub fn mergeArtifactsPage(self: *TransitionLease, alloc: std.mem.Allocator, range: db_types.ByteRange, after_key: ?[]const u8) ![]db_types.BatchWrite {
            var response: abi.OwnedBytes = .{};
            try @import("kernel_error_identity").statusToError(abi.antfly_storage_owner_merge_artifacts_page(self.lease.owner().handle, &.{
                .table_name = .fromSlice(self.lease.entry.table_name),
                .range_start = .fromSlice(range.start),
                .range_end = .fromSlice(range.end),
                .after_key = .fromSlice(after_key orelse ""),
            }, &response));
            defer abi.antfly_storage_owner_buffer_destroy(&response);
            var page = try @import("../storage/data_raft_projection_wire.zig").decodeGroupStatePageAlloc(alloc, response.slice());
            errdefer page.deinit(alloc);
            const rows = try alloc.alloc(db_types.BatchWrite, page.entries.len);
            for (page.entries, 0..) |entry, i| rows[i] = .{ .key = entry.key, .value = entry.value };
            alloc.free(page.entries);
            return rows;
        }

        pub fn mergeCleanupKeysPage(self: *TransitionLease, alloc: std.mem.Allocator, range: db_types.ByteRange, after_key: ?[]const u8) ![]db_types.BatchWrite {
            var response: abi.OwnedBytes = .{};
            try @import("kernel_error_identity").statusToError(abi.antfly_storage_owner_merge_cleanup_keys_page(self.lease.owner().handle, &.{
                .table_name = .fromSlice(self.lease.entry.table_name),
                .range_start = .fromSlice(range.start),
                .range_end = .fromSlice(range.end),
                .after_key = .fromSlice(after_key orelse ""),
            }, &response));
            defer abi.antfly_storage_owner_buffer_destroy(&response);
            var page = try @import("../storage/data_raft_projection_wire.zig").decodeGroupStatePageAlloc(alloc, response.slice());
            errdefer page.deinit(alloc);
            const rows = try alloc.alloc(db_types.BatchWrite, page.entries.len);
            for (page.entries, 0..) |entry, i| rows[i] = .{ .key = entry.key, .value = entry.value };
            alloc.free(page.entries);
            return rows;
        }

        fn relationalRead(self: *TransitionLease, comptime T: type, alloc: std.mem.Allocator, request: @import("antfly_local_sources").storage_db_relational_transition_contract.Request) !T {
            var encoded: std.Io.Writer.Allocating = .init(alloc);
            defer encoded.deinit();
            var json: std.json.Stringify = .{ .writer = &encoded.writer };
            try @import("antfly_local_sources").storage_db_relational_integrity_json.write(request, &json);
            var response: abi.OwnedBytes = .{};
            try kernel_error_identity.statusToError(abi.antfly_storage_owner_relational_transition_read(self.lease.owner().handle, &.{
                .table_name = .fromSlice(self.lease.entry.table_name),
                .request_json = .fromSlice(encoded.written()),
            }, &response));
            defer abi.antfly_storage_owner_buffer_destroy(&response);
            // Handoff pages/manifests borrow the caller's bounded request
            // arena, exactly like their native counterparts. Never retain ABI
            // response bytes after the owner releases its output buffer.
            return std.json.parseFromSliceLeaky(T, alloc, response.slice(), .{ .allocate = .alloc_always });
        }

        /// Read bounded lifecycle metadata from this exact transition owner.
        /// The caller establishes its Raft read barrier before acquiring the
        /// lease. In particular, an unpublished split destination must not be
        /// re-resolved through the public table catalog here.
        pub fn readRelationalTopologyJson(self: *TransitionLease, alloc: std.mem.Allocator, mode: []const u8) ![]u8 {
            const Mode = @FieldType(@import("../raft/shard_ops.zig").TopologyReadRequest, "mode");
            _ = std.meta.stringToEnum(Mode, mode) orelse return error.InvalidArgument;
            const control = try std.json.Stringify.valueAlloc(alloc, .{ .mode = mode }, .{});
            defer alloc.free(control);
            const request = try table_reads.encodeStorageKernelLookupRequest(alloc, "", .{ .relational_topology_json = control });
            defer alloc.free(request);
            var response = try self.lease.owner().lookupJson(self.lease.entry.table_name, request);
            defer response.deinit();
            return alloc.dupe(u8, response.bytes());
        }

        pub fn relationalTopologyStatus(self: *TransitionLease) !@import("antfly_local_sources").storage_db_relational_integrity_topology_contract.Status {
            var arena = std.heap.ArenaAllocator.init(self.lease.source.alloc);
            defer arena.deinit();
            return self.relationalRead(@import("antfly_local_sources").storage_db_relational_integrity_topology_contract.Status, arena.allocator(), .{ .status = {} });
        }

        pub fn relationalHandoffManifest(self: *TransitionLease, alloc: std.mem.Allocator, source: @import("antfly_local_sources").storage_db_relational_integrity_topology_contract.Fence, destination: @import("antfly_local_sources").storage_db_relational_integrity_topology_contract.Fence, lower: []const u8, upper: []const u8, primary_sequence: u64) !@import("antfly_local_sources").storage_db_relational_integrity_handoff_contract.Manifest {
            return self.relationalRead(@import("antfly_local_sources").storage_db_relational_integrity_handoff_contract.Manifest, alloc, .{ .manifest = .{ .source = source, .destination = destination, .lower = lower, .upper = upper, .primary_sequence = primary_sequence } });
        }

        pub fn relationalHandoffPage(self: *TransitionLease, alloc: std.mem.Allocator, manifest: @import("antfly_local_sources").storage_db_relational_integrity_handoff_contract.Manifest, progress: @import("antfly_local_sources").storage_db_relational_integrity_handoff_contract.Progress) !@import("antfly_local_sources").storage_db_relational_integrity_handoff_contract.Page {
            return self.relationalRead(@import("antfly_local_sources").storage_db_relational_integrity_handoff_contract.Page, alloc, .{ .page = .{ .manifest = manifest, .progress = progress } });
        }
    };

    pub fn leaseTransitionOwner(self: *ProvisionedKernelOwnerSource, group_id: u64, table_name: []const u8, descriptor: descriptor_contract.Descriptor) !TransitionLease {
        const path = try std.fmt.allocPrint(self.alloc, "{s}/group-{d}/table-db", .{ self.replica_root_dir, group_id });
        defer self.alloc.free(path);
        return .{ .lease = try self.acquireDescriptor(group_id, table_name, path, descriptor) };
    }

    pub fn reconcileDataRaftProjection(
        self: *ProvisionedKernelOwnerSource,
        apply_store: *data_apply_client.RaftApplyStore,
        work_alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        expected: ?data_apply_client.AppliedDataBatch,
        capture_handoff: bool,
        max_page_entries: usize,
        max_page_bytes: usize,
    ) !data_apply_client.RaftApplyStore.ReconcileResult {
        var lease = try self.acquire(group_id, table_name);
        defer lease.deinit();
        return try apply_store.reconcileAuthoritativeOwner(
            work_alloc,
            lease.owner().handle,
            group_id,
            expected,
            capture_handoff,
            max_page_entries,
            max_page_bytes,
        );
    }

    /// Borrow both resident group owners for one complete local split/merge
    /// phase. Acquisition is globally ordered so inverse group pairs cannot
    /// deadlock, while argument order remains source/destination or
    /// donor/receiver at the compiled ABI.
    pub fn runLocalTransition(
        self: *ProvisionedKernelOwnerSource,
        apply_store: ?*data_apply_client.RaftApplyStore,
        primary_group_id: u64,
        secondary_group_id: u64,
        table_name: []const u8,
        request: client.LocalTransitionRequest,
    ) !client.LocalTransitionResult {
        if (primary_group_id == secondary_group_id or
            request.primary_group_id != primary_group_id or
            request.secondary_group_id != secondary_group_id or
            !std.mem.eql(u8, request.table_name.slice(), table_name))
        {
            return error.InvalidTransitionRequest;
        }

        var primary_lease: ?Lease = null;
        defer if (primary_lease) |*lease| lease.deinit();
        var secondary_lease: ?Lease = null;
        defer if (secondary_lease) |*lease| lease.deinit();
        const primary_path = try std.fmt.allocPrint(self.alloc, "{s}/group-{d}/table-db", .{
            self.replica_root_dir,
            primary_group_id,
        });
        defer self.alloc.free(primary_path);
        const secondary_path = try std.fmt.allocPrint(self.alloc, "{s}/group-{d}/table-db", .{
            self.replica_root_dir,
            secondary_group_id,
        });
        defer self.alloc.free(secondary_path);
        const primary_descriptor: descriptor_contract.Descriptor = .{
            .lsm_root_generation = self.visibleRootGeneration(primary_group_id),
            .identity = .{
                .table_id = request.table_id,
                .shard_id = request.source_identity_shard_id,
                .range_id = request.source_identity_range_id,
            },
            .schema_json = request.schema_json.slice(),
            .indexes_json = request.indexes_json.slice(),
        };
        const secondary_descriptor: descriptor_contract.Descriptor = .{
            .lsm_root_generation = self.visibleRootGeneration(secondary_group_id),
            .identity = .{
                .table_id = request.table_id,
                .shard_id = request.target_identity_shard_id,
                .range_id = request.target_identity_range_id,
            },
            .schema_json = request.schema_json.slice(),
            .indexes_json = request.indexes_json.slice(),
        };
        if (primary_group_id < secondary_group_id) {
            primary_lease = try self.acquireDescriptor(
                primary_group_id,
                table_name,
                primary_path,
                primary_descriptor,
            );
            secondary_lease = try self.acquireDescriptor(
                secondary_group_id,
                table_name,
                secondary_path,
                secondary_descriptor,
            );
        } else {
            secondary_lease = try self.acquireDescriptor(
                secondary_group_id,
                table_name,
                secondary_path,
                secondary_descriptor,
            );
            primary_lease = try self.acquireDescriptor(
                primary_group_id,
                table_name,
                primary_path,
                primary_descriptor,
            );
        }
        return try primary_lease.?.owner().localTransition(
            secondary_lease.?.owner(),
            if (apply_store) |store| store.handle else null,
            request,
        );
    }

    pub fn retireAll(self: *ProvisionedKernelOwnerSource) usize {
        lock(&self.mutex);
        defer self.mutex.unlock();
        const count = self.entries.items.len;
        for (self.entries.items) |entry| entry.retired = true;
        self.drainRetiredLocked(null, null);
        return count;
    }

    /// Existing leases keep their owner alive; retirement prevents admission
    /// while close drains storage workers outside the registry mutex.
    pub fn retireTable(self: *ProvisionedKernelOwnerSource, table_name: []const u8) usize {
        lock(&self.mutex);
        defer self.mutex.unlock();
        var count: usize = 0;
        for (self.entries.items) |entry| {
            if (!std.mem.eql(u8, entry.table_name, table_name)) continue;
            count += 1;
            entry.retired = true;
        }
        self.drainRetiredLocked(null, table_name);
        return count;
    }

    /// True when `incoming` carries a lower durable schema version than
    /// `current`. Table schemas persist a monotonic `version`; the storage
    /// kernel rejects opening a lower one as `SchemaVersionRegression`, so a
    /// caller presenting it can only be stale. Unversioned or unparseable
    /// schemas compare as "not older" and keep the conservative drain.
    fn schemaVersionRegresses(current: []const u8, incoming: []const u8) bool {
        const current_version = schemaVersionFromJson(current) orelse return false;
        const incoming_version = schemaVersionFromJson(incoming) orelse return false;
        return incoming_version < current_version;
    }

    fn schemaVersionFromJson(schema_json: []const u8) ?u32 {
        var scanner = std.json.Scanner.initCompleteInput(std.heap.page_allocator, schema_json);
        defer scanner.deinit();
        if ((scanner.next() catch return null) != .object_begin) return null;
        var depth: usize = 0;
        while (true) {
            const token = scanner.next() catch return null;
            switch (token) {
                .object_begin, .array_begin => depth += 1,
                .object_end, .array_end => {
                    if (depth == 0) return null;
                    depth -= 1;
                },
                .end_of_document => return null,
                .string => |key| if (depth == 0 and std.mem.eql(u8, key, "version")) {
                    const value = scanner.next() catch return null;
                    return switch (value) {
                        .number => |digits| std.fmt.parseInt(u32, digits, 10) catch null,
                        else => null,
                    };
                } else {
                    // Skip the value that follows this key or array element.
                    if (depth == 0) scanner.skipValue() catch return null;
                },
                else => {},
            }
        }
    }

    fn publicationPendingLocked(self: *ProvisionedKernelOwnerSource, group_id: u64, table_name: []const u8) bool {
        for (self.publications.items) |publication| {
            if (publication.group_id == group_id and std.mem.eql(u8, publication.table_name, table_name)) return true;
        }
        return false;
    }

    fn registerPublication(self: *ProvisionedKernelOwnerSource, group_id: u64, table_name: []const u8) !*PendingPublication {
        lock(&self.mutex.state);
        defer self.mutex.unlock();
        if (self.mutex.reservations.forGroup(group_id) != null) return error.StorageKernelOwnerTransitionRequired;
        if (self.publicationPendingLocked(group_id, table_name)) return error.StorageBusy;
        const publication = try self.alloc.create(PendingPublication);
        errdefer self.alloc.destroy(publication);
        publication.* = .{ .group_id = group_id, .table_name = try self.alloc.dupe(u8, table_name) };
        errdefer self.alloc.free(publication.table_name);
        try self.publications.append(self.alloc, publication);
        // Publication supersedes queued descriptors. Active work keeps its
        // allocation until the worker observes the cancellation under this lock.
        const key: ApplyOpenKey = .{ .group_id = group_id, .table_name = table_name };
        if (self.apply_control_requests.get(key)) |request| {
            _ = self.apply_control_requests.remove(key);
            request.claimed = true;
            if (self.apply_control_active != request) {
                for (self.apply_control_pending.items, 0..) |pending, index| {
                    if (pending == request) {
                        _ = self.apply_control_pending.orderedRemove(index);
                        break;
                    }
                }
                request.deinit(self.alloc);
            }
        }
        // Close admission before observing users or dropping the registry lock.
        // The gate outlives the last Entry, including an initially cold group.
        for (self.entries.items) |entry| {
            if (entry.group_id == group_id and std.mem.eql(u8, entry.table_name, table_name)) entry.retired = true;
        }
        return publication;
    }

    fn publicationDrained(self: *ProvisionedKernelOwnerSource, publication: *PendingPublication) bool {
        lock(&self.mutex.state);
        defer self.mutex.unlock();
        // The gate excludes new admissions for this root. Reacquire only
        // registry state after physical close, so unrelated opens can proceed.
        self.drainRetiredWithLock(publication.group_id, publication.table_name, .state, null);
        for (self.entries.items) |entry| {
            // Closing entries remain registered while owner workers drain.
            if (entry.group_id == publication.group_id and std.mem.eql(u8, entry.table_name, publication.table_name)) return false;
        }
        return true;
    }

    fn beginPublication(ptr: *anyopaque, request: storage_snapshot_source.PublicationRequest) !*anyopaque {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        try request.cancellation.check();
        const deadline = std.Io.Clock.awake.now(request.io).nanoseconds + request.drain_timeout_ns;
        const publication = while (true) {
            break self.registerPublication(request.group_id, request.table_name) catch |err| {
                if (err != error.StorageKernelOwnerTransitionRequired) return err;
                if (std.Io.Clock.awake.now(request.io).nanoseconds >= deadline) return error.StorageBusy;
                try request.io.sleep(.fromMilliseconds(1), .awake);
                try request.cancellation.check();
                continue;
            };
        };
        errdefer endPublication(ptr, publication);
        while (true) {
            try request.cancellation.check();
            if (self.publicationDrained(publication)) {
                try request.cancellation.check();
                return publication;
            }
            if (std.Io.Clock.awake.now(request.io).nanoseconds >= deadline) return error.StorageBusy;
            // Borrow the operation's I/O: cancellation and simulated time must
            // remain on the same runtime as the work whose leases are draining.
            try request.io.sleep(.fromMilliseconds(1), .awake);
        }
    }

    fn endPublication(ptr: *anyopaque, handle: *anyopaque) void {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        const publication: *PendingPublication = @ptrCast(@alignCast(handle));
        lock(&self.mutex.state);
        defer self.mutex.unlock();
        for (self.publications.items, 0..) |candidate, index| {
            if (candidate != publication) continue;
            _ = self.publications.orderedRemove(index);
            self.alloc.free(publication.table_name);
            self.alloc.destroy(publication);
            return;
        }
        unreachable;
    }

    const ResumeLock = enum { lifecycle, state };

    fn drainRetiredLocked(self: *ProvisionedKernelOwnerSource, group_id: ?u64, table_name: ?[]const u8) void {
        self.drainRetiredWithLock(group_id, table_name, .lifecycle, null);
    }

    fn drainRetiredWithLock(self: *ProvisionedKernelOwnerSource, group_id: ?u64, table_name: ?[]const u8, resume_lock: ResumeLock, supervisor: ?*ShutdownSupervisor) void {
        self.reconcileApplyReleasesLocked();
        while (true) {
            const index = for (self.entries.items, 0..) |entry, i| {
                if (!entry.retired or entry.closing or entry.active_users != 0) continue;
                if (group_id) |id| if (entry.group_id != id) continue;
                if (table_name) |name| if (!std.mem.eql(u8, entry.table_name, name)) continue;
                break i;
            } else return;
            if (supervisor) |owner| owner.enterShutdownStage(.provider_owner_close);
            self.closeEntryAtIndexLocked(index, resume_lock);
        }
    }

    fn retireTableGroupLocal(
        ptr: *anyopaque,
        group_id: u64,
        table_name: []const u8,
    ) !?void {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        try self.retireGroupAndWait(group_id, table_name);
        return {};
    }

    fn captureHotStandbySeedSnapshotGroupLocal(ptr: *anyopaque, group_id: u64, table_name: []const u8, token: []const u8, destination: []const u8) !?void {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        // Preparation opened the owner before the exclusive HA freeze. Never
        // resolve catalog metadata or open a competing owner inside that freeze.
        var lease = (try self.acquireIfPresent(group_id, table_name)) orelse return error.StorageKernelOwnerUnavailable;
        defer lease.deinit();
        try lease.owner().captureHotStandbySeedSnapshot(table_name, token, destination);
        return {};
    }

    fn prepareHotStandbySeedSnapshotGroupLocal(
        ptr: *anyopaque,
        group_id: u64,
        table_name: []const u8,
        deadline_ns: u64,
    ) !?void {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        var lease = self.acquire(group_id, table_name) catch |err| {
            std.log.warn("HA seed owner acquisition failed group_id={d} err={s}", .{ group_id, @errorName(err) });
            return err;
        };
        defer lease.deinit();
        try lease.owner().prepareHotStandbySeedSnapshot(table_name, deadline_ns);
        return {};
    }

    /// Prevent new admissions to every resident generation for a dropped
    /// group, then wait for already-admitted work to release its leases before
    /// the caller moves or deletes the physical root.
    fn retireGroupAndWait(
        self: *ProvisionedKernelOwnerSource,
        group_id: u64,
        table_name: []const u8,
    ) !void {
        if (group_id == 0) return error.InvalidArgument;
        var wait_io_impl = std.Io.Threaded.init(self.alloc, .{});
        defer wait_io_impl.deinit();
        const wait_io = wait_io_impl.io();
        const deadline_ns = platform_time.monotonicNs() +| 5 * std.time.ns_per_s;
        const name_filter: ?[]const u8 = if (table_name.len == 0) null else table_name;
        while (true) {
            var active = false;
            {
                lock(&self.mutex);
                defer self.mutex.unlock();
                for (self.entries.items) |entry| {
                    if (entry.group_id == group_id and (name_filter == null or std.mem.eql(u8, entry.table_name, name_filter.?))) entry.retired = true;
                }
                self.drainRetiredLocked(group_id, name_filter);
                for (self.entries.items) |entry| {
                    if (entry.group_id == group_id and (name_filter == null or std.mem.eql(u8, entry.table_name, name_filter.?))) active = true;
                }
            }
            if (!active) return;
            if (platform_time.monotonicNs() >= deadline_ns) return error.StorageBusy;
            try wait_io.sleep(std.Io.Duration.fromMilliseconds(1), .awake);
        }
    }

    fn prepareSnapshot(
        ptr: *anyopaque,
        request: storage_snapshot_source.PrepareRequest,
    ) !*anyopaque {
        _ = ptr;
        const snapshot = try client.Snapshot.prepare(.{
            .path = .fromSlice(request.path),
            .table_name = .fromSlice(request.table_name),
            .group_id = request.group_id,
            .lsm_root_generation = request.lsm_root_generation,
            .identity_table_id = request.identity.table_id,
            .identity_shard_id = request.identity.shard_id,
            .identity_range_id = request.identity.range_id,
            .schema_json = .fromSlice(request.schema_json),
            .indexes_json = .fromSlice(request.indexes_json),
            .encoded_snapshot = .fromSlice(request.encoded_snapshot),
            .projection_store = request.projection_store,
            .expected_applied_index = request.expected_applied_index,
        });
        return snapshot.handle orelse error.StorageKernelFailure;
    }

    const EncodedRestoreRequest = struct {
        alloc: std.mem.Allocator,
        manifest_json: []u8,
        request: abi.RestorePrepareRequest,
        cancellation: db_types.CancellationToken,

        fn cancelled(ptr: ?*anyopaque) callconv(.c) u8 {
            const token: *const db_types.CancellationToken = @ptrCast(@alignCast(ptr.?));
            return @intFromBool(token.isCancelled());
        }

        fn bindCancellation(self: *EncodedRestoreRequest) void {
            self.request.cancellation_ctx = &self.cancellation;
            self.request.cancellation_fn = cancelled;
        }

        pub fn deinit(self: *EncodedRestoreRequest) void {
            self.alloc.free(self.manifest_json);
            self.* = undefined;
        }
    };

    fn encodeRestoreRequest(
        self: *ProvisionedKernelOwnerSource,
        request: storage_snapshot_source.RestoreRequest,
    ) !EncodedRestoreRequest {
        const manifest_json = try std.json.Stringify.valueAlloc(self.alloc, request.manifest.*, .{
            .emit_null_optional_fields = false,
        });
        return .{
            .alloc = self.alloc,
            .manifest_json = manifest_json,
            .cancellation = request.cancellation,
            .request = .{
                .path = .fromSlice(request.path),
                .table_name = .fromSlice(request.table_name),
                .group_id = request.group_id,
                .lsm_root_generation = request.lsm_root_generation,
                .has_identity_namespace = @intFromBool(request.identity != null),
                .identity_table_id = if (request.identity) |identity| identity.table_id else 0,
                .identity_shard_id = if (request.identity) |identity| identity.shard_id else 0,
                .identity_range_id = if (request.identity) |identity| identity.range_id else 0,
                .backup_root = .fromSlice(request.backup_root),
                .backup_id = .fromSlice(request.manifest.backup_id),
                .artifact_backup_id = .fromSlice(request.artifact_backup_id),
                .source_identity = .fromSlice(request.source_identity),
                .snapshot_path = .fromSlice(request.shard.snapshot_path),
                .expected_artifact_size_bytes = request.shard.artifact_size_bytes,
                .expected_artifact_sha256 = .fromSlice(request.shard.artifact_sha256),
                .expected_native_manifest_size_bytes = request.shard.native_manifest_size_bytes,
                .expected_native_manifest_sha256 = .fromSlice(request.shard.native_manifest_sha256),
                .manifest_json = .fromSlice(manifest_json),
            },
        };
    }

    fn prepareRestore(
        ptr: *anyopaque,
        request: storage_snapshot_source.RestoreRequest,
    ) !storage_snapshot_source.RestorePreparation {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        var encoded = try self.encodeRestoreRequest(request);
        defer encoded.deinit();
        encoded.bindCancellation();
        return switch (try client.Snapshot.prepareRestore(encoded.request)) {
            .prepared => |snapshot| .{ .prepared = .{
                .source = self.snapshotSource(),
                .handle = snapshot.handle orelse return error.StorageKernelFailure,
            } },
            .already_imported => .already_imported,
        };
    }

    fn reconcileRestore(
        ptr: *anyopaque,
        request: storage_snapshot_source.RestoreRequest,
    ) !void {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        var encoded = try self.encodeRestoreRequest(request);
        defer encoded.deinit();
        encoded.bindCancellation();
        try client.Snapshot.reconcileRestore(encoded.request);
    }

    fn repairPublishedRestore(
        ptr: *anyopaque,
        request: storage_snapshot_source.RestoreRequest,
    ) !void {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        var encoded = try self.encodeRestoreRequest(request);
        defer encoded.deinit();
        encoded.bindCancellation();
        var lease = try self.acquire(request.group_id, request.table_name);
        defer lease.deinit();
        try lease.owner().repairRestore(&encoded.request);
    }

    fn promoteSnapshot(ptr: *anyopaque, snapshot_handle: *anyopaque) !void {
        _ = ptr;
        var snapshot = client.Snapshot{ .handle = snapshot_handle };
        try snapshot.promote();
    }

    fn publishPreparedSnapshot(ptr: *anyopaque, snapshot_handle: *anyopaque) !bool {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        var snapshot = client.Snapshot{ .handle = snapshot_handle };
        const durability_uncertain = try snapshot.publishPrepared();
        // The compiled storage context owns the caches used by every resident
        // table owner. The control-only caller cannot invalidate them through
        // its legacy DB-cache path, so make the physical publication boundary
        // explicit before a new owner can open the replacement generation.
        try self.ensureContextConfigured();
        try self.context.invalidateCaches();
        return durability_uncertain;
    }

    fn commitSnapshot(ptr: *anyopaque, snapshot_handle: *anyopaque) !void {
        _ = ptr;
        var snapshot = client.Snapshot{ .handle = snapshot_handle };
        try snapshot.commit();
    }

    fn rollbackSnapshot(ptr: *anyopaque, snapshot_handle: *anyopaque) !void {
        _ = ptr;
        var snapshot = client.Snapshot{ .handle = snapshot_handle };
        try snapshot.rollback();
    }

    fn destroySnapshot(ptr: *anyopaque, snapshot_handle: *anyopaque) void {
        _ = ptr;
        var snapshot = client.Snapshot{ .handle = snapshot_handle };
        snapshot.deinit();
    }

    /// Apply one already-committed local Raft batch without consulting the
    /// catalog from the apply thread. The descriptor is part of the replicated
    /// envelope, so every replica opens the same generation and identity.
    pub fn applyPreparedReplicatedBatchGroupLocal(
        self: *ProvisionedKernelOwnerSource,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        descriptor: descriptor_contract.Descriptor,
        req: db_types.BatchRequest,
    ) !void {
        const path = try std.fmt.allocPrint(alloc, "{s}/group-{d}/table-db", .{
            self.replica_root_dir,
            group_id,
        });
        defer alloc.free(path);
        const request_json = try table_writes.encodeStorageKernelBatchRequest(alloc, req);
        defer alloc.free(request_json);
        var lease = try self.acquireDescriptor(group_id, table_name, path, descriptor);
        defer lease.deinit();
        var response = try lease.owner().replicatedBatchJson(table_name, request_json);
        defer response.deinit();
    }

    /// Apply one exact committed Raft entry. The provider persists the log
    /// identity in the same physical batch as the mutation, making retries
    /// after an apply-watermark crash safe across the compiled boundary.
    pub fn applyPreparedReplicatedBatchGroupLocalAtRaftEntry(
        self: *ProvisionedKernelOwnerSource,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        descriptor: descriptor_contract.Descriptor,
        req: db_types.BatchRequest,
        raft_term: u64,
        raft_index: u64,
    ) !void {
        return self.applyPreparedReplicatedBatchClassified(alloc, group_id, table_name, descriptor, req, raft_term, raft_index, null);
    }

    pub fn applyPreparedReplicatedBatchClassified(
        self: *ProvisionedKernelOwnerSource,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        descriptor: descriptor_contract.Descriptor,
        req: db_types.BatchRequest,
        raft_term: u64,
        raft_index: u64,
        terminal_failure: ?*const fn (anyerror, db_types.BatchRequest) bool,
    ) !void {
        // The Raft progress driver owns the committed entry and its retry
        // checkpoint. Yield admission conflicts to it immediately: waiting for
        // another owner lease here stalls unrelated groups and can deadlock a
        // maintenance callback waiting for this same progress driver.
        // Document postimages and prepared intents derive field edges too.
        // Their pinned graph write plan must exist before ordered apply.
        const needs_index_catalog = req.graph_writes.len != 0 or req.graph_deletes.len != 0 or
            req.writes.len != 0 or req.deletes.len != 0 or req.transforms.len != 0 or req.transaction != null;
        var lease = if (!@import("builtin").is_test or self.apply_control_started.load(.acquire))
            try self.acquireApplyOnlyWithCatalog(group_id, table_name, descriptor, needs_index_catalog, .{ .term = raft_term, .index = raft_index })
        else blk: {
            // Direct owner tests and non-hosted callers have no progress
            // driver or borrowed control executor. Hosted Raft always binds
            // the control worker before attaching the state machine.
            const path = try std.fmt.allocPrint(alloc, "{s}/group-{d}/table-db", .{ self.replica_root_dir, group_id });
            defer alloc.free(path);
            break :blk self.acquireDescriptorOnce(group_id, table_name, path, descriptor, .shared, .resident, .{ .historical_raft_apply = true, .prepare_graph_indexes = needs_index_catalog }) catch |err| switch (err) {
                error.StorageKernelOwnerTransitionRequired => return error.StorageBusy,
                else => return err,
            };
        };
        defer lease.deinit();
        const request_json = try table_writes.encodeStorageKernelBatchRequest(alloc, req);
        defer alloc.free(request_json);
        var response = lease.owner().replicatedBatchAtRaftEntryJson(
            table_name,
            request_json,
            raft_term,
            raft_index,
        ) catch |err| {
            if (terminal_failure) |classify| {
                if (classify(err, req)) lease.entry.apply_handoff_until_ns.store(0, .release);
            }
            return err;
        };
        lease.entry.apply_handoff_until_ns.store(0, .release);
        defer response.deinit();
    }

    pub fn waitForCurrentSyncGroupLocal(
        self: *ProvisionedKernelOwnerSource,
        group_id: u64,
        table_name: []const u8,
        sync_level: db_types.SyncLevel,
    ) !void {
        return try self.waitForCurrentSyncGroupLocalWithCancellation(group_id, table_name, sync_level, .none);
    }

    pub fn waitForCurrentSyncGroupLocalWithCancellation(
        self: *ProvisionedKernelOwnerSource,
        group_id: u64,
        table_name: []const u8,
        sync_level: db_types.SyncLevel,
        cancellation: db_types.CancellationToken,
    ) !void {
        switch (sync_level) {
            .propose, .write => return,
            .full_text, .enrichments, .full_index => {},
        }
        const owner_sync_level: abi.SyncLevel = switch (sync_level) {
            .propose => .propose,
            .write => .write,
            .full_text => .full_text,
            .enrichments => .enrichments,
            .full_index => .full_index,
        };
        var target: abi.SyncTarget = .{};
        const Slice = struct {
            outer: db_types.CancellationToken,
            until: u64,
            fn cancelled(ptr: *const anyopaque) bool {
                const slice: *const @This() = @ptrCast(@alignCast(ptr));
                return slice.outer.isCancelled() or platform_time.monotonicNs() >= slice.until;
            }
        };
        while (true) {
            try cancellation.check();
            if (target.captured != 0 and platform_time.monotonicNs() >= target.deadline_ns) return error.Timeout;
            const complete = blk: {
                // Owner transitions may be prerequisites of derived progress.
                // Keep a fixed replay target, but never retain this lease for
                // the entire visibility wait and block those transitions.
                var lease = try self.acquire(group_id, table_name);
                defer lease.deinit();
                const slice = Slice{ .outer = cancellation, .until = @min(platform_time.monotonicNs() +| 50 * std.time.ns_per_ms, if (target.captured != 0) target.deadline_ns else std.math.maxInt(u64)) };
                lease.owner().waitForSyncTargetWithCancellation(table_name, owner_sync_level, &target, .{ .ptr = &slice, .is_cancelled_fn = Slice.cancelled }) catch |err| switch (err) {
                    // The storage owner preserves enrichment cancellation's
                    // typed identity across the native boundary. An expired
                    // local slice must yield the lease and resume; only the
                    // outer request token may cancel the whole barrier.
                    error.Canceled, error.EnrichmentWaitCanceled => break :blk false,
                    else => return err,
                };
                break :blk true;
            };
            if (complete) return;
            try cancellation.check();
            platform_time.sleepNs(std.time.ns_per_ms);
        }
    }

    pub fn applyHotStandbyReplicationRecordGroupLocal(
        self: *ProvisionedKernelOwnerSource,
        group_id: u64,
        table_name: []const u8,
        record: hot_standby_replication_record.RecordView,
    ) !void {
        var lease = try self.acquire(group_id, table_name);
        defer lease.deinit();
        try lease.owner().applyHotStandbyReplicationRecord(table_name, .{
            .record_kind = @backingInt(record.kind),
            .payload_codec = @backingInt(record.payload_codec),
            .flags = record.flags,
            .cluster_id = record.cluster_id,
            .shard_id = record.shard_id,
            .table_id = record.table_id,
            .timeline_id = record.timeline_id,
            .epoch = record.epoch,
            .lsn = record.lsn,
            .previous_lsn = record.previous_lsn,
            .commit_timestamp_ns = record.commit_timestamp_ns,
            .payload = record.payload,
        });
    }

    /// Read the persisted private bootstrap without asking the public catalog
    /// to invent a route for an unpublished owner. Warm reads pin the exact
    /// current generation; cold reads stay inside the compiled storage owner.
    pub fn readHotStandbyHiddenOwnerBootstrap(self: *ProvisionedKernelOwnerSource, alloc: std.mem.Allocator, group_id: u64, table_id: u64) !?std.json.Parsed(@import("antfly_local_sources").storage_db_restore_staging_contract.OwnerBootstrap) {
        try self.ensureContextConfigured();
        const generation = self.visibleRootGeneration(group_id);
        var resident: ?Lease = blk: {
            lock(&self.mutex);
            defer self.mutex.unlock();
            for (self.entries.items) |entry| {
                if (entry.group_id != group_id or entry.generation != generation or entry.retired or entry.closing) continue;
                if (!tryReserveEntryLeaseLocked(entry, .shared)) return error.StorageReadTemporarilyUnavailable;
                break :blk .{ .source = self, .entry = entry };
            }
            break :blk null;
        };
        defer if (resident) |*lease| lease.deinit();
        const path = try std.fmt.allocPrint(alloc, "{s}/group-{d}/table-db", .{ self.replica_root_dir, group_id });
        defer alloc.free(path);
        var output: abi.OwnedBytes = .{};
        try kernel_error_identity.statusToError(abi.antfly_storage_owner_hidden_restore_json(if (resident) |*lease| lease.owner().handle else null, &.{ .operation = .read_bootstrap, .context = self.context.handle, .path = .fromSlice(path), .table_id = table_id }, &output));
        defer abi.antfly_storage_owner_buffer_destroy(&output);
        if (generation != self.visibleRootGeneration(group_id)) return error.StorageKernelOwnerTransitionRequired;
        if (output.len == 0) return null;
        return try std.json.parseFromSlice(@import("antfly_local_sources").storage_db_restore_staging_contract.OwnerBootstrap, alloc, output.slice(), .{ .allocate = .alloc_always });
    }

    pub fn readHiddenInitialChildRecord(
        self: *ProvisionedKernelOwnerSource,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_id: u64,
    ) !?@import("antfly_local_sources").storage_db_relational_initial_child_publication.Record {
        try self.ensureContextConfigured();
        const generation = self.visibleRootGeneration(group_id);
        var resident: ?Lease = blk: {
            lock(&self.mutex);
            defer self.mutex.unlock();
            for (self.entries.items) |entry| {
                if (entry.group_id != group_id or entry.generation != generation or entry.retired or entry.closing) continue;
                if (!tryReserveEntryLeaseLocked(entry, .shared)) return error.StorageReadTemporarilyUnavailable;
                break :blk .{ .source = self, .entry = entry };
            }
            break :blk null;
        };
        defer if (resident) |*lease| lease.deinit();
        const path = try std.fmt.allocPrint(alloc, "{s}/group-{d}/table-db", .{ self.replica_root_dir, group_id });
        defer alloc.free(path);
        var output: abi.OwnedBytes = .{};
        try kernel_error_identity.statusToError(abi.antfly_storage_owner_hidden_restore_json(if (resident) |*lease| lease.owner().handle else null, &.{ .operation = .read_initial_child, .context = self.context.handle, .path = .fromSlice(path), .table_id = table_id }, &output));
        defer abi.antfly_storage_owner_buffer_destroy(&output);
        if (output.len == 0) return null;
        if (generation != self.visibleRootGeneration(group_id)) return error.InitialChildPublicationChanged;
        var parsed = try std.json.parseFromSlice(@import("antfly_local_sources").storage_db_relational_initial_child_publication.Record, alloc, output.slice(), .{ .ignore_unknown_fields = false });
        defer parsed.deinit();
        try parsed.value.validate();
        return parsed.value;
    }

    /// Trusted local retirement preflight only. Reads the cold AICH without
    /// assuming metadata's current table ID; the caller must still compare
    /// the exact ticket before any unlink or ACK.
    pub fn readInitialChildRetirementRecord(
        self: *ProvisionedKernelOwnerSource,
        alloc: std.mem.Allocator,
        group_id: u64,
    ) !?@import("antfly_local_sources").storage_db_relational_initial_child_publication.Record {
        return self.readHiddenInitialChildRecord(alloc, group_id, 0);
    }

    pub fn cancelColdInitialChildRetirementAtPath(self: *ProvisionedKernelOwnerSource, alloc: std.mem.Allocator, group_path: []const u8, expected: @import("antfly_local_sources").storage_db_relational_initial_child_publication.Record, cancel_revision: u64) !void {
        try self.ensureContextConfigured();
        const path = try std.fs.path.join(alloc, &.{ group_path, "table-db" });
        defer alloc.free(path);
        const payload = try std.json.Stringify.valueAlloc(alloc, .{ .expected = expected, .cancel_revision = cancel_revision }, .{});
        defer alloc.free(payload);
        var output: abi.OwnedBytes = .{};
        try kernel_error_identity.statusToError(abi.antfly_storage_owner_hidden_restore_json(null, &.{ .operation = .cancel_initial_child_retirement, .context = self.context.handle, .path = .fromSlice(path), .table_id = expected.namespace.table_id, .snapshot_token = .fromSlice(payload) }, &output));
        defer abi.antfly_storage_owner_buffer_destroy(&output);
    }

    /// The retirement worker holds the placement lease and drains all owners
    /// before its final check. A renamed root must be read at its exact trash
    /// path after a crash; resolving by group ID could inspect a replacement.
    pub fn readColdInitialChildRetirementRecordAtPath(
        self: *ProvisionedKernelOwnerSource,
        alloc: std.mem.Allocator,
        group_path: []const u8,
    ) !?@import("antfly_local_sources").storage_db_relational_initial_child_publication.Record {
        try self.ensureContextConfigured();
        const path = try std.fs.path.join(alloc, &.{ group_path, "table-db" });
        defer alloc.free(path);
        var output: abi.OwnedBytes = .{};
        try kernel_error_identity.statusToError(abi.antfly_storage_owner_hidden_restore_json(null, &.{
            .operation = .read_initial_child,
            .context = self.context.handle,
            .path = .fromSlice(path),
            .table_id = 0,
        }, &output));
        defer abi.antfly_storage_owner_buffer_destroy(&output);
        if (output.len == 0) return null;
        var parsed = try std.json.parseFromSlice(@import("antfly_local_sources").storage_db_relational_initial_child_publication.Record, alloc, output.slice(), .{ .ignore_unknown_fields = false });
        defer parsed.deinit();
        try parsed.value.validate();
        return parsed.value;
    }

    pub fn captureHotStandbySeedHiddenReplicaSnapshot(self: *ProvisionedKernelOwnerSource, alloc: std.mem.Allocator, table_name: []const u8, group_id: u64, scope: [32]u8, snapshot_token: []const u8, destination_root: []const u8) !void {
        var descriptor = (try self.cachedRestoreDescriptor(alloc, group_id, table_name, scope)) orelse return error.RestoreStagingScopeChanged;
        defer descriptor.deinit(alloc);
        const path = try std.fmt.allocPrint(alloc, "{s}/group-{d}/table-db", .{ self.replica_root_dir, group_id });
        defer alloc.free(path);
        var lease = try self.acquireDescriptor(group_id, table_name, path, descriptor.view());
        defer lease.deinit();
        var output: abi.OwnedBytes = .{};
        try kernel_error_identity.statusToError(abi.antfly_storage_owner_hidden_restore_json(lease.owner().handle, &.{ .operation = .capture_snapshot, .table_name = .fromSlice(table_name), .table_id = descriptor.descriptor.identity.table_id, .scope = scope, .snapshot_token = .fromSlice(snapshot_token), .destination_root = .fromSlice(destination_root) }, &output));
        defer abi.antfly_storage_owner_buffer_destroy(&output);
    }

    pub fn captureHotStandbySeedReplicaSnapshot(self: *ProvisionedKernelOwnerSource, table_name: []const u8, group_id: u64, snapshot_token: []const u8, destination_root: []const u8) !void {
        var lease = try self.acquire(group_id, table_name);
        defer lease.deinit();
        var output: abi.OwnedBytes = .{};
        try kernel_error_identity.statusToError(abi.antfly_storage_owner_hidden_restore_json(lease.owner().handle, &.{ .operation = .capture_public_snapshot, .table_name = .fromSlice(table_name), .table_id = lease.entry.identity.table_id, .snapshot_token = .fromSlice(snapshot_token), .destination_root = .fromSlice(destination_root) }, &output));
        defer abi.antfly_storage_owner_buffer_destroy(&output);
    }

    /// Hidden initial FK owners are already resident from the authenticated
    /// private placement projection. Public catalog lookup must not be used
    /// before the final metadata publication CAS.
    pub fn captureHotStandbySeedInitialChildReplicaSnapshot(self: *ProvisionedKernelOwnerSource, table_name: []const u8, group_id: u64, snapshot_token: []const u8, destination_root: []const u8) !void {
        var lease = try self.acquirePreparedOwner(group_id, table_name);
        defer lease.deinit();
        if (lease.entry.initial_child_bootstrap_json.len == 0) return error.InvalidInitialChildPublication;
        var output: abi.OwnedBytes = .{};
        try kernel_error_identity.statusToError(abi.antfly_storage_owner_hidden_restore_json(lease.owner().handle, &.{ .operation = .capture_public_snapshot, .table_name = .fromSlice(table_name), .table_id = lease.entry.identity.table_id, .snapshot_token = .fromSlice(snapshot_token), .destination_root = .fromSlice(destination_root) }, &output));
        defer abi.antfly_storage_owner_buffer_destroy(&output);
    }

    pub fn applyHotStandbyHiddenOwnerRecord(self: *ProvisionedKernelOwnerSource, alloc: std.mem.Allocator, group_id: u64, table_name: []const u8, scope: [32]u8, record: hot_standby_replication_record.RecordView) !void {
        var descriptor = (try self.cachedRestoreDescriptor(alloc, group_id, table_name, scope)) orelse return error.RestoreStagingScopeChanged;
        defer descriptor.deinit(alloc);
        const path = try std.fmt.allocPrint(alloc, "{s}/group-{d}/table-db", .{ self.replica_root_dir, group_id });
        defer alloc.free(path);
        var lease = try self.acquireDescriptor(group_id, table_name, path, descriptor.view());
        defer lease.deinit();
        try lease.owner().applyHotStandbyReplicationRecord(table_name, .{
            .record_kind = @backingInt(record.kind),
            .payload_codec = @backingInt(record.payload_codec),
            .flags = record.flags,
            .cluster_id = record.cluster_id,
            .shard_id = record.shard_id,
            .table_id = record.table_id,
            .timeline_id = record.timeline_id,
            .epoch = record.epoch,
            .lsn = record.lsn,
            .previous_lsn = record.previous_lsn,
            .commit_timestamp_ns = record.commit_timestamp_ns,
            .payload = record.payload,
        });
    }

    pub fn applyHotStandbyInitialChildOwnerRecord(self: *ProvisionedKernelOwnerSource, group_id: u64, table_name: []const u8, record: hot_standby_replication_record.RecordView) !void {
        var lease = try self.acquirePreparedOwner(group_id, table_name);
        defer lease.deinit();
        if (lease.entry.initial_child_bootstrap_json.len == 0 or lease.entry.identity.table_id != record.table_id or
            lease.entry.identity.shard_id != record.shard_id) return error.InitialChildPublicationChanged;
        try lease.owner().applyHotStandbyReplicationRecord(table_name, .{
            .record_kind = @backingInt(record.kind),
            .payload_codec = @backingInt(record.payload_codec),
            .flags = record.flags,
            .cluster_id = record.cluster_id,
            .shard_id = record.shard_id,
            .table_id = record.table_id,
            .timeline_id = record.timeline_id,
            .epoch = record.epoch,
            .lsn = record.lsn,
            .previous_lsn = record.previous_lsn,
            .commit_timestamp_ns = record.commit_timestamp_ns,
            .payload = record.payload,
        });
    }

    const BackupShardWire = struct {
        group_id: u64,
        range_id: u64 = 0,
        doc_identity_shard_id: u64 = 0,
        doc_identity_range_id: u64 = 0,
        split_attempt_epoch: u64 = 0,
        start_key: []const u8,
        end_key: ?[]const u8 = null,
        snapshot_path: []const u8,
        artifact_size_bytes: u64 = 0,
        artifact_sha256: []const u8 = "",
        native_manifest_size_bytes: u64 = 0,
        native_manifest_sha256: []const u8 = "",
        accepted_generation_summary: []const backup_contract.SourceGenerationAdmissionSummaryEntry = &.{},
        accepted_generation_summary_digest: ?[32]u8 = null,
    };

    fn backupTableGroupLocal(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        plan: backup_contract.TableBackupPlan,
    ) !?[]backup_contract.ShardSnapshot {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        try plan.ensureActive();
        var lease = try self.acquire(group_id, table_name);
        defer lease.deinit();
        const cohort_json = if (plan.relational_cohort_fence) |fence| try std.json.Stringify.valueAlloc(alloc, fence, .{}) else null;
        defer if (cohort_json) |json| alloc.free(json);
        const handle = try backup_contract.sealedHandleForGroup(plan.sealed_handles, group_id);
        const handle_json = if (handle) |sealed| try std.json.Stringify.valueAlloc(alloc, sealed.handle, .{}) else null;
        defer if (handle_json) |json| alloc.free(json);
        var cancellation = plan.cancellation;
        var response = try lease.owner().backupWithControl(.{
            .table_name = .fromSlice(table_name),
            .backup_root = .fromSlice(plan.backup_root),
            .backup_id = .fromSlice(plan.backup_id),
            .format = @backingInt(switch (plan.format) {
                .native => abi.BackupFormat.native,
                .portable => abi.BackupFormat.portable,
            }),
            .cohort_json = .fromSlice(cohort_json orelse ""),
            .sealed_handle_json = .fromSlice(handle_json orelse ""),
            .execution_deadline_ns = plan.deadline_ns orelse 0,
            .has_execution_deadline = @intFromBool(plan.deadline_ns != null),
            .cancellation_ctx = &cancellation,
            .cancellation_fn = cancellationTokenRequested,
        });
        defer response.deinit();
        var parsed = try std.json.parseFromSlice(
            []BackupShardWire,
            alloc,
            response.bytes(),
            .{},
        );
        defer parsed.deinit();
        if (parsed.value.len != 1 or parsed.value[0].group_id != group_id)
            return error.StorageKernelFailure;
        const shards = try alloc.alloc(backup_contract.ShardSnapshot, parsed.value.len);
        var initialized: usize = 0;
        errdefer {
            for (shards[0..initialized]) |shard| shard.deinit(alloc);
            alloc.free(shards);
        }
        for (parsed.value, 0..) |shard, i| {
            const start_key = try alloc.dupe(u8, shard.start_key);
            errdefer alloc.free(start_key);
            const end_key = if (shard.end_key) |value| try alloc.dupe(u8, value) else null;
            errdefer if (end_key) |value| alloc.free(value);
            const snapshot_path = try alloc.dupe(u8, shard.snapshot_path);
            errdefer alloc.free(snapshot_path);
            const artifact_sha256 = if (shard.artifact_sha256.len > 0)
                try alloc.dupe(u8, shard.artifact_sha256)
            else
                "";
            errdefer if (artifact_sha256.len > 0) alloc.free(@constCast(artifact_sha256));
            const native_manifest_sha256 = if (shard.native_manifest_sha256.len > 0)
                try alloc.dupe(u8, shard.native_manifest_sha256)
            else
                "";
            errdefer if (native_manifest_sha256.len > 0) alloc.free(@constCast(native_manifest_sha256));
            const accepted_generation_summary = try table_writes.cloneAcceptedGenerationSummary(alloc, shard.accepted_generation_summary);
            errdefer {
                for (accepted_generation_summary) |entry| {
                    alloc.free(entry.child_table_name);
                    alloc.free(entry.constraint_name);
                }
                if (accepted_generation_summary.len != 0) alloc.free(@constCast(accepted_generation_summary));
            }
            shards[i] = .{
                .group_id = shard.group_id,
                .range_id = shard.range_id,
                .doc_identity_shard_id = shard.doc_identity_shard_id,
                .doc_identity_range_id = shard.doc_identity_range_id,
                .split_attempt_epoch = shard.split_attempt_epoch,
                .start_key = start_key,
                .end_key = end_key,
                .snapshot_path = snapshot_path,
                .artifact_size_bytes = shard.artifact_size_bytes,
                .artifact_sha256 = artifact_sha256,
                .native_manifest_size_bytes = shard.native_manifest_size_bytes,
                .native_manifest_sha256 = native_manifest_sha256,
                .accepted_generation_summary = accepted_generation_summary,
                .accepted_generation_summary_digest = shard.accepted_generation_summary_digest,
            };
            initialized += 1;
        }
        return shards;
    }

    fn backupPinControl(ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8, group_id: u64, input: @import("antfly_local_sources").storage_db_native_backup_seal_contract.Request, control: backup_contract.BackupOperationControl) !?[]u8 {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        try control.ensureActive();
        const json = try std.json.Stringify.valueAlloc(alloc, input, .{});
        defer alloc.free(json);
        var cancellation = control.cancellation;
        const native_control: abi.ControlledJsonOperationRequest = .{
            .table_name = .fromSlice(table_name),
            .request_json = .fromSlice(json),
            .execution_deadline_ns = control.deadline_ns,
            .has_execution_deadline = 1,
            .cancellation_ctx = &cancellation,
            .cancellation_fn = cancellationTokenRequested,
        };
        if (input != .seal) {
            try self.ensureContextConfigured();
            var response = try self.context.reclaimBackupPinJson(.{ .control = native_control, .replica_root = .fromSlice(self.replica_root_dir), .group_id = group_id });
            defer response.deinit();
            return try alloc.dupe(u8, response.bytes());
        }
        var lease = try self.acquireWithControls(group_id, table_name, .{ .execution_deadline_ns = control.deadline_ns, .cancellation = control.cancellation });
        defer lease.deinit();
        var response = try lease.owner().backupPinControlJson(native_control);
        defer response.deinit();
        return try alloc.dupe(u8, response.bytes());
    }

    /// Private lifecycle bridge: materialize from the admitted durable pin,
    /// then return its certificate for a separate replicated publication CAS.
    pub fn prepareOnlineSourcePublication(self: *ProvisionedKernelOwnerSource, alloc: std.mem.Allocator, group_id: u64, table_name: []const u8, scope: @import("antfly_local_sources").storage_db_online_source_contract.Scope, context: @import("antfly_local_sources").api_operation.RequestContext) !@import("antfly_local_sources").storage_source_snapshot.Certificate {
        try context.ensureActive();
        try scope.validate();
        if (scope.fence.owner_group_id != group_id) return error.OnlineSourceScopeChanged;
        const json = try std.json.Stringify.valueAlloc(alloc, scope, .{});
        defer alloc.free(json);
        const native_context = try platformDeadlineContext(context);
        var cancellation = context.cancellation;
        var lease = try self.acquireWithControls(group_id, table_name, .{ .execution_deadline_ns = native_context.deadline_ns, .cancellation = cancellation });
        defer lease.deinit();
        try context.ensureActive();
        var response = try lease.owner().prepareSourcePinPublicationJson(.{ .table_name = .fromSlice(table_name), .request_json = .fromSlice(json), .execution_deadline_ns = native_context.deadline_ns orelse 0, .has_execution_deadline = @intFromBool(native_context.deadline_ns != null), .cancellation_ctx = &cancellation, .cancellation_fn = cancellationTokenRequested });
        defer response.deinit();
        var parsed = try std.json.parseFromSlice(@import("antfly_local_sources").storage_source_snapshot.Certificate, alloc, response.bytes(), .{});
        defer parsed.deinit();
        _ = try parsed.value.encode();
        if (!parsed.value.cut.namespace.eql(scope.fence.namespace)) return error.SourceSnapshotCutMismatch;
        try context.ensureActive();
        return parsed.value;
    }

    pub fn onlineSourceArtifact(self: *ProvisionedKernelOwnerSource, alloc: std.mem.Allocator, group_id: u64, table_name: []const u8, request: @import("antfly_local_sources").storage_db_source_artifact_transfer.Request, context: @import("antfly_local_sources").api_operation.RequestContext) ![]u8 {
        try context.ensureActive();
        try request.scope().validate();
        if (request.scope().fence.owner_group_id != group_id) return error.OnlineSourceScopeChanged;
        const json = try std.json.Stringify.valueAlloc(alloc, request, .{});
        defer alloc.free(json);
        if (json.len > 2 * 1024 * 1024) return error.InvalidSourceSnapshot;
        const native_context = try platformDeadlineContext(context);
        var cancellation = context.cancellation;
        var lease = try self.acquireWithControls(group_id, table_name, .{ .execution_deadline_ns = native_context.deadline_ns, .cancellation = cancellation });
        defer lease.deinit();
        try context.ensureActive();
        var response = try lease.owner().sourceArtifactJson(.{ .table_name = .fromSlice(table_name), .request_json = .fromSlice(json), .execution_deadline_ns = native_context.deadline_ns orelse 0, .has_execution_deadline = @intFromBool(native_context.deadline_ns != null), .cancellation_ctx = &cancellation, .cancellation_fn = cancellationTokenRequested });
        defer response.deinit();
        try context.ensureActive();
        return alloc.dupe(u8, response.bytes());
    }

    pub fn onlineMergeIo(self: *ProvisionedKernelOwnerSource, alloc: std.mem.Allocator, group_id: u64, table_name: []const u8, request: @import("antfly_local_sources").storage_db_online_merge_io_contract.Request, context: @import("antfly_local_sources").api_operation.RequestContext) ![]u8 {
        try context.ensureActive();
        try request.validate();
        if (request.ownerGroup() != group_id) return error.OnlineSourceScopeChanged;
        // An immutable artifact may be served by another donor replica. Its
        // inner published-ledger scope/certificate is the authority, not a
        // new current read cut. All row/status operations require read-index.
        if (request.operation != .artifact) try feature_reads.FeatureReads.init(self.read_safety_barrier).prepareLookupWithConsistency(group_id, "", .{
            .execution_deadline_ns = context.deadline_ns,
            .execution_io = context.deadline_io,
            .cancellation = context.cancellation,
        }, .read_index);
        const json = try std.json.Stringify.valueAlloc(alloc, request, .{});
        defer alloc.free(json);
        if (json.len > @import("online_merge_io.zig").contract.max_request_bytes) return error.InvalidMergePage;
        const native_context = try platformDeadlineContext(context);
        var cancellation = context.cancellation;
        // Lifecycle I/O addresses the durable physical owner, which outlives
        // its serving route after cutover. Borrow the already admitted owner
        // without re-resolving that removed route. The read-index above and
        // the native owner's exact namespace/published-ledger scope checks
        // still authorize every operation; ordinary query opens retain their
        // catalog descriptor checks. Cold owners are prepared independently
        // by placement recovery, never by an unbounded admin read here.
        var lease = self.acquirePreparedOwner(group_id, table_name) catch
            try self.acquireWithControls(group_id, table_name, .{ .execution_deadline_ns = native_context.deadline_ns, .cancellation = cancellation });
        defer lease.deinit();
        try context.ensureActive();
        var response = try lease.owner().onlineMergeIoJson(.{ .table_name = .fromSlice(table_name), .request_json = .fromSlice(json), .execution_deadline_ns = native_context.deadline_ns orelse 0, .has_execution_deadline = @intFromBool(native_context.deadline_ns != null), .cancellation_ctx = &cancellation, .cancellation_fn = cancellationTokenRequested });
        defer response.deinit();
        try context.ensureActive();
        return alloc.dupe(u8, response.bytes());
    }

    pub fn exclusiveLeaseForTest(self: *ProvisionedKernelOwnerSource, group: u64) !Lease {
        if (!@import("builtin").is_test) @compileError("test fixture only");
        const until = platform_time.monotonicNs() +| std.time.ns_per_s;
        while (platform_time.monotonicNs() < until) {
            if (self.mutex.tryLock()) {
                defer self.mutex.unlock();
                for (self.entries.items) |entry| {
                    if (entry.group_id != group or entry.retired or entry.closing or entry.transient_retirement_pending) continue;
                    if (tryReserveEntryLeaseLocked(entry, .exclusive_if_idle))
                        return .{ .source = self, .entry = entry, .exclusive = true };
                }
            }
            try std.Io.sleep(std.testing.io, .fromMilliseconds(1), .awake);
        }
        return error.TestOwnerBusy;
    }

    pub fn ownerCountForTest(self: *ProvisionedKernelOwnerSource) usize {
        lock(&self.mutex);
        defer self.mutex.unlock();
        return self.entries.items.len;
    }

    // The registry remembers the latest observed revision even for a
    // closed owner. A delayed lookup may borrow an unchanged live owner
    // but must never reopen one from its earlier definition.
    fn observeCatalogLocked(self: *ProvisionedKernelOwnerSource, group: u64, incoming: metadata_api.CatalogRoutingChangeToken) !bool {
        const slot = try self.catalog_observations.getOrPut(self.alloc, group);
        if (slot.found_existing) {
            const current = slot.value_ptr.*;
            if (incoming.authorityEql(current) and incoming.revision < current.revision) return false;
        }
        slot.value_ptr.* = incoming;
        return true;
    }

    /// A structural queue entry alone leaves a window for retired models
    /// to publish. Fence delayed descriptor admissions, then refresh just
    /// the running publishers using one point snapshot for the whole table.
    fn refreshArtifactPublishers(ptr: *anyopaque, alloc: std.mem.Allocator, table: []const u8, table_id: u64, request: request_operation.RequestContext) !void {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        const context = try platformDeadlineContext(request);
        const controls = ReadControls{ .execution_deadline_ns = context.deadline_ns, .cancellation = context.cancellation };
        // A concurrent acquisition can advance the catalog observation
        // between the point capture and lease admission, even for a change
        // to another table. Drop *all* leases and the old snapshot before
        // taking a fresh cut. Never replay the catalog mutation.
        const budget = controls.catalogBudget(self.catalog);
        for (0..3) |_| {
            try controls.check();
            if (try self.refreshArtifactPublishersOnce(alloc, table, table_id, controls, budget)) return;
        }
        return error.StorageKernelOwnerStaleDescriptor;
    }

    fn refreshArtifactPublishersOnce(
        self: *ProvisionedKernelOwnerSource,
        alloc: std.mem.Allocator,
        table: []const u8,
        table_id: u64,
        controls: ReadControls,
        budget: table_catalog.RoutingBudget,
    ) !bool {
        var snapshot = try table_catalog.captureOwnerTable(self.catalog, table, budget);
        defer snapshot.deinit();
        const record = table_catalog.findTableByName(snapshot.value.tables, table) orelse return error.TableNotFound;
        if (record.table_id != table_id) return error.StorageKernelOwnerStaleDescriptor;
        const observation = table_catalog.ownerObservation(snapshot.value);

        // Keep lock holds short even for many cold shards. Take the census
        // after all updates so it includes any open that raced the fence.
        var groups = std.mem.window(@import("../metadata/table_manager.zig").RangeRecord, snapshot.value.ranges, 64, 64);
        while (groups.next()) |ranges| {
            try controls.check();
            lock(&self.mutex.state);
            defer self.mutex.unlock();
            if (self.quiescing) return error.Canceled;
            for (ranges) |range| {
                // A newer observation already fences delayed cold opens.
                // Live publishers still require exact descriptor admission.
                if (range.table_id == table_id) _ = try self.observeCatalogLocked(range.group_id, observation);
            }
        }

        var targets: std.AutoHashMapUnmanaged(u64, bool) = .empty;
        defer targets.deinit(alloc);
        {
            lock(&self.mutex.state);
            defer self.mutex.unlock();
            if (self.quiescing) return error.Canceled;
            for (self.mutex.reservations.openings) |slot| {
                const active = slot orelse continue;
                if (active.table_id == table_id) try targets.put(alloc, active.group, false);
            }
            for (self.entries.items) |entry| {
                if (entry.identity.table_id != table_id or !std.mem.eql(u8, entry.table_name, table)) continue;
                try targets.put(alloc, entry.group_id, entry.resident);
            }
        }
        for (snapshot.value.ranges) |range| {
            if (targets.count() == 0) break;
            if (range.table_id != table_id) continue;
            const target = targets.fetchRemove(range.group_id) orelse continue;
            try controls.check();
            var projection = try table_catalog.descriptorProjectionFromTableRange(self.alloc, record.*, range);
            projection.catalog_observation = observation;
            var descriptor = try self.loadDescriptorFromProjection(self.alloc, range.group_id, projection);
            defer descriptor.deinit(self.alloc);
            var lease = self.acquireDescriptorWithMode(range.group_id, table, descriptor.path, descriptor.view(), false, if (target.value) .resident else .transient, descriptor.readControls(controls)) catch |err| switch (err) {
                error.StorageKernelOwnerStaleDescriptor => return false,
                else => return err,
            };
            defer lease.deinit();
            if (!target.value) lease.requestTransientRetirement();
        }
        if (targets.count() != 0) return error.StorageKernelOwnerStaleDescriptor;
        return true;
    }

    /// Pre-open the same resident owner used by reads and writes. Warmup must
    /// not create a second status-only DB in the distributed compilation unit;
    /// acquiring and releasing the owner performs descriptor validation
    /// without opening a second DB in distributed code.
    pub fn warmTableGroup(
        self: *ProvisionedKernelOwnerSource,
        group_id: u64,
        table_name: []const u8,
    ) !void {
        var descriptor = try self.loadDescriptor(self.alloc, group_id, table_name);
        defer descriptor.deinit(self.alloc);
        var lease = try self.acquireDescriptorWithMode(group_id, table_name, descriptor.path, descriptor.view(), false, .transient, descriptor.readControls(.{}));
        defer lease.deinit();
        // Warmup can overlap startup catch-up or foreground admission. Retire
        // only a transient owner, while the lease still pins it. Borrowing
        // observers drain before close; foreground adoption retains it.
        // Never retire by group after
        // releasing the lease: that can close another operation's owner.
        lease.requestTransientRetirement();
    }

    /// Prepare a cold lifecycle owner on the control lane and retain it for
    /// the next bounded merge turn. Unlike speculative startup warmup, that
    /// turn needs the owner to survive after this lease drains. Descriptor
    /// validation still uses the current catalog/lifecycle contract; ordinary
    /// replica retirement and source teardown retain ownership of closing it.
    pub fn prepareOnlineMergeOwner(self: *ProvisionedKernelOwnerSource, group_id: u64, table_name: []const u8) !void {
        var descriptor = try self.loadDescriptor(self.alloc, group_id, table_name);
        defer descriptor.deinit(self.alloc);
        var lease = try self.acquireDescriptorWithMode(group_id, table_name, descriptor.path, descriptor.view(), false, .resident, descriptor.readControls(.{}));
        defer lease.deinit();
    }

    /// Apply the latest catalog schema/index contract to the already-resident
    /// physical group owner, or open that owner with the contract when absent.
    /// Routing and catalog selection remain in distributed control.
    pub fn reconcileTableGroup(
        self: *ProvisionedKernelOwnerSource,
        group_id: u64,
        table_name: []const u8,
    ) !abi.ReconcileResult {
        return try self.reconcileTableGroupStep(group_id, table_name, null, false);
    }

    /// Advance at most one durable index-repair intent in addition to the
    /// desired-state pass. Node scheduling decides when to request that work.
    pub fn reconcileTableGroupStep(
        self: *ProvisionedKernelOwnerSource,
        group_id: u64,
        table_name: []const u8,
        target_index_name: ?[]const u8,
        advance_index_repair: bool,
    ) !abi.ReconcileResult {
        return try self.reconcileTableGroupStepWithRetention(
            group_id,
            table_name,
            target_index_name,
            advance_index_repair,
            true,
        );
    }

    fn reconcileTableGroupStepWithRetention(
        self: *ProvisionedKernelOwnerSource,
        group_id: u64,
        table_name: []const u8,
        target_index_name: ?[]const u8,
        advance_index_repair: bool,
        retain_cold_owner: bool,
    ) !abi.ReconcileResult {
        var descriptor = try self.loadDescriptor(self.alloc, group_id, table_name);
        defer descriptor.deinit(self.alloc);
        var lease = (try self.acquireDescriptorForReconcile(
            group_id,
            table_name,
            descriptor.path,
            descriptor.view(),
            retain_cold_owner or advance_index_repair,
            if (retain_cold_owner) .resident else .transient,
            descriptor.readControls(.{}),
        )) orelse return .{ .state = .busy };
        defer lease.deinit();
        errdefer lease.requestTransientRetirement();
        const result = lease.owner().reconcile(
            table_name,
            descriptor.schema_json,
            descriptor.indexes_json,
            target_index_name,
            advance_index_repair,
        ) catch |err| {
            lease.retireAfterConfigurationFailure();
            return err;
        };
        self.noteWholeCatalogReconciled(lease.entry, target_index_name, result.state);
        if (!retain_cold_owner) lease.requestTransientRetirement();
        return result;
    }

    fn noteWholeCatalogReconciled(self: *ProvisionedKernelOwnerSource, entry: *Entry, target_index_name: ?[]const u8, state: abi.ReconcileState) void {
        // A named repair cannot prove the full catalog contract, and busy or
        // degraded outcomes cannot release public admission. The periodic
        // full-table pass retries after the physical fence lifts.
        if (target_index_name != null or (state != .complete and state != .repair_pending)) return;
        lock(&self.mutex.state);
        entry.catalog_deferred = false;
        self.mutex.unlock();
    }

    fn reconcileTableGroupLocal(
        ptr: *anyopaque,
        group_id: u64,
        table_name: []const u8,
        target_index_name: ?[]const u8,
        advance_index_repair: bool,
    ) !?table_write_source.LocalStructuralReconcileResult {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        const result = try self.reconcileTableGroupStep(
            group_id,
            table_name,
            target_index_name,
            advance_index_repair,
        );
        return localStructuralReconcileResult(result);
    }

    fn localStructuralReconcileResult(
        result: abi.ReconcileResult,
    ) table_write_source.LocalStructuralReconcileResult {
        return .{
            .state = switch (result.state) {
                .complete => .complete,
                .repair_pending => .repair_pending,
                .busy => .busy,
                .degraded => .degraded,
                .restore_repair_pending => .restore_repair_pending,
            },
            .indexes_added = result.indexes_added,
            .indexes_removed = result.indexes_removed,
            .indexes_pending = result.indexes_pending,
            .repair_discovered = result.repair_discovered,
            .repair_attempted = result.repair_attempted,
            .repair_repaired = result.repair_repaired,
            .repair_remaining = result.repair_remaining,
            .repair_terminal = result.repair_terminal,
            .repair_paused = result.repair_paused,
            .repair_busy = result.repair_busy,
            .repair_continuation = result.repair_continuation != 0,
            .repair_disk_waits = result.repair_disk_waits,
            .next_retry_at_ms = result.next_retry_at_ms,
            .restore_repair_attempted = result.restore_repair_attempted,
            .restore_repair_progressed = result.restore_repair_progressed,
            .restore_repair_pending = result.restore_repair_pending,
        };
    }

    fn reconcileTableGroupLocalTransient(
        ptr: *anyopaque,
        group_id: u64,
        table_name: []const u8,
        target_index_name: ?[]const u8,
        advance_index_repair: bool,
    ) !?table_write_source.LocalStructuralReconcileResult {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        const result = try self.reconcileTableGroupStepWithRetention(
            group_id,
            table_name,
            target_index_name,
            advance_index_repair,
            false,
        );
        return localStructuralReconcileResult(result);
    }

    const RepairControlsBridge = struct {
        options: db_types.ArtifactRepairRunOptions,
        deadline_ns: u64 = 0,

        fn cancelled(ptr: ?*anyopaque) callconv(.c) u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr.?));
            return @intFromBool(self.options.cancelled());
        }
        fn yieldRequested(ptr: ?*anyopaque) callconv(.c) u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr.?));
            return @intFromBool(if (self.options.yield_check) |check| check.requested() else platform_time.monotonicNs() >= self.deadline_ns);
        }
        fn activationAllowed(ptr: ?*anyopaque) callconv(.c) u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr.?));
            return @intFromBool(if (self.options.activation_check) |check| check.current() catch false else true);
        }
        fn wire(self: *@This()) abi.RepairControls {
            self.deadline_ns = platform_time.monotonicNs() +| 50 * std.time.ns_per_ms;
            return .{
                .context = self,
                .cancelled = cancelled,
                .yield_requested = yieldRequested,
                .activation_allowed = activationAllowed,
                .owner_epoch = self.options.owner_epoch,
                .capacity_domain_lo = @truncate(self.options.capacity_domain_id),
                .capacity_domain_hi = @truncate(self.options.capacity_domain_id >> 64),
                .estimated_candidate_bytes = self.options.estimated_candidate_bytes,
                .max_activation_gap_sequences = self.options.max_activation_gap_sequences,
                .max_convergence_rounds = self.options.max_convergence_rounds,
                .max_activation_pause_ms = self.options.max_activation_pause_ms,
            };
        }
    };

    fn tryPinStartupOwner(self: *ProvisionedKernelOwnerSource, group: u64, table: []const u8, descriptor: descriptor_contract.Descriptor) ?Lease {
        if (!self.mutex.tryLock()) return null;
        defer self.mutex.unlock();
        for (self.entries.items) |entry| {
            if (entry.group_id != group or !std.mem.eql(u8, entry.table_name, table)) continue;
            if (entry.opened_for_historical_apply or !exactApplyDescriptor(entry, descriptor)) return null;
            return self.borrowEntryLocked(entry) catch null;
        }
        return null;
    }

    const StartupRetry = enum { abandon, busy, reader_conflict };

    const StartupOwnerPublication = struct {
        reader_conflict: bool = false,
        source: *ProvisionedKernelOwnerSource,
        group: u64,
        table: []const u8,
        descriptor: *LoadedDescriptor,
        options: db_types.ArtifactRepairRunOptions,
        lease: ?*Lease = null,
        failure: ?anyerror = null,
        trace_id: ?u64,

        fn declined(self: *@This(), reason: []const u8) bool {
            if (self.trace_id) |id| std.log.info("antfly_stall_owner_publication id={d} group={d} reason={s} at_ns={d}", .{
                id, self.group, reason, platform_time.monotonicNs(),
            });
            return false;
        }

        fn admit(ctx: ?*anyopaque) callconv(.c) u8 {
            const self: *@This() = @ptrCast(@alignCast(ctx.?));
            return @intFromBool(self.begin() catch |err| {
                self.failure = err;
                return 0;
            });
        }

        fn currentCatalog(self: *@This()) !bool {
            const source = self.source;
            const d = self.descriptor;
            const deadline = self.options.admission_deadline_ns;
            if (d.catalog_observation) |before| {
                var current = source.loadDescriptorForAdmission(source.alloc, self.group, self.table, source.catalog.budget(deadline), true) catch |err| switch (err) {
                    error.StorageReadTemporarilyUnavailable => return self.declined("catalog_unavailable"),
                    error.CatalogRoutingUnavailable => try source.loadDescriptorWithDeadline(source.alloc, self.group, self.table, deadline),
                    else => return err,
                };
                defer current.deinit(source.alloc);
                if (current.generation != d.generation) return self.declined("root_generation_changed");
                if (!current.identity.eql(d.identity)) return self.declined("range_identity_changed");
                if (current.catalog_observation == null or !std.meta.eql(before, current.catalog_observation.?)) return self.declined("catalog_changed");
            } else {
                std.debug.assert(self.lease == null);
                var fresh = try source.loadDescriptorWithDeadline(source.alloc, self.group, self.table, deadline);
                std.mem.swap(LoadedDescriptor, &fresh, d);
                fresh.deinit(source.alloc);
            }
            return true;
        }

        fn begin(self: *@This()) !bool {
            self.reader_conflict = false;
            if (self.options.cancelled()) return error.Canceled;
            if (self.options.yield_check) |check| if (check.requested()) return self.declined("foreground_waiter");
            const fence = self.options.startup_publication.?;
            if (!fence.try_begin(fence.ptr)) return self.declined("group_admission");
            if (!try self.currentCatalog()) return false;
            if (self.lease) |pin| if (self.tryPromote(pin)) |reason| return self.declined(reason);
            return true;
        }

        // A successful whole-catalog turn is a structural proof, never a
        // cached progress result. Exclusive admission invalidates the proof.
        // A shared pin keeps the owner alive through the fresh status read.
        fn canInspect(self: *const @This(), pin: *const Lease) ?bool {
            if (!self.source.mutex.tryLock()) return null;
            defer self.source.mutex.unlock();
            const e = pin.entry;
            if (e.exclusive_active or e.exclusive_pending or e.retired or e.closing or e.transient_retirement_pending) return null;
            if (e.catalog_deferred or e.opened_for_historical_apply or e.repair_target != null or
                self.descriptor.catalog_observation == null or
                !std.meta.eql(e.repair_catalog, self.descriptor.catalog_observation) or
                !exactApplyDescriptor(e, self.descriptor.view())) return false;
            const prior = e.repair_configuration orelse return false;
            return prior.indexes_pending == 0 and prior.restore_repair_pending == 0 and
                (prior.state == .complete or prior.state == .repair_pending);
        }

        // Capture the decision under the registry lock and log after releasing
        // it. Tracing must not extend admission waits for unrelated groups.
        fn tryPromote(self: *@This(), pin: *Lease) ?[]const u8 {
            self.reader_conflict = false;
            const source = self.source;
            if (!source.mutex.tryLock()) return "owner_registry";
            defer source.mutex.unlock();
            const e = pin.entry;
            const sole = @import("owner_apply_pins.zig").solePreparationPin(&e.active_users, &e.pending_apply_releases);
            if (e.exclusive_active or e.exclusive_pending) return "exclusive_owner";
            if (e.retired or e.closing or e.transient_retirement_pending) return "retiring_owner";
            if (!exactApplyDescriptor(e, self.descriptor.view())) return "owner_descriptor";
            if (!sole) {
                // Only a live lease prevented promotion. Keep the exact
                // current primary through the next inspection. No prepared
                // state transfers and the next attempt repeats every fence.
                self.reader_conflict = !e.catalog_deferred and !e.opened_for_historical_apply;
                return "other_owner_leases";
            }
            e.repair_configuration = null;
            e.exclusive_active = true;
            pin.exclusive = true;
            return null;
        }
    };

    fn reconcileTableGroupLocalObserved(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        target_index_name: ?[]const u8,
        advance_index_repair: bool,
        repair_options: db_types.ArtifactRepairRunOptions,
        retain_cold_owner: bool,
    ) !?table_write_source.LocalStructuralReconcileObservation {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        const trace = db_types.write_stall_trace;
        const trace_id = if (trace.enabled()) trace.nextId() else null;
        const report = struct {
            fn phase(id: ?u64, group: u64, name: []const u8) void {
                if (id) |n| std.log.info("antfly_stall_owner_reconcile id={d} group={d} phase={s} at_ns={d}", .{ n, group, name, platform_time.monotonicNs() });
            }
        }.phase;
        defer report(trace_id, group_id, "returned");
        report(trace_id, group_id, "descriptor");
        if (repair_options.cancelled()) return error.Canceled;
        if (repair_options.yield_check) |check| if (check.requested()) return .{ .result = .{ .state = .busy } };
        var descriptor = try self.loadDescriptorWithDeadline(self.alloc, group_id, table_name, repair_options.admission_deadline_ns);
        defer descriptor.deinit(self.alloc);
        const can_stage = repair_options.startup_publication != null and descriptor.catalog_observation != null and
            !advance_index_repair and target_index_name == null and descriptor.schema_json.len != 0 and OpeningLookup.ordinary(descriptor.view());
        var shared: ?Lease = if (can_stage) self.tryPinStartupOwner(group_id, table_name, descriptor.view()) else null;
        var opened_transient = false;
        var retry_preparation: StartupRetry = .abandon;
        defer if (shared) |*pin| {
            // Successful publication transfers the lease below. On every other
            // exit the pin still fences the root through physical retirement.
            const fence = repair_options.startup_publication.?;
            if (fence.abandon) |abandon| abandon(fence.ptr);
            report(trace_id, group_id, "release_preparation_pin");
            pin.releaseStartupPreparation(opened_transient, retry_preparation);
            report(trace_id, group_id, "released_preparation_pin");
        };
        var staged_result: ?abi.ReconcileResult = null;
        var publication = StartupOwnerPublication{
            .source = self,
            .group = group_id,
            .table = table_name,
            .descriptor = &descriptor,
            .options = repair_options,
            .trace_id = trace_id,
        };
        if (can_stage and shared == null and concurrentDocumentBatches(self)) {
            const fence = repair_options.startup_publication.?;
            if (fence.cold_open) |open| {
                if (!open.try_begin(fence.ptr)) return .{ .result = .{ .state = .busy } };
                defer open.end(fence.ptr);
                if (!try publication.currentCatalog()) return .{ .result = .{ .state = .busy } };
                var controls = descriptor.readControls(.{});
                controls.allow_deferred_catalog = true;
                controls.startup_shared_open = true;
                shared = self.acquireDescriptorOnce(group_id, table_name, descriptor.path, descriptor.view(), .shared, .transient, controls) catch |err| switch (err) {
                    error.StartupOwnerNeedsExclusiveReconcile => null,
                    error.StorageReadTemporarilyUnavailable, error.StorageKernelOwnerTransitionRequired, error.StorageKernelOwnerStaleDescriptor, error.StorageKernelOwnerRegistryContended, error.StorageKernelColdSlotBusy => return .{ .result = .{ .state = .busy } },
                    else => return err,
                };
                opened_transient = shared != null;
            }
        }
        var inspected = false;
        if (shared) |*pin| {
            publication.lease = pin;
            inspected = publication.canInspect(pin) orelse return .{ .result = .{ .state = .busy } };
            if (inspected) {
                // No prepared changes may cross this path. The shared owner
                // and group pins fence lifecycle changes while batches run.
                if (repair_options.cancelled()) return error.Canceled;
                if (repair_options.yield_check) |check| if (check.requested()) return .{ .result = .{ .state = .busy } };
                const fence = repair_options.startup_publication.?;
                const admit = fence.try_inspect orelse fence.try_begin;
                if (!admit(fence.ptr)) return .{ .result = .{ .state = .busy } };
                if (!try publication.currentCatalog()) return .{ .result = .{ .state = .busy } };
                report(trace_id, group_id, "inspect_configured");
                if (@import("builtin").is_test) if (self.test_apply_control_hooks) |hooks| {
                    if (hooks.entered_inspection) |entered| entered.* = true;
                };
                staged_result = try pin.owner().inspectConfigured(table_name, descriptor.schema_json);
                if (staged_result == null or staged_result.?.restore_repair_pending != 0) {
                    // An older kernel or a newly discovered restore needs a
                    // structural turn. Keep the shared pin read-only.
                    if (staged_result == null) staged_result = .{ .state = .busy };
                    lock(&self.mutex.state);
                    pin.entry.repair_configuration = null;
                    self.mutex.unlock();
                }
            } else {
                report(trace_id, group_id, "prepare_schema");
                staged_result = pin.owner().reconcileWithPublication(table_name, descriptor.schema_json, descriptor.indexes_json, null, false, .{
                    .context = &publication,
                    .activation_allowed = StartupOwnerPublication.admit,
                }) catch |err| {
                    if (pin.exclusive) pin.retireAfterConfigurationFailure();
                    return err;
                };
                if (publication.failure) |err| return err;
            }
            if (staged_result.?.state == .busy) {
                retry_preparation = if (publication.reader_conflict) .reader_conflict else .busy;
                if (opened_transient and publication.reader_conflict) report(trace_id, group_id, "retry_shared_owner");
                if (opened_transient and pin.exclusive) report(trace_id, group_id, "retry_prepared_owner");
                return .{ .result = .{ .state = .busy } };
            }
            std.debug.assert(pin.exclusive or inspected);
        } else if (repair_options.startup_publication != null and !try publication.begin()) {
            return .{ .result = .{ .state = .busy } };
        }
        if (staged_result == null) {
            if (repair_options.cancelled()) return error.Canceled;
            if (repair_options.yield_check) |check| if (check.requested()) return .{ .result = .{ .state = .busy } };
        }
        report(trace_id, group_id, "acquire");
        const configured = if (advance_index_repair)
            self.tryAcquireConfiguredRepair(group_id, table_name, descriptor.view(), target_index_name, descriptor.catalog_observation)
        else
            null;
        var lease = if (shared) |pin| take: {
            shared = null;
            break :take pin;
        } else if (configured) |ready| ready.lease else (try self.acquireDescriptorForReconcile(
            group_id,
            table_name,
            descriptor.path,
            descriptor.view(),
            // Only an explicit structural caller may install writer preference.
            // A scheduled repair returns busy immediately behind live leases.
            retain_cold_owner,
            if (retain_cold_owner) .resident else .transient,
            descriptor.readControls(.{}),
        )) orelse return .{ .result = .{ .state = .busy } };
        defer {
            report(trace_id, group_id, "release");
            lease.deinit();
        }
        errdefer lease.requestTransientRetirement();

        report(trace_id, group_id, "configure");
        var result = if (staged_result) |value| value else if (configured) |ready| ready.result else lease.owner().reconcile(
            table_name,
            descriptor.schema_json,
            descriptor.indexes_json,
            target_index_name,
            false,
        ) catch |err| {
            lease.retireAfterConfigurationFailure();
            return err;
        };
        const shared_configuration = configured != null or inspected;
        if (!shared_configuration) self.noteWholeCatalogReconciled(lease.entry, target_index_name, result.state);
        const advance_repair = advance_index_repair and result.state != .busy and result.restore_repair_pending == 0;
        // A successful whole-table inspection already provisioned every named
        // index. The first bounded repair may share that owner with queries.
        const whole_configured = target_index_name == null and result.indexes_pending == 0 and
            result.restore_repair_pending == 0 and (result.state == .complete or result.state == .repair_pending);
        if ((advance_repair or whole_configured) and !shared_configuration) {
            const owned_target = if (target_index_name) |target| try self.alloc.dupe(u8, target) else null;
            lock(&self.mutex.state);
            if (lease.entry.repair_target) |old| self.alloc.free(old);
            lease.entry.repair_target = owned_target;
            lease.entry.repair_configuration = result;
            lease.entry.repair_catalog = descriptor.catalog_observation;
            self.mutex.unlock();
        }
        // Configuration and its admission flags are published. Keep the pin
        // while reading status or advancing repair, but let queries share it.
        if (lease.exclusive) lease.downgrade();
        if (advance_repair) {
            report(trace_id, group_id, "advance_repair");
            var controls = RepairControlsBridge{ .options = repair_options };
            const repair = try lease.owner().repairIndex(table_name, target_index_name, controls.wire());
            const added = result.indexes_added;
            const removed = result.indexes_removed;
            const pending = result.indexes_pending;
            result = repair;
            result.indexes_added = added;
            result.indexes_removed = removed;
            result.indexes_pending = pending;
            if (repair.state == .complete and pending != 0) {
                // Admission may have left cleanup/activation debt. Verify it
                // under a new nonblocking structural lease on the next pass.
                lock(&self.mutex.state);
                lease.entry.repair_configuration = null;
                self.mutex.unlock();
                result.state = .busy;
            }
        }
        report(trace_id, group_id, "runtime_status");
        var response = lease.owner().runtimeStatusJson(table_name) catch |err| switch (err) {
            // Runtime status is deliberately best effort and returns busy
            // rather than waiting behind a concurrent Raft apply writer. The
            // structural reconcile above is already authoritative, so retain
            // its result and let the periodic status refresher observe the
            // owner after apply releases its writer guard.
            error.StorageBusy => busy: {
                report(trace_id, group_id, "runtime_status_busy");
                break :busy null;
            },
            else => return err,
        };
        defer if (response) |*value| value.deinit();
        var observed: ?runtime_status.LocalTableRuntimeStatus = if (response) |*value| observed: {
            var parsed = try std.json.parseFromSlice(
                runtime_status.LocalTableRuntimeStatus,
                alloc,
                value.bytes(),
                .{},
            );
            defer parsed.deinit();
            var status = try parsed.value.clone(alloc);
            status.group_id = group_id;
            // Retain the provider's source-target proof; replacing metadata
            // with defaults would erase the sequence sampled with these stats.
            status.metadata.updated_at_ns = platform_time.monotonicNs();
            status.metadata.source = .live_writer_publish;
            status.metadata.freshness = .fresh;
            status.metadata.lsm_root_generation = lease.entry.generation;
            if (trace_id) |id| for (status.stats.indexes) |index| {
                if (index.replay_target_sequence == 0) continue;
                std.log.info("antfly_stall_owner_progress id={d} group={d} generation={d} index={s} applied={d} target={d} at_ns={d}", .{
                    id, group_id, lease.entry.generation, index.name, index.replay_applied_sequence, index.replay_target_sequence, platform_time.monotonicNs(),
                });
            };
            break :observed status;
        } else null;
        errdefer if (observed) |*status| status.deinit(alloc);
        const retain_for_background_work = if (observed) |status|
            runtimeStatusNeedsResidentOwner(status)
        else
            // The status probe lost a best-effort race with Raft apply. Keep
            // this otherwise-cold owner resident so the periodic refresher can
            // publish the exact generation proof once the writer guard drains.
            true;

        // A transient startup inspection normally gives the cold owner back
        // immediately. Managed enrichment and index catch-up are different:
        // their retry scheduler lives inside that owner, so retiring it here
        // strands durable work until an unrelated foreground request happens
        // to reopen the group. Keep only owners with observed background debt;
        // idle groups preserve the bounded transient-open contract.
        if (retain_for_background_work) {
            lease.retain();
        } else if (lease.finishIdleInspection(staged_result != null and whole_configured)) {
            report(trace_id, group_id, "startup_handoff");
        }
        return .{
            .result = localStructuralReconcileResult(result),
            .runtime_status = observed,
        };
    }

    const ConfiguredRepair = struct { lease: Lease, result: abi.ReconcileResult };

    fn tryAcquireConfiguredRepair(self: *ProvisionedKernelOwnerSource, group_id: u64, table_name: []const u8, descriptor: descriptor_contract.Descriptor, target: ?[]const u8, catalog: ?metadata_api.CatalogRoutingChangeToken) ?ConfiguredRepair {
        if (!self.mutex.tryLock()) return null;
        defer self.mutex.unlock();
        for (self.entries.items) |entry| {
            if (entry.group_id != group_id or !std.mem.eql(u8, entry.table_name, table_name)) continue;
            if (entry.closing or entry.retired or entry.transient_retirement_pending or entry.catalog_deferred or
                entry.opened_for_historical_apply or !exactApplyDescriptor(entry, descriptor) or
                !std.meta.eql(entry.repair_catalog, catalog)) return null;
            const result = entry.repair_configuration orelse return null;
            if (target) |name| {
                if (name.len == 0 or @import("antfly_local_sources").api_local_indexes.isReservedIndexMetadataEntry(name)) return null;
            }
            if (entry.repair_target) |name| {
                if (target == null or !std.mem.eql(u8, target.?, name)) return null;
            } else if (target != null and (result.indexes_pending != 0 or result.restore_repair_pending != 0 or
                (result.state != .complete and result.state != .repair_pending))) return null;
            if (!tryReserveEntryLeaseLocked(entry, .shared)) return null;
            return .{ .lease = .{ .source = self, .entry = entry }, .result = if (target != null and entry.repair_target == null) .{} else result };
        }
        return null;
    }

    fn runtimeStatusNeedsResidentOwner(status: runtime_status.LocalTableRuntimeStatus) bool {
        const enrichment = status.stats.enrichment;
        if (enrichment.retrying or
            enrichment.target_sequence > enrichment.applied_sequence or
            enrichment.active_embed_batch_items != 0)
        {
            return true;
        }
        if (status.stats.resolution.target_sequence > status.stats.resolution.applied_sequence or
            status.stats.promotion.target_sequence > status.stats.promotion.applied_sequence)
            return true;
        if (status.stats.async_indexing.startup.active or
            status.stats.async_indexing.dense_catch_up.active or
            status.stats.async_indexing.bulk_coalescing.active_session)
        {
            return true;
        }
        for (status.stats.indexes) |index| {
            // Replay may already be caught up while receiver-local producer
            // proofs still need verification. Their scheduler belongs to this
            // owner; retiring it here strands completion until another request.
            for (index.source_replay) |source| if (!source.producer_complete) return true;
            if (index.backfill_active or
                index.catch_up_active or
                index.replay_catch_up_required or
                index.replay_target_sequence > index.replay_applied_sequence)
            {
                return true;
            }
        }
        return false;
    }

    fn preflightGroupedSourceBatchGroupLocal(ptr: *anyopaque, alloc: std.mem.Allocator, group_id: u64, table_name: []const u8, req: db_types.BatchRequest) !?void {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        var lease = try self.acquire(group_id, table_name);
        defer lease.deinit();
        if (!try lease.owner().preflightWriteAdmissionJson(table_name, "")) return {};
        const encoded = try table_writes.encodeStorageKernelBatchRequest(alloc, req);
        defer alloc.free(encoded);
        _ = try lease.owner().preflightWriteAdmissionJson(table_name, encoded);
        return {};
    }

    fn preflightWriteAdmissionGroupLocal(
        ptr: *anyopaque,
        group_id: u64,
        table_name: []const u8,
    ) !?void {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        var lease = try self.acquire(group_id, table_name);
        defer lease.deinit();
        try lease.owner().preflightWriteAdmission(table_name);
        return {};
    }

    fn findMedianKeyGroupLocal(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
    ) !?[]u8 {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        var lease = try self.acquire(group_id, table_name);
        defer lease.deinit();
        var response = (try lease.owner().findMedianKey(table_name)) orelse return null;
        defer response.deinit();
        return try alloc.dupe(u8, response.bytes());
    }

    fn visibleRootGeneration(self: *const ProvisionedKernelOwnerSource, group_id: u64) u64 {
        return if (self.group_visible_root_generation) |source|
            source.visibleRootGenerationForGroup(group_id)
        else
            table_reads.backend_current_root_generation;
    }

    // A recovery reservation excludes lifecycle changes just as the original
    // exclusive registry lock did. A cold read can use one additional slot
    // on a separate root during ordinary background startup inspection.
    const OwnerRegistryMutex = struct {
        state: std.atomic.Mutex = .unlocked,
        reservations: @import("cold_owner_open.zig").Reservations(OpeningLookup) = .{},

        pub fn tryLock(self: *@This()) bool {
            if (!self.state.tryLock()) return false;
            if (self.reservations.first() == null) return true;
            self.state.unlock();
            return false;
        }

        pub fn unlock(self: *@This()) void {
            self.state.unlock();
        }
    };

    fn lock(mutex: anytype) void {
        platform_sync.lockYielding(mutex);
    }

    fn destroyEntryAtIndexLocked(self: *ProvisionedKernelOwnerSource, index: usize) void {
        self.closeEntryAtIndexLocked(index, .lifecycle);
    }

    // Lifecycle callers continue inspecting the registry after close. A final
    // lease release only removes its own marked entry, then unlocks and returns.
    fn closeEntryAtIndexLocked(self: *ProvisionedKernelOwnerSource, index: usize, resume_lock: ResumeLock) void {
        const entry = self.entries.items[index];
        std.debug.assert(entry.active_users == 0 and !entry.exclusive_active and !entry.closing);
        entry.retired = true;
        entry.closing = true;
        // Keep the closing owner registered until all storage work has drained.
        // A concurrent open or cleanup must not mistake a removed pointer for
        // permission to reopen, move, or delete the same physical root.
        self.mutex.unlock();
        if (@import("builtin").is_test) if (self.test_apply_control_hooks) |hooks| {
            if (hooks.before_close) |before_close| before_close(hooks.ptr);
        };
        const trace_close = db_types.write_stall_trace.enabled();
        if (trace_close) std.log.info("antfly_stall_owner_close group={d} phase=begin at_ns={d}", .{ entry.group_id, platform_time.monotonicNs() });
        entry.owner.deinit();
        if (trace_close) std.log.info("antfly_stall_owner_close group={d} phase=end at_ns={d}", .{ entry.group_id, platform_time.monotonicNs() });
        switch (resume_lock) {
            .lifecycle => lock(&self.mutex),
            .state => lock(&self.mutex.state),
        }
        for (self.entries.items, 0..) |candidate, current_index| {
            if (candidate == entry) {
                _ = self.entries.orderedRemove(current_index);
                self.maintenance_removals +%= 1;
                break;
            }
        } else unreachable;
        self.physical_catalogs.forget(entry.group_id);
        self.alloc.free(entry.table_name);
        self.alloc.free(entry.schema_json);
        self.alloc.free(entry.indexes_json);
        if (entry.apply_projection) |*projection| projection.deinit();
        self.alloc.free(entry.restore_bootstrap_json);
        self.alloc.free(entry.initial_child_bootstrap_json);
        descriptor_contract.freeInitialRange(self.alloc, entry.initial_range);
        if (entry.restore) |*identity| identity.deinit(self.alloc);
        if (entry.repair_target) |target| self.alloc.free(target);
        self.alloc.destroy(entry);
    }

    fn release(self: *ProvisionedKernelOwnerSource, entry: *Entry, exclusive: bool, apply_only: bool) void {
        if (apply_only) {
            std.debug.assert(!exclusive);
            // The active_users pin keeps entry alive until the control worker
            // (or final quiesce) accounts for this atomic release.
            _ = entry.pending_apply_releases.fetchAdd(1, .release);
            if (self.apply_control_started.load(.acquire)) self.apply_control_wake.set(self.apply_control_io.?);
            return;
        }
        lock(&self.mutex.state);
        // A closing entry stays registered throughout physical teardown.
        // Openers of its root observe the tombstone under this same lock.
        defer self.mutex.unlock();
        std.debug.assert(entry.active_users > 0);
        if (exclusive) {
            std.debug.assert(entry.exclusive_active);
            std.debug.assert(entry.active_users == 1);
            entry.exclusive_active = false;
        }
        entry.active_users -= 1;
        if (entry.active_users == 0 and entry.transient_retirement_pending and !entry.resident)
            entry.retired = true;
        if (!entry.retired or entry.active_users != 0) return;
        for (self.entries.items, 0..) |candidate, index| {
            if (candidate != entry) continue;
            self.closeEntryAtIndexLocked(index, .state);
            return;
        }
        unreachable;
    }

    fn reconcileApplyReleasesLocked(self: *ProvisionedKernelOwnerSource) void {
        for (self.entries.items) |entry| {
            @import("owner_apply_pins.zig").account(&entry.active_users, &entry.pending_apply_releases);
            if (entry.active_users == 0 and entry.transient_retirement_pending and !entry.resident)
                entry.retired = true;
        }
    }

    fn snapshotOwnerLeases(
        self: *ProvisionedKernelOwnerSource,
        best_effort: bool,
        skip_bulk_ingest: bool,
    ) !?[]Lease {
        if (best_effort) {
            if (!self.mutex.tryLock()) return null;
        } else {
            lock(&self.mutex);
        }
        defer self.mutex.unlock();

        var count: usize = 0;
        for (self.entries.items) |entry| {
            if (entry.retired or entry.transient_retirement_pending or entry.exclusive_pending or entry.exclusive_active or (skip_bulk_ingest and entry.bulk_ingest_active.load(.acquire))) continue;
            count += 1;
        }
        const leases = try self.alloc.alloc(Lease, count);
        var initialized: usize = 0;
        for (self.entries.items) |entry| {
            if (entry.retired or entry.transient_retirement_pending or entry.exclusive_pending or entry.exclusive_active or (skip_bulk_ingest and entry.bulk_ingest_active.load(.acquire))) continue;
            entry.active_users += 1;
            leases[initialized] = .{ .source = self, .entry = entry };
            initialized += 1;
        }
        std.debug.assert(initialized == count);
        return leases;
    }

    fn releaseMaintenanceLeases(self: *ProvisionedKernelOwnerSource, leases: []Lease) void {
        for (leases) |*lease| lease.deinit();
        self.alloc.free(leases);
    }

    fn maintenanceEntryLimit(self: *ProvisionedKernelOwnerSource, best_effort: bool) ?usize {
        if (best_effort) {
            if (!self.mutex.tryLock()) return null;
        } else {
            lock(&self.mutex);
        }
        defer self.mutex.unlock();
        return self.entries.items.len;
    }

    /// Maintenance must never pin unrelated owners across a slow storage step.
    /// The cursor may skip an entry removed during the round; the next round
    /// will see it if it is still resident. Newly appended entries wait too.
    fn nextMaintenanceLease(
        self: *ProvisionedKernelOwnerSource,
        cursor: *usize,
        limit: usize,
        best_effort: bool,
        skip_bulk_ingest: bool,
    ) ?Lease {
        if (best_effort) {
            if (!self.mutex.tryLock()) return null;
        } else {
            lock(&self.mutex);
        }
        defer self.mutex.unlock();
        return self.nextMaintenanceLeaseLocked(cursor, limit, skip_bulk_ingest, null);
    }

    fn nextMaintenanceLeaseLocked(self: *ProvisionedKernelOwnerSource, cursor: *usize, limit: usize, skip_bulk_ingest: bool, retry: ?*bool) ?Lease {
        while (cursor.* < limit and cursor.* < self.entries.items.len) {
            const entry = self.entries.items[cursor.*];
            cursor.* += 1;
            if (entry.retired) continue;
            if (entry.transient_retirement_pending or entry.exclusive_pending or
                entry.exclusive_active or (skip_bulk_ingest and entry.bulk_ingest_active.load(.acquire)))
            {
                if (retry) |pending| pending.* = true;
                continue;
            }
            entry.active_users += 1;
            return .{ .source = self, .entry = entry };
        }
        return null;
    }

    fn selectedMaintenanceLease(
        self: *ProvisionedKernelOwnerSource,
        group_id: u64,
        table_name: []const u8,
        generation: u64,
        best_effort: bool,
    ) ?Lease {
        if (best_effort) {
            if (!self.mutex.tryLock()) return null;
        } else {
            lock(&self.mutex);
        }
        defer self.mutex.unlock();
        for (self.entries.items) |entry| {
            if (entry.group_id != group_id or entry.generation != generation or
                !std.mem.eql(u8, entry.table_name, table_name)) continue;
            if (entry.retired or entry.transient_retirement_pending or entry.exclusive_pending or
                entry.exclusive_active or entry.bulk_ingest_active.load(.acquire)) return null;
            entry.active_users += 1;
            return .{ .source = self, .entry = entry };
        }
        return null;
    }

    fn runLsmMaintenanceRound(
        ptr: *anyopaque,
        best_effort: bool,
    ) !storage_maintenance_source.RoundResult {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        const limit = self.maintenanceEntryLimit(best_effort) orelse return .{};
        var cursor: usize = 0;
        var selected_name: ?[]u8 = null;
        defer if (selected_name) |name| self.alloc.free(name);
        var selected_group_id: u64 = 0;
        var selected_generation: u64 = 0;
        var selected_score: u64 = 0;
        var selected_due = false;
        while (self.nextMaintenanceLease(&cursor, limit, best_effort, true)) |borrowed| {
            var lease = borrowed;
            const status = lease.owner().maintenance(
                lease.entry.table_name,
                if (best_effort) .inspect_best_effort else .inspect,
            ) catch |err| {
                lease.deinit();
                if (best_effort) continue;
                return err;
            };
            const due = status.has_next_wake_delay != 0 and status.next_wake_delay_ns == 0;
            if (due or status.maintenance_score != 0) {
                if (selected_name == null or
                    (due and !selected_due) or
                    (due == selected_due and status.maintenance_score > selected_score))
                {
                    const name = self.alloc.dupe(u8, lease.entry.table_name) catch |err| {
                        lease.deinit();
                        return err;
                    };
                    if (selected_name) |previous| self.alloc.free(previous);
                    selected_name = name;
                    selected_group_id = lease.entry.group_id;
                    selected_generation = lease.entry.generation;
                    selected_score = status.maintenance_score;
                    selected_due = due;
                }
            }
            lease.deinit();
        }
        const name = selected_name orelse return .{};
        var selected = self.selectedMaintenanceLease(selected_group_id, name, selected_generation, best_effort) orelse return .{};
        defer selected.deinit();
        const lease = &selected;
        const result = try lease.owner().maintenance(
            lease.entry.table_name,
            if (best_effort) .lsm_step_best_effort else .lsm_step,
        );
        return .{
            .progressed = result.progressed != 0,
            .group_id = lease.entry.group_id,
        };
    }

    fn runDensePostingMaintenanceRound(ptr: *anyopaque) !@import("storage_maintenance_source.zig").PostingRefreshProgress {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        const limit = self.maintenanceEntryLimit(true) orelse return .{ .pending = true };
        var cursor: usize = 0;

        var total: @import("storage_maintenance_source.zig").PostingRefreshProgress = .{};
        while (self.nextMaintenanceLease(&cursor, limit, true, true)) |borrowed| {
            var lease = borrowed;
            defer lease.deinit();
            const result = lease.owner().maintenance(
                lease.entry.table_name,
                .dense_posting_idle,
            ) catch |err| {
                std.log.warn("storage owner dense posting maintenance failed table={s} group_id={d} err={s}", .{
                    lease.entry.table_name,
                    lease.entry.group_id,
                    @errorName(err),
                });
                total.pending = true;
                continue;
            };
            total.repaired +|= @intCast(result.dense_steps);
            total.scanned +|= @intCast(result.dense_scanned);
            total.pending = total.pending or result.deferred != 0 or result.busy != 0;
        }
        if (cursor < limit) total.pending = true;
        return total;
    }

    fn targetAdvanced(
        ptr: ?*anyopaque,
        table_name: abi.BorrowedBytes,
        group_id: u64,
        sequence: u64,
        has_sequence: u8,
        identities_json: abi.BorrowedBytes,
    ) callconv(.c) void {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr orelse return));
        // The target fence and its refresh wake form one notification. Even
        // an unknown scope or absent cache must wake the coalesced publisher.
        defer statusChanged(ptr, table_name);
        const cache = self.runtime_status_cache orelse return;
        const target_sequence: ?u64 = if (has_sequence != 0) sequence else null;
        if (identities_json.len == 0) {
            cache.markGroupTargetObservationPending(table_name.slice(), group_id, target_sequence);
            return;
        }
        var identities = std.json.parseFromSlice(
            []db_types.IndexTargetVisibility,
            cache.alloc,
            identities_json.slice(),
            .{ .ignore_unknown_fields = true },
        ) catch {
            cache.markGroupTargetObservationPending(table_name.slice(), group_id, target_sequence);
            return;
        };
        defer identities.deinit();
        cache.markIndexTargetsObservationPending(table_name.slice(), group_id, identities.value, sequence);
    }

    fn statusChanged(ptr: ?*anyopaque, table_name: abi.BorrowedBytes) callconv(.c) void {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr orelse return));
        if (self.runtime_status_change_hook) |hook|
            hook.on_change(hook.ptr, table_name.slice(), .runtime_status);
    }

    pub fn withRuntimeStatusCache(self: *ProvisionedKernelOwnerSource, cache: *runtime_status.TableRuntimeSnapshotCache) *ProvisionedKernelOwnerSource {
        self.runtime_status_cache = cache;
        return self;
    }

    fn publishRuntimeStatuses(ptr: *anyopaque) void {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        if (self.runtime_status_cache == null) return;
        const limit = self.maintenanceEntryLimit(true) orelse return;
        var cursor: usize = 0;
        while (self.nextMaintenanceLease(&cursor, limit, true, true)) |borrowed| {
            var lease = borrowed;
            self.refreshMaintenanceStatus(&lease);
            lease.deinit();
        }
    }

    fn refreshMaintenanceStatus(self: *ProvisionedKernelOwnerSource, lease: *Lease) void {
        const cache = self.runtime_status_cache orelse return;
        // Capture the table fence before observing the pinned generation.
        const token = cache.capturePublicationToken(lease.entry.table_name) catch return;
        var response = lease.owner().runtimeStatusJson(lease.entry.table_name) catch return;
        defer response.deinit();
        var parsed = std.json.parseFromSlice(runtime_status.LocalTableRuntimeStatus, self.alloc, response.bytes(), .{}) catch return;
        defer parsed.deinit();
        _ = cache.publishGroups(token, lease.entry.table_name, &.{parsed.value}) catch return;
    }

    fn publishDenseCheckpoints(ptr: *anyopaque) !db_types.NativePublicationResult {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        // Completion notifications are edge-triggered. A skipped live owner
        // needs a retry even when it was the last slot in this sweep.
        var combined: db_types.NativePublicationResult = .{};
        var cursor: usize = 0;
        if (!self.mutex.tryLock()) return .{ .busy = true };
        const limit = self.entries.items.len;
        const removals = self.maintenance_removals;
        self.mutex.unlock();
        while (cursor < limit) {
            const next = blk: {
                if (!self.mutex.tryLock()) break :blk null;
                defer self.mutex.unlock();
                if (self.maintenance_removals != removals) combined.deferred = true;
                break :blk self.nextMaintenanceLeaseLocked(&cursor, limit, true, &combined.deferred);
            };
            var lease = next orelse break;
            defer lease.deinit();
            const result = try lease.owner().maintenance(lease.entry.table_name, .publish_dense_checkpoints);
            if (result.published != 0) self.refreshMaintenanceStatus(&lease);
            combined.published += @intCast(result.published);
            combined.busy = combined.busy or result.busy != 0;
            combined.deferred = combined.deferred or result.deferred != 0;
        }
        if (cursor < limit) combined.busy = true;
        return combined;
    }

    fn runVectorBlockRound(ptr: *anyopaque) !usize {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        const limit = self.maintenanceEntryLimit(true) orelse return 0;
        var cursor: usize = 0;
        var steps: usize = 0;
        while (self.nextMaintenanceLease(&cursor, limit, true, true)) |borrowed| {
            var lease = borrowed;
            defer lease.deinit();
            self.refreshMaintenanceStatus(&lease);
            defer self.refreshMaintenanceStatus(&lease);
            const result = try lease.owner().maintenance(lease.entry.table_name, .vector_block_idle);
            steps += @intCast(result.dense_steps);
        }
        return steps;
    }

    fn maintenanceSnapshot(
        ptr: *anyopaque,
        best_effort: bool,
    ) !storage_maintenance_source.Snapshot {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        const limit = self.maintenanceEntryLimit(best_effort) orelse return .{};
        var cursor: usize = 0;
        var result = storage_maintenance_source.Snapshot{};
        while (self.nextMaintenanceLease(&cursor, limit, best_effort, true)) |borrowed| {
            var lease = borrowed;
            defer lease.deinit();
            result.owner_count += 1;
            const status = lease.owner().maintenance(
                lease.entry.table_name,
                if (best_effort) .inspect_best_effort else .inspect,
            ) catch continue;
            result.maintenance_score = @max(result.maintenance_score, status.maintenance_score);
            if (status.has_next_wake_delay != 0) {
                result.next_wake_delay_ns = if (result.next_wake_delay_ns) |current|
                    @min(current, status.next_wake_delay_ns)
                else
                    status.next_wake_delay_ns;
            }
        }
        return result;
    }

    pub fn loadDescriptor(
        self: *ProvisionedKernelOwnerSource,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
    ) !LoadedDescriptor {
        return self.loadDescriptorWithDeadline(alloc, group_id, table_name, null);
    }

    /// Only an exact metadata-authorized hidden child may obtain a Raft
    /// descriptor without a public catalog route. The bootstrap travels in
    /// the committed entry so follower apply uses the same private identity.
    pub fn loadInitialChildDescriptor(
        self: *ProvisionedKernelOwnerSource,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        expected: @import("antfly_local_sources").storage_db_relational_initial_child_publication.Bootstrap,
    ) !LoadedDescriptor {
        try expected.validate();
        var lease = try self.acquirePreparedOwner(group_id, table_name);
        defer lease.deinit();
        const entry = lease.entry;
        if (entry.initial_child_bootstrap_json.len == 0 or
            entry.identity.table_id != expected.namespace.table_id or
            entry.identity.shard_id != expected.namespace.shard_id or
            entry.identity.range_id != expected.namespace.range_id)
            return error.InitialChildPublicationChanged;
        var stored = std.json.parseFromSlice(@TypeOf(expected), alloc, entry.initial_child_bootstrap_json, .{ .ignore_unknown_fields = false }) catch return error.InvalidInitialChildPublication;
        defer stored.deinit();
        if (!stored.value.eql(expected)) return error.InitialChildPublicationChanged;
        const path = try std.fmt.allocPrint(alloc, "{s}/group-{d}/table-db", .{ self.replica_root_dir, group_id });
        errdefer alloc.free(path);
        const schema_json = try alloc.dupe(u8, entry.schema_json);
        errdefer alloc.free(schema_json);
        const indexes_json = try alloc.dupe(u8, entry.indexes_json);
        errdefer alloc.free(indexes_json);
        const initial_range = try descriptor_contract.cloneInitialRange(alloc, entry.initial_range);
        errdefer descriptor_contract.freeInitialRange(alloc, initial_range);
        const bootstrap_json = try alloc.dupe(u8, entry.initial_child_bootstrap_json);
        return .{
            .path = path,
            .schema_json = schema_json,
            .indexes_json = indexes_json,
            .table_storage = entry.table_storage,
            .generation = entry.generation,
            .initial_range = initial_range,
            .identity = entry.identity,
            .initial_child_bootstrap_json = bootstrap_json,
        };
    }

    fn loadDescriptorWithDeadline(
        self: *ProvisionedKernelOwnerSource,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        deadline_ns: ?u64,
    ) !LoadedDescriptor {
        return self.loadDescriptorWithBudget(alloc, group_id, table_name, self.catalog.budget(deadline_ns));
    }

    fn loadDescriptorWithBudget(
        self: *ProvisionedKernelOwnerSource,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        budget: table_catalog.RoutingBudget,
    ) !LoadedDescriptor {
        return self.loadDescriptorForAdmission(alloc, group_id, table_name, budget, false);
    }

    fn loadDescriptorForAdmission(
        self: *ProvisionedKernelOwnerSource,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        budget: table_catalog.RoutingBudget,
        applied_only: bool,
    ) !LoadedDescriptor {
        const projection = (if (applied_only)
            try table_catalog.appliedTableGroupDescriptor(alloc, self.catalog, table_name, group_id, budget)
        else
            try table_catalog.tableGroupDescriptorProjectionControlled(alloc, self.catalog, table_name, group_id, budget)) orelse {
            // An applied point cut cannot certify absence. Return to the
            // routing caller so it can retry outside structural admission.
            return if (applied_only) error.StorageReadTemporarilyUnavailable else error.TableNotFound;
        };
        return self.loadDescriptorFromProjection(alloc, group_id, projection);
    }

    fn loadDescriptorFromProjection(self: *ProvisionedKernelOwnerSource, alloc: std.mem.Allocator, group_id: u64, owned_projection: table_catalog.TableGroupDescriptorProjection) !LoadedDescriptor {
        var projection = owned_projection;
        errdefer projection.deinit(alloc);
        const path = try std.fmt.allocPrint(alloc, "{s}/group-{d}/table-db", .{ self.replica_root_dir, group_id });
        return .{
            .catalog_observation = projection.catalog_observation,
            .path = path,
            .schema_json = projection.schema_json,
            .indexes_json = projection.indexes_json,
            .table_storage = projection.table_storage,
            .initial_range = projection.initial_range,
            .restore = projection.restore,
            .generation = self.visibleRootGeneration(group_id),
            .identity = .{
                .table_id = projection.table_id,
                .shard_id = projection.doc_identity_shard_id,
                .range_id = projection.doc_identity_range_id,
            },
        };
    }

    // One cold owner recovers at a time. Its group is reserved during native I/O.
    // Query waiters subscribe under a separate, short-held mutex. Completion
    // is only a wakeup: each query rechecks its descriptor and serving fences.
    const ColdOwnerOpen = @import("cold_owner_open.zig").ColdOwnerOpen;

    fn waitForColdOpen(waiter: *ColdOwnerOpen.Waiter, controls: ReadControls) !void {
        while (true) {
            try controls.check();
            // The request's token is polled independently of the native
            // I/O task. Bound cancellation latency even for a stuck open.
            waiter.done.waitTimeout(waiter.io, .{ .duration = .{ .clock = .awake, .raw = .fromMilliseconds(10) } }) catch |err| switch (err) {
                error.Timeout => continue,
                else => return err,
            };
            return controls.check();
        }
    }

    // The opener owns this stack object until withdrawal drains every reader.
    // All admission fields are protected by the short-held registry state lock.
    const OpeningLookup = struct {
        const max_borrowers = 8;
        source: *ProvisionedKernelOwnerSource,
        group: u64,
        table: []const u8,
        descriptor: descriptor_contract.Descriptor,
        observation: metadata_api.CatalogRoutingChangeToken,
        ctx: ?*anyopaque = null,
        read: ?abi.OpeningLookup = null,
        // Protected by the registry mutex through withdrawal and borrower drain.
        resident_requested: bool = false,
        users: std.atomic.Value(u32) = .init(0),

        fn ordinary(d: descriptor_contract.Descriptor) bool {
            return d.restore == null and !d.restore_cancel_recovery and !d.restore_ha_replay and
                d.restore_bootstrap_json.len == 0 and d.initial_child_bootstrap_json.len == 0;
        }

        fn change(ptr: ?*anyopaque, ctx: ?*anyopaque, read: ?abi.OpeningLookup) callconv(.c) void {
            const self: *@This() = @ptrCast(@alignCast(ptr.?));
            const source = self.source;
            lock(&source.mutex.state);
            const slot = source.mutex.reservations.forGroup(self.group).?;
            if (read != null) {
                std.debug.assert(slot.lookup == null);
                self.ctx = ctx;
                self.read = read;
                slot.lookup = self;
                source.cold_open.primaryAvailable(self.group);
                source.mutex.unlock();
                if (@import("builtin").is_test) if (source.test_apply_control_hooks) |hooks| {
                    if (hooks.primary_available) |pause| pause(hooks.ptr);
                };
                return;
            }
            slot.lookup = null;
            source.mutex.unlock();
            const io = std.Io.Threaded.global_single_threaded.io();
            while (true) {
                const n = self.users.load(.acquire);
                if (n == 0) break;
                io.futexWaitUncancelable(u32, &self.users.raw, n);
            }
            lock(&source.mutex.state);
            source.mutex.unlock();
        }

        fn matches(self: *const @This(), group: u64, table: []const u8, other: descriptor_contract.Descriptor, token: ?metadata_api.CatalogRoutingChangeToken) bool {
            const d = self.descriptor;
            return self.group == group and std.mem.eql(u8, self.table, table) and ordinary(other) and
                self.observation.eql(token orelse return false) and d.identity.eql(other.identity) and
                d.lsm_root_generation == other.lsm_root_generation and std.mem.eql(u8, d.schema_json, other.schema_json) and
                std.mem.eql(u8, d.indexes_json, other.indexes_json) and std.meta.eql(d.table_storage, other.table_storage) and
                descriptor_contract.initialRangesEqual(d.initial_range, other.initial_range);
        }
    };

    pub const point_open_capacity = 2;

    /// Install before exposing the source. The server keeps this bounded
    /// executor alive through stopApplyControl, including on standalone.
    pub fn configureStandalonePointOpens(self: *ProvisionedKernelOwnerSource, io: std.Io) void {
        std.debug.assert(self.standalone_point_io == null and self.apply_control_io == null);
        self.standalone_point_io = io;
    }

    const PointOpen = struct {
        group: u64 = 0,
        future: ?std.Io.Future(void) = null,
        finished: std.atomic.Value(bool) = .init(false),

        fn join(task: *PointOpen, io: std.Io) void {
            if (task.future) |*future| future.await(io);
            task.* = .{};
        }
    };

    const OpeningPointRequest = struct {
        primary_eligible: bool = true,
        initial_wait: ?anyerror = null,
        last_wait: ?anyerror = null,
        saturated: usize = 0,
        transient_reads: usize = 0,
        closing: usize = 0,
        json: []const u8,
        response: client.VersionedResponse = .{},
        found: bool = false,
        scheduled_open: bool = false,
        consistency: read_gate.ReadConsistency,
    };

    fn openForPointRead(self: *ProvisionedKernelOwnerSource, task: *PointOpen, owned_table: []u8) void {
        defer task.finished.store(true, .release);
        const group = task.group;
        defer self.alloc.free(owned_table);
        // Load a fresh public descriptor and hold no caller-owned request,
        // deadline, policy proof or response buffer on the recovery task.
        var lease = self.acquireWithControls(group, owned_table, .{ .recovery = .join }) catch return;
        lease.deinit();
    }

    const ReadControls = struct {
        trace_query_id: ?u64 = null,
        startup_shared_open: bool = false,
        // Foreground searches, lookups and standalone document commits join
        // cold recovery. Only a point request may borrow an opening primary.
        // Auxiliary reads retain the bounded transition timeout.
        recovery: enum { serialize, reuse_warm, join, join_write } = .serialize,
        cold_recheck: ?*ColdOwnerOpen.Waiter = null,
        point_request: ?*OpeningPointRequest = null,

        catalog_observation: ?metadata_api.CatalogRoutingChangeToken = null,
        execution_deadline_ns: ?u64 = null,
        execution_io: ?@import("antfly_runtime_abi").io_abi.Borrow = null,
        cancellation: ?db_types.CancellationToken = null,
        historical_raft_apply: bool = false,
        apply_open: ?*const ApplyOpen = null,
        prepare_graph_indexes: bool = false,
        allow_deferred_catalog: bool = false,

        fn primaryRequest(self: *const ReadControls) ?*OpeningPointRequest {
            const point = self.point_request orelse return null;
            return if (point.primary_eligible) point else null;
        }

        fn forLookup(opts: db_types.LookupOptions) ReadControls {
            var controls = from(opts);
            // Internal probes can themselves be part of opening or publishing
            // the owner. Never make such a probe wait on its own recovery.
            if (!@import("antfly_local_sources").api_local_query_contract.integrityLookupMode(opts) and
                opts.restore_staging_scope == null and !opts.cypher_prepare and
                !opts.fk_generation_source_control and !opts.fk_generation_source_read_index_certified and
                !opts.generation_handoff_install_read_index_certified)
                controls.recovery = .join;
            return controls;
        }

        fn forQuery(req: db_types.SearchRequest) ReadControls {
            var controls = from(req);
            controls.recovery = .join;
            return controls;
        }

        fn forAuxiliaryRead(req: anytype) ReadControls {
            var controls = from(req);
            controls.recovery = .reuse_warm;
            return controls;
        }

        fn from(req: anytype) ReadControls {
            return .{ .execution_deadline_ns = req.execution_deadline_ns, .execution_io = if (@hasField(@TypeOf(req), "execution_io")) req.execution_io else null, .cancellation = req.cancellation };
        }

        fn catalogBudget(self: ReadControls, catalog: table_catalog.CatalogSource) table_catalog.RoutingBudget {
            var budget = catalog.budget(catalog.deadlineFrom(.{ .deadline_ns = self.execution_deadline_ns, .io = self.execution_io }));
            budget.cancellation = self.cancellation orelse .none;
            return budget;
        }

        fn joinsRecovery(self: ReadControls) bool {
            return self.recovery == .join or self.recovery == .join_write;
        }

        fn check(self: ReadControls) !void {
            const context: request_operation.RequestContext = .{
                .deadline_ns = self.execution_deadline_ns,
                .deadline_io = self.execution_io,
                .cancellation = self.cancellation orelse .none,
            };
            // The write boundary distinguishes scoped deadline expiry from
            // cancellation and transport timeouts, including while subscribed.
            if (self.recovery == .join_write) return context.ensureActive();
            context.ensureActive() catch |err| return switch (err) {
                error.Canceled => error.Cancelled,
                error.DeadlineExceeded => error.Timeout,
                else => err,
            };
        }
    };

    fn acquire(
        self: *ProvisionedKernelOwnerSource,
        group_id: u64,
        table_name: []const u8,
    ) !Lease {
        return self.acquireWithControls(group_id, table_name, .{});
    }

    fn acquireWithControls(
        self: *ProvisionedKernelOwnerSource,
        group_id: u64,
        table_name: []const u8,
        controls: ReadControls,
    ) !Lease {
        return self.acquireWithQueryTrace(group_id, table_name, controls, null);
    }

    fn acquireWithQueryTrace(
        self: *ProvisionedKernelOwnerSource,
        group_id: u64,
        table_name: []const u8,
        controls: ReadControls,
        query_id: ?u64,
    ) !Lease {
        try controls.check();
        const budget = controls.catalogBudget(self.catalog);
        const has_point_projection = self.catalog.vtable.table_routing_snapshot != null;
        if (!has_point_projection and self.catalog.vtable.linearizable_table_routing_snapshot != null)
            return error.CatalogRoutingUnavailable;
        var refreshed = false;
        while (true) {
            if (query_id) |id| std.log.info("antfly_stall_dense query={d} group={d} phase=load_descriptor at_ns={d}", .{ id, group_id, platform_time.monotonicNs() });
            var descriptor = try self.loadDescriptorForAdmission(self.alloc, group_id, table_name, budget, has_point_projection);
            defer descriptor.deinit(self.alloc);
            try controls.check();
            if (query_id) |id| std.log.info("antfly_stall_dense query={d} group={d} phase=acquire_descriptor at_ns={d}", .{ id, group_id, platform_time.monotonicNs() });
            var admission_controls = descriptor.readControls(controls);
            admission_controls.trace_query_id = query_id;
            return self.acquireDescriptorWithMode(group_id, table_name, descriptor.path, descriptor.view(), false, .resident, admission_controls) catch |err| {
                if (err != error.StorageKernelOwnerStaleDescriptor or refreshed) return err;
                // Recheck the applied catalog once. A quorum barrier here
                // could wait for apply while the caller holds read admission.
                // If the cut is still stale, return to the routing caller,
                // which can retry after unwinding admission.
                if (!has_point_projection) return err;
                refreshed = true;
                continue;
            };
        }
    }

    fn transactionRecoveryStatus(err: anyerror) abi.Status {
        return kernel_error_identity.statusFromError(err);
    }

    const CandidateConsumerBridge = struct {
        ctx: ?*anyopaque,
        consume: abi.ResolutionCandidateConsumeFn,

        fn consumeCandidate(
            ptr: *anyopaque,
            entity_key: []const u8,
            value: []const u8,
        ) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try kernel_error_identity.statusToError(self.consume(
                self.ctx,
                .fromSlice(entity_key),
                .fromSlice(value),
            ));
        }
    };

    const CandidateBridge = struct {
        alloc: std.mem.Allocator = std.heap.page_allocator,
        source: ?runtime_callbacks.CandidateSource = null,
        batch: ?runtime_callbacks.CandidateSource.Batch = null,

        fn config(self: *CandidateBridge) abi.ResolutionCandidateConfig {
            return .{ .native_view = if (self.source) |*source| .fromSlice(std.mem.asBytes(source)) else .{}, .native_view_contract = if (self.source != null) .fromSlice(runtime_callbacks.CandidateSource.nativeContractBytes()) else .{}, .callback_ctx = self, .get_fn = get, .get_many_fn = getMany, .scan_prefix_fn = scan, .nearest_fn = nearest, .begin_batch_fn = begin, .bound_table_fn = bound, .release_fn = if (self.batch != null) CandidateBridge.release else null };
        }
        fn begin(ptr: ?*anyopaque, tables_ptr: ?[*]const abi.BorrowedBytes, count: u64, out: *abi.ResolutionCandidateConfig) callconv(.c) abi.Status {
            out.* = .{};
            const self: *CandidateBridge = @ptrCast(@alignCast(ptr orelse return .invalid_argument));
            const source = self.source orelse return .invalid_argument;
            if (count > 4096 or (count != 0 and tables_ptr == null)) return .invalid_argument;
            const tables = self.alloc.alloc([]const u8, @intCast(count)) catch return .out_of_memory;
            defer self.alloc.free(tables);
            for (tables, 0..) |*table, i| table.* = tables_ptr.?[i].slice();
            const batch = source.beginBatch(self.alloc, tables) catch |err| return kernel_error_identity.statusFromError(err);
            const bridge = self.alloc.create(CandidateBridge) catch {
                batch.deinit(self.alloc);
                return .out_of_memory;
            };
            bridge.* = .{ .alloc = self.alloc, .source = batch.source, .batch = batch };
            out.* = bridge.config();
            return .ok;
        }
        fn release(ptr: ?*anyopaque) callconv(.c) void {
            const self: *CandidateBridge = @ptrCast(@alignCast(ptr orelse return));
            const alloc = self.alloc;
            if (self.batch) |batch| batch.deinit(alloc);
            alloc.destroy(self);
        }
        fn bound(ptr: ?*anyopaque, table: abi.BorrowedBytes, out: *abi.BorrowedBytes) callconv(.c) abi.Status {
            out.* = .{};
            const self: *CandidateBridge = @ptrCast(@alignCast(ptr orelse return .invalid_argument));
            const source = self.source orelse return .invalid_argument;
            const physical = source.boundTable(table.slice()) catch |err| return kernel_error_identity.statusFromError(err);
            out.* = .fromSlice(physical orelse return .not_found);
            return .ok;
        }
        fn getMany(ptr: ?*anyopaque, table: abi.BorrowedBytes, keys_ptr: ?[*]const abi.BorrowedBytes, count: u64, consume_ctx: ?*anyopaque, consume: abi.ResolutionCandidateConsumeFn) callconv(.c) abi.Status {
            const self: *CandidateBridge = @ptrCast(@alignCast(ptr orelse return .invalid_argument));
            const source = self.source orelse return .invalid_argument;
            if (count == 0) return .ok;
            if (count > 4096 or (count != 0 and keys_ptr == null)) return .invalid_argument;
            const keys = self.alloc.alloc([]const u8, @intCast(count)) catch return .out_of_memory;
            defer self.alloc.free(keys);
            for (keys, 0..) |*key, i| key.* = keys_ptr.?[i].slice();
            if (source.vtable.get_many != null) {
                var bridge = CandidateConsumerBridge{ .ctx = consume_ctx, .consume = consume };
                source.getMany(self.alloc, table.slice(), keys, &bridge, CandidateConsumerBridge.consumeCandidate) catch |err| return kernel_error_identity.statusFromError(err);
                return .ok;
            }
            for (keys_ptr.?[0..@intCast(count)]) |key| {
                const status = get(ptr, table, key, consume_ctx, consume);
                if (status != .ok and status != .not_found) return status;
            }
            return .ok;
        }
        fn get(
            ptr: ?*anyopaque,
            table: abi.BorrowedBytes,
            key: abi.BorrowedBytes,
            consume_ctx: ?*anyopaque,
            consume: abi.ResolutionCandidateConsumeFn,
        ) callconv(.c) abi.Status {
            const self: *CandidateBridge = @ptrCast(@alignCast(ptr orelse return .invalid_argument));
            const source = self.source orelse return .invalid_argument;
            const value = source.get(self.alloc, table.slice(), key.slice()) catch |err|
                return kernel_error_identity.statusFromError(err);
            const bytes = value orelse return .not_found;
            defer self.alloc.free(bytes);
            return consume(consume_ctx, key, .fromSlice(bytes));
        }

        fn scan(
            ptr: ?*anyopaque,
            table: abi.BorrowedBytes,
            prefix: abi.BorrowedBytes,
            limit: u64,
            consume_ctx: ?*anyopaque,
            consume: abi.ResolutionCandidateConsumeFn,
        ) callconv(.c) abi.Status {
            const self: *CandidateBridge = @ptrCast(@alignCast(ptr orelse return .invalid_argument));
            const source = self.source orelse return .invalid_argument;
            var bridge = CandidateConsumerBridge{ .ctx = consume_ctx, .consume = consume };
            source.scanPrefix(
                self.alloc,
                table.slice(),
                prefix.slice(),
                .{ .limit = @intCast(@min(limit, std.math.maxInt(usize))) },
                &bridge,
                CandidateConsumerBridge.consumeCandidate,
            ) catch |err| return kernel_error_identity.statusFromError(err);
            return .ok;
        }

        fn nearest(
            ptr: ?*anyopaque,
            table: abi.BorrowedBytes,
            index_name: abi.BorrowedBytes,
            embedding_ptr: ?[*]const f32,
            embedding_len: u64,
            k: u64,
            consume_ctx: ?*anyopaque,
            consume: abi.ResolutionCandidateConsumeFn,
        ) callconv(.c) abi.Status {
            const self: *CandidateBridge = @ptrCast(@alignCast(ptr orelse return .invalid_argument));
            const source = self.source orelse return .invalid_argument;
            if (embedding_len > 0 and embedding_ptr == null) return .invalid_argument;
            const embedding = if (embedding_len == 0)
                &.{}
            else
                embedding_ptr.?[0..@intCast(embedding_len)];
            var bridge = CandidateConsumerBridge{ .ctx = consume_ctx, .consume = consume };
            source.nearest(
                self.alloc,
                table.slice(),
                .{
                    .index_name = index_name.slice(),
                    .embedding = embedding,
                    .k = @intCast(@min(k, std.math.maxInt(usize))),
                },
                &bridge,
                CandidateConsumerBridge.consumeCandidate,
            ) catch |err| return kernel_error_identity.statusFromError(err);
            return .ok;
        }
    };

    fn entitySupportsCuration(ptr: ?*anyopaque, supported: *u8) callconv(.c) abi.Status {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr orelse return .invalid_argument));
        const sink = self.entity_sink orelse return .invalid_argument;
        supported.* = @intFromBool(sink.supportsCuration() catch |err| return kernel_error_identity.statusFromError(err));
        return .ok;
    }

    fn entityUpsert(
        ptr: ?*anyopaque,
        table: abi.BorrowedBytes,
        key: abi.BorrowedBytes,
        doc_json: abi.BorrowedBytes,
    ) callconv(.c) abi.Status {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr orelse return .invalid_argument));
        const sink = self.entity_sink orelse return .invalid_argument;
        sink.upsert(self.alloc, table.slice(), key.slice(), doc_json.slice()) catch |err|
            return kernel_error_identity.statusFromError(err);
        return .ok;
    }

    fn entityUpsertBatch(
        ptr: ?*anyopaque,
        entries_ptr: ?[*]const abi.EntityUpsert,
        entry_count: u64,
    ) callconv(.c) abi.Status {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr orelse return .invalid_argument));
        const sink = self.entity_sink orelse return .invalid_argument;
        if (entry_count > 0 and entries_ptr == null) return .invalid_argument;
        const encoded = if (entry_count == 0) &.{} else entries_ptr.?[0..@intCast(entry_count)];
        const entries = self.alloc.alloc(runtime_callbacks.EntityUpsert, encoded.len) catch return .out_of_memory;
        defer self.alloc.free(entries);
        for (encoded, entries) |source, *destination| destination.* = .{
            .table = source.table.slice(),
            .storage_table = if (source.storage_table.slice().len == 0) null else source.storage_table.slice(),
            .key = source.key.slice(),
            .doc_json = source.doc_json.slice(),
            .delete = source.delete != 0,
            .skip_if_missing = source.skip_if_missing != 0,
        };
        sink.upsertBatch(self.alloc, entries) catch |err|
            return kernel_error_identity.statusFromError(err);
        return .ok;
    }

    fn promotionOwner(
        ptr: ?*anyopaque,
        group_id: u64,
    ) callconv(.c) u8 {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr orelse return 0));
        const source = self.promotion_leadership_source orelse return 1;
        return @intFromBool(source.isLocalLeader(group_id));
    }

    pub fn withNativeMigrationPolicy(self: *ProvisionedKernelOwnerSource, policy: runtime_callbacks.DenseNativeMigrationPolicySource) *ProvisionedKernelOwnerSource {
        std.debug.assert(self.entries.items.len == 0);
        self.native_migration_policy = policy;
        return self;
    }

    fn nativeAuthorityPermitted(ptr: ?*const anyopaque) callconv(.c) u8 {
        const self: *const ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr.?));
        return @intFromBool(self.native_migration_policy.?.authorityPermitted());
    }

    fn runtimeHooksConfig(self: *ProvisionedKernelOwnerSource) abi.RuntimeHooksConfig {
        return .{
            .artifact_publication_ctx = if (self.artifact_publications != null) self else null,
            .artifact_publication_enqueue_fn = if (self.artifact_publications != null) enqueueArtifactPublication else null,
            .artifact_publication_enqueue_tracked_fn = if (self.artifact_publications) |port| if (port.enqueue_tracked_fn != null) enqueueTrackedArtifactPublication else null else null,
            .artifact_publication_applied_fn = if (self.artifact_publications) |port| if (port.applied_fn != null) artifactPublicationApplied else null else null,
            .coordinated_ttl_ctx = if (self.coordinated_ttl != null) self else null,
            .coordinated_ttl_enqueue_fn = if (self.coordinated_ttl != null) enqueueCoordinatedTtl else null,
            .native_authority_ctx = if (self.native_migration_policy != null) self else null,
            .native_authority_fn = if (self.native_migration_policy != null) nativeAuthorityPermitted else null,
            .resolution_candidates = if (self.resolution_candidate_source != null) self.candidate_bridge.config() else .{},
            .entity_sink = if (self.entity_sink != null) .{
                .callback_ctx = self,
                .upsert_fn = entityUpsert,
                .upsert_batch_fn = entityUpsertBatch,
                .supports_curation_fn = entitySupportsCuration,
            } else .{},
            .promotion_owner_ctx = if (self.promotion_leadership_source != null) self else null,
            .promotion_owner_fn = if (self.promotion_leadership_source != null) promotionOwner else null,
        };
    }

    pub fn withCoordinatedTtl(self: *ProvisionedKernelOwnerSource, port: server_coordinated_ttl.Port) *ProvisionedKernelOwnerSource {
        std.debug.assert(self.entries.items.len == 0);
        self.coordinated_ttl = port;
        return self;
    }

    pub fn withArtifactPublications(self: *ProvisionedKernelOwnerSource, port: @import("../storage/artifact_publication_dispatch.zig").Port) *ProvisionedKernelOwnerSource {
        std.debug.assert(self.entries.items.len == 0);
        self.artifact_publications = port;
        return self;
    }

    fn enqueueArtifactPublication(ptr: ?*anyopaque, group_id: u64, namespace: *const [24]u8, command: abi.BorrowedBytes) callconv(.c) abi.Status {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr orelse return .invalid_argument));
        const port = self.artifact_publications orelse return .invalid_argument;
        if (command.len == 0 or command.ptr == null) return .invalid_argument;
        port.enqueue(group_id, namespace.*, command.slice()) catch |err| {
            std.log.debug("artifact publication admission deferred group_id={d} error={s}", .{ group_id, @errorName(err) });
            return kernel_error_identity.statusFromError(err);
        };
        return .ok;
    }

    fn enqueueTrackedArtifactPublication(ptr: ?*anyopaque, group_id: u64, namespace: *const [24]u8, command: abi.BorrowedBytes, receipt: *abi.ArtifactDispatchReceipt) callconv(.c) abi.Status {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr orelse return .invalid_argument));
        const port = self.artifact_publications orelse return .invalid_argument;
        const enqueue = port.enqueue_tracked_fn orelse return .invalid_argument;
        if (command.len == 0 or command.ptr == null) return .invalid_argument;
        enqueue(port.ptr, group_id, namespace.*, command.slice(), receipt) catch |err|
            return kernel_error_identity.statusFromError(err);
        return .ok;
    }

    fn artifactPublicationApplied(ptr: ?*anyopaque, group_id: u64, out: *abi.ArtifactDispatchReceipt.Applied) callconv(.c) void {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr orelse return));
        const port = self.artifact_publications orelse return;
        const observe = port.applied_fn orelse return;
        observe(port.ptr, group_id, out);
    }

    fn enqueueCoordinatedTtl(ptr: ?*anyopaque, request: *const abi.CoordinatedTtlRequest) callconv(.c) u8 {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr orelse return 1));
        const port = self.coordinated_ttl orelse return 1;
        if (request.candidate_count > abi.coordinated_ttl_page_capacity or
            (request.candidate_count != 0 and request.candidates == null)) return 1;
        var candidates: [abi.coordinated_ttl_page_capacity]server_coordinated_ttl.Candidate = undefined;
        for (candidates[0..request.candidate_count], 0..) |*dest, index| {
            const source = request.candidates.?[index];
            if (source.key.len != 0 and source.key.ptr == null) return 1;
            dest.* = .{ .key = source.key.slice(), .row_version = source.row_version, .ttl_timestamp_ns = source.ttl_timestamp_ns, .expected_content_digest = source.expected_content_digest };
        }
        if (request.ttl_field.len != 0 and request.ttl_field.ptr == null) return 1;
        _ = port.expire(.{ .table_id = request.table_id, .group_id = request.group_id, .schema_version = request.schema_version, .ttl_duration_ns = request.ttl_duration_ns, .ttl_field = request.ttl_field.slice(), .observed_at_unix_ns = request.observed_at_unix_ns, .grace_period_ns = request.grace_period_ns, .candidates = candidates[0..request.candidate_count] }) catch return 1;
        return 0;
    }

    fn transactionRecoveryResolve(
        ptr: ?*anyopaque,
        txn_id: *const abi.TxnId,
        participant: abi.BorrowedBytes,
        status: abi.TxnStatus,
        commit_version: u64,
    ) callconv(.c) abi.Status {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr orelse return .invalid_argument));
        const source = self.transaction_recovery_source orelse return .invalid_argument;
        source.resolve(
            txn_id.bytes,
            participant.slice(),
            switch (status) {
                .pending => return .invalid_argument,
                .committed => .committed,
                .aborted => .aborted,
            },
            commit_version,
        ) catch |err| return transactionRecoveryStatus(err);
        return .ok;
    }

    fn transactionRecoveryOwns(
        ptr: ?*anyopaque,
        owner_participant: abi.BorrowedBytes,
    ) callconv(.c) u8 {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr orelse return 0));
        const source = self.transaction_recovery_source orelse return 0;
        return @intFromBool(source.owns(owner_participant.slice()));
    }

    fn transactionRecoveryAcknowledge(
        ptr: ?*anyopaque,
        txn_id: *const abi.TxnId,
        owner_participant: abi.BorrowedBytes,
        participant: abi.BorrowedBytes,
    ) callconv(.c) abi.Status {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr orelse return .invalid_argument));
        const source = self.transaction_recovery_source orelse return .invalid_argument;
        source.acknowledge(
            txn_id.bytes,
            owner_participant.slice(),
            participant.slice(),
        ) catch |err| return transactionRecoveryStatus(err);
        return .ok;
    }

    fn transactionRecoveryAcknowledgeMany(ptr: ?*anyopaque, txn_id: *const abi.TxnId, owner_participant: abi.BorrowedBytes, participants_ptr: ?[*]const abi.BorrowedBytes, participants_len: usize) callconv(.c) abi.Status {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr orelse return .invalid_argument));
        const source = self.transaction_recovery_source orelse return .invalid_argument;
        if (participants_len == 0 or participants_len > 64) return .invalid_argument;
        const bytes = (participants_ptr orelse return .invalid_argument)[0..participants_len];
        var members: [64][]const u8 = undefined;
        for (bytes, members[0..participants_len]) |item, *member| member.* = item.slice();
        source.acknowledgeMany(txn_id.bytes, owner_participant.slice(), members[0..participants_len]) catch |err| return transactionRecoveryStatus(err);
        return .ok;
    }

    fn transactionRecoveryCleanup(
        ptr: ?*anyopaque,
        txn_id: *const abi.TxnId,
        owner_participant: abi.BorrowedBytes,
        cutoff_timestamp: u64,
        retained_cutoff_timestamp: u64,
    ) callconv(.c) abi.Status {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr orelse return .invalid_argument));
        const source = self.transaction_recovery_source orelse return .invalid_argument;
        source.cleanup(
            txn_id.bytes,
            owner_participant.slice(),
            cutoff_timestamp,
            retained_cutoff_timestamp,
        ) catch |err| return transactionRecoveryStatus(err);
        return .ok;
    }

    fn transactionRecoveryConfig(self: *ProvisionedKernelOwnerSource) abi.TransactionRecoveryConfig {
        const source = self.transaction_recovery_source orelse return .{};
        const options = source.options();
        if (!options.enabled) return .{};
        return .{
            .enabled = 1,
            .lease_owned = @intFromBool(options.lease_owned),
            .replicated_metadata = @intFromBool(options.replicated_metadata),
            .interval_ms = options.interval_ms,
            .cutoff_ns = options.cutoff_ns,
            .callback_ctx = self,
            .owner_id = .fromSlice(options.owner_id),
            .resolve_participant_fn = transactionRecoveryResolve,
            .owns_recovery_fn = if (options.replicated_metadata) transactionRecoveryOwns else null,
            .acknowledge_participant_fn = if (options.replicated_metadata) transactionRecoveryAcknowledge else null,
            .acknowledge_participants_fn = if (options.replicated_metadata) transactionRecoveryAcknowledgeMany else null,
            .cleanup_transaction_fn = if (options.replicated_metadata) transactionRecoveryCleanup else null,
        };
    }

    fn acquireDescriptor(
        self: *ProvisionedKernelOwnerSource,
        group_id: u64,
        table_name: []const u8,
        path: []const u8,
        descriptor: descriptor_contract.Descriptor,
    ) !Lease {
        return try self.acquireDescriptorWithMode(group_id, table_name, path, descriptor, false, .resident, .{});
    }

    pub const RestoreOwnerOptions = struct {
        secret_store: ?*anyopaque = null,
        node_config: ?*const anyopaque = null,
        source_byte_budget: u64 = 1024 * 1024,
    };

    pub const OwnedRestoreDescriptor = struct {
        descriptor: descriptor_contract.Descriptor,

        pub fn view(self: *const OwnedRestoreDescriptor) descriptor_contract.Descriptor {
            return self.descriptor;
        }

        pub fn deinit(self: *OwnedRestoreDescriptor, alloc: std.mem.Allocator) void {
            alloc.free(self.descriptor.schema_json);
            alloc.free(self.descriptor.indexes_json);
            alloc.free(self.descriptor.restore_bootstrap_json);
            descriptor_contract.freeInitialRange(alloc, self.descriptor.initial_range);
            self.* = undefined;
        }
    };

    pub const RestoreDescriptorUse = enum { read, mutate, resolve };
    pub const RestoreDescriptorRecovery = struct {
        const VTable = struct { recover: @FieldType(RestoreDescriptorRecovery, "recover_fn") };
        const Boundary = @import("antfly_local_sources").runtime_callback_abi.Boundary(VTable);
        ptr: *anyopaque,
        recover_fn: *const fn (*anyopaque, std.mem.Allocator, u64, []const u8, [32]u8, [16]u8, RestoreDescriptorUse, @import("antfly_local_sources").api_operation.RequestContext) anyerror!OwnedRestoreDescriptor,
        boundary_dispatch: Boundary.Dispatch = Boundary.local_dispatch,

        fn recover(self: @This(), alloc: std.mem.Allocator, group_id: u64, table_name: []const u8, scope: [32]u8, plan_id: [16]u8, use: RestoreDescriptorUse, context: @import("antfly_local_sources").api_operation.RequestContext) !OwnedRestoreDescriptor {
            return Boundary.call("recover", self.boundary_dispatch, self.recover_fn, .{ self.ptr, alloc, group_id, table_name, scope, plan_id, use, context });
        }
    };

    pub fn withRestoreDescriptorRecovery(self: *ProvisionedKernelOwnerSource, recovery: RestoreDescriptorRecovery) *ProvisionedKernelOwnerSource {
        self.restore_descriptor_recovery = recovery;
        return self;
    }

    /// Cold hidden-owner recovery is bounded by its explicit plan identity.
    /// Only the host's authoritative restore-plan callback can supply a missing
    /// descriptor; ordinary named-table discovery is never an alternative.
    pub fn resolveRestoreDescriptor(self: *ProvisionedKernelOwnerSource, alloc: std.mem.Allocator, group_id: u64, table_name: []const u8, scope: [32]u8, plan_id: ?[16]u8, use: RestoreDescriptorUse, context: @import("antfly_local_sources").api_operation.RequestContext) !OwnedRestoreDescriptor {
        try context.ensureActive();
        var descriptor = if (try self.cachedRestoreDescriptor(alloc, group_id, table_name, scope)) |cached| cached else blk: {
            const plan = plan_id orelse return error.RestoreStagingScopeChanged;
            if (std.mem.allEqual(u8, &plan, 0)) return error.RestoreStagingScopeChanged;
            const recovery = self.restore_descriptor_recovery orelse return error.RestoreStagingScopeChanged;
            break :blk try recovery.recover(alloc, group_id, table_name, scope, plan, use, context);
        };
        errdefer descriptor.deinit(alloc);
        var parsed = try std.json.parseFromSlice(@import("antfly_local_sources").storage_db_restore_staging_contract.OwnerBootstrap, alloc, descriptor.descriptor.restore_bootstrap_json, .{});
        defer parsed.deinit();
        try parsed.value.validate();
        const namespace = parsed.value.scope.target_namespace;
        if (!std.mem.eql(u8, &scope, &parsed.value.scope.digest()) or
            !std.mem.eql(u8, table_name, parsed.value.table_name) or namespace.shard_id != group_id or
            namespace.table_id != descriptor.descriptor.identity.table_id or namespace.range_id != descriptor.descriptor.identity.range_id or
            descriptor.descriptor.identity.shard_id != group_id) return error.RestoreStagingScopeChanged;
        // The root can advance after the immutable plan descriptor is read.
        // Re-resolve it on retry; this is not a changed restore scope.
        if (descriptor.descriptor.lsm_root_generation != self.visibleRootGeneration(group_id)) return error.StorageKernelOwnerTransitionRequired;
        if (plan_id) |plan| if (!std.mem.eql(u8, &plan, &parsed.value.scope.plan_id)) return error.RestoreStagingScopeChanged;
        try context.ensureActive();
        return descriptor;
    }

    pub fn cachedRestoreDescriptor(self: *ProvisionedKernelOwnerSource, alloc: std.mem.Allocator, group_id: u64, table_name: []const u8, scope: [32]u8) !?OwnedRestoreDescriptor {
        const generation = self.visibleRootGeneration(group_id);
        var pinned: Lease = blk: {
            lock(&self.mutex);
            defer self.mutex.unlock();
            for (self.entries.items) |entry| {
                if (entry.group_id != group_id or !std.mem.eql(u8, entry.table_name, table_name) or entry.retired or entry.closing or entry.generation != generation or entry.restore_bootstrap_json.len == 0) continue;
                if (!tryReserveEntryLeaseLocked(entry, .shared)) return error.StorageReadTemporarilyUnavailable;
                break :blk .{ .source = self, .entry = entry };
            }
            return null;
        };
        defer pinned.deinit();
        const entry = pinned.entry;
        {
            var bootstrap = try std.json.parseFromSlice(@import("antfly_local_sources").storage_db_restore_staging_contract.OwnerBootstrap, alloc, entry.restore_bootstrap_json, .{});
            defer bootstrap.deinit();
            if (!std.mem.eql(u8, &scope, &bootstrap.value.scope.digest())) return error.RestoreStagingScopeChanged;
            const schema_json = try alloc.dupe(u8, entry.schema_json);
            errdefer alloc.free(schema_json);
            const indexes_json = try alloc.dupe(u8, entry.indexes_json);
            errdefer alloc.free(indexes_json);
            const restore_bootstrap_json = try alloc.dupe(u8, entry.restore_bootstrap_json);
            errdefer alloc.free(restore_bootstrap_json);
            const initial_range = try descriptor_contract.cloneInitialRange(alloc, entry.initial_range);
            return .{ .descriptor = .{
                .lsm_root_generation = entry.generation,
                .identity = entry.identity,
                .schema_json = schema_json,
                .indexes_json = indexes_json,
                .restore_bootstrap_json = restore_bootstrap_json,
                .restore_cancel_recovery = entry.restore_cancel_recovery,
                .restore_ha_replay = entry.restore_ha_replay,
                .table_storage = entry.table_storage,
                .initial_range = initial_range,
            } };
        }
    }

    /// The caller supplies an authoritative private descriptor, never a public
    /// name lookup. Opening and all physical work remain in the compiled owner.
    pub fn primeRestoreOwner(self: *ProvisionedKernelOwnerSource, group_id: u64, table_name: []const u8, descriptor: descriptor_contract.Descriptor) !void {
        if (descriptor.restore_bootstrap_json.len == 0) return error.RestoreStagingScopeChanged;
        if (descriptor.lsm_root_generation != self.visibleRootGeneration(group_id)) return error.StorageKernelOwnerTransitionRequired;
        const path = try std.fmt.allocPrint(self.alloc, "{s}/group-{d}/table-db", .{ self.replica_root_dir, group_id });
        defer self.alloc.free(path);
        var lease = try self.acquireDescriptor(group_id, table_name, path, descriptor);
        defer lease.deinit();
    }

    pub fn primeInitialChildOwner(self: *ProvisionedKernelOwnerSource, group_id: u64, table_name: []const u8, descriptor: descriptor_contract.Descriptor) !void {
        if (descriptor.initial_child_bootstrap_json.len == 0 or descriptor.restore_bootstrap_json.len != 0 or
            descriptor.lsm_root_generation != self.visibleRootGeneration(group_id)) return error.InvalidInitialChildPublication;
        const path = try std.fmt.allocPrint(self.alloc, "{s}/group-{d}/table-db", .{ self.replica_root_dir, group_id });
        defer self.alloc.free(path);
        var lease = try self.acquireDescriptor(group_id, table_name, path, descriptor);
        defer lease.deinit();
    }

    /// Retire only the exact private owner named by a terminal metadata
    /// cancellation. A public owner (or a different hidden plan) is never
    /// evicted by a delayed supervisor round. Active leases drain normally;
    /// callers retry until this returns true.
    pub fn retireCanceledInitialChildOwner(
        self: *ProvisionedKernelOwnerSource,
        group_id: u64,
        table_name: []const u8,
        expected: @import("antfly_local_sources").storage_db_relational_initial_child_publication.Bootstrap,
    ) !bool {
        try expected.validate();
        lock(&self.mutex);
        defer self.mutex.unlock();
        for (self.entries.items) |entry| {
            if (entry.group_id != group_id or !std.mem.eql(u8, entry.table_name, table_name)) continue;
            if (entry.initial_child_bootstrap_json.len == 0 or
                entry.identity.table_id != expected.namespace.table_id or
                entry.identity.shard_id != expected.namespace.shard_id or
                entry.identity.range_id != expected.namespace.range_id)
                return error.InitialChildPublicationChanged;
            var stored = std.json.parseFromSlice(@TypeOf(expected), self.alloc, entry.initial_child_bootstrap_json, .{ .ignore_unknown_fields = false }) catch return error.InvalidInitialChildPublication;
            defer stored.deinit();
            if (!stored.value.eql(expected)) return error.InitialChildPublicationChanged;
            entry.retired = true;
        }
        self.drainRetiredLocked(group_id, table_name);
        for (self.entries.items) |entry| {
            if (entry.group_id == group_id and std.mem.eql(u8, entry.table_name, table_name)) return false;
        }
        return true;
    }

    /// A not-yet-published child has no catalog route. Only the exact hidden
    /// descriptor admitted by metadata may read its private control record;
    /// ordinary group reads must continue through the public route fence.
    pub fn lookupInitialChildPrivate(
        self: *ProvisionedKernelOwnerSource,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        expected: @import("antfly_local_sources").storage_db_relational_initial_child_publication.Bootstrap,
        opts: db_types.LookupOptions,
    ) !?table_read_source.LookupResponse {
        try expected.validate();
        if (!std.mem.eql(u8, opts.relational_topology_json, "{\"mode\":\"initial_child_preflight\"}") and
            !std.mem.eql(u8, opts.relational_topology_json, "{\"mode\":\"initial_child_publication\"}"))
            return error.InvalidInitialChildPublication;
        try self.prepareLookupRead(group_id, "", opts, .stale);
        var lease = try self.acquirePreparedOwner(group_id, table_name);
        defer lease.deinit();
        if (lease.entry.initial_child_bootstrap_json.len == 0 or
            lease.entry.identity.table_id != expected.namespace.table_id or
            lease.entry.identity.shard_id != expected.namespace.shard_id or
            lease.entry.identity.range_id != expected.namespace.range_id)
            return error.InitialChildPublicationChanged;
        var stored = std.json.parseFromSlice(@TypeOf(expected), alloc, lease.entry.initial_child_bootstrap_json, .{ .ignore_unknown_fields = false }) catch return error.InvalidInitialChildPublication;
        defer stored.deinit();
        if (!stored.value.eql(expected)) return error.InitialChildPublicationChanged;
        const request_json = try table_reads.encodeStorageKernelLookupRequest(alloc, "", opts);
        defer alloc.free(request_json);
        var response = lease.owner().lookupJson(table_name, request_json) catch |err| switch (err) {
            error.NotFound => return null,
            else => return err,
        };
        defer response.deinit();
        return .{ .json = try alloc.dupe(u8, response.bytes()), .version = response.version(), .expected_content_digest = response.expectedContentDigest() };
    }

    pub fn applyFkGenerationNative(
        self: *ProvisionedKernelOwnerSource,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        req: db_types.BatchRequest,
    ) !void {
        const command = req.relational_topology orelse return error.InvalidBatchRequest;
        if (command.fence.owner_group_id != group_id) return error.IntegrityTopologyChanged;
        var lease = try self.acquireWithControls(group_id, table_name, .{ .allow_deferred_catalog = true });
        defer lease.deinit();
        if (lease.entry.identity.table_id != command.fence.namespace.table_id or
            lease.entry.identity.shard_id != command.fence.namespace.shard_id or
            lease.entry.identity.range_id != command.fence.namespace.range_id) return error.IntegrityTopologyChanged;
        const encoded = try table_writes.encodeStorageKernelBatchRequest(alloc, req);
        defer alloc.free(encoded);
        var response = try lease.owner().nativeFkGenerationControlJson(table_name, encoded);
        defer response.deinit();
    }

    pub fn applyInitialChildNative(
        self: *ProvisionedKernelOwnerSource,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        expected: @import("antfly_local_sources").storage_db_relational_initial_child_publication.Bootstrap,
        req: db_types.BatchRequest,
        operation_index: u64,
    ) !void {
        try expected.validate();
        var lease = try self.acquirePreparedOwner(group_id, table_name);
        defer lease.deinit();
        if (lease.entry.initial_child_bootstrap_json.len == 0 or
            lease.entry.identity.table_id != expected.namespace.table_id or
            lease.entry.identity.shard_id != expected.namespace.shard_id or
            lease.entry.identity.range_id != expected.namespace.range_id)
            return error.InitialChildPublicationChanged;
        var stored = std.json.parseFromSlice(@TypeOf(expected), alloc, lease.entry.initial_child_bootstrap_json, .{ .ignore_unknown_fields = false }) catch return error.InvalidInitialChildPublication;
        defer stored.deinit();
        if (!stored.value.eql(expected)) return error.InitialChildPublicationChanged;
        const encoded = try table_writes.encodeStorageKernelBatchRequest(alloc, req);
        defer alloc.free(encoded);
        var response = try lease.owner().nativeInitialChildControlJson(table_name, encoded, operation_index);
        defer response.deinit();
    }

    pub fn restoreOwnerControl(
        self: *ProvisionedKernelOwnerSource,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        descriptor: descriptor_contract.Descriptor,
        input: @import("restore_owner.zig").Request,
        proposer: ?@import("restore_owner.zig").Proposer,
        options: RestoreOwnerOptions,
        request: @import("antfly_local_sources").api_operation.RequestContext,
    ) !@import("restore_owner.zig").Response {
        try request.ensureActive();
        try input.validate(group_id);
        if (descriptor.restore_bootstrap_json.len == 0) return error.RestoreStagingScopeChanged;
        if (descriptor.lsm_root_generation != self.visibleRootGeneration(group_id)) return error.StorageKernelOwnerTransitionRequired;
        var bootstrap = try std.json.parseFromSlice(@import("antfly_local_sources").storage_db_restore_staging_contract.OwnerBootstrap, alloc, descriptor.restore_bootstrap_json, .{});
        defer bootstrap.deinit();
        if (!std.mem.eql(u8, &bootstrap.value.scope.digest(), &input.scope.digest())) return error.RestoreStagingScopeChanged;
        if (input.action == .install_generation_admissions) {
            const expected = bootstrap.value.generation_admission orelse return error.RestoreSourceProofMissing;
            const command = input.generation_admissions.?;
            if (!std.mem.eql(u8, &expected.source_summary_digest, &command.source_summary_digest) or
                !std.mem.eql(u8, &expected.expected_receipt_digest, &try @import("antfly_local_sources").storage_db_restore_staging_contract.admissionReceiptDigest(command)))
                return error.RestoreStagingScopeChanged;
        }
        var prepared = try self.prepareRestoreOwnerControl(alloc, group_id, table_name, descriptor, input, options, request);
        defer prepared.deinit();
        const encoded = prepared.value.batch_json orelse return prepared.value.response;
        var batch = try @import("antfly_local_sources").api_internal_batch.parseInternalBatchRequest(alloc, encoded);
        defer batch.deinit(alloc);
        const scope = batch.req.restore_staging_scope orelse return error.RestoreStagingScopeChanged;
        if (!std.mem.eql(u8, &scope, &input.scope.digest()) or batch.req.restore_staging == null) return error.RestoreStagingScopeChanged;
        // No owner lease crosses the proposal callback: Raft apply must acquire
        // this same owner, and the returned receipt must reflect that commit.
        if (proposer) |replicated| {
            try replicated.submit(batch.req, request);
        } else {
            _ = try self.batchGroupLocalWithDescriptor(alloc, group_id, table_name, batch.req, descriptor);
        }
        const followup = if (input.action == .publish or input.action == .cancel or input.action == .install_generation_admissions) input else input.statusRead();
        var committed = try self.prepareRestoreOwnerControl(alloc, group_id, table_name, descriptor, followup, options, request);
        defer committed.deinit();
        if (committed.value.batch_json != null) return error.RestoreStagingScopeChanged;
        committed.value.response.source_next_offset = prepared.value.response.source_next_offset;
        return committed.value.response;
    }

    fn prepareRestoreOwnerControl(
        self: *ProvisionedKernelOwnerSource,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        descriptor: descriptor_contract.Descriptor,
        input: @import("restore_owner.zig").Request,
        options: RestoreOwnerOptions,
        request: @import("antfly_local_sources").api_operation.RequestContext,
    ) !std.json.Parsed(@import("restore_owner.zig").Prepared) {
        const path = try std.fmt.allocPrint(alloc, "{s}/group-{d}/table-db", .{ self.replica_root_dir, group_id });
        defer alloc.free(path);
        const json = try std.json.Stringify.valueAlloc(alloc, input, .{});
        defer alloc.free(json);
        var lease = try self.acquireDescriptorWithMode(group_id, table_name, path, descriptor, false, .resident, .{ .execution_deadline_ns = request.deadline_ns, .execution_io = request.deadline_io, .cancellation = request.cancellation });
        defer lease.deinit();
        var cancellation = request.cancellation;
        const native_context = try platformDeadlineContext(request);
        var result = try lease.owner().restoreControlJson(.{
            .control = .{
                .table_name = .fromSlice(table_name),
                .request_json = .fromSlice(json),
                .execution_deadline_ns = native_context.deadline_ns orelse 0,
                .has_execution_deadline = @intFromBool(native_context.deadline_ns != null),
                .cancellation_ctx = &cancellation,
                .cancellation_fn = cancellationTokenRequested,
            },
            .source_byte_budget = options.source_byte_budget,
            .secret_store = options.secret_store,
            .node_config = options.node_config,
        });
        defer result.deinit();
        return std.json.parseFromSlice(@import("restore_owner.zig").Prepared, alloc, result.bytes(), .{ .allocate = .alloc_always });
    }

    /// Lease only an already-resident owner whose complete catalog descriptor
    /// still matches. Observability uses this path so a cold status read never
    /// opens storage or discards query-warmed physical coverage.
    fn acquireIfPresent(
        self: *ProvisionedKernelOwnerSource,
        group_id: u64,
        table_name: []const u8,
    ) !?Lease {
        return self.acquireResidentObservation(group_id, table_name);
    }

    fn acquireResidentObservation(
        self: *ProvisionedKernelOwnerSource,
        group_id: u64,
        table_name: []const u8,
    ) !?Lease {
        var descriptor = try self.loadDescriptor(self.alloc, group_id, table_name);
        defer descriptor.deinit(self.alloc);
        // Observation cannot change residency. A cold open reserves lifecycle
        // changes until dense recovery completes, but only the short state
        // lock is needed to borrow a validated, already resident sibling.
        lock(&self.mutex.state);
        defer self.mutex.unlock();
        if (self.quiescing or self.mutex.reservations.forGroup(group_id) != null) return null;
        for (self.entries.items) |entry| {
            if (entry.group_id != group_id or !std.mem.eql(u8, entry.table_name, table_name)) continue;
            if (!residentObservationMatches(entry, &descriptor)) return null;
            return try self.borrowEntryLocked(entry);
        }
        return null;
    }

    fn residentObservationMatches(entry: *const Entry, descriptor: *const LoadedDescriptor) bool {
        return !entry.retired and !entry.opened_for_historical_apply and entry.generation == descriptor.generation and
            entry.identity.eql(descriptor.identity) and
            std.mem.eql(u8, entry.schema_json, descriptor.schema_json) and
            std.mem.eql(u8, entry.indexes_json, descriptor.indexes_json) and
            descriptor_contract.initialRangesEqual(entry.initial_range, descriptor.initial_range) and
            std.meta.eql(entry.table_storage, descriptor.table_storage);
    }

    /// The registry mutex and a validated descriptor pin this entry. Borrowing
    /// must neither adopt residency nor admit new work after transient cleanup.
    fn borrowEntryLocked(self: *ProvisionedKernelOwnerSource, entry: *Entry) !Lease {
        if (entry.retired or entry.closing or entry.transient_retirement_pending or !tryReserveEntryLeaseLocked(entry, .shared))
            return error.StorageReadTemporarilyUnavailable;
        _ = self.owner_cache_hits.fetchAdd(1, .monotonic);
        return .{ .source = self, .entry = entry };
    }

    const Residency = enum { transient, resident };

    fn acquireDescriptorExclusive(
        self: *ProvisionedKernelOwnerSource,
        group_id: u64,
        table_name: []const u8,
        path: []const u8,
        descriptor: descriptor_contract.Descriptor,
        residency: Residency,
    ) !Lease {
        return try self.acquireDescriptorWithMode(group_id, table_name, path, descriptor, true, residency, .{});
    }

    fn acquireDescriptorForReconcile(
        self: *ProvisionedKernelOwnerSource,
        group_id: u64,
        table_name: []const u8,
        path: []const u8,
        descriptor: descriptor_contract.Descriptor,
        wait_for_readers: bool,
        residency: Residency,
        controls: ReadControls,
    ) !?Lease {
        var reconcile_controls = controls;
        reconcile_controls.allow_deferred_catalog = true;
        if (wait_for_readers) return try self.acquireDescriptorWithMode(group_id, table_name, path, descriptor, true, residency, reconcile_controls);
        // Periodic inspection must yield to admitted foreground/maintenance
        // leases. Queueing a writer here closes foreground admission while an
        // existing lease may itself be waiting for a long derived-index apply.
        // Return busy without installing that gate; the startup scheduler
        // retains the inspection debt and retries. Explicit structural changes
        // and admitted repair work keep their writer-preference contract.
        return self.acquireDescriptorOnce(group_id, table_name, path, descriptor, .exclusive_if_idle, residency, reconcile_controls) catch |err| switch (err) {
            error.StorageKernelOwnerTransitionRequired, error.StorageKernelOwnerStaleDescriptor => null,
            else => return err,
        };
    }

    fn acquireDescriptorWithMode(
        self: *ProvisionedKernelOwnerSource,
        group_id: u64,
        table_name: []const u8,
        path: []const u8,
        descriptor: descriptor_contract.Descriptor,
        exclusive: bool,
        residency: Residency,
        controls: ReadControls,
    ) !Lease {
        try controls.check();
        var lease = self.acquireDescriptorOnce(group_id, table_name, path, descriptor, if (exclusive) .exclusive else .shared, residency, controls) catch |err| switch (err) {
            error.StorageKernelOwnerStaleDescriptor => return err,
            error.StorageKernelOwnerTransitionRequired, error.StorageKernelOwnerRegistryContended, error.StorageKernelColdSlotBusy => try self.acquireDescriptorAfterTransition(
                group_id,
                table_name,
                path,
                descriptor,
                exclusive,
                residency,
                controls,
                err,
            ),
            else => return err,
        };
        errdefer lease.deinit();
        if (lease.entry.catalog_deferred and !controls.allow_deferred_catalog and !controls.historical_raft_apply)
            return error.StorageReadTemporarilyUnavailable;
        try controls.check();
        return lease;
    }

    fn acquireDescriptorAfterTransition(
        self: *ProvisionedKernelOwnerSource,
        group_id: u64,
        table_name: []const u8,
        path: []const u8,
        descriptor: descriptor_contract.Descriptor,
        exclusive: bool,
        residency: Residency,
        controls: ReadControls,
        initial_error: anyerror,
    ) !Lease {
        errdefer if (exclusive) self.clearExclusivePending(group_id, table_name);
        var wait_io_impl = std.Io.Threaded.init(self.alloc, .{});
        defer wait_io_impl.deinit();
        const wait_io = wait_io_impl.io();
        const transition_wait_ns = 5 * std.time.ns_per_s;
        var deadline_ns = platform_time.monotonicNs() +| transition_wait_ns;
        const trace_start = if (controls.trace_query_id != null) platform_time.monotonicNs() else 0;
        var registry_retries: usize = 0;
        var transition_retries: usize = 0;
        var slot_retries: usize = 0;
        var polled_ns: u64 = 0;
        defer if (controls.trace_query_id) |id| std.log.info("antfly_stall_dense query={d} group={d} phase=owner_retry_summary initial={s} registry={d} transition={d} slot={d} poll_ns={d} elapsed_ns={d} at_ns={d}", .{ id, group_id, @errorName(initial_error), registry_retries, transition_retries, slot_retries, polled_ns, platform_time.monotonicNs() -| trace_start, platform_time.monotonicNs() });
        var reason = initial_error;
        if (controls.point_request) |point| point.initial_wait = initial_error;
        var waiter: ColdOwnerOpen.Waiter = .{ .io = wait_io, .request_group = group_id, .point_read = controls.primaryRequest() != null };
        defer self.cold_open.unsubscribe(&waiter);
        var retry_controls = controls;
        if (controls.joinsRecovery()) retry_controls.cold_recheck = &waiter;
        while (true) {
            try controls.check();
            // A slot wait was registered while inspecting the registry. A
            // lock collision can only join an open for this request's group.
            // An initial miss has no waiter yet: retry admission to see whether
            // the requested owner became warm before the slow path started.
            if (controls.point_request) |point| point.last_wait = reason;
            const joined = switch (reason) {
                error.StorageKernelColdSlotBusy => waiter.pending,
                // Point requests may have missed primaryAvailable. Only
                // subscribe after checking the opening lookup under the
                // registry lock. Dense requests need the final wake anyway.
                error.StorageKernelOwnerRegistryContended => !waiter.point_read and controls.joinsRecovery() and self.cold_open.subscribe(&waiter, group_id),
                else => false,
            };
            if (controls.trace_query_id != null) switch (reason) {
                error.StorageKernelOwnerRegistryContended => registry_retries += 1,
                error.StorageKernelOwnerTransitionRequired => transition_retries += 1,
                error.StorageKernelColdSlotBusy => slot_retries += 1,
                else => {},
            };
            if (joined) {
                // This request needs the cold-open reservation. Exclude only
                // the observed recovery wait from the ordinary contention
                // budget. The request's own deadline runs throughout.
                const start = platform_time.monotonicNs();
                if (controls.trace_query_id) |id| std.log.info("antfly_stall_dense query={d} group={d} phase=cold_wait_begin blocker={d} reason={s} at_ns={d}", .{ id, group_id, waiter.group, @errorName(reason), start });
                defer if (controls.trace_query_id) |id| std.log.info("antfly_stall_dense query={d} group={d} phase=cold_wait_end blocker={d} at_ns={d}", .{ id, group_id, waiter.group, platform_time.monotonicNs() });
                try waitForColdOpen(&waiter, controls);
                deadline_ns +|= platform_time.monotonicNs() -| start;
            } else {
                const poll_start = if (controls.trace_query_id != null) platform_time.monotonicNs() else 0;
                try wait_io.sleep(std.Io.Duration.fromMilliseconds(1), .awake);
                if (controls.trace_query_id != null) polled_ns += platform_time.monotonicNs() -| poll_start;
            }
            try controls.check();
            return self.acquireDescriptorOnce(group_id, table_name, path, descriptor, if (exclusive) .exclusive else .shared, residency, retry_controls) catch |err| switch (err) {
                error.StorageKernelOwnerStaleDescriptor => return err,
                error.StorageKernelOwnerTransitionRequired, error.StorageKernelOwnerRegistryContended, error.StorageKernelColdSlotBusy => {
                    reason = err;
                    try controls.check();
                    if (platform_time.monotonicNs() >= deadline_ns) return error.StorageBusy;
                    continue;
                },
                else => return err,
            };
        }
    }

    fn clearExclusivePending(
        self: *ProvisionedKernelOwnerSource,
        group_id: u64,
        table_name: []const u8,
    ) void {
        lock(&self.mutex.state);
        defer self.mutex.unlock();
        for (self.entries.items) |entry| {
            if (entry.group_id != group_id or !std.mem.eql(u8, entry.table_name, table_name)) continue;
            if (!entry.exclusive_active) entry.exclusive_pending = false;
        }
    }

    fn tryReserveEntryLeaseLocked(entry: *Entry, admission: LeaseAdmission) bool {
        const exclusive = admission != .shared;
        if (entry.exclusive_active or (admission != .exclusive and entry.exclusive_pending)) return false;
        if (exclusive and entry.active_users != 0) {
            if (admission == .exclusive) entry.exclusive_pending = true;
            return false;
        }
        entry.active_users += 1;
        if (exclusive) {
            entry.exclusive_pending = false;
            entry.repair_configuration = null;
            entry.exclusive_active = true;
        }
        return true;
    }

    fn exactApplyDescriptor(entry: *const Entry, descriptor: descriptor_contract.Descriptor) bool {
        return descriptorMatches(entry, descriptor, false);
    }

    fn descriptorMatches(entry: *const Entry, descriptor: descriptor_contract.Descriptor, inherit_admitted_restore: bool) bool {
        const restore_matches = restoreBindingMatches(entry.restore, descriptor.restore, inherit_admitted_restore);
        return entry.generation == descriptor.lsm_root_generation and
            entry.identity.eql(descriptor.identity) and
            restore_matches and
            std.mem.eql(u8, entry.schema_json, descriptor.schema_json) and
            std.mem.eql(u8, entry.indexes_json, descriptor.indexes_json) and
            std.mem.eql(u8, entry.restore_bootstrap_json, descriptor.restore_bootstrap_json) and
            std.mem.eql(u8, entry.initial_child_bootstrap_json, descriptor.initial_child_bootstrap_json) and
            descriptor_contract.initialRangesEqual(entry.initial_range, descriptor.initial_range) and
            entry.restore_cancel_recovery == descriptor.restore_cancel_recovery and
            entry.restore_ha_replay == descriptor.restore_ha_replay and
            std.meta.eql(entry.table_storage, descriptor.table_storage);
    }

    fn restoreBindingMatches(
        admitted: ?@import("../storage/restore_identity.zig").Identity,
        expected: ?@import("../storage/restore_identity.zig").Identity,
        allow_inherited_binding: bool,
    ) bool {
        if (expected) |identity| return if (admitted) |actual| actual.eql(identity) else false;
        return allow_inherited_binding or admitted == null;
    }

    /// An apply callback is invoked under the data-Raft mutex. It can only
    /// borrow an already-open exact owner; all cold opens, stale retirement,
    /// and recovery-worker joins belong to the independent control executor.
    fn acquireApplyOnly(
        self: *ProvisionedKernelOwnerSource,
        group_id: u64,
        table_name: []const u8,
        descriptor: descriptor_contract.Descriptor,
    ) !Lease {
        return self.acquireApplyOnlyWithCatalog(group_id, table_name, descriptor, false, null);
    }

    fn acquireApplyOnlyWithCatalog(
        self: *ProvisionedKernelOwnerSource,
        group_id: u64,
        table_name: []const u8,
        raw_descriptor: descriptor_contract.Descriptor,
        needs_index_catalog: bool,
        entry: ?db_types.OrderedApplyReceipt,
    ) !Lease {
        var physical = self.physical_catalogs.lookup(group_id, raw_descriptor.indexes_json) catch null;
        defer if (physical) |*projection| projection.deinit();

        if (!self.mutex.tryLock()) return error.RaftApplyWriterUnavailable;
        if (!self.canAcquireApplyLocked(group_id, table_name)) {
            self.mutex.unlock();
            return error.RaftApplyWriterUnavailable;
        }
        var claimed_open: ?*ApplyOpen = null;
        defer if (claimed_open) |reclaimed| reclaimed.deinit(self.alloc);
        const key: ApplyOpenKey = .{ .group_id = group_id, .table_name = table_name };
        var request = self.findApplyOpenLocked(key, entry);
        if (self.takeApplyProjectionFailureLocked(request)) |failed| {
            claimed_open = failed;
            self.mutex.unlock();
            return failed.projection_failure.?;
        }
        if (self.tryAcquireWarmApplyLocked(group_id, table_name, raw_descriptor, if (physical) |cut| cut.bytes else null, needs_index_catalog)) |lease| {
            claimed_open = self.claimApplyOpenLocked(lease.entry, request);
            self.mutex.unlock();
            return lease;
        }
        const may_queue = self.canQueueApplyOpenLocked(key);
        self.mutex.unlock();
        if (!may_queue) return error.RaftApplyWriterUnavailable;
        // A committed descriptor may carry large schema and index JSON. Clone
        // it outside the owner registry mutex, then recheck the exact binding
        // before enqueueing; another control worker may have opened it meanwhile.
        const pending = ApplyOpen.init(self.alloc, self.replica_root_dir, group_id, table_name, raw_descriptor) catch
            return error.RaftApplyWriterUnavailable;
        // Prepare graph namespaces on the control executor before deriving
        // document field edges or applying graph mutations. Historical opens
        // keep newer schemas and sibling indexes intact.
        pending.entry = entry;
        pending.prepare_graph_indexes = needs_index_catalog;
        var pending_owned = true;
        defer if (pending_owned) pending.deinit(self.alloc);
        // Refresh outside the registry lock; the owner pin covers a cache
        // replacement between this lookup and the admission recheck.
        if (physical == null)
            physical = self.physical_catalogs.lookup(group_id, raw_descriptor.indexes_json) catch null;
        if (!self.mutex.tryLock()) return error.RaftApplyWriterUnavailable;
        defer self.mutex.unlock();
        if (!self.canAcquireApplyLocked(group_id, table_name)) return error.RaftApplyWriterUnavailable;
        request = self.findApplyOpenLocked(key, entry);
        if (self.takeApplyProjectionFailureLocked(request)) |failed| {
            claimed_open = failed;
            return failed.projection_failure.?;
        }
        if (self.tryAcquireWarmApplyLocked(group_id, table_name, raw_descriptor, if (physical) |cut| cut.bytes else null, needs_index_catalog)) |lease| {
            claimed_open = self.claimApplyOpenLocked(lease.entry, request);
            return lease;
        }
        if (!self.canQueueApplyOpenLocked(key)) return error.RaftApplyWriterUnavailable;
        self.apply_control_requests.putAssumeCapacityNoClobber(pending.key(), pending);
        self.apply_control_pending.appendAssumeCapacity(pending);
        pending_owned = false;
        self.apply_control_wake.set(self.apply_control_io.?);
        return error.RaftApplyWriterUnavailable;
    }

    fn canAcquireApplyLocked(self: *ProvisionedKernelOwnerSource, group_id: u64, table_name: []const u8) bool {
        return !self.quiescing and !self.apply_control_stopping and
            !self.publicationPendingLocked(group_id, table_name);
    }

    fn canQueueApplyOpenLocked(self: *ProvisionedKernelOwnerSource, key: ApplyOpenKey) bool {
        return self.apply_control_io != null and
            self.apply_control_requests.count() < apply_control_max_pending and
            !self.apply_control_requests.contains(key);
    }

    fn forgetApplyOpenLocked(self: *ProvisionedKernelOwnerSource, request: *ApplyOpen) void {
        // A claimed active request can finish after its successor is queued.
        if (self.apply_control_requests.get(request.key()) == request)
            _ = self.apply_control_requests.remove(request.key());
    }

    fn findApplyOpenLocked(self: *ProvisionedKernelOwnerSource, key: ApplyOpenKey, entry: ?db_types.OrderedApplyReceipt) ?*ApplyOpen {
        const receipt = entry orelse return null;
        const request = self.apply_control_requests.get(key) orelse return null;
        const queued = request.entry orelse return null;
        return if (queued.term == receipt.term and queued.index == receipt.index) request else null;
    }

    fn takeApplyProjectionFailureLocked(self: *ProvisionedKernelOwnerSource, matching: ?*ApplyOpen) ?*ApplyOpen {
        const request = matching orelse return null;
        if (request.projection_failure == null) return null;
        _ = self.apply_control_requests.remove(request.key());
        return request;
    }

    fn claimApplyOpenLocked(self: *ProvisionedKernelOwnerSource, owner: *Entry, matching: ?*ApplyOpen) ?*ApplyOpen {
        const request = matching orelse return null;
        _ = self.apply_control_requests.remove(request.key());
        request.claimed = true;
        if (owner.apply_handoff_until_ns.load(.acquire) == 0)
            owner.apply_handoff_until_ns.store(platform_time.monotonicNs() +| apply_handoff_timeout_ns, .release);
        if (self.apply_control_active == request) return null;
        for (self.apply_control_pending.items, 0..) |pending, index| {
            if (pending == request) return self.apply_control_pending.orderedRemove(index);
        }
        unreachable;
    }

    const apply_handoff_timeout_ns = 5 * std.time.ns_per_s;

    fn tryAcquireWarmApplyLocked(
        self: *ProvisionedKernelOwnerSource,
        group_id: u64,
        table_name: []const u8,
        raw_descriptor: descriptor_contract.Descriptor,
        projected: ?[]const u8,
        needs_index_catalog: bool,
    ) ?Lease {
        for (self.entries.items) |entry| {
            if (entry.group_id != group_id or !std.mem.eql(u8, entry.table_name, table_name)) continue;
            if (needs_index_catalog and !entry.graph_replay_indexes_prepared) continue;
            if (entry.retired or entry.closing) continue;
            var descriptor = raw_descriptor;
            descriptor.indexes_json = projected orelse blk: {
                const pinned = entry.apply_projection orelse continue;
                if (!pinned.matchesRaw(raw_descriptor.indexes_json)) continue;
                break :blk pinned.bytes;
            };
            if (exactApplyDescriptor(entry, descriptor) and
                tryReserveEntryLeaseLocked(entry, .shared))
            {
                entry.resident = true;
                entry.transient_retirement_pending = false;
                _ = self.owner_cache_hits.fetchAdd(1, .monotonic);
                return .{ .source = self, .entry = entry, .apply_only = true };
            }
        }
        return null;
    }

    fn acquireDescriptorOnce(
        self: *ProvisionedKernelOwnerSource,
        group_id: u64,
        table_name: []const u8,
        path: []const u8,
        raw_descriptor: descriptor_contract.Descriptor,
        admission: LeaseAdmission,
        residency: Residency,
        controls: ReadControls,
    ) !Lease {
        var physical = self.physical_catalogs.acquire(self.alloc, group_id, raw_descriptor.indexes_json) catch |err|
            return if (err == error.CatalogProjectionBusy) error.StorageKernelOwnerTransitionRequired else err;
        defer physical.deinit();
        return self.acquireProjectedDescriptorOnce(group_id, table_name, path, raw_descriptor, &physical, admission, residency, controls);
    }

    fn applyHandoffProtectedLocked(self: *const ProvisionedKernelOwnerSource, entry: *const Entry, controls: ReadControls) bool {
        if (controls.historical_raft_apply or self.apply_control_stopping) return false;
        const handoff_until = entry.apply_handoff_until_ns.load(.acquire);
        return handoff_until != 0 and platform_time.monotonicNs() < handoff_until;
    }

    fn coldSlotBusyLocked(self: *ProvisionedKernelOwnerSource, controls: ReadControls, blocking_group: u64) error{StorageKernelColdSlotBusy} {
        // Register before this recovery can publish and release its slot. A
        // later open on another group has no bearing on this admission check.
        if (controls.cold_recheck) |waiter| {
            const joined = self.cold_open.subscribe(waiter, blocking_group);
            std.debug.assert(joined);
        }
        return error.StorageKernelColdSlotBusy;
    }

    fn acquireProjectedDescriptorOnce(
        self: *ProvisionedKernelOwnerSource,
        group_id: u64,
        table_name: []const u8,
        path: []const u8,
        raw_descriptor: descriptor_contract.Descriptor,
        physical: *const @import("owner_catalog_projection.zig").Cache.Lease,
        admission: LeaseAdmission,
        residency: Residency,
        controls: ReadControls,
    ) !Lease {
        var descriptor = raw_descriptor;
        descriptor.indexes_json = physical.bytes;

        const exclusive = admission != .shared;
        const shared_query = controls.recovery != .serialize and admission == .shared;
        if (shared_query) {
            if (!self.mutex.state.tryLock()) return error.StorageKernelOwnerRegistryContended;
        } else if (!self.mutex.tryLock()) return error.StorageKernelOwnerTransitionRequired;
        defer self.mutex.unlock();
        // Holding the registry guarantees this attempt can inspect admission
        // before a background cold open starts, including on a failed fence.
        if (controls.cold_recheck) |waiter| self.cold_open.unsubscribe(waiter);
        if (self.quiescing) return error.Canceled;
        if (self.mutex.reservations.forGroup(group_id)) |slot| {
            if (controls.primaryRequest()) |point| if (slot.lookup) |opening| {
                const current = self.catalog_observations.get(group_id);
                if (current != null and opening.observation.eql(current.?) and
                    !self.publicationPendingLocked(group_id, table_name) and
                    opening.matches(group_id, table_name, raw_descriptor, controls.catalog_observation))
                {
                    // Borrowers release their slots independently of dense open.
                    if (opening.users.load(.acquire) >= OpeningLookup.max_borrowers) {
                        point.saturated +|= 1;
                        if (@import("builtin").is_test) if (self.test_apply_control_hooks) |hooks| {
                            if (hooks.primary_saturated) |notify| notify(hooks.ptr);
                        };
                        return error.StorageKernelOwnerTransitionRequired;
                    }
                    _ = opening.users.fetchAdd(1, .monotonic);
                    self.mutex.unlock();
                    const status = opening.read.?(opening.ctx, &.{ .table_name = .fromSlice(table_name), .request_json = .fromSlice(point.json) }, &point.response.response);
                    lock(&self.mutex.state);
                    // Withdrawal may destroy its stack immediately after the
                    // last decrement. Complete the wake under registry state.
                    if (residency == .resident and (status == .ok or status == .not_found))
                        opening.resident_requested = true;
                    _ = opening.users.fetchSub(1, .release);
                    std.Io.Threaded.global_single_threaded.io().futexWake(u32, &opening.users.raw, std.math.maxInt(u32));
                    if (status == .ok or status == .not_found) {
                        point.found = status == .ok;
                        return error.OpeningPointReadCompleted;
                    }
                    kernel_error_identity.statusToError(status) catch |err| switch (err) {
                        // The primary is already published. A transient read
                        // failure needs another admission attempt, just like a
                        // saturated borrower pool. No second readiness wake
                        // will arrive while the dense open still owns the slot.
                        error.StorageReadTemporarilyUnavailable => {
                            point.transient_reads +|= 1;
                            return error.StorageKernelOwnerTransitionRequired;
                        },
                        else => {
                            return tracePointError(group_id, point.consistency, "opening_kernel_lookup", err);
                        },
                    };
                }
            };
            return self.coldSlotBusyLocked(controls, group_id);
        }
        if (controls.apply_open) |request| {
            if (request.claimed or self.apply_control_stopping) return error.Canceled;
        }
        if (!controls.historical_raft_apply) if (controls.catalog_observation) |incoming| {
            if (!try self.observeCatalogLocked(group_id, incoming)) {
                // Unrelated catalog changes need not invalidate a warm read.
                // Only reuse an exact live contract; a missing/changed owner
                // would let the delayed capture mutate durable definitions.
                const unchanged = for (self.entries.items) |entry| {
                    if (entry.group_id == group_id and std.mem.eql(u8, entry.table_name, table_name) and
                        !entry.retired and !entry.closing and !entry.opened_for_historical_apply and
                        (!controls.prepare_graph_indexes or entry.graph_replay_indexes_prepared) and
                        descriptorMatches(entry, descriptor, true)) break true;
                } else false;
                if (!unchanged) return error.StorageKernelOwnerStaleDescriptor;
            }
        };
        // Return to the caller rather than waiting with a descriptor captured
        // before publication; a retry must acquire the new catalog descriptor.
        if (self.publicationPendingLocked(group_id, table_name)) return error.StorageReadTemporarilyUnavailable;
        var stale_index: ?usize = null;
        for (self.entries.items, 0..) |entry, index| {
            if (entry.group_id != group_id) continue;
            if (controls.startup_shared_open and (!std.mem.eql(u8, entry.table_name, table_name) or entry.retired or entry.closing or
                entry.opened_for_historical_apply or !exactApplyDescriptor(entry, descriptor))) return error.StartupOwnerNeedsExclusiveReconcile;
            if (entry.closing) {
                if (controls.point_request) |point| point.closing +|= 1;
            }
            const peer = try self.mutex.reservations.peerForExistingOwner(entry.closing);
            if (!std.mem.eql(u8, entry.table_name, table_name)) continue;
            // During another group's recovery, only an exact warm lease may
            // bypass lifecycle serialization. Never initiate retirement or
            // reconfiguration through this path. All normal fences below apply.
            if (peer != null and (entry.retired or
                controls.historical_raft_apply or
                entry.opened_for_historical_apply or (controls.prepare_graph_indexes and !entry.graph_replay_indexes_prepared) or
                !descriptorMatches(entry, descriptor, true))) return self.coldSlotBusyLocked(controls, peer.?.group);
            // A cached owner opened before restore intent must drain as well.
            // Compare the admitted binding in memory; warm hits need no marker I/O.
            // Ordinary descriptor acquisition may inherit an admitted restore
            // binding. Historical committed apply must open the exact binding
            // or apply-only retry can never borrow what the worker marked ready.
            const restore_matches = restoreBindingMatches(entry.restore, descriptor.restore, !controls.historical_raft_apply);
            // Ordinary callers must refresh an older descriptor before they
            // can disturb the current owner, even when that owner is idle.
            // Committed Raft entries are different: historical apply opens
            // the entry's schema without downgrading the durable catalog.
            if (!controls.historical_raft_apply and entry.identity.eql(descriptor.identity) and restore_matches and
                !std.mem.eql(u8, entry.schema_json, descriptor.schema_json) and
                schemaVersionRegresses(entry.schema_json, descriptor.schema_json))
            {
                return error.StorageKernelOwnerStaleDescriptor;
            }
            if (entry.retired or entry.generation != descriptor.lsm_root_generation or !entry.identity.eql(descriptor.identity) or !restore_matches) {
                if (!entry.retired and self.applyHandoffProtectedLocked(entry, controls))
                    return error.StorageReadTemporarilyUnavailable;
                entry.retired = true;
                if (entry.active_users == 0) {
                    stale_index = index;
                    break;
                }
                return error.StorageKernelOwnerTransitionRequired;
            }
            if (entry.catalog_deferred and !controls.allow_deferred_catalog and !controls.historical_raft_apply)
                return error.StorageReadTemporarilyUnavailable;
            if ((controls.prepare_graph_indexes and !entry.graph_replay_indexes_prepared) or
                (!controls.historical_raft_apply and entry.opened_for_historical_apply) or
                !std.mem.eql(u8, entry.schema_json, descriptor.schema_json) or
                !std.mem.eql(u8, entry.indexes_json, descriptor.indexes_json) or
                !std.mem.eql(u8, entry.restore_bootstrap_json, descriptor.restore_bootstrap_json) or
                !std.mem.eql(u8, entry.initial_child_bootstrap_json, descriptor.initial_child_bootstrap_json) or
                !descriptor_contract.initialRangesEqual(entry.initial_range, descriptor.initial_range) or
                entry.restore_cancel_recovery != descriptor.restore_cancel_recovery or
                entry.restore_ha_replay != descriptor.restore_ha_replay or
                !std.meta.eql(entry.table_storage, descriptor.table_storage))
            {
                // Compatible acquisitions take the shared path below.
                // Protect only the replacement of the prepared owner.
                if (self.applyHandoffProtectedLocked(entry, controls))
                    return error.StorageReadTemporarilyUnavailable;
                // Catalog definition changes do not necessarily publish a new
                // physical root generation. An API lease is not the only DB
                // activity: index reconciliation may have handed durable work
                // to the owner's background runtime before releasing its
                // lease. Retire the idle owner so close drains that work, then
                // reopen with the new exact descriptor. Live configure here
                // would race the old descriptor's DB-owned maintenance.
                if (entry.active_users != 0) {
                    // An admitted descriptor change must close admission before
                    // waiting, or overlapping readers can starve its drain.
                    // Periodic inspection yields without retiring readers.
                    // Historical Raft apply may need the old schema after the
                    // current owner's leases drain.
                    if (admission != .exclusive_if_idle and
                        (controls.historical_raft_apply or !schemaVersionRegresses(entry.schema_json, descriptor.schema_json))) entry.retired = true;
                    return error.StorageKernelOwnerTransitionRequired;
                }
                entry.retired = true;
                stale_index = index;
                break;
            }
            if (!tryReserveEntryLeaseLocked(entry, admission)) return error.StorageKernelOwnerTransitionRequired;
            entry.observeInstalledCatalog(controls);
            if (residency == .resident) {
                entry.resident = true;
                entry.transient_retirement_pending = false;
            }
            if (controls.apply_open != null)
                entry.apply_handoff_until_ns.store(platform_time.monotonicNs() +| apply_handoff_timeout_ns, .release);
            if (controls.historical_raft_apply) {
                const pin = physical.pin();
                if (entry.apply_projection) |*previous| previous.deinit();
                entry.apply_projection = pin;
            }
            self.physical_catalogs.retainAdmitted(self.alloc, physical);
            _ = self.owner_cache_hits.fetchAdd(1, .monotonic);
            return .{ .source = self, .entry = entry, .exclusive = exclusive };
        }
        if (stale_index) |index| {
            // This attempt returns after removing its tombstone. Unrelated
            // reservations may remain active while registry state is updated.
            self.closeEntryAtIndexLocked(index, .state);
            // Closing releases the registry mutex. Recheck the descriptor on
            // retry in case another caller installed its replacement.
            return error.StorageKernelOwnerTransitionRequired;
        }

        // A queued query gets one admission attempt before background work
        // takes the registry for another cold open. Warm leases and fences
        // above remain available to every caller during the handoff.
        const ordinary_reader = shared_query and controls.joinsRecovery() and OpeningLookup.ordinary(raw_descriptor);
        if (self.mutex.reservations.blocker(group_id, path, ordinary_reader)) |peer| return self.coldSlotBusyLocked(controls, peer);
        if (!controls.joinsRecovery() and self.cold_open.hasPendingRechecks())
            return error.StorageKernelOwnerTransitionRequired;
        if (controls.point_request != null and self.apply_control_stopping) return error.Canceled;
        // At most one task per group, bounded by the two cold-open slots.
        // A foreground lookup can borrow either primary during dense recovery.
        if (controls.point_request) |point| if ((self.standalone_point_io != null or self.apply_control_started.load(.acquire)) and
            controls.catalog_observation != null and OpeningLookup.ordinary(raw_descriptor))
        {
            const io = self.standalone_point_io orelse self.apply_control_io.?;
            var free: ?*PointOpen = null;
            for (&self.point_opens) |*task| {
                if (task.finished.load(.acquire)) task.join(io);
                if (task.future == null) {
                    free = task;
                } else if (task.group == group_id) return error.StorageKernelOwnerTransitionRequired;
            }
            if (!point.scheduled_open) {
                const task = free orelse return error.StorageKernelOwnerTransitionRequired;
                const owned_table = try self.alloc.dupe(u8, table_name);
                task.group = group_id;
                if (io.concurrent(openForPointRead, .{ self, task, owned_table })) |future| {
                    task.future = future;
                    point.scheduled_open = true;
                    return error.StorageKernelOwnerTransitionRequired;
                } else |_| {
                    // A bounded executor may have only its apply worker.
                    self.alloc.free(owned_table);
                }
            }
        };
        try self.entries.ensureUnusedCapacity(self.alloc, if (self.mutex.reservations.first() != null) 2 else 1);
        const owned_table_name = try self.alloc.dupe(u8, table_name);
        errdefer self.alloc.free(owned_table_name);
        const owned_schema_json = try self.alloc.dupe(u8, descriptor.schema_json);
        errdefer self.alloc.free(owned_schema_json);
        const owned_indexes_json = try self.alloc.dupe(u8, descriptor.indexes_json);
        errdefer self.alloc.free(owned_indexes_json);
        const owned_restore_bootstrap_json = try self.alloc.dupe(u8, descriptor.restore_bootstrap_json);
        errdefer self.alloc.free(owned_restore_bootstrap_json);
        const owned_initial_child_bootstrap_json = try self.alloc.dupe(u8, descriptor.initial_child_bootstrap_json);
        errdefer self.alloc.free(owned_initial_child_bootstrap_json);
        const owned_initial_range = try descriptor_contract.cloneInitialRange(self.alloc, descriptor.initial_range);
        errdefer descriptor_contract.freeInitialRange(self.alloc, owned_initial_range);
        var owned_restore = if (descriptor.restore) |identity| try identity.clone(self.alloc) else null;
        errdefer if (owned_restore) |*identity| identity.deinit(self.alloc);
        const entry = try self.alloc.create(Entry);
        errdefer self.alloc.destroy(entry);
        try self.ensureContextConfigured();
        var cancellation = controls.cancellation orelse db_types.CancellationToken.none;
        const native_context = try platformDeadlineContext(.{
            .deadline_ns = controls.execution_deadline_ns,
            .deadline_io = controls.execution_io,
            .cancellation = cancellation,
        });
        var catalog_deferred: u8 = 0;
        var opening: OpeningLookup = undefined;
        const expose_primary = !controls.historical_raft_apply and controls.apply_open == null and controls.catalog_observation != null and OpeningLookup.ordinary(raw_descriptor);
        if (expose_primary) opening = .{ .source = self, .group = group_id, .table = table_name, .descriptor = raw_descriptor, .observation = controls.catalog_observation.? };
        entry.* = .{
            .group_id = group_id,
            .table_name = owned_table_name,
            .generation = descriptor.lsm_root_generation,
            .identity = descriptor.identity,
            .schema_json = owned_schema_json,
            .indexes_json = owned_indexes_json,

            .restore_bootstrap_json = owned_restore_bootstrap_json,
            .initial_child_bootstrap_json = owned_initial_child_bootstrap_json,
            .initial_range = owned_initial_range,
            .restore_cancel_recovery = descriptor.restore_cancel_recovery,
            .restore_ha_replay = descriptor.restore_ha_replay,
            .table_storage = descriptor.table_storage,
            .restore = owned_restore,
            .owner = undefined,
            .opened_for_historical_apply = controls.historical_raft_apply,
            .graph_replay_indexes_prepared = controls.prepare_graph_indexes or !controls.historical_raft_apply,

            .active_users = 1,
            .resident = residency == .resident,
            .exclusive_pending = false,
            .exclusive_active = exclusive,
        };
        const open_request: abi.OpenRequest = .{
            .opening_lookup = if (expose_primary) .{ .ctx = &opening, .change = OpeningLookup.change } else .{},
            .context = self.context.handle,
            .path = abi.BorrowedBytes.fromSlice(path),
            .table_name = abi.BorrowedBytes.fromSlice(table_name),
            .group_id = group_id,
            .lsm_root_generation = descriptor.lsm_root_generation,
            .has_identity_namespace = 1,
            .identity_table_id = descriptor.identity.table_id,
            .identity_shard_id = descriptor.identity.shard_id,
            .identity_range_id = descriptor.identity.range_id,
            .schema_json = .fromSlice(descriptor.schema_json),
            .indexes_json = .fromSlice(descriptor.indexes_json),
            .restore_bootstrap_json = .fromSlice(descriptor.restore_bootstrap_json),
            .initial_child_bootstrap_json = .fromSlice(descriptor.initial_child_bootstrap_json),
            .restore_cancel_recovery = @intFromBool(descriptor.restore_cancel_recovery),
            .restore_ha_replay = @intFromBool(descriptor.restore_ha_replay),
            .online_source_authority = @backingInt(self.online_source_authority),
            .row_policy_authority_secret = .fromSlice(self.row_policy_authority_secret orelse ""),
            .row_policy_authority_issuer = .fromSlice(self.row_policy_authority_issuer orelse ""),
            .historical_raft_apply = if (controls.prepare_graph_indexes) 2 else @intFromBool(controls.historical_raft_apply),
            .owner_catalog_deferred_out = &catalog_deferred,
            .dense_embedding_storage = if (descriptor.table_storage) |settings| switch (settings.dense_embeddings) {
                .primary_lsm => .primary_lsm,
                .vector_store => .vector_store,
            } else .persisted,
            .target_observer = .{
                .ctx = if (self.runtime_status_cache != null or self.runtime_status_change_hook != null) self else null,
                .notify = if (self.runtime_status_cache != null or self.runtime_status_change_hook != null) targetAdvanced else null,
                .status_changed = if (self.runtime_status_change_hook != null) statusChanged else null,
            },
            .transaction_recovery = self.transactionRecoveryConfig(),
            .runtime_hooks = blk: {
                var hooks = self.runtimeHooksConfig();
                hooks.artifact_catalog_revision = &entry.artifact_catalog_revision;
                break :blk hooks;
            },
            .has_initial_range = @intFromBool(descriptor.initial_range != null),
            .initial_range_start = .fromSlice(if (descriptor.initial_range) |range| range.start else ""),
            .initial_range_end = .fromSlice(if (descriptor.initial_range) |range| range.end else ""),
            .initial_range_control = .{
                .execution_deadline_ns = native_context.deadline_ns orelse 0,
                .has_execution_deadline = @intFromBool(native_context.deadline_ns != null),
                .cancellation_ctx = &cancellation,
                .cancellation_fn = cancellationTokenRequested,
            },
            .restore = if (descriptor.restore) |identity| .{
                .required = 1,
                .backup_id = .fromSlice(identity.backup_id),
                .location = .fromSlice(identity.location),
                .snapshot_path = .fromSlice(identity.snapshot_path),
                .artifact_sha256 = .fromSlice(identity.artifact_sha256),
                .native_manifest_size_bytes = identity.native_manifest_size_bytes,
                .native_manifest_sha256 = .fromSlice(identity.native_manifest_sha256),
            } else .{},
        };
        self.cold_open.begin(group_id);
        defer self.cold_open.finish(group_id);
        const reservation = self.mutex.reservations.freeSlot();
        reservation.* = .{
            .table_id = descriptor.identity.table_id,
            .group = group_id,
            .path = path,
            .background_inspection = !shared_query and controls.startup_shared_open and OpeningLookup.ordinary(raw_descriptor),
        };
        self.mutex.unlock();
        var owner = opened: {
            // Reacquire on success and error before releasing the reserved
            // insertion slot or unwinding any registry-owned state.
            defer {
                lock(&self.mutex.state);
                std.debug.assert(reservation.*.?.group == group_id);
                reservation.* = null;
            }
            if (@import("builtin").is_test) if (self.test_apply_control_hooks) |hooks| {
                if (hooks.in_recovery) |pause| pause(hooks.ptr, group_id);
            };
            const trace_open = db_types.write_stall_trace.enabled();
            if (trace_open) std.log.info("antfly_stall_owner_open group={d} admission={s} recovery={s} residency={s} startup_shared={} historical_apply={} ordinary={} phase=begin at_ns={d}", .{
                group_id,                       @tagName(admission),                    @tagName(controls.recovery), @tagName(residency), controls.startup_shared_open,
                controls.historical_raft_apply, OpeningLookup.ordinary(raw_descriptor), platform_time.monotonicNs(),
            });
            defer if (trace_open) std.log.info("antfly_stall_owner_open group={d} phase=end at_ns={d}", .{ group_id, platform_time.monotonicNs() });
            break :opened try client.Owner.open(open_request);
        };
        errdefer owner.deinit();
        // Early point reads return without acquiring a normal resident lease.
        // Carry their demand across the first startup inspection so its release
        // cannot close a serving primary. This only affects residency. Subsequent
        // requests still validate their own descriptor, policy and read barrier.
        const foreground_handoff = controls.startup_shared_open and residency == .transient and
            expose_primary and opening.resident_requested and catalog_deferred == 0 and
            !self.publicationPendingLocked(group_id, table_name) and
            if (self.catalog_observations.get(group_id)) |current| opening.observation.eql(current) else false;
        if (foreground_handoff and db_types.write_stall_trace.enabled())
            std.log.info("antfly_stall_owner_open group={d} phase=foreground_handoff at_ns={d}", .{ group_id, platform_time.monotonicNs() });
        entry.owner = owner;
        if (controls.apply_open != null) entry.apply_handoff_until_ns.store(platform_time.monotonicNs() +| apply_handoff_timeout_ns, .release);
        if (controls.historical_raft_apply) entry.apply_projection = physical.pin();
        entry.catalog_deferred = catalog_deferred != 0;
        if (foreground_handoff) entry.resident = true;
        entry.observeInstalledCatalog(controls);
        self.entries.appendAssumeCapacity(entry);
        self.physical_catalogs.retainAdmitted(self.alloc, physical);
        _ = self.owner_cache_misses.fetchAdd(1, .monotonic);
        return .{ .source = self, .entry = entry, .exclusive = exclusive };
    }

    fn prepareQueryRead(
        self: *ProvisionedKernelOwnerSource,
        group_id: u64,
        req: db_types.SearchRequest,
        consistency: read_gate.ReadConsistency,
    ) !void {
        const reads = feature_reads.FeatureReads.init(self.read_safety_barrier);
        reads.prepareSearchWithConsistency(group_id, req, consistency) catch |err| switch (err) {
            error.NotLeader => if (consistency == .stale)
                return err
            else
                return try reads.prepareSearchWithConsistency(group_id, req, .stale),
            else => return err,
        };
    }

    fn prepareLookupRead(
        self: *ProvisionedKernelOwnerSource,
        group_id: u64,
        key: []const u8,
        opts: db_types.LookupOptions,
        consistency: read_gate.ReadConsistency,
    ) !void {
        const reads = feature_reads.FeatureReads.init(self.read_safety_barrier);
        reads.prepareLookupWithConsistency(group_id, key, opts, consistency) catch |err| switch (err) {
            // Read-index null is an authoritative absence proof. Never
            // manufacture one by downgrading a failed leader read to stale.
            error.NotLeader => if (consistency != .leader_lease)
                return err
            else
                return try reads.prepareLookupWithConsistency(group_id, key, opts, .stale),
            else => return err,
        };
    }

    fn prepareScanRead(
        self: *ProvisionedKernelOwnerSource,
        group_id: u64,
        from_key: []const u8,
        to_key: []const u8,
        opts: db_types.ScanOptions,
        consistency: read_gate.ReadConsistency,
    ) !void {
        const reads = feature_reads.FeatureReads.init(self.read_safety_barrier);
        reads.prepareScanWithConsistency(group_id, from_key, to_key, opts, consistency) catch |err| switch (err) {
            error.NotLeader => if (consistency == .stale)
                return err
            else
                return try reads.prepareScanWithConsistency(group_id, from_key, to_key, opts, .stale),
            else => return err,
        };
    }

    fn prepareGraphExpandRead(
        self: *ProvisionedKernelOwnerSource,
        alloc: std.mem.Allocator,
        group_id: u64,
        req: distributed_graph.GraphExpandRequest,
        consistency: read_gate.ReadConsistency,
    ) !void {
        for (req.frontier) |item| {
            const search_req = try distributed_graph.frontierItemToSearchRequest(alloc, req, item);
            defer distributed_graph.freeExpandSearchRequest(alloc, search_req);
            try self.prepareQueryRead(group_id, search_req, consistency);
        }
    }

    fn executeQuery(
        self: *ProvisionedKernelOwnerSource,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        req: db_types.SearchRequest,
        consistency: read_gate.ReadConsistency,
        raw_search_result: bool,
    ) !client.QueryResponse {
        const trace = db_types.write_stall_trace;
        const query_id = if ((req.dense != null or req.dense_queries.len > 0) and trace.enabled()) trace.nextId() else null;
        return self.executeQueryWithTrace(alloc, group_id, table_name, req, consistency, raw_search_result, query_id) catch |err| {
            if (query_id) |id| std.log.info("antfly_stall_dense query={d} group={d} phase=error at_ns={d} err={s}", .{ id, group_id, platform_time.monotonicNs(), @errorName(err) });
            return err;
        };
    }

    fn executeQueryWithTrace(
        self: *ProvisionedKernelOwnerSource,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        req: db_types.SearchRequest,
        consistency: read_gate.ReadConsistency,
        raw_search_result: bool,
        query_id: ?u64,
    ) !client.QueryResponse {
        if (query_id) |id| std.log.info("antfly_stall_dense query={d} group={d} phase=read_gate at_ns={d}", .{ id, group_id, platform_time.monotonicNs() });
        try table_reads.checkQueryDeadline(req);
        // Routed exact-ID hydration reaches this physical boundary before
        // encoding private document authority. A coordinator may leave the
        // owner unspecified, but an already scoped request cannot change it.
        const scoped = try table_reads.bindDocumentAuthorityToGroup(req, group_id);
        try self.prepareQueryRead(group_id, scoped, consistency);
        if (query_id) |id| std.log.info("antfly_stall_dense query={d} group={d} phase=encode at_ns={d}", .{ id, group_id, platform_time.monotonicNs() });
        const request_json = try @import("antfly_local_sources").api_local_query_contract.encodeStorageKernelQueryRequestForExecution(alloc, scoped, raw_search_result);
        defer alloc.free(request_json);
        if (query_id) |id| std.log.info("antfly_stall_dense query={d} group={d} phase=owner_admission at_ns={d}", .{ id, group_id, platform_time.monotonicNs() });
        var lease = try self.acquireWithQueryTrace(group_id, table_name, .forQuery(scoped), query_id);
        defer lease.deinit();
        try table_reads.checkQueryDeadline(req);
        var cancellation = req.cancellation;
        var execution = @import("antfly_local_sources").storage_local_query_controls.executionOptions(scoped);
        execution.raw_search_result = @intFromBool(raw_search_result);
        if (query_id) |id| std.log.info("antfly_stall_dense query={d} group={d} phase=kernel_query at_ns={d}", .{ id, group_id, platform_time.monotonicNs() });
        if (@import("builtin").is_test) if (self.test_apply_control_hooks) |hooks| {
            if (hooks.before_kernel_query) |pause| try pause(hooks.ptr);
        };
        var response = lease.owner().queryJsonWithOptions(table_name, request_json, .{
            .execution_deadline_ns = req.execution_deadline_ns,
            .cancellation_ctx = if (cancellation != null) @ptrCast(&cancellation.?) else null,
            .cancellation_fn = if (cancellation != null) cancellationTokenRequested else null,
            .execution = execution,
        }) catch |err| {
            if (query_id) |id| std.log.info("antfly_stall_dense query={d} group={d} phase=kernel_error at_ns={d} err={s}", .{ id, group_id, platform_time.monotonicNs(), @errorName(err) });
            return err;
        };
        errdefer response.deinit();
        try table_reads.checkQueryDeadline(req);
        if (query_id) |id| std.log.info("antfly_stall_dense query={d} group={d} phase=returned at_ns={d}", .{ id, group_id, platform_time.monotonicNs() });
        return response;
    }

    fn unsupportedTopLevelLookup(
        _: *anyopaque,
        _: std.mem.Allocator,
        _: []const u8,
        _: []const u8,
        _: db_types.LookupOptions,
        _: read_gate.ReadConsistency,
    ) !?table_read_source.LookupResponse {
        return error.UnsupportedStorageKernelTopLevelOperation;
    }

    fn unsupportedTopLevelScan(
        _: *anyopaque,
        _: std.mem.Allocator,
        _: []const u8,
        _: []const u8,
        _: []const u8,
        _: db_types.ScanOptions,
        _: read_gate.ReadConsistency,
    ) !?table_read_source.ScanResponse {
        return error.UnsupportedStorageKernelTopLevelOperation;
    }

    fn unsupportedTopLevelQuery(
        _: *anyopaque,
        _: std.mem.Allocator,
        _: []const u8,
        _: db_types.SearchRequest,
        _: read_gate.ReadConsistency,
    ) !?query_response.QueryResponse {
        return error.UnsupportedStorageKernelTopLevelOperation;
    }

    fn unsupportedTopLevelBatch(
        _: *anyopaque,
        _: std.mem.Allocator,
        _: []const u8,
        _: db_types.BatchRequest,
    ) !?void {
        return error.UnsupportedStorageKernelTopLevelOperation;
    }

    fn validateRoutedRead(
        self: *ProvisionedKernelOwnerSource,
        alloc: std.mem.Allocator,
        fence: metadata_api.CatalogRouteFence,
        group_id: u64,
        table_name: []const u8,
    ) !void {
        try fence.validate();
        if (fence.route.group_id != group_id) return error.TopologyChanged;
        try fence.admission_cancellation.check();
        try table_catalog.validateCatalogRouteFenceUntil(
            alloc,
            self.catalog,
            table_name,
            fence,
            self.catalog.routeFenceDeadline(fence),
        );
        try fence.admission_cancellation.check();
    }

    fn lookupGroupLocalRouted(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        fence: metadata_api.CatalogRouteFence,
        group_id: u64,
        table_name: []const u8,
        key: []const u8,
        opts: db_types.LookupOptions,
        consistency: read_gate.ReadConsistency,
    ) !?table_read_source.LookupResponse {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        if (std.mem.eql(u8, opts.relational_topology_json, "{\"mode\":\"generation_handoff_identity\"}") and consistency != .read_index) return error.RestoreStagingScopeChanged;
        if (opts.restore_staging_scope != null) return self.lookupRestoreStaging(alloc, group_id, table_name, key, opts, fence);
        if (std.mem.eql(u8, opts.relational_topology_json, "{\"mode\":\"generation_handoff_identity\"}")) return error.RestoreStagingScopeChanged;
        try self.validateRoutedRead(alloc, fence, group_id, table_name);
        if (std.mem.eql(u8, opts.relational_topology_json, "{\"mode\":\"generation_handoff_install\"}")) {
            if (!publishedHandoffReceiptReadCertified(key, opts, consistency))
                return error.RestoreStagingScopeChanged;
            // Publication retires the hidden staging descriptor. Reopen the
            // current public owner under its authenticated catalog fence. The
            // wrapper completed the strict read-index barrier before holding
            // read admission; repeating it here could deadlock with apply.
            const encoded = try table_reads.encodeStorageKernelLookupRequest(alloc, key, opts);
            defer alloc.free(encoded);
            var lease = try self.acquireWithControls(group_id, table_name, ReadControls.from(opts));
            defer lease.deinit();
            var response = lease.owner().lookupJson(table_name, encoded) catch |err| switch (err) {
                error.NotFound => return null,
                else => return err,
            };
            defer response.deinit();
            return .{ .json = try alloc.dupe(u8, response.bytes()), .version = response.version(), .expected_content_digest = response.expectedContentDigest() };
        }
        // The route was authenticated above. A missing descriptor during
        // owner admission is a topology/availability race, never a row miss.
        return lookupGroupLocal(ptr, alloc, group_id, table_name, key, opts, consistency) catch |err| switch (err) {
            error.TableNotFound => error.StorageReadTemporarilyUnavailable,
            else => err,
        };
    }

    fn publishedHandoffReceiptReadCertified(key: []const u8, opts: db_types.LookupOptions, consistency: read_gate.ReadConsistency) bool {
        return key.len == 0 and opts.restore_staging_scope == null and opts.restore_staging_plan_id == null and
            std.mem.eql(u8, opts.relational_topology_json, "{\"mode\":\"generation_handoff_install\"}") and
            opts.generation_handoff_install_read_index_certified and consistency == .stale;
    }

    const RetainedRelationalRead = struct {
        alloc: std.mem.Allocator,
        lease: Lease,
        view: table_read_source.RelationalReadView,

        fn countRows(ptr: *anyopaque) !?u64 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.view.countRows();
        }
        fn next(ptr: *anyopaque, alloc: std.mem.Allocator, limit: u32) !table_read_source.RelationalReadView.Page {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.view.next(alloc, limit);
        }
        fn normalize(ptr: *anyopaque, alloc: std.mem.Allocator, writes: []const db_types.BatchWrite) ![]db_types.BatchWrite {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.view.normalize(alloc, writes);
        }
        fn rangeProofs(ptr: *anyopaque, alloc: std.mem.Allocator) ![]@import("antfly_local_sources").storage_range_protection.Proof {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.view.rangeProofs(alloc);
        }
        fn close(ptr: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.view.deinit();
            self.lease.deinit();
            self.alloc.destroy(self);
        }
    };

    /// The short fence owns admission controls. Deferred snapshots retain this
    /// capsule, never a naked borrow of those controls after fence release.
    const GraphCaptureState = struct {
        alloc: std.mem.Allocator,
        references: std.atomic.Value(usize) = .init(1),
        mutex: std.atomic.Mutex = .unlocked,
        active: bool = true,
        deadline_ns: ?u64,
        fence: ?*RetainedStatementFence = null,
        cancellation: @import("antfly_cancellation").CancellationToken,
        fn retain(self: *@This()) void {
            _ = self.references.fetchAdd(1, .monotonic);
        }
        fn release(self: *@This()) void {
            if (self.references.fetchSub(1, .acq_rel) == 1) self.alloc.destroy(self);
        }
        fn retire(self: *@This()) void {
            lock(&self.mutex);
            self.active = false;
            self.mutex.unlock();
        }
    };

    const RetainedStatementFence = struct {
        alloc: std.mem.Allocator,
        source: *ProvisionedKernelOwnerSource,
        owner: Lease,
        native: table_read_source.StatementReadFence,
        route: metadata_api.CatalogRouteFence,
        group: u64,
        table: []const u8,

        frozen_proof: ?read_gate.ReadSafetyBarrier.FrozenProof = null,
        graph_capture: ?*GraphCaptureState = null,
        graph_capture_mutex: std.atomic.Mutex = .unlocked,

        fn retainGraphCapture(self: *@This()) !*GraphCaptureState {
            if (!self.graph_capture_mutex.tryLock()) return error.ReadUnavailable;
            defer self.graph_capture_mutex.unlock();
            if (self.graph_capture == null) {
                // A graph read may use a different allocator and outlive the
                // short fence's caller arena. The source outlives all reads.
                const a = self.source.alloc;
                const created = try a.create(GraphCaptureState);
                created.* = .{ .alloc = a, .deadline_ns = self.route.admission_deadline_ns, .fence = self, .cancellation = self.route.admission_cancellation };
                self.graph_capture = created;
            }
            const state = self.graph_capture.?;
            state.retain();
            return state;
        }

        pub fn validate(ptr: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try validateLocal(self);
            if (self.frozen_proof) |proof| {
                const barrier = self.source.read_safety_barrier;
                const validate_proof = barrier.vtable.validate_frozen orelse return error.SqlStatementSnapshotRequired;
                try validate_proof(barrier.ptr, self.group, proof, self.route.admission_deadline_ns, self.route.admission_cancellation);
            }
        }
        fn validateLocal(self: *@This()) !void {
            try self.native.validate();
            try self.source.validateRoutedRead(self.alloc, self.route, self.group, self.table);
        }
        fn release(ptr: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (self.graph_capture) |state| {
                state.retire();
                state.release();
            }
            self.native.deinit();
            self.owner.deinit();
            self.alloc.free(self.table);
            self.alloc.destroy(self);
        }
        fn open(ptr: *anyopaque, alloc: std.mem.Allocator, from: []const u8, to: []const u8, opts: db_types.ScanOptions) !table_read_source.RelationalReadView {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try validateLocal(self);
            var owner = self.owner.cloneRead();
            errdefer owner.deinit();
            const view = try self.native.open(alloc, from, to, opts);
            errdefer view.deinit();
            try validateLocal(self);
            const retained = try alloc.create(RetainedRelationalRead);
            retained.* = .{ .alloc = alloc, .lease = owner, .view = view };
            return .{ .ptr = retained, .vtable = &.{ .count_rows = RetainedRelationalRead.countRows, .next = RetainedRelationalRead.next, .close = RetainedRelationalRead.close, .normalize = RetainedRelationalRead.normalize, .range_proofs = RetainedRelationalRead.rangeProofs } };
        }

        fn captureGraph(ptr: *anyopaque, alloc: std.mem.Allocator, input: @import("antfly_local_sources").storage_statement_read_fence.GraphInput) !@import("antfly_local_sources").storage_statement_read_fence.GraphRead {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try validateLocal(self);
            // Standalone owners have no Raft proof provider. Their native
            // mutation/replay fence still pins the cut. Replicated owners
            // validate their frozen proof once at cohort finalization. Private
            // remote admission separately requires frozen-proof support.
            if (input.table_id != self.route.table_id or !std.mem.eql(u8, input.table, self.table)) return error.CatalogGenerationChanged;
            var state: ?*GraphCaptureState = null;
            if (input.defer_validation) state = try self.retainGraphCapture();
            errdefer if (state) |retained_state| retained_state.release();
            const native = try self.native.captureGraph(alloc, input);
            errdefer native.deinit();
            try validateLocal(self);
            var owner = self.owner.cloneRead();
            errdefer owner.deinit();
            const name = try alloc.dupe(u8, self.table);
            errdefer alloc.free(name);
            const retained = try alloc.create(RoutedGraphRead);
            errdefer alloc.destroy(retained);
            var route = self.route;
            route.admission_cancellation = .none;
            route.admission_deadline_ns = null;
            route.admission_deadline_io = null;
            retained.* = .{ .alloc = alloc, .source = self.source, .owner = owner, .native = native, .route = route, .group = self.group, .table = name, .pending_validation = .init(input.defer_validation), .frozen_proof = self.frozen_proof, .capture_state = state };
            if (!input.defer_validation) try validate(self);
            return .{ .ptr = retained, .vtable = &.{ .invoke = RoutedGraphRead.invoke, .invoke_typed = RoutedGraphRead.invokeTyped, .release = RoutedGraphRead.close, .open_sql = RoutedGraphRead.openSql } };
        }

        fn captureSnapshot(ptr: *anyopaque, alloc: std.mem.Allocator) !@import("antfly_local_sources").storage_statement_read_fence.Snapshot {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const frozen_proof = self.frozen_proof orelse return error.SqlStatementSnapshotRequired;
            try validate(self);
            const native = try self.native.captureSnapshot(alloc);
            errdefer native.deinit();
            try validate(self);
            var owner = self.owner.cloneRead();
            errdefer owner.deinit();
            const name = try alloc.dupe(u8, self.table);
            errdefer alloc.free(name);
            // The short capture's cancellation/deadline borrows die when the
            // mutation fence is released. The immutable snapshot retains only
            // owner identity; each delayed cursor brings its own controls.
            var retained_route = self.route;
            retained_route.admission_cancellation = .none;
            retained_route.admission_deadline_ns = null;
            retained_route.admission_deadline_io = null;
            const snapshot = try alloc.create(RoutedStatementSnapshot);
            snapshot.* = .{ .alloc = alloc, .source = self.source, .owner = owner, .native = native, .route = retained_route, .group = self.group, .table = name, .cancellation = null, .deadline_ns = null, .frozen_proof = frozen_proof };
            return .{ .ptr = snapshot, .vtable = &.{ .open = RoutedStatementSnapshot.openNative, .release = RoutedStatementSnapshot.close } };
        }
    };

    const RoutedGraphRead = struct {
        alloc: std.mem.Allocator,
        source: *ProvisionedKernelOwnerSource,
        owner: Lease,
        native: @import("antfly_local_sources").storage_statement_read_fence.GraphRead,
        route: metadata_api.CatalogRouteFence,
        group: u64,
        table: []u8,
        pending_validation: std.atomic.Value(bool) = .init(false),
        capture_state: ?*GraphCaptureState = null,
        frozen_proof: ?read_gate.ReadSafetyBarrier.FrozenProof = null,
        fn invoke(ptr: *anyopaque, alloc: std.mem.Allocator, body: []const u8) ![]u8 {
            return invokeChecked(false, ptr, alloc, alloc, body);
        }
        fn invokeTyped(ptr: *anyopaque, alloc: std.mem.Allocator, scratch: std.mem.Allocator, request: @import("cypher").rpc.Request) !@import("cypher").rpc.Reply {
            return invokeChecked(true, ptr, alloc, scratch, request);
        }
        /// Both transports share the cohort finalization and route checks.
        fn invokeChecked(comptime typed: bool, ptr: *anyopaque, alloc: std.mem.Allocator, scratch: std.mem.Allocator, input: if (typed) @import("cypher").rpc.Request else []const u8) anyerror!(if (typed) @import("cypher").rpc.Reply else []u8) {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const state = if (self.pending_validation.load(.acquire)) self.capture_state orelse return error.CypherSnapshotNotReady else null;
            if (state) |capture| {
                if (!capture.mutex.tryLock()) return error.ReadUnavailable;
            }
            defer if (state) |capture| capture.mutex.unlock();
            var finalizing = false;
            if (state) |capture| {
                if (self.pending_validation.load(.acquire)) {
                    if (!capture.active) return error.CypherSnapshotNotReady;
                    try capture.cancellation.check();
                    const operation = if (typed) input.operation else operation: {
                        var parsed = try std.json.parseFromSlice(@import("cypher").rpc.Request, alloc, input, .{});
                        defer parsed.deinit();
                        break :operation parsed.value.operation;
                    };
                    if (operation != .validate) return error.CypherSnapshotNotReady;
                    if (self.frozen_proof) |proof| {
                        const barrier = self.source.read_safety_barrier;
                        const validate_proof = barrier.vtable.validate_frozen orelse return error.SqlStatementSnapshotRequired;
                        // Never wait for a Raft apply blocked by our mutation fence.
                        try validate_proof(barrier.ptr, self.group, proof, capture.deadline_ns, capture.cancellation);
                    }
                    // The capsule keeps the original fence and its controls
                    // alive through both native checks, including schema and
                    // authority checks beyond the immutable graph view itself.
                    try RetainedStatementFence.validateLocal(capture.fence orelse return error.CypherSnapshotNotReady);
                    finalizing = true;
                }
            }
            if (!finalizing) try self.source.validateRoutedRead(alloc, self.route, self.group, self.table);
            const result = if (typed) try self.native.invokeTypedWithScratch(alloc, scratch, input) else try self.native.invoke(alloc, input);
            errdefer if (!typed) alloc.free(result);
            if (finalizing) {
                try RetainedStatementFence.validateLocal(state.?.fence.?);
                try state.?.cancellation.check();
            } else try self.source.validateRoutedRead(alloc, self.route, self.group, self.table);
            self.pending_validation.store(false, .release);
            return result;
        }
        fn openSql(ptr: *anyopaque, alloc: std.mem.Allocator, table: []const u8, from: []const u8, to: []const u8, opts: db_types.ScanOptions) !table_read_source.RelationalReadView {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (self.pending_validation.load(.acquire)) return error.CypherSnapshotNotReady;
            if (!std.mem.eql(u8, table, self.table)) return error.Forbidden;
            try self.source.validateRoutedRead(alloc, self.route, self.group, self.table);
            var owner = self.owner.cloneRead();
            errdefer owner.deinit();
            const view = try self.native.openSql(alloc, table, from, to, opts);
            errdefer view.deinit();
            try self.source.validateRoutedRead(alloc, self.route, self.group, self.table);
            const retained = try alloc.create(RetainedRelationalRead);
            retained.* = .{ .alloc = alloc, .lease = owner, .view = view };
            return .{ .ptr = retained, .vtable = &.{ .count_rows = RetainedRelationalRead.countRows, .next = RetainedRelationalRead.next, .close = RetainedRelationalRead.close, .range_proofs = RetainedRelationalRead.rangeProofs } };
        }
        fn close(ptr: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.native.deinit();
            if (self.capture_state) |state| state.release();
            self.owner.deinit();
            self.alloc.free(self.table);
            self.alloc.destroy(self);
        }
    };

    const RoutedStatementSnapshot = struct {
        alloc: std.mem.Allocator,
        source: *ProvisionedKernelOwnerSource,
        owner: Lease,
        native: @import("antfly_local_sources").storage_statement_read_fence.Snapshot,
        route: metadata_api.CatalogRouteFence,
        group: u64,
        table: []u8,
        cancellation: ?@import("antfly_cancellation").CancellationToken,
        deadline_ns: ?u64,
        frozen_proof: read_gate.ReadSafetyBarrier.FrozenProof,

        fn check(self: *@This()) !void {
            if (self.cancellation) |token| try token.check();
            if (self.deadline_ns) |deadline| if (@import("antfly_platform").time.monotonicNs() >= deadline) return error.DeadlineExceeded;
            try self.source.validateRoutedRead(self.alloc, self.route, self.group, self.table);
            const validate = self.source.read_safety_barrier.vtable.validate_frozen orelse return error.SqlStatementSnapshotRequired;
            try validate(self.source.read_safety_barrier.ptr, self.group, self.frozen_proof, self.deadline_ns, self.cancellation orelse .none);
        }
        fn open(ptr: *anyopaque, alloc: std.mem.Allocator, input: table_read_source.RelationalStatementScan) !table_read_source.RelationalReadView {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try self.check();
            if (!std.mem.eql(u8, input.table, self.table)) return error.SqlStatementSnapshotRequired;
            if (!input.opts.include_range_proofs) return error.SqlRangeTrackingRequired;
            var opts = input.opts;
            if (self.cancellation) |token| opts.cancellation = token;
            if (self.deadline_ns) |deadline| opts.execution_deadline_ns = if (opts.execution_deadline_ns) |prior| @min(prior, deadline) else deadline;
            var lease = self.owner.cloneRead();
            errdefer lease.deinit();
            const view = try self.native.open(alloc, input.from, input.to, opts);
            errdefer view.deinit();
            try self.check();
            const retained = try alloc.create(RetainedRelationalRead);
            retained.* = .{ .alloc = alloc, .lease = lease, .view = view };
            return .{ .ptr = retained, .vtable = &.{ .count_rows = RetainedRelationalRead.countRows, .next = RetainedRelationalRead.next, .close = RetainedRelationalRead.close, .normalize = RetainedRelationalRead.normalize, .range_proofs = RetainedRelationalRead.rangeProofs } };
        }
        fn openNative(ptr: *anyopaque, alloc: std.mem.Allocator, from: []const u8, to: []const u8, opts: db_types.ScanOptions) !table_read_source.RelationalReadView {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return open(ptr, alloc, .{ .table = self.table, .from = from, .to = to, .opts = opts });
        }
        fn openGuarded(ptr: *anyopaque, alloc: std.mem.Allocator, input: table_read_source.RelationalStatementScan) !table_read_source.RelationalStatementSnapshot.GuardedRead {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const view = try open(ptr, alloc, input);
            errdefer view.deinit();
            const proofs = try view.rangeProofs(alloc);
            errdefer alloc.free(proofs);
            if (proofs.len == 0) return error.SqlRangeTrackingRequired;
            const owners = try alloc.alloc(@import("antfly_local_sources").api_range_read_guards.OwnerRangeProof, 1);
            owners[0] = .{ .fence = self.route, .proofs = proofs };
            return .{ .view = view, .owner_proofs = owners };
        }
        fn close(ptr: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.native.deinit();
            self.owner.deinit();
            self.alloc.free(self.table);
            self.alloc.destroy(self);
        }
    };

    fn openStatementSnapshotRouted(ptr: *anyopaque, alloc: std.mem.Allocator, route: metadata_api.CatalogRouteFence, group: u64, table: []const u8, consistency: read_gate.ReadConsistency, cancellation: ?@import("antfly_cancellation").CancellationToken, deadline_ns: ?u64) !table_read_source.RelationalStatementSnapshot {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        var scoped = route;
        if (cancellation) |token| scoped.admission_cancellation = token;
        if (deadline_ns) |deadline| scoped.admission_deadline_ns = if (scoped.admission_deadline_ns) |prior| @min(prior, deadline) else deadline;
        const opts: db_types.ScanOptions = .{ .cancellation = cancellation, .execution_deadline_ns = scoped.admission_deadline_ns };
        const fence = (try tryStatementReadFenceRouted(ptr, alloc, scoped, group, table, opts, consistency)) orelse return error.Backpressured;
        defer fence.deinit();
        const held: *RetainedStatementFence = @ptrCast(@alignCast(fence.ptr));
        const frozen_proof = held.frozen_proof orelse return error.SqlStatementSnapshotRequired;
        const native = try held.native.captureSnapshot(alloc);
        errdefer native.deinit();
        try RetainedStatementFence.validate(held);
        var owner = held.owner.cloneRead();
        errdefer owner.deinit();
        const name = try alloc.dupe(u8, table);
        errdefer alloc.free(name);
        const snapshot = try alloc.create(RoutedStatementSnapshot);
        snapshot.* = .{ .alloc = alloc, .source = self, .owner = owner, .native = native, .route = scoped, .group = group, .table = name, .cancellation = cancellation, .deadline_ns = scoped.admission_deadline_ns, .frozen_proof = frozen_proof };
        return .{ .ptr = snapshot, .vtable = &.{ .open = RoutedStatementSnapshot.open, .open_guarded = RoutedStatementSnapshot.openGuarded, .close = RoutedStatementSnapshot.close } };
    }

    fn tryStatementReadFenceRouted(ptr: *anyopaque, alloc: std.mem.Allocator, route: metadata_api.CatalogRouteFence, group: u64, table: []const u8, opts: db_types.ScanOptions, consistency: read_gate.ReadConsistency) !?table_read_source.StatementReadFence {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        try self.validateRoutedRead(alloc, route, group, table);
        try self.prepareRetainedScanRead(group, "", "", opts, consistency);
        var owner = try self.acquireWithControls(group, table, .from(opts));
        errdefer owner.deinit();
        const provider = try @import("../storage/relational_read_provider.zig").acquire(owner.owner().handle);
        const native = (try provider.tryFence(alloc, table, opts)) orelse {
            owner.deinit();
            return null;
        };
        errdefer native.deinit();
        const retained = try alloc.create(RetainedStatementFence);
        errdefer alloc.destroy(retained);
        retained.* = .{ .alloc = alloc, .source = self, .owner = owner, .native = native, .route = route, .group = group, .table = try alloc.dupe(u8, table) };
        errdefer alloc.free(retained.table);
        if (self.read_safety_barrier.vtable.capture_frozen) |capture_proof|
            retained.frozen_proof = try capture_proof(self.read_safety_barrier.ptr, group);
        try RetainedStatementFence.validateLocal(retained);
        return .{ .graph_finalizes_validation = true, .ptr = retained, .vtable = &.{ .validate = RetainedStatementFence.validate, .open = RetainedStatementFence.open, .capture_snapshot = RetainedStatementFence.captureSnapshot, .capture_graph = RetainedStatementFence.captureGraph, .release = RetainedStatementFence.release } };
    }

    fn prepareRetainedScanRead(self: *ProvisionedKernelOwnerSource, group: u64, from: []const u8, to: []const u8, opts: db_types.ScanOptions, consistency: read_gate.ReadConsistency) !void {
        // Retained SQL reads promise the requested statement snapshot. Leader
        // loss must be retried by routing, never weakened to a stale snapshot.
        try feature_reads.FeatureReads.init(self.read_safety_barrier).prepareScanWithConsistency(group, from, to, opts, consistency);
    }

    fn openRelationalReadRouted(ptr: *anyopaque, alloc: std.mem.Allocator, fence: metadata_api.CatalogRouteFence, group: u64, table: []const u8, from: []const u8, to: []const u8, opts: db_types.ScanOptions, consistency: read_gate.ReadConsistency) !?table_read_source.RelationalReadView {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        try self.validateRoutedRead(alloc, fence, group, table);
        try self.prepareRetainedScanRead(group, from, to, opts, consistency);
        var lease = try self.acquireWithControls(group, table, .from(opts));
        errdefer lease.deinit();
        const provider = try @import("../storage/relational_read_provider.zig").acquire(lease.owner().handle);
        const view = try provider.open(alloc, table, from, to, opts);
        errdefer view.deinit();
        // Close the admission race before publishing the retained snapshot.
        // The physical owner lease then fences retirement for its lifetime.
        try self.validateRoutedRead(alloc, fence, group, table);
        const retained = try alloc.create(RetainedRelationalRead);
        retained.* = .{ .alloc = alloc, .lease = lease, .view = view };
        return .{ .ptr = retained, .vtable = &.{ .count_rows = RetainedRelationalRead.countRows, .next = RetainedRelationalRead.next, .close = RetainedRelationalRead.close, .normalize = RetainedRelationalRead.normalize, .range_proofs = RetainedRelationalRead.rangeProofs } };
    }

    fn scanGroupLocalRoutedStream(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        fence: metadata_api.CatalogRouteFence,
        group_id: u64,
        table_name: []const u8,
        from_key: []const u8,
        to_key: []const u8,
        opts: db_types.ScanOptions,
        consistency: read_gate.ReadConsistency,
        sink: table_read_source.ScanStreamSink,
    ) !bool {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        try self.validateRoutedRead(alloc, fence, group_id, table_name);
        return try scanGroupLocalStream(ptr, alloc, group_id, table_name, from_key, to_key, opts, consistency, sink);
    }

    fn scanGroupLocalRouted(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        fence: metadata_api.CatalogRouteFence,
        group_id: u64,
        table_name: []const u8,
        from_key: []const u8,
        to_key: []const u8,
        opts: db_types.ScanOptions,
        consistency: read_gate.ReadConsistency,
    ) !?table_read_source.ScanResponse {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        try self.validateRoutedRead(alloc, fence, group_id, table_name);
        return try scanGroupLocal(ptr, alloc, group_id, table_name, from_key, to_key, opts, consistency);
    }

    fn documentArtifactManifestGroupLocalRouted(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        fence: metadata_api.CatalogRouteFence,
        group_id: u64,
        table_name: []const u8,
        doc_key: []const u8,
        artifact_name: []const u8,
        consistency: read_gate.ReadConsistency,
    ) !?db_types.DocumentArtifactManifest {
        return documentArtifactManifestGroupLocalRoutedControlled(ptr, alloc, fence, group_id, table_name, doc_key, artifact_name, consistency, .{});
    }

    fn documentArtifactManifestGroupLocalRoutedControlled(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        fence: metadata_api.CatalogRouteFence,
        group_id: u64,
        table_name: []const u8,
        doc_key: []const u8,
        artifact_name: []const u8,
        consistency: read_gate.ReadConsistency,
        opts: db_types.LookupOptions,
    ) !?db_types.DocumentArtifactManifest {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        try self.validateRoutedRead(alloc, fence, group_id, table_name);
        return try documentArtifactManifestGroupLocalControlled(ptr, alloc, group_id, table_name, doc_key, artifact_name, consistency, opts);
    }

    fn documentArtifactManifestsGroupLocalRouted(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        fence: metadata_api.CatalogRouteFence,
        group_id: u64,
        table_name: []const u8,
        doc_key: []const u8,
        consistency: read_gate.ReadConsistency,
    ) !?db_types.DocumentArtifactManifestList {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        try self.validateRoutedRead(alloc, fence, group_id, table_name);
        return try documentArtifactManifestsGroupLocal(ptr, alloc, group_id, table_name, doc_key, consistency);
    }

    fn preflightQueryGroupLocalRouted(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        fence: metadata_api.CatalogRouteFence,
        group_id: u64,
        table_name: []const u8,
        req: db_types.SearchRequest,
        consistency: read_gate.ReadConsistency,
        max_work: u32,
    ) !?runtime_preflight.RuntimePreflightSummary {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        try self.validateRoutedRead(alloc, fence, group_id, table_name);
        return try preflightQueryGroupLocal(ptr, alloc, group_id, table_name, req, consistency, max_work);
    }

    fn queryGroupLocalRouted(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        fence: metadata_api.CatalogRouteFence,
        group_id: u64,
        table_name: []const u8,
        req: db_types.SearchRequest,
        consistency: read_gate.ReadConsistency,
    ) !?query_response.QueryResponse {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        try self.validateRoutedRead(alloc, fence, group_id, table_name);
        return try queryGroupLocal(ptr, alloc, group_id, table_name, req, consistency);
    }

    fn searchResultGroupLocalRouted(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        fence: metadata_api.CatalogRouteFence,
        group_id: u64,
        table_name: []const u8,
        req: db_types.SearchRequest,
        consistency: read_gate.ReadConsistency,
    ) !?db_types.SearchResult {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        try self.validateRoutedRead(alloc, fence, group_id, table_name);
        return try searchResultGroupLocal(ptr, alloc, group_id, table_name, req, consistency);
    }

    fn textStatsGroupLocalRouted(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        fence: metadata_api.CatalogRouteFence,
        group_id: u64,
        table_name: []const u8,
        body: []const u8,
    ) !?query_response.QueryResponse {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        try self.validateRoutedRead(alloc, fence, group_id, table_name);
        return try textStatsGroupLocal(ptr, alloc, group_id, table_name, body);
    }

    fn algebraicPartialsGroupLocalRouted(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        fence: metadata_api.CatalogRouteFence,
        group_id: u64,
        table_name: []const u8,
        body: []const u8,
    ) !?query_response.QueryResponse {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        try self.validateRoutedRead(alloc, fence, group_id, table_name);
        return try algebraicPartialsGroupLocal(ptr, alloc, group_id, table_name, body);
    }

    fn graphExpandGroupLocalRouted(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        fence: metadata_api.CatalogRouteFence,
        group_id: u64,
        table_name: []const u8,
        req: distributed_graph.GraphExpandRequest,
        consistency: read_gate.ReadConsistency,
    ) !?distributed_graph.GraphExpandResponse {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        try self.validateRoutedRead(alloc, fence, group_id, table_name);
        return try graphExpandGroupLocal(ptr, alloc, group_id, table_name, req, consistency);
    }

    fn graphHydrateGroupLocalRouted(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        fence: metadata_api.CatalogRouteFence,
        group_id: u64,
        table_name: []const u8,
        req: distributed_graph.GraphHydrateRequest,
        consistency: read_gate.ReadConsistency,
    ) !?distributed_graph.GraphHydrateResponse {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        try self.validateRoutedRead(alloc, fence, group_id, table_name);
        return try graphHydrateGroupLocal(ptr, alloc, group_id, table_name, req, consistency);
    }

    fn graphEdgesGroupLocalRouted(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        fence: metadata_api.CatalogRouteFence,
        group_id: u64,
        table_name: []const u8,
        req: distributed_graph.GraphEdgesRequest,
        consistency: read_gate.ReadConsistency,
    ) !?distributed_graph.GraphEdgesResponse {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        try self.validateRoutedRead(alloc, fence, group_id, table_name);
        return try graphEdgesGroupLocal(ptr, alloc, group_id, table_name, req, consistency);
    }

    fn fkGenerationSourceDeferredLookupAllowed(key: []const u8, opts: db_types.LookupOptions, consistency: read_gate.ReadConsistency) bool {
        if (!opts.fk_generation_source_control or !opts.fk_generation_source_read_index_certified or
            key.len != 0 or consistency != .stale or
            opts.relational_integrity_action or opts.relational_integrity_jobs_json.len != 0 or
            opts.relational_activation_json.len != 0 or opts.group_source_query_json.len != 0 or opts.relational_index_status_json.len != 0 or
            opts.row_policy_receipt != null or opts.restore_staging_scope != null or
            opts.include_primary_digest or opts.fields.len != 0) return false;
        if (opts.relational_integrity_catalog)
            return opts.relational_topology_json.len == 0;
        return std.mem.eql(u8, opts.relational_topology_json, "{\"mode\":\"public_schema\"}") or
            std.mem.eql(u8, opts.relational_topology_json, "{\"mode\":\"status\"}");
    }

    fn tracePointError(group_id: u64, consistency: read_gate.ReadConsistency, comptime phase: []const u8, err: anyerror) anyerror {
        if (db_types.write_stall_trace.enabled()) std.log.info("antfly_stall_point group={d} phase={s} consistency={s} err={s} at_ns={d}", .{
            group_id, phase, @tagName(consistency), @errorName(err), platform_time.monotonicNs(),
        });
        return err;
    }

    fn lookupGroupLocal(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        key: []const u8,
        opts: db_types.LookupOptions,
        consistency: read_gate.ReadConsistency,
    ) !?table_read_source.LookupResponse {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        if (std.mem.eql(u8, opts.relational_topology_json, "{\"mode\":\"generation_handoff_identity\"}") and consistency != .read_index) return error.RestoreStagingScopeChanged;
        if (opts.restore_staging_scope != null) return self.lookupRestoreStaging(alloc, group_id, table_name, key, opts, null);
        // Unscoped handoff receipts belong exclusively to the published,
        // catalog-fenced route above, never a direct hidden-owner lookup.
        if (std.mem.eql(u8, opts.relational_topology_json, "{\"mode\":\"generation_handoff_install\"}") or
            std.mem.eql(u8, opts.relational_topology_json, "{\"mode\":\"generation_handoff_identity\"}"))
            return error.RestoreStagingScopeChanged;
        self.prepareLookupRead(group_id, key, opts, consistency) catch |err|
            return tracePointError(group_id, consistency, "read_barrier", err);
        const request_json = try table_reads.encodeStorageKernelLookupRequest(alloc, key, opts);
        defer alloc.free(request_json);
        var controls = ReadControls.forLookup(opts);
        var point: OpeningPointRequest = .{
            .json = request_json,
            .consistency = consistency,
            .primary_eligible = @import("antfly_local_sources").storage_db_query_projection.supportsOpeningLookup(key, opts),
        };
        if (controls.recovery == .join) controls.point_request = &point;
        controls.allow_deferred_catalog = std.mem.eql(u8, opts.relational_topology_json, "{\"mode\":\"identity\"}") or
            std.mem.eql(u8, opts.relational_topology_json, "{\"mode\":\"generation_publication\"}") or
            fkGenerationSourceDeferredLookupAllowed(key, opts, consistency);
        try controls.check();
        var lease = if (std.mem.eql(u8, opts.relational_topology_json, "{\"mode\":\"initial_child_preflight\"}") or
            std.mem.eql(u8, opts.relational_topology_json, "{\"mode\":\"initial_child_publication\"}"))
            try self.acquirePreparedOwner(group_id, table_name)
        else
            self.acquireWithControls(group_id, table_name, controls) catch |err| {
                if (err != error.OpeningPointReadCompleted) {
                    if (db_types.write_stall_trace.enabled()) if (point.initial_wait) |initial| {
                        std.log.info("antfly_stall_point_wait group={d} consistency={s} initial={s} last={s} saturated={d} transient_reads={d} closing={d} err={s} at_ns={d}", .{
                            group_id, @tagName(consistency), @errorName(initial), @errorName(point.last_wait orelse initial), point.saturated, point.transient_reads, point.closing, @errorName(err), platform_time.monotonicNs(),
                        });
                    };
                    return tracePointError(group_id, consistency, "owner_admission", err);
                }
                defer if (point.found) point.response.deinit();
                try controls.check();
                if (!point.found) return null;
                return .{ .json = try alloc.dupe(u8, point.response.bytes()), .version = point.response.version() };
            };
        defer lease.deinit();
        try controls.check();
        var response = lease.owner().lookupJson(table_name, request_json) catch |err| switch (err) {
            error.NotFound => return null,
            else => return tracePointError(group_id, consistency, "kernel_lookup", err),
        };
        defer response.deinit();
        if (opts.include_primary_digest and !table_reads.integrityLookupMode(opts) and response.expectedContentDigest() == null) return error.InvalidResponse;
        return .{
            .json = try alloc.dupe(u8, response.bytes()),
            .version = response.version(),
            .expected_content_digest = response.expectedContentDigest(),
        };
    }

    fn lookupRestoreStaging(self: *ProvisionedKernelOwnerSource, alloc: std.mem.Allocator, group_id: u64, table_name: []const u8, key: []const u8, opts: db_types.LookupOptions, fence: ?metadata_api.CatalogRouteFence) !?table_read_source.LookupResponse {
        const scope = opts.restore_staging_scope orelse return error.RestoreStagingScopeChanged;
        const handoff_identity = std.mem.eql(u8, opts.relational_topology_json, "{\"mode\":\"generation_handoff_identity\"}");
        const handoff_receipt = handoff_identity or std.mem.eql(u8, opts.relational_topology_json, "{\"mode\":\"generation_handoff_install\"}");
        if (handoff_identity and (fence != null or opts.include_primary_digest or opts.relational_integrity_catalog or opts.relational_integrity_action or
            opts.relational_integrity_jobs_json.len != 0 or opts.group_source_query_json.len != 0 or opts.relational_index_status_json.len != 0 or
            opts.relational_activation_json.len != 0 or opts.fields.len != 0 or opts.generation_handoff_install_read_index_certified)) return error.RestoreStagingScopeChanged;
        if (handoff_receipt and (opts.restore_staging_plan_id == null or key.len != 0)) return error.RestoreStagingScopeChanged;
        var descriptor = try self.resolveRestoreDescriptor(alloc, group_id, table_name, scope, opts.restore_staging_plan_id, if (handoff_receipt) .resolve else .read, .{ .deadline_ns = opts.execution_deadline_ns, .deadline_io = opts.execution_io, .cancellation = opts.cancellation orelse .none });
        defer descriptor.deinit(alloc);
        if (handoff_receipt) {
            var parsed = try std.json.parseFromSlice(@import("antfly_local_sources").storage_db_restore_staging_contract.OwnerBootstrap, alloc, descriptor.descriptor.restore_bootstrap_json, .{});
            defer parsed.deinit();
            try parsed.value.validate();
            if (parsed.value.empty_generation_handoff == null)
                return error.RestoreStagingScopeChanged;
        }
        const identity = descriptor.view().identity;
        if (identity.shard_id != group_id) return error.RestoreStagingScopeChanged;
        if (fence) |expected| {
            try expected.validate();
            try expected.admission_cancellation.check();
            if (expected.table_id != identity.table_id or expected.route.group_id != group_id or expected.route.range_id != identity.range_id or
                expected.route.identity_namespace.table_id != identity.table_id or expected.route.identity_namespace.shard_id != identity.shard_id or expected.route.identity_namespace.range_id != identity.range_id) return error.RestoreStagingScopeChanged;
        }
        // Hidden reads certify UNIQUE/FK activation. Never use the ordinary
        // observational NotLeader -> stale fallback for those proofs.
        try feature_reads.FeatureReads.init(self.read_safety_barrier).prepareLookupWithConsistency(group_id, key, opts, .read_index);
        const path = try std.fmt.allocPrint(alloc, "{s}/group-{d}/table-db", .{ self.replica_root_dir, group_id });
        defer alloc.free(path);
        var lease = try self.acquireDescriptorWithMode(group_id, table_name, path, descriptor.view(), false, .resident, ReadControls.from(opts));
        defer lease.deinit();
        const encoded = try table_reads.encodeStorageKernelLookupRequest(alloc, key, opts);
        defer alloc.free(encoded);
        var response = lease.owner().lookupJson(table_name, encoded) catch |err| switch (err) {
            error.NotFound => return null,
            else => return err,
        };
        defer response.deinit();
        if (opts.include_primary_digest and !table_reads.integrityLookupMode(opts) and response.expectedContentDigest() == null) return error.InvalidResponse;
        return .{ .json = try alloc.dupe(u8, response.bytes()), .version = response.version(), .expected_content_digest = response.expectedContentDigest() };
    }

    fn scanGroupLocalStream(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        from_key: []const u8,
        to_key: []const u8,
        opts: db_types.ScanOptions,
        consistency: read_gate.ReadConsistency,
        sink: table_read_source.ScanStreamSink,
    ) !bool {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        try self.prepareScanRead(group_id, from_key, to_key, opts, consistency);
        const request_json = try table_reads.encodeStorageKernelScanRequest(alloc, from_key, to_key, opts);
        defer alloc.free(request_json);
        var lease = try self.acquireWithControls(group_id, table_name, .forAuxiliaryRead(opts));
        defer lease.deinit();
        var cancellation = opts.cancellation;
        try lease.owner().scanStreamWithOptions(table_name, request_json, sink, .{
            .execution_deadline_ns = opts.execution_deadline_ns,
            .cancellation_ctx = if (cancellation != null) @ptrCast(&cancellation.?) else null,
            .cancellation_fn = if (cancellation != null) cancellationTokenRequested else null,
        });
        return true;
    }

    fn scanGroupLocal(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        from_key: []const u8,
        to_key: []const u8,
        opts: db_types.ScanOptions,
        consistency: read_gate.ReadConsistency,
    ) !?table_read_source.ScanResponse {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        try self.prepareScanRead(group_id, from_key, to_key, opts, consistency);
        const request_json = try table_reads.encodeStorageKernelScanRequest(alloc, from_key, to_key, opts);
        defer alloc.free(request_json);
        var lease = try self.acquireWithControls(group_id, table_name, .forAuxiliaryRead(opts));
        defer lease.deinit();
        var cancellation = opts.cancellation;
        var response = try lease.owner().scanNdjsonWithOptions(table_name, request_json, .{
            .execution_deadline_ns = opts.execution_deadline_ns,
            .cancellation_ctx = if (cancellation != null) @ptrCast(&cancellation.?) else null,
            .cancellation_fn = if (cancellation != null) cancellationTokenRequested else null,
        });
        defer response.deinit();
        return .{ .ndjson = try alloc.dupe(u8, response.bytes()) };
    }

    fn documentArtifactManifestGroupLocal(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        doc_key: []const u8,
        artifact_name: []const u8,
        consistency: read_gate.ReadConsistency,
    ) !?db_types.DocumentArtifactManifest {
        return documentArtifactManifestGroupLocalControlled(ptr, alloc, group_id, table_name, doc_key, artifact_name, consistency, .{});
    }

    fn documentArtifactManifestGroupLocalControlled(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        doc_key: []const u8,
        artifact_name: []const u8,
        consistency: read_gate.ReadConsistency,
        opts: db_types.LookupOptions,
    ) !?db_types.DocumentArtifactManifest {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        try self.prepareLookupRead(group_id, doc_key, opts, consistency);
        const request_json = try table_reads.encodeStorageKernelDocumentArtifactManifestRequest(
            alloc,
            doc_key,
            artifact_name,
        );
        defer alloc.free(request_json);
        var lease = try self.acquireWithControls(group_id, table_name, .{ .recovery = .reuse_warm });
        defer lease.deinit();
        var response = lease.owner().documentArtifactManifestJson(
            table_name,
            request_json,
        ) catch |err| switch (err) {
            error.NotFound => return null,
            else => return err,
        };
        defer response.deinit();
        return try table_reads.parseStorageKernelDocumentArtifactManifestResponse(
            alloc,
            response.bytes(),
        );
    }

    fn documentArtifactManifestsGroupLocal(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        doc_key: []const u8,
        consistency: read_gate.ReadConsistency,
    ) !?db_types.DocumentArtifactManifestList {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        try self.prepareLookupRead(group_id, doc_key, .{}, consistency);
        const request_json = try table_reads.encodeStorageKernelDocumentArtifactManifestsRequest(
            alloc,
            doc_key,
        );
        defer alloc.free(request_json);
        var lease = try self.acquireWithControls(group_id, table_name, .{ .recovery = .reuse_warm });
        defer lease.deinit();
        var response = try lease.owner().documentArtifactManifestsJson(
            table_name,
            request_json,
        );
        defer response.deinit();
        return try table_reads.parseStorageKernelDocumentArtifactManifestsResponse(
            alloc,
            response.bytes(),
        );
    }

    fn preflightQueryGroupLocal(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        req: db_types.SearchRequest,
        consistency: read_gate.ReadConsistency,
        max_work: u32,
    ) !?runtime_preflight.RuntimePreflightSummary {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        try self.prepareQueryRead(group_id, req, consistency);
        const request_json = try table_reads.encodeStorageKernelPreflightRequest(alloc, req, max_work);
        defer alloc.free(request_json);
        var lease = try self.acquireWithControls(group_id, table_name, .forQuery(req));
        defer lease.deinit();
        var response = try lease.owner().preflightJson(table_name, request_json);
        defer response.deinit();
        var summary = try table_reads.parseStorageKernelPreflightSummary(alloc, response.bytes());
        table_reads.annotateVectorWorkerPreflight(alloc, &summary, req);
        return summary;
    }

    /// Prepared-owner admission is shared by native and replicated callers.
    /// Contention and publication fencing yield without prescribing a Raft retry.
    fn acquirePreparedOwner(self: *ProvisionedKernelOwnerSource, group_id: u64, table_name: []const u8) !Lease {
        const generation = self.visibleRootGeneration(group_id);
        if (!self.mutex.tryLock()) return error.StorageOwnerAdmissionPending;
        defer self.mutex.unlock();
        for (self.entries.items) |entry| {
            if (entry.group_id != group_id or !std.mem.eql(u8, entry.table_name, table_name)) continue;
            if (entry.retired or entry.closing or entry.generation != generation or
                !tryReserveEntryLeaseLocked(entry, .shared)) return error.StorageOwnerAdmissionPending;
            entry.resident = true;
            entry.transient_retirement_pending = false;
            return .{ .source = self, .entry = entry, .exclusive = false };
        }
        return error.StorageOwnerAdmissionPending;
    }

    fn replicatedBatchGroupLocal(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        req: db_types.BatchRequest,
        metadata_prepared: bool,
        entry: ?db_types.OrderedApplyReceipt,
    ) !?void {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        var lease = if (metadata_prepared)
            try self.acquirePreparedOwner(group_id, table_name)
        else
            try self.acquire(group_id, table_name);
        defer lease.deinit();
        const encoded = try table_writes.encodeStorageKernelBatchRequest(alloc, req);
        defer alloc.free(encoded);
        var response = if (entry) |identity|
            try lease.owner().replicatedBatchAtRaftEntryJson(table_name, encoded, identity.term, identity.index)
        else
            try lease.owner().replicatedBatchJson(table_name, encoded);
        defer response.deinit();
        return {};
    }

    fn batchGroupLocal(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        req: db_types.BatchRequest,
    ) !?void {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        if (req.restore_staging_scope) |scope| {
            var descriptor = try self.resolveRestoreDescriptor(alloc, group_id, table_name, scope, req.restore_staging_plan_id, restoreDescriptorUseForBatch(req), .{});
            defer descriptor.deinit(alloc);
            return self.batchGroupLocalWithDescriptor(alloc, group_id, table_name, req, descriptor.view());
        }
        return self.batchGroupLocalWithDescriptor(alloc, group_id, table_name, req, null);
    }

    pub fn prepareEnrichments(self: *ProvisionedKernelOwnerSource, alloc: std.mem.Allocator, group_id: u64, table_name: []const u8, req: db_types.BatchRequest, deadline: ?u64, cancellation: db_types.CancellationToken) ![]u8 {
        try cancellation.check();
        const json = try table_writes.encodeStorageKernelBatchRequest(alloc, req);
        defer alloc.free(json);
        var lease = try self.acquireWithControls(group_id, table_name, .{ .execution_deadline_ns = deadline, .cancellation = cancellation });
        defer lease.deinit();
        var response = try lease.owner().prepareEnrichments(table_name, json, deadline, cancellation);
        defer response.deinit();
        return alloc.dupe(u8, response.bytes());
    }

    fn foregroundDocumentBatch(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        req: db_types.BatchRequest,
        cancellation: db_types.CancellationToken,
    ) !?void {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        // The paired router already holds document admission. Join a
        // physical open before preflight, never an in-flight commit. The
        // wake only retries the normal descriptor and publication checks.
        return self.applyLocalBatch(alloc, group_id, table_name, req, null, .{
            .recovery = .join_write,
            .cancellation = cancellation,
        });
    }

    fn batchGroupLocalWithDescriptor(
        self: *ProvisionedKernelOwnerSource,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        req: db_types.BatchRequest,
        descriptor: ?descriptor_contract.Descriptor,
    ) !?void {
        return self.applyLocalBatch(alloc, group_id, table_name, req, descriptor, .{});
    }

    fn applyLocalBatch(
        self: *ProvisionedKernelOwnerSource,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        req: db_types.BatchRequest,
        descriptor: ?descriptor_contract.Descriptor,
        controls: ReadControls,
    ) !?void {
        if (self.replication_write_gate) |gate| try gate.check();
        var replication_mutation = if (self.hot_standby_async_mirror) |mirror|
            if (mirror.mutation_barrier) |barrier| barrier.acquireShared() else null
        else
            null;
        defer if (replication_mutation) |*lease| lease.release();
        try self.preflightHotStandbyMirrorSyncCommit();
        const request_json = try table_writes.encodeStorageKernelBatchRequest(alloc, req);
        defer alloc.free(request_json);
        const private_path = if (descriptor != null) try std.fmt.allocPrint(alloc, "{s}/group-{d}/table-db", .{ self.replica_root_dir, group_id }) else null;
        defer if (private_path) |path| alloc.free(path);
        var lease = if (descriptor) |owned|
            try self.acquireDescriptor(group_id, table_name, private_path.?, owned)
        else
            self.acquireWithControls(group_id, table_name, controls) catch |err| switch (err) {
                error.Cancelled => return error.Canceled,
                else => return err,
            };
        defer lease.deinit();
        if (descriptor == null and (req.writes.len != 0 or req.transforms.len != 0)) _ = try lease.owner().preflightWriteAdmissionJson(table_name, request_json);
        if (req.transaction != null and req.restore_staging_scope != null) {
            // Private activation uses the batch route to retain exact Plan
            // authority for every transaction phase, including abort/retry.
            // The ordinary document batch handler does not execute transaction
            // controls. Reuse the native transaction dispatcher (no Raft entry
            // or synthetic watermark); the descriptor above and the native
            // scoped transaction APIs independently validate the hidden owner.
            if (descriptor == null) return error.RestoreStagingScopeChanged;
            var response = try lease.owner().replicatedBatchJson(table_name, request_json);
            defer response.deinit();
            return {};
        }
        var callback_error_relay: kernel_error_identity.CallbackErrorRelay = .{};
        var committed_effects_context = CommittedBatchEffectsContext{
            .source = self,
            .request = req,
            .identity = lease.entry.identity,
            .error_relay = &callback_error_relay,
        };
        var dispatch_context = if (self.document_child_range_dispatch_source) |source|
            DocumentChildRangeDispatchContext{
                .alloc = alloc,
                .source = source,
                .table_name = table_name,
            }
        else
            null;
        var response: client.Response = .{};
        const callback_status = lease.owner().batchJsonWithCallbacksStatus(
            table_name,
            request_json,
            if (dispatch_context) |*context| context else null,
            if (dispatch_context != null) dispatchDocumentChildRange else null,
            &committed_effects_context,
            committedBatchEffects,
            &response,
        );
        defer response.deinit();
        try callback_error_relay.finish(callback_status);
        return {};
    }

    fn preflightHotStandbyMirrorSyncCommit(self: *ProvisionedKernelOwnerSource) !void {
        const mirror = self.hot_standby_async_mirror orelse return;
        try mirror.publisher.preflightRecordingDecision(mirror);
    }

    const CommittedBatchEffectsContext = struct {
        source: *ProvisionedKernelOwnerSource,
        request: db_types.BatchRequest,
        identity: Identity,
        error_relay: *kernel_error_identity.CallbackErrorRelay,
    };

    fn committedBatchEffects(
        ptr: ?*anyopaque,
        replay_payload: abi.BorrowedBytes,
    ) callconv(.c) abi.Status {
        const context: *CommittedBatchEffectsContext = @ptrCast(@alignCast(ptr orelse
            return .invalid_argument));
        context.source.mirrorReplicationBatchMutationCommit(context.request, context.identity) catch |err|
            return context.error_relay.capture(err);
        if (replay_payload.len != 0) {
            context.source.mirrorReplicationReplayPayloadCommit(replay_payload.slice(), context.identity) catch |err|
                return context.error_relay.capture(err);
        }
        return .ok;
    }

    fn mirrorReplicationBatchMutationCommit(
        self: *ProvisionedKernelOwnerSource,
        req: db_types.BatchRequest,
        identity: Identity,
    ) !void {
        const mirror = self.hot_standby_async_mirror orelse return;
        const transition_mutex = mirror.transition_mutex;
        if (transition_mutex) |mutex| lock(mutex);
        var transition_locked = transition_mutex != null;
        defer if (transition_locked) transition_mutex.?.unlock();

        const payload = replication_effects.encodeBatchMutationRequestAlloc(self.alloc, req) catch |err| {
            noteReplicationMirrorFailure(mirror, err);
            if (mirror.requirements.synchronous) return err;
            return;
        };
        defer self.alloc.free(payload);
        const lsn = mirror.publisher.publish(mirror, .batch, payload, .{
            .shard_id = identity.shard_id,
            .table_id = identity.table_id,
        }) catch |err| {
            noteReplicationMirrorFailure(mirror, err);
            if (mirror.requirements.synchronous) return err;
            return;
        };
        mirror.notePublished(lsn);

        if (transition_mutex) |mutex| {
            mutex.unlock();
            transition_locked = false;
        }
        try evaluateReplicationMirrorCommitGate(mirror, lsn);
        if (transition_mutex) |mutex| {
            lock(mutex);
            transition_locked = true;
        }
        if (self.replication_write_gate) |gate| try gate.check();
    }

    fn mirrorReplicationReplayPayloadCommit(
        self: *ProvisionedKernelOwnerSource,
        replay_payload: []const u8,
        identity: Identity,
    ) !void {
        const mirror = self.hot_standby_async_mirror orelse return;
        const transition_mutex = mirror.transition_mutex;
        if (transition_mutex) |mutex| lock(mutex);
        var transition_locked = transition_mutex != null;
        defer if (transition_locked) transition_mutex.?.unlock();

        const lsn = mirror.publisher.publish(mirror, .replay, replay_payload, .{
            .shard_id = identity.shard_id,
            .table_id = identity.table_id,
        }) catch |err| {
            noteReplicationMirrorFailure(mirror, err);
            if (mirror.requirements.synchronous) return err;
            return;
        };
        mirror.notePublished(lsn);

        if (transition_mutex) |mutex| {
            mutex.unlock();
            transition_locked = false;
        }
        try evaluateReplicationMirrorCommitGate(mirror, lsn);
        if (transition_mutex) |mutex| {
            lock(mutex);
            transition_locked = true;
        }
        if (self.replication_write_gate) |gate| try gate.check();
    }

    fn evaluateReplicationMirrorCommitGate(mirror: replication_contract.AsyncEffectMirror, lsn: u64) !void {
        try mirror.publisher.complete(mirror, lsn);
    }

    fn noteReplicationMirrorFailure(mirror: replication_contract.AsyncEffectMirror, err: anyerror) void {
        mirror.noteFailure();
        std.log.warn("failed to mirror compiled-owner commit into HA stream: {s}", .{@errorName(err)});
    }

    const DocumentChildRangeDispatchContext = struct {
        alloc: std.mem.Allocator,
        source: table_write_source.TableWriteSource,
        table_name: []const u8,
    };

    fn dispatchDocumentChildRange(
        ptr: ?*anyopaque,
        owner_group_id: u64,
        request_json: abi.BorrowedBytes,
    ) callconv(.c) abi.Status {
        const context: *DocumentChildRangeDispatchContext = @ptrCast(@alignCast(ptr orelse
            return .invalid_argument));
        var parsed = std.json.parseFromSlice(
            table_writes.StorageKernelArtifactChildRangeBatchRequest,
            context.alloc,
            request_json.slice(),
            .{ .allocate = .alloc_always },
        ) catch |err| return documentChildRangeDispatchStatusFromError(err);
        defer parsed.deinit();
        const sequence = context.source.applyDocumentArtifactChildRangeBatch(
            context.alloc,
            owner_group_id,
            context.table_name,
            parsed.value.doc_key,
            parsed.value.artifact_name,
            parsed.value.batch,
        ) catch |err| return documentChildRangeDispatchStatusFromError(err);
        if (sequence == null) return .not_found;
        return .ok;
    }

    fn documentChildRangeDispatchStatusFromError(err: anyerror) abi.Status {
        return kernel_error_identity.statusFromError(err);
    }

    fn vectorMigrationGroupLocal(ptr: *anyopaque, alloc: std.mem.Allocator, group_id: u64, table_name: []const u8, request_json: []const u8) !?[]u8 {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        var lease = try self.acquire(group_id, table_name);
        defer lease.deinit();
        var response = lease.owner().vectorMigrationJson(table_name, request_json) catch |err| {
            if (err == error.VectorMigrationRecoveryRequired or err == error.VectorPayloadStorePoisoned)
                lease.retireAfterConfigurationFailure();
            return err;
        };
        defer response.deinit();
        return try alloc.dupe(u8, response.bytes());
    }

    fn executeArtifactOperation(
        self: *ProvisionedKernelOwnerSource,
        group_id: u64,
        table_name: []const u8,
        operation: abi.ArtifactOperation,
        request_json: []const u8,
        cancellation_ctx: ?*anyopaque,
        cancellation_fn: ?abi.CancellationCheckFn,
        defer_durable_index_repair_execution: bool,
    ) !client.Response {
        var lease = self.acquire(group_id, table_name) catch |err| switch (operation) {
            .reprocess_document_range, .reprocess_document => return table_writes.artifactReplayAdmissionError(err),
            else => return err,
        };
        defer lease.deinit();
        return try lease.owner().artifactOperationJson(
            table_name,
            operation,
            request_json,
            cancellation_ctx,
            cancellation_fn,
            defer_durable_index_repair_execution,
        );
    }

    fn corruptEmbeddingArtifactGroupLocal(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        doc_key: []const u8,
        index_name: []const u8,
    ) !?void {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        const request_json = try table_writes.encodeStorageKernelEmbeddingCorruptionRequest(
            alloc,
            doc_key,
            index_name,
        );
        defer alloc.free(request_json);
        var response = try self.executeArtifactOperation(
            group_id,
            table_name,
            .corrupt_embedding,
            request_json,
            null,
            null,
            false,
        );
        defer response.deinit();
        if (!try table_writes.parseStorageKernelHandledResponse(alloc, response.bytes())) return error.NotFound;
        return {};
    }

    fn reprocessDocumentArtifactGroupLocal(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        doc_key: []const u8,
        artifact_name: []const u8,
    ) !?db_types.DocumentArtifactReprocessAcceptance {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        const request_json = try table_writes.encodeStorageKernelArtifactDocumentRequest(
            alloc,
            doc_key,
            artifact_name,
        );
        defer alloc.free(request_json);
        var response = try self.executeArtifactOperation(
            group_id,
            table_name,
            .reprocess_document,
            request_json,
            null,
            null,
            false,
        );
        defer response.deinit();
        const Result = struct {
            handled: bool,
            accepted_sequence: ?u64 = null,
            observe_invocation: ?table_writes.StorageKernelArtifactRangeRequest.ReplayProbe = null,
            retry_admission: bool = false,
        };
        const parsed = try std.json.parseFromSlice(Result, alloc, response.bytes(), .{ .ignore_unknown_fields = true });
        defer parsed.deinit();
        if (parsed.value.retry_admission) return error.ArtifactPublicationPending;
        if (parsed.value.observe_invocation) |pending| {
            return .{ .handled = true, .accepted_sequence = try self.awaitInvocationReplay(alloc, group_id, table_name, artifact_name, pending) };
        }
        return .{ .handled = parsed.value.handled, .accepted_sequence = parsed.value.accepted_sequence };
    }

    // Each observation takes a fresh owner lease. Holding the scan
    // lease while sleeping can prevent the queued request from applying.
    fn awaitInvocationReplay(
        self: *ProvisionedKernelOwnerSource,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        artifact_name: []const u8,
        probe: table_writes.StorageKernelArtifactRangeRequest.ReplayProbe,
    ) !u64 {
        const body = try std.json.Stringify.valueAlloc(alloc, table_writes.StorageKernelArtifactRangeRequest{
            .artifact_name = artifact_name,
            .request = .{},
            .observe_invocation = probe,
        }, .{});
        defer alloc.free(body);
        const deadline = platform_time.monotonicNs() +| 5 * std.time.ns_per_s;
        var delay: u64 = std.time.ns_per_ms;
        while (platform_time.monotonicNs() < deadline) {
            {
                var response = self.executeArtifactOperation(group_id, table_name, .reprocess_document_range, body, null, null, false) catch |err| switch (err) {
                    error.OutOfMemory => return err,
                    else => return error.RaftBatchWriteOutcomeUnknown,
                };
                defer response.deinit();
                const index = try table_writes.parseStorageKernelSequenceResponse(alloc, response.bytes());
                if (index > probe.after) return index;
            }
            platform_time.sleepNs(delay);
            delay = @min(delay * 2, 50 * std.time.ns_per_ms);
        }
        // An ambiguous submission cannot authorize a new page attempt.
        return error.RaftBatchWriteOutcomeUnknown;
    }

    fn reprocessDocumentArtifactRangeGroupLocal(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        artifact_name: []const u8,
        request: db_types.DocumentArtifactTableReprocessRequest,
    ) !?db_types.DocumentArtifactTableReprocessResult {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        const request_json = try table_writes.encodeStorageKernelArtifactRangeRequest(
            alloc,
            artifact_name,
            request,
        );
        defer alloc.free(request_json);
        var response = try self.executeArtifactOperation(
            group_id,
            table_name,
            .reprocess_document_range,
            request_json,
            null,
            null,
            false,
        );
        defer response.deinit();
        const Envelope = struct {
            retry_admission: bool = false,
            observe_invocation: ?table_writes.StorageKernelArtifactRangeRequest.ReplayProbe = null,
            page: ?db_types.DocumentArtifactTableReprocessResult = null,
        };
        const envelope = try std.json.parseFromSlice(Envelope, alloc, response.bytes(), .{ .ignore_unknown_fields = true });
        defer envelope.deinit();
        if (envelope.value.retry_admission) return error.ArtifactPublicationPending;
        const page = envelope.value.page orelse return try table_writes.parseStorageKernelDocumentArtifactTableReprocessResult(alloc, response.bytes());
        if (envelope.value.observe_invocation) |probe| {
            if ((request.model_binding == null and request.selection != .all) or page.reprocessed == 0 or page.failed != page.failures.len or
                page.scanned != page.skipped + page.failed + page.reprocessed) return error.InvalidBatchRequest;
            _ = try self.awaitInvocationReplay(alloc, group_id, table_name, artifact_name, probe);
            return try table_writes.cloneArtifactReprocessPage(alloc, page);
        }
        return error.InvalidBatchRequest;
    }

    fn listArtifactRepairIssuesGroupLocal(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        request: db_types.ArtifactRepairListRequest,
    ) !?db_types.ArtifactRepairListResult {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        const request_json = try table_writes.encodeStorageKernelArtifactRepairListRequest(alloc, request);
        defer alloc.free(request_json);
        var response = try self.executeArtifactOperation(
            group_id,
            table_name,
            .list_repair_issues,
            request_json,
            null,
            null,
            false,
        );
        defer response.deinit();
        return try table_writes.parseStorageKernelArtifactRepairListResult(alloc, response.bytes());
    }

    const ArtifactRepairCancellation = struct {
        check: db_types.RepairCancelCheck,

        fn requested(ctx: ?*anyopaque) callconv(.c) u8 {
            const self: *@This() = @ptrCast(@alignCast(ctx orelse return 0));
            return @intFromBool(self.check.requested());
        }
    };

    fn validateArtifactRepairControls(options: db_types.ArtifactRepairRunOptions) !void {
        const defaults = db_types.ArtifactRepairRunOptions{};
        if (options.yield_check != null or
            options.activation_check != null or
            options.capacity_source != null or
            options.capacity_check != null or
            options.owner_epoch != defaults.owner_epoch or
            options.max_activation_gap_sequences != defaults.max_activation_gap_sequences or
            options.max_convergence_rounds != defaults.max_convergence_rounds or
            options.max_activation_pause_ms != defaults.max_activation_pause_ms or
            options.estimated_candidate_bytes != defaults.estimated_candidate_bytes or
            options.planned_disk_bytes != defaults.planned_disk_bytes or
            options.capacity_domain_id != defaults.capacity_domain_id or
            !std.meta.eql(options.capacity_observation, defaults.capacity_observation))
        {
            return error.UnsupportedStorageKernelRepairControls;
        }
    }

    fn repairArtifactIssuesGroupLocal(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        request: db_types.ArtifactRepairRunRequest,
    ) !?db_types.ArtifactRepairResult {
        return try repairArtifactIssuesGroupLocalControlled(
            ptr,
            alloc,
            group_id,
            table_name,
            request,
            .{},
        );
    }

    fn repairArtifactIssuesGroupLocalControlled(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        request: db_types.ArtifactRepairRunRequest,
        options: db_types.ArtifactRepairRunOptions,
    ) !?db_types.ArtifactRepairResult {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        try validateArtifactRepairControls(options);
        if (options.cancelled()) return error.Canceled;
        const request_json = try table_writes.encodeStorageKernelArtifactRepairRequest(alloc, request);
        defer alloc.free(request_json);
        var cancellation: ?ArtifactRepairCancellation = if (options.cancel_check) |check|
            .{ .check = check }
        else
            null;
        var response = try self.executeArtifactOperation(
            group_id,
            table_name,
            .repair_issues,
            request_json,
            if (cancellation) |*value| value else null,
            if (cancellation != null) ArtifactRepairCancellation.requested else null,
            options.defer_durable_index_repair_execution,
        );
        defer response.deinit();
        return try table_writes.parseStorageKernelArtifactRepairResult(alloc, response.bytes());
    }

    fn updateDocumentArtifactChildRangePlacementGroupLocal(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        doc_key: []const u8,
        artifact_name: []const u8,
        update: db_types.DocumentArtifactChildRangePlacementUpdate,
    ) !?bool {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        const request_json = try table_writes.encodeStorageKernelArtifactPlacementRequest(
            alloc,
            doc_key,
            artifact_name,
            update,
        );
        defer alloc.free(request_json);
        var response = try self.executeArtifactOperation(
            group_id,
            table_name,
            .update_child_range_placement,
            request_json,
            null,
            null,
            false,
        );
        defer response.deinit();
        return try table_writes.parseStorageKernelHandledResponse(alloc, response.bytes());
    }

    fn applyDocumentArtifactChildRangeBatchGroupLocal(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        doc_key: []const u8,
        artifact_name: []const u8,
        batch: document_artifact_child_range.ApplyBatch,
    ) !?u64 {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        const request_json = try table_writes.encodeStorageKernelArtifactChildRangeBatchRequest(
            alloc,
            doc_key,
            artifact_name,
            batch,
        );
        defer alloc.free(request_json);
        var response = try self.executeArtifactOperation(
            group_id,
            table_name,
            .apply_child_range_batch,
            request_json,
            null,
            null,
            false,
        );
        defer response.deinit();
        return try table_writes.parseStorageKernelSequenceResponse(alloc, response.bytes());
    }

    fn applyTransactionGroupLocal(
        self: *ProvisionedKernelOwnerSource,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        req: db_types.BatchRequest,
    ) !void {
        return self.applyTransactionGroupLocalWithContext(alloc, group_id, table_name, req, .{});
    }

    fn applyTransactionGroupLocalWithContext(
        self: *ProvisionedKernelOwnerSource,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        req: db_types.BatchRequest,
        context: request_operation.RequestContext,
    ) !void {
        try context.ensureActive();
        const request_json = try table_writes.encodeStorageKernelBatchRequest(alloc, req);
        defer alloc.free(request_json);
        var lease = try self.acquireTransactionOwner(alloc, group_id, table_name, req, context);
        defer lease.deinit();
        try context.ensureActive();
        var response = try lease.owner().replicatedBatchJson(table_name, request_json);
        defer response.deinit();
    }

    fn acquireHiddenTransactionOwner(self: *ProvisionedKernelOwnerSource, group_id: u64, table_name: []const u8) !?Lease {
        const generation = self.visibleRootGeneration(group_id);
        lock(&self.mutex);
        defer self.mutex.unlock();
        for (self.entries.items) |entry| {
            if (entry.group_id != group_id or !std.mem.eql(u8, entry.table_name, table_name) or entry.restore_bootstrap_json.len == 0) continue;
            if (entry.retired or entry.closing or entry.generation != generation or !tryReserveEntryLeaseLocked(entry, .shared)) return error.StorageOwnerAdmissionPending;
            return .{ .source = self, .entry = entry };
        }
        return null;
    }

    pub fn restoreDescriptorUseForBatch(req: db_types.BatchRequest) RestoreDescriptorUse {
        if (req.restore_staging) |control| switch (control) {
            .finish => return .resolve,
            else => {},
        };
        // Empty-generation admission is installed after old-owner cutover,
        // while the target is still private. This is a bounded Plan-bound
        // recovery control, not a new import mutation; the storage apply
        // validates the hidden bootstrap, exact scope, and mapped receipt.
        if (req.relational_topology) |command| {
            if (command.action == .install_generation_handoff) return .resolve;
        }
        if (req.transaction) |txn| switch (txn) {
            .resolve, .acknowledge, .acknowledge_many, .cleanup => return .resolve,
            else => {},
        };
        return .mutate;
    }

    fn acquireTransactionOwner(self: *ProvisionedKernelOwnerSource, alloc: std.mem.Allocator, group_id: u64, table_name: []const u8, req: db_types.BatchRequest, context: request_operation.RequestContext) !Lease {
        if (req.restore_staging_scope) |scope| {
            var descriptor = try self.resolveRestoreDescriptor(alloc, group_id, table_name, scope, req.restore_staging_plan_id, restoreDescriptorUseForBatch(req), context);
            defer descriptor.deinit(alloc);
            const path = try std.fmt.allocPrint(alloc, "{s}/group-{d}/table-db", .{ self.replica_root_dir, group_id });
            defer alloc.free(path);
            return self.acquireDescriptorWithMode(group_id, table_name, path, descriptor.view(), false, .resident, .{ .execution_deadline_ns = context.deadline_ns, .execution_io = context.deadline_io, .cancellation = context.cancellation });
        }
        if (req.transaction) |txn| switch (txn) {
            .resolve, .acknowledge, .acknowledge_many => if (try self.acquireHiddenTransactionOwner(group_id, table_name)) |lease| return lease,
            else => {},
        };
        return self.acquire(group_id, table_name);
    }

    fn txnBeginGroupLocal(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        txn_id: db_types.TxnId,
        begin_timestamp: u64,
        topology_epoch: u64,
        retain_terminal: bool,
        participants: []const []const u8,
    ) !?void {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        try self.applyTransactionGroupLocal(alloc, group_id, table_name, .{
            .transaction = .{ .begin = .{
                .txn_id = txn_id,
                .begin_timestamp = begin_timestamp,
                .created_at_ns = platform_time.realtimeNs(),
                .topology_epoch = topology_epoch,
                .retain_terminal = retain_terminal,
                .participants = participants,
            } },
        });
        return {};
    }

    fn txnBeginGroupLocalWithPreDecisionContext(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        txn_id: db_types.TxnId,
        begin_timestamp: u64,
        topology_epoch: u64,
        retain_terminal: bool,
        participants: []const []const u8,
        context: @import("antfly_local_sources").api_distributed_txn_contract.PreDecisionContext,
    ) !?void {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        const active: request_operation.RequestContext = .{ .deadline_ns = context.deadline_ns, .deadline_io = context.deadline_io, .cancellation = context.cancellation };
        try active.ensureActive();
        if (context.restore_staging_scope == null and context.restore_staging_plan_id != null) return error.RestoreStagingScopeChanged;
        try self.applyTransactionGroupLocalWithContext(alloc, group_id, table_name, .{
            .restore_staging_scope = context.restore_staging_scope,
            .restore_staging_plan_id = context.restore_staging_plan_id,
            .transaction = .{ .begin = .{
                .txn_id = txn_id,
                .begin_timestamp = begin_timestamp,
                .created_at_ns = platform_time.realtimeNs(),
                .topology_epoch = topology_epoch,
                .retain_terminal = retain_terminal,
                .participants = participants,
            } },
        }, active);
        return {};
    }

    fn txnPrepareGroupLocal(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        txn_id: db_types.TxnId,
        topology_epoch: u64,
        req: db_types.TransactionIntentRequest,
    ) !?void {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        comptime std.debug.assert(@sizeOf(db_types.TransactionWrite) == @sizeOf(db_types.BatchWrite));
        if (req.relational_index_maintenance) |command| if (command.owner_group_id != group_id) return error.PreparedGenerationChanged;
        comptime std.debug.assert(@alignOf(db_types.TransactionWrite) == @alignOf(db_types.BatchWrite));
        const writes: []const db_types.BatchWrite = @ptrCast(req.writes);
        try self.applyTransactionGroupLocal(alloc, group_id, table_name, .{
            .row_policy_principal_proof = req.row_policy_principal_proof,
            .row_policy_database = req.row_policy_database,
            .row_policy_admitted_at_seconds = req.row_policy_admitted_at_seconds,
            .normalized_graph_rows = req.normalized_graph_rows,
            .commit_requires = req.commit_requires,
            .prepared_enrichments_json = req.prepared_enrichments_json,
            .writes = writes,
            .deletes = req.deletes,
            .transforms = req.transforms,
            .graph_writes = req.graph_writes,
            .graph_deletes = req.graph_deletes,
            .predicates = req.predicates,
            .integrity = req.integrity,
            .integrity_commands = req.integrity_commands,
            .range_guards = req.range_guards,
            .schema_version = req.schema_version,
            .relational_schema_version = req.relational_schema_version,
            .relational_integrity_generation_set = req.relational_integrity_generation_set,
            .relational_repair = req.relational_repair,
            .relational_activation = req.relational_activation,
            .relational_retirement = req.relational_retirement,
            .relational_index_maintenance = req.relational_index_maintenance,
            .restore_staging_scope = req.restore_staging_scope,
            .restore_staging_plan_id = req.restore_staging_plan_id,
            .transaction = .{ .prepare = .{
                .txn_id = txn_id,
                .topology_epoch = topology_epoch,
            } },
        });
        return {};
    }

    fn txnResolveGroupLocal(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        txn_id: db_types.TxnId,
        status: db_types.TxnStatus,
        commit_version: u64,
        _: u64,
        sync_level: db_types.SyncLevel,
    ) !?void {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        try self.applyTransactionGroupLocal(alloc, group_id, table_name, .{
            .sync_level = sync_level,
            .transaction = .{ .resolve = .{
                .txn_id = txn_id,
                .status = status,
                .commit_version = commit_version,
            } },
        });
        return {};
    }

    fn txnStatusGroupLocal(
        ptr: *anyopaque,
        _: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        txn_id: db_types.TxnId,
    ) !?db_types.TxnStatus {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        var lease = (try self.acquireHiddenTransactionOwner(group_id, table_name)) orelse try self.acquire(group_id, table_name);
        defer lease.deinit();
        return switch (try lease.owner().transactionStatus(table_name, txn_id)) {
            .pending => .pending,
            .committed => .committed,
            .aborted => .aborted,
        };
    }

    fn txnStatusGroupLocalWithRequest(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        req: @import("antfly_local_sources").api_distributed_txn_contract.TxnStatusRequest,
        context: request_operation.RequestContext,
    ) !?db_types.TxnStatus {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        const scope = req.restore_staging_scope orelse return error.RestoreStagingScopeChanged;
        var descriptor = try self.resolveRestoreDescriptor(alloc, group_id, table_name, scope, req.restore_staging_plan_id, .resolve, context);
        defer descriptor.deinit(alloc);
        // A coordinator may recover a durable decision after publication or
        // cancellation, but it must never turn an uncertain read into an abort.
        try feature_reads.FeatureReads.init(self.read_safety_barrier).prepareLookupWithConsistency(group_id, "", .{
            .execution_deadline_ns = context.deadline_ns,
            .execution_io = context.deadline_io,
            .cancellation = context.cancellation,
        }, .read_index);
        const path = try std.fmt.allocPrint(alloc, "{s}/group-{d}/table-db", .{ self.replica_root_dir, group_id });
        defer alloc.free(path);
        var lease = try self.acquireDescriptorWithMode(group_id, table_name, path, descriptor.view(), false, .resident, .{ .execution_deadline_ns = context.deadline_ns, .execution_io = context.deadline_io, .cancellation = context.cancellation });
        defer lease.deinit();
        try context.ensureActive();
        return switch (try lease.owner().transactionStatus(table_name, req.txn_id)) {
            .pending => .pending,
            .committed => .committed,
            .aborted => .aborted,
        };
    }

    fn txnAcknowledgeGroupLocal(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        txn_id: db_types.TxnId,
        participant: []const u8,
    ) !?void {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        try self.applyTransactionGroupLocal(alloc, group_id, table_name, .{
            .transaction = .{ .acknowledge = .{
                .txn_id = txn_id,
                .participant = participant,
            } },
        });
        return {};
    }

    fn beginBulkIngestGroupLocal(
        ptr: *anyopaque,
        group_id: u64,
        table_name: []const u8,
    ) !?void {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        var lease = try self.acquire(group_id, table_name);
        defer lease.deinit();
        try lease.owner().beginBulkIngest(table_name);
        lease.entry.bulk_ingest_active.store(true, .release);
        return {};
    }

    const BulkFinishCallbacks = struct {
        options: backend_types.BulkIngestFinishOptions,
        error_relay: kernel_error_identity.CallbackErrorRelay = .{},

        fn progress(
            ctx: ?*anyopaque,
            value: *const abi.BulkProgress,
        ) callconv(.c) void {
            const self: *@This() = @ptrCast(@alignCast(ctx.?));
            const callback = self.options.progress_fn orelse return;
            callback(self.options.progress_ctx.?, .{
                .phase = switch (value.phase) {
                    .begin => .begin,
                    .split => .split,
                    .publish => .publish,
                    .complete => .complete,
                },
                .publish_window = value.publish_window,
                .split_steps = value.split_steps,
                .deferred_leaf_splits = value.deferred_leaf_splits,
                .elapsed_ns = value.elapsed_ns,
            });
        }

        fn admission(ctx: ?*anyopaque) callconv(.c) abi.Status {
            const self: *@This() = @ptrCast(@alignCast(ctx.?));
            self.options.checkAdmission() catch |err| return self.error_relay.capture(err);
            return .ok;
        }
    };

    pub fn validateBulkCallbackIdentityForTest() !void {
        const Admission = struct {
            fn fail(_: *anyopaque) !void {
                return error.TestBulkAdmissionIdentity;
            }
        };
        var admission_context: u8 = 0;
        var callbacks = BulkFinishCallbacks{ .options = .{
            .admission_ctx = &admission_context,
            .admission_fn = Admission.fail,
        } };
        const callback_status = BulkFinishCallbacks.admission(&callbacks);

        // Model the real provider adapter: callback status becomes a Zig
        // error inside storage, then becomes a status again at the exported
        // operation boundary. The consumer relay must still win.
        const provider_status = blk: {
            kernel_error_identity.statusToError(callback_status) catch |err| {
                break :blk kernel_error_identity.statusFromError(err);
            };
            break :blk abi.Status.ok;
        };
        try std.testing.expectEqual(abi.Status.storage_kernel_callback_failed, provider_status);
        try std.testing.expectError(
            error.TestBulkAdmissionIdentity,
            callbacks.error_relay.finish(provider_status),
        );
    }

    fn finishBulkIngestGroupLocal(
        ptr: *anyopaque,
        group_id: u64,
        table_name: []const u8,
        options: backend_types.BulkIngestFinishOptions,
    ) !?void {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        var lease = try self.acquire(group_id, table_name);
        defer lease.deinit();
        var callbacks = BulkFinishCallbacks{ .options = options };
        const request = abi.BulkFinishRequest{
            .compact = @intFromBool(options.compact),
            .flush = @intFromBool(options.flush),
            .has_max_deferred_l0_runs = @intFromBool(options.max_deferred_l0_runs != null),
            .has_max_foreground_compaction_input_bytes = @intFromBool(options.max_foreground_compaction_input_bytes != null),
            .has_max_foreground_compaction_ns = @intFromBool(options.max_foreground_compaction_ns != null),
            .has_max_deferred_hbc_leaf_splits_per_publish = @intFromBool(options.max_deferred_hbc_leaf_splits_per_publish != null),
            .has_max_deferred_hbc_leaf_split_members_per_publish = @intFromBool(options.max_deferred_hbc_leaf_split_members_per_publish != null),
            .has_bulk_rebuild_hbc_leaf_min_members = @intFromBool(options.bulk_rebuild_hbc_leaf_min_members != null),
            .table_name = .fromSlice(table_name),
            .max_deferred_l0_runs = @intCast(options.max_deferred_l0_runs orelse 0),
            .max_foreground_compaction_steps = @intCast(options.max_foreground_compaction_steps),
            .max_foreground_compaction_input_bytes = options.max_foreground_compaction_input_bytes orelse 0,
            .max_foreground_compaction_ns = options.max_foreground_compaction_ns orelse 0,
            .max_deferred_hbc_leaf_splits_per_publish = @intCast(options.max_deferred_hbc_leaf_splits_per_publish orelse 0),
            .max_deferred_hbc_leaf_split_members_per_publish = @intCast(options.max_deferred_hbc_leaf_split_members_per_publish orelse 0),
            .bulk_rebuild_hbc_leaf_min_members = @intCast(options.bulk_rebuild_hbc_leaf_min_members orelse 0),
            .callback_ctx = &callbacks,
            .progress_fn = if (options.progress_fn != null and options.progress_ctx != null)
                BulkFinishCallbacks.progress
            else
                null,
            .admission_fn = if (options.admission_fn != null and options.admission_ctx != null)
                BulkFinishCallbacks.admission
            else
                null,
        };
        const status = lease.owner().finishBulkIngestStatus(&request);
        try callbacks.error_relay.finish(status);
        lease.entry.bulk_ingest_active.store(false, .release);
        return {};
    }

    fn abortBulkIngestGroupLocal(
        ptr: *anyopaque,
        group_id: u64,
        table_name: []const u8,
    ) void {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        var lease = self.acquire(group_id, table_name) catch |err| {
            std.log.warn("storage owner bulk abort acquire failed table={s} group_id={d} err={s}", .{
                table_name,
                group_id,
                @errorName(err),
            });
            return;
        };
        defer lease.deinit();
        lease.owner().abortBulkIngest(table_name) catch |err| {
            std.log.warn("storage owner bulk abort failed table={s} group_id={d} err={s}", .{
                table_name,
                group_id,
                @errorName(err),
            });
            return;
        };
        lease.entry.bulk_ingest_active.store(false, .release);
    }

    fn localRuntimeStatuses(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        table_name: []const u8,
    ) !?runtime_status.LocalTableRuntimeStatuses {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        const group_ids = try table_catalog.resolveGroupsForSpan(
            alloc,
            self.catalog,
            table_name,
            "",
            "",
        );
        defer alloc.free(group_ids);
        if (group_ids.len == 0) return null;

        var items = std.ArrayListUnmanaged(runtime_status.LocalTableRuntimeStatus).empty;
        errdefer {
            for (items.items) |*item| item.deinit(alloc);
            items.deinit(alloc);
        }
        for (group_ids) |group_id| {
            // Each group is an independent best-effort observation. One cold
            // or busy owner must not discard facts sampled from its siblings.
            var status = (localRuntimeStatusGroupLocal(self, alloc, group_id, table_name) catch |err| switch (err) {
                error.StorageBusy, error.StorageReadTemporarilyUnavailable => continue,
                else => return err,
            }) orelse continue;
            errdefer status.deinit(alloc);
            try items.append(alloc, status);
        }
        if (items.items.len == 0) {
            items.deinit(alloc);
            return null;
        }
        return .{ .items = try items.toOwnedSlice(alloc) };
    }

    fn localRuntimeStatusGroupLocal(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
    ) !?runtime_status.LocalTableRuntimeStatus {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        // Historical owners can retain obsolete runtime catalogs even when
        // producer outputs are durable. Observe only the current descriptor;
        // a cold status read preserves physical identity and completion proofs.
        var lease = (try self.acquireResidentObservation(group_id, table_name)) orelse return null;
        defer lease.deinit();
        var response = try lease.owner().runtimeStatusJson(table_name);
        defer response.deinit();
        var parsed = try std.json.parseFromSlice(
            runtime_status.LocalTableRuntimeStatus,
            alloc,
            response.bytes(),
            .{},
        );
        defer parsed.deinit();
        var observed = try parsed.value.clone(alloc);
        observed.group_id = group_id;
        observed.metadata.lsm_root_generation = lease.entry.generation;
        return observed;
    }

    const ObservationCancellationDispatch = struct {
        token: db_types.CancellationToken,

        fn requested(ptr: ?*anyopaque) callconv(.c) u8 {
            const self: *const ObservationCancellationDispatch = @ptrCast(@alignCast(ptr orelse return 0));
            return @intFromBool(self.token.isCancelled());
        }
    };

    fn observedDynamicFieldCapabilitySets(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        table_name: []const u8,
        observation: table_reads.DynamicFieldObservationQuery,
    ) !?[]table_reads.ObservedDynamicFieldCapabilitySet {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        const group_ids = try table_catalog.resolveGroupsForSpan(
            alloc,
            self.catalog,
            table_name,
            "",
            "",
        );
        defer alloc.free(group_ids);
        if (group_ids.len == 0) return null;

        const request_json = try table_reads.encodeStorageKernelDynamicFieldObservationRequest(alloc, observation);
        defer alloc.free(request_json);
        var cancellation = ObservationCancellationDispatch{
            .token = observation.cancellation orelse .none,
        };
        var merged = std.ArrayListUnmanaged(table_reads.ObservedDynamicFieldCapabilitySet).empty;
        errdefer {
            for (merged.items) |*set| set.deinit(alloc);
            merged.deinit(alloc);
        }

        for (group_ids) |group_id| {
            // Observation is best effort and must not map a cold text index.
            // Query admission owns the warm-and-retry protocol and installs a
            // resident owner whose validated coverage remains visible to the
            // subsequent status read.
            var lease = (try self.acquireIfPresent(group_id, table_name)) orelse
                return error.StorageReadTemporarilyUnavailable;
            defer lease.deinit();
            var response = try lease.owner().observedDynamicFieldCapabilitySetsJson(
                table_name,
                request_json,
                observation.execution_deadline_ns,
                if (observation.cancellation != null) @ptrCast(&cancellation) else null,
                if (observation.cancellation != null) ObservationCancellationDispatch.requested else null,
            );
            defer response.deinit();
            var parsed = try std.json.parseFromSlice(
                []table_reads.ObservedDynamicFieldCapabilitySet,
                alloc,
                response.bytes(),
                .{},
            );
            defer parsed.deinit();
            for (parsed.value) |set| try table_reads.mergeObservedDynamicFieldCapabilitySet(alloc, &merged, set);
        }
        return try merged.toOwnedSlice(alloc);
    }

    fn textMemoryAttributionStatsBestEffort(
        ptr: *anyopaque,
    ) text_memory.TextMemoryAttributionStats {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        const limit = self.maintenanceEntryLimit(true) orelse return .{};
        var cursor: usize = 0;
        var result: text_memory.TextMemoryAttributionStats = .{};
        while (self.nextMaintenanceLease(&cursor, limit, true, false)) |borrowed| {
            var lease = borrowed;
            defer lease.deinit();
            var response = lease.owner().textMemoryJson(lease.entry.table_name) catch continue;
            defer response.deinit();
            var parsed = std.json.parseFromSlice(
                text_memory.TextMemoryAttributionStats,
                self.alloc,
                response.bytes(),
                .{},
            ) catch continue;
            defer parsed.deinit();
            result.accumulate(parsed.value);
        }
        return result;
    }

    fn graphMetricMaintenanceGroupLocal(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        body: []const u8,
    ) !?[]u8 {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        var lease = try self.acquire(group_id, table_name);
        defer lease.deinit();
        var response = try lease.owner().graphMetricMaintenanceJson(table_name, body);
        defer response.deinit();
        return try alloc.dupe(u8, response.bytes());
    }

    fn resolverOperationGroupLocal(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        body: []const u8,
    ) !?[]u8 {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        var lease = try self.acquire(group_id, table_name);
        defer lease.deinit();
        var response = try lease.owner().resolverOperationJson(table_name, body);
        defer response.deinit();
        return try alloc.dupe(u8, response.bytes());
    }

    fn textStatsGroupLocal(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        body: []const u8,
    ) !?query_response.QueryResponse {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        var lease = try self.acquireWithControls(group_id, table_name, .{ .recovery = .reuse_warm });
        defer lease.deinit();
        var response = try lease.owner().textStatsJson(table_name, body);
        defer response.deinit();
        return .{ .json = try alloc.dupe(u8, response.bytes()) };
    }

    fn algebraicPartialsGroupLocal(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        body: []const u8,
    ) !?query_response.QueryResponse {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        var lease = try self.acquireWithControls(group_id, table_name, .{ .recovery = .reuse_warm });
        defer lease.deinit();
        var response = try lease.owner().algebraicPartialsJson(table_name, body);
        defer response.deinit();
        return .{ .json = try alloc.dupe(u8, response.bytes()) };
    }

    fn graphExpandGroupLocal(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        req: distributed_graph.GraphExpandRequest,
        consistency: read_gate.ReadConsistency,
    ) !?distributed_graph.GraphExpandResponse {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        try table_catalog.validateTopologyEpoch(alloc, self.catalog, table_name, req.topology_epoch);
        var controlled = req;
        controlled.topology_epoch = 0;
        controlled.execution_deadline_ns = req.execution_deadline_ns orelse distributed_graph.executionDeadlineFromTimeoutMs(req.timeout_ms);
        try self.prepareGraphExpandRead(alloc, group_id, controlled, consistency);
        const request_json = try distributed_graph.encodeGraphExpandRequest(alloc, controlled);
        defer alloc.free(request_json);
        var lease = try self.acquireWithControls(group_id, table_name, .forAuxiliaryRead(controlled));
        defer lease.deinit();
        var cancellation = req.cancellation;
        var response = try lease.owner().graphExpandJson(
            table_name,
            request_json,
            controlled.execution_deadline_ns,
            if (cancellation != null) @ptrCast(&cancellation.?) else null,
            if (cancellation != null) cancellationTokenRequested else null,
        );
        defer response.deinit();
        return try distributed_graph.parseGraphExpandResponse(alloc, response.bytes());
    }

    fn graphHydrateGroupLocal(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        req: distributed_graph.GraphHydrateRequest,
        consistency: read_gate.ReadConsistency,
    ) !?distributed_graph.GraphHydrateResponse {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        try table_catalog.validateTopologyEpoch(alloc, self.catalog, table_name, req.topology_epoch);
        var controlled = req;
        controlled.topology_epoch = 0;
        controlled.execution_deadline_ns = req.execution_deadline_ns orelse distributed_graph.executionDeadlineFromTimeoutMs(req.timeout_ms);
        try self.prepareQueryRead(group_id, table_reads.graphHydrateSearchRequest(controlled), consistency);
        const request_json = try distributed_graph.encodeGraphHydrateRequest(alloc, controlled);
        defer alloc.free(request_json);
        var lease = try self.acquireWithControls(group_id, table_name, .forAuxiliaryRead(controlled));
        defer lease.deinit();
        var cancellation = req.cancellation;
        var response = try lease.owner().graphHydrateJson(
            table_name,
            request_json,
            controlled.execution_deadline_ns,
            if (cancellation != null) @ptrCast(&cancellation.?) else null,
            if (cancellation != null) cancellationTokenRequested else null,
        );
        defer response.deinit();
        return try distributed_graph.parseGraphHydrateResponse(alloc, response.bytes());
    }

    fn graphEdgesGroupLocal(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        req: distributed_graph.GraphEdgesRequest,
        consistency: read_gate.ReadConsistency,
    ) !?distributed_graph.GraphEdgesResponse {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        try table_catalog.validateTopologyEpoch(alloc, self.catalog, table_name, req.topology_epoch);
        var controlled = req;
        controlled.topology_epoch = 0;
        controlled.execution_deadline_ns = req.execution_deadline_ns orelse distributed_graph.executionDeadlineFromTimeoutMs(req.timeout_ms);
        try self.prepareLookupRead(group_id, req.key, .{}, consistency);
        const request_json = try distributed_graph.encodeGraphEdgesRequest(alloc, controlled);
        defer alloc.free(request_json);
        var lease = try self.acquireWithControls(group_id, table_name, .forAuxiliaryRead(controlled));
        defer lease.deinit();
        var cancellation = req.cancellation;
        var response = try lease.owner().graphEdgesJson(
            table_name,
            request_json,
            controlled.execution_deadline_ns,
            if (cancellation != null) @ptrCast(&cancellation.?) else null,
            if (cancellation != null) cancellationTokenRequested else null,
        );
        defer response.deinit();
        return try distributed_graph.parseGraphEdgesResponse(alloc, response.bytes());
    }

    fn cancellationTokenRequested(ctx: ?*anyopaque) callconv(.c) u8 {
        const token: *const db_types.CancellationToken = @ptrCast(@alignCast(ctx orelse return 0));
        return @intFromBool(token.isCancelled());
    }

    fn queryGroupLocal(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        req: db_types.SearchRequest,
        consistency: read_gate.ReadConsistency,
    ) !?query_response.QueryResponse {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        var response = try self.executeQuery(alloc, group_id, table_name, req, consistency, false);
        defer response.deinit();
        return .{
            .json = try alloc.dupe(u8, response.bytes()),
            .identity_read_generation = response.identityReadGeneration(),
        };
    }

    fn searchResultGroupLocal(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
        req: db_types.SearchRequest,
        consistency: read_gate.ReadConsistency,
    ) !?db_types.SearchResult {
        const self: *ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
        // This is a raw shard phase. The coordinator owns its aggregation;
        // queryGroupLocal instead requests a complete local response.
        var response = try self.executeQuery(alloc, group_id, table_name, req, consistency, true);
        defer response.deinit();
        var result = try table_reads.parseStorageKernelSearchResult(alloc, response.bytes());
        errdefer result.deinit();
        try table_reads.restoreDocumentAuthority(alloc, alloc, group_id, req.document_authority_mode, &result);
        db_types.ProjectedAncestors.markWorkerOutput(req, result.hits);
        result.identity_read_generation = response.identityReadGeneration();
        if (req.identity_read_generation) |expected| {
            if (result.identity_read_generation != expected)
                return error.IdentityReadGenerationChanged;
        }
        return result;
    }
};

test "compiled owner coordinated ttl admission preserves exact observations and pressure" {
    const ttl = @import("../storage/server_coordinated_ttl.zig");
    const Fake = struct {
        calls: usize = 0,
        pressure: bool = false,
        fn enqueue(ptr: *anyopaque, request: ttl.Request) !u32 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (self.pressure) return error.CoordinatedTtlBackpressure;
            try std.testing.expectEqual(@as(u64, 17), request.table_id);
            try std.testing.expectEqual(@as(u64, 23), request.group_id);
            try std.testing.expectEqual(@as(u32, 3), request.schema_version);
            try std.testing.expectEqualStrings("expires", request.ttl_field);
            try std.testing.expectEqual(@as(usize, 1), request.candidates.len);
            try std.testing.expectEqualStrings("\x00\xffkey", request.candidates[0].key);
            try std.testing.expectEqual(@as(u64, 99), request.candidates[0].row_version);
            try std.testing.expectEqual(@as(u64, 44), request.candidates[0].ttl_timestamp_ns);
            try std.testing.expectEqual(@as([32]u8, @splat(0xa7)), request.candidates[0].expected_content_digest);
            self.calls += 1;
            return 0;
        }
    };
    var fake = Fake{};
    var source: ProvisionedKernelOwnerSource = undefined;
    source.coordinated_ttl = .{ .ptr = &fake, .expire_fn = Fake.enqueue };
    const candidates = [_]abi.CoordinatedTtlCandidate{.{ .key = .fromSlice("\x00\xffkey"), .row_version = 99, .ttl_timestamp_ns = 44, .expected_content_digest = @splat(0xa7) }};
    var request = abi.CoordinatedTtlRequest{ .table_id = 17, .group_id = 23, .schema_version = 3, .ttl_duration_ns = 100, .ttl_field = .fromSlice("expires"), .observed_at_unix_ns = 200, .grace_period_ns = 1, .candidates = &candidates, .candidate_count = 1 };
    try std.testing.expectEqual(@as(u8, 0), ProvisionedKernelOwnerSource.enqueueCoordinatedTtl(&source, &request));
    fake.pressure = true;
    try std.testing.expectEqual(@as(u8, 1), ProvisionedKernelOwnerSource.enqueueCoordinatedTtl(&source, &request));
    fake.pressure = false;
    request.candidate_count = abi.coordinated_ttl_page_capacity + 1;
    try std.testing.expectEqual(@as(u8, 1), ProvisionedKernelOwnerSource.enqueueCoordinatedTtl(&source, &request));
    request.candidate_count = 1;
    request.candidates = null;
    try std.testing.expectEqual(@as(u8, 1), ProvisionedKernelOwnerSource.enqueueCoordinatedTtl(&source, &request));
    try std.testing.expectEqual(@as(usize, 1), fake.calls);
}

test "storage owner quiesce drains leases and promotion callbacks before context destruction" {
    const alloc = std.testing.allocator;
    var directory = try @import("antfly_local_sources").common_test_directory.TestDirectory.init("owner-quiesce");
    defer directory.cleanup();
    const path = std.mem.span(directory.path().ptr);
    var source = ProvisionedKernelOwnerSource.init(alloc, path, table_catalog.emptyCatalogSource(), read_gate.unavailableReadSafetyBarrier());
    defer source.deinit();
    const Callback = struct {
        entered: std.atomic.Value(bool) = .init(false),
        released: std.atomic.Value(bool) = .init(false),
        fn isLeader(ptr: *anyopaque, _: u64) bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.entered.store(true, .release);
            while (!self.released.load(.acquire)) std.testing.io.sleep(.fromMilliseconds(1), .awake) catch {};
            return false;
        }
    };
    var callback = Callback{};
    // Release on any failed assertion before source.deinit joins the worker.
    defer callback.released.store(true, .release);
    _ = source.withRuntimeHooks(null, null, .{ .ptr = &callback, .vtable = &.{ .is_local_leader = Callback.isLeader } });
    const descriptor = descriptor_contract.Descriptor{
        .lsm_root_generation = 0,
        .identity = .{ .table_id = 7, .shard_id = 7001, .range_id = 7001 },
        .indexes_json =
        \\{"relations_graph":{"type":"graph","source":{"artifact":"relations_v1","path":"$.relations[*]","format":"extraction_relation"},"artifact":{"name":"relations_v1","kind":"asset","source":{"type":"field","value":"relations"},"content_type":"application/json"},"resolvers":[{"name":"kg","table":"entities","source_artifact":"relations_v1","resolution_artifact":"resolution_v1","key_template":"{{ lower _entity.label }}/{{ slug _entity.text }}","config_generation":1,"_antfly_destination_authorization_v1":{"principal":"service:auth-disabled","signature":"auth-disabled","destinations":["entities"]}}]}}
        ,
    };
    var lease = try source.acquireDescriptor(7001, "docs", path, descriptor);
    var lease_active = true;
    defer if (lease_active) lease.deinit();
    errdefer callback.released.store(true, .release);
    var response = try lease.owner().batchJson("docs",
        \\{"inserts":{"a":{"relations":{"entities":[{"id":"e0","label":"person","text":"Ada"}]}}},"sync_level":"write"}
    );
    response.deinit();
    const deadline = platform_time.monotonicNs() + 5 * std.time.ns_per_s;
    while (!callback.entered.load(.acquire)) {
        if (platform_time.monotonicNs() >= deadline) return error.PromotionCallbackDidNotStart;
        try std.testing.io.sleep(.fromMilliseconds(1), .awake);
    }
    const Shutdown = struct {
        source: *ProvisionedKernelOwnerSource,
        done: std.atomic.Value(bool) = .init(false),
        err: ?anyerror = null,
        fn run(self: *@This()) void {
            self.source.quiesce(std.testing.io) catch |err| {
                self.err = err;
            };
            self.done.store(true, .release);
        }
    };
    var shutdown = Shutdown{ .source = &source };
    var shutdown_task = try std.testing.io.concurrent(Shutdown.run, .{&shutdown});
    defer {
        callback.released.store(true, .release);
        if (lease_active) {
            lease.deinit();
            lease_active = false;
        }
        shutdown_task.await(std.testing.io);
    }
    while (true) {
        ProvisionedKernelOwnerSource.lock(&source.mutex);
        const quiescing = source.quiescing;
        source.mutex.unlock();
        if (quiescing) break;
        if (platform_time.monotonicNs() >= deadline) return error.QuiesceDidNotStart;
        try std.testing.io.sleep(.fromMilliseconds(1), .awake);
    }
    try std.testing.expect(!shutdown.done.load(.acquire));
    try std.testing.expectError(error.Canceled, source.acquireDescriptor(7001, "docs", path, descriptor));
    // Closing the last lease must wait for the autonomous callback as well.
    var release_task = try std.testing.io.concurrent(ProvisionedKernelOwnerSource.Lease.deinit, .{&lease});
    lease_active = false;
    defer {
        callback.released.store(true, .release);
        release_task.await(std.testing.io);
    }
    while (true) {
        ProvisionedKernelOwnerSource.lock(&source.mutex);
        const closing = source.entries.items.len == 1 and source.entries.items[0].closing;
        source.mutex.unlock();
        if (closing) break;
        if (platform_time.monotonicNs() >= deadline) return error.OwnerCloseDidNotStart;
        try std.testing.io.sleep(.fromMilliseconds(1), .awake);
    }
    try std.testing.expect(!shutdown.done.load(.acquire));
    callback.released.store(true, .release);
    while (!shutdown.done.load(.acquire)) try std.testing.io.sleep(.fromMilliseconds(1), .awake);
    if (shutdown.err) |err| return err;
    try std.testing.expectEqual(@as(usize, 0), source.ownerCountForTest());
    try source.quiesce(std.testing.io);
    try std.testing.expectError(error.Canceled, source.acquireDescriptor(7001, "docs", path, descriptor));
}

// Direct owner fixtures stand in for the Raft progress driver. Retry only an
// exact committed term/index after definitive admission refusal; uncertain
// mutation outcomes are never replayed here.
fn applyCommittedForTest(source: *ProvisionedKernelOwnerSource, alloc: std.mem.Allocator, group_id: u64, table_name: []const u8, descriptor: descriptor_contract.Descriptor, req: db_types.BatchRequest, term: u64, index: u64) !void {
    const deadline = platform_time.monotonicNs() + 5 * std.time.ns_per_s;
    while (true) {
        source.applyPreparedReplicatedBatchGroupLocalAtRaftEntry(alloc, group_id, table_name, descriptor, req, term, index) catch |err| switch (err) {
            error.StorageBusy, error.RaftApplyWriterUnavailable => {
                if (platform_time.monotonicNs() >= deadline) return err;
                try std.testing.io.sleep(.fromMilliseconds(1), .awake);
                continue;
            },
            else => return err,
        };
        return;
    }
}

test "committed owner apply yields admission conflicts and retries the exact entry once" {
    const alloc = std.testing.allocator;
    const Source = ProvisionedKernelOwnerSource;
    for ([_]enum { registry, exclusive, publication }{ .registry, .exclusive, .publication }) |history| {
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();
        const root = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}", .{tmp.sub_path});
        defer alloc.free(root);
        const path = try std.fmt.allocPrint(alloc, "{s}/group-1/table-db", .{root});
        defer alloc.free(path);
        var source = Source.init(alloc, root, table_catalog.emptyCatalogSource(), read_gate.alreadyReadSafeBarrier());
        defer source.deinit();
        const descriptor: descriptor_contract.Descriptor = .{
            .lsm_root_generation = table_reads.backend_current_root_generation,
            .identity = .{ .table_id = 1, .shard_id = 1, .range_id = 1 },
        };
        try applyCommittedForTest(&source, alloc, 1, "docs", descriptor, .{
            .writes = &.{.{ .key = "doc:counter", .value = "{\"count\":0}" }},
        }, 1, 1);
        const increment: db_types.BatchRequest = .{ .transforms = &.{.{
            .key = "doc:counter",
            .operations = &.{.{ .op = .inc, .path = "count", .value_json = "1" }},
        }} };
        {
            var exclusive: ?Source.Lease = null;
            var publication: ?*Source.PendingPublication = null;
            switch (history) {
                .registry => Source.lock(&source.mutex),
                .exclusive => exclusive = try source.acquireDescriptorExclusive(1, "docs", path, descriptor, .resident),
                .publication => publication = try source.registerPublication(1, "docs"),
            }
            defer switch (history) {
                .registry => source.mutex.unlock(),
                .exclusive => exclusive.?.deinit(),
                .publication => Source.endPublication(&source, publication.?),
            };
            const started = platform_time.monotonicNs();
            try std.testing.expectError(
                if (history == .publication) error.StorageReadTemporarilyUnavailable else error.StorageBusy,
                source.applyPreparedReplicatedBatchGroupLocalAtRaftEntry(alloc, 1, "docs", descriptor, increment, 1, 2),
            );
            // The gate stays held by this test. Waiting for the five-second
            // foreground admission timeout would strand the Raft progress lane.
            try std.testing.expect(platform_time.monotonicNs() - started < std.time.ns_per_s);
        }
        // Publication may first retire the old owner. Bounded progress retries
        // reopen it without abandoning the original term/index identity.
        for (0..4) |_| {
            applyCommittedForTest(&source, alloc, 1, "docs", descriptor, increment, 1, 2) catch |err| switch (err) {
                error.StorageBusy => continue,
                else => return err,
            };
            break;
        } else return error.TestOwnerAdmissionDidNotRecover;
        try applyCommittedForTest(&source, alloc, 1, "docs", descriptor, increment, 1, 2);
        var reader = try source.acquireDescriptor(1, "docs", path, descriptor);
        defer reader.deinit();
        var value = try reader.owner().lookupJson("docs", "{\"key\":\"doc:counter\",\"include_all_fields\":true}");
        defer value.deinit();
        try std.testing.expect(std.mem.indexOf(u8, value.bytes(), "\"count\":1") != null);
    }
}

test "committed owner apply never opens or closes storage under the raft apply lock" {
    const alloc = std.testing.allocator;
    const Source = ProvisionedKernelOwnerSource;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}", .{tmp.sub_path});
    defer alloc.free(root);
    const path = try std.fmt.allocPrint(alloc, "{s}/group-1/table-db", .{root});
    defer alloc.free(path);
    var source = Source.init(alloc, root, table_catalog.emptyCatalogSource(), read_gate.alreadyReadSafeBarrier());
    defer source.deinit();
    const Gate = struct {
        io: std.Io,
        mode: std.atomic.Value(u8) = .init(0),
        cold_entered: std.Io.Event = .unset,
        cold_release: std.Io.Event = .unset,
        close_entered: std.Io.Event = .unset,
        close_release: std.Io.Event = .unset,
        raft_mutex: std.atomic.Mutex = .unlocked,

        fn beforeOpen(ptr: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (self.mode.load(.acquire) != 0) return;
            self.cold_entered.set(self.io);
            self.cold_release.waitUncancelable(self.io);
        }

        fn beforeClose(ptr: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (self.mode.load(.acquire) != 1) return;
            self.close_entered.set(self.io);
            self.close_release.waitUncancelable(self.io);
            // A recovery worker may propose through this mutex while owner
            // close joins it. The control executor can wait; Raft apply cannot.
            platform_sync.lockYielding(&self.raft_mutex);
            self.raft_mutex.unlock();
        }

        fn applyCommitted(self: *@This(), owner_source: *Source, descriptor: descriptor_contract.Descriptor, batch: db_types.BatchRequest, index: u64) !void {
            const deadline = platform_time.monotonicNs() + 5 * std.time.ns_per_s;
            while (true) {
                owner_source.applyPreparedReplicatedBatchGroupLocalAtRaftEntry(std.testing.allocator, 1, "docs", descriptor, batch, 1, index) catch |err| switch (err) {
                    error.RaftApplyWriterUnavailable => {
                        if (platform_time.monotonicNs() >= deadline) return error.TestOwnerDidNotAdmit;
                        try self.io.sleep(.fromMilliseconds(1), .awake);
                        continue;
                    },
                    else => return err,
                };
                return;
            }
        }
    };
    var gate = Gate{ .io = io };
    defer {
        gate.cold_release.set(io);
        gate.close_release.set(io);
    }
    source.test_apply_control_hooks = .{ .ptr = &gate, .before_open = Gate.beforeOpen, .before_close = Gate.beforeClose };
    try source.startApplyControl(io);
    const first: descriptor_contract.Descriptor = .{
        .lsm_root_generation = table_reads.backend_current_root_generation,
        .identity = .{ .table_id = 1, .shard_id = 1, .range_id = 1 },
        .indexes_json = "{\"_index_alias_epoch\":\"restore-epoch\"}",
        .schema_json = "{\"version\":0}",
    };
    const second: descriptor_contract.Descriptor = .{
        .lsm_root_generation = first.lsm_root_generation,
        .identity = first.identity,
        .schema_json = "{\"version\":1}",
    };
    const first_batch: db_types.BatchRequest = .{ .writes = &.{.{ .key = "doc:a", .value = "{\"count\":0}" }} };
    const second_batch: db_types.BatchRequest = .{ .transforms = &.{.{
        .key = "doc:a",
        .operations = &.{.{ .op = .inc, .path = "count", .value_json = "1" }},
    }} };
    // A bounded admission rejection need not enqueue an open: the registry
    // itself may be busy. Force that history, then retry the same committed
    // entry just as the progress driver does until the control worker enters.
    {
        Source.lock(&source.mutex);
        defer source.mutex.unlock();
        try std.testing.expectError(error.RaftApplyWriterUnavailable, source.applyPreparedReplicatedBatchGroupLocalAtRaftEntry(alloc, 1, "docs", first, first_batch, 1, 1));
        try std.testing.expectEqual(@as(usize, 0), source.apply_control_pending.items.len);
    }
    const cold_deadline = platform_time.monotonicNs() + 5 * std.time.ns_per_s;
    while (!gate.cold_entered.isSet()) {
        try std.testing.expectError(error.RaftApplyWriterUnavailable, source.applyPreparedReplicatedBatchGroupLocalAtRaftEntry(alloc, 1, "docs", first, first_batch, 1, 1));
        if (platform_time.monotonicNs() >= cold_deadline) return error.TestColdOwnerDidNotQueue;
        try io.sleep(.fromMilliseconds(1), .awake);
    }
    // The worker is held before physical open; a repeated committed apply
    // remains a bounded retry and cannot itself open the owner.
    try std.testing.expectError(error.RaftApplyWriterUnavailable, source.applyPreparedReplicatedBatchGroupLocalAtRaftEntry(alloc, 1, "docs", first, first_batch, 1, 1));
    {
        Source.lock(&source.mutex);
        defer source.mutex.unlock();
        const pending = source.apply_control_active orelse return error.TestColdOwnerDidNotQueue;
        try std.testing.expectEqualStrings(first.indexes_json, pending.descriptor.indexes_json);
    }
    try std.testing.expect((try source.physical_catalogs.lookup(1, first.indexes_json)) == null);
    gate.cold_release.set(io);
    const handoff_deadline = platform_time.monotonicNs() + 5 * std.time.ns_per_s;
    while (true) {
        const prepared = blk: {
            Source.lock(&source.mutex);
            defer source.mutex.unlock();
            if (source.apply_control_active != null or source.entries.items.len != 1) break :blk false;
            const entry = source.entries.items[0];
            const pinned = entry.apply_projection orelse return error.TestWarmOwnerDidNotAdmit;
            try std.testing.expect(pinned.matchesRaw(first.indexes_json));
            try std.testing.expectEqualStrings("{}", pinned.bytes);
            try std.testing.expect(entry.apply_handoff_until_ns.load(.acquire) != 0);
            break :blk true;
        };
        if (prepared) break;
        if (platform_time.monotonicNs() >= handoff_deadline) return error.TestWarmOwnerDidNotAdmit;
        try io.sleep(.fromMilliseconds(1), .awake);
    }
    try std.testing.expectError(error.StorageReadTemporarilyUnavailable, source.acquireDescriptorOnce(1, "docs", path, first, .shared, .resident, .{}));
    var replacement = first;
    replacement.lsm_root_generation ^= 1;
    try std.testing.expectError(error.StorageReadTemporarilyUnavailable, source.acquireDescriptorOnce(1, "docs", path, replacement, .shared, .resident, .{}));
    source.physical_catalogs.forget(1);
    try std.testing.expect((try source.physical_catalogs.lookup(1, first.indexes_json)) == null);
    // With the shared cache locked, the committed entry can only use its pin.
    {
        try std.testing.expect(source.physical_catalogs.mutex.tryLock());
        defer source.physical_catalogs.mutex.unlock();
        var fail_encoding = std.testing.FailingAllocator.init(alloc, .{ .fail_index = 0 });
        try std.testing.expectError(error.OutOfMemory, source.applyPreparedReplicatedBatchGroupLocalAtRaftEntry(fail_encoding.allocator(), 1, "docs", first, first_batch, 1, 1));
        Source.lock(&source.mutex);
        const still_reserved = source.entries.items[0].apply_handoff_until_ns.load(.acquire) != 0;
        source.mutex.unlock();
        try std.testing.expect(still_reserved);
        try gate.applyCommitted(&source, first, first_batch, 1);
    }
    {
        Source.lock(&source.mutex);
        defer source.mutex.unlock();
        try std.testing.expectEqual(@as(u64, 0), source.entries.items[0].apply_handoff_until_ns.load(.acquire));
        try std.testing.expect(!source.entries.items[0].retired);
    }

    // A different group's cold open can hold the owner registry while a
    // recovery callback awaits Raft progress. The already-admitted apply
    // lease must be releasable even in that exact lock order.
    const lease_deadline = platform_time.monotonicNs() + 5 * std.time.ns_per_s;
    var warm_lease = while (true) {
        const lease = source.acquireApplyOnly(1, "docs", first) catch |err| {
            try std.testing.expect(err == error.RaftApplyWriterUnavailable);
            if (platform_time.monotonicNs() >= lease_deadline) return error.TestWarmOwnerDidNotAdmit;
            try io.sleep(.fromMilliseconds(1), .awake);
            continue;
        };
        break lease;
    };
    const Release = struct {
        lease: *Source.Lease,
        io: std.Io,
        done: std.Io.Event = .unset,
        fn run(self: *@This()) void {
            self.lease.deinit();
            self.done.set(self.io);
        }
    };
    var release = Release{ .lease = &warm_lease, .io = io };
    Source.lock(&source.mutex);
    var registry_held = true;
    defer if (registry_held) source.mutex.unlock();
    var release_task = try io.concurrent(Release.run, .{&release});
    defer release_task.await(io);
    try release.done.waitTimeout(io, .{ .duration = .{ .raw = .fromSeconds(2), .clock = .awake } });
    source.mutex.unlock();
    registry_held = false;
    gate.mode.store(1, .release);
    const Apply = struct {
        source: *Source,
        descriptor: descriptor_contract.Descriptor,
        batch: db_types.BatchRequest,
        gate: *Gate,
        done: std.Io.Event = .unset,
        failure: ?anyerror = null,
        fn run(self: *@This()) void {
            self.source.applyPreparedReplicatedBatchGroupLocalAtRaftEntry(std.testing.allocator, 1, "docs", self.descriptor, self.batch, 1, 2) catch |err| {
                self.failure = err;
            };
            self.done.set(self.gate.io);
        }
    };
    var apply = Apply{ .source = &source, .descriptor = second, .batch = second_batch, .gate = &gate };
    platform_sync.lockYielding(&gate.raft_mutex);
    var raft_mutex_held = true;
    errdefer if (raft_mutex_held) gate.raft_mutex.unlock();
    var task = try io.concurrent(Apply.run, .{&apply});
    defer {
        if (raft_mutex_held) {
            gate.raft_mutex.unlock();
            raft_mutex_held = false;
        }
        gate.close_release.set(io);
        task.await(io);
    }
    try apply.done.waitTimeout(io, .{ .duration = .{ .raw = .fromSeconds(2), .clock = .awake } });
    try std.testing.expectEqual(@as(?anyerror, error.RaftApplyWriterUnavailable), apply.failure);
    // Retirement admission is also a retry, not proof that this attempt
    // queued the descriptor. Keep Raft's mutex held while advancing the exact
    // entry; physical close still belongs to the independent control worker.
    const close_deadline = platform_time.monotonicNs() + 5 * std.time.ns_per_s;
    while (!gate.close_entered.isSet()) {
        try std.testing.expectError(error.RaftApplyWriterUnavailable, source.applyPreparedReplicatedBatchGroupLocalAtRaftEntry(alloc, 1, "docs", second, second_batch, 1, 2));
        if (platform_time.monotonicNs() >= close_deadline) return error.TestRetiredOwnerDidNotQueue;
        try io.sleep(.fromMilliseconds(1), .awake);
    }
    gate.raft_mutex.unlock();
    raft_mutex_held = false;
    gate.close_release.set(io);
    try gate.applyCommitted(&source, second, second_batch, 2);
    // Idempotency uses the same admission contract: the successful apply wakes
    // release reconciliation, which can briefly contend with this retry.
    try gate.applyCommitted(&source, second, second_batch, 2);
    // The duplicate apply also wakes release reconciliation. This final
    // read is outside the Raft mutex and can wait for registry admission.
    var lease = try source.acquireDescriptorWithMode(1, "docs", path, second, false, .resident, .{ .historical_raft_apply = true });
    defer lease.deinit();
    var value = try lease.owner().lookupJson("docs", "{\"key\":\"doc:a\",\"include_all_fields\":true}");
    defer value.deinit();
    try std.testing.expect(std.mem.indexOf(u8, value.bytes(), "\"count\":1") != null);
}

test "committed owner apply consumes an independently opened owner before delayed control work" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    const Source = ProvisionedKernelOwnerSource;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", alloc);
    defer alloc.free(root);
    const path = try std.fmt.allocPrint(alloc, "{s}/group-1/table-db", .{root});
    defer alloc.free(path);
    var source = Source.init(alloc, root, table_catalog.emptyCatalogSource(), read_gate.alreadyReadSafeBarrier());
    defer source.deinit();
    const Gate = struct {
        io: std.Io,
        entered: std.Io.Event = .unset,
        proceed: std.Io.Event = .unset,
        fn beforeOpen(ptr: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.entered.set(self.io);
            self.proceed.waitUncancelable(self.io);
        }
    };
    var gate = Gate{ .io = io };
    defer gate.proceed.set(io);
    source.test_apply_control_hooks = .{ .ptr = &gate, .before_open = Gate.beforeOpen };
    try source.startApplyControl(io);
    const descriptor: descriptor_contract.Descriptor = .{
        .lsm_root_generation = table_reads.backend_current_root_generation,
        .identity = .{ .table_id = 1, .shard_id = 1, .range_id = 1 },
        .schema_json = "{\"version\":0}",
    };
    const batch: db_types.BatchRequest = .{ .writes = &.{.{ .key = "doc:a", .value = "{}" }} };
    const deadline = platform_time.monotonicNs() + 5 * std.time.ns_per_s;
    while (!gate.entered.isSet()) {
        try std.testing.expectError(error.RaftApplyWriterUnavailable, source.applyPreparedReplicatedBatchGroupLocalAtRaftEntry(alloc, 1, "docs", descriptor, batch, 2, 1));
        if (platform_time.monotonicNs() >= deadline) return error.TestColdOwnerDidNotQueue;
        try io.sleep(.fromMilliseconds(1), .awake);
    }
    var foreground = try source.acquireDescriptorOnce(1, "docs", path, descriptor, .shared, .resident, .{});
    foreground.deinit();
    while (true) {
        source.applyPreparedReplicatedBatchGroupLocalAtRaftEntry(alloc, 1, "docs", descriptor, batch, 2, 1) catch |err| {
            if (err != error.RaftApplyWriterUnavailable) return err;
            if (platform_time.monotonicNs() >= deadline) return error.TestWarmOwnerDidNotAdmit;
            try io.sleep(.fromMilliseconds(1), .awake);
            continue;
        };
        break;
    }
    var successor = descriptor;
    successor.schema_json = "{\"version\":1}";
    while (true) {
        try std.testing.expectError(error.RaftApplyWriterUnavailable, source.applyPreparedReplicatedBatchGroupLocalAtRaftEntry(alloc, 1, "docs", successor, batch, 2, 2));
        const queued = blk: {
            Source.lock(&source.mutex);
            defer source.mutex.unlock();
            try std.testing.expect(source.apply_control_active.?.claimed);
            try std.testing.expectEqual(@as(u64, 0), source.entries.items[0].apply_handoff_until_ns.load(.acquire));
            const request = source.apply_control_requests.get(.{ .group_id = 1, .table_name = "docs" }) orelse break :blk false;
            try std.testing.expectEqual(@as(usize, 1), source.apply_control_pending.items.len);
            try std.testing.expectEqual(request, source.apply_control_pending.items[0]);
            try std.testing.expectEqual(@as(u64, 2), request.entry.?.index);
            break :blk true;
        };
        if (queued) break;
        if (platform_time.monotonicNs() >= deadline) return error.TestSuccessorDidNotQueue;
        try io.sleep(.fromMilliseconds(1), .awake);
    }
    const publication = try source.registerPublication(1, "docs");
    {
        Source.lock(&source.mutex);
        defer source.mutex.unlock();
        try std.testing.expect(source.apply_control_active.?.claimed);
        try std.testing.expectEqual(@as(usize, 0), source.apply_control_pending.items.len);
        try std.testing.expectEqual(@as(u32, 0), source.apply_control_requests.count());
    }
    Source.endPublication(&source, publication);
    gate.proceed.set(io);
    while (true) {
        const done = blk: {
            Source.lock(&source.mutex);
            defer source.mutex.unlock();
            if (source.apply_control_active != null or source.apply_control_pending.items.len != 0) break :blk false;
            try std.testing.expectEqual(@as(u32, 0), source.apply_control_requests.count());
            break :blk true;
        };
        if (done) break;
        if (platform_time.monotonicNs() >= deadline) return error.TestApplyControlDidNotFinish;
        try io.sleep(.fromMilliseconds(1), .awake);
    }
    while (true) {
        source.applyPreparedReplicatedBatchGroupLocalAtRaftEntry(alloc, 1, "docs", successor, batch, 2, 2) catch |err| {
            if (err != error.RaftApplyWriterUnavailable) return err;
            if (platform_time.monotonicNs() >= deadline) return error.TestSuccessorDidNotAdmit;
            try io.sleep(.fromMilliseconds(1), .awake);
            continue;
        };
        break;
    }
    Source.lock(&source.mutex);
    defer source.mutex.unlock();
    try std.testing.expectEqual(@as(u64, 0), source.entries.items[0].apply_handoff_until_ns.load(.acquire));
}

test "committed owner apply reports permanent projection failures for the exact entry" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    const Source = ProvisionedKernelOwnerSource;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", alloc);
    defer alloc.free(root);
    var source = Source.init(alloc, root, table_catalog.emptyCatalogSource(), read_gate.alreadyReadSafeBarrier());
    defer source.deinit();
    try source.startApplyControl(io);

    const invalid: descriptor_contract.Descriptor = .{
        .lsm_root_generation = table_reads.backend_current_root_generation,
        .identity = .{ .table_id = 1, .shard_id = 1, .range_id = 1 },
        .indexes_json = "[\"_index_alias_epoch\"]",
    };
    const batch: db_types.BatchRequest = .{ .writes = &.{.{ .key = "doc:a", .value = "{}" }} };
    const key: Source.ApplyOpenKey = .{ .group_id = 1, .table_name = "docs" };
    const deadline = platform_time.monotonicNs() + 5 * std.time.ns_per_s;
    while (true) {
        Source.lock(&source.mutex);
        const queued = source.apply_control_requests.contains(key);
        source.mutex.unlock();
        if (queued) break;
        try std.testing.expectError(error.RaftApplyWriterUnavailable, source.applyPreparedReplicatedBatchGroupLocalAtRaftEntry(alloc, 1, "docs", invalid, batch, 2, 1));
        if (platform_time.monotonicNs() >= deadline) return error.TestColdOwnerDidNotQueue;
        try io.sleep(.fromMilliseconds(1), .awake);
    }
    while (true) {
        const ready = blk: {
            Source.lock(&source.mutex);
            defer source.mutex.unlock();
            const request = source.apply_control_requests.get(key) orelse break :blk false;
            if (request.projection_failure == null) break :blk false;
            try std.testing.expect(source.apply_control_active == null);
            try std.testing.expectEqual(@as(usize, 0), source.apply_control_pending.items.len);
            break :blk true;
        };
        if (ready) break;
        if (platform_time.monotonicNs() >= deadline) return error.TestProjectionFailureDidNotComplete;
        try io.sleep(.fromMilliseconds(1), .awake);
    }
    try std.testing.expectError(error.RaftApplyWriterUnavailable, source.applyPreparedReplicatedBatchGroupLocalAtRaftEntry(alloc, 1, "docs", invalid, batch, 2, 2));
    try std.testing.expectError(error.InvalidTableIndexMetadata, applyCommittedForTest(&source, alloc, 1, "docs", invalid, batch, 2, 1));
    var valid = invalid;
    valid.indexes_json = "{}";
    try applyCommittedForTest(&source, alloc, 1, "docs", valid, batch, 2, 2);
    // Wait for a completed failure before publishing past its entry.
    while (true) {
        Source.lock(&source.mutex);
        const queued = source.apply_control_requests.contains(.{ .group_id = 2, .table_name = "skipped" });
        source.mutex.unlock();
        if (queued) break;
        try std.testing.expectError(error.RaftApplyWriterUnavailable, source.applyPreparedReplicatedBatchGroupLocalAtRaftEntry(alloc, 2, "skipped", invalid, batch, 2, 1));
        if (platform_time.monotonicNs() >= deadline) return error.TestColdOwnerDidNotQueue;
        try io.sleep(.fromMilliseconds(1), .awake);
    }
    while (true) {
        Source.lock(&source.mutex);
        const request = source.apply_control_requests.get(.{ .group_id = 2, .table_name = "skipped" }).?;
        const completed = request.projection_failure != null;
        source.mutex.unlock();
        if (completed) break;
        if (platform_time.monotonicNs() >= deadline) return error.TestProjectionFailureDidNotComplete;
        try io.sleep(.fromMilliseconds(1), .awake);
    }
    const publication = try source.registerPublication(2, "skipped");
    Source.endPublication(&source, publication);
    try applyCommittedForTest(&source, alloc, 2, "skipped", valid, batch, 2, 2);
}

test "owner shutdown joins recovery close while raft progress remains available" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}", .{tmp.sub_path});
    defer alloc.free(root);
    var source = ProvisionedKernelOwnerSource.init(alloc, root, table_catalog.emptyCatalogSource(), read_gate.alreadyReadSafeBarrier());
    defer source.deinit();
    const Gate = struct {
        io: std.Io,
        raft_mutex: std.atomic.Mutex = .unlocked,
        close_entered: std.Io.Event = .unset,
        close_release: std.Io.Event = .unset,
        fn beforeClose(ptr: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.close_entered.set(self.io);
            self.close_release.waitUncancelable(self.io);
            // Simulate transaction recovery reentering the Raft proposal
            // path while the owner close joins that recovery worker.
            platform_sync.lockYielding(&self.raft_mutex);
            self.raft_mutex.unlock();
        }
    };
    var gate = Gate{ .io = io };
    defer gate.close_release.set(io);
    source.test_apply_control_hooks = .{ .ptr = &gate, .before_close = Gate.beforeClose };
    try source.startApplyControl(io);
    const first: descriptor_contract.Descriptor = .{
        .lsm_root_generation = table_reads.backend_current_root_generation,
        .identity = .{ .table_id = 1, .shard_id = 1, .range_id = 1 },
        .schema_json = "{\"version\":0}",
    };
    var second = first;
    second.schema_json = "{\"version\":1}";
    const batch: db_types.BatchRequest = .{ .writes = &.{.{ .key = "doc:a", .value = "{}" }} };
    const deadline = platform_time.monotonicNs() + 10 * std.time.ns_per_s;
    while (true) {
        source.applyPreparedReplicatedBatchGroupLocalAtRaftEntry(alloc, 1, "docs", first, batch, 1, 1) catch |err| switch (err) {
            error.RaftApplyWriterUnavailable => {
                if (platform_time.monotonicNs() >= deadline) return error.TestColdOwnerDidNotOpen;
                try io.sleep(.fromMilliseconds(1), .awake);
                continue;
            },
            else => return err,
        };
        break;
    }
    platform_sync.lockYielding(&gate.raft_mutex);
    var raft_held = true;
    errdefer if (raft_held) gate.raft_mutex.unlock();
    // Admission can reject registry contention before enqueueing the control
    // request. Retry the exact entry until close starts, as Raft progress does.
    const close_deadline = platform_time.monotonicNs() + 5 * std.time.ns_per_s;
    while (!gate.close_entered.isSet()) {
        try std.testing.expectError(error.RaftApplyWriterUnavailable, source.applyPreparedReplicatedBatchGroupLocalAtRaftEntry(alloc, 1, "docs", second, batch, 1, 2));
        if (platform_time.monotonicNs() >= close_deadline) return error.TestRetiredOwnerDidNotQueue;
        try io.sleep(.fromMilliseconds(1), .awake);
    }
    const Shutdown = struct {
        source: *ProvisionedKernelOwnerSource,
        io: std.Io,
        entered: std.Io.Event = .unset,
        done: std.Io.Event = .unset,
        failure: ?anyerror = null,
        fn run(self: *@This()) void {
            self.entered.set(self.io);
            self.source.quiesce(self.io) catch |err| {
                self.failure = err;
            };
            self.done.set(self.io);
        }
    };
    var shutdown = Shutdown{ .source = &source, .io = io };
    var task = try io.concurrent(Shutdown.run, .{&shutdown});
    defer {
        if (raft_held) {
            gate.raft_mutex.unlock();
            raft_held = false;
        }
        gate.close_release.set(io);
        task.await(io);
    }
    try shutdown.entered.waitTimeout(io, .{ .duration = .{ .raw = .fromSeconds(2), .clock = .awake } });
    // The shutdown join is waiting, but the Raft mutex can still be released
    // by its live progress driver; the recovery callback then exits.
    gate.raft_mutex.unlock();
    raft_held = false;
    gate.close_release.set(io);
    try shutdown.done.waitTimeout(io, .{ .duration = .{ .raw = .fromSeconds(5), .clock = .awake } });
    if (shutdown.failure) |err| return err;
}

test "historical apply requires the exact restore binding" {
    const source = ProvisionedKernelOwnerSource;
    const restored: @import("../storage/restore_identity.zig").Identity = .{
        .backup_id = "backup",
        .location = "local",
        .snapshot_path = "snapshot",
        .artifact_sha256 = "sha",
    };
    try std.testing.expect(source.restoreBindingMatches(restored, null, true));
    try std.testing.expect(!source.restoreBindingMatches(restored, null, false));
    try std.testing.expect(source.restoreBindingMatches(restored, restored, false));
    try std.testing.expect(!source.restoreBindingMatches(null, restored, false));
}

test "committed catch-up retains newer durable schema across an older pinned descriptor" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}", .{tmp.sub_path});
    defer alloc.free(root);
    const path = try std.fmt.allocPrint(alloc, "{s}/group-1/table-db", .{root});
    defer alloc.free(path);
    var source = ProvisionedKernelOwnerSource.init(alloc, root, table_catalog.emptyCatalogSource(), read_gate.alreadyReadSafeBarrier());
    defer source.deinit();
    try source.startApplyControl(io);
    const Apply = struct {
        fn retry(source_ptr: *ProvisionedKernelOwnerSource, descriptor: descriptor_contract.Descriptor, batch: db_types.BatchRequest, index: u64) !void {
            const deadline = platform_time.monotonicNs() + 10 * std.time.ns_per_s;
            while (true) {
                source_ptr.applyPreparedReplicatedBatchGroupLocalAtRaftEntry(std.testing.allocator, 1, "docs", descriptor, batch, 1, index) catch |err| switch (err) {
                    error.RaftApplyWriterUnavailable => {
                        if (platform_time.monotonicNs() >= deadline) return error.TestOwnerAdmissionDidNotRecover;
                        try std.testing.io.sleep(.fromMilliseconds(1), .awake);
                        continue;
                    },
                    else => return err,
                };
                return;
            }
        }
    };
    const old: descriptor_contract.Descriptor = .{
        .lsm_root_generation = table_reads.backend_current_root_generation,
        .identity = .{ .table_id = 1, .shard_id = 1, .range_id = 1 },
        .schema_json = "{\"version\":0}",
    };
    const current: descriptor_contract.Descriptor = .{
        .lsm_root_generation = old.lsm_root_generation,
        .identity = old.identity,
        .schema_json = "{\"version\":1}",
    };
    const first_batch: db_types.BatchRequest = .{
        .writes = &.{.{ .key = "doc:first", .value = "{\"title\":\"first\"}" }},
    };
    try std.testing.expectError(error.RaftApplyWriterUnavailable, source.applyPreparedReplicatedBatchGroupLocalAtRaftEntry(alloc, 1, "docs", old, first_batch, 1, 1));
    try Apply.retry(&source, old, first_batch, 1);
    {
        var lease = try source.acquireDescriptor(1, "docs", path, current);
        lease.deinit();
    }
    // An old Raft entry can be retried after the metadata schema advances.
    // Its already-applied marker prevents duplicate mutation, and historical
    // admission must preserve the newer durable catalog.
    try Apply.retry(&source, old, .{
        .writes = &.{.{ .key = "doc:first", .value = "{\"title\":\"duplicate\"}" }},
    }, 1);
    try Apply.retry(&source, old, .{
        .writes = &.{.{ .key = "doc:second", .value = "{\"title\":\"second\",\"count\":0}" }},
    }, 2);
    const increment: db_types.BatchRequest = .{ .transforms = &.{.{
        .key = "doc:second",
        .operations = &.{.{ .op = .inc, .path = "count", .value_json = "1" }},
    }} };
    try Apply.retry(&source, old, increment, 3);
    try Apply.retry(&source, old, increment, 3);
    var lease = try source.acquireDescriptor(1, "docs", path, current);
    defer lease.deinit();
    var first = try lease.owner().lookupJson("docs", "{\"key\":\"doc:first\"}");
    defer first.deinit();
    try std.testing.expect(std.mem.indexOf(u8, first.bytes(), "duplicate") == null);
    var second = try lease.owner().lookupJson("docs", "{\"key\":\"doc:second\"}");
    defer second.deinit();
    try @import("antfly-json").testing.expectSubsetJsonText(alloc, "{\"title\":\"second\",\"count\":1}", second.bytes());
}

test "committed relational catch-up applies an older pinned schema version" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}", .{tmp.sub_path});
    defer alloc.free(root);
    const path = try std.fmt.allocPrint(alloc, "{s}/group-1/table-db", .{root});
    defer alloc.free(path);
    var source = ProvisionedKernelOwnerSource.init(alloc, root, table_catalog.emptyCatalogSource(), read_gate.alreadyReadSafeBarrier());
    defer source.deinit();
    const old: descriptor_contract.Descriptor = .{
        .lsm_root_generation = table_reads.backend_current_root_generation,
        .identity = .{ .table_id = 1, .shard_id = 1, .range_id = 1 },
        .schema_json = "{\"version\":1,\"storage_mode\":\"relational\",\"default_type\":\"row\",\"document_schemas\":{\"row\":{\"schema\":{\"type\":\"object\",\"properties\":{\"id\":{\"type\":\"integer\"}},\"additionalProperties\":false}}}}",
    };
    var current = old;
    current.schema_json = "{\"version\":2,\"storage_mode\":\"relational\",\"default_type\":\"row\",\"relational_indexes\":[{\"name\":\"id_idx\",\"keys\":[{\"column\":\"id\"}]}],\"document_schemas\":{\"row\":{\"schema\":{\"type\":\"object\",\"properties\":{\"id\":{\"type\":\"integer\"},\"extra\":{\"type\":\"string\"}},\"additionalProperties\":false}}}}";
    try applyCommittedForTest(&source, alloc, 1, "docs", old, .{
        .writes = &.{.{ .key = "doc:first", .value = "{\"id\":1}" }},
        .relational_schema_version = 1,
    }, 1, 1);
    var lease = try source.acquireDescriptor(1, "docs", path, current);
    lease.deinit();
    for (0..4) |_| {
        applyCommittedForTest(&source, alloc, 1, "docs", old, .{
            .writes = &.{.{ .key = "doc:second", .value = "{\"id\":2}" }},
            .relational_schema_version = 1,
        }, 1, 2) catch |err| switch (err) {
            error.StorageBusy => continue,
            else => return err,
        };
        break;
    } else return error.TestOwnerAdmissionDidNotRecover;
    var reader = try source.acquireDescriptor(1, "docs", path, current);
    defer reader.deinit();
    var second = try reader.owner().lookupJson("docs", "{\"key\":\"doc:second\",\"include_all_fields\":true}");
    defer second.deinit();
    try @import("antfly-json").testing.expectSubsetJsonText(alloc, "{\"id\":2}", second.bytes());
}

test "hidden initial child descriptor requires exact private bootstrap" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}", .{tmp.sub_path});
    defer alloc.free(root);
    var source = ProvisionedKernelOwnerSource.init(alloc, root, table_catalog.emptyCatalogSource(), read_gate.alreadyReadSafeBarrier());
    defer source.deinit();
    const Bootstrap = @import("antfly_local_sources").storage_db_relational_initial_child_publication.Bootstrap;
    const expected: Bootstrap = .{
        .plan_id = @splat(1),
        .plan_digest = @splat(2),
        .namespace = .{ .table_id = 7, .shard_id = 8, .range_id = 9 },
        .schema_version = 1,
        .schema_digest = @splat(3),
        .public_schema_json_digest = @splat(4),
        .catalog_digest = @splat(5),
    };
    const bootstrap_json = try std.json.Stringify.valueAlloc(alloc, expected, .{});
    defer alloc.free(bootstrap_json);
    try source.primeInitialChildOwner(1, "hidden", .{
        .lsm_root_generation = table_reads.backend_current_root_generation,
        .identity = .{ .table_id = 7, .shard_id = 8, .range_id = 9 },
        .initial_range = .{ .start = "", .end = "" },
        .initial_child_bootstrap_json = bootstrap_json,
    });
    try std.testing.expectError(error.TableNotFound, source.loadDescriptor(alloc, 1, "hidden"));
    var loaded = try source.loadInitialChildDescriptor(alloc, 1, "hidden", expected);
    defer loaded.deinit(alloc);
    try std.testing.expectEqualStrings(bootstrap_json, loaded.view().initial_child_bootstrap_json);
    try std.testing.expect(loaded.view().identity.eql(.{ .table_id = 7, .shard_id = 8, .range_id = 9 }));
    var wrong = expected;
    wrong.plan_id = @splat(6);
    try std.testing.expectError(error.InitialChildPublicationChanged, source.loadInitialChildDescriptor(alloc, 1, "hidden", wrong));
}

test "committed catch-up does not reconcile an older index-only descriptor" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}", .{tmp.sub_path});
    defer alloc.free(root);
    const path = try std.fmt.allocPrint(alloc, "{s}/group-1/table-db", .{root});
    defer alloc.free(path);
    var source = ProvisionedKernelOwnerSource.init(alloc, root, table_catalog.emptyCatalogSource(), read_gate.alreadyReadSafeBarrier());
    defer source.deinit();
    const old: descriptor_contract.Descriptor = .{
        .lsm_root_generation = table_reads.backend_current_root_generation,
        .identity = .{ .table_id = 1, .shard_id = 1, .range_id = 1 },
        .schema_json = "{\"version\":0}",
        .indexes_json = "{}",
    };
    const current: descriptor_contract.Descriptor = .{
        .lsm_root_generation = old.lsm_root_generation,
        .identity = old.identity,
        .schema_json = old.schema_json,
        .indexes_json = "{\"new_idx\":{\"type\":\"full_text\"}}",
    };
    try applyCommittedForTest(&source, alloc, 1, "docs", old, .{
        .writes = &.{.{ .key = "doc:first", .value = "{\"title\":\"first\"}" }},
    }, 1, 1);
    {
        var lease = try source.acquireDescriptor(1, "docs", path, current);
        lease.deinit();
    }
    for (0..4) |_| {
        applyCommittedForTest(&source, alloc, 1, "docs", old, .{
            .writes = &.{.{ .key = "doc:second", .value = "{\"title\":\"second\"}" }},
        }, 1, 2) catch |err| switch (err) {
            error.StorageBusy => continue,
            else => return err,
        };
        break;
    } else return error.TestOwnerAdmissionDidNotRecover;
    var lease = try source.acquireDescriptorOnce(1, "docs", path, old, .shared, .resident, .{ .historical_raft_apply = true });
    defer lease.deinit();
    // Reconciliation would have to add this index again if historical open
    // retired it. Querying the existing owner avoids an intervening reopen.
    const reconciled = try lease.owner().reconcile("docs", current.schema_json, current.indexes_json, null, false);
    try std.testing.expectEqual(@as(u64, 0), reconciled.indexes_added);
    try std.testing.expectEqual(@as(u64, 0), reconciled.indexes_removed);
    var second = try lease.owner().lookupJson("docs", "{\"key\":\"doc:second\"}");
    defer second.deinit();
    try std.testing.expect(std.mem.indexOf(u8, second.bytes(), "second") != null);
}

test "source owner graph replay prepares its pinned index catalog" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}", .{tmp.sub_path});
    defer alloc.free(root);
    const old: descriptor_contract.Descriptor = .{
        .lsm_root_generation = table_reads.backend_current_root_generation,
        .identity = .{ .table_id = 1, .shard_id = 1, .range_id = 1 },
        .schema_json = "{\"version\":2}",
        .indexes_json = "{\"new_idx\":{\"type\":\"full_text\"}}",
    };
    {
        var initial = ProvisionedKernelOwnerSource.init(alloc, root, table_catalog.emptyCatalogSource(), read_gate.alreadyReadSafeBarrier());
        defer initial.deinit();
        try applyCommittedForTest(&initial, alloc, 1, "docs", old, .{
            .writes = &.{ .{ .key = "a", .value = "{}" }, .{ .key = "b", .value = "{}" } },
        }, 1, 1);
    }
    var source = ProvisionedKernelOwnerSource.init(alloc, root, table_catalog.emptyCatalogSource(), read_gate.alreadyReadSafeBarrier());
    defer source.deinit();
    var graph = old;
    graph.schema_json = "{\"version\":1}";
    graph.indexes_json = "{\"links\":{\"type\":\"graph\",\"edge_types\":[{\"name\":\"link\",\"field\":\"ref\"}]}}";
    for (0..8) |_| {
        applyCommittedForTest(&source, alloc, 1, "docs", graph, .{
            .writes = &.{.{ .key = "a", .value = "{\"ref\":\"b\"}" }},
        }, 1, 2) catch |err| switch (err) {
            error.StorageBusy => continue,
            else => return err,
        };
        break;
    } else return error.TestOwnerAdmissionDidNotRecover;
    // An exact redelivery must remain safe after the required catalog is ready.
    try applyCommittedForTest(&source, alloc, 1, "docs", graph, .{
        .graph_writes = &.{.{ .index_name = "links", .source = "a", .target = "b", .edge_type = "link" }},
    }, 1, 2);
    const path = try std.fmt.allocPrint(alloc, "{s}/group-1/table-db", .{root});
    defer alloc.free(path);
    var lease = try source.acquireDescriptorOnce(1, "docs", path, graph, .shared, .resident, .{ .historical_raft_apply = true, .prepare_graph_indexes = true });
    defer lease.deinit();
    const reconciled = try lease.owner().reconcile("docs", old.schema_json, "{\"links\":{\"type\":\"graph\"},\"new_idx\":{\"type\":\"full_text\"}}", null, false);
    try std.testing.expectEqual(@as(u64, 0), reconciled.indexes_added);
    try std.testing.expectEqual(@as(u64, 0), reconciled.indexes_removed);
}

test "current catalog acquisition replaces a replay-only owner with the same descriptor" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}", .{tmp.sub_path});
    defer alloc.free(root);
    const path = try std.fmt.allocPrint(alloc, "{s}/group-1/table-db", .{root});
    defer alloc.free(path);
    const descriptor: descriptor_contract.Descriptor = .{
        .lsm_root_generation = table_reads.backend_current_root_generation,
        .identity = .{ .table_id = 1, .shard_id = 1, .range_id = 1 },
        .schema_json = "{\"version\":0}",
        .indexes_json =
        \\{"search":{"type":"full_text","artifact_name":"chunks","enrichments":[{"name":"assets","kind":"asset","field":"url","content_type":"application/json","producer_json":"{\"type\":\"document_extraction\",\"config\":{}}"},{"name":"chunks","kind":"chunk","source_artifact_name":"assets","field":"text","chunk_size":128}]}}
        ,
    };
    {
        var initial = ProvisionedKernelOwnerSource.init(alloc, root, table_catalog.emptyCatalogSource(), read_gate.alreadyReadSafeBarrier());
        defer initial.deinit();
        try applyCommittedForTest(&initial, alloc, 1, "docs", descriptor, .{
            .writes = &.{.{ .key = "doc:first", .value = "{\"title\":\"first\"}" }},
        }, 1, 1);
    }
    var source = ProvisionedKernelOwnerSource.init(alloc, root, table_catalog.emptyCatalogSource(), read_gate.alreadyReadSafeBarrier());
    defer source.deinit();
    try applyCommittedForTest(&source, alloc, 1, "docs", descriptor, .{
        .writes = &.{.{ .key = "doc:second", .value = "{\"title\":\"second\"}" }},
    }, 1, 2);
    try std.testing.expectEqual(@as(u64, 1), source.cacheStats().miss_count);
    {
        var replay = try source.acquireDescriptorOnce(1, "docs", path, descriptor, .shared, .resident, .{ .historical_raft_apply = true });
        defer replay.deinit();
        const deadline = platform_time.monotonicNs() + 5 * std.time.ns_per_s;
        while (true) {
            var status = replay.owner().runtimeStatusJson("docs") catch |err| switch (err) {
                error.StorageBusy => {
                    if (platform_time.monotonicNs() >= deadline) return error.TestEnrichmentRuntimeNotObservable;
                    try std.testing.io.sleep(.fromMilliseconds(1), .awake);
                    continue;
                },
                else => return err,
            };
            defer status.deinit();
            var parsed = try std.json.parseFromSlice(std.json.Value, alloc, status.bytes(), .{});
            defer parsed.deinit();
            const enrichment = parsed.value.object.get("stats").?.object.get("enrichment").?.object;
            if (enrichment.get("enabled").?.bool and enrichment.get("worker_started").?.bool) break;
            if (platform_time.monotonicNs() >= deadline) return error.TestEnrichmentRuntimeNotStarted;
            try std.testing.io.sleep(.fromMilliseconds(1), .awake);
        }
    }
    var current = try source.acquireDescriptor(1, "docs", path, descriptor);
    defer current.deinit();
    try std.testing.expectEqual(@as(u64, 2), source.cacheStats().miss_count);
    var second = try current.owner().lookupJson("docs", "{\"key\":\"doc:second\"}");
    defer second.deinit();
    try std.testing.expect(std.mem.indexOf(u8, second.bytes(), "second") != null);
}

test "pending exclusive storage owner lease blocks new readers until drain" {
    var entry: ProvisionedKernelOwnerSource.Entry = undefined;
    entry.active_users = 1;
    entry.exclusive_pending = false;
    entry.exclusive_active = false;

    try std.testing.expect(!ProvisionedKernelOwnerSource.tryReserveEntryLeaseLocked(&entry, .exclusive));
    try std.testing.expect(entry.exclusive_pending);
    try std.testing.expectEqual(@as(usize, 1), entry.active_users);

    // Observational status reads arriving after the writer must not starve it.
    try std.testing.expect(!ProvisionedKernelOwnerSource.tryReserveEntryLeaseLocked(&entry, .shared));
    try std.testing.expectEqual(@as(usize, 1), entry.active_users);

    // Once the original reader drains, the waiting exclusive lease wins and
    // clears the pending gate while its active gate remains authoritative.
    entry.active_users = 0;
    try std.testing.expect(ProvisionedKernelOwnerSource.tryReserveEntryLeaseLocked(&entry, .exclusive));
    try std.testing.expect(!entry.exclusive_pending);
    try std.testing.expect(entry.exclusive_active);
    try std.testing.expectEqual(@as(usize, 1), entry.active_users);
    try std.testing.expect(!ProvisionedKernelOwnerSource.tryReserveEntryLeaseLocked(&entry, .shared));
}

test "background storage owner lease inspection yields without gating readers" {
    var entry: ProvisionedKernelOwnerSource.Entry = undefined;
    entry.active_users = 1;
    entry.exclusive_pending = false;
    entry.exclusive_active = false;

    // A long-lived query or maintenance lease must not turn periodic
    // inspection into a barrier for later foreground requests.
    try std.testing.expect(!ProvisionedKernelOwnerSource.tryReserveEntryLeaseLocked(&entry, .exclusive_if_idle));
    try std.testing.expect(!entry.exclusive_pending and !entry.exclusive_active);
    try std.testing.expect(ProvisionedKernelOwnerSource.tryReserveEntryLeaseLocked(&entry, .shared));
    try std.testing.expectEqual(@as(usize, 2), entry.active_users);

    // Inspection can run once admitted users drain, with the same exclusion
    // while actually reconciling. It cannot jump an explicit structural waiter.
    entry.active_users = 0;
    entry.exclusive_pending = true;
    try std.testing.expect(!ProvisionedKernelOwnerSource.tryReserveEntryLeaseLocked(&entry, .exclusive_if_idle));
    try std.testing.expect(entry.exclusive_pending);
    entry.exclusive_pending = false;
    try std.testing.expect(ProvisionedKernelOwnerSource.tryReserveEntryLeaseLocked(&entry, .exclusive_if_idle));
    try std.testing.expect(entry.exclusive_active and !entry.exclusive_pending);
    try std.testing.expect(!ProvisionedKernelOwnerSource.tryReserveEntryLeaseLocked(&entry, .shared));
}

test "transient storage owner retirement drains borrowers and permits foreground adoption" {
    const alloc = std.testing.allocator;
    const Source = ProvisionedKernelOwnerSource;
    for ([_]enum { observation_finished, observation_held, maintenance_held, foreground_adoption, prepared_adoption }{ .observation_finished, .observation_held, .maintenance_held, .foreground_adoption, .prepared_adoption }) |history| {
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();
        const path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/owner", .{tmp.sub_path});
        defer alloc.free(path);
        var source = Source.init(alloc, path, table_catalog.emptyCatalogSource(), read_gate.alreadyReadSafeBarrier());
        defer source.deinit();
        const descriptor: descriptor_contract.Descriptor = .{
            .lsm_root_generation = table_reads.backend_current_root_generation,
            .identity = .{ .table_id = 1, .shard_id = 1, .range_id = 1 },
        };
        var transient = try source.acquireDescriptorWithMode(1, "docs", path, descriptor, false, .transient, .{});
        defer transient.deinit();
        const original = transient.entry;
        var observation: ?Source.Lease = null;
        defer if (observation) |*lease| lease.deinit();
        var maintenance: ?[]Source.Lease = null;
        defer if (maintenance) |leases| source.releaseMaintenanceLeases(leases);
        if (history == .maintenance_held) {
            maintenance = (try source.snapshotOwnerLeases(false, false)).?;
            try std.testing.expectEqual(@as(usize, 1), maintenance.?.len);
        } else {
            Source.lock(&source.mutex);
            observation = source.borrowEntryLocked(original) catch |err| {
                source.mutex.unlock();
                return err;
            };
            source.mutex.unlock();
            if (history == .observation_finished) observation.?.deinit();
        }
        try std.testing.expect(!original.resident);
        transient.requestTransientRetirement();
        transient.deinit();
        if (history == .observation_finished) {
            try std.testing.expectEqual(@as(usize, 0), source.ownerCountForTest());
        } else {
            try std.testing.expectEqual(@as(usize, 1), source.ownerCountForTest());
            try std.testing.expect(original.transient_retirement_pending);
            // Once cleanup begins, new observational work cannot starve drain.
            Source.lock(&source.mutex);
            const refused = source.borrowEntryLocked(original);
            source.mutex.unlock();
            try std.testing.expectError(error.StorageReadTemporarilyUnavailable, refused);
            const excluded = (try source.snapshotOwnerLeases(false, false)).?;
            defer source.releaseMaintenanceLeases(excluded);
            try std.testing.expectEqual(@as(usize, 0), excluded.len);
            if (history == .foreground_adoption or history == .prepared_adoption) {
                var foreground = if (history == .prepared_adoption) try source.acquirePreparedOwner(1, "docs") else try source.acquireDescriptor(1, "docs", path, descriptor);
                defer foreground.deinit();
                try std.testing.expectEqual(original, foreground.entry);
                try std.testing.expect(original.resident);
                try std.testing.expect(!original.transient_retirement_pending);
                foreground.deinit();
            }
            if (observation) |*lease| lease.deinit();
            if (maintenance) |leases| {
                source.releaseMaintenanceLeases(leases);
                maintenance = null;
            }
            try std.testing.expectEqual(@as(usize, if (history == .foreground_adoption or history == .prepared_adoption) 1 else 0), source.ownerCountForTest());
        }
        // A finished transient lease cannot retire a later replacement owner.
        var resident = try source.acquireDescriptor(1, "docs", path, descriptor);
        defer resident.deinit();
        const misses = source.cacheStats().miss_count;
        transient.deinit();
        try std.testing.expectEqual(@as(usize, 1), source.ownerCountForTest());
        try std.testing.expectEqual(@as(u64, if (history == .foreground_adoption or history == .prepared_adoption) 1 else 2), misses);
    }
}

test "storage repair lease downgrade admits readers while fencing configuration" {
    const Source = ProvisionedKernelOwnerSource;
    var source = Source.init(std.testing.allocator, "/unused", table_catalog.emptyCatalogSource(), read_gate.alreadyReadSafeBarrier());
    var entry: Source.Entry = undefined;
    entry.active_users = 1;
    entry.exclusive_active = true;
    entry.exclusive_pending = false;
    var lease = Source.Lease{ .source = &source, .entry = &entry, .exclusive = true };
    try std.testing.expect(!Source.tryReserveEntryLeaseLocked(&entry, .shared));
    lease.downgrade();
    try std.testing.expect(!lease.exclusive);
    try std.testing.expect(Source.tryReserveEntryLeaseLocked(&entry, .shared));
    try std.testing.expectEqual(@as(usize, 2), entry.active_users);
    try std.testing.expect(!Source.tryReserveEntryLeaseLocked(&entry, .exclusive));
}

test "owner descriptor changes close admission before draining existing readers" {
    const Source = ProvisionedKernelOwnerSource;
    for ([_]Source.LeaseAdmission{ .shared, .exclusive, .exclusive_if_idle }) |admission| {
        var source = Source.init(std.testing.allocator, "/unused", table_catalog.emptyCatalogSource(), read_gate.alreadyReadSafeBarrier());
        defer source.entries.deinit(std.testing.allocator);
        var entry: Source.Entry = .{
            .group_id = 1,
            .table_name = @constCast("docs"),
            .generation = 7,
            .identity = .{ .table_id = 1, .shard_id = 2, .range_id = 3 },
            .schema_json = @constCast("old schema"),
            .indexes_json = @constCast("{}"),
            .restore_bootstrap_json = @constCast(""),
            .initial_child_bootstrap_json = @constCast(""),
            .owner = undefined,
            .active_users = 1,
            .resident = true,
        };
        try source.entries.append(std.testing.allocator, &entry);
        const descriptor: descriptor_contract.Descriptor = .{
            .lsm_root_generation = entry.generation,
            .identity = entry.identity,
            .schema_json = "new schema",
            .indexes_json = entry.indexes_json,
        };
        try std.testing.expectError(error.StorageKernelOwnerTransitionRequired, source.acquireDescriptorOnce(1, "docs", "/unused", descriptor, admission, .resident, .{}));
        // Scheduled inspection yields without interrupting foreground work.
        // An admitted change must prevent observers from extending the drain.
        try std.testing.expectEqual(admission != .exclusive_if_idle, entry.retired);
        if (admission != .exclusive_if_idle) {
            try std.testing.expectError(error.StorageReadTemporarilyUnavailable, source.borrowEntryLocked(&entry));
            var old_descriptor = descriptor;
            old_descriptor.schema_json = entry.schema_json;
            try std.testing.expectError(error.StorageKernelOwnerTransitionRequired, source.acquireDescriptorOnce(1, "docs", "/unused", old_descriptor, .shared, .resident, .{}));
        }
        try std.testing.expectEqual(@as(usize, 1), entry.active_users);
    }
}

test "published handoff receipt requires local strict-barrier certificate and routed stale execution" {
    const Source = ProvisionedKernelOwnerSource;
    const receipt: db_types.LookupOptions = .{
        .relational_topology_json = "{\"mode\":\"generation_handoff_install\"}",
        .generation_handoff_install_read_index_certified = true,
    };
    try std.testing.expect(Source.publishedHandoffReceiptReadCertified("", receipt, .stale));
    try std.testing.expect(!Source.publishedHandoffReceiptReadCertified("", receipt, .read_index));
    try std.testing.expect(!Source.publishedHandoffReceiptReadCertified("row", receipt, .stale));
    var uncertified = receipt;
    uncertified.generation_handoff_install_read_index_certified = false;
    try std.testing.expect(!Source.publishedHandoffReceiptReadCertified("", uncertified, .stale));
    var hidden = receipt;
    hidden.restore_staging_scope = @splat(1);
    try std.testing.expect(!Source.publishedHandoffReceiptReadCertified("", hidden, .stale));
    var planned = receipt;
    planned.restore_staging_plan_id = @splat(2);
    try std.testing.expect(!Source.publishedHandoffReceiptReadCertified("", planned, .stale));
}

test "fence-deferred owner preserves control admission without exposing stale public catalog" {
    const Source = ProvisionedKernelOwnerSource;
    try std.testing.expect(!Source.fkGenerationSourceDeferredLookupAllowed("", .{ .relational_integrity_catalog = true }, .stale));
    try std.testing.expect(!Source.fkGenerationSourceDeferredLookupAllowed("", .{ .relational_integrity_catalog = true, .fk_generation_source_control = true }, .stale));
    try std.testing.expect(Source.fkGenerationSourceDeferredLookupAllowed("", .{ .relational_integrity_catalog = true, .fk_generation_source_control = true, .fk_generation_source_read_index_certified = true }, .stale));
    try std.testing.expect(Source.fkGenerationSourceDeferredLookupAllowed("", .{ .relational_topology_json = "{\"mode\":\"public_schema\"}", .fk_generation_source_control = true, .fk_generation_source_read_index_certified = true }, .stale));
    try std.testing.expect(Source.fkGenerationSourceDeferredLookupAllowed("", .{ .relational_topology_json = "{\"mode\":\"status\"}", .fk_generation_source_control = true, .fk_generation_source_read_index_certified = true }, .stale));
    try std.testing.expect(!Source.fkGenerationSourceDeferredLookupAllowed("row", .{ .relational_integrity_catalog = true, .fk_generation_source_control = true, .fk_generation_source_read_index_certified = true }, .stale));
    try std.testing.expect(!Source.fkGenerationSourceDeferredLookupAllowed("", .{ .relational_integrity_catalog = true, .fk_generation_source_control = true, .fk_generation_source_read_index_certified = true }, .read_index));
    try std.testing.expect(!Source.fkGenerationSourceDeferredLookupAllowed("", .{ .relational_topology_json = "{\"mode\":\"other\"}", .fk_generation_source_control = true, .fk_generation_source_read_index_certified = true }, .stale));
    var source = Source.init(std.testing.allocator, "/unused", table_catalog.emptyCatalogSource(), read_gate.alreadyReadSafeBarrier());
    defer source.entries.deinit(std.testing.allocator);
    var entry: Source.Entry = .{
        .group_id = 1,
        .table_name = @constCast("docs"),
        .generation = 7,
        .identity = .{ .table_id = 1, .shard_id = 2, .range_id = 3 },
        .schema_json = @constCast("{\"version\":1}"),
        .indexes_json = @constCast("{}"),
        .restore_bootstrap_json = @constCast(""),
        .initial_child_bootstrap_json = @constCast(""),
        .owner = undefined,
        .active_users = 1,
        .resident = true,
        .catalog_deferred = true,
    };
    try source.entries.append(std.testing.allocator, &entry);
    const exact: descriptor_contract.Descriptor = .{
        .lsm_root_generation = entry.generation,
        .identity = entry.identity,
        .schema_json = entry.schema_json,
        .indexes_json = entry.indexes_json,
    };
    try std.testing.expectError(error.StorageReadTemporarilyUnavailable, source.acquireDescriptorOnce(1, "docs", "/unused", exact, .shared, .resident, .{}));
    try std.testing.expect(!entry.retired);
    var control = try source.acquireDescriptorOnce(1, "docs", "/unused", exact, .shared, .resident, .{ .allow_deferred_catalog = true });
    try std.testing.expectEqual(@as(usize, 2), entry.active_users);
    control.deinit();
    const successor: descriptor_contract.Descriptor = .{
        .lsm_root_generation = entry.generation,
        .identity = entry.identity,
        .schema_json = "{\"version\":2}",
        .indexes_json = entry.indexes_json,
    };
    try std.testing.expectError(error.StorageReadTemporarilyUnavailable, source.acquireDescriptorOnce(1, "docs", "/unused", successor, .shared, .resident, .{}));
    try std.testing.expect(!entry.retired);
    source.noteWholeCatalogReconciled(&entry, "named", .complete);
    try std.testing.expect(entry.catalog_deferred);
    source.noteWholeCatalogReconciled(&entry, null, .busy);
    source.noteWholeCatalogReconciled(&entry, null, .degraded);
    try std.testing.expect(entry.catalog_deferred);
    source.noteWholeCatalogReconciled(&entry, null, .complete);
    try std.testing.expect(!entry.catalog_deferred);
    entry.catalog_deferred = true;
    var new_root = exact;
    new_root.lsm_root_generation += 1;
    try std.testing.expectError(error.StorageKernelOwnerTransitionRequired, source.acquireDescriptorOnce(1, "docs", "/unused", new_root, .shared, .resident, .{}));
    try std.testing.expect(entry.retired);
}

test "storage owner rejects prior ABI before reading deferred-output field" {
    var owner: ?*anyopaque = @ptrFromInt(1);
    const old_request: abi.OpenRequest = .{
        .version = 68,
        .path = .{ .ptr = @ptrFromInt(1), .len = 1 },
        .owner_catalog_deferred_out = @ptrFromInt(1),
    };
    try std.testing.expectEqual(abi.Status.invalid_abi, abi.antfly_storage_owner_open(&old_request, &owner));
    try std.testing.expect(owner == null);
}

test "owner descriptor alias swaps retain a warm leased physical owner across catalog observations" {
    const a = std.testing.allocator;
    const Source = ProvisionedKernelOwnerSource;
    var source = Source.init(a, "/unused", table_catalog.emptyCatalogSource(), read_gate.alreadyReadSafeBarrier());
    defer source.entries.deinit(a);
    defer source.physical_catalogs.deinit(a);
    defer source.catalog_observations.deinit(a);
    var entry: Source.Entry = .{
        .group_id = 1,
        .table_name = @constCast("docs"),
        .generation = 7,
        .identity = .{ .table_id = 1, .shard_id = 2, .range_id = 3 },
        .schema_json = @constCast("{}"),
        .indexes_json = @constCast("{\"a\":{},\"b\":{}}"),
        .restore_bootstrap_json = @constCast(""),
        .initial_child_bootstrap_json = @constCast(""),
        .owner = undefined,
        .resident = true,
    };
    try source.entries.append(a, &entry);
    var descriptor: descriptor_contract.Descriptor = .{
        .lsm_root_generation = entry.generation,
        .identity = entry.identity,
        .schema_json = entry.schema_json,
        .indexes_json = "{\"a\":{},\"b\":{},\"_index_aliases\":{\"live\":{\"index\":\"a\"}},\"_index_alias_epoch\":\"one\"}",
    };
    var controls: Source.ReadControls = .{ .catalog_observation = .{ .metadata_group_id = 11, .revision = 42 } };
    var first = try source.acquireDescriptorOnce(1, "docs", "/unused", descriptor, .shared, .resident, controls);
    defer first.deinit();
    descriptor.indexes_json = "{\"a\":{},\"b\":{},\"_index_aliases\":{\"live\":{\"index\":\"b\"}},\"_index_alias_receipts\":{},\"_index_alias_epoch\":\"two\"}";
    for ([_]u64{ 43, 41 }) |revision| {
        controls.catalog_observation.?.revision = revision;
        var lease = try source.acquireDescriptorOnce(1, "docs", "/unused", descriptor, .shared, .resident, controls);
        defer lease.deinit();
        try std.testing.expect(lease.entry == &entry);
        try std.testing.expect(!entry.retired);
        try std.testing.expectEqual(@as(usize, 2), entry.active_users);
    }
    var apply = try source.acquireApplyOnlyWithCatalog(1, "docs", descriptor, false, null);
    defer apply.deinit();
    try std.testing.expect(apply.entry == &entry);
    try std.testing.expectEqual(@as(u64, 0), source.owner_cache_misses.load(.monotonic));
}

test "owner descriptor admission refreshes stale point captures once before execution" {
    const Source = ProvisionedKernelOwnerSource;
    const Fixture = struct {
        captures: usize = 0,
        confirmations: usize = 0,
        keep_stale: bool = false,
        missing: bool = false,
        cancel: bool = false,
        canceled: std.atomic.Value(bool) = .init(false),
        const old_tables = [_]@import("../metadata/table_manager.zig").TableRecord{.{ .table_id = 1, .name = "docs", .schema_json = "{}", .indexes_json = "{\"old\":{}}" }};
        const new_tables = [_]@import("../metadata/table_manager.zig").TableRecord{.{ .table_id = 1, .name = "docs", .schema_json = "{}", .indexes_json = "{\"new\":{}}" }};
        const ranges = [_]@import("../metadata/table_manager.zig").RangeRecord{.{ .table_id = 1, .group_id = 2, .range_id = 3, .doc_identity_shard_id = 2, .start_key = "" }};
        fn snapshot(revision: u64, fresh: bool) metadata_api.CatalogRoutingSnapshot {
            return .{ .metadata_group_id = 11, .catalog_revision = revision, .tables = @constCast(if (fresh) &new_tables else &old_tables), .ranges = @constCast(&ranges) };
        }
        fn capture(ptr: *anyopaque, _: []const u8, _: ?u64) !metadata_api.CatalogRoutingSnapshot {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.captures += 1;
            if (self.captures == 1) return snapshot(41, false);
            if (self.cancel) self.canceled.store(true, .release);
            var result = snapshot(if (self.keep_stale) 41 else 42, !self.keep_stale);
            if (self.missing) result.ranges = &.{};
            return result;
        }
        fn confirm(ptr: *anyopaque, _: []const u8, _: ?u64) !metadata_api.CatalogRoutingSnapshot {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.confirmations += 1;
            return error.UnexpectedReadIndexUnderAdmission;
        }
        fn freeRouting(_: *anyopaque, _: *metadata_api.CatalogRoutingSnapshot) void {}
        fn admin(_: *anyopaque) !metadata_api.AdminSnapshot {
            return error.TestUnexpectedResult;
        }
        fn free(_: *anyopaque, _: *metadata_api.AdminSnapshot) void {}
    };
    for (0..4) |mode| {
        var fixture: Fixture = .{ .keep_stale = mode == 1, .cancel = mode == 2, .missing = mode == 3 };
        var source = Source.init(std.testing.allocator, "/unused", .{ .ptr = &fixture, .vtable = &.{ .admin_snapshot = Fixture.admin, .free_admin_snapshot = Fixture.free, .table_routing_snapshot = Fixture.capture, .linearizable_table_routing_snapshot = Fixture.confirm, .free_routing_snapshot = Fixture.freeRouting } }, read_gate.alreadyReadSafeBarrier());
        defer source.entries.deinit(std.testing.allocator);
        defer source.physical_catalogs.deinit(std.testing.allocator);
        defer source.catalog_observations.deinit(std.testing.allocator);
        var entry: Source.Entry = .{
            .group_id = 2,
            .table_name = @constCast("docs"),
            .generation = table_reads.backend_current_root_generation,
            .identity = .{ .table_id = 1, .shard_id = 2, .range_id = 3 },
            .schema_json = @constCast("{}"),
            .indexes_json = @constCast("{\"new\":{}}"),
            .restore_bootstrap_json = @constCast(""),
            .initial_child_bootstrap_json = @constCast(""),
            .owner = undefined,
            .table_storage = Fixture.new_tables[0].storage,
            .initial_range = .{ .start = "", .end = "" },
            .active_users = 1,
            .resident = true,
        };
        try source.entries.append(std.testing.allocator, &entry);
        try source.catalog_observations.put(std.testing.allocator, 2, .{ .metadata_group_id = 11, .revision = 42 });
        const controls: Source.ReadControls = .{ .cancellation = .fromAtomic(&fixture.canceled) };
        if (mode == 0) {
            var lease = try source.acquireWithControls(2, "docs", controls);
            defer lease.deinit();
            try std.testing.expect(lease.entry == &entry);
        } else {
            try std.testing.expectError(if (mode == 1) error.StorageKernelOwnerStaleDescriptor else if (mode == 2) error.Canceled else error.StorageReadTemporarilyUnavailable, source.acquireWithControls(2, "docs", controls));
        }
        try std.testing.expectEqual(@as(usize, 2), fixture.captures);
        try std.testing.expectEqual(@as(usize, 0), fixture.confirmations);
        try std.testing.expect(!entry.retired);
        try std.testing.expectEqual(@as(u64, 0), source.owner_cache_misses.load(.monotonic));
    }
}

test "owner descriptor catalog watermark advances model replay only for an installed projection" {
    const Source = ProvisionedKernelOwnerSource;
    var entry: Source.Entry = .{
        .group_id = 2,
        .table_name = @constCast("docs"),
        .generation = 7,
        .identity = .{ .table_id = 1, .shard_id = 2, .range_id = 2 },
        .schema_json = @constCast("{}"),
        .indexes_json = @constCast("{}"),
        .restore_bootstrap_json = @constCast(""),
        .initial_child_bootstrap_json = @constCast(""),
        .owner = undefined,
        .resident = true,
    };
    var controls: Source.ReadControls = .{ .catalog_observation = .{ .metadata_group_id = 11, .revision = 42 } };
    entry.catalog_deferred = true;
    entry.observeInstalledCatalog(controls);
    try std.testing.expectEqual(0, entry.artifact_catalog_revision);
    entry.catalog_deferred = false;
    entry.observeInstalledCatalog(controls);
    controls.catalog_observation.?.revision = 41;
    entry.observeInstalledCatalog(controls);
    try std.testing.expectEqual(42, entry.artifact_catalog_revision);
    controls.catalog_observation.?.revision = 43;
    controls.historical_raft_apply = true;
    entry.observeInstalledCatalog(controls);
    controls.historical_raft_apply = false;
    entry.opened_for_historical_apply = true;
    entry.observeInstalledCatalog(controls);
    try std.testing.expectEqual(42, entry.artifact_catalog_revision);
    entry.opened_for_historical_apply = false;
    entry.observeInstalledCatalog(controls);
    try std.testing.expectEqual(43, entry.artifact_catalog_revision);
}

test "owner descriptor catalog watermark fences delayed model replay opens without warming cold shards" {
    const Source = ProvisionedKernelOwnerSource;
    const a = std.testing.allocator;
    const Fixture = struct {
        captures: u32 = 0,
        releases: u32 = 0,
        revision: u64 = 42,
        catch_up: bool = false,
        const old_tables = [_]@import("../metadata/table_manager.zig").TableRecord{.{ .table_id = 1, .name = "docs", .schema_json = "{}", .indexes_json = "{\"old\":{}}" }};
        const tables = [_]@import("../metadata/table_manager.zig").TableRecord{.{ .table_id = 1, .name = "docs", .schema_json = "{}", .indexes_json = "{}" }};
        const ranges = [_]@import("../metadata/table_manager.zig").RangeRecord{
            .{ .table_id = 1, .group_id = 2, .range_id = 2, .start_key = "", .end_key = "m" },
            .{ .table_id = 1, .group_id = 3, .range_id = 3, .start_key = "m" },
        };
        fn capture(ptr: *anyopaque, _: []const u8, _: ?u64) !metadata_api.CatalogRoutingSnapshot {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.captures += 1;
            const revision = self.revision;
            if (self.catch_up) self.revision = 42;
            return .{ .metadata_group_id = 11, .catalog_revision = revision, .tables = @constCast(if (revision < 42) &old_tables else &tables), .ranges = @constCast(&ranges) };
        }
        fn release(ptr: *anyopaque, _: *metadata_api.CatalogRoutingSnapshot) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.releases += 1;
        }
    };
    var f: Fixture = .{};
    var vtable = table_catalog.emptyCatalogSource().vtable.*;
    vtable.linearizable_table_routing_snapshot = Fixture.capture;
    vtable.free_routing_snapshot = Fixture.release;
    var source = Source.init(a, "/unused", .{ .ptr = &f, .vtable = &vtable }, read_gate.alreadyReadSafeBarrier());
    defer source.deinit();

    try Source.refreshArtifactPublishers(&source, a, "docs", 1, .{});
    try std.testing.expectEqual(@as(u32, 1), f.captures);
    try std.testing.expectEqual(f.captures, f.releases);
    try std.testing.expectEqual(0, source.entries.items.len);
    for ([_]u64{ 2, 3 }) |group| {
        const current = source.catalog_observations.get(group) orelse return error.TestUnexpectedResult;
        try std.testing.expectEqual(f.revision, current.revision);
        try std.testing.expectError(error.StorageKernelOwnerStaleDescriptor, source.acquireDescriptorOnce(group, "docs", "/unused", .{
            .lsm_root_generation = 7,
            .identity = .{ .table_id = 1, .shard_id = group, .range_id = group },
            .schema_json = "{}",
            .indexes_json = "{\"old\":{}}",
        }, .shared, .resident, .{ .catalog_observation = .{ .metadata_group_id = 11, .revision = 41 } }));
    }
    // A racing admission has already moved the floor past our capture.
    // Cold groups have no publisher to refresh and must stay cold.
    f.revision = 40;
    try Source.refreshArtifactPublishers(&source, a, "docs", 1, .{});
    try std.testing.expectEqual(@as(u32, 2), f.captures);
    try std.testing.expectEqual(@as(u64, 42), source.catalog_observations.get(2).?.revision);
    try std.testing.expectEqual(0, source.entries.items.len);

    // A resident publisher, however, must see a matching descriptor. It
    // takes a fresh point snapshot after dropping the stale admission.
    var entry: Source.Entry = .{
        .group_id = 2,
        .table_name = @constCast("docs"),
        .generation = table_reads.backend_current_root_generation,
        .identity = .{ .table_id = 1, .shard_id = 2, .range_id = 2 },
        .schema_json = @constCast("{}"),
        .indexes_json = @constCast("{}"),
        .restore_bootstrap_json = @constCast(""),
        .initial_child_bootstrap_json = @constCast(""),
        .owner = undefined,
        .table_storage = Fixture.tables[0].storage,
        .initial_range = .{ .start = "", .end = "m" },
        .active_users = 1,
        .resident = true,
    };
    try source.entries.append(a, &entry);
    defer _ = source.entries.pop();
    f.catch_up = true;
    try Source.refreshArtifactPublishers(&source, a, "docs", 1, .{});
    try std.testing.expectEqual(@as(u32, 4), f.captures);
    try std.testing.expect(!entry.retired and entry.active_users == 1);
    f.catch_up = false;
    f.revision = 40;
    try std.testing.expectError(error.StorageKernelOwnerStaleDescriptor, Source.refreshArtifactPublishers(&source, a, "docs", 1, .{}));
    try std.testing.expectEqual(f.captures, f.releases);
    try std.testing.expectEqual(@as(u64, 42), source.catalog_observations.get(2).?.revision);
}

test "owner descriptor catalog watermark fences index-only regressions across owner close" {
    const Source = ProvisionedKernelOwnerSource;
    var source = Source.init(std.testing.allocator, "/unused", table_catalog.emptyCatalogSource(), read_gate.alreadyReadSafeBarrier());
    defer source.entries.deinit(std.testing.allocator);
    defer source.catalog_observations.deinit(std.testing.allocator);
    var entry: Source.Entry = .{
        .group_id = 1,
        .table_name = @constCast("docs"),
        .generation = 7,
        .identity = .{ .table_id = 1, .shard_id = 2, .range_id = 3 },
        .schema_json = @constCast("{}"),
        .indexes_json = @constCast("{\"model_a\":{},\"model_b\":{}}"),
        .restore_bootstrap_json = @constCast(""),
        .initial_child_bootstrap_json = @constCast(""),
        .owner = undefined,
        .resident = true,
    };
    try source.entries.append(std.testing.allocator, &entry);
    var descriptor: descriptor_contract.Descriptor = .{
        .lsm_root_generation = entry.generation,
        .identity = entry.identity,
        .schema_json = entry.schema_json,
        .indexes_json = entry.indexes_json,
    };
    var controls: Source.ReadControls = .{ .catalog_observation = .{ .metadata_group_id = 11, .revision = 42 } };
    {
        var lease = try source.acquireDescriptorOnce(1, "docs", "/unused", descriptor, .shared, .resident, controls);
        defer lease.deinit();
        try std.testing.expectEqual(@as(u64, 42), source.catalog_observations.get(1).?.revision);
    }
    // Only the index catalog changed. Both schema and physical root remain
    // equal, so the schema-version safeguard cannot detect this delayed DDL.
    controls.catalog_observation.?.revision = 41;
    for ([_]bool{ false, true }) |restored| {
        entry.restore = if (restored) .{ .backup_id = "backup", .location = "file:///backup", .snapshot_path = "snapshot", .artifact_sha256 = "digest" } else null;
        var lease = try source.acquireDescriptorOnce(1, "docs", "/unused", descriptor, .shared, .resident, controls);
        defer lease.deinit();
        try std.testing.expectEqual(@as(u64, 42), source.catalog_observations.get(1).?.revision);
    }
    entry.restore = null;
    descriptor.indexes_json = "{\"model_a\":{}}";
    for ([_]u64{ 41, 0 }) |revision| {
        controls.catalog_observation.?.revision = revision;
        for ([_]Source.LeaseAdmission{ .shared, .exclusive, .exclusive_if_idle }) |admission| {
            try std.testing.expectError(error.StorageKernelOwnerStaleDescriptor, source.acquireDescriptorOnce(1, "docs", "/unused", descriptor, admission, .resident, controls));
            try std.testing.expect(!entry.retired);
        }
        // Legacy snapshots cannot reset an ordered watermark or replace a
        // changed definition; the adapter must find a revisioned peer.
        try std.testing.expectEqual(@as(u64, 42), source.catalog_observations.get(1).?.revision);
    }
    // Committed Raft entries still use their exact historical descriptor;
    // they must not acquire current-catalog authority or lower this watermark.
    controls.historical_raft_apply = true;
    entry.active_users = 1;
    try std.testing.expectError(error.StorageKernelOwnerTransitionRequired, source.acquireDescriptorOnce(1, "docs", "/unused", descriptor, .exclusive, .resident, controls));
    try std.testing.expect(entry.retired);
    try std.testing.expectEqual(@as(u64, 42), source.catalog_observations.get(1).?.revision);
    controls.historical_raft_apply = false;
    // Owner retirement releases the registry mutex while draining the runtime.
    // The observation must survive that gap rather than live on the entry.
    source.entries.clearRetainingCapacity();
    try std.testing.expectError(error.StorageKernelOwnerStaleDescriptor, source.acquireDescriptorOnce(1, "docs", "/unused", descriptor, .shared, .resident, controls));
    try std.testing.expectEqual(@as(u64, 42), source.catalog_observations.get(1).?.revision);
    // Catalog observations must never alter the existing replicated wire.
    const wire = try std.json.Stringify.valueAlloc(std.testing.allocator, descriptor, .{});
    defer std.testing.allocator.free(wire);
    try std.testing.expect(std.mem.indexOf(u8, wire, "catalog_observation") == null);
}

test "owner descriptor changes do not retire a live owner for an older schema version" {
    const Source = ProvisionedKernelOwnerSource;
    try std.testing.expectEqual(@as(?u32, 7), Source.schemaVersionFromJson("{\"default_type\":\"_default\",\"types\":{\"a\":{\"version\":1}},\"version\":7}"));
    try std.testing.expectEqual(@as(?u32, null), Source.schemaVersionFromJson("old schema"));
    try std.testing.expect(Source.schemaVersionRegresses("{\"version\":7}", "{\"version\":6}"));
    try std.testing.expect(!Source.schemaVersionRegresses("{\"version\":7}", "{\"version\":8}"));
    try std.testing.expect(!Source.schemaVersionRegresses("{\"version\":7}", "{\"version\":7}"));
    try std.testing.expect(!Source.schemaVersionRegresses("old schema", "{\"version\":1}"));

    for ([_]Source.LeaseAdmission{ .shared, .exclusive }) |admission| {
        var source = Source.init(std.testing.allocator, "/unused", table_catalog.emptyCatalogSource(), read_gate.alreadyReadSafeBarrier());
        defer source.entries.deinit(std.testing.allocator);
        var entry: Source.Entry = .{
            .group_id = 1,
            .table_name = @constCast("docs"),
            .generation = 7,
            .identity = .{ .table_id = 1, .shard_id = 2, .range_id = 3 },
            .schema_json = @constCast("{\"version\":7,\"default_type\":\"_default\"}"),
            .indexes_json = @constCast("{}"),
            .restore_bootstrap_json = @constCast(""),
            .initial_child_bootstrap_json = @constCast(""),
            .owner = undefined,
            .active_users = 1,
            .resident = true,
        };
        try source.entries.append(std.testing.allocator, &entry);
        var descriptor: descriptor_contract.Descriptor = .{
            .lsm_root_generation = entry.generation,
            .identity = entry.identity,
            .schema_json = "{\"version\":6,\"default_type\":\"_default\"}",
            .indexes_json = entry.indexes_json,
        };
        // A stale caller (schema captured before the current publication)
        // is turned away without closing admission for current readers.
        try std.testing.expectError(error.StorageKernelOwnerStaleDescriptor, source.acquireDescriptorOnce(1, "docs", "/unused", descriptor, admission, .resident, .{}));
        try std.testing.expect(!entry.retired);
        try std.testing.expectError(error.StorageKernelOwnerStaleDescriptor, source.acquireDescriptorWithMode(1, "docs", "/unused", descriptor, admission == .exclusive, .resident, .{}));
        try std.testing.expect(!entry.retired);
        // A newer schema still closes admission so the drain can complete.
        descriptor.schema_json = "{\"version\":8,\"default_type\":\"_default\"}";
        try std.testing.expectError(error.StorageKernelOwnerTransitionRequired, source.acquireDescriptorOnce(1, "docs", "/unused", descriptor, admission, .resident, .{}));
        try std.testing.expect(entry.retired);
        try std.testing.expectEqual(@as(usize, 1), entry.active_users);
    }

    var source = Source.init(std.testing.allocator, "/unused", table_catalog.emptyCatalogSource(), read_gate.alreadyReadSafeBarrier());
    defer source.entries.deinit(std.testing.allocator);
    var entry: Source.Entry = .{
        .group_id = 1,
        .table_name = @constCast("docs"),
        .generation = 7,
        .identity = .{ .table_id = 1, .shard_id = 2, .range_id = 3 },
        .schema_json = @constCast("{\"version\":7}"),
        .indexes_json = @constCast("{}"),
        .restore_bootstrap_json = @constCast(""),
        .initial_child_bootstrap_json = @constCast(""),
        .owner = undefined,
        .active_users = 0,
        .resident = true,
    };
    try source.entries.append(std.testing.allocator, &entry);
    const stale: descriptor_contract.Descriptor = .{
        .lsm_root_generation = entry.generation,
        .identity = entry.identity,
        .schema_json = "{\"version\":6}",
        .indexes_json = entry.indexes_json,
    };
    try std.testing.expectError(error.StorageKernelOwnerStaleDescriptor, source.acquireDescriptorOnce(1, "docs", "/unused", stale, .shared, .resident, .{}));
    try std.testing.expectError(error.StorageKernelOwnerStaleDescriptor, source.acquireDescriptor(1, "docs", "/unused", stale));
    try std.testing.expect(!entry.retired);
    try std.testing.expectEqual(@as(usize, 0), entry.active_users);
}

test "startup promotion accounts for deferred apply releases but fences active readers" {
    const Source = ProvisionedKernelOwnerSource;
    var source = Source.init(std.testing.allocator, "/unused", table_catalog.emptyCatalogSource(), read_gate.alreadyReadSafeBarrier());
    defer source.entries.deinit(std.testing.allocator);
    var entry: Source.Entry = .{
        .group_id = 1,
        .table_name = @constCast("docs"),
        .generation = 7,
        .identity = .{ .table_id = 1, .shard_id = 2, .range_id = 3 },
        .schema_json = @constCast("schema"),
        .indexes_json = @constCast("indexes"),
        .restore_bootstrap_json = @constCast(""),
        .initial_child_bootstrap_json = @constCast(""),
        .owner = undefined,
        .active_users = 1,
        .resident = true,
    };

    var descriptor: Source.LoadedDescriptor = .{
        .path = @constCast("/unused"),
        .generation = entry.generation,
        .identity = entry.identity,
        .schema_json = entry.schema_json,
        .indexes_json = entry.indexes_json,
    };
    var publication: Source.StartupOwnerPublication = .{
        .source = &source,
        .group = 1,
        .table = "docs",
        .descriptor = &descriptor,
        .options = .{},
        .trace_id = null,
    };
    var pin: Source.Lease = .{ .source = &source, .entry = &entry };
    defer pin.deinit();
    // One preparation pin, one live reader and an apply pin released before
    // the control worker runs. Only the reader may hold up publication.
    entry.active_users = 3;
    source.release(&entry, false, true);
    try std.testing.expectEqualStrings("other_owner_leases", publication.tryPromote(&pin).?);
    source.release(&entry, false, false);
    try std.testing.expect(publication.tryPromote(&pin) == null);
    try std.testing.expect(pin.exclusive);
    try std.testing.expectEqual(@as(usize, 1), entry.active_users);
}

test "scheduled repair admission yields to readers and reuses exact configured generation" {
    const Source = ProvisionedKernelOwnerSource;
    var source = Source.init(std.testing.allocator, "/unused", table_catalog.emptyCatalogSource(), read_gate.alreadyReadSafeBarrier());
    defer source.entries.deinit(std.testing.allocator);
    var entry: Source.Entry = .{
        .group_id = 1,
        .table_name = @constCast("docs"),
        .generation = 7,
        .identity = .{ .table_id = 1, .shard_id = 2, .range_id = 3 },
        .schema_json = @constCast("schema"),
        .indexes_json = @constCast("indexes"),
        .restore_bootstrap_json = @constCast(""),
        .initial_child_bootstrap_json = @constCast(""),
        .owner = undefined,
        .active_users = 1,
        .resident = true,
    };
    try source.entries.append(std.testing.allocator, &entry);
    const descriptor: descriptor_contract.Descriptor = .{
        .lsm_root_generation = 7,
        .identity = entry.identity,
        .schema_json = entry.schema_json,
        .indexes_json = entry.indexes_json,
    };
    try std.testing.expect((try source.acquireDescriptorForReconcile(1, "docs", "/unused", descriptor, false, .transient, .{})) == null);
    try std.testing.expect(!entry.exclusive_pending);
    try std.testing.expect(Source.tryReserveEntryLeaseLocked(&entry, .shared));
    entry.active_users -= 1;
    entry.repair_target = @constCast("text");
    entry.repair_configuration = .{ .state = .busy, .repair_remaining = 1 };
    var repair = source.tryAcquireConfiguredRepair(1, "docs", descriptor, "text", null).?;
    try std.testing.expect(!repair.lease.exclusive);
    try std.testing.expectEqual(@as(usize, 2), entry.active_users);
    repair.lease.deinit();
    try std.testing.expect(source.tryAcquireConfiguredRepair(1, "docs", descriptor, "other", null) == null);
    var changed = descriptor;
    changed.schema_json = "new schema";
    try std.testing.expect(source.tryAcquireConfiguredRepair(1, "docs", changed, "text", null) == null);
    entry.repair_target = null;
    var ordinary = source.tryAcquireConfiguredRepair(1, "docs", descriptor, null, null).?;
    try std.testing.expect(!ordinary.lease.exclusive);
    ordinary.lease.deinit();
    changed = descriptor;
    changed.lsm_root_generation += 1;
    try std.testing.expect(source.tryAcquireConfiguredRepair(1, "docs", changed, null, null) == null);
    changed = descriptor;
    changed.restore_cancel_recovery = true;
    try std.testing.expect(source.tryAcquireConfiguredRepair(1, "docs", changed, null, null) == null);
    entry.repair_configuration = .{ .state = .complete };
    try std.testing.expect(source.tryAcquireConfiguredRepair(1, "docs", descriptor, "text", .{ .revision = 14 }) == null);
    try std.testing.expect(source.tryAcquireConfiguredRepair(1, "docs", descriptor, "", null) == null);
    var named = source.tryAcquireConfiguredRepair(1, "docs", descriptor, "text", null).?;
    try std.testing.expectEqual(@as(usize, 2), entry.active_users);
    named.lease.deinit();
}

// The fake clock controls only the publication wait. Owners below use the real
// compiled storage kernel, including worker shutdown and registry removal.
const PublicationWaitTest = struct {
    now_ns: i96 = 0,
    sleeps: usize = 0,
    lease: ?*ProvisionedKernelOwnerSource.Lease = null,
    cancel: ?*std.atomic.Value(bool) = null,

    fn now(ptr: ?*anyopaque, _: std.Io.Clock) std.Io.Timestamp {
        const self: *@This() = @ptrCast(@alignCast(ptr.?));
        return .{ .nanoseconds = self.now_ns };
    }

    fn sleep(ptr: ?*anyopaque, _: std.Io.Timeout) std.Io.Cancelable!void {
        const self: *@This() = @ptrCast(@alignCast(ptr.?));
        self.sleeps += 1;
        self.now_ns += std.time.ns_per_ms;
        if (self.lease) |lease| {
            lease.deinit();
            self.lease = null;
        }
        if (self.cancel) |signal| signal.store(true, .release);
    }

    fn io(self: *@This(), vtable: *std.Io.VTable) std.Io {
        vtable.* = std.testing.io.vtable.*;
        vtable.now = now;
        vtable.sleep = sleep;
        return .{ .userdata = self, .vtable = vtable };
    }
};

test "prepared owner lease admission reports storage contention without Raft" {
    const Source = ProvisionedKernelOwnerSource;
    var source = Source.init(std.testing.allocator, ".zig-cache/tmp/unopened-owner-admission", table_catalog.emptyCatalogSource(), read_gate.alreadyReadSafeBarrier());
    defer source.deinit();
    {
        Source.lock(&source.mutex);
        defer source.mutex.unlock();
        try std.testing.expectError(error.StorageOwnerAdmissionPending, source.acquirePreparedOwner(1, "docs"));
    }
    // A not-yet-prepared owner yields the same admission contract without
    // opening a database or requiring a Raft runtime on the calling thread.
    try std.testing.expectError(error.StorageOwnerAdmissionPending, source.acquirePreparedOwner(1, "docs"));
}

test "publication drains existing readers status and maintenance before reopening admission" {
    const alloc = std.testing.allocator;
    const Source = ProvisionedKernelOwnerSource;
    for ([_]enum { reader, status, maintenance }{ .reader, .status, .maintenance }) |history| {
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();
        const path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/owner", .{tmp.sub_path});
        defer alloc.free(path);
        var source = Source.init(alloc, path, table_catalog.emptyCatalogSource(), read_gate.alreadyReadSafeBarrier());
        defer source.deinit();
        const descriptor: descriptor_contract.Descriptor = .{
            .lsm_root_generation = table_reads.backend_current_root_generation,
            .identity = .{ .table_id = 1, .shard_id = 1, .range_id = 1 },
        };
        var original = try source.acquireDescriptor(1, "docs", path, descriptor);
        defer original.deinit();
        var held: Source.Lease = undefined;
        var maintenance: ?[]Source.Lease = null;
        defer if (maintenance) |leases| source.releaseMaintenanceLeases(leases);
        switch (history) {
            .reader => held = try source.acquireDescriptor(1, "docs", path, descriptor),
            .status => {
                Source.lock(&source.mutex);
                held = source.borrowEntryLocked(original.entry) catch |err| {
                    source.mutex.unlock();
                    return err;
                };
                source.mutex.unlock();
            },
            .maintenance => {
                maintenance = (try source.snapshotOwnerLeases(false, false)).?;
                try std.testing.expectEqual(@as(usize, 1), maintenance.?.len);
            },
        }
        const borrower = if (maintenance) |leases| &leases[0] else &held;
        defer borrower.deinit();
        original.deinit();
        // Force publication to see a live user, then release it at the first
        // cooperative wait. The old implementation returned StorageBusy here.
        var wait = PublicationWaitTest{ .lease = borrower };
        var vtable: std.Io.VTable = undefined;
        var publication = try source.snapshotSource().beginPublication(.{
            .io = wait.io(&vtable),
            .group_id = 1,
            .table_name = "docs",
        });
        defer publication.deinit();
        try std.testing.expectEqual(@as(usize, 1), wait.sleeps);
        try std.testing.expectEqual(@as(usize, 0), source.ownerCountForTest());
        // With no Entry remaining, the independent gate still excludes open
        // and prepared apply until the publisher completes commit/rollback.
        try std.testing.expectError(error.StorageReadTemporarilyUnavailable, source.acquireDescriptor(1, "docs", path, descriptor));
        try std.testing.expectError(error.StorageOwnerAdmissionPending, source.acquirePreparedOwner(1, "docs"));
        try std.testing.expectError(error.StorageBusy, source.snapshotSource().beginPublication(.{
            .io = wait.io(&vtable),
            .group_id = 1,
            .table_name = "docs",
        }));
        const excluded = (try source.snapshotOwnerLeases(false, false)).?;
        defer source.releaseMaintenanceLeases(excluded);
        try std.testing.expectEqual(@as(usize, 0), excluded.len);
        publication.deinit();
        var replacement = try source.acquireDescriptor(1, "docs", path, descriptor);
        defer replacement.deinit();
        try std.testing.expectEqual(@as(u64, 2), source.cacheStats().miss_count);
    }
}

test "maintenance on one owner does not pin another owner against publication" {
    const alloc = std.testing.allocator;
    const Source = ProvisionedKernelOwnerSource;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}", .{tmp.sub_path});
    defer alloc.free(root);
    var source = Source.init(alloc, root, table_catalog.emptyCatalogSource(), read_gate.alreadyReadSafeBarrier());
    defer source.deinit();

    for ([_]struct { group_id: u64, name: []const u8 }{
        .{ .group_id = 1, .name = "busy" },
        .{ .group_id = 2, .name = "restoring" },
    }) |owner| {
        const path = try std.fmt.allocPrint(alloc, "{s}/group-{d}/table-db", .{ root, owner.group_id });
        defer alloc.free(path);
        var lease = try source.acquireDescriptor(owner.group_id, owner.name, path, .{
            .lsm_root_generation = table_reads.backend_current_root_generation,
            .identity = .{ .table_id = owner.group_id, .shard_id = owner.group_id, .range_id = owner.group_id },
        });
        lease.deinit();
    }

    const limit = source.maintenanceEntryLimit(false).?;
    var cursor: usize = 0;
    var slow_maintenance = source.nextMaintenanceLease(&cursor, limit, false, true).?;
    defer slow_maintenance.deinit();
    try std.testing.expectEqual(@as(u64, 1), slow_maintenance.entry.group_id);

    var wait = PublicationWaitTest{};
    var vtable: std.Io.VTable = undefined;
    var publication = try source.snapshotSource().beginPublication(.{
        .io = wait.io(&vtable),
        .group_id = 2,
        .table_name = "restoring",
        .drain_timeout_ns = std.time.ns_per_ms,
    });
    defer publication.deinit();
    try std.testing.expectEqual(@as(usize, 0), wait.sleeps);
    try std.testing.expectEqual(@as(u64, 1), slow_maintenance.entry.group_id);
}

test "publication cancellation and timeout release admission without invalidating borrowers" {
    const alloc = std.testing.allocator;
    const Source = ProvisionedKernelOwnerSource;
    for ([_]bool{ false, true }) |cancel| {
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();
        const path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/owner", .{tmp.sub_path});
        defer alloc.free(path);
        var source = Source.init(alloc, path, table_catalog.emptyCatalogSource(), read_gate.alreadyReadSafeBarrier());
        defer source.deinit();
        const descriptor: descriptor_contract.Descriptor = .{
            .lsm_root_generation = table_reads.backend_current_root_generation,
            .identity = .{ .table_id = 1, .shard_id = 1, .range_id = 1 },
        };
        var borrower = try source.acquireDescriptor(1, "docs", path, descriptor);
        defer borrower.deinit();
        var signal = std.atomic.Value(bool).init(false);
        var wait = PublicationWaitTest{ .cancel = if (cancel) &signal else null };
        var vtable: std.Io.VTable = undefined;
        try std.testing.expectError(if (cancel) error.Canceled else error.StorageBusy, source.snapshotSource().beginPublication(.{
            .io = wait.io(&vtable),
            .group_id = 1,
            .table_name = "docs",
            .cancellation = .fromAtomic(&signal),
            .drain_timeout_ns = std.time.ns_per_ms,
        }));
        try std.testing.expectEqual(@as(usize, 1), wait.sleeps);
        try std.testing.expectEqual(@as(usize, 0), source.publications.items.len);
        try std.testing.expectEqual(@as(usize, 1), source.ownerCountForTest());
        try std.testing.expectEqual(@as(usize, 1), borrower.entry.active_users);
        borrower.deinit();
        var replacement = try source.acquireDescriptor(1, "docs", path, descriptor);
        defer replacement.deinit();
    }
}

test "owner recovery bulk callback preserves bounded identities and uncertain status" {
    const Recorder = struct {
        calls: usize = 0,
        failure: ?anyerror = null,
        fn options(_: *anyopaque) transaction_recovery_source.Options {
            return .{};
        }
        fn owns(_: *anyopaque, _: []const u8) bool {
            return true;
        }
        fn resolve(_: *anyopaque, _: @import("antfly_local_sources").storage_db_types.TxnId, _: []const u8, _: @import("antfly_local_sources").storage_db_types.TxnStatus, _: u64) !void {}
        fn single(_: *anyopaque, _: @import("antfly_local_sources").storage_db_types.TxnId, _: []const u8, _: []const u8) !void {
            return error.TestUnexpectedSingle;
        }
        fn cleanup(_: *anyopaque, _: @import("antfly_local_sources").storage_db_types.TxnId, _: []const u8, _: u64, _: u64) !void {}
        fn many(ptr: *anyopaque, txn: @import("antfly_local_sources").storage_db_types.TxnId, owner: []const u8, participants: []const []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            try std.testing.expectEqual(@as([16]u8, @splat(4)), txn);
            try std.testing.expectEqualStrings("owner", owner);
            try std.testing.expectEqual(@as(usize, 2), participants.len);
            try std.testing.expectEqualStrings("first", participants[0]);
            try std.testing.expectEqualStrings("second", participants[1]);
            if (self.failure) |err| return err;
        }
    };
    var recorder: Recorder = .{};
    var owner: ProvisionedKernelOwnerSource = undefined;
    owner.transaction_recovery_source = .{ .ptr = &recorder, .vtable = &.{ .options = Recorder.options, .owns = Recorder.owns, .resolve = Recorder.resolve, .acknowledge = Recorder.single, .acknowledge_many = Recorder.many, .cleanup = Recorder.cleanup } };
    const txn: abi.TxnId = .{ .bytes = @splat(4) };
    const participants = [_]abi.BorrowedBytes{ .fromSlice("first"), .fromSlice("second") };
    try std.testing.expectEqual(abi.Status.ok, ProvisionedKernelOwnerSource.transactionRecoveryAcknowledgeMany(&owner, &txn, .fromSlice("owner"), &participants, participants.len));
    for ([_]anyerror{ error.UnsupportedOperation, error.UnsupportedRaftBatchProtocolVersion, error.RaftBatchWriteOutcomeUnknown }) |err| {
        recorder.failure = err;
        try std.testing.expectEqual(kernel_error_identity.statusFromError(err), ProvisionedKernelOwnerSource.transactionRecoveryAcknowledgeMany(&owner, &txn, .fromSlice("owner"), &participants, participants.len));
    }
    try std.testing.expectEqual(abi.Status.invalid_argument, ProvisionedKernelOwnerSource.transactionRecoveryAcknowledgeMany(&owner, &txn, .fromSlice("owner"), &participants, 65));
    try std.testing.expectEqual(abi.Status.invalid_argument, ProvisionedKernelOwnerSource.transactionRecoveryAcknowledgeMany(&owner, &txn, .fromSlice("owner"), null, 2));
    try std.testing.expectEqual(@as(usize, 4), recorder.calls);
}

test "source owner retains producer completion debt after replay catches up" {
    var sources = [_]db_types.IndexSourceReplayStatus{.{ .artifact_name = "kg", .producer_complete = false }};
    var indexes = [_]db_types.DBIndexStats{.{ .name = "graph", .kind = .graph, .source_replay = &sources }};
    var status: runtime_status.LocalTableRuntimeStatus = .{ .group_id = 7, .stats = .{ .indexes = &indexes } };
    try std.testing.expect(ProvisionedKernelOwnerSource.runtimeStatusNeedsResidentOwner(status));
    sources[0].producer_complete = true;
    try std.testing.expect(!ProvisionedKernelOwnerSource.runtimeStatusNeedsResidentOwner(status));
    status.stats.resolution = .{ .target_sequence = 2, .applied_sequence = 1 };
    try std.testing.expect(ProvisionedKernelOwnerSource.runtimeStatusNeedsResidentOwner(status));
    status.stats.resolution.applied_sequence = 2;
    try std.testing.expect(!ProvisionedKernelOwnerSource.runtimeStatusNeedsResidentOwner(status));
}

test "source owner target fence always schedules a status observation" {
    const Hook = struct {
        calls: usize = 0,
        fn changed(ptr: *anyopaque, table: []const u8, kind: table_writes.ProvisionedTableWriteSource.LocalChangeKind) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            std.debug.assert(std.mem.eql(u8, table, "docs") and kind == .runtime_status);
            self.calls += 1;
        }
    };
    var hook: Hook = .{};
    var source = ProvisionedKernelOwnerSource.init(std.testing.allocator, "unused", undefined, read_gate.alreadyReadSafeBarrier());
    source.runtime_status_change_hook = .{ .ptr = &hook, .on_change = Hook.changed };
    ProvisionedKernelOwnerSource.targetAdvanced(&source, .fromSlice("docs"), 7, 4, 1, .{});
    try std.testing.expectEqual(@as(usize, 1), hook.calls);
}

test "source owner observations require current catalog and physical identity" {
    const Source = ProvisionedKernelOwnerSource;
    var entry: Source.Entry = .{
        .group_id = 1,
        .table_name = @constCast("docs"),
        .generation = 7,
        .identity = .{ .table_id = 1, .shard_id = 2, .range_id = 3 },
        .schema_json = @constCast("{\"version\":1}"),
        .indexes_json = @constCast("{}"),
        .restore_bootstrap_json = @constCast(""),
        .initial_child_bootstrap_json = @constCast(""),
        .owner = undefined,
        .opened_for_historical_apply = true,
    };
    var descriptor: Source.LoadedDescriptor = .{
        .path = @constCast("/unused"),
        .generation = entry.generation,
        .identity = entry.identity,
        .schema_json = @constCast("{\"version\":2}"),
        .indexes_json = @constCast("{\"links\":{\"type\":\"graph\"}}"),
    };
    try std.testing.expect(!Source.residentObservationMatches(&entry, &descriptor));
    descriptor.schema_json = entry.schema_json;
    descriptor.indexes_json = entry.indexes_json;
    try std.testing.expect(!Source.residentObservationMatches(&entry, &descriptor));
    entry.opened_for_historical_apply = false;
    try std.testing.expect(Source.residentObservationMatches(&entry, &descriptor));
    descriptor.generation += 1;
    try std.testing.expect(!Source.residentObservationMatches(&entry, &descriptor));
    descriptor.generation = entry.generation;
    descriptor.identity.table_id += 1;
    try std.testing.expect(!Source.residentObservationMatches(&entry, &descriptor));
    descriptor.identity = entry.identity;
    descriptor.initial_range = .{ .start = "a", .end = "z" };
    try std.testing.expect(!Source.residentObservationMatches(&entry, &descriptor));
    descriptor.initial_range = null;
    descriptor.table_storage = .{ .dense_embeddings = .vector_store };
    try std.testing.expect(!Source.residentObservationMatches(&entry, &descriptor));
    descriptor.table_storage = null;
    entry.retired = true;
    try std.testing.expect(!Source.residentObservationMatches(&entry, &descriptor));
}

test "candidate callback bridge retains batch binding bulk reads and release ownership" {
    const Candidate = runtime_callbacks.CandidateSource;
    const Fixture = struct {
        begins: usize = 0,
        releases: usize = 0,
        bulk: usize = 0,
        seen: usize = 0,
        fn get(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const u8) !?[]u8 {
            return error.TestUnexpectedSingle;
        }
        fn bound(_: *anyopaque, table: []const u8) !?[]const u8 {
            try std.testing.expectEqualStrings("entities", table);
            return "table:pinned";
        }
        fn begin(ptr: *anyopaque, _: std.mem.Allocator, tables: []const []const u8) !Candidate.Batch {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqual(@as(usize, 1), tables.len);
            try std.testing.expectEqualStrings("entities", tables[0]);
            self.begins += 1;
            return .{ .source = .{ .ptr = self, .vtable = &.{ .get = get, .get_many = many, .bound_table = bound } }, .release = release };
        }
        fn release(ptr: *anyopaque, _: std.mem.Allocator) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.releases += 1;
        }
        fn many(ptr: *anyopaque, _: std.mem.Allocator, table: []const u8, keys: []const []const u8, ctx: *anyopaque, consumer: Candidate.Consume) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.bulk += 1;
            try std.testing.expectEqualStrings("entities", table);
            for (keys) |key| try consumer(ctx, key, "{}");
        }
        fn consume(ptr: ?*anyopaque, _: abi.BorrowedBytes, value: abi.BorrowedBytes) callconv(.c) abi.Status {
            const self: *@This() = @ptrCast(@alignCast(ptr.?));
            if (!std.mem.eql(u8, value.slice(), "{}")) return .invalid_argument;
            self.seen += 1;
            return .ok;
        }
    };
    var fixture: Fixture = .{};
    var bridge: ProvisionedKernelOwnerSource.CandidateBridge = .{ .alloc = std.testing.allocator, .source = .{ .ptr = &fixture, .vtable = &.{ .get = Fixture.get, .begin_batch = Fixture.begin } } };
    const root = bridge.config();
    const tables = [_]abi.BorrowedBytes{.fromSlice("entities")};
    var batch: abi.ResolutionCandidateConfig = .{};
    try std.testing.expectEqual(abi.Status.ok, root.begin_batch_fn.?(root.callback_ctx, &tables, 1, &batch));
    defer batch.release_fn.?(batch.callback_ctx);
    var physical: abi.BorrowedBytes = .{};
    try std.testing.expectEqual(abi.Status.ok, batch.bound_table_fn.?(batch.callback_ctx, .fromSlice("entities"), &physical));
    try std.testing.expectEqualStrings("table:pinned", physical.slice());
    const keys = [_]abi.BorrowedBytes{ .fromSlice("a"), .fromSlice("b") };
    try std.testing.expectEqual(abi.Status.ok, batch.get_many_fn.?(batch.callback_ctx, .fromSlice("entities"), &keys, keys.len, &fixture, Fixture.consume));
    try std.testing.expectEqual(@as(usize, 1), fixture.begins);
    try std.testing.expectEqual(@as(usize, 1), fixture.bulk);
    try std.testing.expectEqual(@as(usize, 2), fixture.seen);
    try std.testing.expectEqual(@as(usize, 0), fixture.releases);
}

test "storage owner entity sink bridge preserves curation capability and missing-row policy" {
    const Fixture = struct {
        supported: bool = true,
        seen: bool = false,
        fn supports(ptr: *anyopaque) anyerror!bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.supported;
        }
        fn upsert(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const u8, _: []const u8) anyerror!void {}
        fn batch(ptr: *anyopaque, _: std.mem.Allocator, entries: []const runtime_callbacks.EntityUpsert) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqual(@as(usize, 1), entries.len);
            try std.testing.expect(entries[0].skip_if_missing);
            try std.testing.expectEqualStrings("table:7", entries[0].storage_table.?);
            self.seen = true;
        }
    };
    var fixture: Fixture = .{};
    var source = ProvisionedKernelOwnerSource.init(std.testing.allocator, "/unused", table_catalog.emptyCatalogSource(), read_gate.alreadyReadSafeBarrier());
    defer source.deinit();
    _ = source.withRuntimeHooks(null, .{ .ptr = &fixture, .vtable = &.{ .upsert = Fixture.upsert, .upsert_batch = Fixture.batch, .supports_curation = Fixture.supports } }, null);
    const hooks = source.runtimeHooksConfig();
    var supported: u8 = 0;
    try std.testing.expectEqual(abi.Status.ok, hooks.entity_sink.supports_curation_fn.?(hooks.entity_sink.callback_ctx, &supported));
    try std.testing.expectEqual(@as(u8, 1), supported);
    fixture.supported = false;
    try std.testing.expectEqual(abi.Status.ok, hooks.entity_sink.supports_curation_fn.?(hooks.entity_sink.callback_ctx, &supported));
    try std.testing.expectEqual(@as(u8, 0), supported);
    const entries = [_]abi.EntityUpsert{.{ .table = .fromSlice("entities"), .storage_table = .fromSlice("table:7"), .key = .fromSlice("entity/retired"), .doc_json = .fromSlice("{}"), .skip_if_missing = 1 }};
    try std.testing.expectEqual(abi.Status.ok, hooks.entity_sink.upsert_batch_fn.?(hooks.entity_sink.callback_ctx, &entries, entries.len));
    try std.testing.expect(fixture.seen);
}

test "source owner deferred graph cut rejects paging and failed quorum finalization" {
    const Fixture = struct {
        checks: usize = 0,
        fn validate(ptr: *anyopaque, _: u64, _: read_gate.ReadSafetyBarrier.FrozenProof, _: ?u64, _: @import("antfly_cancellation").CancellationToken) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.checks += 1;
            return error.NotLeader;
        }
    };
    var fixture: Fixture = .{};
    var barrier = read_gate.unavailableReadSafetyBarrier();
    var vtable = barrier.vtable.*;
    vtable.validate_frozen = Fixture.validate;
    barrier.ptr = &fixture;
    barrier.vtable = &vtable;
    var source: ProvisionedKernelOwnerSource = undefined;
    source.read_safety_barrier = barrier;
    const state = try std.testing.allocator.create(ProvisionedKernelOwnerSource.GraphCaptureState);
    state.* = .{ .alloc = std.testing.allocator, .deadline_ns = null, .cancellation = .none };
    defer state.release();
    var read: ProvisionedKernelOwnerSource.RoutedGraphRead = .{ .alloc = std.testing.allocator, .source = &source, .owner = undefined, .native = undefined, .route = undefined, .group = 7, .table = undefined, .pending_validation = .init(true), .capture_state = state, .frozen_proof = .{ .incarnation = 1, .term = 1, .applied_index = 1 } };
    const Read = ProvisionedKernelOwnerSource.RoutedGraphRead;
    try std.testing.expectError(error.CypherSnapshotNotReady, Read.invoke(&read, std.testing.allocator, "{\"operation\":\"scan\",\"graph_incarnation\":1,\"graph_revision\":1}"));
    try std.testing.expectError(error.CypherSnapshotNotReady, Read.openSql(&read, std.testing.allocator, "docs", "", "", .{}));
    try std.testing.expectEqual(@as(usize, 0), fixture.checks);
    try std.testing.expectError(error.NotLeader, Read.invoke(&read, std.testing.allocator, "{\"operation\":\"validate\",\"graph_incarnation\":1,\"graph_revision\":1}"));
    try std.testing.expectEqual(@as(usize, 1), fixture.checks);
    try std.testing.expect(read.pending_validation.load(.acquire));
    try std.testing.expectError(error.CypherSnapshotNotReady, Read.invoke(&read, std.testing.allocator, "{\"operation\":\"get\",\"graph_incarnation\":1,\"graph_revision\":1}"));
    state.retire();
    try std.testing.expectError(error.CypherSnapshotNotReady, Read.invoke(&read, std.testing.allocator, "{\"operation\":\"validate\",\"graph_incarnation\":1,\"graph_revision\":1}"));
    try std.testing.expectEqual(@as(usize, 1), fixture.checks);
}

test "source owner deferred graph cut state survives capture allocator retirement" {
    var source: ProvisionedKernelOwnerSource = undefined;
    source.alloc = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    const state = capture: {
        errdefer arena.deinit();
        const fence = try arena.allocator().create(ProvisionedKernelOwnerSource.RetainedStatementFence);
        fence.* = undefined;
        fence.alloc = arena.allocator();
        fence.source = &source;
        fence.graph_capture = null;
        fence.graph_capture_mutex = .unlocked;
        fence.route.admission_deadline_ns = null;
        fence.route.admission_cancellation = .none;
        const retained = try fence.retainGraphCapture();
        // Retire and drop the fence's reference before releasing its arena.
        retained.retire();
        retained.release();
        break :capture retained;
    };
    arena.deinit();
    defer state.release();
    try std.testing.expect(!state.active);
    try std.testing.expectEqual(@as(usize, 1), state.references.load(.acquire));
}

test "source owner privacy progress keeps writer and apply leases warm" {
    const alloc = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    const privacy = @import("antfly_local_sources").privacy_catalog;
    var resource = try privacy.next(a, null, .{ .mode = .monitor, .fields = &.{"body"} }, null);
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}", .{tmp.sub_path});
    const path = try std.fmt.allocPrint(a, "{s}/group-1/table-db", .{root});
    var source = ProvisionedKernelOwnerSource.init(alloc, root, table_catalog.emptyCatalogSource(), read_gate.alreadyReadSafeBarrier());
    defer source.deinit();
    var descriptor: descriptor_contract.Descriptor = .{
        .lsm_root_generation = table_reads.backend_current_root_generation,
        .identity = .{ .table_id = 1, .shard_id = 1, .range_id = 1 },
        .schema_json = "{\"version\":0}",
        .indexes_json = try privacy.install(a, "{}", resource),
    };
    var writer = try source.acquireDescriptorOnce(1, "docs", path, descriptor, .shared, .resident, .{});
    defer writer.deinit();
    resource.coverage.retry_after_millis = 200;
    _ = try privacy.startScan(a, &resource, "a", "z", 50);
    descriptor.indexes_json = try privacy.replaceResource(a, descriptor.indexes_json, resource);
    {
        var observed = try source.acquireDescriptorOnce(1, "docs", path, descriptor, .shared, .resident, .{});
        defer observed.deinit();
        try std.testing.expectEqual(writer.entry, observed.entry);
        var applied = try source.acquireDescriptorOnce(1, "docs", path, descriptor, .shared, .resident, .{ .historical_raft_apply = true });
        defer applied.deinit();
        try std.testing.expectEqual(writer.entry, applied.entry);
        var warm_apply = try source.acquireApplyOnlyWithCatalog(1, "docs", descriptor, false, null);
        defer warm_apply.deinit();
        try std.testing.expectEqual(writer.entry, warm_apply.entry);
        try std.testing.expect(!writer.entry.retired);
        try std.testing.expectEqual(@as(usize, 1), source.entries.items.len);
    }
    const previous_descriptor = descriptor;
    resource.resource_version += 1;
    descriptor.indexes_json = try privacy.replaceResource(a, descriptor.indexes_json, resource);
    try std.testing.expectError(error.StorageKernelOwnerTransitionRequired, source.acquireDescriptorOnce(1, "docs", path, descriptor, .shared, .resident, .{}));
    // A semantic change closes admission immediately. The existing writer
    // retains its physical owner until its own and deferred apply pins drain.
    try std.testing.expect(writer.entry.retired);
    try std.testing.expectError(error.StorageKernelOwnerTransitionRequired, source.acquireDescriptorOnce(1, "docs", path, previous_descriptor, .shared, .resident, .{}));
    writer.deinit();
    ProvisionedKernelOwnerSource.lock(&source.mutex);
    source.drainRetiredLocked(1, "docs");
    source.mutex.unlock();
    try std.testing.expectEqual(@as(usize, 0), source.ownerCountForTest());
    var refreshed = try source.acquireDescriptorOnce(1, "docs", path, descriptor, .shared, .resident, .{});
    defer refreshed.deinit();
    try std.testing.expect(!refreshed.entry.retired);
}

// A warm cut must remain usable even when no new allocation can succeed.
// Retained leases also outlive eviction and a failed replacement build.
test "source owner privacy projection caches exact cuts without warm allocations" {
    const Cache = @import("owner_catalog_projection.zig").Cache;
    var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{});
    const alloc = failing.allocator();
    var cache: Cache = .{};
    defer cache.deinit(alloc);
    const raw = "{\"_privacy\":{\"generation\":1,\"coverage\":{},\"scans\":[]}}";
    var first = try cache.acquire(alloc, 1, raw);
    defer first.deinit();
    cache.retainAdmitted(alloc, &first);
    const before = failing.alloc_index;
    failing.fail_index = before;
    try std.testing.expect(!std.mem.eql(u8, raw, first.bytes));
    for (0..32) |_| {
        for ([_][]const u8{ raw, first.bytes }) |descriptor_catalog| {
            var hit = try cache.acquire(alloc, 1, descriptor_catalog);
            defer hit.deinit();
            try std.testing.expectEqual(first.entry, hit.entry);
            try std.testing.expectEqualStrings(first.bytes, hit.bytes);
            cache.retainAdmitted(alloc, &hit);
        }
    }
    try std.testing.expectEqual(before, failing.alloc_index);
    try std.testing.expectError(error.OutOfMemory, cache.acquire(alloc, 1, "{\"_privacy\":{\"generation\":2}}"));
    failing.fail_index = std.math.maxInt(usize);
    // Progress changes preserve the projection; semantic changes do not.
    var progress = try cache.acquire(alloc, 1, "{\"_privacy\":{\"generation\":1,\"coverage\":{\"retry\":1},\"scans\":[]}}");
    defer progress.deinit();
    cache.retainAdmitted(alloc, &progress);
    try std.testing.expectEqualStrings(first.bytes, progress.bytes);
    var changed = try cache.acquire(alloc, 1, "{\"_privacy\":{\"generation\":2,\"future_fence\":1}}");
    defer changed.deinit();
    cache.retainAdmitted(alloc, &changed);
    try std.testing.expect(!std.mem.eql(u8, first.bytes, changed.bytes));
    for (2..66) |group| {
        var cut = try cache.acquire(alloc, group, raw);
        cache.retainAdmitted(alloc, &cut);
        cut.deinit();
    }
    // A broad shard working set must not evict warm groups.
    const after_growth = failing.alloc_index;
    failing.fail_index = after_growth;
    var warm = try cache.acquire(alloc, 2, raw);
    warm.deinit();
    try std.testing.expectEqual(after_growth, failing.alloc_index);
    failing.fail_index = std.math.maxInt(usize);
    cache.forget(1);
    try std.testing.expectEqualStrings("{\"_privacy\":{\"generation\":1}}", first.bytes);
    // Contended admission yields without waiting or reparsing a warm cut.
    try std.testing.expect(cache.mutex.tryLock());
    const before_contention = failing.alloc_index;
    const contended = cache.acquire(alloc, 2, raw);
    cache.mutex.unlock();
    try std.testing.expectError(error.CatalogProjectionBusy, contended);
    try std.testing.expectEqual(before_contention, failing.alloc_index);
}

test "source owner privacy projection abandoned admissions retain no groups" {
    const alloc = std.testing.allocator;
    const privacy = @import("antfly_local_sources").privacy_catalog;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    const resource = try privacy.next(a, null, .{ .mode = .monitor, .fields = &.{"body"} }, null);
    const raw = try privacy.install(a, "{}", resource);
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}", .{tmp.sub_path});
    var source = ProvisionedKernelOwnerSource.init(alloc, root, table_catalog.emptyCatalogSource(), read_gate.alreadyReadSafeBarrier());
    defer source.deinit();
    var descriptor: descriptor_contract.Descriptor = .{
        .lsm_root_generation = table_reads.backend_current_root_generation,
        .identity = .{ .table_id = 1, .shard_id = 1, .range_id = 1 },
        .schema_json = "{\"version\":0}",
        .indexes_json = raw,
    };
    for (1..65) |group| {
        // Cancellation after projection construction must release the cut.
        source.quiescing = true;
        try std.testing.expectError(error.Canceled, source.acquireDescriptorOnce(group, "docs", "/unused", descriptor, .shared, .resident, .{}));
        source.quiescing = false;
        // Registry contention takes the other early-return admission path.
        try std.testing.expect(source.mutex.tryLock());
        const blocked = source.acquireDescriptorOnce(group, "docs", "/unused", descriptor, .shared, .resident, .{});
        source.mutex.unlock();
        try std.testing.expectError(error.StorageKernelOwnerTransitionRequired, blocked);
        try std.testing.expectError(error.RaftApplyWriterUnavailable, source.acquireApplyOnlyWithCatalog(group, "docs", descriptor, false, null));
        try std.testing.expectEqual(@as(usize, 0), source.physical_catalogs.entries.count());
        try source.retireGroupAndWait(group, "docs");
    }
    // Exercise an actual owner-open error after registry admission too.
    descriptor.schema_json = "{";
    const path = try std.fmt.allocPrint(a, "{s}/group-100/table-db", .{root});
    if (source.acquireDescriptorOnce(100, "docs", path, descriptor, .shared, .resident, .{})) |value| {
        var unexpected = value;
        unexpected.deinit();
        return error.ExpectedOwnerOpenFailure;
    } else |_| {}
    try std.testing.expectEqual(@as(usize, 0), source.entries.items.len);
    try std.testing.expectEqual(@as(usize, 0), source.physical_catalogs.entries.count());
}

test "source owner privacy projection retirement and abandoned replacement preserve lease lifetime" {
    const alloc = std.testing.allocator;
    const privacy = @import("antfly_local_sources").privacy_catalog;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    var resource = try privacy.next(a, null, .{ .mode = .monitor, .fields = &.{"body"} }, null);
    const raw = try privacy.install(a, "{}", resource);
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}", .{tmp.sub_path});
    const path = try std.fmt.allocPrint(a, "{s}/group-1/table-db", .{root});
    var source = ProvisionedKernelOwnerSource.init(alloc, root, table_catalog.emptyCatalogSource(), read_gate.alreadyReadSafeBarrier());
    defer source.deinit();
    const descriptor: descriptor_contract.Descriptor = .{
        .lsm_root_generation = table_reads.backend_current_root_generation,
        .identity = .{ .table_id = 1, .shard_id = 1, .range_id = 1 },
        .schema_json = "{\"version\":0}",
        .indexes_json = raw,
    };
    // The losing request captures its cut before the winning owner is admitted.
    resource.resource_version += 1;
    const abandoned_raw = try privacy.replaceResource(a, raw, resource);
    var abandoned = try source.physical_catalogs.acquire(alloc, 1, abandoned_raw);
    var abandoned_live = true;
    defer if (abandoned_live) abandoned.deinit();
    try std.testing.expectEqual(@as(usize, 0), source.physical_catalogs.entries.count());
    var writer = try source.acquireDescriptorOnce(1, "docs", path, descriptor, .shared, .resident, .{});
    writer.deinit();
    try std.testing.expectEqual(@as(usize, 1), source.physical_catalogs.entries.count());
    var retained = try source.physical_catalogs.acquire(alloc, 1, raw);
    defer retained.deinit();
    const admitted_cut = retained.entry;
    abandoned.deinit();
    abandoned_live = false;
    var winner = try source.physical_catalogs.acquire(alloc, 1, raw);
    defer winner.deinit();
    try std.testing.expectEqual(admitted_cut, winner.entry);
    // Owner retirement drops membership, not an outstanding cut's storage.
    const expected = try a.dupe(u8, retained.bytes);
    try source.retireGroupAndWait(1, "docs");
    try std.testing.expectEqual(@as(usize, 0), source.entries.items.len);
    try std.testing.expectEqual(@as(usize, 0), source.physical_catalogs.entries.count());
    try std.testing.expectEqualStrings(expected, retained.bytes);
    try std.testing.expectEqualStrings(expected, winner.bytes);
}
