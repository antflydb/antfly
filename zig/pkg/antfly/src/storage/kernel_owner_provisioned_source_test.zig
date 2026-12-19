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
const abi = @import("kernel_owner_abi");
const kernel_owner_source = @import("../api/kernel_owner_source.zig");
const backup_contract = @import("antfly_local_sources").api_backup_contract;
const db_mod = @import("antfly_source_root").antfly_sources.selected_db;
const distributed_graph = @import("../api/distributed_graph.zig");
const indexes_api = @import("../api/indexes.zig");
const metadata_api = @import("../metadata/api.zig");
const metadata_table_manager = @import("../metadata/table_manager.zig");
const metadata_transition_state = @import("../metadata/transition_state.zig");
const query_api = @import("antfly_local_sources").api_query;
const raft_reconciler = @import("../raft/reconciler.zig");
const read_gate = @import("../raft/read_gate.zig");
const table_catalog = @import("../api/table_catalog.zig");
const table_reads = @import("antfly_source_root").antfly_sources.table_reads;
const table_writes = @import("antfly_source_root").antfly_sources.table_writes;
const shard_state_store = @import("../data/storage/shard_state_store.zig");

test "cold warmup reopens transient owners without disturbing resident siblings" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", alloc);
    defer alloc.free(root);
    const Catalog = struct {
        route_removed: bool = false,

        fn snapshot(ptr: *anyopaque) !metadata_api.AdminSnapshot {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (self.route_removed) return error.CatalogRoutingUnavailable;
            return .{
                .status = .{
                    .metadata_group_id = 1,
                    .metadata_incarnation = "61616161616161616161616161616161".*,
                    .metrics = .{},
                },
                .tables = @constCast(&[_]metadata_table_manager.TableRecord{.{
                    .table_id = 71,
                    .name = "warmup_probe",
                    .schema_json = "{}",
                    .placement_role = "data",
                    .indexes_json = "{\"full_text_index_v0\":{\"type\":\"full_text\"}}",
                }}),
                .ranges = @constCast(&[_]metadata_table_manager.RangeRecord{
                    .{ .group_id = 7501, .table_id = 71, .range_id = 7501, .start_key = "", .end_key = "m" },
                    .{ .group_id = 7502, .table_id = 71, .range_id = 7502, .start_key = "m", .end_key = null },
                }),
                .stores = &.{},
                .placement_intents = &.{},
                .split_transitions = &.{},
                .merge_transitions = &.{},
            };
        }
        fn free(_: *anyopaque, _: *metadata_api.AdminSnapshot) void {}
        pub fn validate(ptr: *anyopaque, contract: metadata_api.CatalogPublicationContract) !bool {
            var current = try snapshot(ptr);
            return contract.matches(&current);
        }
        fn source(self: *@This()) table_catalog.CatalogSource {
            return .{ .ptr = self, .vtable = &.{
                .admin_snapshot = snapshot,
                .free_admin_snapshot = free,
                .routing_snapshot = table_catalog.TestAdminRoutingAdapter(snapshot, free).routingSnapshot,
                .linearizable_routing_snapshot = table_catalog.TestAdminRoutingAdapter(snapshot, free).linearizableSnapshot,
                .free_routing_snapshot = table_catalog.TestAdminRoutingAdapter(snapshot, free).freeRoutingSnapshot,
                .validate_publication = validate,
            } };
        }
    };
    var catalog = Catalog{};
    var owners = kernel_owner_source.ProvisionedKernelOwnerSource.init(alloc, root, catalog.source(), read_gate.alreadyReadSafeBarrier());
    defer owners.deinit();
    _ = try owners.reconcileTableGroup(7501, "warmup_probe");
    try std.testing.expectEqual(@as(usize, 1), owners.ownerCountForTest());
    const resident = owners.entries.items[0];
    // Coordinator exact-ID hydration starts without a physical owner scope.
    // The compiled boundary must bind it before encoding private controls.
    const hydration: @import("antfly_local_sources").storage_db_types.SearchRequest = .{ .filter_doc_ids = &.{"absent"}, .filter_doc_ids_positive = true, .limit = 1, .include_stored = true, .document_authority_mode = .lookup };
    var hydrated = (try owners.readSource().queryGroupLocal(alloc, 7501, "warmup_probe", hydration, .stale)).?;
    defer hydrated.deinit(alloc);
    var hydration_json = try std.json.parseFromSlice(std.json.Value, alloc, hydrated.json, .{});
    defer hydration_json.deinit();
    try std.testing.expectEqual(@as(usize, 0), hydration_json.value.object.get("responses").?.array.items[0].object.get("hits").?.object.get("hits").?.array.items.len);
    var foreign_hydration = hydration;
    foreign_hydration.document_authority_group = 7502;
    try std.testing.expectError(error.InvalidQueryRequest, owners.readSource().queryGroupLocal(alloc, 7501, "warmup_probe", foreign_hydration, .stale));
    const misses_before_resident_warmup = owners.cacheStats().miss_count;
    try owners.warmTableGroup(7501, "warmup_probe");
    try std.testing.expectEqual(misses_before_resident_warmup, owners.cacheStats().miss_count);

    for (0..2) |_| {
        const misses_before = owners.cacheStats().miss_count;
        try std.testing.expect((try owners.writeSource().localRuntimeStatusGroupLocal(alloc, 7502, "warmup_probe")) == null);
        try std.testing.expectEqual(misses_before, owners.cacheStats().miss_count);
        try owners.warmTableGroup(7502, "warmup_probe");
        try std.testing.expect(owners.cacheStats().miss_count > misses_before);
        try std.testing.expectEqual(@as(usize, 1), owners.ownerCountForTest());
        try std.testing.expectEqual(resident, owners.entries.items[0]);
        try std.testing.expect((try owners.writeSource().localRuntimeStatusGroupLocal(alloc, 7502, "warmup_probe")) == null);
    }
    // A requested lifecycle owner must survive preparation until the next
    // bounded RPC. Speculative transient warmup alone would close it here.
    try owners.prepareOnlineMergeOwner(7502, "warmup_probe");
    try std.testing.expectEqual(@as(usize, 2), owners.ownerCountForTest());
    // Cutover removes serving authority before donor cleanup. Lifecycle reads
    // keep the exact admitted physical owner and still reject foreign identity.
    catalog.route_removed = true;
    const wire = @import("antfly_local_sources").storage_db_online_merge_io_contract;
    var request: wire.Request = .{ .scope = .{
        .fence = .{ .admission_epoch = 0, .attempt = 0, .transition_id = 7, .owner_group_id = 7501, .peer_group_id = 7502, .role = .merge_source, .namespace = .{ .table_id = 71, .shard_id = 7501, .range_id = 7501 }, .catalog_digest = @splat(0) },
        .receiver_namespace = .{ .table_id = 71, .shard_id = 7502, .range_id = 7502 },
        .consumer_epoch = 0,
        .copy_attempt = .{},
    }, .operation = .{ .admission = .donor } };
    const context: @import("antfly_local_sources").api_operation.RequestContext = .{ .deadline_ns = @import("antfly_platform").time.monotonicNs() + 2 * std.time.ns_per_s };
    const facts = try owners.onlineMergeIo(alloc, 7501, "warmup_probe", request, context);
    defer alloc.free(facts);
    var parsed = try std.json.parseFromSlice(wire.AdmissionFacts, alloc, facts, .{});
    defer parsed.deinit();
    try std.testing.expectEqual(@as(u64, 71), parsed.value.namespace.table_id);
    request.scope.fence.namespace.table_id = 72;
    request.scope.receiver_namespace.table_id = 72;
    try std.testing.expectError(error.OnlineSourceScopeChanged, owners.onlineMergeIo(alloc, 7501, "warmup_probe", request, context));
    request.scope.fence.namespace = .{ .table_id = 71, .shard_id = 7502, .range_id = 7502 };
    request.scope.fence.owner_group_id = 7502;
    request.scope.fence.peer_group_id = 7501;
    request.scope.receiver_namespace = .{ .table_id = 71, .shard_id = 7501, .range_id = 7501 };
    const cold_facts = try owners.onlineMergeIo(alloc, 7502, "warmup_probe", request, context);
    defer alloc.free(cold_facts);
    var cold_parsed = try std.json.parseFromSlice(wire.AdmissionFacts, alloc, cold_facts, .{});
    defer cold_parsed.deinit();
    try std.testing.expectEqual(@as(u64, 7502), cold_parsed.value.namespace.shard_id);
}

test "bulk callback ABI retains exact consumer error identity" {
    try kernel_owner_source.ProvisionedKernelOwnerSource.validateBulkCallbackIdentityForTest();
}

test "replica retirement cold readers configure a lazy compiled context" {
    const alloc = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(alloc, .{});
    defer io_impl.deinit();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io_impl.io(), ".", alloc);
    defer alloc.free(root);
    const group_path = try std.fs.path.join(alloc, &.{ root, "group-7198" });
    defer alloc.free(group_path);
    inline for (.{ false, true }) |by_path| {
        var owners = kernel_owner_source.ProvisionedKernelOwnerSource.init(alloc, root, table_catalog.emptyCatalogSource(), read_gate.alreadyReadSafeBarrier());
        defer owners.deinit();
        try std.testing.expect(owners.context.handle == null);
        const record = if (by_path)
            try owners.readColdInitialChildRetirementRecordAtPath(alloc, group_path)
        else
            try owners.readInitialChildRetirementRecord(alloc, 7198);
        try std.testing.expect(record == null);
        try std.testing.expect(owners.context.handle != null);
        try std.testing.expectEqual(@as(usize, 0), owners.ownerCountForTest());
    }
}

test "replica retirement drains active compiled owners before deleting physical roots" {
    const alloc = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(alloc, .{});
    defer io_impl.deinit();
    const io = io_impl.io();
    inline for (.{ @as(?[]const u8, "retired"), @as(?[]const u8, null) }) |retirement_name| {
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();
        const root = try tmp.dir.realPathFileAlloc(io, ".", alloc);
        defer alloc.free(root);
        const path = try std.fs.path.join(alloc, &.{ root, "group-7198/table-db" });
        defer alloc.free(path);
        var owners = kernel_owner_source.ProvisionedKernelOwnerSource.init(alloc, root, table_catalog.emptyCatalogSource(), read_gate.alreadyReadSafeBarrier());
        defer owners.deinit();
        try std.testing.expectError(error.InvalidArgument, owners.writeSource().retireTableGroupLocal(0, ""));
        var lease = try owners.leaseTransitionOwner(7198, "retired", .{
            .lsm_root_generation = table_reads.backend_current_root_generation,
            .identity = .{ .table_id = 71, .shard_id = 7198, .range_id = 7198 },
        });
        var lease_owned = true;
        defer if (lease_owned) lease.deinit();
        const identity = try lease.readRelationalTopologyJson(alloc, "identity");
        alloc.free(identity);
        const retained_path = try std.fs.path.join(alloc, &.{ root, "group-7197/table-db" });
        defer alloc.free(retained_path);
        var retained = try owners.leaseTransitionOwner(7197, "retired", .{
            .lsm_root_generation = table_reads.backend_current_root_generation,
            .identity = .{ .table_id = 71, .shard_id = 7197, .range_id = 7197 },
        });
        retained.deinit();
        try std.testing.expectEqual(@as(usize, 2), owners.ownerCountForTest());
        var source = table_writes.ProvisionedTableWriteSource.init(root, table_catalog.emptyCatalogSource());
        defer source.deinit();
        const Drain = struct {
            owner: @import("antfly_local_sources").api_table_write_source.TableWriteSource,
            io: std.Io,
            entered: std.Io.Event = .unset,
            fn run(ptr: *anyopaque, group_id: u64, name: []const u8) !?void {
                const self: *@This() = @ptrCast(@alignCast(ptr));
                self.entered.set(self.io);
                return self.owner.retireTableGroupLocal(group_id, name);
            }
            fn batch(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: db_mod.types.BatchRequest) !?void {
                return error.UnexpectedBatch;
            }
        };
        var drain = Drain{ .owner = owners.writeSource(), .io = io };
        _ = source.withLocalWriteSource(.{ .ptr = &drain, .vtable = &.{ .batch = Drain.batch, .retire_table_group_local = Drain.run } });
        const Ownership = struct {
            fn classify(_: *anyopaque, group_id: u64) !table_writes.ProvisionedTableWriteSource.ReplicaRetirementOwnership.State {
                if (group_id != 7198) return error.UnexpectedGroup;
                return .retired;
            }
            fn initialChild(ptr: *anyopaque, allocator: std.mem.Allocator, group_id: u64) !table_writes.InitialChildRetirementObservation {
                const owner: *kernel_owner_source.ProvisionedKernelOwnerSource = @ptrCast(@alignCast(ptr));
                // Match the linked runtime's native proof reader. An ordinary
                // replica is removable only after observing no cold AICH;
                // omitting this bridge must continue to fail closed.
                return .{ .record = try owner.readInitialChildRetirementRecord(allocator, group_id) };
            }
        };
        _ = source.withReplicaRetirementOwnership(.{ .ptr = &source, .classify = Ownership.classify });
        _ = source.withInitialChildRetirementReader(.{ .ptr = &owners, .read = Ownership.initialChild });
        var prepared = try source.prepareReplicaRetirements(alloc, &.{.{ .group_id = 7198, .table_name = retirement_name }});
        defer prepared.deinit();
        const Release = struct {
            fn run(wait_io: std.Io, held: *kernel_owner_source.ProvisionedKernelOwnerSource.TransitionLease, physical_path: []const u8, drain_entered: *std.Io.Event) !void {
                defer held.deinit();
                try drain_entered.waitTimeout(wait_io, .{ .duration = .{ .raw = .fromSeconds(2), .clock = .awake } });
                try wait_io.sleep(.fromMilliseconds(50), .awake);
                // A live lease must still own its original files even after
                // the durable retirement has admitted physical cleanup.
                try std.Io.Dir.cwd().access(wait_io, physical_path, .{});
            }
        };
        var releasing = try io.concurrent(Release.run, .{ io, &lease, path, &drain.entered });
        lease_owned = false;
        defer _ = releasing.await(io) catch {};
        try source.completePreparedReplicaRetirements(&prepared);
        try releasing.await(io);
        try std.testing.expectEqual(@as(usize, 1), owners.ownerCountForTest());
        try std.Io.Dir.cwd().access(io, retained_path, .{});
        try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().access(io, path, .{}));
        // Closing the source can no longer recreate WAL/index files beneath
        // the deleted path: all compiled owners were drained before rename.
        owners.deinit();
        owners = kernel_owner_source.ProvisionedKernelOwnerSource.init(alloc, root, table_catalog.emptyCatalogSource(), read_gate.alreadyReadSafeBarrier());
        try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().access(io, path, .{}));
        try std.Io.Dir.cwd().access(io, retained_path, .{});
    }
}

test "empty hidden bootstrap read retries when the root generation advances" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", alloc);
    defer alloc.free(root);
    const Generation = struct {
        reads: usize = 0,

        fn visible(ptr: *anyopaque, _: u64) u64 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.reads += 1;
            return if (self.reads == 1) 1 else 2;
        }
    };
    var generation = Generation{};
    var owners = kernel_owner_source.ProvisionedKernelOwnerSource.init(
        alloc,
        root,
        table_catalog.emptyCatalogSource(),
        read_gate.alreadyReadSafeBarrier(),
    );
    defer owners.deinit();
    _ = owners.withGroupVisibleRootGeneration(.{
        .ptr = &generation,
        .visible_root_generation_for_group = Generation.visible,
    });
    try std.testing.expectError(
        error.StorageKernelOwnerTransitionRequired,
        owners.readHotStandbyHiddenOwnerBootstrap(alloc, 7196, 71),
    );
    try std.testing.expectEqual(@as(usize, 2), generation.reads);
}

test "concurrent cold hidden bootstrap reads share one configured context" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", alloc);
    defer alloc.free(root);
    var owners = kernel_owner_source.ProvisionedKernelOwnerSource.init(
        alloc,
        root,
        table_catalog.emptyCatalogSource(),
        read_gate.alreadyReadSafeBarrier(),
    );
    defer owners.deinit();

    const Worker = struct {
        source: *kernel_owner_source.ProvisionedKernelOwnerSource,
        ready: *std.atomic.Value(usize),
        start: *std.atomic.Value(bool),
        handle: ?*anyopaque = null,
        failure: ?anyerror = null,

        fn run(self: *@This()) void {
            _ = self.ready.fetchAdd(1, .acq_rel);
            while (!self.start.load(.acquire)) std.atomic.spinLoopHint();
            const bootstrap = self.source.readHotStandbyHiddenOwnerBootstrap(std.heap.page_allocator, 7196, 71) catch |err| {
                self.failure = err;
                return;
            };
            if (bootstrap) |value| {
                var parsed = value;
                parsed.deinit();
                self.failure = error.UnexpectedBootstrap;
                return;
            }
            self.handle = self.source.storageContextHandle() catch |err| {
                self.failure = err;
                return;
            };
        }
    };
    const worker_count = 8;
    var ready: std.atomic.Value(usize) = .init(0);
    var start: std.atomic.Value(bool) = .init(false);
    var workers: [worker_count]Worker = undefined;
    var threads: [worker_count]std.Thread = undefined;
    var started: usize = 0;
    errdefer {
        start.store(true, .release);
        for (threads[0..started]) |thread| thread.join();
    }
    for (&workers, &threads) |*worker, *thread| {
        worker.* = .{ .source = &owners, .ready = &ready, .start = &start };
        thread.* = try std.Thread.spawn(.{}, Worker.run, .{worker});
        started += 1;
    }
    while (ready.load(.acquire) != worker_count) std.atomic.spinLoopHint();
    start.store(true, .release);
    for (threads[0..started]) |thread| thread.join();
    started = 0;
    const expected = workers[0].handle orelse return error.MissingStorageContext;
    for (workers) |worker| {
        if (worker.failure) |err| return err;
        try std.testing.expectEqual(expected, worker.handle orelse return error.MissingStorageContext);
    }
}

test "hidden constrained lookup recovers cold compiled owner from exact plan authority" {
    const alloc = std.testing.allocator;
    const Source = kernel_owner_source.ProvisionedKernelOwnerSource;
    const staging = @import("antfly_local_sources").storage_db_restore_staging_contract;
    const schema_json = "{\"version\":1,\"storage_mode\":\"relational\",\"default_type\":\"row\",\"unique_constraints\":[{\"name\":\"pk\",\"columns\":[\"id\"]}],\"document_schemas\":{\"row\":{\"schema\":{\"type\":\"object\",\"properties\":{\"id\":{\"type\":\"integer\"}},\"additionalProperties\":false}}}}";
    const tables = @import("../api/tables.zig");
    var parsed = try tables.parseValidatedTableSchema(alloc, schema_json);
    defer parsed.deinit(alloc);
    const schema = try tables.deriveRuntimeTableSchema(alloc, parsed);
    defer @import("antfly_local_sources").storage_schema.freeSchema(alloc, schema);
    const encoded_schema = try @import("antfly_local_sources").storage_schema.serializeSchema(alloc, schema);
    defer alloc.free(encoded_schema);
    const scope: staging.Scope = .{ .plan_id = @splat(1), .plan_digest = @splat(2), .source_artifact_digest = @splat(3), .source_namespace = .{ .table_id = 70, .shard_id = 7001, .range_id = 7001 }, .target_namespace = .{ .table_id = 71, .shard_id = 7196, .range_id = 7196 }, .target_schema_digest = staging.digest(encoded_schema) };
    // The bootstrap retains the metadata epoch while the owner receives the
    // canonical physical catalog with that control removed.
    const indexes_json = "{\"_index_alias_epoch\":7}";
    const bootstrap: staging.OwnerBootstrap = .{ .scope = scope, .table_name = "hidden", .schema_json = schema_json, .indexes_json = indexes_json, .byte_range = .{ .start = "a", .end = "m" } };
    const bootstrap_json = try std.json.Stringify.valueAlloc(alloc, bootstrap, .{});
    defer alloc.free(bootstrap_json);
    const descriptor: @import("kernel_owner_descriptor.zig").Descriptor = .{ .lsm_root_generation = table_reads.backend_current_root_generation, .identity = .{ .table_id = 71, .shard_id = 7196, .range_id = 7196 }, .schema_json = schema_json, .indexes_json = indexes_json, .restore_bootstrap_json = bootstrap_json };
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", alloc);
    defer alloc.free(root);
    const Authority = struct {
        descriptor: @import("kernel_owner_descriptor.zig").Descriptor,
        expected: staging.Scope,
        denied: bool = true,
        expected_use: Source.RestoreDescriptorUse = .read,
        reads: usize = 0,
        barrier_blocked: bool = false,
        barriers: usize = 0,
        fn recover(ptr: *anyopaque, allocator: std.mem.Allocator, group_id: u64, name: []const u8, digest: [32]u8, plan_id: [16]u8, use: Source.RestoreDescriptorUse, context: @import("antfly_local_sources").api_operation.RequestContext) !Source.OwnedRestoreDescriptor {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try context.ensureActive();
            try std.testing.expectEqual(@as(u64, 7196), group_id);
            try std.testing.expectEqualStrings("hidden", name);
            if (!std.mem.eql(u8, &self.expected.plan_id, &plan_id) or
                !std.mem.eql(u8, &self.expected.digest(), &digest)) return error.RestoreStagingScopeChanged;
            try std.testing.expectEqual(self.expected_use, use);
            self.reads += 1;
            if (self.denied) return error.RestoreStagingCanceled;
            const schema_owned = try allocator.dupe(u8, self.descriptor.schema_json);
            errdefer allocator.free(schema_owned);
            const indexes_owned = try allocator.dupe(u8, self.descriptor.indexes_json);
            errdefer allocator.free(indexes_owned);
            const bootstrap_owned = try allocator.dupe(u8, self.descriptor.restore_bootstrap_json);
            var result = self.descriptor;
            result.schema_json = schema_owned;
            result.indexes_json = indexes_owned;
            result.restore_bootstrap_json = bootstrap_owned;
            return .{ .descriptor = result };
        }
        fn barrier(ptr: *anyopaque, group_id: u64, _: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqual(@as(u64, 7196), group_id);
            self.barriers += 1;
            if (self.barrier_blocked) return error.NotLeader;
        }
    };
    var authority = Authority{ .descriptor = descriptor, .expected = scope };
    const barrier: read_gate.ReadSafetyBarrier = .{ .ptr = &authority, .vtable = &.{ .wait_read_safe = Authority.barrier } };
    var owners = Source.init(alloc, root, table_catalog.emptyCatalogSource(), barrier);
    defer owners.deinit();
    var stale_descriptor = descriptor;
    stale_descriptor.lsm_root_generation +%= 1;
    try std.testing.expectError(error.StorageKernelOwnerTransitionRequired, owners.primeRestoreOwner(7196, "hidden", stale_descriptor));
    try std.testing.expectError(error.StorageKernelOwnerTransitionRequired, owners.restoreOwnerControl(alloc, 7196, "hidden", stale_descriptor, .{ .scope = scope, .action = .begin }, null, .{}, .{}));
    _ = try owners.restoreOwnerControl(alloc, 7196, "hidden", descriptor, .{ .scope = scope, .action = .begin }, null, .{}, .{});
    const before = try (staging.Progress{ .scope = scope, .phase = .importing, .source_generation_proofs_complete = true }).encode(alloc);
    defer alloc.free(before);
    const imported = try (staging.Progress{ .scope = scope, .phase = .imported, .source_generation_proofs_complete = true }).encode(alloc);
    defer alloc.free(imported);
    try owners.applyPreparedReplicatedBatchGroupLocal(alloc, 7196, "hidden", descriptor, .{
        .restore_staging = .{ .import_page = .{ .expected = staging.digest(before), .next = imported, .scope = scope.digest(), .timestamps = &.{} } },
    });
    owners.deinit();
    owners = Source.init(alloc, root, table_catalog.emptyCatalogSource(), barrier);
    _ = owners.withRestoreDescriptorRecovery(.{ .ptr = &authority, .recover_fn = Authority.recover });
    authority.denied = false;
    authority.descriptor = stale_descriptor;
    try std.testing.expectError(error.StorageKernelOwnerTransitionRequired, owners.resolveRestoreDescriptor(alloc, 7196, "hidden", scope.digest(), scope.plan_id, .read, .{}));
    authority.descriptor = descriptor;
    authority.denied = true;
    var options: db_mod.types.LookupOptions = .{ .restore_staging_scope = scope.digest(), .relational_activation_json = "{\"mode\":\"status\"}" };
    try std.testing.expectError(error.RestoreStagingScopeChanged, owners.readSource().lookupGroupLocal(alloc, 7196, "hidden", "a", options, .read_index));
    options.restore_staging_plan_id = scope.plan_id;
    try std.testing.expectError(error.RestoreStagingCanceled, owners.readSource().lookupGroupLocal(alloc, 7196, "hidden", "a", options, .read_index));
    try std.testing.expectEqual(@as(usize, 0), owners.ownerCountForTest());
    authority.denied = false;
    authority.barrier_blocked = true;
    try std.testing.expectError(error.NotLeader, owners.readSource().lookupGroupLocal(alloc, 7196, "hidden", "a", options, .stale));
    try std.testing.expectEqual(@as(usize, 0), owners.ownerCountForTest());
    authority.barrier_blocked = false;
    var status = (try owners.readSource().lookupGroupLocal(alloc, 7196, "hidden", "a", options, .stale)).?;
    defer status.deinit(alloc);
    try std.testing.expect(std.mem.indexOf(u8, status.json, "state") != null);
    try std.testing.expect(authority.barriers >= 2);
    options.restore_staging_plan_id = @splat(9);
    try std.testing.expectError(error.RestoreStagingScopeChanged, owners.readSource().lookupGroupLocal(alloc, 7196, "hidden", "a", options, .read_index));
    try std.testing.expectError(error.TableNotFound, owners.readSource().lookupGroupLocal(alloc, 7196, "hidden", "a", .{}, .read_index));
    // The direct compiled transaction adapter must not drop private authority
    // from pre-decision context, and status must recover it after another cold
    // owner restart without relying on an earlier read to prime the cache.
    const txn: db_mod.types.TxnId = @splat(0x71);
    const participant = try @import("../api/distributed_txn.zig").participantIdForGroupScoped(alloc, "hidden", 7196, scope.digest(), scope.plan_id);
    defer alloc.free(participant);
    owners.deinit();
    owners = Source.init(alloc, root, table_catalog.emptyCatalogSource(), barrier);
    _ = owners.withRestoreDescriptorRecovery(.{ .ptr = &authority, .recover_fn = Authority.recover });
    authority.expected_use = .mutate;
    _ = try owners.writeSource().txnBeginGroupLocalWithPreDecisionContext(alloc, 7196, "hidden", txn, 1, 1, true, &.{participant}, .{ .restore_staging_scope = scope.digest(), .restore_staging_plan_id = scope.plan_id });
    owners.deinit();
    owners = Source.init(alloc, root, table_catalog.emptyCatalogSource(), barrier);
    _ = owners.withRestoreDescriptorRecovery(.{ .ptr = &authority, .recover_fn = Authority.recover });
    authority.expected_use = .resolve;
    const status_request: @import("antfly_local_sources").api_distributed_txn_contract.TxnStatusRequest = .{ .txn_id = txn, .restore_staging_scope = scope.digest(), .restore_staging_plan_id = scope.plan_id };
    authority.barrier_blocked = true;
    try std.testing.expectError(error.NotLeader, owners.writeSource().txnStatusGroupLocalWithRequest(alloc, 7196, "hidden", status_request, .{}));
    try std.testing.expectEqual(@as(usize, 0), owners.ownerCountForTest());
    authority.barrier_blocked = false;
    try std.testing.expectEqual(db_mod.types.TxnStatus.pending, (try owners.writeSource().txnStatusGroupLocalWithRequest(alloc, 7196, "hidden", status_request, .{})).?);
    var wrong_status = status_request;
    wrong_status.restore_staging_plan_id = @splat(0xaa);
    try std.testing.expectError(error.RestoreStagingScopeChanged, owners.writeSource().txnStatusGroupLocalWithRequest(alloc, 7196, "hidden", wrong_status, .{}));
    wrong_status = status_request;
    wrong_status.restore_staging_scope = @splat(0xbb);
    try std.testing.expectError(error.RestoreStagingScopeChanged, owners.writeSource().txnStatusGroupLocalWithRequest(alloc, 7196, "hidden", wrong_status, .{}));
    // Restore validation uses scoped batch controls, not the direct native
    // transaction callbacks above. Exercise both decisions through that route
    // and lose their successful reply across a cold owner restart.
    for ([_]db_mod.types.TxnStatus{ .aborted, .committed }, 0..) |decision, attempt| {
        authority.expected_use = .mutate;
        const batch_txn: db_mod.types.TxnId = @splat(@as(u8, @intCast(0x72 + attempt)));
        const begin: db_mod.types.BatchRequest = .{
            .restore_staging_scope = scope.digest(),
            .restore_staging_plan_id = scope.plan_id,
            .transaction = .{ .begin = .{ .txn_id = batch_txn, .begin_timestamp = 10, .created_at_ns = 10, .topology_epoch = 1, .retain_terminal = true, .participants = &.{participant} } },
        };
        var stale_begin = begin;
        stale_begin.restore_staging_plan_id = @splat(0xaa);
        try std.testing.expectError(error.RestoreStagingScopeChanged, owners.writeSource().batchGroupLocal(alloc, 7196, "hidden", stale_begin));
        _ = (try owners.writeSource().batchGroupLocal(alloc, 7196, "hidden", begin)) orelse return error.TestUnexpectedResult;
        _ = (try owners.writeSource().batchGroupLocal(alloc, 7196, "hidden", .{
            .restore_staging_scope = scope.digest(),
            .restore_staging_plan_id = scope.plan_id,
            .transaction = .{ .prepare = .{ .txn_id = batch_txn, .topology_epoch = 1 } },
        })) orelse return error.TestUnexpectedResult;
        const resolve: db_mod.types.BatchRequest = .{
            .restore_staging_scope = scope.digest(),
            .restore_staging_plan_id = scope.plan_id,
            .transaction = .{ .resolve = .{ .txn_id = batch_txn, .status = decision, .commit_version = 11 } },
        };
        authority.expected_use = .resolve;
        _ = (try owners.writeSource().batchGroupLocal(alloc, 7196, "hidden", resolve)) orelse return error.TestUnexpectedResult;
        owners.deinit();
        owners = Source.init(alloc, root, table_catalog.emptyCatalogSource(), barrier);
        _ = owners.withRestoreDescriptorRecovery(.{ .ptr = &authority, .recover_fn = Authority.recover });
        authority.expected_use = .resolve;
        _ = (try owners.writeSource().batchGroupLocal(alloc, 7196, "hidden", resolve)) orelse return error.TestUnexpectedResult;
        try std.testing.expectEqual(decision, (try owners.writeSource().txnStatusGroupLocalWithRequest(alloc, 7196, "hidden", .{
            .txn_id = batch_txn,
            .restore_staging_scope = scope.digest(),
            .restore_staging_plan_id = scope.plan_id,
        }, .{})).?);
        try std.testing.expectError(error.TableNotFound, owners.readSource().lookupGroupLocal(alloc, 7196, "hidden", "a", .{}, .read_index));
    }
}

test "restore publication recovers a cold compiled owner between preparation and admission" {
    const alloc = std.testing.allocator;
    const Source = kernel_owner_source.ProvisionedKernelOwnerSource;
    const staging = @import("antfly_local_sources").storage_db_restore_staging_contract;
    const schema_json = "{}";
    const tables = @import("../api/tables.zig");
    var parsed = try tables.parseValidatedTableSchema(alloc, schema_json);
    defer parsed.deinit(alloc);
    const schema = try tables.deriveRuntimeTableSchema(alloc, parsed);
    defer @import("antfly_local_sources").storage_schema.freeSchema(alloc, schema);
    const encoded_schema = try @import("antfly_local_sources").storage_schema.serializeSchema(alloc, schema);
    defer alloc.free(encoded_schema);
    const scope: staging.Scope = .{ .plan_id = @splat(1), .plan_digest = @splat(2), .source_artifact_digest = @splat(3), .source_namespace = .{ .table_id = 70, .shard_id = 7001, .range_id = 7001 }, .target_namespace = .{ .table_id = 71, .shard_id = 7196, .range_id = 7196 }, .target_schema_digest = staging.digest(encoded_schema) };
    const bootstrap: staging.OwnerBootstrap = .{ .scope = scope, .table_name = "hidden", .schema_json = schema_json, .indexes_json = "{}", .byte_range = .{ .start = "a", .end = "m" } };
    const bootstrap_json = try std.json.Stringify.valueAlloc(alloc, bootstrap, .{});
    defer alloc.free(bootstrap_json);
    const descriptor: @import("kernel_owner_descriptor.zig").Descriptor = .{ .lsm_root_generation = table_reads.backend_current_root_generation, .identity = .{ .table_id = 71, .shard_id = 7196, .range_id = 7196 }, .schema_json = schema_json, .indexes_json = "{}", .restore_bootstrap_json = bootstrap_json };
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", alloc);
    defer alloc.free(root);
    const Authority = struct {
        descriptor: @import("kernel_owner_descriptor.zig").Descriptor,
        expected: staging.Scope,
        expected_use: Source.RestoreDescriptorUse = .resolve,
        reads: usize = 0,
        fn recover(ptr: *anyopaque, allocator: std.mem.Allocator, group_id: u64, name: []const u8, digest: [32]u8, plan_id: [16]u8, use: Source.RestoreDescriptorUse, context: @import("antfly_local_sources").api_operation.RequestContext) !Source.OwnedRestoreDescriptor {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try context.ensureActive();
            try std.testing.expectEqual(@as(u64, 7196), group_id);
            try std.testing.expectEqualStrings("hidden", name);
            try std.testing.expectEqual(self.expected.digest(), digest);
            try std.testing.expectEqual(self.expected.plan_id, plan_id);
            try std.testing.expectEqual(self.expected_use, use);
            self.reads += 1;
            const schema_owned = try allocator.dupe(u8, self.descriptor.schema_json);
            errdefer allocator.free(schema_owned);
            const indexes_owned = try allocator.dupe(u8, self.descriptor.indexes_json);
            errdefer allocator.free(indexes_owned);
            const bootstrap_owned = try allocator.dupe(u8, self.descriptor.restore_bootstrap_json);
            var result = self.descriptor;
            result.schema_json = schema_owned;
            result.indexes_json = indexes_owned;
            result.restore_bootstrap_json = bootstrap_owned;
            return .{ .descriptor = result };
        }
        fn barrier(_: *anyopaque, _: u64, _: []const u8) !void {}
    };
    var authority = Authority{ .descriptor = descriptor, .expected = scope };
    const barrier: read_gate.ReadSafetyBarrier = .{ .ptr = &authority, .vtable = &.{ .wait_read_safe = Authority.barrier } };
    var owners = Source.init(alloc, root, table_catalog.emptyCatalogSource(), barrier);
    defer owners.deinit();
    _ = try owners.restoreOwnerControl(alloc, 7196, "hidden", descriptor, .{ .scope = scope, .action = .begin }, null, .{}, .{});
    const before = try (staging.Progress{ .scope = scope, .phase = .importing, .source_generation_proofs_complete = true }).encode(alloc);
    defer alloc.free(before);
    const imported = try (staging.Progress{ .scope = scope, .phase = .imported, .source_generation_proofs_complete = true }).encode(alloc);
    defer alloc.free(imported);
    try owners.applyPreparedReplicatedBatchGroupLocal(alloc, 7196, "hidden", descriptor, .{
        .restore_staging = .{ .import_page = .{ .expected = staging.digest(before), .next = imported, .scope = scope.digest(), .timestamps = &.{} } },
    });
    // Lose the hidden descriptor between preparation and Raft admission.
    // The captured finish must carry its plan identity and recover under
    // resolution authority after metadata has already published the cohort.
    _ = try owners.restoreOwnerControl(alloc, 7196, "hidden", descriptor, .{ .scope = scope, .action = .validate }, null, .{}, .{});
    const Publication = struct {
        owners: *Source,
        authority: *Authority,
        root: []const u8,
        barrier: read_gate.ReadSafetyBarrier,
        fn propose(ptr: *anyopaque, request: db_mod.types.BatchRequest, context: @import("antfly_local_sources").api_operation.RequestContext) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try context.ensureActive();
            try std.testing.expectEqual(self.authority.expected.plan_id, request.restore_staging_plan_id.?);
            try std.testing.expectEqual(self.authority.expected.digest(), request.restore_staging_scope.?);
            self.owners.deinit();
            self.owners.* = Source.init(std.testing.allocator, self.root, table_catalog.emptyCatalogSource(), self.barrier);
            _ = self.owners.withRestoreDescriptorRecovery(.{ .ptr = self.authority, .recover_fn = Authority.recover });
            self.authority.expected_use = .resolve;
            _ = (try self.owners.writeSource().batchGroupLocal(std.testing.allocator, 7196, "hidden", request)) orelse return error.TestUnexpectedResult;
        }
    };
    var publication = Publication{ .owners = &owners, .authority = &authority, .root = root, .barrier = barrier };
    const published = try owners.restoreOwnerControl(alloc, 7196, "hidden", descriptor, .{ .scope = scope, .action = .publish }, .{ .ptr = &publication, .propose = Publication.propose }, .{}, .{});
    try std.testing.expectEqual(staging.Phase.published, published.phase);
    try std.testing.expectEqual(@as(usize, 1), authority.reads);
}

test "transition lease reads unpublished owner metadata without admitting document reads" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", alloc);
    defer alloc.free(root);
    // This fixture deliberately has no public routing entry for the owner.
    // Only the admitted transition descriptor is allowed to open it.
    var source = kernel_owner_source.ProvisionedKernelOwnerSource.init(alloc, root, table_catalog.emptyCatalogSource(), read_gate.alreadyReadSafeBarrier());
    defer source.deinit();
    var lease = try source.leaseTransitionOwner(7199, "unpublished", .{
        .lsm_root_generation = table_reads.backend_current_root_generation,
        .identity = .{ .table_id = 71, .shard_id = 7199, .range_id = 7199 },
    });
    defer lease.deinit();
    const topology = @import("antfly_local_sources").storage_db_relational_integrity_topology_contract;
    const identity_json = try lease.readRelationalTopologyJson(alloc, "identity");
    defer alloc.free(identity_json);
    var identity = try std.json.parseFromSlice(topology.Identity, alloc, identity_json, .{});
    defer identity.deinit();
    try std.testing.expectEqual(@as(u64, 71), identity.value.namespace.table_id);
    try std.testing.expectEqual(@as(u64, 7199), identity.value.namespace.shard_id);
    const status_json = try lease.readRelationalTopologyJson(alloc, "status");
    defer alloc.free(status_json);
    var status = try std.json.parseFromSlice(topology.Status, alloc, status_json, .{});
    defer status.deinit();
    try std.testing.expect(status.value.drained and status.value.fence == null);
    // Exercise the compiled transition lease, not only native DB lookup: its
    // lifecycle allowlist must accept the same receipt mode as the wire.
    const receipt_json = try lease.readRelationalTopologyJson(alloc, "merge_copy_receipt");
    defer alloc.free(receipt_json);
    var receipt = try std.json.parseFromSlice(@import("antfly_local_sources").storage_db_merge_contract.CopyReceipt, alloc, receipt_json, .{});
    defer receipt.deinit();
    try std.testing.expectEqual(identity.value.namespace, receipt.value.namespace);
    try std.testing.expect(receipt.value.state == null);
    // An uninitialized owner is not affirmative document-copy authority.
    try std.testing.expect(!receipt.value.row_derived_document);
    try std.testing.expectError(error.InvalidArgument, lease.readRelationalTopologyJson(alloc, "document"));
    try std.testing.expectError(error.InvalidArgument, lease.readRelationalTopologyJson(alloc, ""));
    try std.testing.expectError(error.TableNotFound, source.readSource().lookupGroupLocal(alloc, 7199, "unpublished", "private-row", .{}, .read_index));
}

test "restore owner admission cannot pin an unimported replica generation" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/replicas", .{tmp.sub_path});
    defer alloc.free(root);
    const Catalog = struct {
        restoring: bool = true,

        fn snapshot(ptr: *anyopaque) !metadata_api.AdminSnapshot {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return .{
                .status = .{ .metadata_group_id = 1, .metrics = .{} },
                .tables = @constCast(&[_]metadata_table_manager.TableRecord{.{ .table_id = 7, .name = "docs", .indexes_json = "{}" }}),
                .ranges = if (!self.restoring) @constCast(&[_]metadata_table_manager.RangeRecord{.{
                    .group_id = 7001,
                    .table_id = 7,
                    .start_key = "",
                    .end_key = null,
                }}) else @constCast(&[_]metadata_table_manager.RangeRecord{.{
                    .group_id = 7001,
                    .table_id = 7,
                    .start_key = "",
                    .end_key = null,
                    .restore_backup_id = "backup",
                    .restore_location = "file:///backup",
                    .restore_snapshot_path = "groups/1.afb",
                    .restore_artifact_sha256 = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                }}),
                .stores = &.{},
                .placement_intents = &.{},
                .split_transitions = &.{},
                .merge_transitions = &.{},
            };
        }
        fn freeSnapshot(_: *anyopaque, _: *metadata_api.AdminSnapshot) void {}
    };
    var catalog = Catalog{};
    var source = kernel_owner_source.ProvisionedKernelOwnerSource.init(alloc, root, .{
        .ptr = &catalog,
        .vtable = &.{ .admin_snapshot = Catalog.snapshot, .free_admin_snapshot = Catalog.freeSnapshot },
    }, read_gate.alreadyReadSafeBarrier());
    defer source.deinit();
    // Force the production history: catalog restore intent is visible before
    // Raft bootstrap imports the generation. Background repair must not create
    // an empty resident DB that prevents bootstrap's exclusive publication.
    try std.testing.expectError(error.StorageReadTemporarilyUnavailable, source.reconcileTableGroup(7001, "docs"));
    try std.testing.expectError(error.StorageReadTemporarilyUnavailable, source.warmTableGroup(7001, "docs"));
    try std.testing.expectError(error.StorageReadTemporarilyUnavailable, source.restoreState(alloc, 7001, "docs"));
    try std.testing.expectEqual(@as(usize, 0), source.ownerCountForTest());

    // An owner admitted before the restore intent must not bypass the proof
    // when the catalog changes. Retirement releases its publication lease.
    catalog.restoring = false;
    _ = try source.reconcileTableGroup(7001, "docs");
    try std.testing.expectEqual(@as(usize, 1), source.ownerCountForTest());
    catalog.restoring = true;
    try std.testing.expectError(error.StorageReadTemporarilyUnavailable, source.warmTableGroup(7001, "docs"));
    try std.testing.expectEqual(@as(usize, 0), source.ownerCountForTest());
}

test "provisioned batch lookup scan and query share one opaque live storage owner" {
    const alloc = std.testing.allocator;
    var replica_tmp = std.testing.tmpDir(.{});
    defer replica_tmp.cleanup();
    var backup_tmp = std.testing.tmpDir(.{});
    defer backup_tmp.cleanup();
    const replica_root = try replica_tmp.dir.realPathFileAlloc(std.testing.io, ".", alloc);
    defer alloc.free(replica_root);
    const backup_root = try backup_tmp.dir.realPathFileAlloc(std.testing.io, ".", alloc);
    defer alloc.free(backup_root);

    const Catalog = struct {
        const metadata_incarnation: metadata_api.MetadataClusterIncarnation = "31313131313131313131313131313131".*;
        const indexes_json =
            \\{"dense_idx":{"type":"embeddings","external":true,"dimension":3},
            \\ "full_text_index_v0":{"type":"full_text","enrichments":[{"name":"document_units_v1","kind":"asset","field":"url","content_type":"application/json","producer_json":"{\"type\":\"document_extraction\",\"config\":{}}"}]},
            \\ "alg":{"type":"algebraic","version":1,"table":"articles","schema_version":1,
            \\        "group_fields":[{"name":"category","path":"category","type":"keyword"}],
            \\        "measure_fields":[{"name":"amount","path":"amount","type":"number"}],
            \\        "materializations":[{"name":"sum_by_category","op":"sum","group_by":["category"],"measure":"amount"}]},
            \\ "relations_graph":{"type":"graph","edge_types":[{"name":"mentions"}],"metrics":{"degree":{"enabled":true,"kind":"degree","refresh":"manual"}}}}
        ;

        accept_publication: bool = true,
        present: bool = true,
        include_cold_group: bool = false,

        fn iface(self: *@This()) table_catalog.CatalogSource {
            return .{
                .ptr = self,
                .vtable = &.{
                    .admin_snapshot = adminSnapshot,
                    .free_admin_snapshot = freeAdminSnapshot,
                    .routing_snapshot = table_catalog.TestAdminRoutingAdapter(adminSnapshot, freeAdminSnapshot).routingSnapshot,
                    .linearizable_routing_snapshot = table_catalog.TestAdminRoutingAdapter(adminSnapshot, freeAdminSnapshot).linearizableSnapshot,
                    .table_routing_snapshot = descriptorSnapshot,
                    .linearizable_table_routing_snapshot = descriptorSnapshot,
                    .free_routing_snapshot = table_catalog.TestAdminRoutingAdapter(adminSnapshot, freeAdminSnapshot).freeRoutingSnapshot,
                    .validate_publication = validatePublication,
                },
            };
        }

        fn descriptorSnapshot(ptr: *anyopaque, _: []const u8, deadline_ns: ?u64) !metadata_api.CatalogRoutingSnapshot {
            return table_catalog.TestAdminRoutingAdapter(adminSnapshot, freeAdminSnapshot).routingSnapshot(ptr, deadline_ns);
        }

        fn adminSnapshot(ptr: *anyopaque) !metadata_api.AdminSnapshot {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            var result: metadata_api.AdminSnapshot = .{
                .status = .{
                    .metadata_group_id = 1,
                    .metadata_incarnation = metadata_incarnation,
                    .metrics = .{},
                },
                .tables = @constCast((&[_]metadata_table_manager.TableRecord{.{
                    .table_id = 7,
                    .name = "articles",
                    .placement_role = "data",
                    .indexes_json = indexes_json,
                }})[0..]),
                .ranges = @constCast((&[_]metadata_table_manager.RangeRecord{.{
                    .group_id = 7001,
                    .table_id = 7,
                    .range_id = 7001,
                    .start_key = "",
                    .end_key = null,
                }})[0..]),
                .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
                .placement_intents = @constCast((&[_]raft_reconciler.PlacementIntent{})[0..]),
                .split_transitions = @constCast((&[_]metadata_transition_state.SplitTransitionRecord{})[0..]),
                .merge_transitions = @constCast((&[_]metadata_transition_state.MergeTransitionRecord{})[0..]),
            };
            if (!self.present) {
                result.tables = &.{};
                result.ranges = &.{};
            } else if (self.include_cold_group) {
                result.ranges = @constCast(&[_]metadata_table_manager.RangeRecord{
                    .{ .group_id = 7001, .table_id = 7, .range_id = 7001, .start_key = "", .end_key = "m" },
                    .{ .group_id = 7002, .table_id = 7, .range_id = 7002, .start_key = "m", .end_key = null },
                });
            }
            return result;
        }

        fn freeAdminSnapshot(_: *anyopaque, _: *metadata_api.AdminSnapshot) void {}

        fn validatePublication(ptr: *anyopaque, contract: metadata_api.CatalogPublicationContract) !bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (!self.accept_publication) return false;
            var snapshot = try adminSnapshot(ptr);
            return contract.matches(&snapshot);
        }
    };

    const LeaseCapture = struct {
        count: usize = 0,
        last_group_id: u64 = 0,

        fn barrier(self: *@This()) read_gate.ReadSafetyBarrier {
            return .{
                .ptr = self,
                .vtable = &.{ .wait_read_safe = waitReadSafe },
            };
        }

        fn waitReadSafe(ptr: *anyopaque, group_id: u64, _: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.count += 1;
            self.last_group_id = group_id;
        }
    };

    const GenerationTracker = struct {
        generation: u64 = table_reads.backend_current_root_generation,
        reservations: usize = 0,

        fn iface(self: *@This()) table_reads.GroupVisibleRootGenerationSource {
            return .{
                .ptr = self,
                .visible_root_generation_for_group = visible,
                .reserve_root_generation_for_group = reserve,
                .finish_root_generation_reservation = finish,
            };
        }

        fn visible(ptr: *anyopaque, _: u64) u64 {
            return (@as(*@This(), @ptrCast(@alignCast(ptr)))).generation;
        }

        fn reserve(ptr: *anyopaque, _: u64) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.reservations += 1;
        }

        fn finish(ptr: *anyopaque, _: u64, advance: bool) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            std.debug.assert(self.reservations > 0);
            if (advance) self.generation +%= 1;
            self.reservations -= 1;
        }
    };

    var snapshot_cache = @import("antfly_local_sources").api_runtime_status.TableRuntimeSnapshotCache.init(alloc);
    defer snapshot_cache.deinit();
    var catalog = Catalog{};
    var lease_capture = LeaseCapture{};
    var generations = GenerationTracker{};
    var owner_source = kernel_owner_source.ProvisionedKernelOwnerSource.init(
        alloc,
        replica_root,
        catalog.iface(),
        lease_capture.barrier(),
    );
    _ = owner_source.withGroupVisibleRootGeneration(generations.iface());
    _ = owner_source.withRuntimeStatusCache(&snapshot_cache);
    var owner_source_active = true;
    defer if (owner_source_active) owner_source.deinit();
    var write_source = table_writes.ProvisionedTableWriteSource.init(replica_root, catalog.iface());
    write_source.runtime_status_cache = &snapshot_cache;
    var write_source_active = true;
    defer if (write_source_active) write_source.deinit();
    _ = owner_source.withTransactionRecoverySource(write_source.transactionRecoverySource());
    _ = write_source.withLocalWriteSource(owner_source.writeSource());
    _ = write_source.withStorageSnapshotSource(owner_source.snapshotSource());
    _ = write_source.withStorageMaintenanceSource(owner_source.maintenanceSource());
    _ = write_source.withGroupVisibleRootGeneration(generations.iface());
    var read_source = table_reads.ProvisionedTableReadSource.init(
        replica_root,
        catalog.iface(),
        lease_capture.barrier(),
    );
    _ = read_source.withLocalReadSource(owner_source.readSource());
    _ = read_source.withGroupVisibleRootGeneration(generations.iface());

    try std.testing.expect((try write_source.source().createTable(alloc, "articles", .{})) != null);
    {
        // A guarded merge copy pins the transition descriptor without the
        // catalog's initial-range hint. Its final donor proposal must drop
        // only that native pin before ordinary admission reacquires the exact
        // catalog descriptor, retaining the transition admission gate.
        var descriptor = try owner_source.loadDescriptor(alloc, 7001, "articles");
        defer descriptor.deinit(alloc);
        try std.testing.expect(descriptor.initial_range != null);
        var transition_descriptor = descriptor.view();
        transition_descriptor.initial_range = null;
        var activity = write_source.beginGroupTransitionActivity("articles", 7001);
        defer activity.deinit();
        var copied_owner = try owner_source.leaseTransitionOwner(7001, "articles", transition_descriptor);
        var pinned = true;
        defer if (pinned) copied_owner.deinit();
        try std.testing.expectError(error.StorageBusy, owner_source.writeSource().preflightWriteAdmissionGroupLocal(7001, "articles"));
        copied_owner.deinit();
        pinned = false;
        try std.testing.expect(write_source.hasReadBlockingActivityBestEffort("articles", 7001));
        try std.testing.expect((try owner_source.writeSource().preflightWriteAdmissionGroupLocal(7001, "articles")) != null);
        try std.testing.expect(write_source.hasReadBlockingActivityBestEffort("articles", 7001));
    }
    {
        const response = (try write_source.source().graphMetricAction(alloc, "articles", "relations_graph", "degree", "pause")) orelse return error.ExpectedGraphMetricStatus;
        var status = response;
        defer status.deinit(alloc);
        try std.testing.expect(status.maintenance_paused);
        const resumed = (try write_source.source().graphMetricAction(alloc, "articles", "relations_graph", "degree", "resume")) orelse return error.ExpectedGraphMetricStatus;
        var resumed_status = resumed;
        defer resumed_status.deinit(alloc);
        try std.testing.expect(!resumed_status.maintenance_paused);
    }
    // A storage transition can outlive a request. Admission must stop waiting
    // on the request's controls, without altering the transition's ownership.
    const Admission = struct {
        fn expectTimeout(outcome: anytype) !void {
            // One deadline covers catalog projection and owner admission. A
            // busy host can exhaust it in either phase; retain each phase's
            // diagnostic identity rather than assuming catalog capture fits
            // inside this deliberately short real-time budget. Fake-clock
            // tests separately verify the exact catalog error and budget.
            if (outcome) |_| return error.TestExpectedError else |err| switch (err) {
                error.Timeout, error.CatalogRoutingSnapshotTimeout => {},
                else => return err,
            }
        }
        fn expectCancellation(outcome: anytype) !void {
            if (outcome) |_| return error.TestExpectedError else |err| switch (err) {
                error.Cancelled, error.Canceled => {},
                else => return err,
            }
        }
    };
    {
        const time = @import("antfly_platform").time;
        var exclusive = try owner_source.exclusiveLeaseForTest(7001);
        defer exclusive.deinit();
        const entry = exclusive.entry;
        const started = time.monotonicNs();
        try Admission.expectTimeout(owner_source.readSource().queryGroupLocal(alloc, 7001, "articles", .{
            .execution_deadline_ns = started + 20 * std.time.ns_per_ms,
        }, .stale));
        try std.testing.expect(time.monotonicNs() - started < 4 * std.time.ns_per_s);
        try std.testing.expect(entry.exclusive_active);
        try Admission.expectTimeout(owner_source.readSource().lookupGroupLocal(alloc, 7001, "articles", "doc:1", .{
            .execution_deadline_ns = time.monotonicNs() + 20 * std.time.ns_per_ms,
        }, .stale));
        try std.testing.expect(entry.exclusive_active);
        const CancelAfter = struct {
            at: u64,
            fn requested(ptr: *const anyopaque) bool {
                const self: *const @This() = @ptrCast(@alignCast(ptr));
                return @import("antfly_platform").time.monotonicNs() >= self.at;
            }
        };
        const cancel = CancelAfter{ .at = time.monotonicNs() + 20 * std.time.ns_per_ms };
        try Admission.expectCancellation(owner_source.readSource().queryGroupLocal(alloc, 7001, "articles", .{
            .cancellation = .{ .ptr = &cancel, .is_cancelled_fn = CancelAfter.requested },
        }, .stale));
        try std.testing.expect(entry.exclusive_active);
    }
    // Registry contention must use the same interruptible wait, not a spin lock
    // that prevents the request from reaching its cancellation checks.
    {
        // Let the status publisher finish any current registry visit.
        // Start the request budget only after this fixture owns the lock.
        const clock = @import("antfly_platform").time;
        const until = clock.monotonicNs() +| std.time.ns_per_s;
        while (!owner_source.mutex.tryLock()) {
            if (clock.monotonicNs() >= until) return error.TestRegistryBusy;
            try std.Io.sleep(std.testing.io, .fromMilliseconds(1), .awake);
        }
        defer owner_source.mutex.unlock();
        try Admission.expectTimeout(owner_source.readSource().queryGroupLocal(alloc, 7001, "articles", .{
            .execution_deadline_ns = @import("antfly_platform").time.monotonicNs() + 20 * std.time.ns_per_ms,
        }, .stale));
    }

    // Background publication uses only existing owners and does not open a DB.
    {
        const owner_count = owner_source.ownerCountForTest();
        const misses = owner_source.cacheStats().miss_count;
        const clock = @import("antfly_platform").time;
        const until = clock.monotonicNs() +| std.time.ns_per_s;
        var published = while (clock.monotonicNs() < until) {
            write_source.publishCachedWriterRuntimeStatusesBestEffort(alloc);
            if (try snapshot_cache.snapshot(alloc, "articles")) |observed| break observed;
            try std.testing.io.sleep(.fromMilliseconds(1), .awake);
        } else return error.ExpectedResidentGroupObservation;
        defer published.deinit(alloc);
        try std.testing.expectEqual(owner_count, owner_source.ownerCountForTest());
        try std.testing.expectEqual(misses, owner_source.cacheStats().miss_count);
        try std.testing.expectEqual(@as(usize, 1), published.items.len);
        try std.testing.expectEqual(@as(u64, 7001), published.items[0].group_id);
        try std.testing.expectEqual(@import("antfly_local_sources").api_runtime_status.RuntimeStatusFreshness.fresh, published.items[0].metadata.freshness);
    }

    try std.testing.expectEqual(@as(usize, 1), owner_source.ownerCountForTest());
    // A delayed startup warmup must not retire the owner already installed by
    // foreground work or startup catch-up. Its workers and future observations
    // belong to that resident owner even when no API lease is currently held.
    const before_warmup = owner_source.cacheStats();
    const resident_owner = owner_source.entries.items[0];
    try owner_source.warmTableGroup(7001, "articles");
    try std.testing.expectEqual(@as(usize, 1), owner_source.ownerCountForTest());
    try std.testing.expectEqual(resident_owner, owner_source.entries.items[0]);
    try std.testing.expectEqual(before_warmup.miss_count, owner_source.cacheStats().miss_count);
    {
        // Start with the complete two-range catalog, retaining only one owner.
        // Adding the sibling to the original fixture would also change its
        // resident range from ["", infinity) to ["", "m") without a topology
        // transition. Status correctly refuses that stale descriptor.
        var status_tmp = std.testing.tmpDir(.{});
        defer status_tmp.cleanup();
        const status_root = try status_tmp.dir.realPathFileAlloc(std.testing.io, ".", alloc);
        defer alloc.free(status_root);
        var status_catalog = Catalog{ .include_cold_group = true };
        var status_source = kernel_owner_source.ProvisionedKernelOwnerSource.init(alloc, status_root, status_catalog.iface(), read_gate.alreadyReadSafeBarrier());
        defer status_source.deinit();
        _ = try status_source.reconcileTableGroup(7001, "articles");
        var partial_status = (try status_source.writeSource().localRuntimeStatuses(alloc, "articles")) orelse return error.ExpectedResidentGroupObservation;
        defer partial_status.deinit(alloc);
        try std.testing.expectEqual(@as(usize, 1), partial_status.items.len);
        try std.testing.expectEqual(@as(u64, 7001), partial_status.items[0].group_id);
        try std.testing.expectEqual(@as(usize, 1), status_source.ownerCountForTest());
        const status_owner = status_source.entries.items[0];
        status_owner.exclusive_active = true;
        defer status_owner.exclusive_active = false;
        try std.testing.expect((try status_source.writeSource().localRuntimeStatuses(alloc, "articles")) == null);
    }
    // A compiled owner must return its post-reconcile observation to the
    // control-plane publisher. Completing the DB mutation without those facts
    // leaves exact activation retrying EmptyTargetedIndexObservation forever.
    var before_activation = (try snapshot_cache.snapshot(alloc, "articles")).?;
    defer before_activation.deinit(alloc);
    const before_status = before_activation.items[0];
    const expected_index = for (before_status.stats.indexes) |item| {
        if (std.mem.eql(u8, item.name, "dense_idx")) break item;
    } else return error.ExpectedDenseIndex;
    _ = try write_source.source().createIndex(alloc, "articles", "dense_idx", "{\"type\":\"embeddings\",\"external\":true,\"dimension\":3}");
    {
        const time = @import("antfly_platform").time;
        const deadline = time.monotonicNs() + 5 * std.time.ns_per_s;
        var io_impl = std.Io.Threaded.init(alloc, .{});
        defer io_impl.deinit();
        while (write_source.structural_reconcile_scheduled.load(.acquire) and time.monotonicNs() < deadline)
            try io_impl.io().sleep(.fromMilliseconds(5), .awake);
        try std.testing.expect(!write_source.structural_reconcile_scheduled.load(.acquire));
        // Completion requires fresh publication of this exact incarnation,
        // not merely an idle worker (which could also mean discarded work).
        var published = (try snapshot_cache.snapshot(alloc, "articles")) orelse return error.ExpectedActivationPublication;
        defer published.deinit(alloc);
        try std.testing.expectEqual(@as(usize, 1), published.items.len);
        const status = published.items[0];
        try std.testing.expectEqual(@as(u64, 7001), status.group_id);
        try std.testing.expectEqual(generations.generation, status.metadata.lsm_root_generation);
        try std.testing.expectEqual(.fresh, status.metadata.freshness);
        try std.testing.expectEqual(.live_writer_publish, status.metadata.source);
        try std.testing.expect(status.metadata.target_observation_complete);
        try std.testing.expect(status.metadata.updated_at_ns > before_status.metadata.updated_at_ns);
        const activated = for (status.stats.indexes) |item| {
            if (std.mem.eql(u8, item.name, "dense_idx")) break item;
        } else return error.ExpectedActivatedDenseIndex;
        try std.testing.expectEqual(expected_index.coverage_generation, activated.coverage_generation);
        try std.testing.expectEqual(expected_index.coverage_config_hash, activated.coverage_config_hash);
    }
    const initial_cache_stats = owner_source.cacheStats();
    try std.testing.expect(initial_cache_stats.miss_count >= 1);
    const initial_context_metrics = try owner_source.contextMetrics();
    try std.testing.expectEqual(abi.abi_version, initial_context_metrics.version);
    const initial_maintenance = try owner_source.maintenanceSource().maintenanceSnapshot(false);
    try std.testing.expectEqual(@as(usize, 1), initial_maintenance.owner_count);
    _ = write_source.lsmMaintenanceScoreBestEffort();
    _ = write_source.nextLsmMaintenanceWakeDelayNsBestEffort();
    const initial_round = try owner_source.maintenanceSource().runLsmRound(false);
    if (initial_round.group_id) |group_id| try std.testing.expectEqual(@as(u64, 7001), group_id);

    _ = try write_source.source().batch(alloc, "articles", .{
        .writes = &.{
            .{ .key = "doc:a", .value = "{\"title\":\"alpha\",\"category\":\"news\",\"amount\":10,\"url\":\"data:text/plain;base64,YWxwaGEgYmV0YQ==\",\"_embeddings\":{\"dense_idx\":[1,0,0]}}" },
            .{ .key = "doc:b", .value = "{\"title\":\"beta\",\"category\":\"news\",\"amount\":20,\"_embeddings\":{\"dense_idx\":[0,1,0]}}" },
        },
        .graph_writes = &.{.{
            .index_name = "relations_graph",
            .source = "doc:a",
            .target = "doc:b",
            .edge_type = "mentions",
            .weight = 0.75,
        }},
        .timestamp_ns = 4242,
        .sync_level = .full_index,
    });
    const txn_id: db_mod.types.TxnId = .{ 15, 14, 13, 12, 11, 10, 9, 8, 7, 6, 5, 4, 3, 2, 1, 0 };
    const txn_participant = "table2:00000008:articles:7001";
    try std.testing.expect((try write_source.source().txnBeginGroupLocal(
        alloc,
        7001,
        "articles",
        txn_id,
        5_000,
        0,
        true,
        &.{txn_participant},
    )) != null);
    try std.testing.expectEqual(
        db_mod.types.TxnStatus.pending,
        (try write_source.source().txnStatusGroupLocal(alloc, 7001, "articles", txn_id)).?,
    );
    try std.testing.expect((try write_source.source().txnPrepareGroupLocal(
        alloc,
        7001,
        "articles",
        txn_id,
        0,
        .{ .writes = &.{.{
            .key = "doc:txn",
            .value = "{\"title\":\"transactional\",\"category\":\"news\",\"amount\":30}",
        }} },
    )) != null);
    try std.testing.expect((try write_source.source().txnResolveGroupLocal(
        alloc,
        7001,
        "articles",
        txn_id,
        .committed,
        5_001,
        0,
        .full_index,
    )) != null);
    try std.testing.expect((try write_source.source().txnAcknowledgeGroupLocal(
        alloc,
        7001,
        "articles",
        txn_id,
        txn_participant,
    )) != null);

    const backup_formats = [_]struct {
        format: backup_contract.BackupFormat,
        backup_id: []const u8,
    }{
        .{ .format = .portable, .backup_id = "portable-owner" },
        .{ .format = .native, .backup_id = "native-owner" },
    };
    var restore_shards: [backup_formats.len]?[]backup_contract.ShardSnapshot = @splat(null);
    defer for (&restore_shards) |*shards| {
        if (shards.*) |value| table_writes.freeStorageKernelBackupShards(alloc, value);
    };
    for (backup_formats, 0..) |backup, backup_index| {
        const shards = (try write_source.source().backupTable(alloc, "articles", .{
            .backup_root = backup_root,
            .backup_id = backup.backup_id,
            .format = backup.format,
        })).?;
        restore_shards[backup_index] = shards;
        try std.testing.expectEqual(@as(usize, 1), shards.len);
        try std.testing.expectEqual(@as(u64, 7001), shards[0].group_id);
        try std.testing.expect(shards[0].artifact_size_bytes > 0);
        try std.testing.expectEqual(@as(usize, 64), shards[0].artifact_sha256.len);
        const artifact_path = try std.fs.path.join(alloc, &.{ backup_root, shards[0].snapshot_path });
        defer alloc.free(artifact_path);
        var backup_io_impl = std.Io.Threaded.init(alloc, .{});
        defer backup_io_impl.deinit();
        _ = try std.Io.Dir.cwd().statFile(backup_io_impl.io(), artifact_path, .{});
    }
    try std.testing.expectEqual(@as(usize, 1), owner_source.ownerCountForTest());
    try std.testing.expectEqual(
        db_mod.types.TxnStatus.committed,
        (try write_source.source().txnStatusGroupLocal(alloc, 7001, "articles", txn_id)).?,
    );
    try std.testing.expectEqual(@as(usize, 1), owner_source.ownerCountForTest());
    try std.testing.expect((try write_source.source().beginBulkIngest(alloc, "articles")) != null);
    try std.testing.expect(write_source.hasActiveBulkIngestSession());
    try std.testing.expectEqual(
        @as(usize, 0),
        (try owner_source.maintenanceSource().maintenanceSnapshot(false)).owner_count,
    );
    try std.testing.expectEqual(
        @as(?u64, null),
        (try owner_source.maintenanceSource().runLsmRound(false)).group_id,
    );
    try std.testing.expect((try write_source.source().beginBulkIngest(alloc, "articles")) != null);
    _ = try write_source.source().batch(alloc, "articles", .{
        .writes = &.{.{
            .key = "doc:bulk",
            .value = "{\"title\":\"bulk\",\"category\":\"archive\",\"amount\":5}",
        }},
        .timestamp_ns = 4243,
        .sync_level = .write,
    });
    try std.testing.expect((try write_source.source().finishBulkIngest(
        alloc,
        "articles",
        .{ .compact = false },
    )) != null);
    try std.testing.expect(write_source.hasActiveBulkIngestSession());
    try std.testing.expect((try write_source.source().finishBulkIngest(
        alloc,
        "articles",
        .{ .compact = false },
    )) != null);
    try std.testing.expect(!write_source.hasActiveBulkIngestSession());
    try std.testing.expectEqual(
        @as(usize, 1),
        (try owner_source.maintenanceSource().maintenanceSnapshot(false)).owner_count,
    );
    _ = try write_source.runDensePostingMaintenanceRoundBestEffort();
    try std.testing.expectEqual(@as(usize, 1), owner_source.ownerCountForTest());
    try std.testing.expect((try write_source.source().beginBulkIngest(alloc, "articles")) != null);
    try std.testing.expectError(
        error.AutoBulkIngestBusy,
        write_source.finishManagedWriterAutoBulkForTransition(7001, "articles"),
    );
    write_source.source().abortBulkIngest("articles");
    try write_source.finishManagedWriterAutoBulkForTransition(7001, "articles");
    try std.testing.expect(!write_source.finishExpiredAutoBulkIngestBestEffort());
    try std.testing.expectEqual(@as(u64, 0), write_source.autoBulkIngestStatsBestEffort().open_entries);
    try std.testing.expectEqual(@as(usize, 1), owner_source.ownerCountForTest());
    // Background work from bulk ingest can briefly hold the DB apply lock.
    const reconcile_clock = @import("antfly_platform").time;
    const reconcile_deadline = reconcile_clock.monotonicNs() +| std.time.ns_per_s;
    while (true) {
        const structural = (try owner_source.writeSource().reconcileTableGroupLocal(
            7001,
            "articles",
            null,
            false,
        )) orelse return error.MissingTable;
        if (structural.state != .busy) {
            try std.testing.expectEqual(.complete, structural.state);
            break;
        }
        if (reconcile_clock.monotonicNs() >= reconcile_deadline) return error.TestServingReconcileDidNotComplete;
        try std.testing.io.sleep(.fromMilliseconds(1), .awake);
    }
    try std.testing.expectEqual(@as(usize, 1), owner_source.ownerCountForTest());

    var replicated_descriptor = try owner_source.loadDescriptor(alloc, 7001, "articles");
    defer replicated_descriptor.deinit(alloc);
    try owner_source.applyPreparedReplicatedBatchGroupLocal(
        alloc,
        7001,
        "articles",
        replicated_descriptor.view(),
        .{
            .timestamp_ns = 4243,
            .sync_level = .full_index,
        },
    );
    {
        // Prepared replay must remain usable while the catalog is unavailable,
        // and must fail closed if no resident generation was prepared. Use an
        // empty command: replicated deletes require separately ordered graph
        // cleanup, which this owner-sharing fixture does not drive.
        const saved_catalog = owner_source.catalog;
        owner_source.catalog = table_catalog.emptyCatalogSource();
        defer owner_source.catalog = saved_catalog;
        try std.testing.expect((try owner_source.writeSource().replicatedBatchGroupLocal(
            alloc,
            7001,
            "articles",
            .{},
            true,
            null,
        )) != null);
        try std.testing.expectError(error.StorageOwnerAdmissionPending, owner_source.writeSource().replicatedBatchGroupLocal(
            alloc,
            7002,
            "unprepared",
            .{},
            true,
            null,
        ));
    }
    try owner_source.waitForCurrentSyncGroupLocal(7001, "articles", .full_index);
    try owner_source.applyHotStandbyReplicationRecordGroupLocal(7001, "articles", .{
        .kind = .checkpoint,
        .cluster_id = 1,
        .shard_id = 7001,
        .table_id = 7,
        .timeline_id = 1,
        .epoch = 1,
        .lsn = 0,
        .previous_lsn = 0,
    });

    var lookup = (try read_source.source().lookup(alloc, "articles", "doc:a", .{
        .fields = &.{"title"},
        .include_all_fields = false,
    }, .read_index)).?;
    defer lookup.deinit(alloc);
    try std.testing.expectEqual(@as(u64, 4242), lookup.version);
    try std.testing.expect(std.mem.indexOf(u8, lookup.json, "alpha") != null);
    try std.testing.expect(std.mem.indexOf(u8, lookup.json, "dense_idx") == null);

    var txn_lookup = (try read_source.source().lookup(alloc, "articles", "doc:txn", .{}, .read_index)).?;
    defer txn_lookup.deinit(alloc);
    try std.testing.expect(std.mem.indexOf(u8, txn_lookup.json, "transactional") != null);

    try std.testing.expect((try read_source.source().lookup(
        alloc,
        "articles",
        "doc:missing",
        .{},
        .read_index,
    )) == null);

    var scan = (try read_source.source().scan(alloc, "articles", "doc:a", "doc:z", .{
        .inclusive_from = true,
        .exclusive_to = true,
        .include_documents = true,
        .limit = 10,
        .fields = &.{"title"},
        .include_all_fields = false,
        .filter_query_json = "{\"term\":{\"path\":\"/title\",\"value\":\"alpha\"}}",
    }, .read_index)).?;
    defer scan.deinit(alloc);
    try std.testing.expect(std.mem.indexOf(u8, scan.ndjson, "doc:a") != null);
    try std.testing.expect(std.mem.indexOf(u8, scan.ndjson, "alpha") != null);
    try std.testing.expect(std.mem.indexOf(u8, scan.ndjson, "doc:b") == null);
    try std.testing.expect(std.mem.indexOf(u8, scan.ndjson, "dense_idx") == null);

    var query = try query_api.parsePublicQueryRequest(
        alloc,
        null,
        "articles",
        "{\"query\":{\"match_all\":{}},\"limit\":10}",
    );
    defer query.deinit(alloc);
    var response = (try read_source.source().query(alloc, "articles", query.req, .read_index)).?;
    defer response.deinit(alloc);

    try std.testing.expect(std.mem.indexOf(u8, response.json, "articles") != null);
    try std.testing.expect(std.mem.indexOf(u8, response.json, "doc:a") != null);
    try std.testing.expect(std.mem.indexOf(u8, response.json, "doc:b") != null);

    var dense_query = try query_api.parseQueryRequest(
        alloc,
        null,
        "articles",
        "{\"embeddings\":{\"dense_idx\":[1.0,0.0,0.0]},\"indexes\":[\"dense_idx\"],\"limit\":2}",
    );
    defer dense_query.deinit(alloc);
    var preflight = (try read_source.source().preflightQuery(
        alloc,
        "articles",
        dense_query.req,
        .read_index,
        1000,
    )).?;
    defer preflight.deinit(alloc);
    try std.testing.expectEqual(@as(u32, 1), preflight.dense_query_count);
    try std.testing.expectEqual(@as(usize, 1), preflight.embedding_indexes.len);
    try std.testing.expectEqualStrings("dense_idx", preflight.embedding_indexes[0].name);
    // Named composed embeddings are not the single-vector worker fast path.
    try std.testing.expectEqual(@as(u32, 0), preflight.vector_worker_candidate_count);
    try std.testing.expectEqual(@as(u32, 0), preflight.vector_worker_fallback_count);

    var dense_response = (try read_source.source().query(alloc, "articles", dense_query.req, .read_index)).?;
    defer dense_response.deinit(alloc);
    const first_doc_a = std.mem.indexOf(u8, dense_response.json, "doc:a") orelse return error.MissingDenseHit;
    const second_doc_b = std.mem.indexOf(u8, dense_response.json, "doc:b") orelse return error.MissingDenseHit;
    try std.testing.expect(first_doc_a < second_doc_b);

    const text_stats_body =
        \\{"fields":[{"index_name":"full_text_index_v0","field":"_all","terms":["alpha"]}]}
    ;
    var text_stats_response = (try read_source.source().textStatsGroupLocal(
        alloc,
        7001,
        "articles",
        text_stats_body,
    )).?;
    defer text_stats_response.deinit(alloc);
    var text_stats = try table_reads.parseTextStatsHttpResponse(alloc, text_stats_body, text_stats_response.json);
    defer text_stats.deinit(alloc);
    switch (text_stats) {
        .fields => |fields| {
            try std.testing.expectEqual(@as(usize, 1), fields.fields.len);
            try std.testing.expectEqual(@as(u32, 4), fields.fields[0].global_doc_count);
            try std.testing.expectEqual(@as(u32, 1), fields.fields[0].term_doc_freqs[0].doc_freq);
        },
        .background_fields => return error.UnexpectedBackgroundTextStats,
    }
    try std.testing.expectError(
        error.IdentityReadGenerationChanged,
        read_source.source().textStatsGroupLocal(
            alloc,
            7001,
            "articles",
            "{\"_identity_read_generation\":999999,\"fields\":[{\"index_name\":\"full_text_index_v0\",\"field\":\"_all\",\"terms\":[\"alpha\"]}]}",
        ),
    );

    const algebraic_ir = db_mod.algebraic.ir;
    const sum_expr = algebraic_ir.TensorExpr{
        .fragment = .reduce,
        .input_dims = &.{ .doc, .scalar },
        .output_dims = &.{.bucket},
        .semantic_id = "sum_by_category",
        .layout = .materialized_expr,
        .law_id = .sum,
    };
    var sum_plan = (try algebraic_ir.planMaterializedExpressionAlloc(alloc, sum_expr)).?;
    defer sum_plan.deinit(alloc);
    const algebraic_body = try table_reads.encodeAlgebraicPartialsRequestWithProgramAtGeneration(
        alloc,
        "alg",
        null,
        &.{sum_plan.access_path},
        &.{sum_expr},
        null,
    );
    defer alloc.free(algebraic_body);
    var algebraic_response = (try read_source.source().algebraicPartialsGroupLocal(
        alloc,
        7001,
        "articles",
        algebraic_body,
    )).?;
    defer algebraic_response.deinit(alloc);
    try std.testing.expect(std.mem.indexOf(u8, algebraic_response.json, "\"partials\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, algebraic_response.json, "sum_by_category") != null);
    try std.testing.expectError(
        error.InvalidQueryRequest,
        read_source.source().algebraicPartialsGroupLocal(alloc, 7001, "articles", "{}"),
    );

    var expand_req = distributed_graph.GraphExpandRequest{
        .name = try alloc.dupe(u8, "mentions"),
        .index_name = try alloc.dupe(u8, "relations_graph"),
        .frontier = try alloc.dupe(distributed_graph.GraphFrontierItem, &.{.{
            .id = 1,
            .key = try alloc.dupe(u8, "doc:a"),
        }}),
        .exclude_nodes = @constCast((&[_]distributed_graph.GraphNodeIdentity{})[0..]),
        .exclude_edges = @constCast((&[_][]u8{})[0..]),
        .params = .{ .max_depth = 1, .max_results = 10 },
    };
    defer expand_req.deinit(alloc);
    var expand_response = (try read_source.source().graphExpandGroupLocal(
        alloc,
        7001,
        "articles",
        expand_req,
        .read_index,
    )).?;
    defer expand_response.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 1), expand_response.expansions.len);
    try std.testing.expectEqualStrings("doc:a", expand_response.expansions[0].frontier_key);
    try std.testing.expect(expand_response.expansions[0].graph_result.nodes.len > 0);

    var graph_lookup = (try indexes_api.lookupSingleIndexConfig(
        alloc,
        Catalog.indexes_json,
        "relations_graph",
    )).?;
    defer graph_lookup.deinit();
    const graph_identity = (try indexes_api.indexRuntimeIdentity(
        alloc,
        "relations_graph",
        graph_lookup.config,
    )).?;
    var hydrate_req = distributed_graph.GraphHydrateRequest{
        .keys = try alloc.alloc([]u8, 2),
        .incoming_index_name = try alloc.dupe(u8, "relations_graph"),
        .incoming_index_identity = .{
            .incarnation = graph_identity.incarnation,
            .config_hash = graph_identity.config_hash,
        },
        .incoming_index_name_owned = true,
    };
    hydrate_req.keys[0] = try alloc.dupe(u8, "doc:a");
    hydrate_req.keys[1] = try alloc.dupe(u8, "doc:b");
    defer hydrate_req.deinit(alloc);
    var hydrate_response = (try read_source.source().graphHydrateGroupLocal(
        alloc,
        7001,
        "articles",
        hydrate_req,
        .read_index,
    )).?;
    defer hydrate_response.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 2), hydrate_response.hits.len);
    try std.testing.expectEqualSlices(bool, &.{ false, true }, hydrate_response.has_incoming);
    try std.testing.expect(hydrate_response.incoming_index_identity.eql(hydrate_req.incoming_index_identity));

    const graph_path = db_mod.algebraic.ir.graphEdgeAccessPath("relations_graph");
    var edges_req = distributed_graph.GraphEdgesRequest{
        .index_name = try alloc.dupe(u8, "relations_graph"),
        .key = try alloc.dupe(u8, "doc:a"),
        .direction = .out,
        .tensor_access_path = .{
            .owner = try alloc.dupe(u8, graph_path.owner),
            .layout = graph_path.layout,
            .fragments = try alloc.dupe(db_mod.algebraic.ir.TensorFragment, graph_path.fragments),
            .output_dims = try alloc.dupe(db_mod.algebraic.ir.Dimension, graph_path.output_dims),
            .law_ids = try alloc.dupe(db_mod.algebraic.law.Id, graph_path.law_ids),
        },
        .tensor_program = try distributed_graph.graphEdgesTensorProgramEnvelopeAlloc(alloc, "relations_graph"),
    };
    defer edges_req.deinit(alloc);
    var edges_response = (try read_source.source().graphEdgesGroupLocal(
        alloc,
        7001,
        "articles",
        edges_req,
        .read_index,
    )).?;
    defer edges_response.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 1), edges_response.edges.len);
    try std.testing.expectEqualStrings("doc:b", edges_response.edges[0].target);
    try std.testing.expect(edges_response.scanned_rows >= edges_response.edges.len);

    var manifest = (try read_source.source().documentArtifactManifest(
        alloc,
        "articles",
        "doc:a",
        "document_units_v1",
        .read_index,
    )) orelse return error.MissingDocumentArtifactManifest;
    defer manifest.deinit(alloc);
    try std.testing.expectEqualStrings("doc:a", manifest.document_id);
    try std.testing.expectEqualStrings("document_units_v1", manifest.artifact_name);
    try std.testing.expectEqualStrings("text", manifest.route_type);
    try std.testing.expectEqual(@as(usize, 1), manifest.unit_count);
    try std.testing.expect(manifest.child_ranges.len > 0);
    try std.testing.expectEqualStrings("unit", manifest.child_ranges[0].range_kind);
    try std.testing.expect(std.mem.indexOf(u8, manifest.manifest_json, "\"range_policy\"") != null);
    try std.testing.expect(manifest.state_json != null);

    var manifests = (try read_source.source().documentArtifactManifests(
        alloc,
        "articles",
        "doc:a",
        .read_index,
    )) orelse return error.MissingDocumentArtifactManifestList;
    defer manifests.deinit(alloc);
    try std.testing.expectEqualStrings("doc:a", manifests.document_id);
    try std.testing.expectEqual(@as(usize, 1), manifests.artifacts.len);
    try std.testing.expectEqualStrings("document_units_v1", manifests.artifacts[0].artifact_name);
    try std.testing.expect(manifests.artifacts[0].child_ranges.len > 0);
    try std.testing.expect(manifests.artifacts[0].state_json != null);
    try std.testing.expect((try read_source.source().documentArtifactManifest(
        alloc,
        "articles",
        "doc:missing",
        "document_units_v1",
        .read_index,
    )) == null);

    try std.testing.expectEqual(@as(?bool, true), try write_source.source().updateDocumentArtifactChildRangePlacement(
        alloc,
        "articles",
        "doc:a",
        "document_units_v1",
        .{
            .range_id = "range:000000",
            .placement = "remote",
            .owner_group_id = 7002,
            .placement_generation = 3,
            .route_status = "remote_committed",
        },
    ));
    var moved_manifest = (try read_source.source().documentArtifactManifest(
        alloc,
        "articles",
        "doc:a",
        "document_units_v1",
        .read_index,
    )) orelse return error.MissingDocumentArtifactManifest;
    defer moved_manifest.deinit(alloc);
    try std.testing.expectEqualStrings("remote", moved_manifest.child_ranges[0].placement);
    try std.testing.expectEqual(@as(?u64, 7002), moved_manifest.child_ranges[0].owner_group_id);

    const generation_before_reprocess = moved_manifest.generation;
    const accepted = (try write_source.source().reprocessDocumentArtifact(
        alloc,
        "articles",
        "doc:a",
        "document_units_v1",
    )) orelse return error.TestUnexpectedResult;
    try std.testing.expect(accepted.handled);
    // Reprocess acknowledges admission; inspect the newly published manifest
    // only after its explicit enrichment visibility fence.
    try owner_source.waitForCurrentSyncGroupLocal(7001, "articles", .full_index);
    var reprocessed_manifest = (try read_source.source().documentArtifactManifest(
        alloc,
        "articles",
        "doc:a",
        "document_units_v1",
        .read_index,
    )) orelse return error.MissingDocumentArtifactManifest;
    defer reprocessed_manifest.deinit(alloc);
    try std.testing.expect(reprocessed_manifest.generation > generation_before_reprocess);

    var range_reprocess = (try write_source.source().reprocessDocumentArtifactRangeGroupLocal(
        alloc,
        7001,
        "articles",
        "document_units_v1",
        .{ .from_key = "doc:a", .to_key = "doc:b", .limit = 1 },
    )) orelse return error.StorageKernelArtifactOperationMissing;
    defer range_reprocess.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 1), range_reprocess.scanned);
    try std.testing.expectEqual(@as(usize, 1), range_reprocess.reprocessed);

    var repair_issues = (try write_source.source().listArtifactRepairIssuesGroupLocal(
        alloc,
        7001,
        "articles",
        .{ .limit = 10 },
    )) orelse return error.StorageKernelArtifactOperationMissing;
    defer repair_issues.deinit(alloc);
    try std.testing.expectEqual(@as(u32, 10), repair_issues.limit);

    try std.testing.expectEqual(@as(?u64, 0), try write_source.source().applyDocumentArtifactChildRangeBatchGroupLocal(
        alloc,
        7001,
        "articles",
        "doc:a",
        "document_units_v1",
        .{},
    ));
    try std.testing.expect((try write_source.source().corruptEmbeddingArtifact(
        alloc,
        "articles",
        "doc:a",
        "dense_idx",
    )) != null);

    const CancelRepair = struct {
        fn requested(_: *anyopaque) bool {
            return true;
        }
    };
    var cancel_token: u8 = 0;
    try std.testing.expectError(error.Canceled, write_source.source().repairArtifactIssuesGroupLocalControlled(
        alloc,
        7001,
        "articles",
        .{ .limit = 10 },
        .{ .cancel_check = .{ .ptr = &cancel_token, .is_requested = CancelRepair.requested } },
    ));

    var cancellation = std.atomic.Value(bool).init(true);
    edges_req.cancellation = db_mod.types.CancellationToken.fromAtomic(&cancellation);
    try std.testing.expectError(
        error.Cancelled,
        read_source.source().graphEdgesGroupLocal(alloc, 7001, "articles", edges_req, .read_index),
    );
    cancellation.store(false, .release);
    edges_req.execution_deadline_ns = 1;
    try std.testing.expectError(
        error.Timeout,
        read_source.source().graphEdgesGroupLocal(alloc, 7001, "articles", edges_req, .read_index),
    );

    try std.testing.expectEqual(@as(usize, 1), owner_source.ownerCountForTest());
    try std.testing.expect(lease_capture.count > 0);
    try std.testing.expectEqual(@as(u64, 7001), lease_capture.last_group_id);
    try std.testing.expect(owner_source.cacheStats().hit_count > initial_cache_stats.hit_count);

    // Runtime status is a periodic observation. Bulk/replay publication may
    // still be sampling the preceding document set after the writes complete.
    const status_deadline = @import("antfly_platform").time.monotonicNs() + 5 * std.time.ns_per_s;
    var statuses = ready: while (true) {
        if (try write_source.source().localRuntimeStatuses(alloc, "articles")) |observed| {
            var current = observed;
            if (current.items.len == 1 and current.items[0].stats.doc_count == 4) break :ready current;
            current.deinit(alloc);
        }
        if (@import("antfly_platform").time.monotonicNs() >= status_deadline) return error.RuntimeStatusPublicationTimeout;
        try std.testing.io.sleep(.fromMilliseconds(5), .awake);
    };
    defer statuses.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 1), statuses.items.len);
    try std.testing.expectEqual(@as(u64, 7001), statuses.items[0].group_id);
    try std.testing.expectEqual(@as(u64, 4), statuses.items[0].stats.doc_count);
    try std.testing.expectEqual(.live_writer_publish, statuses.items[0].metadata.source);
    try std.testing.expectEqual(.fresh, statuses.items[0].metadata.freshness);
    try std.testing.expect(statuses.items[0].lsm_storage_stats != null);
    try std.testing.expect((try owner_source.restoreState(alloc, 7001, "articles")) == null);

    const lease_count_before_reopen = lease_capture.count;
    try std.testing.expectEqual(@as(usize, 1), owner_source.retireTable("articles"));
    try std.testing.expectEqual(@as(usize, 0), owner_source.ownerCountForTest());
    try std.testing.expect((try read_source.source().localRuntimeStatuses(alloc, "articles")) == null);
    try std.testing.expectEqual(@as(usize, 0), owner_source.ownerCountForTest());
    try std.testing.expectError(
        error.StorageReadTemporarilyUnavailable,
        read_source.source().observedDynamicFieldCapabilitySets(alloc, "articles", .{}),
    );
    try std.testing.expectEqual(@as(usize, 0), owner_source.ownerCountForTest());
    var reopened_lookup = (try read_source.source().lookup(
        alloc,
        "articles",
        "doc:b",
        .{},
        .read_index,
    )).?;
    defer reopened_lookup.deinit(alloc);
    try std.testing.expect(std.mem.indexOf(u8, reopened_lookup.json, "beta") != null);
    try std.testing.expectEqual(@as(usize, 1), owner_source.ownerCountForTest());
    try std.testing.expect(lease_capture.count > lease_count_before_reopen);

    const restore_uri = try std.fmt.allocPrint(alloc, "file://{s}", .{backup_root});
    defer alloc.free(restore_uri);
    const restore_source_location = try @import("antfly_local_sources").api_local_backups.restorePublicationIdentityAlloc(alloc, 17, "00000000000000000000000000001234", restore_uri);
    defer alloc.free(restore_source_location);
    const PublicationHook = struct {
        publish_count: usize = 0,
        rollback_count: usize = 0,
        fail_publish: bool = false,

        fn iface(self: *@This()) backup_contract.RestorePublicationHook {
            return .{
                .ptr = self,
                .publish_definition = publish,
                .rollback_definition = rollback,
            };
        }

        fn publish(ptr: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.publish_count += 1;
            if (self.fail_publish) return error.TestRestoreDefinitionRejected;
        }

        fn rollback(ptr: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.rollback_count += 1;
        }
    };
    // Exercise the production maintenance/status paths while restore stages,
    // publishes, rejects metadata publication, reconciles, and reopens owners.
    // Unlike the deterministic held-lease regression, this uses native workers
    // and the real compiled storage archive and backup bytes.
    const RestoreMaintenance = struct {
        source: *kernel_owner_source.ProvisionedKernelOwnerSource,
        stop: std.atomic.Value(bool) = .init(false),
        rounds: std.atomic.Value(usize) = .init(0),
        failure: ?anyerror = null,

        fn run(self: *@This()) void {
            while (!self.stop.load(.acquire)) {
                self.round() catch |err| {
                    self.failure = err;
                    return;
                };
                _ = self.rounds.fetchAdd(1, .release);
                std.testing.io.sleep(.fromMilliseconds(1), .awake) catch return;
            }
        }

        fn round(self: *@This()) !void {
            const maintenance = self.source.maintenanceSource();
            _ = try maintenance.maintenanceSnapshot(false);
            _ = try maintenance.runLsmRound(false);
            maintenance.publishRuntimeStatuses();
        }
    };
    var concurrent_maintenance = RestoreMaintenance{ .source = &owner_source };
    const maintenance_thread = try std.Thread.spawn(.{}, RestoreMaintenance.run, .{&concurrent_maintenance});
    var maintenance_joined = false;
    defer if (!maintenance_joined) {
        concurrent_maintenance.stop.store(true, .release);
        maintenance_thread.join();
    };
    const maintenance_deadline = std.Io.Clock.awake.now(std.testing.io).nanoseconds + 5 * std.time.ns_per_s;
    while (concurrent_maintenance.rounds.load(.acquire) == 0) {
        if (std.Io.Clock.awake.now(std.testing.io).nanoseconds >= maintenance_deadline) return error.TestMaintenanceNotStarted;
        try std.testing.io.sleep(.fromMilliseconds(1), .awake);
    }
    const rounds_before = concurrent_maintenance.rounds.load(.acquire);
    for (backup_formats, 0..) |backup, backup_index| {
        const mutation_key = if (backup.format == .portable) "doc:after-portable" else "doc:after-native";
        _ = try write_source.source().batch(alloc, "articles", .{
            .writes = &.{.{
                .key = mutation_key,
                .value = "{\"title\":\"must disappear after restore\"}",
            }},
            .timestamp_ns = 6000 + @as(u64, @intCast(backup_index)),
            .sync_level = .full_index,
        });
        var mutation_lookup = (try read_source.source().lookup(
            alloc,
            "articles",
            mutation_key,
            .{},
            .read_index,
        )).?;
        mutation_lookup.deinit(alloc);

        const backup_manifest: backup_contract.TableBackupManifest = .{
            .format = backup.format,
            .backup_id = backup.backup_id,
            .table_name = "articles",
            .description = "storage owner restore composition",
            .schema_json = "",
            .read_schema_json = "",
            .indexes_json = Catalog.indexes_json,
            .replication_sources_json = "",
            .shards = restore_shards[backup_index].?,
        };
        const restore_plan: backup_contract.TableRestorePlan = .{
            .backup_root = backup_root,
            .manifest = &backup_manifest,
            .artifact_backup_id = backup.backup_id,
            .source_location = restore_source_location,
            .replace_existing = true,
        };
        if (backup_index == 0) {
            var cancelled = std.atomic.Value(bool).init(true);
            var cancelled_plan = restore_plan;
            cancelled_plan.cancellation = .fromAtomic(&cancelled);
            try std.testing.expectError(error.Canceled, write_source.source().restoreTable(alloc, "articles", cancelled_plan));
            var hook = PublicationHook{ .fail_publish = true };
            var rejected_plan = restore_plan;
            rejected_plan.publication_hook = hook.iface();
            try std.testing.expectError(
                error.TestRestoreDefinitionRejected,
                write_source.source().restoreTable(alloc, "articles", rejected_plan),
            );
            try std.testing.expectEqual(@as(usize, 1), hook.publish_count);
            try std.testing.expectEqual(@as(usize, 0), hook.rollback_count);
            var retained_lookup = (try read_source.source().lookup(
                alloc,
                "articles",
                mutation_key,
                .{},
                .read_index,
            )).?;
            retained_lookup.deinit(alloc);
        }
        try std.testing.expect((try write_source.source().restoreTable(
            alloc,
            "articles",
            restore_plan,
        )) != null);
        try std.testing.expect((try read_source.source().lookup(
            alloc,
            "articles",
            mutation_key,
            .{},
            .read_index,
        )) == null);
        var restored_lookup = (try read_source.source().lookup(
            alloc,
            "articles",
            "doc:a",
            .{},
            .read_index,
        )).?;
        defer restored_lookup.deinit(alloc);
        try std.testing.expect(std.mem.indexOf(u8, restored_lookup.json, "alpha") != null);
        try std.testing.expectEqual(@as(usize, 1), owner_source.ownerCountForTest());

        var restore_state = (try owner_source.restoreState(alloc, 7001, "articles")) orelse
            return error.TestExpectedRestoreState;
        defer restore_state.deinit(alloc);
        try std.testing.expectEqualStrings(backup.backup_id, restore_state.backup_id);
        try std.testing.expectEqualStrings(restore_source_location, restore_state.location);
        try std.testing.expectEqualStrings(
            restore_shards[backup_index].?[0].artifact_sha256,
            restore_state.artifact_sha256,
        );
        try std.testing.expectEqual(@as(u64, 7001), restore_state.group_id);
        try std.testing.expect(restore_state.primary_restored);
        try std.testing.expect(restore_state.runtime_repair_complete);

        // An exact retry repairs through the same resident owner, and a
        // reconcile-only pass validates the committed physical identity.
        try std.testing.expect((try write_source.source().restoreTable(
            alloc,
            "articles",
            restore_plan,
        )) != null);
        var reconcile_plan = restore_plan;
        reconcile_plan.reconcile_only = true;
        reconcile_plan.replace_existing = false;
        // The receipt on the published generation is sufficient even when
        // the original archive root can no longer be opened.
        reconcile_plan.backup_root = "missing-repository-after-publication";
        try std.testing.expect((try write_source.source().restoreTable(
            alloc,
            "articles",
            reconcile_plan,
        )) != null);
        try std.testing.expectEqual(@as(usize, 0), owner_source.ownerCountForTest());
        const other_publication = try @import("antfly_local_sources").api_local_backups.restorePublicationIdentityAlloc(alloc, 18, "00000000000000000000000000001234", restore_uri);
        defer alloc.free(other_publication);
        reconcile_plan.source_location = other_publication;
        try std.testing.expectError(error.RestoreIdentityMismatch, write_source.source().restoreTable(alloc, "articles", reconcile_plan));
    }

    concurrent_maintenance.stop.store(true, .release);
    maintenance_thread.join();
    maintenance_joined = true;
    if (concurrent_maintenance.failure) |err| return err;
    try std.testing.expect(concurrent_maintenance.rounds.load(.acquire) > rounds_before);

    const accepted_snapshot = try shard_state_store.encodeGroupStateSnapshot(
        alloc,
        .{ .start = "", .end = "" },
        &.{.{
            .key = "doc:snapshot",
            .value = "{\"title\":\"published snapshot\",\"category\":\"archive\",\"amount\":30}",
        }},
        &.{},
    );
    defer alloc.free(accepted_snapshot);
    try write_source.installRaftSnapshotGroupLocal(alloc, 7001, accepted_snapshot);
    try std.testing.expectEqual(@as(usize, 0), owner_source.ownerCountForTest());
    try std.testing.expectEqual(@as(u64, 1), generations.generation);
    try std.testing.expectEqual(@as(usize, 0), generations.reservations);
    try std.testing.expect((try read_source.source().lookup(
        alloc,
        "articles",
        "doc:b",
        .{},
        .read_index,
    )) == null);
    var published_snapshot_lookup = (try read_source.source().lookup(
        alloc,
        "articles",
        "doc:snapshot",
        .{},
        .read_index,
    )).?;
    defer published_snapshot_lookup.deinit(alloc);
    try std.testing.expect(std.mem.indexOf(u8, published_snapshot_lookup.json, "published snapshot") != null);
    try std.testing.expectEqual(@as(usize, 1), owner_source.ownerCountForTest());

    const rejected_snapshot = try shard_state_store.encodeGroupStateSnapshot(
        alloc,
        .{ .start = "", .end = "" },
        &.{.{ .key = "doc:rejected", .value = "{\"title\":\"rejected snapshot\"}" }},
        &.{},
    );
    defer alloc.free(rejected_snapshot);
    catalog.accept_publication = false;
    try std.testing.expectError(
        error.CatalogChanged,
        write_source.installRaftSnapshotGroupLocal(alloc, 7001, rejected_snapshot),
    );
    try std.testing.expectEqual(@as(usize, 0), owner_source.ownerCountForTest());
    try std.testing.expectEqual(@as(u64, 1), generations.generation);
    try std.testing.expectEqual(@as(usize, 0), generations.reservations);
    try std.testing.expect((try read_source.source().lookup(
        alloc,
        "articles",
        "doc:rejected",
        .{},
        .read_index,
    )) == null);
    var rolled_back_snapshot_lookup = (try read_source.source().lookup(
        alloc,
        "articles",
        "doc:snapshot",
        .{},
        .read_index,
    )).?;
    defer rolled_back_snapshot_lookup.deinit(alloc);
    try std.testing.expect(std.mem.indexOf(u8, rolled_back_snapshot_lookup.json, "published snapshot") != null);
    try std.testing.expectEqual(@as(usize, 1), owner_source.ownerCountForTest());

    const group_path = try std.fmt.allocPrint(alloc, "{s}/group-7001/table-db", .{replica_root});
    defer alloc.free(group_path);
    const open_request: abi.OpenRequest = .{
        .path = .fromSlice(group_path),
        .table_name = .fromSlice("articles"),
        .has_identity_namespace = 1,
        .identity_table_id = 7,
        .identity_shard_id = 7001,
        .identity_range_id = 7001,
    };
    var duplicate: ?*anyopaque = null;
    try std.testing.expectEqual(abi.Status.lsm_root_writer_already_open, abi.antfly_storage_owner_open(&open_request, &duplicate));
    try std.testing.expect(duplicate == null);

    const cleanup_contract = @import("../metadata/topology_protocol.zig").DropCleanupContract{
        .table_id = 7,
        .expected_transition_generation = 0,
        .group_ids = &.{7001},
    };
    try std.testing.expectError(error.DropCleanupOwnershipInconclusive, write_source.source().dropTable(alloc, "articles", cleanup_contract));
    try std.testing.expectEqual(@as(usize, 1), owner_source.ownerCountForTest());
    // Physical cleanup follows the committed catalog drop; it cannot retire
    // a group while a linearizable catalog view still assigns that owner.
    catalog.present = false;
    catalog.accept_publication = true;
    try std.testing.expect((try write_source.source().dropTable(alloc, "articles", cleanup_contract)) != null);
    try std.testing.expectEqual(@as(usize, 0), owner_source.ownerCountForTest());
    var path_io_impl = std.Io.Threaded.init(alloc, .{});
    defer path_io_impl.deinit();
    try std.testing.expectError(
        error.FileNotFound,
        std.Io.Dir.cwd().access(path_io_impl.io(), group_path, .{}),
    );

    write_source.deinit();
    write_source_active = false;
    owner_source.deinit();
    owner_source_active = false;

    var reopened: ?*anyopaque = null;
    try std.testing.expectEqual(abi.Status.ok, abi.antfly_storage_owner_open(&open_request, &reopened));
    try std.testing.expect(reopened != null);
    abi.antfly_storage_owner_close(reopened);
}

// Direct owner calls bypass the Raft dispatcher. Mirror its transient
// writer admission retry, preserving the entry identity even on replay.
fn applyTimelineFixtureEntry(owner: *@import("kernel_owner_client.zig").Owner, fence: []const u8, stamp: [128]u8, rows: []const u8, term: u64, index: u64) !void {
    const clock = @import("antfly_platform").time;
    const deadline = clock.monotonicNs() +| 2 * std.time.ns_per_s;
    while (true) {
        return owner.statementAtRaftEntry("docs", fence, stamp, rows, term, index) catch |err| switch (err) {
            error.RaftApplyWriterUnavailable => {
                if (clock.monotonicNs() >= deadline) return err;
                try std.testing.io.sleep(.fromMilliseconds(1), .awake);
                continue;
            },
            else => return err,
        };
    }
}

test "compiled timeline owner survives remount and rejects obsolete apply" {
    const a = std.testing.allocator;
    const client = @import("kernel_owner_client.zig");
    const imports = @import("antfly_local_sources");
    // Maintenance can briefly hold apply admission after open. Only
    // retry an absent sample. A storage error must propagate immediately.
    const observe = struct {
        fn run(lease: client.Owner.Timeline, lineage: [16]u8) !?imports.storage_db_apply_receipts.visibility.TimelineProbe {
            for (0..1000) |_| {
                if (try lease.probeTimeline(lineage)) |result| return result;
                try std.testing.io.sleep(.fromMilliseconds(1), .awake);
            }
            return error.TimelineProbeTimeout;
        }
    }.run;
    const Stamp = @import("../data/statement_close.zig").Stamp;
    const T = @FieldType(imports.storage_db_apply_receipts.visibility.Progress, "closed");
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", a);
    defer a.free(root);
    try tmp.dir.createDirPath(std.testing.io, "group-21/table-db");
    const path = try std.fs.path.join(a, &.{ root, "group-21", "table-db" });
    defer a.free(path);
    const realm: [32]u8 = @splat('a');
    const timeline = try imports.common_topology_records.TableRecord.StatementTimeline.derive(realm, 7, 2);
    const fence: imports.metadata_catalog_route_contract.CatalogRouteFence = .{
        .metadata_group_id = 1,
        .metadata_incarnation = realm,
        .catalog_revision = 8,
        .table_id = 7,
        .topology_epoch = 5,
        .statement_timeline = timeline,
        .route = .{ .group_id = 21, .range_id = 21, .identity_namespace = .{ .table_id = 7, .shard_id = 21, .range_id = 21 } },
    };
    const route = try std.json.Stringify.valueAlloc(a, fence, .{});
    defer a.free(route);
    const open: abi.OpenRequest = .{ .path = .fromSlice(path), .table_name = .fromSlice("docs"), .group_id = 21, .has_identity_namespace = 1, .identity_table_id = 7, .identity_shard_id = 21, .identity_range_id = 21, .lsm_root_generation = 1 };
    const close = try Stamp.encode(&fence, .{ .close = T.tick(11) });
    {
        var native = try client.Owner.open(open);
        defer native.deinit();
        var output: abi.StatementProgressResult = .{};
        try std.testing.expectEqual(abi.Status.invalid_abi, abi.antfly_storage_owner_statement_progress(null, &.{ .version = abi.abi_version - 1 }, &output));
        try std.testing.expectEqual(abi.Status.invalid_abi, abi.antfly_storage_owner_statement_at_raft_entry(null, &.{ .entry = .{ .version = abi.abi_version - 1 } }));
        try std.testing.expectError(error.InvalidArgument, native.timelineOwner("docs", 22));
        const held = try native.timelineOwner("docs", 21);
        const probe_prior = struct {
            fn run(owner: client.Owner.Timeline) !u64 {
                for (0..1000) |_| {
                    return owner.predecessor() catch |err| switch (err) {
                        error.StorageBusy => {
                            try std.testing.io.sleep(.fromMilliseconds(1), .awake);
                            continue;
                        },
                        else => return err,
                    };
                }
                return error.TimelineProbeTimeout;
            }
        }.run;
        try std.testing.expectEqual(@as(u64, 0), try probe_prior(held));
        try std.testing.expectEqual(abi.Status.invalid_argument, abi.antfly_storage_owner_statement_progress(native.handle, &.{
            .operation = .predecessor,
            .group_id = 21,
            .table_name = .fromSlice("docs"),
        }, &output));
        try std.testing.expectError(error.MissingTimelineBaseline, observe(held, timeline.lineage));
        const domain = held.binding.domain() orelse return error.InvalidTimelineOwner;
        var entry = imports.storage_db_apply_receipts.visibility.Entry{ .owner = .{ .lineage = timeline.lineage, .incarnation = domain }, .term = 1, .index = 1, .predecessor = 0 };
        const bounds = imports.storage_statement_read_fence.RankedRead.rangeDigest("", "");
        entry.owner.incarnation[0] ^= 1;
        try std.testing.expectError(error.InvalidTimelineOwner, held.applyOrderedTimelineBaseline(entry, T.tick(4), bounds));
        entry.owner.incarnation = domain;
        try std.testing.expectError(error.InvalidTimelineOwner, held.applyOrderedTimelineBaseline(entry, T.tick(4), imports.storage_statement_read_fence.RankedRead.rangeDigest("", "m")));
        try std.testing.expectError(error.MissingTimelineBaseline, observe(held, timeline.lineage));
        const migration = @import("../metadata/storage/statement_activation.zig");
        const signer = try imports.storage_db_root_signing_identity.loadOrCreate(a, std.testing.io, root);
        const range: migration.Range = .{
            .group = 21,
            .shard = 21,
            .range = 21,
            .bounds = imports.storage_statement_read_fence.RankedRead.rangeDigest("", ""),
            .primary_root = held.binding.root,
            .placement = .{ .node = 1, .store = 2, .replica = 21, .version = 1, .root = signer.root_incarnation },
        };
        const intent: migration.Intent = .{ .metadata_group = 1, .table = 7, .incarnation = realm, .generation = 1, .definition = @splat(7), .baseline = 4, .ranges = &.{range} };
        const control = @import("../data/statement_route.zig");
        const command = try control.encodeInstall(a, intent, try intent.digest(a), .{
            .table = "docs",
            .fence = &fence,
            .descriptor = .{ .lsm_root_generation = 1, .identity = .{ .table_id = 7, .shard_id = 21, .range_id = 21 } },
        }, 0);
        defer a.free(command);
        // A newly provisioned owner has no replacement generation yet.
        // Zero is a real descriptor value, not a wildcard on later opens.
        {
            const current_generation = @import("antfly_local_sources").api_local_query_contract.backend_current_root_generation;
            const initial = try control.encodeInstall(a, intent, try intent.digest(a), .{
                .table = "docs",
                .fence = &fence,
                .descriptor = .{ .lsm_root_generation = current_generation, .identity = .{ .table_id = 7, .shard_id = 21, .range_id = 21 } },
            }, 0);
            defer a.free(initial);
            const opened = try control.decodeInstall(a, 21, .{ .term = 1, .index = 1 }, initial);
            defer opened.deinit();
            try std.testing.expectEqual(current_generation, opened.record.descriptor.lsm_root_generation);
            try std.testing.expect(!std.mem.eql(u8, command, initial));
        }
        const parsed = try control.decodeInstall(a, 21, .{ .term = 1, .index = 1 }, command);
        defer parsed.deinit();
        var stale = range.placement;
        stale.version += 1;
        try std.testing.expectError(error.InvalidTimelineOwner, parsed.applyReplica(a, stale, held));
        try std.testing.expectError(error.MissingTimelineBaseline, observe(held, timeline.lineage));
        _ = try parsed.applyReplica(a, range.placement, held);
        try std.testing.expectError(error.IncompatibleTimeline, probe_prior(held));
        // A different replica replays the same command without the
        // leader's physical root or a live metadata lookup.
        {
            var replica = std.testing.tmpDir(.{});
            defer replica.cleanup();
            const local_root = try replica.dir.realPathFileAlloc(std.testing.io, ".", a);
            defer a.free(local_root);
            try replica.dir.createDirPath(std.testing.io, "group-21/table-db");
            const secondary = try imports.storage_db_root_signing_identity.loadOrCreate(a, std.testing.io, local_root);
            const placement: @TypeOf(range.placement) = .{ .node = 2, .store = 3, .replica = 22, .version = 1, .root = secondary.root_incarnation };
            {
                var follower = kernel_owner_source.ProvisionedKernelOwnerSource.init(a, local_root, table_catalog.emptyCatalogSource(), read_gate.alreadyReadSafeBarrier());
                defer follower.deinit();
                try std.testing.expectError(error.InvalidTimelineOwner, follower.installStatementAtRaftEntry(a, &parsed, range.placement));
                try follower.installStatementAtRaftEntry(a, &parsed, placement);
                try follower.installStatementAtRaftEntry(a, &parsed, placement);
            }
            const local_path = try std.fs.path.join(a, &.{ local_root, "group-21", "table-db" });
            defer a.free(local_path);
            var replica_open = open;
            replica_open.path = .fromSlice(local_path);
            var remount = try client.Owner.open(replica_open);
            defer remount.deinit();
            const secondary_view = try remount.timelineOwner("docs", 21);
            const progress = try observe(secondary_view, timeline.lineage) orelse return error.ExpectedTimeline;
            try std.testing.expect(progress.binding.root != held.binding.root);
            try std.testing.expectEqual(T.tick(4), progress.progress.closed);
            try std.testing.expectEqual(1, progress.progress.position.index);
        }
        const ack = try migration.Ack.install(a, intent, 21, range.placement, held, .{ .term = 1, .index = 1 }, 0, signer);
        try ack.verify(try intent.digest(a), range, signer.public_key);
        const stored = try parsed.record.encode(a, 21);
        defer a.free(stored);
        const retained = try control.decode(a, 21, stored);
        defer retained.deinit();
        const accepted = try intent.digest(a);
        const replacement_ack = try migration.Ack.recover(a, intent, accepted, &retained.value, range.placement, held, signer);
        try replacement_ack.verify(accepted, range, signer.public_key);
        try std.testing.expectError(error.InvalidTimelineOwner, migration.Ack.recover(a, intent, accepted, &retained.value, stale, held, signer));
        var changed_cut = intent;
        changed_cut.definition = @splat(8);
        try std.testing.expectError(error.InvalidTableTransitionFence, migration.Ack.recover(a, changed_cut, try changed_cut.digest(a), &retained.value, range.placement, held, signer));
        const installed = try held.applyOrderedTimelineBaseline(entry, T.tick(4), bounds);
        try std.testing.expectError(error.IncompatibleTimeline, observe(held, @splat(6)));
        try std.testing.expectEqualDeep(installed, try held.applyOrderedTimelineBaseline(entry, T.tick(4), bounds));
        var batch: db_mod.types.BatchRequest = .{ .timestamp_ns = 17, .writes = &.{.{ .key = "item", .value = "{}" }} };
        if (comptime @hasField(db_mod.types.BatchRequest, "source_producer")) batch.source_producer = .ordinary;
        const rows = try imports.api_internal_batch.encodeBatchRequest(a, batch);
        defer a.free(rows);
        const stamp = try Stamp.encode(&fence, .{ .rows = .{ .lineage = timeline.lineage, .physical = 6, .dependency = T.tick(8) } });
        try applyTimelineFixtureEntry(&native, route, stamp, rows, 1, 2);
        try applyTimelineFixtureEntry(&native, route, stamp, rows, 1, 2);
        const after = (try observe(held, timeline.lineage)) orelse return error.ExpectedTimeline;
        try std.testing.expectEqual(try T.tick(8).next(), after.progress.last);
        // Host cursor lost after INSTALL + rows reached the mounted store.
        try parsed.replayReplica(a, stale, held);
        try std.testing.expectEqualDeep(after, (try observe(held, timeline.lineage)).?);
        var alien = stale;
        alien.store += 1;
        try std.testing.expectError(error.InvalidTimelineOwner, parsed.replayReplica(a, alien, held));
        try std.testing.expectError(error.InvalidTimelineBaseline, held.verifyOrderedTimelineBaseline(entry, T.tick(4), bounds));
        // A committed row closes through its own assignment. The idle
        // close below advances the floor without assigning another row.
        try std.testing.expectEqual(after.progress.last, after.progress.closed);
        var obsolete = fence;
        obsolete.route.group_id = 22;
        const wrong = try std.json.Stringify.valueAlloc(a, obsolete, .{});
        defer a.free(wrong);
        try std.testing.expectError(error.InvalidArgument, applyTimelineFixtureEntry(&native, wrong, close, "", 1, 3));
        // Even a duplicate receipt cannot certify a foreign timeline.
        obsolete = fence;
        obsolete.statement_timeline = try imports.common_topology_records.TableRecord.StatementTimeline.derive(realm, 7, 3);
        const foreign = try std.json.Stringify.valueAlloc(a, obsolete, .{});
        defer a.free(foreign);
        const wrong_row = try Stamp.encode(&obsolete, .{ .rows = .{ .lineage = obsolete.statement_timeline.?.lineage, .physical = 6 } });
        try std.testing.expectError(error.IncompatibleTimeline, applyTimelineFixtureEntry(&native, foreign, wrong_row, rows, 1, 2));
        const wrong_close = try Stamp.encode(&obsolete, .{ .close = T.tick(11) });
        try std.testing.expectError(error.IncompatibleTimeline, applyTimelineFixtureEntry(&native, foreign, wrong_close, "", 1, 2));
        try std.testing.expectEqualDeep(after, (try observe(held, timeline.lineage)).?);
    }
    {
        const ordered = @import("../data/statement_entry.zig");
        const target: ordered.Target = .{
            .table = "docs",
            .fence = &fence,
            .descriptor = .{ .lsm_root_generation = 1, .identity = .{ .table_id = 7, .shard_id = 21, .range_id = 21 } },
        };
        var source = kernel_owner_source.ProvisionedKernelOwnerSource.init(a, root, table_catalog.emptyCatalogSource(), read_gate.alreadyReadSafeBarrier());
        defer source.deinit();
        const terminal = struct {
            fn check(_: anyerror, _: db_mod.types.BatchRequest) bool {
                return false;
            }
        }.check;
        const bytes = try ordered.encode(a, target, .{ .close = T.tick(11) }, null);
        defer a.free(bytes);
        try std.testing.expectError(error.InvalidTimelinePosition, source.applyPreparedStatementAtRaftEntry(a, 22, target, .{ .term = 1, .index = 3 }, bytes, terminal));
        try source.applyPreparedStatementAtRaftEntry(a, 21, target, .{ .term = 1, .index = 3 }, bytes, terminal);
        // A close-only historical mount has no prepared graph catalog.
        // Drive the production control worker through the transition.
        try source.startApplyControl(std.testing.io);
        // Use the compiled owner boundary, not a direct DB call. The
        // reservation advances assignment but never closes the range.
        const begin = try ordered.encodeParticipant(a, target, .{
            .id = @splat(81),
            .groups = &.{ 21, 34 },
            .operation = .{ .begin = .{ .timestamp = 100, .created = 100 } },
        });
        defer a.free(begin);
        const prepare = try ordered.encodeParticipant(a, target, .{
            .id = @splat(81),
            .groups = &.{ 21, 34 },
            .operation = .{ .prepare = .{
                .physical = 12,
                .dependency = @bitCast(std.mem.nativeToBig(u128, @backingInt(T.tick(11)))),
                .proposed = @bitCast(std.mem.nativeToBig(u128, @backingInt(T.tick(13)))),
                .writes = &.{.{ .key = "prepared", .value = "{}" }},
                .deletes = &.{},
            } },
        });
        defer a.free(prepare);
        for ([_][]const u8{ begin, prepare }, 4..) |command, index| {
            for (0..2) |_| {
                var applied = for (0..2000) |_| {
                    const result = source.applyReturningStatementAtRaftEntry(a, 21, target, .{ .term = 2, .index = index }, command, terminal) catch |err| switch (err) {
                        error.RaftApplyWriterUnavailable => {
                            try std.testing.io.sleep(.fromMilliseconds(1), .awake);
                            continue;
                        },
                        else => return err,
                    };
                    break result;
                } else return error.ParticipantAdmissionTimeout;
                defer applied.deinit(a);
                try std.testing.expect(applied.rows == null and applied.participant_body != null);
            }
        }
    }
    var reopened = try client.Owner.open(open);
    defer reopened.deinit();
    const recovered = try reopened.timelineOwner("docs", 21);
    const probe = (try observe(recovered, timeline.lineage)) orelse return error.ExpectedTimeline;
    try std.testing.expectEqual(5, probe.progress.position.index);
    try std.testing.expect((try recovered.participant(timeline.lineage, @splat(82))).phase == .absent);
    const recovered_vote = try recovered.participant(timeline.lineage, @splat(81));
    try std.testing.expect(recovered_vote.phase == .prepared and recovered_vote.certified == 0);
    try std.testing.expectEqual(0, recovered_vote.ordinal);
    try std.testing.expectEqualSlices(u64, &.{ 21, 34 }, recovered_vote.groups[0..recovered_vote.count]);
    try std.testing.expectEqual(@backingInt(T.tick(13)), std.mem.readInt(u128, &recovered_vote.logical, .big));
    try std.testing.expectEqual(T.tick(11), probe.progress.closed);
    try std.testing.expectEqual(T.tick(13), probe.progress.last);
    var collision: db_mod.types.BatchRequest = .{ .timestamp_ns = 19, .writes = &.{.{ .key = "prepared", .value = "{}" }} };
    if (comptime @hasField(db_mod.types.BatchRequest, "source_producer")) collision.source_producer = .ordinary;
    const rejected = try imports.api_internal_batch.encodeBatchRequest(a, collision);
    defer a.free(rejected);
    const conflict_stamp = try Stamp.encode(&fence, .{ .rows = .{ .lineage = timeline.lineage, .physical = 19, .dependency = T.tick(13) } });
    for (0..2) |_| try std.testing.expectError(error.IntentConflict, applyTimelineFixtureEntry(&reopened, route, conflict_stamp, rejected, 2, 6));
    const conflict = try observe(recovered, timeline.lineage) orelse return error.ExpectedTimeline;
    try std.testing.expectEqual(6, conflict.progress.position.index);
    try std.testing.expectEqual(probe.progress.last, conflict.progress.last);
    try std.testing.expectEqual(probe.progress.closed, conflict.progress.closed);
    try std.testing.expectEqualDeep(recovered_vote, try recovered.participant(timeline.lineage, @splat(81)));
}
