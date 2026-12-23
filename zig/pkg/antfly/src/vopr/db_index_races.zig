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

//! Deterministic DB/index request-race compositions. Operations are split only
//! at production-safe boundaries: complete public operations or nonblocking
//! microsteps of the lock-free dense catalog admission protocol. No native
//! test thread or suspension while holding an apply/structural mutex is
//! reproduced here.

const std = @import("std");
const builtin = @import("builtin");
const vopr = @import("vopr");
const db_mod = @import("antfly_source_root").antfly_sources.physical_db;
const db_types = @import("antfly_local_sources").storage_db_types;
const embedder_mod = @import("antfly_local_sources").storage_db_enrichment_embedder;
const background_runtime = @import("antfly_local_sources").storage_background_runtime;
const text_merge_runtime = @import("antfly_local_sources").storage_db_maintenance_text_merge_runtime;
const lsm_backend = @import("antfly_local_sources").storage_lsm_backend_mod;
const VoprTestAllocator = std.heap.SafeAllocator;

pub const Fixture = struct {
    allocator: std.mem.Allocator,
    tmp: std.testing.TmpDir,
    root: [:0]u8,
    // BackendRuntime retains the `std.Io.userdata` pointer, so VoprIo must not
    // move after lending that interface. Heap ownership gives the fixture a
    // stable address across construction and runner-world moves.
    sim: *vopr.vopr_io.VoprIo,
    backend: background_runtime.BackendRuntimeHandle,
    repair_storage: *lsm_backend.MemoryStorage,
    db: db_mod.DB,

    pub fn init(allocator: std.mem.Allocator) !Fixture {
        var tmp = std.testing.tmpDir(.{}); // vopr-audit: allow(host_filesystem) physical index bytes are an explicit differential boundary
        errdefer tmp.cleanup();
        const root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", allocator); // vopr-audit: allow(host_filesystem) physical index bytes are an explicit differential boundary
        errdefer allocator.free(root);
        const sim = try allocator.create(vopr.vopr_io.VoprIo);
        errdefer allocator.destroy(sim);
        sim.* = try vopr.vopr_io.VoprIo.init(.{
            .seed = 0x4442_494e_4445_5852,
            .required = .of(&.{ .clock_read, .task_scheduling, .synchronization, .sleep }),
            // DB admission crosses the production index manager and the debug
            // allocator's stack-capture path. Give those fibers the same
            // headroom as the production-shaped DataServer campaign instead
            // of relying on VoprIo's deliberately small generic default.
            // 8 MiB overflowed under Debug codegen on the equivalent
            // single-DataServer Raft-merge campaign; use 32 MiB like the
            // other production-shaped VOPR configs.
            .tasks = .{ .stack_size = 32 * 1024 * 1024 },
        });
        errdefer sim.deinit();
        var backend = try background_runtime.BackendRuntimeHandle.init(allocator, .{
            .backend = .manual,
            .borrowed_io = .{ .general = sim.io() },
        });
        errdefer backend.deinit();
        const repair_storage = try allocator.create(lsm_backend.MemoryStorage);
        errdefer allocator.destroy(repair_storage);
        repair_storage.* = lsm_backend.MemoryStorage.init(allocator);
        errdefer repair_storage.deinit();
        var db = try db_mod.DB.open(allocator, root, .{
            .backend_runtime = backend.ptr(),
            .executor = .{ .backend = .manual },
            .primary_backend = .{ .mem = .{} },
            .physical_root_mode = .external_backend,
            .index_repair_checkpoint_storage = repair_storage.storage(),
            .start_index_workers = false,
            .start_optional_runtimes = false,
            .start_optional_runtime_workers = false,
            .ttl_cleanup = .{ .enabled = false },
        });
        errdefer db.close();
        // The campaign controls request scheduling, catalog atomics, and
        // admission waits. Physical index bytes remain the real-backend
        // differential boundary and therefore use the host test I/O.
        db.core.index_manager.setIo(std.testing.io); // vopr-audit: allow(host_filesystem) physical index bytes are an explicit differential boundary
        return .{
            .allocator = allocator,
            .tmp = tmp,
            .root = root,
            .sim = sim,
            .backend = backend,
            .repair_storage = repair_storage,
            .db = db,
        };
    }

    pub fn deinit(self: *Fixture) void {
        self.db.close();
        self.repair_storage.deinit();
        self.allocator.destroy(self.repair_storage);
        self.backend.deinit();
        self.sim.deinit();
        self.allocator.destroy(self.sim);
        self.allocator.free(self.root);
        self.tmp.cleanup();
        self.* = undefined;
    }
};

const managed_name = "managed_ft";
const materialize_id = vopr.id.stable("transition", "db-index.materialize-managed-admission");
const delete_managed_id = vopr.id.stable("transition", "db-index.delete-managed-index");
const managed_linearizable_id = vopr.id.stable("property", "db-index.managed-delete-materialize-linearizable");
const managed_cleanup_id = vopr.id.stable("property", "db-index.managed-delete-cleans-repair");
const managed_complete_id = vopr.id.stable("property", "db-index.managed-race-completes");

pub const ManagedAdmissionScenario = struct {
    pub const name: []const u8 = "db-index-managed-admission-race";
    pub const version: u32 = 2;
    pub const properties = &[_]vopr.property.Declaration{
        .{ .id = managed_linearizable_id, .name = name ++ ".linearizable", .kind = .always },
        .{ .id = managed_cleanup_id, .name = name ++ ".cleanup", .kind = .always },
        .{ .id = managed_complete_id, .name = name ++ ".complete", .kind = .reachable },
    };

    pub const World = struct {
        fixture: *Fixture,
        materialized: bool = false,
        materialize_saw_marker: bool = false,
        materialize_expected_marker: bool = false,
        deleted: bool = false,
        actions: u8 = 0,
    };

    pub fn init(allocator: std.mem.Allocator) !World {
        const fixture = try allocator.create(Fixture);
        errdefer allocator.destroy(fixture);
        fixture.* = try Fixture.init(allocator);
        errdefer fixture.deinit();
        try fixture.db.batch(.{
            .writes = &.{.{ .key = "doc:a", .value = "{\"body\":\"alpha\"}" }},
            .sync_level = .write,
        });
        try fixture.db.prepareManagedIndexAdmissionForVopr(.{
            .name = managed_name,
            .kind = .full_text,
            .config_json = "{}",
        });
        return .{ .fixture = fixture };
    }

    pub fn deinit(world: *World, allocator: std.mem.Allocator) void {
        world.fixture.deinit();
        allocator.destroy(world.fixture);
        world.* = undefined;
    }

    pub fn enumerate(world: *World, list: *vopr.transition.List, allocator: std.mem.Allocator) !void {
        if (!world.materialized) try list.append(allocator, .{
            .id = materialize_id,
            .name = name ++ ".materialize",
            .kind = .maintenance,
        });
        if (!world.deleted) try list.append(allocator, .{
            .id = delete_managed_id,
            .name = name ++ ".delete",
            .kind = .workload,
        });
    }

    pub fn execute(world: *World, selected: vopr.transition.Transition, events: *vopr.event.Sink, allocator: std.mem.Allocator) !vopr.outcome.TransitionOutcome {
        if (selected.id == materialize_id) {
            world.materialize_expected_marker = !world.deleted;
            world.materialize_saw_marker = (try world.fixture.db.materializeManagedIndexAdmission(
                allocator,
                managed_name,
            )) != null;
            world.materialized = true;
        } else if (selected.id == delete_managed_id) {
            world.deleted = try world.fixture.db.deleteIndex(managed_name);
        } else return error.InvalidDbIndexManagedTransition;
        world.actions += 1;
        try events.emitNamed(allocator, .state_change, selected.name, world.actions);
        return .applied();
    }

    pub fn observe(world: *World, builder: *vopr.observation.Builder, allocator: std.mem.Allocator) !void {
        try builder.addNamed(allocator, name ++ ".actions", world.actions);
        try builder.addNamed(allocator, name ++ ".materialized", @intFromBool(world.materialized));
        try builder.addNamed(allocator, name ++ ".materialize-saw-marker", @intFromBool(world.materialize_saw_marker));
        try builder.addNamed(allocator, name ++ ".materialize-expected-marker", @intFromBool(world.materialize_expected_marker));
        try builder.addNamed(allocator, name ++ ".deleted", @intFromBool(world.deleted));
    }

    pub fn evaluate(world: *World, sink: *vopr.property.Sink, allocator: std.mem.Allocator) !void {
        const pending = try world.fixture.db.hasPendingIndexRepairIntents(allocator);
        const complete = world.materialized and world.deleted;
        // Materialization observes the marker iff deletion has not already
        // committed catalog absence. Both orders converge to the same cleanup.
        try sink.check(
            allocator,
            managed_linearizable_id,
            !world.materialized or world.materialize_saw_marker == world.materialize_expected_marker,
        );
        try sink.check(allocator, managed_cleanup_id, !complete or !pending);
        try sink.check(allocator, managed_complete_id, complete);
    }

    pub fn healthSnapshot(world: *World) vopr.health.Snapshot {
        return world.fixture.sim.healthSnapshot(.{
            .progress_expected = true,
            .progress_units = world.actions,
            .consistency_valid = !world.materialized or
                world.materialize_saw_marker == world.materialize_expected_marker,
            .cleanup_complete = world.materialized and world.deleted,
        });
    }

    pub fn done(world: *World) bool {
        return world.materialized and world.deleted;
    }
};

const capture_begin_id = vopr.id.stable("transition", "db-index.dense-capture-begin");
const capture_end_id = vopr.id.stable("transition", "db-index.dense-capture-end");
const barrier_begin_id = vopr.id.stable("transition", "db-index.catalog-barrier-begin");
const barrier_end_id = vopr.id.stable("transition", "db-index.catalog-barrier-end");
const delete_dense_id = vopr.id.stable("transition", "db-index.delete-dense-index");
const capture_fenced_id = vopr.id.stable("property", "db-index.catalog-closure-fences-new-capture");
const capture_drain_id = vopr.id.stable("property", "db-index.catalog-writer-waits-for-capture");
const capture_complete_id = vopr.id.stable("property", "db-index.capture-delete-completes");

pub const PublishedCaptureScenario = struct {
    pub const name: []const u8 = "db-index-published-capture-race";
    pub const version: u32 = 1;
    pub const properties = &[_]vopr.property.Declaration{
        .{ .id = capture_fenced_id, .name = name ++ ".closure-fences-new-capture", .kind = .always },
        .{ .id = capture_drain_id, .name = name ++ ".writer-waits-for-capture", .kind = .always },
        .{ .id = capture_complete_id, .name = name ++ ".complete", .kind = .reachable },
    };

    pub const World = struct {
        fixture: *Fixture,
        capture_attempted: bool = false,
        capture_held: bool = false,
        capture_rejected_after_closure: bool = false,
        barrier_started: bool = false,
        barrier_observed_reader: bool = false,
        barrier_ended: bool = false,
        deleted: bool = false,
    };

    pub fn init(allocator: std.mem.Allocator) !World {
        const fixture = try allocator.create(Fixture);
        errdefer allocator.destroy(fixture);
        fixture.* = try Fixture.init(allocator);
        errdefer fixture.deinit();
        try fixture.db.addIndex(.{
            .name = "dense",
            .kind = .dense_vector,
            .config_json = "{\"field\":\"embedding\",\"dims\":2,\"metric\":\"l2_squared\"}",
        });
        return .{ .fixture = fixture };
    }

    pub fn deinit(world: *World, allocator: std.mem.Allocator) void {
        if (world.capture_held) world.fixture.db.endPublishedDenseCaptureForVopr();
        if (world.barrier_started and !world.barrier_ended and
            world.fixture.db.indexCatalogBarrierDrainedForVopr())
        {
            world.fixture.db.endIndexCatalogBarrierForVopr();
        }
        world.fixture.deinit();
        allocator.destroy(world.fixture);
        world.* = undefined;
    }

    pub fn enumerate(world: *World, list: *vopr.transition.List, allocator: std.mem.Allocator) !void {
        if (!world.capture_attempted) try list.append(allocator, .{
            .id = capture_begin_id,
            .name = name ++ ".capture-begin",
            .kind = .workload,
        });
        if (!world.barrier_started) try list.append(allocator, .{
            .id = barrier_begin_id,
            .name = name ++ ".barrier-begin",
            .kind = .maintenance,
        });
        if (world.capture_held and world.barrier_started) try list.append(allocator, .{
            .id = capture_end_id,
            .name = name ++ ".capture-end",
            .kind = .workload,
        });
        if (world.barrier_started and !world.barrier_ended and !world.capture_held and
            world.fixture.db.indexCatalogBarrierDrainedForVopr())
        {
            try list.append(allocator, .{
                .id = barrier_end_id,
                .name = name ++ ".barrier-end",
                .kind = .maintenance,
            });
        }
        if (world.barrier_ended and !world.deleted) try list.append(allocator, .{
            .id = delete_dense_id,
            .name = name ++ ".delete",
            .kind = .workload,
        });
    }

    pub fn execute(world: *World, selected: vopr.transition.Transition, events: *vopr.event.Sink, allocator: std.mem.Allocator) !vopr.outcome.TransitionOutcome {
        if (selected.id == capture_begin_id) {
            world.capture_attempted = true;
            world.capture_held = world.fixture.db.beginPublishedDenseCaptureForVopr("dense");
            if (world.barrier_started) world.capture_rejected_after_closure = !world.capture_held;
        } else if (selected.id == barrier_begin_id) {
            if (!world.fixture.db.beginIndexCatalogBarrierForVopr()) return error.CatalogBarrierAlreadyActive;
            world.barrier_started = true;
            world.barrier_observed_reader = !world.fixture.db.indexCatalogBarrierDrainedForVopr();
        } else if (selected.id == capture_end_id) {
            world.fixture.db.endPublishedDenseCaptureForVopr();
            world.capture_held = false;
        } else if (selected.id == barrier_end_id) {
            if (!world.fixture.db.indexCatalogBarrierDrainedForVopr()) return error.CatalogBarrierNotDrained;
            world.fixture.db.endIndexCatalogBarrierForVopr();
            world.barrier_ended = true;
        } else if (selected.id == delete_dense_id) {
            world.deleted = try world.fixture.db.deleteIndex("dense");
        } else return error.InvalidDbIndexCaptureTransition;
        try events.emitNamed(allocator, .state_change, selected.name, @intFromBool(world.deleted));
        return .applied();
    }

    pub fn observe(world: *World, builder: *vopr.observation.Builder, allocator: std.mem.Allocator) !void {
        try builder.addNamed(allocator, name ++ ".capture-held", @intFromBool(world.capture_held));
        try builder.addNamed(allocator, name ++ ".barrier-started", @intFromBool(world.barrier_started));
        try builder.addNamed(allocator, name ++ ".deleted", @intFromBool(world.deleted));
    }

    pub fn evaluate(world: *World, sink: *vopr.property.Sink, allocator: std.mem.Allocator) !void {
        try sink.check(allocator, capture_fenced_id, !world.barrier_started or !world.capture_attempted or
            world.barrier_observed_reader or world.capture_rejected_after_closure);
        try sink.check(allocator, capture_drain_id, !world.barrier_observed_reader or !world.barrier_ended or !world.capture_held);
        try sink.check(allocator, capture_complete_id, world.deleted);
    }

    pub fn healthSnapshot(world: *World) vopr.health.Snapshot {
        const progress = @as(u64, @intFromBool(world.capture_attempted)) +
            @intFromBool(world.barrier_started) + @intFromBool(world.barrier_ended) +
            @intFromBool(world.deleted);
        return world.fixture.sim.healthSnapshot(.{
            .progress_expected = true,
            .progress_units = progress,
            .consistency_valid = !world.barrier_observed_reader or !world.barrier_ended or !world.capture_held,
            .cleanup_complete = world.deleted and !world.capture_held,
        });
    }

    pub fn done(world: *World) bool {
        return world.deleted;
    }
};

const admission_cross_index_id = vopr.id.stable("transition", "db-index.admission-cross-index");
const admission_fifo_id = vopr.id.stable("transition", "db-index.admission-fifo");
const admission_cancel_id = vopr.id.stable("transition", "db-index.admission-cancel");
const admission_shutdown_id = vopr.id.stable("transition", "db-index.admission-shutdown");
const admission_isolation_id = vopr.id.stable("property", "db-index.admission-cross-index-isolated");
const admission_fair_id = vopr.id.stable("property", "db-index.admission-fifo-fair");
const admission_cleanup_id = vopr.id.stable("property", "db-index.admission-cancel-shutdown-clean");
const admission_complete_id = vopr.id.stable("property", "db-index.admission-mode-completes");

pub const TextAdmissionScenario = struct {
    pub const name: []const u8 = "db-index-text-admission-races";
    pub const version: u32 = 1;
    pub const properties = &[_]vopr.property.Declaration{
        .{ .id = admission_isolation_id, .name = name ++ ".cross-index-isolated", .kind = .always },
        .{ .id = admission_fair_id, .name = name ++ ".fifo-fair", .kind = .always },
        .{ .id = admission_cleanup_id, .name = name ++ ".cancel-shutdown-clean", .kind = .always },
        .{ .id = admission_complete_id, .name = name ++ ".complete", .kind = .reachable },
    };

    const Mode = enum { cross_index, fifo, cancellation, shutdown };
    const mode_ids = [_]u64{
        admission_cross_index_id,
        admission_fifo_id,
        admission_cancel_id,
        admission_shutdown_id,
    };
    const mode_names = [_][]const u8{
        name ++ ".cross-index",
        name ++ ".fifo",
        name ++ ".cancellation",
        name ++ ".shutdown",
    };

    const State = struct {
        allocator: std.mem.Allocator,
        fixture: *Fixture,
        runtime: *text_merge_runtime.TextMergeRuntime,
        complete: bool = false,
        cross_index_isolated: bool = true,
        fifo_fair: bool = true,
        cleanup_safe: bool = true,
        task_failure: ?anyerror = null,

        fn runOne(self: *@This()) !void {
            var enabled: vopr.transition.List = .{};
            defer enabled.deinit(self.allocator);
            var events: vopr.event.Sink = .{};
            defer events.deinit(self.allocator);
            const scheduler = self.fixture.sim.scheduler();
            try scheduler.enumerateReady(&enabled, self.allocator);
            try enabled.canonicalize();
            if (enabled.items.items.len == 0) return error.DbIndexAdmissionDeadlock;
            const selected = for (enabled.items.items) |candidate| {
                if (!std.mem.eql(u8, candidate.name, "vopr-io.time_advance")) break candidate;
            } else enabled.items.items[0];
            try scheduler.executeReady(selected.id, &events, self.allocator);
        }

        fn drive(self: *@This()) !void {
            var transitions: usize = 0;
            while (!self.fixture.sim.scheduler().quiescent()) : (transitions += 1) {
                if (transitions > 128) return error.DbIndexAdmissionTransitionBudgetExceeded;
                try self.runOne();
            }
        }

        fn crossIndexTask(self: *@This()) void {
            var blocker = self.runtime.acquireProducerPermit("a", 100, 0) catch |err| {
                self.task_failure = err;
                return;
            };
            const Waiter = struct {
                runtime: *text_merge_runtime.TextMergeRuntime,
                acquired: bool = false,
                failure: ?anyerror = null,

                fn run(waiter: *@This()) void {
                    var permit = waiter.runtime.acquireProducerPermit("a", 1, 0) catch |err| {
                        waiter.failure = err;
                        return;
                    };
                    waiter.acquired = true;
                    permit.release();
                }
            };
            var waiter = Waiter{ .runtime = self.runtime };
            const io = self.fixture.sim.io();
            var group: std.Io.Group = .init;
            group.async(io, Waiter.run, .{&waiter});
            io.sleep(.fromNanoseconds(1), .awake) catch {};
            var independent = self.runtime.acquireProducerPermit("b", 100, 0) catch |err| {
                blocker.release();
                group.cancel(io);
                self.task_failure = err;
                return;
            };
            independent.release();
            self.cross_index_isolated = !waiter.acquired and waiter.failure == null;
            blocker.release();
            group.await(io) catch |err| {
                self.task_failure = err;
                return;
            };
            self.cross_index_isolated = self.cross_index_isolated and waiter.acquired and waiter.failure == null;
        }

        fn fifoTask(self: *@This()) void {
            var blocker = self.runtime.acquireProducerPermit("shared", 80, 0) catch |err| {
                self.task_failure = err;
                return;
            };
            const Waiter = struct {
                runtime: *text_merge_runtime.TextMergeRuntime,
                segments: u64,
                counter: *u8,
                order: u8 = 0,
                failure: ?anyerror = null,

                fn run(waiter: *@This()) void {
                    var permit = waiter.runtime.acquireProducerPermit("shared", waiter.segments, 0) catch |err| {
                        waiter.failure = err;
                        return;
                    };
                    waiter.counter.* += 1;
                    waiter.order = waiter.counter.*;
                    permit.release();
                }
            };
            var counter: u8 = 0;
            var older = Waiter{ .runtime = self.runtime, .segments = 95, .counter = &counter };
            var younger = Waiter{ .runtime = self.runtime, .segments = 10, .counter = &counter };
            const io = self.fixture.sim.io();
            var group: std.Io.Group = .init;
            group.async(io, Waiter.run, .{&older});
            io.sleep(.fromNanoseconds(1), .awake) catch {};
            group.async(io, Waiter.run, .{&younger});
            io.sleep(.fromNanoseconds(1), .awake) catch {};
            self.fifo_fair = older.order == 0 and younger.order == 0;
            blocker.release();
            group.await(io) catch |err| {
                self.task_failure = err;
                return;
            };
            self.fifo_fair = self.fifo_fair and older.order == 1 and younger.order == 2 and
                older.failure == null and younger.failure == null;
        }

        fn cancellationTask(self: *@This()) void {
            var blocker = self.runtime.acquireProducerPermit("cancel", 100, 0) catch |err| {
                self.task_failure = err;
                return;
            };
            const Waiter = struct {
                runtime: *text_merge_runtime.TextMergeRuntime,
                outcome: u8 = 0,

                fn run(waiter: *@This()) void {
                    var permit = waiter.runtime.acquireProducerPermit("cancel", 1, 0) catch |err| {
                        waiter.outcome = if (err == error.Canceled) 1 else 2;
                        return;
                    };
                    permit.release();
                    waiter.outcome = 3;
                }
            };
            var waiter = Waiter{ .runtime = self.runtime };
            const io = self.fixture.sim.io();
            var group: std.Io.Group = .init;
            group.async(io, Waiter.run, .{&waiter});
            io.sleep(.fromNanoseconds(1), .awake) catch {};
            group.cancel(io);
            blocker.release();
            self.cleanup_safe = waiter.outcome == 1;
            var post_cancel = self.runtime.acquireProducerPermit("cancel", 1, 0) catch |err| {
                self.task_failure = err;
                return;
            };
            post_cancel.release();
        }

        fn shutdownTask(self: *@This()) void {
            var blocker = self.runtime.acquireProducerPermit("shutdown", 100, 0) catch |err| {
                self.task_failure = err;
                return;
            };
            const Waiter = struct {
                runtime: *text_merge_runtime.TextMergeRuntime,
                outcome: u8 = 0,

                fn run(waiter: *@This()) void {
                    var permit = waiter.runtime.acquireProducerPermit("shutdown", 1, 0) catch |err| {
                        waiter.outcome = if (err == error.TextMergeRuntimeShutdown) 1 else 2;
                        return;
                    };
                    permit.release();
                    waiter.outcome = 3;
                }
            };
            var waiter = Waiter{ .runtime = self.runtime };
            const io = self.fixture.sim.io();
            var group: std.Io.Group = .init;
            group.async(io, Waiter.run, .{&waiter});
            io.sleep(.fromNanoseconds(1), .awake) catch {};
            _ = self.runtime.stop();
            blocker.release();
            group.await(io) catch |err| {
                self.task_failure = err;
                return;
            };
            self.cleanup_safe = waiter.outcome == 1;
        }

        fn run(self: *@This(), mode: Mode) !void {
            const io = self.fixture.sim.io();
            _ = switch (mode) {
                .cross_index => io.async(crossIndexTask, .{self}),
                .fifo => io.async(fifoTask, .{self}),
                .cancellation => io.async(cancellationTask, .{self}),
                .shutdown => io.async(shutdownTask, .{self}),
            };
            try self.drive();
            if (self.task_failure) |err| return err;
            try self.fixture.sim.ensureNoCapabilityViolation();
            self.complete = true;
        }
    };

    pub const World = struct { state: *State };

    pub fn init(allocator: std.mem.Allocator) !World {
        const fixture = try allocator.create(Fixture);
        errdefer allocator.destroy(fixture);
        fixture.* = try Fixture.init(allocator);
        errdefer fixture.deinit();
        const resources = fixture.db.core.batchExecutionResources();
        const runtime = try allocator.create(text_merge_runtime.TextMergeRuntime);
        errdefer allocator.destroy(runtime);
        runtime.* = try text_merge_runtime.TextMergeRuntime.init(
            allocator,
            resources.index_manager,
            resources.apply_mutex,
            fixture.backend.ptr(),
            .{
                .enabled = true,
                .max_pending_segments = 100,
                .resume_pending_segments = 50,
                .max_pending_bytes = 100,
                .backpressure_max_wait_ms = 10_000,
            },
        );
        errdefer runtime.deinit();
        const state = try allocator.create(State);
        state.* = .{ .allocator = allocator, .fixture = fixture, .runtime = runtime };
        return .{ .state = state };
    }

    pub fn deinit(world: *World, allocator: std.mem.Allocator) void {
        world.state.runtime.deinit();
        allocator.destroy(world.state.runtime);
        world.state.fixture.deinit();
        allocator.destroy(world.state.fixture);
        allocator.destroy(world.state);
        world.* = undefined;
    }

    pub fn enumerate(world: *World, list: *vopr.transition.List, allocator: std.mem.Allocator) !void {
        if (world.state.complete) return;
        inline for (std.meta.tags(Mode), mode_ids, mode_names) |mode, id, transition_name| try list.append(allocator, .{
            .id = id,
            .name = transition_name,
            .kind = if (mode == .cancellation or mode == .shutdown) .fault else .workload,
        });
    }

    pub fn execute(world: *World, selected: vopr.transition.Transition, events: *vopr.event.Sink, allocator: std.mem.Allocator) !vopr.outcome.TransitionOutcome {
        var found = false;
        inline for (std.meta.tags(Mode), mode_ids) |mode, id| if (selected.id == id) {
            try world.state.run(mode);
            found = true;
        };
        if (!found) return error.InvalidDbIndexAdmissionTransition;
        try events.emitNamed(allocator, .domain, selected.name, 1);
        return .applied();
    }

    pub fn observe(world: *World, builder: *vopr.observation.Builder, allocator: std.mem.Allocator) !void {
        try builder.addNamed(allocator, name ++ ".complete", @intFromBool(world.state.complete));
        try builder.addNamed(allocator, name ++ ".cross-index", @intFromBool(world.state.cross_index_isolated));
        try builder.addNamed(allocator, name ++ ".fifo", @intFromBool(world.state.fifo_fair));
    }

    pub fn evaluate(world: *World, sink: *vopr.property.Sink, allocator: std.mem.Allocator) !void {
        try sink.check(allocator, admission_isolation_id, world.state.cross_index_isolated);
        try sink.check(allocator, admission_fair_id, world.state.fifo_fair);
        try sink.check(allocator, admission_cleanup_id, world.state.cleanup_safe);
        try sink.check(allocator, admission_complete_id, world.state.complete);
    }

    pub fn healthSnapshot(world: *World) vopr.health.Snapshot {
        const state = world.state;
        return state.fixture.sim.healthSnapshot(.{
            .progress_expected = true,
            .progress_units = @intFromBool(state.complete),
            .recovery_expected = !state.cleanup_safe,
            .recovery_complete = state.complete and state.cleanup_safe,
            .consistency_valid = state.cross_index_isolated and state.fifo_fair,
            .cleanup_complete = state.complete and state.cleanup_safe,
        });
    }

    pub fn done(world: *World) bool {
        return world.state.complete;
    }
};

/// End-to-end managed dense-index publication on the same production DB,
/// enrichment, replay, repair, HBC, and status paths used by a DataServer.
/// The primary and repair stores are externally owned so a process reopen
/// preserves durable state, while task scheduling, synchronization, clocks,
/// and sleeps remain on one borrowed VoprIo. Physical HBC bytes are the
/// repository's explicit native differential boundary, as in the other DB
/// index VOPR histories.
const ManagedReadinessFixture = struct {
    allocator: std.mem.Allocator,
    tmp: std.testing.TmpDir,
    root: [:0]u8,
    sim: *vopr.vopr_io.VoprIo,
    backend: background_runtime.BackendRuntimeHandle,
    primary_storage: *lsm_backend.MemoryStorage,
    repair_storage: *lsm_backend.MemoryStorage,
    embedder: *embedder_mod.DeterministicDenseEmbedder,
    db: db_mod.DB,

    fn openDb(self: *@This()) !db_mod.DB {
        var db = try db_mod.DB.open(self.allocator, self.root, .{
            .backend_runtime = self.backend.ptr(),
            .executor = .{ .backend = .manual },
            .primary_backend = .{ .lsm = .{ .flush_threshold = 1 } },
            .storage = self.primary_storage.storage(),
            .physical_root_mode = .external_backend,
            .external_root_incarnation = 1,
            .index_repair_checkpoint_storage = self.repair_storage.storage(),
            .start_index_workers = true,
            // Like a leased DataServer, this campaign drives repair and
            // publication itself. An independent projection checkpoint can
            // otherwise block the sole scheduler thread on the writer held
            // by a suspended VoprIo task.
            .start_independent_maintenance = false,
            .start_optional_runtime_workers = false,
            .ttl_cleanup = .{ .enabled = false },
            .enrichment = .{
                .owner_id = "vopr-managed-index",
                .dense_embedder = self.embedder.interface(),
                .inline_retry_max_attempts = 1,
            },
        });
        // Optional L0 work consults the foreground and replay quiet windows.
        // A host-time expiry adds an unrecorded decision to the enabled set.
        db.owned_resource_manager.?.quiet_window_io = self.sim.io();
        // vopr-audit: allow(host_filesystem) HBC's mmap/native storage remains
        // the reviewed differential boundary; all protocol scheduling above
        // it borrows VoprIo.
        db.core.index_manager.setIo(std.testing.io); // vopr-audit: allow(host_filesystem) HBC physical bytes are an explicit differential boundary
        return db;
    }

    fn init(allocator: std.mem.Allocator) !ManagedReadinessFixture {
        var tmp = std.testing.tmpDir(.{}); // vopr-audit: allow(host_filesystem) physical index bytes are an explicit differential boundary
        errdefer tmp.cleanup();
        const root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", allocator); // vopr-audit: allow(host_filesystem) physical index bytes are an explicit differential boundary
        errdefer allocator.free(root);
        const sim = try allocator.create(vopr.vopr_io.VoprIo);
        errdefer allocator.destroy(sim);
        sim.* = try vopr.vopr_io.VoprIo.init(.{
            .seed = 0x4d41_4e41_4745_4452,
            .required = .of(&.{ .clock_read, .task_scheduling, .synchronization, .sleep }),
            // Same production-shaped DataServer headroom as the other
            // VoprIo configs in this file; see the comment above.
            .tasks = .{ .stack_size = 32 * 1024 * 1024 },
        });
        errdefer sim.deinit();
        var backend = try background_runtime.BackendRuntimeHandle.init(allocator, .{
            .backend = .manual,
            .borrowed_io = .{ .general = sim.io(), .inference = sim.io() },
        });
        errdefer backend.deinit();
        const primary_storage = try allocator.create(lsm_backend.MemoryStorage);
        errdefer allocator.destroy(primary_storage);
        primary_storage.* = lsm_backend.MemoryStorage.init(allocator);
        errdefer primary_storage.deinit();
        const repair_storage = try allocator.create(lsm_backend.MemoryStorage);
        errdefer allocator.destroy(repair_storage);
        repair_storage.* = lsm_backend.MemoryStorage.init(allocator);
        errdefer repair_storage.deinit();
        const embedder = try allocator.create(embedder_mod.DeterministicDenseEmbedder);
        errdefer allocator.destroy(embedder);
        embedder.* = .{};

        var fixture = ManagedReadinessFixture{
            .allocator = allocator,
            .tmp = tmp,
            .root = root,
            .sim = sim,
            .backend = backend,
            .primary_storage = primary_storage,
            .repair_storage = repair_storage,
            .embedder = embedder,
            .db = undefined,
        };
        fixture.db = try fixture.openDb();
        return fixture;
    }

    fn reopen(self: *@This()) !void {
        self.db.close();
        self.db = try self.openDb();
    }

    pub fn deinit(self: *@This()) void {
        self.db.close();
        self.allocator.destroy(self.embedder);
        self.repair_storage.deinit();
        self.allocator.destroy(self.repair_storage);
        self.primary_storage.deinit();
        self.allocator.destroy(self.primary_storage);
        self.backend.deinit();
        self.sim.deinit();
        self.allocator.destroy(self.sim);
        self.allocator.free(self.root);
        self.tmp.cleanup();
        self.* = undefined;
    }
};

const managed_readiness_index_name = "semantic_idx";
const managed_readiness_progressive_config =
    \\{"field":"body","dims":3,"metric":"cosine","embedding_name":"semantic_idx","publication_policy":"progressive","execution":{"embedding":{"batch_items":1}},"generator":{"kind":"dense_embedding","source_field":"body","embedding_name":"semantic_idx"}}
;
const managed_readiness_atomic_config =
    \\{"field":"body","dims":3,"metric":"cosine","embedding_name":"semantic_idx","publication_policy":"atomic","execution":{"embedding":{"batch_items":1}},"generator":{"kind":"dense_embedding","source_field":"body","embedding_name":"semantic_idx"}}
;

pub const ManagedReadinessScenario = struct {
    pub const name: []const u8 = "managed-index-readiness";
    pub const version: u32 = 3;

    const fail_closed_id = vopr.id.stable(name, "atomic-and-initial-publication-fail-closed");
    const progressive_id = vopr.id.stable(name, "progressive-checkpoint-is-queryable");
    const restart_id = vopr.id.stable(name, "restart-preserves-publication-contract");
    const cancellation_id = vopr.id.stable(name, "cancellation-retains-durable-repair");
    const converged_id = vopr.id.stable(name, "replay-and-coverage-converge");
    const complete_id = vopr.id.stable(name, "mode-completes");
    pub const properties = &[_]vopr.property.Declaration{
        .{ .id = fail_closed_id, .name = name ++ ".atomic-and-initial-publication-fail-closed", .kind = .always },
        .{ .id = progressive_id, .name = name ++ ".progressive-checkpoint-is-queryable", .kind = .always },
        .{ .id = restart_id, .name = name ++ ".restart-preserves-publication-contract", .kind = .always },
        .{ .id = cancellation_id, .name = name ++ ".cancellation-retains-durable-repair", .kind = .always },
        .{ .id = converged_id, .name = name ++ ".replay-and-coverage-converge", .kind = .always },
        .{ .id = complete_id, .name = name ++ ".mode-completes", .kind = .reachable },
    };

    const Mode = enum { progressive_reopen, atomic_reopen, cancellation_recovery };
    const mode_ids = [_]vopr.id.StableId{
        vopr.id.stable(name, "progressive-reopen"),
        vopr.id.stable(name, "atomic-reopen"),
        vopr.id.stable(name, "cancellation-recovery"),
    };
    const mode_names = [_][]const u8{
        name ++ ".progressive-reopen",
        name ++ ".atomic-reopen",
        name ++ ".cancellation-recovery",
    };
    const step_id = vopr.id.stable(name, "next-production-step");
    const step_name = name ++ ".next-production-step";

    const Stage = enum(u8) {
        choose,
        seed,
        admit,
        first_checkpoint,
        grow,
        observe_publication,
        reopen,
        cancel_repair,
        converge,
        finalize,
        complete,
    };

    const State = struct {
        allocator: std.mem.Allocator,
        fixture: *ManagedReadinessFixture,
        mode: ?Mode = null,
        stage: Stage = .choose,
        repair_id: ?u128 = null,
        progress: u64 = 0,
        initial_fail_closed: bool = false,
        progressive_partial_queryable: bool = false,
        progressive_partial_hits: u32 = 0,
        restart_contract_preserved: bool = false,
        cancellation_deferred: bool = false,
        cancellation_intent_retained: bool = false,
        final_ready: bool = false,
        final_hits: u32 = 0,
        replay_converged: bool = false,
        cleanup_sound: bool = false,
        step_running: bool = false,
        step_task: ?std.Io.Future(void) = null,
        step_failure: ?anyerror = null,

        fn modeValue(self: *@This()) Mode {
            return self.mode.?;
        }

        fn indexConfig(self: *@This()) db_types.IndexConfig {
            const progressive = self.modeValue() == .progressive_reopen;
            return .{
                .name = managed_readiness_index_name,
                .kind = .dense_vector,
                .config_json = if (progressive) managed_readiness_progressive_config else managed_readiness_atomic_config,
                .coverage_generation = if (progressive) 501 else 502,
            };
        }

        fn searchHits(self: *@This()) !u32 {
            const query = try self.fixture.embedder.interface().embedDense(
                self.allocator,
                managed_readiness_index_name,
                "alpha concept",
                3,
            );
            defer self.allocator.free(query);
            var result = try self.fixture.db.search(self.allocator, .{
                .index_name = managed_readiness_index_name,
                .query = .{ .dense_knn = .{ .vector = query, .k = 3 } },
                .limit = 3,
            });
            defer result.deinit();
            return result.total_hits;
        }

        const ReadinessStats = struct {
            doc_count: u64,
            backfill_active: bool,
            repair_degraded: bool,
            index_repair_active_generation_serviceable: bool,
            replay_applied_sequence: u64,
            replay_target_sequence: u64,
        };

        fn indexStats(self: *@This()) !ReadinessStats {
            const stats = try self.fixture.db.stats(self.allocator);
            defer db_types.freeDBStats(self.allocator, stats);
            for (stats.indexes) |item| {
                if (std.mem.eql(u8, item.name, managed_readiness_index_name)) return .{
                    .doc_count = item.doc_count,
                    .backfill_active = item.backfill_active,
                    .repair_degraded = item.repair_degraded,
                    .index_repair_active_generation_serviceable = item.index_repair_active_generation_serviceable,
                    .replay_applied_sequence = item.replay_applied_sequence,
                    .replay_target_sequence = item.replay_target_sequence,
                };
            }
            return error.ManagedIndexReadinessStatusMissing;
        }

        fn seed(self: *@This()) !void {
            const writes: []const db_types.BatchWrite = if (self.modeValue() == .progressive_reopen)
                &.{.{ .key = "doc:a", .value = "{\"body\":\"alpha concept\"}" }}
            else
                &.{
                    .{ .key = "doc:a", .value = "{\"body\":\"alpha concept\"}" },
                    .{ .key = "doc:b", .value = "{\"body\":\"beta architecture\"}" },
                    .{ .key = "doc:c", .value = "{\"body\":\"gamma implementation\"}" },
                };
            try self.fixture.db.batch(.{ .writes = writes, .sync_level = .write });
            self.stage = .admit;
        }

        fn admit(self: *@This()) !void {
            self.repair_id = (try self.fixture.db.admitManagedIndex(self.indexConfig())) orelse
                return error.ManagedIndexReadinessRepairMissing;
            if (self.searchHits()) |_| {
                return error.ManagedIndexReadinessPublishedBeforeReady;
            } else |err| switch (err) {
                error.IndexRebuilding => self.initial_fail_closed = true,
                else => return err,
            }
            self.stage = if (self.modeValue() == .progressive_reopen)
                .first_checkpoint
            else
                .observe_publication;
        }

        fn firstCheckpoint(self: *@This()) !void {
            if (self.fixture.db.executor.appliedSequence(managed_readiness_index_name) == null)
                return error.ManagedIndexCanonicalWorkerMissing;
            // Admission records bounded repair debt; the repair owner, not
            // the ordinary replay drain, discovers the existing corpus.
            const result = try self.fixture.db.advanceIndexRepairIntent(
                self.allocator,
                self.repair_id.?,
                .{},
            );
            if (!result.attempted or !result.deferred or result.repaired or result.terminal)
                return error.ManagedIndexSourceReplayDidNotAdvance;
            try self.fixture.db.runUntilIdle();
            const checkpoint = try self.fixture.db.core.loadProjectionCheckpoint(
                self.allocator,
                managed_readiness_index_name,
            );
            if (checkpoint.published_count != 1)
                return error.ManagedIndexPartialCheckpointMissing;
            self.stage = .grow;
        }

        fn grow(self: *@This()) !void {
            try self.fixture.db.batch(.{
                .writes = &.{
                    .{ .key = "doc:b", .value = "{\"body\":\"beta architecture\"}" },
                    .{ .key = "doc:c", .value = "{\"body\":\"gamma implementation\"}" },
                },
                .sync_level = .write,
            });
            self.stage = .observe_publication;
        }

        fn observePublication(self: *@This()) !void {
            if (self.modeValue() == .progressive_reopen) {
                const stats = try self.indexStats();
                self.progressive_partial_hits = try self.searchHits();
                self.progressive_partial_queryable =
                    stats.index_repair_active_generation_serviceable and
                    !stats.repair_degraded and
                    stats.doc_count == 1 and
                    self.progressive_partial_hits == 1 and
                    try self.fixture.db.hasPendingIndexRepairIntents(self.allocator);
                if (!self.progressive_partial_queryable)
                    return error.ManagedIndexProgressiveCheckpointNotQueryable;
            } else {
                if (self.searchHits()) |_| {
                    return error.ManagedIndexAtomicPublicationExposedPartialResult;
                } else |err| switch (err) {
                    error.IndexRebuilding => {},
                    else => return err,
                }
            }
            self.stage = .reopen;
        }

        fn reopen(self: *@This()) !void {
            try self.fixture.reopen();
            if (self.modeValue() == .progressive_reopen) {
                const stats = try self.indexStats();
                self.restart_contract_preserved =
                    stats.index_repair_active_generation_serviceable and
                    try self.searchHits() == 1 and
                    try self.fixture.db.hasPendingIndexRepairIntents(self.allocator);
            } else {
                if (self.searchHits()) |_| {
                    self.restart_contract_preserved = false;
                } else |err| switch (err) {
                    error.IndexRebuilding => self.restart_contract_preserved =
                        try self.fixture.db.hasPendingIndexRepairIntents(self.allocator),
                    else => return err,
                }
            }
            if (!self.restart_contract_preserved)
                return error.ManagedIndexRestartPublicationContractLost;
            self.stage = if (self.modeValue() == .cancellation_recovery)
                .cancel_repair
            else
                .converge;
        }

        fn cancelRepair(self: *@This()) !void {
            const Cancel = struct {
                fn requested(_: *anyopaque) bool {
                    return true;
                }
            };
            var token: u8 = 0;
            const result = try self.fixture.db.advanceIndexRepairIntent(
                self.allocator,
                self.repair_id.?,
                .{ .cancel_check = .{ .ptr = &token, .is_requested = Cancel.requested } },
            );
            self.cancellation_deferred = result.deferred and !result.repaired and !result.terminal;
            self.cancellation_intent_retained = try self.fixture.db.hasPendingIndexRepairIntents(self.allocator);
            if (!self.cancellation_deferred or !self.cancellation_intent_retained)
                return error.ManagedIndexCancellationDidNotRetainRepair;
            self.stage = .converge;
        }

        fn converge(self: *@This()) !void {
            try self.fixture.db.runUntilIdle();
            self.stage = .finalize;
        }

        pub fn finalize(self: *@This()) !void {
            var repaired = false;
            for (0..64) |_| {
                const result = try self.fixture.db.advanceIndexRepairIntent(
                    self.allocator,
                    self.repair_id.?,
                    .{},
                );
                if (result.repaired) {
                    repaired = true;
                    break;
                }
                if (result.terminal) return error.ManagedIndexRepairBecameTerminal;
                if (!result.deferred and !result.attempted and !result.busy)
                    return error.ManagedIndexRepairMadeNoProgress;
                try self.fixture.db.runUntilIdle();
            }
            if (!repaired) return error.ManagedIndexRepairDidNotConverge;
            const stats = try self.indexStats();
            self.final_hits = try self.searchHits();
            self.replay_converged =
                stats.replay_applied_sequence == stats.replay_target_sequence and
                !stats.backfill_active and
                !stats.repair_degraded and
                !try self.fixture.db.hasPendingIndexRepairIntents(self.allocator);
            self.final_ready = stats.doc_count == 3 and self.final_hits == 3 and
                self.replay_converged;
            if (!self.final_ready) return error.ManagedIndexFinalReadinessInvalid;
            try self.fixture.db.runUntilIdle();
            try self.fixture.sim.ensureNoCapabilityViolation();
            self.cleanup_sound = true;
            self.stage = .complete;
        }

        fn runStep(self: *@This()) void {
            defer self.step_running = false;
            self.executeStep() catch |err| {
                self.step_failure = err;
            };
        }

        fn executeStep(self: *@This()) !void {
            @import("antfly_local_sources").tracing_antfly_trace_writer.protocolEvent("driver.stage", &.{ .text("stage", @tagName(self.stage)), .text("mode", if (self.mode) |mode| @tagName(mode) else "") });
            switch (self.stage) {
                .choose, .complete => return error.InvalidManagedIndexReadinessStage,
                .seed => try self.seed(),
                .admit => try self.admit(),
                .first_checkpoint => try self.firstCheckpoint(),
                .grow => try self.grow(),
                .observe_publication => try self.observePublication(),
                .reopen => try self.reopen(),
                .cancel_repair => try self.cancelRepair(),
                .converge => try self.converge(),
                .finalize => try self.finalize(),
            }
            self.progress += 1;
        }
    };

    pub const World = struct { state: *State };

    pub fn init(allocator: std.mem.Allocator) !World {
        const fixture = try allocator.create(ManagedReadinessFixture);
        errdefer allocator.destroy(fixture);
        fixture.* = try ManagedReadinessFixture.init(allocator);
        errdefer fixture.deinit();
        const state = try allocator.create(State);
        state.* = .{ .allocator = allocator, .fixture = fixture };
        return .{ .state = state };
    }

    // An interrupted exact replay can leave a production step suspended
    // with a writer lease. Future.cancel cannot join an unfinished VoprIo
    // task from the harness fiber. Finish just the in-flight step, including
    // any close/reopen pair, before closing the fixture. No new scenario
    // step or trace event may be emitted into the recorded history here.
    fn finishInterruptedStep(state: *State, allocator: std.mem.Allocator) !void {
        const task = if (state.step_task) |*pending| pending else return;
        const sim = state.fixture.sim;
        var enabled: vopr.transition.List = .{};
        defer enabled.deinit(allocator);
        var events: vopr.event.Sink = .{};
        defer events.deinit(allocator);
        for (0..4096) |turn| {
            if (!state.step_running) break;
            enabled.items.clearRetainingCapacity();
            events.deinit(allocator);
            events = .{};
            try sim.scheduler().enumerateReady(&enabled, allocator);
            try enabled.canonicalize();
            const choices = enabled.items.items;
            if (choices.len == 0) return error.ManagedReadinessTeardownStalled;
            try sim.scheduler().executeReady(choices[turn % choices.len].id, &events, allocator);
        }
        if (state.step_running) return error.ManagedReadinessTeardownBudgetExceeded;
        task.await(sim.io());
        state.step_task = null;
    }

    pub fn deinit(world: *World, allocator: std.mem.Allocator) void {
        finishInterruptedStep(world.state, allocator) catch |err|
            std.debug.panic("managed readiness cleanup failed {s}", .{@errorName(err)});
        world.state.fixture.deinit();
        allocator.destroy(world.state.fixture);
        allocator.destroy(world.state);
        world.* = undefined;
    }

    pub fn enumerate(world: *World, list: *vopr.transition.List, allocator: std.mem.Allocator) !void {
        const state = world.state;
        if (state.step_running) {
            try state.fixture.sim.scheduler().enumerateReady(list, allocator);
            return;
        }
        if (state.stage == .complete) return;
        if (state.stage == .choose) {
            inline for (std.meta.tags(Mode), mode_ids, mode_names) |mode, id, transition_name| try list.append(allocator, .{
                .id = id,
                .name = transition_name,
                .kind = if (mode == .cancellation_recovery) .fault else .workload,
            });
            return;
        }
        try list.append(allocator, .{
            .id = step_id,
            .name = step_name,
            .kind = switch (state.stage) {
                .reopen, .cancel_repair => .fault,
                .first_checkpoint, .converge, .finalize => .maintenance,
                else => .workload,
            },
        });
    }

    pub fn execute(world: *World, selected: vopr.transition.Transition, events: *vopr.event.Sink, allocator: std.mem.Allocator) !vopr.outcome.TransitionOutcome {
        const state = world.state;
        if (state.step_running) {
            try state.fixture.sim.scheduler().executeReady(selected.id, events, allocator);
            if (!state.step_running) if (state.step_task) |*task| {
                task.await(state.fixture.sim.io());
                state.step_task = null;
            };
            if (state.step_failure) |err| return err;
            return .applied();
        }
        if (state.stage == .choose) {
            inline for (std.meta.tags(Mode), mode_ids) |mode, id| {
                if (selected.id == id) {
                    state.mode = mode;
                    state.stage = .seed;
                    try events.emitNamed(allocator, .domain, selected.name, @backingInt(mode));
                    return .applied();
                }
            }
            return error.InvalidManagedIndexReadinessMode;
        }
        if (selected.id != step_id) return error.InvalidManagedIndexReadinessTransition;
        state.step_running = true;
        state.step_task = state.fixture.sim.io().async(State.runStep, .{state});
        try events.emitNamed(allocator, .state_change, @tagName(state.stage), state.progress);
        return .applied();
    }

    pub fn observe(world: *World, builder: *vopr.observation.Builder, allocator: std.mem.Allocator) !void {
        const state = world.state;
        try builder.addNamed(allocator, name ++ ".stage", @backingInt(state.stage));
        try builder.addNamed(allocator, name ++ ".progress", @intCast(state.progress));
        try builder.addNamed(allocator, name ++ ".initial-fail-closed", @intFromBool(state.initial_fail_closed));
        try builder.addNamed(allocator, name ++ ".partial-queryable", @intFromBool(state.progressive_partial_queryable));
        try builder.addNamed(allocator, name ++ ".restart-preserved", @intFromBool(state.restart_contract_preserved));
        try builder.addNamed(allocator, name ++ ".cancellation-deferred", @intFromBool(state.cancellation_deferred));
        try builder.addNamed(allocator, name ++ ".final-ready", @intFromBool(state.final_ready));
        try builder.addNamed(allocator, name ++ ".final-hits", @intCast(state.final_hits));
    }

    pub fn evaluate(world: *World, sink: *vopr.property.Sink, allocator: std.mem.Allocator) !void {
        const state = world.state;
        const complete = state.stage == .complete;
        try sink.check(allocator, fail_closed_id, !complete or state.initial_fail_closed);
        try sink.check(allocator, progressive_id, !complete or state.modeValue() != .progressive_reopen or
            (state.progressive_partial_queryable and state.progressive_partial_hits == 1));
        try sink.check(allocator, restart_id, !complete or state.restart_contract_preserved);
        try sink.check(allocator, cancellation_id, !complete or state.modeValue() != .cancellation_recovery or
            (state.cancellation_deferred and state.cancellation_intent_retained));
        try sink.check(allocator, converged_id, !complete or
            (state.final_ready and state.final_hits == 3 and state.replay_converged and state.cleanup_sound));
        try sink.check(allocator, complete_id, complete);
    }

    pub fn healthSnapshot(world: *World) vopr.health.Snapshot {
        const state = world.state;
        return state.fixture.sim.healthSnapshot(.{
            .progress_expected = true,
            .progress_units = state.progress,
            .recovery_expected = state.stage == .reopen or state.stage == .cancel_repair,
            .recovery_complete = state.stage == .complete,
            .consistency_valid = !state.final_ready or state.replay_converged,
            .cleanup_complete = state.stage == .complete and state.cleanup_sound,
        });
    }

    pub fn done(world: *World) bool {
        return world.state.stage == .complete;
    }
};

fn runManagedOrder(allocator: std.mem.Allocator, order: []const u64) !void {
    var scripted = vopr.choice.Scripted{ .selections = order };
    var artifact = try vopr.runner.run(ManagedAdmissionScenario, allocator, scripted.source(), .{
        .system = "antfly",
        .transition_budget = 2,
        .source_revision = "db-index-managed-vopr-v1",
        .target = "native",
        .optimize = @tagName(builtin.mode),
    });
    defer artifact.deinit();
    try std.testing.expectEqual(@as(u64, 0), artifact.summary.?.property_failures);
    for (0..5) |_| {
        var replayed = try vopr.replay.exact(ManagedAdmissionScenario, allocator, &artifact);
        replayed.deinit();
    }
}

fn runCaptureOrder(allocator: std.mem.Allocator, order: []const u64) !void {
    var scripted = vopr.choice.Scripted{ .selections = order };
    var artifact = try vopr.runner.run(PublishedCaptureScenario, allocator, scripted.source(), .{
        .system = "antfly",
        .transition_budget = 5,
        .source_revision = "db-index-capture-vopr-v1",
        .target = "native",
        .optimize = @tagName(builtin.mode),
    });
    defer artifact.deinit();
    try std.testing.expectEqual(@as(u64, 0), artifact.summary.?.property_failures);
    for (0..5) |_| {
        var replayed = try vopr.replay.exact(PublishedCaptureScenario, allocator, &artifact);
        replayed.deinit();
    }
}

fn runAdmissionMode(allocator: std.mem.Allocator, mode_id: u64) !void {
    var scripted = vopr.choice.Scripted{ .selections = &.{mode_id} };
    var artifact = try vopr.runner.run(TextAdmissionScenario, allocator, scripted.source(), .{
        .system = "antfly",
        .transition_budget = 1,
        .source_revision = "db-index-admission-vopr-v1",
        .target = "native",
        .optimize = @tagName(builtin.mode),
    });
    defer artifact.deinit();
    try std.testing.expectEqual(@as(u64, 0), artifact.summary.?.property_failures);
    for (0..5) |_| {
        var replayed = try vopr.replay.exact(TextAdmissionScenario, allocator, &artifact);
        replayed.deinit();
    }
}

fn runManagedReadinessMode(allocator: std.mem.Allocator, mode_id: u64) !void {
    var scripted = vopr.choice.PrefixedFairSeeded.init(&.{mode_id}, 0x4d41_4e41);
    var artifact = try vopr.runner.run(ManagedReadinessScenario, allocator, scripted.source(), .{
        .system = "antfly",
        .transition_budget = 1024,
        .source_revision = "managed-index-readiness-vopr-v3",
        .target = "native",
        .optimize = @tagName(builtin.mode),
    });
    defer artifact.deinit();
    try std.testing.expectEqual(@as(u64, 0), artifact.summary.?.property_failures);
    for (0..5) |_| {
        var replayed = try vopr.replay.exact(ManagedReadinessScenario, allocator, &artifact);
        replayed.deinit();
    }
}

test "DB index request races VOPR exact replays stop safely during managed readiness" {
    var alloc_state: VoprTestAllocator = .init(std.heap.page_allocator, .{ .stack_trace_frames = 0 });
    defer std.debug.assert(alloc_state.deinit() == 0);
    const allocator = alloc_state.allocator();
    // Exercise a future before its first resume, an early write, and the
    // original interrupted replay boundary with the same scheduler seed.
    for ([_]u64{ 2, 7, 117 }) |budget| {
        var scripted = vopr.choice.PrefixedFairSeeded.init(&.{ManagedReadinessScenario.mode_ids[0]}, 0x4d41_4e41);
        var artifact = try vopr.runner.run(ManagedReadinessScenario, allocator, scripted.source(), .{
            .system = "antfly",
            .transition_budget = budget,
            .source_revision = "managed-index-readiness-vopr-v3",
            .target = "native",
            .optimize = @tagName(builtin.mode),
        });
        defer artifact.deinit();
        var replayed = try vopr.replay.exact(ManagedReadinessScenario, allocator, &artifact);
        replayed.deinit();
    }
}

test "DB index request races VOPR exact replays delete materialize and capture handoff" {
    // Zig's debug allocator captures native stack traces by default, which is
    // not defined while executing on a switched fiber stack. Retain allocator
    // safety and leak checking while disabling only that host-only diagnostic.
    var alloc_state: VoprTestAllocator = .init(std.heap.page_allocator, .{ .stack_trace_frames = 0 });
    defer _ = alloc_state.deinit();
    const allocator = alloc_state.allocator();

    try runManagedOrder(allocator, &.{ materialize_id, delete_managed_id });
    try runManagedOrder(allocator, &.{ delete_managed_id, materialize_id });
    try runCaptureOrder(allocator, &.{ capture_begin_id, barrier_begin_id, capture_end_id, barrier_end_id, delete_dense_id });
    try runCaptureOrder(allocator, &.{ barrier_begin_id, capture_begin_id, barrier_end_id, delete_dense_id });
    for (TextAdmissionScenario.mode_ids) |mode_id| try runAdmissionMode(allocator, mode_id);
    for (ManagedReadinessScenario.mode_ids) |mode_id| try runManagedReadinessMode(allocator, mode_id);
}

// Interleave two domains sharing an entity name across a lost promotion
// acknowledgement. A copied resolution must never reach the entity sink.
const DomainPromotion = struct {
    pub const name: []const u8 = "db-index-domain-promotion";
    pub const version: u32 = 1;
    const safe = vopr.id.stable("property", name ++ ".isolated");
    const recovered = vopr.id.stable("property", name ++ ".recovered");
    pub const properties = &[_]vopr.property.Declaration{
        .{ .id = safe, .name = name ++ ".isolated", .kind = .always },
        .{ .id = recovered, .name = name ++ ".recovered", .kind = .reachable },
    };
    const lost = vopr.id.stable("transition", name ++ ".lost");
    const other = vopr.id.stable("transition", name ++ ".other");
    const retry = vopr.id.stable("transition", name ++ ".retry");
    const crossed = vopr.id.stable("transition", name ++ ".crossed");
    const red = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const blue = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    const base = "source://job/01234567-89ab-cdef-0123-456789abcdef/records/k1/";
    const first = base ++ red ++ "/" ++ "1111111111111111111111111111111111111111111111111111111111111111";
    const second = base ++ blue ++ "/" ++ "2222222222222222222222222222222222222222222222222222222222222222";
    pub const World = struct {
        fixture: @import("antfly_local_sources").storage_db_promotion_runtime.DomainReplayFixture,
        dropped: bool = false,
        published: bool = false,
        retried: bool = false,
        rejected: bool = false,
        isolated: bool = true,
        steps: u8 = 0,
    };
    pub fn init(a: std.mem.Allocator) !World {
        return .{ .fixture = .init(a) };
    }
    pub fn deinit(w: *World, _: std.mem.Allocator) void {
        w.fixture.deinit();
    }
    pub fn enumerate(w: *World, list: *vopr.transition.List, a: std.mem.Allocator) !void {
        if (!w.dropped) try list.append(a, .{ .id = lost, .name = name ++ ".lost", .kind = .workload });
        if (!w.published) try list.append(a, .{ .id = other, .name = name ++ ".other", .kind = .workload });
        if (w.dropped and !w.retried) try list.append(a, .{ .id = retry, .name = name ++ ".retry", .kind = .maintenance });
        if (w.retried and w.published and !w.rejected) try list.append(a, .{ .id = crossed, .name = name ++ ".crossed", .kind = .maintenance });
    }
    pub fn execute(w: *World, t: vopr.transition.Transition, events: *vopr.event.Sink, a: std.mem.Allocator) !vopr.outcome.TransitionOutcome {
        const before = w.fixture.calls();
        if (t.id == crossed) {
            w.fixture.step(first, false, second) catch |err| {
                if (err != error.InvalidResolverConfig) return err;
                w.rejected = true;
            };
            w.isolated = w.isolated and w.rejected and w.fixture.calls() == before;
        } else {
            const is_blue = t.id == other;
            w.fixture.step(if (is_blue) second else first, t.id == lost, null) catch |err| {
                if (err != error.HttpConnectionClosing or t.id != lost) return err;
                w.dropped = true;
            };
            if (is_blue) w.published = true;
            if (t.id == retry) w.retried = true;
            const expected = if (is_blue) "knowledge/v1/facts/" ++ blue ++ "/alice" else "knowledge/v1/facts/" ++ red ++ "/alice";
            w.isolated = w.isolated and w.fixture.calls() == before + 1 and std.mem.eql(u8, w.fixture.lastKey(), expected);
        }
        w.steps += 1;
        try events.emitNamed(a, .state_change, t.name, w.steps);
        return .applied();
    }
    pub fn evaluate(w: *World, sink: *vopr.property.Sink, a: std.mem.Allocator) !void {
        try sink.check(a, safe, w.isolated);
        try sink.check(a, recovered, done(w));
    }
    pub fn observe(w: *World, builder: *vopr.observation.Builder, a: std.mem.Allocator) !void {
        try builder.addNamed(a, name ++ ".calls", @intCast(w.fixture.calls()));
        try builder.addNamed(a, name ++ ".rejected", @intFromBool(w.rejected));
        try builder.addNamed(a, name ++ ".isolated", @intFromBool(w.isolated));
    }
    pub fn healthSnapshot(w: *World) vopr.health.Snapshot {
        return .{ .progress_expected = true, .progress_units = w.steps, .consistency_valid = w.isolated, .cleanup_complete = done(w) };
    }
    pub fn done(w: *World) bool {
        return w.rejected and w.fixture.calls() == 3;
    }
};

test "DB index request races VOPR exact replays shared resolver promotion after lost acknowledgement" {
    const S = DomainPromotion;
    const a = std.testing.allocator;
    for ([_][4]u64{
        .{ S.lost, S.other, S.retry, S.crossed },
        .{ S.other, S.lost, S.retry, S.crossed },
        .{ S.lost, S.retry, S.other, S.crossed },
    }) |order| {
        var script = vopr.choice.Scripted{ .selections = &order };
        var artifact = try vopr.runner.run(S, a, script.source(), .{ .system = "antfly", .transition_budget = 4, .source_revision = "knowledge-domain-v1", .target = "native", .optimize = @tagName(builtin.mode) });
        defer artifact.deinit();
        try std.testing.expectEqual(@as(u64, 0), artifact.summary.?.property_failures);
        var replay = try vopr.replay.exact(S, a, &artifact);
        replay.deinit();
    }
}

// Replay every interleaving of a read with a revoke/restore pair. The
// final ACL can be byte-identical to the initial one while the captured
// document version has changed. Exercise the reader's parser, resolver
// and release check on each side of both mutations.
const MentionRevocation = struct {
    const resolver = @import("antfly_local_sources").sql_runtime.tenant_retrieval.resolution;
    pub const name: []const u8 = "db-index-mention-revocation";
    pub const version: u32 = 1;
    const safe = vopr.id.stable("property", name ++ ".no-stale-name");
    const finished = vopr.id.stable("property", name ++ ".finished");
    pub const properties = &[_]vopr.property.Declaration{
        .{ .id = safe, .name = name ++ ".no-stale-name", .kind = .always },
        .{ .id = finished, .name = name ++ ".finished", .kind = .reachable },
    };
    const capture = vopr.id.stable("transition", name ++ ".capture");
    const release = vopr.id.stable("transition", name ++ ".release");
    const revoke = vopr.id.stable("transition", name ++ ".revoke");
    const restore = vopr.id.stable("transition", name ++ ".restore");
    pub const World = struct {
        primary: u64 = 1,
        observed: u64 = 0,
        named_alice: bool = false,
        released: bool = false,
        checked: bool = false,
        isolated: bool = true,
        steps: u8 = 0,
    };

    pub fn init(_: std.mem.Allocator) !World {
        return .{};
    }
    pub fn deinit(_: *World, _: std.mem.Allocator) void {}
    pub fn enumerate(w: *World, list: *vopr.transition.List, a: std.mem.Allocator) !void {
        if (w.observed == 0) try list.append(a, .{ .id = capture, .name = name ++ ".capture", .kind = .workload });
        if (w.observed != 0 and !w.checked) try list.append(a, .{ .id = release, .name = name ++ ".release", .kind = .workload });
        if (w.primary == 1) try list.append(a, .{ .id = revoke, .name = name ++ ".revoke", .kind = .maintenance });
        if (w.primary == 2) try list.append(a, .{ .id = restore, .name = name ++ ".restore", .kind = .maintenance });
    }

    fn elected(a: std.mem.Allocator, primary: u64) !bool {
        const header =
            \\{"source_id":"s","source":{"id":"s","revision":"r"},"permissions":{"public":true},"knowledge_permissions":{"b":{"public":true},"a":
        ;
        const raw = if (primary == 2) header ++ "{\"readers\":[\"other\"]}}}" else header ++ "{\"readers\":[\"reader\"]}}}";
        const acl = try resolver.RecordAccess.parse(a, a, raw, primary, "s", "reader");
        const rows = try std.json.parseFromSliceLeaky([]const []const std.json.Value, a,
            \\[["t","red","a","person/alice","Alice","/4A="],["t","red","b","person/alyxe","Alyxe","/4A="]]
        , .{});
        if (!acl.allows("r", "b", true)) return error.LostIndependentContribution;
        const start: usize = @intFromBool(!acl.allows("r", "a", true));
        const context = struct {
            pub fn ensureActive(_: @This()) !void {}
        };
        const group = try resolver.resolveWithin(a, a, rows[start..], 2, context{});
        const elected_alice = std.mem.eql(u8, group.label(group.key("person/alyxe")), "Alice");
        // Exercise each independent election path in exactly the same
        // capture, withdrawal, restoration and release interleavings.
        const links = [_][]const u8{ "", "a" };
        const empty = [_][]const u8{ "", "" };
        const curated = try resolver.resolveWithin(a, a, rows[start..], 0, context{});
        try curated.refine(a, rows[start..], links[start..], 2, 0, 0, context{});
        const semantic = try resolver.resolveWithin(a, a, rows[start..], 0, context{});
        try semantic.refine(a, rows[start..], empty[start..], 2, 1000, 0, context{});
        for ([_]resolver.Resolution{ curated, semantic }) |result| {
            if (std.mem.eql(u8, result.label(result.key("person/alyxe")), "Alice") != elected_alice)
                return error.InconsistentVisibleRepresentative;
        }
        return elected_alice;
    }
    pub fn execute(w: *World, t: vopr.transition.Transition, events: *vopr.event.Sink, a: std.mem.Allocator) !vopr.outcome.TransitionOutcome {
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        if (t.id == capture) {
            w.observed = w.primary;
            w.named_alice = try elected(arena.allocator(), w.primary);
        } else if (t.id == release) {
            w.checked = true;
            if (resolver.recheckVersion(w.observed, w.primary)) |_| {
                w.released = true;
            } else |err| if (err != error.Forbidden) return err;
            w.isolated = w.isolated and (w.released == (w.primary == w.observed)) and
                (!w.released or w.named_alice == (w.primary != 2));
        } else {
            w.primary += 1;
        }
        w.isolated = w.isolated and (try elected(arena.allocator(), w.primary)) == (w.primary != 2);
        w.steps += 1;
        try events.emitNamed(a, .state_change, t.name, w.steps);
        return .applied();
    }
    pub fn evaluate(w: *World, sink: *vopr.property.Sink, a: std.mem.Allocator) !void {
        try sink.check(a, safe, w.isolated);
        try sink.check(a, finished, done(w));
    }
    pub fn observe(w: *World, builder: *vopr.observation.Builder, a: std.mem.Allocator) !void {
        try builder.addNamed(a, name ++ ".primary", @intCast(w.primary));
        try builder.addNamed(a, name ++ ".observed", @intCast(w.observed));
        try builder.addNamed(a, name ++ ".released", @intFromBool(w.released));
        try builder.addNamed(a, name ++ ".name", @intFromBool(w.named_alice));
    }
    pub fn healthSnapshot(w: *World) vopr.health.Snapshot {
        return .{ .progress_expected = true, .progress_units = w.steps, .consistency_valid = w.isolated, .cleanup_complete = done(w) };
    }
    pub fn done(w: *World) bool {
        return w.checked and w.primary == 3;
    }
};

test "DB index request races VOPR exact replays bounded semantic candidates at ten thousand visible mentions" {
    const resolver = @import("antfly_local_sources").sql_runtime.tenant_retrieval.resolution;
    const context = struct {
        pub fn ensureActive(_: @This()) !void {}
    };
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const pairs = 5000;
    const rows = try a.alloc([]const std.json.Value, 2 * pairs);
    const links = try a.alloc([]const u8, rows.len);
    @memset(links, "");
    // Each pair has one unique 32-dimensional sign vector. The second
    // name can miss the first in a full band but must never join a peer.
    for (0..pairs) |i| {
        const signs = @as(u32, @intCast(i + 1)) *% 0x9e3779b9;
        var codes: [32]u8 = undefined;
        for (&codes, 0..) |*byte, bit| byte.* = if ((signs >> @intCast(bit)) & 1 == 1) 150 else 106;
        const encoder = std.base64.standard.Encoder;
        const encoded = encoder.encode(try a.alloc(u8, encoder.calcSize(codes.len)), &codes);
        for (0..2) |j| {
            const key = try std.fmt.allocPrint(a, "person/{d:0>5}-{d}", .{ i, j });
            const row = try a.alloc(std.json.Value, 6);
            @memset(row, .{ .string = key });
            row[5] = .{ .string = encoded };
            rows[2 * i + j] = row;
        }
    }
    const groups = try resolver.resolveWithin(a, std.testing.allocator, rows, 0, context{});
    try groups.refine(std.testing.allocator, rows, links, 32, 1000, 0, context{});
    var recalled: usize = 0;
    for (0..pairs) |i| {
        const first = rows[2 * i][3].string;
        const second = rows[2 * i + 1][3].string;
        try std.testing.expectEqualStrings(first, groups.key(first));
        const elected = groups.key(second);
        if (std.mem.eql(u8, first, elected)) {
            recalled += 1;
        } else try std.testing.expectEqualStrings(second, elected);
    }
    std.debug.print("tenant semantic matching identical pairs={d}/{d}\n", .{ recalled, pairs });
    try std.testing.expect(recalled >= pairs * 95 / 100);
}

test "DB index request races VOPR exact replays live mention revocation and restoration" {
    const S = MentionRevocation;
    const a = std.testing.allocator;
    for ([_][4]u64{
        .{ S.capture, S.release, S.revoke, S.restore },
        .{ S.capture, S.revoke, S.release, S.restore },
        .{ S.capture, S.revoke, S.restore, S.release },
        .{ S.revoke, S.capture, S.release, S.restore },
        .{ S.revoke, S.capture, S.restore, S.release },
        .{ S.revoke, S.restore, S.capture, S.release },
    }) |order| {
        var script = vopr.choice.Scripted{ .selections = &order };
        var artifact = try vopr.runner.run(S, a, script.source(), .{ .system = "antfly", .transition_budget = 4, .source_revision = "knowledge-acl-v6", .target = "native", .optimize = @tagName(builtin.mode) });
        defer artifact.deinit();
        try std.testing.expectEqual(@as(u64, 0), artifact.summary.?.property_failures);
        var replay = try vopr.replay.exact(S, a, &artifact);
        replay.deinit();
    }
}

// Two workers can finish the same delivered page. Only one checkpoint
// may advance. Replacement of a grant creates a new consumer at the same
// numeric position. An old acknowledgment cannot advance that consumer.
const ConsumerRace = struct {
    const log = @import("antfly_local_sources").sql_runtime.tenant_retrieval.document_search.change_log;
    pub const name: []const u8 = "db-index-tenant-consumer";
    pub const version: u32 = 1;
    const safe = vopr.id.stable("property", name ++ ".checkpoint");
    const finished = vopr.id.stable("property", name ++ ".finished");
    pub const properties = &[_]vopr.property.Declaration{
        .{ .id = safe, .name = name ++ ".checkpoint", .kind = .always },
        .{ .id = finished, .name = name ++ ".finished", .kind = .reachable },
    };
    const first = vopr.id.stable("transition", name ++ ".first");
    const retry = vopr.id.stable("transition", name ++ ".retry");
    const reset = vopr.id.stable("transition", name ++ ".replace-grant");
    pub const World = struct {
        pos: u64 = 300,
        applied: u8 = 0,
        first_done: bool = false,
        retry_done: bool = false,
        replaced: bool = false,
        steps: u8 = 0,
        isolated: bool = true,
    };
    pub fn init(_: std.mem.Allocator) !World {
        return .{};
    }
    pub fn deinit(_: *World, _: std.mem.Allocator) void {}
    pub fn enumerate(w: *World, list: *vopr.transition.List, a: std.mem.Allocator) !void {
        if (!w.first_done) try list.append(a, .{ .id = first, .name = name ++ ".first", .kind = .workload });
        if (!w.retry_done) try list.append(a, .{ .id = retry, .name = name ++ ".retry", .kind = .workload });
        if (!w.replaced) try list.append(a, .{ .id = reset, .name = name ++ ".replace-grant", .kind = .maintenance });
    }
    pub fn execute(w: *World, t: vopr.transition.Transition, events: *vopr.event.Sink, a: std.mem.Allocator) !vopr.outcome.TransitionOutcome {
        if (t.id == reset) {
            w.pos = 300;
            w.replaced = true;
        } else {
            const ack: log.Ack = .{ .from = 300, .through = 316, .scope = "first" };
            const head: log.Head = .{ .sequence = 1000, .durable_from = 301 };
            try head.validate(w.pos);
            const expected = !w.replaced and !w.first_done and !w.retry_done;
            if (ack.validate(if (w.replaced) "replacement" else "first", w.pos, head.sequence)) |_| {
                w.applied += 1;
                w.pos = ack.through;
                w.isolated = w.isolated and expected;
            } else |err| {
                if (err != error.VersionConflict) return err;
                w.isolated = w.isolated and !expected;
            }
            if (t.id == first) w.first_done = true else w.retry_done = true;
        }
        w.steps += 1;
        try events.emitNamed(a, .state_change, t.name, w.steps);
        return .applied();
    }
    pub fn evaluate(w: *World, sink: *vopr.property.Sink, a: std.mem.Allocator) !void {
        try sink.check(a, safe, w.isolated and w.applied <= 1 and (!w.replaced or w.pos == 300));
        try sink.check(a, finished, done(w));
    }
    pub fn observe(w: *World, builder: *vopr.observation.Builder, a: std.mem.Allocator) !void {
        try builder.addNamed(a, name ++ ".pos", @intCast(w.pos));
        try builder.addNamed(a, name ++ ".replaced", @intFromBool(w.replaced));
        try builder.addNamed(a, name ++ ".applied", w.applied);
        try builder.addNamed(a, name ++ ".first", @intFromBool(w.first_done));
        try builder.addNamed(a, name ++ ".retry", @intFromBool(w.retry_done));
    }
    pub fn healthSnapshot(w: *World) vopr.health.Snapshot {
        return .{ .progress_expected = true, .progress_units = w.steps, .consistency_valid = w.isolated, .cleanup_complete = done(w) };
    }
    pub fn done(w: *World) bool {
        return w.first_done and w.retry_done and w.replaced;
    }
};

test "DB index request races VOPR exact replays tenant job redelivery and grant replacement" {
    const S = ConsumerRace;
    const a = std.testing.allocator;
    for ([_][3]u64{
        .{ S.first, S.retry, S.reset }, .{ S.first, S.reset, S.retry },
        .{ S.retry, S.first, S.reset }, .{ S.retry, S.reset, S.first },
        .{ S.reset, S.first, S.retry }, .{ S.reset, S.retry, S.first },
    }) |order| {
        var script = vopr.choice.Scripted{ .selections = &order };
        var artifact = try vopr.runner.run(S, a, script.source(), .{ .system = "antfly", .transition_budget = 3, .source_revision = "tenant-consumer-v1", .target = "native", .optimize = @tagName(builtin.mode) });
        defer artifact.deinit();
        try std.testing.expectEqual(@as(u64, 0), artifact.summary.?.property_failures);
        var replay = try vopr.replay.exact(S, a, &artifact);
        replay.deinit();
    }
}

// Model two workers and a cancellation that all observed the same pending
// record. Cutover has already copied the source head. Replaying a conflicted
// cutover after the four contenders must preserve every committed document.
const HandoffRace = struct {
    const log = @import("antfly_local_sources").sql_runtime.tenant_retrieval.document_search.change_log;
    pub const name: []const u8 = "db-index-tenant-handoff";
    pub const version: u32 = 2;
    const safe = vopr.id.stable("property", name ++ ".atomic");
    const finished = vopr.id.stable("property", name ++ ".finished");
    pub const properties = &[_]vopr.property.Declaration{
        .{ .id = safe, .name = name ++ ".atomic", .kind = .always },
        .{ .id = finished, .name = name ++ ".finished", .kind = .reachable },
    };
    const labels = [_][]const u8{ name ++ ".worker", name ++ ".retry", name ++ ".cancel", name ++ ".cutover", name ++ ".replace_input", name ++ ".resume" };
    const ids = blk: {
        var arr: [labels.len]u64 = undefined;
        for (labels, 0..) |label, i| arr[i] = vopr.id.stable("transition", label);
        break :blk arr;
    };
    const Status = enum { pending, completed, canceled };
    pub const World = struct {
        seen: [labels.len]bool = @splat(false),
        steps: u8 = 0,
        status: Status = .pending,
        queued: bool = true,
        input_id: u64 = 7,
        source: log.Head = .{ .sequence = 40, .durable_from = 1 },
        replica: u64 = 40,
        released: bool = false,
        expect_write: bool = false,
    };
    pub fn init(_: std.mem.Allocator) !World {
        return .{};
    }
    pub fn deinit(_: *World, _: std.mem.Allocator) void {}
    pub fn enumerate(w: *World, list: *vopr.transition.List, a: std.mem.Allocator) !void {
        for (ids, 0..) |id, i| if (!w.seen[i] and (i != 5 or w.steps == 5)) {
            try list.append(a, .{ .id = id, .name = labels[i], .kind = if (i < 2) .workload else .maintenance });
        };
    }
    pub fn execute(w: *World, t: vopr.transition.Transition, events: *vopr.event.Sink, a: std.mem.Allocator) !vopr.outcome.TransitionOutcome {
        const i = std.mem.indexOfScalar(u64, &ids, t.id) orelse return error.UnknownTransition;
        if (w.steps == 0) w.expect_write = i < 2;
        switch (i) {
            // Pending record CAS and the missing handoff are checked
            // together with the observed source head in a worker commit.
            0, 1 => if (w.status == .pending and !w.released and w.input_id == 7 and w.source.sequence == 40) {
                w.status = .completed;
                w.queued = false;
                // A 129-row statement advances two slots in one commit.
                w.source.sequence += 2;
            },
            2 => if (w.status == .pending) {
                w.status = .canceled;
                w.queued = false;
            },
            3 => if (w.source.sequence == w.replica) {
                w.released = true;
            },
            4 => w.input_id = 8,
            5 => if (!w.released) {
                try w.source.validate(w.replica);
                w.replica = w.source.sequence;
                w.released = true;
            },
            else => unreachable,
        }
        w.seen[i] = true;
        w.steps += 1;
        try events.emitNamed(a, .state_change, t.name, w.steps);
        return .applied();
    }
    pub fn evaluate(w: *World, sink: *vopr.property.Sink, a: std.mem.Allocator) !void {
        try sink.check(a, safe, w.source.sequence == 40 + 2 * @as(u64, @intFromBool(w.expect_write)) and
            w.queued == (w.status == .pending) and
            (w.status == .completed) == w.expect_write and (!w.released or w.replica == w.source.sequence) and
            (!done(w) or (w.released and w.status != .pending)));
        try sink.check(a, finished, done(w));
    }
    pub fn observe(w: *World, b: *vopr.observation.Builder, a: std.mem.Allocator) !void {
        try b.addNamed(a, name ++ ".source", @intCast(w.source.sequence));
        try b.addNamed(a, name ++ ".replica", @intCast(w.replica));
        try b.addNamed(a, name ++ ".status", @backingInt(w.status));
        try b.addNamed(a, name ++ ".queued", @intFromBool(w.queued));
        try b.addNamed(a, name ++ ".input_id", @intCast(w.input_id));
        try b.addNamed(a, name ++ ".released", @intFromBool(w.released));
        for (w.seen, labels) |seen, label| try b.addNamed(a, label, @intFromBool(seen));
    }
    pub fn healthSnapshot(w: *World) vopr.health.Snapshot {
        return .{ .progress_expected = true, .progress_units = w.steps, .consistency_valid = !w.released or w.source.sequence == w.replica, .cleanup_complete = done(w) };
    }
    pub fn done(w: *World) bool {
        return w.steps == ids.len;
    }
};

test "DB index request races VOPR exact replays tenant completion cancellation and write handoff" {
    try replayFiveWithRecovery(HandoffRace, "tenant-handoff-v2");
}

fn replayFiveWithRecovery(comptime S: type, comptime revision: []const u8) !void {
    const a = std.testing.allocator;
    var count: usize = 0;
    // Decode each permutation of the five competing operations, always
    // leaving the recovery transition at the end.
    for (0..120) |rank| {
        var order = S.ids;
        var n = rank;
        for (0..4) |i| {
            const width = 5 - i;
            std.mem.swap(u64, &order[i], &order[i + n % width]);
            n /= width;
        }
        var script = vopr.choice.Scripted{ .selections = &order };
        var artifact = try vopr.runner.run(S, a, script.source(), .{ .system = "antfly", .transition_budget = 6, .source_revision = revision, .target = "native", .optimize = @tagName(builtin.mode) });
        defer artifact.deinit();
        try std.testing.expectEqual(@as(u64, 0), artifact.summary.?.property_failures);
        var replay = try vopr.replay.exact(S, a, &artifact);
        replay.deinit();
        count += 1;
    }
    try std.testing.expectEqual(@as(usize, 120), count);
}

const RestoreRace = struct {
    const log = @import("antfly_local_sources").sql_runtime.tenant_retrieval.document_search.change_log;
    pub const name: []const u8 = "db-index-tenant-restore";
    pub const version: u32 = 1;
    const safe = vopr.id.stable("property", name ++ ".atomic");
    const finished = vopr.id.stable("property", name ++ ".finished");
    pub const properties = &[_]vopr.property.Declaration{
        .{ .id = safe, .name = name ++ ".atomic", .kind = .always },
        .{ .id = finished, .name = name ++ ".finished", .kind = .reachable },
    };
    const labels = [_][]const u8{ name ++ ".page", name ++ ".retry", name ++ ".grant", name ++ ".writer", name ++ ".other_archive", name ++ ".resume" };
    const ids = blk: {
        var arr: [labels.len]u64 = undefined;
        for (labels, 0..) |label, i| arr[i] = vopr.id.stable("transition", label);
        break :blk arr;
    };
    pub const World = struct {
        seen: [labels.len]bool = @splat(false),
        steps: u8 = 0,
        progress: log.RestoreProgress = .{ .archive = "backup", .scope = "grant", .total = 4, .rows = 1, .last = "a", .head = 1 },
        live_head: u64 = 1,
        restored: u64 = 1,
        expect_page: bool = false,
        wrong_archive: bool = false,
    };
    pub fn init(_: std.mem.Allocator) !World {
        return .{};
    }
    pub fn deinit(_: *World, _: std.mem.Allocator) void {}
    pub fn enumerate(w: *World, list: *vopr.transition.List, a: std.mem.Allocator) !void {
        for (ids, 0..) |id, i| if (!w.seen[i] and (i != 5 or w.steps == 5)) {
            try list.append(a, .{ .id = id, .name = labels[i], .kind = if (i < 2) .workload else .maintenance });
        };
    }
    pub fn execute(w: *World, t: vopr.transition.Transition, events: *vopr.event.Sink, a: std.mem.Allocator) !vopr.outcome.TransitionOutcome {
        const i = std.mem.indexOfScalar(u64, &ids, t.id) orelse return error.UnknownTransition;
        if (i < 2 and !w.seen[2] and !w.seen[3]) w.expect_page = true;
        switch (i) {
            0, 1, 4, 5 => attempt: {
                // First page already exists. Two workers hold the same
                // second page. One may commit and lose its acknowledgement.
                // The final recovery reads durable progress under a new grant.
                const archive = if (i == 4) "other" else "backup";
                const current = if (w.seen[2]) "replacement" else "grant";
                w.progress.validate(archive, current, 4, w.live_head) catch |err| switch (err) {
                    error.VersionConflict => break :attempt,
                };
                const next = w.progress.advance(current, 1, &.{ "b", "c" }) catch |err| switch (err) {
                    error.VersionConflict => break :attempt,
                    else => return err,
                };
                w.progress = next;
                w.restored += 2;
                w.live_head += 1;
                if (i == 4) w.wrong_archive = true;
            },
            2 => {}, // replace the grant with the same public revision
            3 => w.live_head += 1,
            else => unreachable,
        }
        w.seen[i] = true;
        w.steps += 1;
        try events.emitNamed(a, .state_change, t.name, w.steps);
        return .applied();
    }
    pub fn evaluate(w: *World, sink: *vopr.property.Sink, a: std.mem.Allocator) !void {
        const expected: u64 = if (w.expect_page) 3 else 1;
        try sink.check(a, safe, !w.wrong_archive and w.restored == expected and w.progress.rows == expected and
            w.progress.head == 1 + @as(u64, @intFromBool(w.expect_page)) and
            w.live_head == w.progress.head + @as(u64, @intFromBool(w.seen[3])) and
            std.mem.eql(u8, w.progress.last, if (w.expect_page) "c" else "a"));
        try sink.check(a, finished, done(w));
    }
    pub fn observe(w: *World, b: *vopr.observation.Builder, a: std.mem.Allocator) !void {
        try b.addNamed(a, name ++ ".restored", @intCast(w.restored));
        try b.addNamed(a, name ++ ".progress", @intCast(w.progress.rows));
        try b.addNamed(a, name ++ ".head", @intCast(w.live_head));
        for (w.seen, labels) |seen, label| try b.addNamed(a, label, @intFromBool(seen));
    }
    pub fn healthSnapshot(w: *World) vopr.health.Snapshot {
        return .{ .progress_expected = true, .progress_units = w.steps, .consistency_valid = w.restored == w.progress.rows, .cleanup_complete = done(w) };
    }
    pub fn done(w: *World) bool {
        return w.steps == ids.len;
    }
};

test "DB index request races VOPR exact replays tenant restore after a lost acknowledgement" {
    try replayFiveWithRecovery(RestoreRace, "tenant-restore-v1");
}

const TenantTransactionRace = struct {
    const Receipt = @import("../api/sql/execution/tenant_receipt.zig").Receipt;
    pub const name: []const u8 = "db-index-tenant-transaction";
    pub const version: u32 = 1;
    const safe = vopr.id.stable("property", name ++ ".atomic");
    const finished = vopr.id.stable("property", name ++ ".finished");
    pub const properties = &[_]vopr.property.Declaration{
        .{ .id = safe, .name = name ++ ".atomic", .kind = .always },
        .{ .id = finished, .name = name ++ ".finished", .kind = .reachable },
    };
    const labels = [_][]const u8{ name ++ ".submit", name ++ ".retry", name ++ ".grant", name ++ ".writer", name ++ ".different_payload", name ++ ".resume" };
    const ids = blk: {
        var arr: [labels.len]u64 = undefined;
        for (labels, 0..) |label, i| arr[i] = vopr.id.stable("transition", label);
        break :blk arr;
    };
    pub const World = struct {
        seen: [labels.len]bool = @splat(false),
        steps: u8 = 0,
        receipt: ?Receipt = null,
        expected: ?u8 = null,
        left: u8 = 0,
        right: u8 = 0,
        acknowledgments: u8 = 0,
        wrong_ack: bool = false,
    };
    pub fn init(_: std.mem.Allocator) !World {
        return .{};
    }
    pub fn deinit(_: *World, _: std.mem.Allocator) void {}
    pub fn enumerate(w: *World, list: *vopr.transition.List, a: std.mem.Allocator) !void {
        for (ids, 0..) |id, i| if (!w.seen[i] and (i != 5 or w.steps == 5)) {
            try list.append(a, .{ .id = id, .name = labels[i], .kind = if (i < 2) .workload else .maintenance });
        };
    }
    pub fn execute(w: *World, t: vopr.transition.Transition, events: *vopr.event.Sink, a: std.mem.Allocator) !vopr.outcome.TransitionOutcome {
        const i = std.mem.indexOfScalar(u64, &ids, t.id) orelse return error.UnknownTransition;
        // Two workers retry the same ID. A third prepared different SQL
        // against the original two streams. Model publication as one guarded
        // commit. Recovery resolves the same ID after grant replacement.
        if (i != 2 and i != 3) attempt: {
            const payload: u8 = if (i == 4) 2 else 1;
            const next = Receipt.init(if (payload == 1) "first" else "changed", &.{ "left", if (i == 5) "new grant" else "right" }, 2);
            if (w.expected == null and !w.seen[2] and !w.seen[3]) w.expected = payload;
            if (w.receipt) |saved| {
                const matches = if (saved.validate(next)) true else |_| false;
                if (matches != (w.expected == payload and i != 5)) w.wrong_ack = true;
                if (matches and !w.seen[2]) w.acknowledgments += 1;
                break :attempt;
            }
            // Replacing the grant or racing a version on either stream
            // invalidates the prepared write, including its receipt.
            if (w.seen[2] or w.seen[3]) break :attempt;
            w.left += payload;
            w.right += payload;
            w.receipt = next;
            w.acknowledgments += 1;
        }
        w.seen[i] = true;
        w.steps += 1;
        try events.emitNamed(a, .state_change, t.name, w.steps);
        return .applied();
    }
    pub fn evaluate(w: *World, sink: *vopr.property.Sink, a: std.mem.Allocator) !void {
        const expected = w.expected orelse 0;
        try sink.check(a, safe, !w.wrong_ack and w.left == expected and w.right == expected and
            (w.receipt != null) == (expected != 0) and (w.acknowledgments > 0) == (expected != 0));
        try sink.check(a, finished, done(w));
    }
    pub fn observe(w: *World, b: *vopr.observation.Builder, a: std.mem.Allocator) !void {
        try b.addNamed(a, name ++ ".left", w.left);
        try b.addNamed(a, name ++ ".right", w.right);
        try b.addNamed(a, name ++ ".acks", w.acknowledgments);
        for (w.seen, labels) |seen, label| try b.addNamed(a, label, @intFromBool(seen));
    }
    pub fn healthSnapshot(w: *World) vopr.health.Snapshot {
        return .{ .progress_expected = true, .progress_units = w.steps, .consistency_valid = w.left == w.right, .cleanup_complete = done(w) };
    }
    pub fn done(w: *World) bool {
        return w.steps == ids.len;
    }
};

test "DB index request races VOPR exact replays tenant transactions under conflicting retries" {
    try replayFiveWithRecovery(TenantTransactionRace, "tenant-transaction-v1");
}

const TenantBlockRace = struct {
    const Cut = @import("../api/sql/execution/tenant_grant.zig").Cut;
    pub const name: []const u8 = "db-index-tenant-block";
    pub const version: u32 = 1;
    const safe = vopr.id.stable("property", name ++ ".atomic");
    const finished = vopr.id.stable("property", name ++ ".finished");
    pub const properties = &[_]vopr.property.Declaration{
        .{ .id = safe, .name = name ++ ".atomic", .kind = .always },
        .{ .id = finished, .name = name ++ ".finished", .kind = .reachable },
    };
    const labels = [_][]const u8{ name ++ ".commit", name ++ ".batch", name ++ ".replace", name ++ ".withdraw", name ++ ".stream", name ++ ".recover" };
    const ids = blk: {
        var arr: [labels.len]u64 = undefined;
        for (labels, 0..) |label, i| arr[i] = vopr.id.stable("transition", label);
        break :blk arr;
    };
    const original: Cut = .{ .version = 1, .revision = 7, .audience_id = "red", .grant_digest = @splat(1), .tenant_tools = true, .tenant_tool_writes = true, .sql_transactions = true };
    pub const World = struct {
        seen: [labels.len]bool = @splat(false),
        steps: u8 = 0,
        grant: Cut = original,
        head: u8 = 0,
        document: u8 = 0,
        native: u8 = 0,
        want: u8 = 0,
        tool_ack: bool = false,
        invalid_ack: bool = false,
    };
    pub fn init(_: std.mem.Allocator) !World {
        return .{};
    }
    pub fn deinit(_: *World, _: std.mem.Allocator) void {}
    pub fn enumerate(w: *World, list: *vopr.transition.List, a: std.mem.Allocator) !void {
        for (ids, 0..) |id, i| if (!w.seen[i] and (i != 5 or w.steps == 5)) {
            try list.append(a, .{ .id = id, .name = labels[i], .kind = if (i < 2) .workload else .maintenance });
        };
    }
    pub fn execute(w: *World, t: vopr.transition.Transition, events: *vopr.event.Sink, a: std.mem.Allocator) !vopr.outcome.TransitionOutcome {
        const i = std.mem.indexOfScalar(u64, &ids, t.id) orelse return error.UnknownTransition;
        // Both requests observed the original grant and document head. Model
        // the CAS decision separately from delivery after a lost response.
        const valid = if (original.recheck(w.grant)) true else |_| false;
        switch (i) {
            0, 1 => {
                if (!w.seen[2] and !w.seen[3] and !w.seen[4] and !w.seen[1 - i]) w.want = if (i == 0) 1 else 2;
                if (valid and w.head == 0) {
                    w.head += 1;
                    if (i == 0) {
                        w.document = 1;
                        w.native = 1;
                    } else {
                        w.document = 2;
                        w.tool_ack = true;
                    }
                }
            },
            2 => w.grant.version += 1,
            3 => w.grant.tenant_tool_writes = false,
            4 => w.head += 1,
            5 => w.invalid_ack = valid,
            else => unreachable,
        }
        w.seen[i] = true;
        w.steps += 1;
        try events.emitNamed(a, .state_change, t.name, w.steps);
        return .applied();
    }
    pub fn evaluate(w: *World, sink: *vopr.property.Sink, a: std.mem.Allocator) !void {
        try sink.check(a, safe, !w.invalid_ack and w.document == w.want and
            (w.native == 1) == (w.want == 1) and w.tool_ack == (w.want == 2) and
            w.head == @as(u8, @intFromBool(w.want != 0)) + @as(u8, @intFromBool(w.seen[4])));
        try sink.check(a, finished, done(w));
    }
    pub fn observe(w: *World, b: *vopr.observation.Builder, a: std.mem.Allocator) !void {
        try b.addNamed(a, name ++ ".head", w.head);
        try b.addNamed(a, name ++ ".document", w.document);
        try b.addNamed(a, name ++ ".native", w.native);
        for (w.seen, labels) |seen, label| try b.addNamed(a, label, @intFromBool(seen));
    }
    pub fn healthSnapshot(w: *World) vopr.health.Snapshot {
        return .{ .progress_expected = true, .progress_units = w.steps, .consistency_valid = w.document == w.want, .cleanup_complete = done(w) };
    }
    pub fn done(w: *World) bool {
        return w.steps == ids.len;
    }
};

test "DB index request races VOPR exact replays tenant block and tool grant changes" {
    try replayFiveWithRecovery(TenantBlockRace, "tenant-block-v1");
}

test "DB index request races VOPR exact replays tenant SQL staged updates with absence predicates" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const Commit = @import("../api/sql/execution/tenant_block.zig").Commit;
    const input = [_]@import("antfly_local_sources").api_distributed_txn_contract.TableCommitRequest{
        .{ .table_name = "first", .predicates = &.{
            .{ .key = "a", .unique_absence = true, .expected_version = 0, .row_policy_requirement = .update },
            .{ .key = "b", .unique_absence = true, .expected_version = 0, .row_policy_requirement = .update_select },
            .{ .key = "c", .expected_version = 12, .expected_content_digest = @splat(7), .row_policy_requirement = .update_select },
            .{ .key = "d", .expected_version = 0, .unique_absence = true, .row_policy_requirement = .native },
        } },
        .{ .table_name = "second", .predicates = &.{.{ .key = "a", .expected_version = 1, .row_policy_requirement = .delete_select }} },
    };
    const rows = try Commit.finalImages(arena.allocator(), &input);
    for (rows[0].predicates[0..2]) |guard| {
        try std.testing.expect(guard.row_policy_requirement == .insert_select);
        try std.testing.expect(guard.unique_absence and guard.expected_version == 0);
    }
    try std.testing.expect(input[0].predicates[0].row_policy_requirement == .update);
    try std.testing.expectEqualDeep(input[0].predicates[2..], rows[0].predicates[2..]);
    try std.testing.expectEqualDeep(input[1].predicates, rows[1].predicates);
    try std.testing.expectError(error.VersionConflict, Commit.finalImages(arena.allocator(), &.{
        .{ .table_name = "first", .predicates = &.{.{ .key = "a", .unique_absence = true, .expected_version = 4, .row_policy_requirement = .update }} },
    }));
}
