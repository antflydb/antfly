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

//! A private, immutable routing projection for one unpublished restore cohort.
//! It has no fallback to the live catalog. Normal hosted readers, durable 2PC,
//! identity fences and caches consume this capability unchanged.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const metadata = @import("../metadata/api.zig");
const tables = @import("../metadata/table_manager.zig");
const routing = @import("table_catalog.zig");
const reads = @import("antfly_local_sources").api_table_read_source;
const read_adapters = @import("antfly_source_root").antfly_sources.table_reads;
const writes = @import("antfly_local_sources").api_table_write_source;
const write_adapters = @import("antfly_source_root").antfly_sources.table_writes;
const Scope = @import("antfly_local_sources").storage_db_restore_staging_contract.Scope;

pub const Owner = struct { group_id: u64, scope: Scope };
pub const Authority = struct {
    ptr: *anyopaque,
    /// The metadata restore driver verifies the same active job/plan identity
    /// after a linearizable barrier. Cancellation/publication revoke this view.
    verify: *const fn (*anyopaque, [16]u8, [32]u8) anyerror!bool,
    boundary_dispatch: BoundaryAbi.Dispatch = BoundaryAbi.local_dispatch,

    const VTable = struct { verify: *const fn (*anyopaque, [16]u8, [32]u8) anyerror!bool };
    const BoundaryAbi = @import("antfly_local_sources").runtime_callback_abi.Boundary(VTable);

    fn permits(self: @This(), id: [16]u8, digest: [32]u8) !bool {
        return BoundaryAbi.call("verify", self.boundary_dispatch, self.verify, .{ self.ptr, id, digest });
    }
};

pub const Catalog = struct {
    alloc: std.mem.Allocator,
    snapshot: metadata.AdminSnapshot,
    owners: []const Owner,
    plan_id: [16]u8,
    plan_digest: [32]u8,
    authority: Authority,
    io: ?@import("antfly_runtime_abi").io_abi.Borrow = null,
    native_boot_source: ?routing.CatalogSource = null,

    /// All snapshot/owner slices are immutable and borrowed for this Catalog's
    /// lifetime. The driver owns their arena through completion of a page/2PC.
    pub fn init(alloc: std.mem.Allocator, snapshot: metadata.AdminSnapshot, owners: []const Owner, authority: Authority) !Catalog {
        if (snapshot.tables.len == 0 or snapshot.tables.len > 128 or snapshot.ranges.len == 0 or snapshot.ranges.len > 4096 or owners.len != snapshot.ranges.len or snapshot.status.metadata_incarnation == null) return error.InvalidRestoreStagingCommand;
        const first = owners[0].scope;
        for (owners, 0..) |owner, index| {
            try owner.scope.validate();
            if (!std.mem.eql(u8, &first.plan_id, &owner.scope.plan_id) or !std.mem.eql(u8, &first.plan_digest, &owner.scope.plan_digest)) return error.RestoreStagingScopeChanged;
            for (owners[0..index]) |previous| if (previous.group_id == owner.group_id) return error.InvalidRestoreStagingCommand;
            const range = for (snapshot.ranges) |range| {
                if (range.group_id == owner.group_id) break range;
            } else return error.RestoreStagingScopeChanged;
            if (range.table_id != owner.scope.target_namespace.table_id or range.group_id != owner.scope.target_namespace.shard_id or
                range.range_id != owner.scope.target_namespace.range_id or range.restore_backup_id.len != 0) return error.RestoreStagingScopeChanged;
            const present = for (snapshot.tables) |table| {
                if (table.table_id == range.table_id) break true;
            } else false;
            if (!present) return error.RestoreStagingScopeChanged;
        }
        return .{ .alloc = alloc, .snapshot = snapshot, .owners = owners, .plan_id = first.plan_id, .plan_digest = first.plan_digest, .authority = authority };
    }

    pub fn source(self: *Catalog) routing.CatalogSource {
        return .{ .ptr = self, .io = self.io, .vtable = &.{
            .admin_snapshot = adminSnapshot,
            .free_admin_snapshot = freeAdminSnapshot,
            .catalog_identity = catalogIdentity,
            .sql_relation_boot = nativeBoot,
            .routing_snapshot = routingSnapshot,
            .linearizable_routing_snapshot = routingSnapshot,
            .free_routing_snapshot = freeRoutingSnapshot,
            .route_fence = routeFence,
            .restore_scope_for_group = restoreScopeForGroup,
            .restore_plan_for_group = restorePlanForGroup,
            .requires_linearizable_publication_fence = true,
            .validate_publication = validatePublication,
            .validate_table_publication = validateTablePublication,
        } };
    }
    /// Closed participant observation for this immutable unpublished cohort.
    /// No arbitrary Boot query, live name lookup or public serving grant crosses
    /// the projection. Metadata independently rejoins the actual Job and image.
    fn nativeBoot(ptr: *anyopaque, alloc: std.mem.Allocator, query: @import("../metadata/sql/relation_lifecycle/boots.zig").Query, deadline: ?u64) !@import("../metadata/sql/relation_lifecycle/boots.zig").Observation {
        const self = cast(ptr);
        try self.source().budget(deadline).checkpoint();
        try self.verify();
        const table_id = query.binding_table orelse return error.RestoreStagingScopeChanged;
        const node = query.node orelse return error.RestoreStagingScopeChanged;
        const expected: @import("../metadata/sql/relation_lifecycle/boots.zig").Query = .{ .node = node, .binding_table = table_id };
        if (!std.meta.eql(query, expected)) return error.RestoreStagingScopeChanged;
        const table = for (self.snapshot.tables) |candidate| {
            if (candidate.table_id == table_id) break candidate;
        } else return error.RestoreStagingScopeChanged;
        const native = table.sql_persistence orelse return error.InvalidSqlRelationPersistence;
        if (native.owner_node_id != node) return error.SqlRelationOwnerChanged;
        const scope = for (self.owners) |owner| {
            if (owner.scope.target_namespace.table_id == table_id) break owner.scope;
        } else return error.RestoreStagingScopeChanged;
        const backing = self.native_boot_source orelse return error.SqlRelationOwnerChanged;
        const observed = try backing.sqlRelationBinding(alloc, .{ .node = node, .binding_table = table_id, .creation_scope = .{ .plan_id = self.plan_id, .plan_digest = self.plan_digest } }, deadline);
        const boot = observed.record orelse return error.SqlRelationOwnerUnavailable;
        try boot.validate();
        const proof = observed.initialized orelse return error.SqlRelationRecoveryIncomplete;
        try proof.verify();
        if (proof.metadata_group_id != self.snapshot.status.metadata_group_id or self.snapshot.status.metadata_incarnation == null or
            !std.mem.eql(u8, &proof.identity.metadata_incarnation, &self.snapshot.status.metadata_incarnation.?) or
            !observed.registration_current or boot.identity.node_id != node or boot.identity.store_id != native.owner_store_id or
            !std.meta.eql(boot.identity, proof.identity) or proof.boot_generation != boot.generation or proof.reporter_incarnation != boot.reporter_incarnation or
            !std.mem.eql(u8, &boot.instance, &proof.binding.native_instance) or !proof.binding.descriptor.eql(native) or
            proof.binding.table_id != scope.target_namespace.table_id or proof.binding.shard_id != scope.target_namespace.shard_id or proof.binding.range_id != scope.target_namespace.range_id or
            !std.meta.eql(proof.creation_scope, @as(?@import("../metadata/sql/relation_lifecycle/attestation.zig").CreationScope, .{ .plan_id = self.plan_id, .plan_digest = self.plan_digest }))) return error.SqlRelationOwnerChanged;
        if (boot.phase == .recovering) {
            const empty = observed.empty_target orelse return error.SqlRelationRecoveryIncomplete;
            try empty.require(scope, native, scope.target_namespace, observed.attempt);
        } else if (boot.phase != .ready) return error.SqlRelationRecoveryIncomplete;
        try self.verify();
        return observed;
    }

    fn cast(ptr: *anyopaque) *Catalog {
        return @ptrCast(@alignCast(ptr));
    }
    fn verify(self: *Catalog) !void {
        if (!try self.authority.permits(self.plan_id, self.plan_digest)) return error.RestoreStagingScopeChanged;
    }
    fn adminSnapshot(ptr: *anyopaque) !metadata.AdminSnapshot {
        const self = cast(ptr);
        try self.verify();
        return self.snapshot;
    }
    fn freeAdminSnapshot(_: *anyopaque, snapshot: *metadata.AdminSnapshot) void {
        snapshot.* = undefined;
    }
    fn catalogIdentity(ptr: *anyopaque) !metadata.CatalogIdentity {
        const self = cast(ptr);
        try self.verify();
        return .{ .metadata_group_id = self.snapshot.status.metadata_group_id, .metadata_incarnation = self.snapshot.status.metadata_incarnation.? };
    }
    fn routingSnapshot(ptr: *anyopaque, deadline_ns: ?u64) !metadata.CatalogRoutingSnapshot {
        const self = cast(ptr);
        try self.source().budget(deadline_ns).checkpoint();
        try self.verify();
        return .{ .metadata_group_id = self.snapshot.status.metadata_group_id, .metadata_incarnation = self.snapshot.status.metadata_incarnation, .catalog_revision = self.snapshot.status.metadata_epoch, .tables = self.snapshot.tables, .ranges = self.snapshot.ranges, .change_token = .{ .metadata_group_id = self.snapshot.status.metadata_group_id, .metadata_incarnation = self.snapshot.status.metadata_incarnation, .revision = self.snapshot.status.metadata_epoch } };
    }
    fn freeRoutingSnapshot(_: *anyopaque, snapshot: *metadata.CatalogRoutingSnapshot) void {
        snapshot.* = undefined;
    }

    fn routeFence(ptr: *anyopaque, group_id: u64) !?metadata.CatalogRouteFence {
        const self = cast(ptr);
        try self.verify();
        const range = for (self.snapshot.ranges) |range| {
            if (range.group_id == group_id) break range;
        } else return null;
        const table = for (self.snapshot.tables) |table| {
            if (table.table_id == range.table_id) break table;
        } else return error.RestoreStagingScopeChanged;
        // The hosted participant router needs the hidden generation's native
        // delivery address. The wire request still carries the restore scope.
        const selected = try routing.routedGroupIdSnapshotUntil(self.alloc, self.source(), table.name, group_id, null);
        return selected.fence() orelse error.RestoreStagingScopeChanged;
    }

    fn restorePlanForGroup(ptr: *anyopaque, name: []const u8, group_id: u64) !?[16]u8 {
        _ = try restoreScopeForGroup(ptr, name, group_id);
        return cast(ptr).plan_id;
    }

    fn restoreScopeForGroup(ptr: *anyopaque, name: []const u8, group_id: u64) !?[32]u8 {
        const self = cast(ptr);
        try self.verify();
        const table_id = for (self.snapshot.tables) |table| {
            if (std.mem.eql(u8, table.name, name)) break table.table_id;
        } else return error.RestoreStagingScopeChanged;
        for (self.owners) |owner| if (owner.group_id == group_id) {
            if (owner.scope.target_namespace.table_id != table_id) return error.RestoreStagingScopeChanged;
            return owner.scope.digest();
        };
        return error.RestoreStagingScopeChanged;
    }
    fn validatePublication(ptr: *anyopaque, contract: metadata.CatalogPublicationContract) !bool {
        const self = cast(ptr);
        try self.verify();
        return contract.matches(&self.snapshot);
    }
    fn validateTablePublication(ptr: *anyopaque, contract: metadata.CatalogTablePublicationContract) !bool {
        const self = cast(ptr);
        try self.verify();
        return contract.matches(&self.snapshot);
    }
};

pub const Sources = struct {
    reader: read_adapters.HostedProvisionedTableReadSource,
    writer: write_adapters.HostedProvisionedTableWriteSource,
    pub fn bind(self: *Sources, catalog: *Catalog, reader: read_adapters.HostedProvisionedTableReadSource, writer: write_adapters.HostedProvisionedTableWriteSource) void {
        catalog.native_boot_source = reader.catalog;
        self.reader = reader;
        self.writer = writer;
        self.reader.catalog = catalog.source();
        self.writer.catalog = catalog.source();
        // The local adapter recognizes only an exact native staging scope;
        // it leases the already provisioned hidden owner without public lookup.
    }
};

pub const ValidationCursor = struct {
    phase: enum { unique, foreign_key, complete } = .unique,
    owner_index: u32 = 0,
};

/// Metadata's existing restore scheduler owns this adapter; it is not a new
/// queue or a public query route. Templates are lightweight hosted sources.
pub const ValidationPort = struct {
    status: @import("status_source.zig").StatusSource,
    /// Optional caller-owned benchmark probe. Normal restore paths leave it
    /// null and pay no clock-read or atomic-update cost.
    timings: ?*ValidationTimings = null,
    /// Internal embedding boundary. Implementations borrow the exact private
    /// catalog for the session lifetime and must not fall back to live names.
    factory: ?SourceFactory = null,

    pub const ValidationTimings = struct {
        prepare_calls: std.atomic.Value(u64) = .init(0),
        step_calls: std.atomic.Value(u64) = .init(0),
        prepare_progress_ns: std.atomic.Value(u64) = .init(0),
        prepare_snapshot_ns: std.atomic.Value(u64) = .init(0),
        prepare_projection_ns: std.atomic.Value(u64) = .init(0),
        prepare_bind_ns: std.atomic.Value(u64) = .init(0),
        step_progress_ns: std.atomic.Value(u64) = .init(0),
        step_validate_ns: std.atomic.Value(u64) = .init(0),

        fn add(self: *@This(), comptime field: []const u8, elapsed_ns: u64) void {
            _ = @field(self.*, field).fetchAdd(elapsed_ns, .monotonic);
        }
    };

    fn timingStart(self: @This()) u64 {
        return if (self.timings != null) @import("antfly_platform").time.monotonicNs() else 0;
    }

    fn timingRecord(self: @This(), comptime field: []const u8, started_ns: u64) void {
        if (self.timings) |timings| timings.add(field, @import("antfly_platform").time.monotonicNs() - started_ns);
    }

    pub const SourcePair = struct {
        reader: @import("antfly_local_sources").api_table_read_source.TableReadSource,
        writer: @import("antfly_local_sources").api_table_write_source.TableWriteSource,
        owner: ?*anyopaque = null,
        release: ?*const fn (*anyopaque) void = null,
        pub fn deinit(self: *@This()) void {
            if (self.release) |callback| callback(self.owner.?);
            self.* = undefined;
        }
    };
    pub const SourceFactory = struct {
        ptr: *anyopaque,
        secondary: ?*anyopaque = null,
        bind: *const fn (*anyopaque, ?*anyopaque, *Catalog) anyerror!SourcePair,
        boundary_dispatch: BoundaryAbi.Dispatch = BoundaryAbi.local_dispatch,

        const VTable = struct { bind: *const fn (*anyopaque, ?*anyopaque, *Catalog) anyerror!SourcePair };
        const BoundaryAbi = @import("antfly_local_sources").runtime_callback_abi.Boundary(VTable);

        fn bindSources(self: @This(), catalog: *Catalog) !SourcePair {
            return BoundaryAbi.call("bind", self.boundary_dispatch, self.bind, .{ self.ptr, self.secondary, catalog });
        }

        pub fn hosted(reader: *read_adapters.HostedProvisionedTableReadSource, writer: *write_adapters.HostedProvisionedTableWriteSource) @This() {
            return .{ .ptr = reader, .secondary = writer, .bind = bindHosted };
        }

        pub fn local(reader: *read_adapters.ProvisionedTableReadSource, writer: *write_adapters.ProvisionedTableWriteSource) @This() {
            return .{ .ptr = reader, .secondary = writer, .bind = bindLocal };
        }

        fn bindHosted(ptr: *anyopaque, secondary: ?*anyopaque, catalog: *Catalog) !SourcePair {
            const Owned = struct {
                alloc: std.mem.Allocator,
                sources: Sources,
                fn release(raw: *anyopaque) void {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    self.alloc.destroy(self);
                }
            };
            const reader: *read_adapters.HostedProvisionedTableReadSource = @ptrCast(@alignCast(ptr));
            const writer: *write_adapters.HostedProvisionedTableWriteSource = @ptrCast(@alignCast(secondary.?));
            const owned = try catalog.alloc.create(Owned);
            owned.alloc = catalog.alloc;
            catalog.io = reader.catalog.io;
            owned.sources.bind(catalog, reader.*, writer.*);
            return .{ .reader = owned.sources.reader.source(), .writer = owned.sources.writer.source(), .owner = owned, .release = Owned.release };
        }

        fn bindLocal(ptr: *anyopaque, secondary: ?*anyopaque, catalog: *Catalog) !SourcePair {
            const Owned = struct {
                alloc: std.mem.Allocator,
                reader: read_adapters.ProvisionedTableReadSource,
                writer: write_adapters.ProvisionedTableWriteSource.RestoreValidationWriter,
                fn release(raw: *anyopaque) void {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    self.alloc.destroy(self);
                }
            };
            const reader: *read_adapters.ProvisionedTableReadSource = @ptrCast(@alignCast(ptr));
            const writer: *write_adapters.ProvisionedTableWriteSource = @ptrCast(@alignCast(secondary.?));
            const owned = try catalog.alloc.create(Owned);
            catalog.io = reader.catalog.io;
            catalog.native_boot_source = reader.catalog;
            owned.* = .{ .alloc = catalog.alloc, .reader = reader.*, .writer = .{ .owner = writer, .catalog = catalog.source() } };
            owned.reader.catalog = catalog.source();
            return .{ .reader = owned.reader.source(), .writer = owned.writer.source(), .owner = owned, .release = Owned.release };
        }
    };

    pub fn validate(self: @This(), alloc: std.mem.Allocator, job: @import("../metadata/restore_staging.zig").Job, cursor: *ValidationCursor, request: @import("antfly_local_sources").api_operation.RequestContext) !bool {
        const session = try self.prepare(alloc, job, request);
        defer session.deinit();
        return session.step(alloc, cursor, request);
    }

    /// Retain the immutable plan/routing projection for one bounded scheduler
    /// slice. Authority is checked independently before every page.
    pub fn prepare(self: @This(), alloc: std.mem.Allocator, job: @import("../metadata/restore_staging.zig").Job, request: @import("antfly_local_sources").api_operation.RequestContext) !*ValidationSession {
        try request.ensureActive();
        if (self.timings) |timings| _ = timings.prepare_calls.fetchAdd(1, .monotonic);
        const staging = @import("../metadata/restore_staging.zig");
        var started_ns = self.timingStart();
        const current = (try self.status.getRestoreStagingProgress(alloc, job.plan.id, request)) orelse return error.RestoreStagingScopeChanged;
        self.timingRecord("prepare_progress_ns", started_ns);
        if (current.state != .importing and current.state != .validating) return error.RestoreStagingScopeChanged;
        started_ns = self.timingStart();
        var live = (try self.status.linearizableSnapshot(request)) orelse return error.CatalogRoutingUnavailable;
        self.timingRecord("prepare_snapshot_ns", started_ns);
        errdefer self.status.freeAdminSnapshot(&live);
        const session = try alloc.create(ValidationSession);
        errdefer alloc.destroy(session);
        session.* = .{ .alloc = alloc, .port = self, .arena = std.heap.ArenaAllocator.init(alloc), .live = live, .catalog = undefined, .request = request };
        errdefer session.arena.deinit();
        const owned = session.arena.allocator();
        started_ns = self.timingStart();
        // Own the plan bytes; the driver's next metadata update may replace its
        // previous Job even while this slice retains the routing projection.
        const plan_bytes = try std.json.Stringify.valueAlloc(owned, job.plan, .{});
        const pinned = try record_reader.parseFromSlice(staging.Plan, owned, plan_bytes, .{ .allocate = .alloc_always });
        var private_tables: std.ArrayList(tables.TableRecord) = .empty;
        var private_ranges: std.ArrayList(tables.RangeRecord) = .empty;
        var owners: std.ArrayList(Owner) = .empty;
        for (pinned.value.targets) |target| {
            var table = target.table;
            table.restore_backup_id = "";
            try private_tables.append(owned, table);
            for (target.ranges) |target_range| {
                var range = target_range;
                range.restore_backup_id = "";
                try private_ranges.append(owned, range);
                try owners.append(owned, .{ .group_id = range.group_id, .scope = try staging.ownerScope(owned, pinned.value, job.plan_digest, target, target_range) });
            }
        }
        var snapshot = live;
        snapshot.tables = private_tables.items;
        snapshot.ranges = private_ranges.items;
        session.catalog = try Catalog.init(alloc, snapshot, owners.items, .{ .ptr = session, .verify = ValidationSession.verify });
        self.timingRecord("prepare_projection_ns", started_ns);
        const factory = self.factory orelse return error.RestoreValidationPending;
        started_ns = self.timingStart();
        session.bound = try factory.bindSources(&session.catalog);
        self.timingRecord("prepare_bind_ns", started_ns);
        return session;
    }
};

pub const ValidationSession = struct {
    alloc: std.mem.Allocator,
    port: ValidationPort,
    arena: std.heap.ArenaAllocator,
    live: metadata.AdminSnapshot,
    catalog: Catalog,
    bound: ValidationPort.SourcePair = undefined,
    request: @import("antfly_local_sources").api_operation.RequestContext,

    pub fn deinit(self: *@This()) void {
        self.bound.deinit();
        self.port.status.freeAdminSnapshot(&self.live);
        self.arena.deinit();
        self.alloc.destroy(self);
    }

    fn verify(ptr: *anyopaque, _: [16]u8, _: [32]u8) !bool {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        try self.request.ensureActive();
        return true;
    }

    pub fn step(self: *@This(), alloc: std.mem.Allocator, cursor: *ValidationCursor, request: @import("antfly_local_sources").api_operation.RequestContext) !bool {
        try request.ensureActive();
        self.request = request;
        if (self.port.timings) |timings| _ = timings.step_calls.fetchAdd(1, .monotonic);
        var started_ns = self.port.timingStart();
        const current = (try self.port.status.getRestoreStagingProgress(alloc, self.catalog.plan_id, request)) orelse return error.RestoreStagingScopeChanged;
        self.port.timingRecord("step_progress_ns", started_ns);
        if (current.state != .importing and current.state != .validating) return error.RestoreStagingScopeChanged;
        started_ns = self.port.timingStart();
        const done = try validateWindow(alloc, &self.catalog, self.bound.reader, self.bound.writer, cursor, request);
        self.port.timingRecord("step_validate_ns", started_ns);
        return done;
    }
};

/// Owner-local activation receipts are authoritative. Advance a bounded
/// window within one phase; the cohort-wide UNIQUE/FK barrier stays intact.
fn validateWindow(alloc: std.mem.Allocator, catalog: *Catalog, reader: reads.TableReadSource, writer: writes.TableWriteSource, cursor: *ValidationCursor, request: @import("antfly_local_sources").api_operation.RequestContext) !bool {
    const capability = request.fanout_io orelse request.deadline_io;
    if (capability == null or cursor.phase == .complete or cursor.owner_index >= catalog.snapshot.ranges.len)
        return validateSlice(alloc, catalog, reader, writer, cursor);
    const Slot = struct {
        arena: std.heap.ArenaAllocator = .init(std.heap.page_allocator),
        cursor: ValidationCursor,
        failure: ?anyerror = null,
        fn run(slot: *@This(), c: *Catalog, r: reads.TableReadSource, w: writes.TableWriteSource) void {
            _ = validateSlice(slot.arena.allocator(), c, r, w, &slot.cursor) catch |err| {
                slot.failure = err;
                return;
            };
        }
    };
    var slots: [4]Slot = undefined;
    const count = @min(slots.len, catalog.snapshot.ranges.len - cursor.owner_index);
    for (slots[0..count], 0..) |*slot, offset| slot.* = .{ .cursor = .{ .phase = cursor.phase, .owner_index = cursor.owner_index + @as(u32, @intCast(offset)) } };
    defer for (slots[0..count]) |*slot| slot.arena.deinit();
    var receiver = try capability.?.receive();
    const io = receiver.io();
    var tasks: std.Io.Group = .init;
    for (slots[0..count]) |*slot| tasks.async(io, Slot.run, .{ slot, catalog, reader, writer });
    tasks.await(io) catch return error.Cancelled;
    try request.ensureActive();
    for (slots[0..count]) |slot| if (slot.failure) |err| return err;
    // A pending owner blocks the scheduling prefix, but not its independent
    // siblings. A retry observes their existing durable receipts.
    for (slots[0..count]) |slot| {
        if (slot.cursor.owner_index != cursor.owner_index + 1) break;
        cursor.owner_index += 1;
    }
    return false;
}

/// One bounded native activation page, through the same typed planner and 2PC
/// used for ordinary writes. The caller persists this small scheduling cursor
/// in its existing restore job; authoritative progress remains owner-local.
/// No owner receipt may be frozen until this global barrier returns true.
pub fn validateSlice(alloc: std.mem.Allocator, catalog: *Catalog, reader: reads.TableReadSource, writer: writes.TableWriteSource, cursor: *ValidationCursor) !bool {
    try catalog.verify();
    if (cursor.phase == .complete) return true;
    if (cursor.owner_index > catalog.snapshot.ranges.len) return error.InvalidRestoreStagingCommand;
    if (cursor.owner_index == catalog.snapshot.ranges.len) {
        cursor.owner_index = 0;
        cursor.phase = if (cursor.phase == .unique) .foreign_key else .complete;
        return cursor.phase == .complete;
    }
    const owner = catalog.snapshot.ranges[cursor.owner_index];
    const table = for (catalog.snapshot.tables) |table| {
        if (table.table_id == owner.table_id) break table;
    } else return error.RestoreStagingScopeChanged;
    // Unconstrained document and typed tables have no distributed activation
    // work. Their physical/index readiness still belongs to the per-owner
    // validation barrier; do not require an unrelated routed read-index here.
    if (!try @import("antfly_local_sources").api_relational_integrity_commit.requiresActivation(alloc, table.schema_json)) {
        cursor.owner_index += 1;
        return false;
    }
    var status = (try reader.integrityActivation(alloc, table.name, owner.start_key, "{\"mode\":\"status\"}")) orelse return error.IntegrityCatalogUnavailable;
    defer status.deinit(alloc);
    const State = @import("antfly_local_sources").storage_db_relational_integrity_activation_contract.State;
    var parsed = try record_reader.parseFromSlice(struct { state: State, unique_covered: bool, failure: []const u8 = "" }, alloc, status.json, .{ .ignore_unknown_fields = true });
    defer parsed.deinit();
    // Unlike live activation, all rows of this hidden cohort have finished
    // import and cannot acquire a new MATCH PARTIAL witness from client writes.
    // A retryable live diagnostic therefore rejects this immutable restore.
    if (parsed.value.state == .invalid or parsed.value.failure.len != 0) return error.ConstraintActivationFailed;
    if ((cursor.phase == .unique and parsed.value.unique_covered) or parsed.value.state == .enforced) {
        cursor.owner_index += 1;
        return false;
    }
    _ = try @import("relational_activation_worker.zig").runPage(alloc, reader, writer, catalog.snapshot.tables, catalog.snapshot.ranges, owner);
    return false;
}

test "distributed txn staged mixed restore rebuilds fresh FK claims with durable 2PC and hides invalid cohorts" {
    const db_mod = @import("antfly_source_root").antfly_sources.physical_db;
    const types = @import("antfly_local_sources").storage_db_types;
    const native = @import("antfly_local_sources").storage_db_restore_staging_contract;
    const activation = @import("antfly_local_sources").storage_db_relational_integrity_activation_contract;
    const distributed = @import("distributed_txn.zig");
    const contract = @import("antfly_local_sources").api_distributed_txn_contract;
    const read_gate = @import("../raft/read_gate.zig");
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const row_schema =
        \\{"version":1,"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"}},"additionalProperties":false}}}}
    ;
    const parent_schema =
        \\{"version":1,"storage_mode":"relational","default_type":"row","checks":[{"name":"positive","column":"id","op":"gt","value":0}],"unique_constraints":[{"name":"pk","columns":["id"]}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"}},"additionalProperties":false}}}}
    ;
    const child_schema =
        \\{"version":1,"storage_mode":"relational","default_type":"row","foreign_keys":[{"name":"parent_fk","child_columns":["id"],"parent_table":"parent","parent_columns":["id"]}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"}},"additionalProperties":false}}}}
    ;
    for (0..4) |trial| {
        const invalid = trial % 2 != 0;
        const concurrent = trial >= 2;
        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();
        const owned = arena.allocator();
        var dbs: [3]*db_mod.DB = undefined;
        var opened: usize = 0;
        defer for (dbs[0..opened]) |db| {
            db.close();
            alloc.destroy(db);
        };
        var scopes: [3]Owner = undefined;
        var table_records: [3]tables.TableRecord = undefined;
        var range_records: [3]tables.RangeRecord = undefined;
        for ([_][]const u8{ "parent", "child", "docs" }, 0..) |name, index| {
            const source_path = try std.fmt.allocPrint(owned, ".zig-cache/tmp/{s}/source-{d}-{d}", .{ tmp.sub_path, trial, index });
            const target_path = try std.fmt.allocPrint(owned, ".zig-cache/tmp/{s}/target-{d}-{d}", .{ tmp.sub_path, trial, index });
            const source_namespace: @import("antfly_local_sources").storage_db_doc_identity.Namespace = .{ .table_id = 10 + index, .shard_id = 20 + index, .range_id = 20 + index };
            const target_namespace: @import("antfly_local_sources").storage_db_doc_identity.Namespace = .{ .table_id = 100 + index, .shard_id = 200 + index, .range_id = 200 + index };
            var options: db_mod.OpenOptions = .{ .identity_namespace = source_namespace, .primary_backend = .{ .lsm = .{} }, .start_index_workers = false, .start_optional_runtimes = false };
            {
                var source = try db_mod.DB.open(alloc, source_path, options);
                defer source.close();
                try source.setSchemaJson(alloc, if (index == 2) "{}" else row_schema);
                try source.batch(.{ .timestamp_ns = 123, .writes = &.{.{ .key = "row", .value = if (invalid and index == 1) "{\"id\":2}" else "{\"id\":1}" }} });
            }
            options.open_mode = .query_readonly;
            var source = try db_mod.DB.open(alloc, source_path, options);
            defer source.close();
            options.open_mode = .writer;
            options.identity_namespace = target_namespace;
            const schema_json = switch (index) {
                0 => parent_schema,
                1 => child_schema,
                else => "{}",
            };
            const target = try alloc.create(db_mod.DB);
            target.* = db_mod.DB.open(alloc, target_path, options) catch |err| {
                alloc.destroy(target);
                return err;
            };
            dbs[index] = target;
            opened += 1;
            try target.setSchemaJson(alloc, schema_json);
            const schema_bytes = try @import("antfly_local_sources").storage_schema.serializeSchema(owned, target.core.schema orelse .{});
            const scope: Scope = .{ .plan_id = @splat(1), .plan_digest = @splat(2), .source_artifact_digest = @splat(@intCast(index + 3)), .source_namespace = source_namespace, .target_namespace = target_namespace, .target_schema_digest = native.digest(schema_bytes) };
            scopes[index] = .{ .group_id = target_namespace.shard_id, .scope = scope };
            try target.reserveRestoreStaging(alloc, scope.plan_id, scope.plan_digest, target_namespace);
            try target.beginRestoreStaging(alloc, scope);
            for (0..20) |_| {
                if (try target.importRestoreStagingPage(alloc, scope, &source, 1, .none) == .imported) break;
            } else return error.RestoreDidNotConverge;
            target.close();
            target.* = try db_mod.DB.open(alloc, target_path, options);
            try std.testing.expectError(error.RestoreStagingInProgress, target.lookup(alloc, "row", .{}));
            table_records[index] = .{ .table_id = target_namespace.table_id, .name = name, .placement_role = "data", .schema_json = schema_json };
            range_records[index] = .{ .group_id = target_namespace.shard_id, .range_id = target_namespace.range_id, .table_id = target_namespace.table_id, .start_key = "", .doc_identity_shard_id = target_namespace.shard_id, .doc_identity_range_id = target_namespace.range_id };
        }
        const Fixture = struct {
            dbs: [3]*db_mod.DB,
            catalog: *Catalog,
            sequence: std.atomic.Value(u8) = .init(0),
            active: bool = true,
            fn verify(ptr: *anyopaque, _: [16]u8, _: [32]u8) !bool {
                return @as(*@This(), @ptrCast(@alignCast(ptr))).active;
            }
            fn index(self: *@This(), name: []const u8) !usize {
                for (self.catalog.snapshot.tables, 0..) |table, i| if (std.mem.eql(u8, table.name, name)) return i;
                return error.TableNotFound;
            }
            fn lookup(ptr: *anyopaque, allocator: std.mem.Allocator, name: []const u8, key: []const u8, opts: types.LookupOptions, consistency: read_gate.ReadConsistency) !?reads.LookupResponse {
                const self: *@This() = @ptrCast(@alignCast(ptr));
                try std.testing.expectEqual(read_gate.ReadConsistency.read_index, consistency);
                const i = try self.index(name);
                if (i == 2) return error.UnexpectedUnconstrainedActivationRead;
                var scoped = opts;
                scoped.restore_staging_scope = try self.catalog.source().restoreScopeForGroup(name, 200 + i);
                const row = (try self.dbs[i].lookup(allocator, key, scoped)) orelse return null;
                return .{ .json = row.json, .version = try self.dbs[i].getTimestamp(allocator, key) };
            }
            fn scan(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const u8, _: []const u8, _: types.ScanOptions, _: read_gate.ReadConsistency) !?reads.ScanResponse {
                return error.UnexpectedCall;
            }
            fn query(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: types.SearchRequest, _: read_gate.ReadConsistency) !?@import("antfly_local_sources").api_query_response.QueryResponse {
                return error.UnexpectedCall;
            }
            fn batch(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: types.BatchRequest) !?void {
                return error.UnexpectedCall;
            }
            fn begin(ptr: *anyopaque, allocator: std.mem.Allocator, group: u64, name: []const u8, req: distributed.TxnBeginRequest) !void {
                const self: *@This() = @ptrCast(@alignCast(ptr));
                const participant = try distributed.participantIdForGroupScoped(allocator, name, group, req.restore_staging_scope, req.restore_staging_plan_id);
                defer allocator.free(participant);
                _ = try self.dbs[try self.index(name)].beginTransactionScoped(req.txn_id, req.begin_timestamp, req.begin_timestamp, req.participants, std.mem.eql(u8, participant, req.participants[0]), false, req.restore_staging_scope);
            }
            fn prepare(ptr: *anyopaque, _: std.mem.Allocator, _: u64, name: []const u8, req: distributed.TxnPrepareRequest) !void {
                const self: *@This() = @ptrCast(@alignCast(ptr));
                try self.dbs[try self.index(name)].writeTransaction(req.txn_id, req.req);
            }
            fn resolve(ptr: *anyopaque, _: std.mem.Allocator, _: u64, name: []const u8, req: distributed.TxnResolveRequest) !void {
                const self: *@This() = @ptrCast(@alignCast(ptr));
                try self.dbs[try self.index(name)].resolveTransactionIntents(req.txn_id, req.status, req.commit_version);
            }
            fn acknowledge(ptr: *anyopaque, _: std.mem.Allocator, group: u64, name: []const u8, req: distributed.TxnAcknowledgeManyRequest) !void {
                const self: *@This() = @ptrCast(@alignCast(ptr));
                try distributed.validateAcknowledgementMany(req);
                const scope = (try self.catalog.source().restoreScopeForGroup(name, group)) orelse return error.InvalidTxnRequest;
                try std.testing.expectEqual(scope, req.restore_staging_scope.?);
                try std.testing.expectEqual(self.catalog.owners[0].scope.plan_id, req.restore_staging_plan_id.?);
                try self.dbs[try self.index(name)].markTransactionParticipantsResolved(req.txn_id, req.participants);
            }
            fn status(ptr: *anyopaque, _: std.mem.Allocator, _: u64, name: []const u8, id: types.TxnId) !types.TxnStatus {
                const self: *@This() = @ptrCast(@alignCast(ptr));
                return self.dbs[try self.index(name)].getTransactionStatus(id);
            }
            fn commit(ptr: *anyopaque, allocator: std.mem.Allocator, requests: []const contract.TableCommitRequest, sync: types.SyncLevel, cancellation: types.CancellationToken) !?contract.CommitOutcome {
                const self: *@This() = @ptrCast(@alignCast(ptr));
                try cancellation.check();
                const sequence = self.sequence.fetchAdd(1, .monotonic) + 1;
                return try distributed.executeMultiTableCommit(allocator, self.catalog.source(), .{ .ptr = self, .vtable = &.{ .begin_group = begin, .prepare_group = prepare, .resolve_group = resolve, .status_group = status, .acknowledge_many_group = acknowledge } }, @splat(sequence), @as(u64, sequence) * 1000, @as(u64, sequence) * 1000 + 1, requests, sync, null);
            }
        };
        var private_catalog: Catalog = undefined;
        var fixture: Fixture = .{ .dbs = dbs, .catalog = &private_catalog };
        private_catalog = try Catalog.init(alloc, .{ .status = .{ .metadata_group_id = 1, .metadata_incarnation = @splat(1), .metrics = .{} }, .tables = &table_records, .ranges = &range_records, .stores = &.{}, .placement_intents = &.{}, .split_transitions = &.{}, .merge_transitions = &.{} }, &scopes, .{ .ptr = &fixture, .verify = Fixture.verify });
        const reader: reads.TableReadSource = .{ .ptr = &fixture, .vtable = &.{ .lookup = Fixture.lookup, .scan = Fixture.scan, .query = Fixture.query } };
        const writer: writes.TableWriteSource = .{ .ptr = &fixture, .vtable = &.{ .batch = Fixture.batch, .commit_batch_with_cancellation = Fixture.commit } };
        var threaded: std.Io.Threaded = .init(alloc, .{ .async_limit = .limited(4) });
        defer threaded.deinit();
        const io = threaded.io();
        const control: @import("antfly_local_sources").api_operation.RequestContext = if (concurrent) .{ .fanout_io = @import("antfly_runtime_abi").io_abi.Borrow.init(&io) } else .{};
        var validation: ValidationCursor = .{};
        for (0..80) |_| {
            const complete = validateWindow(alloc, &private_catalog, reader, writer, &validation, control) catch |err| {
                if (invalid and err == error.ConstraintActivationFailed) break;
                return err;
            };
            if (complete) break;
        } else return error.ActivationDidNotConverge;
        if (invalid) {
            const bytes = (try dbs[1].core.getStoreValue(owned, activation.key)).?;
            const progress = try activation.Progress.decode(bytes);
            try std.testing.expectEqual(activation.State.invalid, progress.state);
            try std.testing.expectEqualStrings("foreign_key_parent_missing", progress.failure);
            try std.testing.expectError(error.ConstraintActivationFailed, dbs[1].finishRestoreStaging(alloc, scopes[1].scope.digest(), .validated));
            for (dbs, scopes) |db, owner| _ = try db.finishRestoreStaging(alloc, owner.scope.digest(), .canceled);
            for (dbs) |db| try std.testing.expectError(error.RestoreStagingCanceled, db.lookup(alloc, "row", .{}));
        } else {
            // The existing per-owner restore preparation owns local physical
            // CHECK/index readiness; the distributed barrier above is not a
            // replacement for each replica's verified physical projection.
            for (dbs, scopes) |db, owner| {
                for (0..128) |_| {
                    if (try db.prepareRestoreStagingIndexesStep(alloc, owner.scope.digest())) break;
                } else return error.RestorePreparationDidNotConverge;
            }
            for (dbs, scopes) |db, owner| _ = try db.finishRestoreStaging(alloc, owner.scope.digest(), .validated);
            try std.testing.expectError(error.RestoreStagingScopeChanged, dbs[0].beginTransactionScoped(@splat(99), 999, 999, &.{}, true, false, scopes[0].scope.digest()));
            for (dbs, scopes) |db, owner| _ = try db.finishRestoreStaging(alloc, owner.scope.digest(), .published);
            for (dbs) |db| {
                var row = (try db.lookup(alloc, "row", .{})).?;
                row.deinit(alloc);
            }
        }
        fixture.active = false;
        try std.testing.expectError(error.RestoreStagingScopeChanged, private_catalog.source().restoreScopeForGroup("parent", 200));
    }
}

test "distributed txn staged native owner routing uses an active private catalog and never admits a public participant" {
    const Fixture = struct {
        active: bool = true,
        fn verify(raw: *anyopaque, _: [16]u8, _: [32]u8) !bool {
            const self: *@This() = @ptrCast(@alignCast(raw));
            return self.active;
        }
    };
    var state = Fixture{};
    var records = [_]tables.TableRecord{.{
        .table_id = 100,
        .name = "prior_image",
        .placement_role = "data",
        .schema_json = "{}",
        .sql_persistence = .{
            .kind = .unlogged,
            .owner_node_id = 4,
            .owner_store_id = 8,
            .generation_instance = @splat(9),
            .data_generation = 2,
        },
    }};
    var ranges = [_]tables.RangeRecord{.{ .group_id = 200, .range_id = 201, .table_id = 100, .start_key = "", .doc_identity_shard_id = 200, .doc_identity_range_id = 201 }};
    const scope: Scope = .{
        .plan_id = @splat(1),
        .plan_digest = @splat(2),
        .source_artifact_digest = @splat(0),
        .source_namespace = .{ .table_id = 10, .shard_id = 20, .range_id = 21 },
        .target_namespace = .{ .table_id = 100, .shard_id = 200, .range_id = 201 },
        .target_schema_digest = @splat(3),
        .empty_generation = true,
    };
    const alloc = std.testing.allocator;
    var catalog = try Catalog.init(alloc, .{
        .status = .{ .metadata_group_id = 1, .metadata_incarnation = @splat(1), .metrics = .{} },
        .tables = &records,
        .ranges = &ranges,
        .stores = &.{},
        .placement_intents = &.{},
        .split_transitions = &.{},
        .merge_transitions = &.{},
    }, &.{.{ .group_id = 200, .scope = scope }}, .{ .ptr = &state, .verify = Fixture.verify });
    const source = catalog.source();
    const route = source.vtable.route_fence.?;
    try std.testing.expect(try route(source.ptr, 20) == null);
    var fence = (try route(source.ptr, 200)).?;
    try fence.validate();
    try std.testing.expectEqual(@as(u64, 4), fence.route.execution.native_local.owner_node_id);
    try std.testing.expectEqual(@as(u64, 201), fence.route.identity_namespace.range_id);
    // The route is only for dispatch. A different plan, or even the correct
    // plan without a Boot/initialized proof, must fail before participation.
    try std.testing.expectError(error.RestoreStagingScopeChanged, source.pinNativeRestoreParticipant(alloc, "prior_image", &fence, scope.digest(), @splat(7), null));
    try std.testing.expectError(error.SqlRelationOwnerChanged, source.pinNativeRestoreParticipant(alloc, "prior_image", &fence, scope.digest(), scope.plan_id, null));
    try std.testing.expect(fence.native_participant == null);
    state.active = false;
    try std.testing.expectError(error.RestoreStagingScopeChanged, route(source.ptr, 200));
}
