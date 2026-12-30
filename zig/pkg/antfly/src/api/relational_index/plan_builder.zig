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

//! Owned online-index preparation from a table-scoped metadata cut and actual
//! read-index owner observations. Preparation does not reserve or publish.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const local = @import("antfly_local_sources");
const publication = @import("../../metadata/relational_index/publication.zig");
const manager = @import("../../metadata/table_manager.zig");
const metadata = @import("../../metadata/api.zig");
const routing = @import("../table_catalog.zig");
const tables = @import("../tables.zig");
const operation = local.api_operation;
const types = local.storage_db_types;
const reads = local.api_table_read_source;

pub const Owned = struct {
    arena: std.heap.ArenaAllocator,
    request: publication.BeginRequest,
    prepared: publication.Prepared,
    observation: publication.AdmissionRequest,
    recovery_token: [@import("../index_publication_recovery.zig").Token.encoded_len]u8,

    pub fn deinit(self: *Owned) void {
        self.prepared.deinit();
        self.arena.deinit();
        self.* = undefined;
    }
};

const catalog_wire_limit = std.base64.standard.Encoder.calcSize(local.storage_db_relational_integrity_catalog.max_catalog_bytes) + 2048;

pub const OwnerReads = struct {
    source: reads.TableReadSource,
    distributed: bool,

    /// Both publication and retirement bind their owner observations to the
    /// same source authority used for the declarative catalog operation.
    pub const Cut = struct {
        metadata_group_id: u64,
        metadata_incarnation: ?metadata.MetadataClusterIncarnation,
        before: manager.TableRecord,
        ranges: []const manager.RangeRecord,
    };

    /// Derive every route from the authorized cut in one pass. The lookup
    /// receiver validates this topology again under read admission.
    fn routes(self: OwnerReads, alloc: std.mem.Allocator, cut: Cut, context: operation.RequestContext) !?routing.CatalogRoutePlan {
        // Ordinary local readers (including embedded readers) need no
        // router. TEMP and UNLOGGED owners still require the exact native
        // descriptor and, for TEMP, the connection's authority on each read.
        if (!self.distributed and cut.before.sql_persistence == null) return null;
        if (self.source.route_fence != null) return error.InvalidCatalogRouteFence;
        var tables_for_cut = [_]manager.TableRecord{cut.before};
        // The routing projection borrows the records and sorts only its
        // private list of pointers. No range or key is retained by the plan.
        return (try routing.routePlanFromSnapshotWithBudget(alloc, .{
            .metadata_group_id = cut.metadata_group_id,
            .metadata_incarnation = cut.metadata_incarnation,
            .tables = &tables_for_cut,
            .ranges = @constCast(cut.ranges),
        }, cut.before.name, .all_ranges, .{ .deadline_ns = context.deadline_ns, .io = context.deadline_io })) orelse return error.TopologyChanged;
    }

    fn lookup(self: OwnerReads, alloc: std.mem.Allocator, cut: Cut, plan: ?routing.CatalogRoutePlan, ordinal: usize, context: operation.RequestContext, options: types.LookupOptions) !?reads.LookupResponse {
        try context.ensureActive();
        const range = cut.ranges[ordinal];
        var reader = self.source;
        var opts = options;
        if (plan) |captured| {
            if (captured.groups.len != cut.ranges.len or captured.groups[ordinal].group_id != range.group_id) return error.TopologyChanged;
            var fence: metadata.CatalogRouteFence = .{
                .metadata_group_id = captured.metadata_group_id,
                .metadata_incarnation = captured.metadata_incarnation,
                .catalog_revision = captured.catalog_revision,
                .table_id = captured.table_id,
                .topology_epoch = captured.topology_epoch,
                .route = captured.groups[ordinal],
                .admission_deadline_ns = context.deadline_ns,
                .admission_deadline_io = context.deadline_io,
                .admission_cancellation = context.cancellation,
            };
            if (fence.route.execution == .native_local) {
                const descriptor = fence.route.execution.native_local;
                try descriptor.requireConnectionOwner(context.sql_relation_owner);
                if (descriptor.kind == .temporary) {
                    const minter = context.sql_relation_owner_minter orelse return error.SqlTemporaryRelationNotOwned;
                    try descriptor.requireConnectionOwner(minter.owner);
                    fence.admission_sql_relation_owner = context.sql_relation_owner;
                    fence.admission_relation_minter = minter;
                }
            }
            // Native standalone reads need the fence, but never a peer hop.
            if (self.distributed) opts.route_captured_group = true;
            reader.route_fence = fence;
        }
        return reader.lookupGroupLocal(alloc, range.group_id, cut.before.name, range.start_key, opts, .read_index);
    }

    const Catalog = struct { raw: []const u8, b64: []const u8 };

    // Both slices are scratch-owned. In particular the base64 field may have
    // been borrowed from a reply that is released before the caller resumes.
    fn readCatalog(self: OwnerReads, s: std.mem.Allocator, cut: Cut, plan: ?routing.CatalogRoutePlan, context: operation.RequestContext, schema_version: u32) !Catalog {
        if (cut.ranges.len == 0 or cut.ranges[0].start_key.len != 0) return error.TopologyChanged;
        const opts: types.LookupOptions = .{ .relational_integrity_catalog = true, .execution_deadline_ns = context.deadline_ns, .execution_io = context.deadline_io, .cancellation = context.cancellation };
        var response = (try self.lookup(s, cut, plan, 0, context, opts)) orelse return error.IntegrityCatalogUnavailable;
        defer response.deinit(s);
        if (response.json.len == 0 or response.json.len > catalog_wire_limit) return error.InvalidIntegrityCatalog;
        const envelope = try record_reader.parseFromSliceLeaky(struct { catalog: []const u8, schema_version: u32, table_id: []const u8 }, s, response.json, .{ .ignore_unknown_fields = true, .allocate = .alloc_always });
        if ((std.fmt.parseInt(u64, envelope.table_id, 10) catch return error.InvalidIntegrityCatalog) != cut.before.table_id or
            envelope.schema_version != schema_version) return error.CatalogGenerationChanged;
        const size = std.base64.standard.Decoder.calcSizeForSlice(envelope.catalog) catch return error.InvalidIntegrityCatalog;
        if (size == 0 or size > local.storage_db_relational_integrity_catalog.max_catalog_bytes) return error.InvalidIntegrityCatalog;
        const raw = try s.alloc(u8, size);
        std.base64.standard.Decoder.decode(raw, envelope.catalog) catch return error.InvalidIntegrityCatalog;
        return .{ .raw = raw, .b64 = envelope.catalog };
    }

    pub fn retirementCatalog(self: OwnerReads, scratch: std.mem.Allocator, cut: Cut, context: operation.RequestContext, schema_version: u32) ![]const u8 {
        try context.ensureActive();
        try context.checkMetadataIncarnation(cut.metadata_incarnation);
        if (context.sql_command_fence) |fence| {
            try fence.validate();
            if (fence.group != cut.metadata_group_id) return error.CatalogGenerationChanged;
        }
        // A TEMP reader can hold a live owner and a signer between commands.
        // Only the issuing command may prepare a durable retirement.
        if (cut.before.sql_persistence) |descriptor| if (descriptor.kind == .temporary) {
            const fence = context.sql_command_fence orelse return error.SqlTemporaryRelationNotOwned;
            const incarnation = cut.metadata_incarnation orelse return error.CatalogGenerationChanged;
            if (!std.mem.eql(u8, &incarnation, &std.fmt.bytesToHex(fence.backend.incarnation, .lower)))
                return error.CatalogGenerationChanged;
        };
        var plan = try self.routes(scratch, cut, context);
        defer if (plan) |*captured| captured.deinit(scratch);
        return (try self.readCatalog(scratch, cut, plan, context, schema_version)).raw;
    }
};

/// Entry point shared by trusted SQL/REST lowering after table authorization.
/// Never manufacture administrative authority from a public request here.
pub fn prepare(source: anytype, reader: OwnerReads, alloc: std.mem.Allocator, io: std.Io, context: operation.RequestContext, request: publication.PrepareRequest, schema_json: []const u8) !Owned {
    if (!context.setting_admin or !context.index_publication_authority) return error.Forbidden;
    try context.ensureActive();
    try request.validate();
    const bytes = try source.systemCatalog(alloc, context, .{ .relational_index_prepare = request });
    defer alloc.free(bytes);
    if (bytes.len == 0 or bytes.len > publication.PrepareCut.max_wire_bytes) return error.InvalidCatalogRecord;
    var cut = try record_reader.parseFromSlice(publication.PrepareCut, alloc, bytes, .{ .allocate = .alloc_always });
    defer cut.deinit();
    return build(reader, alloc, io, context, cut.value, request, schema_json);
}

/// Owns every table/range/name after returning; neither a response buffer nor
/// the metadata snapshot supplying the cut needs to remain alive.
fn build(reader: OwnerReads, alloc: std.mem.Allocator, io: std.Io, context: operation.RequestContext, cut: publication.PrepareCut, request: publication.PrepareRequest, schema_json: []const u8) !Owned {
    try context.ensureActive();
    try cut.requireRequest(alloc, request);
    try context.checkMetadataIncarnation(cut.metadata_incarnation);
    // Own the executor identity before computing the recovery token. Later
    // observations of this publication can outlive the initiating command.
    const command_fence = if (context.sql_command_fence) |fence| blk: {
        try fence.validate();
        if (fence.group != cut.metadata_group_id or !std.mem.eql(u8, &fence.backend.incarnation, &cut.table_guard.incarnation))
            return error.CatalogGenerationChanged;
        break :blk fence.*;
    } else null;
    if (command_fence == null) {
        if (cut.before.sql_persistence) |descriptor| {
            if (descriptor.kind == .temporary) return error.SqlTemporaryRelationNotOwned;
        }
    }
    const source_cut: OwnerReads.Cut = .{
        .metadata_group_id = cut.metadata_group_id,
        .metadata_incarnation = cut.metadata_incarnation,
        .before = cut.before,
        .ranges = cut.ranges,
    };
    var plan = try reader.routes(alloc, source_cut, context);
    defer if (plan) |*captured| captured.deinit(alloc);
    var arena = std.heap.ArenaAllocator.init(alloc);
    errdefer arena.deinit();
    const a = arena.allocator();
    var scratch = std.heap.ArenaAllocator.init(alloc);
    defer scratch.deinit();
    const s = scratch.allocator();
    const predecessor = try reader.readCatalog(s, source_cut, plan, context, request.guard.owner.schema_version);
    const catalog_b64 = try a.dupe(u8, predecessor.b64);
    var catalog_digest: publication.Digest = undefined;
    std.crypto.hash.Blake3.hash(predecessor.raw, &catalog_digest, .{});
    const owners = try a.alloc(publication.Owner, cut.ranges.len);
    const opts: types.LookupOptions = .{ .relational_topology_json = "{\"mode\":\"identity\"}", .execution_deadline_ns = context.deadline_ns, .execution_io = context.deadline_io, .cancellation = context.cancellation };
    for (cut.ranges, owners, 0..) |range, *owner, ordinal| {
        _ = scratch.reset(.retain_capacity);
        var observed = (try reader.lookup(s, source_cut, plan, ordinal, context, opts)) orelse return error.TableNotFound;
        defer observed.deinit(s);
        if (observed.json.len == 0 or observed.json.len > 2048) return error.InvalidIntegrityCatalog;
        const identity = try record_reader.parseFromSliceLeaky(struct {
            namespace: local.storage_db_doc_identity.Namespace,
            catalog_digest: publication.Digest,
            next_epoch: u64,
            catalog_checks_identity_supported: bool = false,
        }, s, observed.json, .{ .ignore_unknown_fields = true });
        if (!identity.catalog_checks_identity_supported) return error.TableTopologyProtocolUpgradeRequired;
        if (identity.next_epoch == 0 or identity.namespace.table_id != cut.before.table_id or
            identity.namespace.shard_id != manager.rangeDocIdentityShardId(range) or
            identity.namespace.range_id != manager.rangeDocIdentityRangeId(range) or
            !std.mem.eql(u8, &identity.catalog_digest, &catalog_digest)) return error.GenerationPublicationChanged;
        owner.* = .{ .range = try manager.cloneRange(a, range), .namespace = identity.namespace, .admission_epoch = identity.next_epoch, .catalog_digest = catalog_digest, .receipt_authority = cut.authority };
    }
    var guard = request.guard;
    guard.target.database = try a.dupe(u8, guard.target.database);
    guard.target.namespace = try a.dupe(u8, guard.target.namespace);
    guard.target.name = try a.dupe(u8, guard.target.name);
    guard.logical_table = try a.dupe(u8, guard.logical_table);
    const before = try manager.cloneTable(a, cut.before);
    const after = try tables.prepareForeignKeyPublicationRecord(a, &before, schema_json);
    var id: publication.Id = undefined;
    while (true) {
        try context.ensureActive();
        try io.randomSecure(&id);
        if (std.mem.readInt(u64, id[0..8], .little) != 0 and std.mem.readInt(u64, id[8..16], .little) != 0) break;
    }
    const begin: publication.BeginRequest = .{ .metadata_incarnation = cut.metadata_incarnation, .begin = .{
        .expected_head = cut.expected_head,
        .plan = .{
            .format_version = if (command_fence != null) publication.Plan.scoped_format_version else 1,
            .index_command_fence = command_fence,
            .id = id,
            .namespace_id = cut.namespace_id,
            .index_name = try a.dupe(u8, request.index_name),
            .table_guard = guard,
            .before = before,
            .after = after,
            .catalog_before_b64 = catalog_b64,
            .owners = owners,
        },
    } };
    var prepared = try begin.begin.plan.prepare(alloc);
    errdefer prepared.deinit();
    try context.ensureActive();
    const observation = try begin.observation(&prepared);
    return .{ .arena = arena, .request = begin, .prepared = prepared, .observation = observation, .recovery_token = try @import("../index_publication_recovery.zig").Token.encode(observation) };
}

test "relational index publication plan builder owns actual burned catalog allocations and rejects owner drift" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    var plan = try publication.testing.plan(arena.allocator());
    var original = try plan.prepare(a);
    defer original.deinit();
    // A canceled attempt burns an allocation without adding a public schema
    // declaration. Reconstructing the catalog from schema loses this state.
    const burned = original.candidate.reservation.value;
    const b64 = try arena.allocator().alloc(u8, std.base64.standard.Encoder.calcSize(burned.len));
    _ = std.base64.standard.Encoder.encode(b64, burned);
    plan.catalog_before_b64 = b64;
    var digest: publication.Digest = undefined;
    std.crypto.hash.Blake3.hash(burned, &digest, .{});
    const Reader = struct {
        catalog: []const u8,
        digest: publication.Digest,
        namespace: local.storage_db_doc_identity.Namespace,
        reads: usize = 0,
        changed: bool = false,
        wrong_owner: bool = false,
        old_decoder: bool = false,
        fn lookupGroupLocal(raw: *anyopaque, alloc: std.mem.Allocator, group_id: u64, table: []const u8, key: []const u8, opts: types.LookupOptions, consistency: local.storage_read_consistency.ReadConsistency) !?local.api_table_read_source.LookupResponse {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expectEqual(@as(u64, 301), group_id);
            try std.testing.expectEqualStrings("physical:101", table);
            try std.testing.expectEqualStrings("", key);
            try std.testing.expect(consistency == .read_index and !opts.route_captured_group);
            self.reads += 1;
            const bytes = if (opts.relational_integrity_catalog)
                try std.json.Stringify.valueAlloc(alloc, .{ .catalog = self.catalog, .schema_version = @as(u32, 1), .table_id = "101" }, .{})
            else blk: {
                try std.testing.expectEqualStrings("{\"mode\":\"identity\"}", opts.relational_topology_json);
                var hash = self.digest;
                if (self.changed) hash[0] ^= 1;
                var namespace = self.namespace;
                if (self.wrong_owner) namespace.range_id += 1;
                break :blk try std.json.Stringify.valueAlloc(alloc, .{ .namespace = namespace, .catalog_digest = hash, .next_epoch = @as(u64, 7), .catalog_checks_identity_supported = !self.old_decoder }, .{});
            };
            return .{ .json = bytes, .version = 0 };
        }
    };
    var fixture: Reader = .{ .catalog = b64, .digest = digest, .namespace = plan.owners[0].namespace };
    const reader: OwnerReads = .{
        .source = .{ .ptr = &fixture, .vtable = &.{ .lookup = undefined, .scan = undefined, .query = undefined, .lookup_group_local = Reader.lookupGroupLocal } },
        .distributed = false,
    };
    const request: publication.PrepareRequest = .{ .guard = plan.table_guard, .index_name = plan.index_name };
    const cut: publication.PrepareCut = .{ .metadata_group_id = 17, .metadata_incarnation = "01010101010101010101010101010101".*, .namespace_id = plan.namespace_id, .table_guard = plan.table_guard, .before = plan.before, .ranges = &.{plan.owners[0].range}, .authority = .native };
    const Source = struct {
        cut: publication.PrepareCut,
        calls: usize = 0,
        pub fn systemCatalog(self: *@This(), alloc: std.mem.Allocator, context: operation.RequestContext, call: @import("../../system_catalog/server_call.zig").Call) ![]u8 {
            try std.testing.expect(context.setting_admin and context.index_publication_authority);
            try std.testing.expect(call == .relational_index_prepare);
            try self.cut.requireRequest(alloc, call.relational_index_prepare);
            self.calls += 1;
            return self.cut.encode(alloc);
        }
    };
    var source: Source = .{ .cut = cut };
    try std.testing.expectError(error.Forbidden, prepare(&source, reader, a, std.testing.io, .{ .setting_admin = true }, request, plan.after.schema_json));
    try std.testing.expectEqual(@as(usize, 0), source.calls);
    var owned = try prepare(&source, reader, a, std.testing.io, .{ .setting_admin = true, .index_publication_authority = true }, request, plan.after.schema_json);
    defer owned.deinit();
    try std.testing.expectEqual(@as(usize, 1), source.calls);
    try std.testing.expectEqual(@as(usize, 2), fixture.reads);
    try std.testing.expectEqualStrings(b64, owned.request.begin.plan.catalog_before_b64);
    try std.testing.expectEqual(digest, owned.request.begin.plan.owners[0].catalog_digest);
    try std.testing.expect(owned.prepared.candidate.reservation.catalog.next_generation > original.candidate.reservation.catalog.next_generation);
    try std.testing.expectEqual(owned.prepared.head.plan_digest, owned.observation.plan_digest);
    try std.testing.expect(owned.request.begin.plan.before.schema_json.ptr != cut.before.schema_json.ptr);
    const Call = @import("../../system_catalog/server_call.zig").Call;
    var fence: @import("../../system_catalog/command_fence.zig").Fence = .{
        .group = cut.metadata_group_id,
        .backend = .{ .incarnation = cut.table_guard.incarnation, .id = @splat(2), .fence = 3 },
        .command = .{ .sequence = 4, .nonce = @splat(5), .executor = @splat(6) },
        .principal = @splat(7),
        .database = 1,
        .standalone = true,
    };
    const unbound: Call = .{ .relational_index_begin = owned.request };
    _ = try unbound.requireCommandFence(null);
    try std.testing.expectError(error.InvalidCatalogMutation, unbound.withCommandFence(&fence));
    var scoped = try build(reader, a, std.testing.io, .{ .sql_command_fence = &fence }, cut, request, plan.after.schema_json);
    defer scoped.deinit();
    const captured = fence;
    const submit: Call = .{ .relational_index_begin = scoped.request };
    _ = try submit.requireCommandFence(&captured);
    _ = try submit.withCommandFence(&captured);
    fence.command.sequence += 1;
    try std.testing.expectEqualDeep(captured, scoped.request.begin.plan.index_command_fence.?);
    try std.testing.expectError(error.InvalidCatalogMutation, submit.requireCommandFence(&fence));
    try std.testing.expectError(error.InvalidCatalogMutation, submit.withCommandFence(&fence));
    const observe: Call = .{ .relational_index_admission_status = scoped.observation };
    _ = try observe.requireCommandFence(&fence);
    const reads_before = fixture.reads;
    fence.group += 1;
    try std.testing.expectError(error.CatalogGenerationChanged, build(reader, a, std.testing.io, .{ .sql_command_fence = &fence }, cut, request, plan.after.schema_json));
    fence.group = captured.group;
    fence.backend.incarnation[0] ^= 1;
    try std.testing.expectError(error.CatalogGenerationChanged, build(reader, a, std.testing.io, .{ .sql_command_fence = &fence }, cut, request, plan.after.schema_json));
    try std.testing.expectEqual(reads_before, fixture.reads);
    fixture.changed = true;
    try std.testing.expectError(error.GenerationPublicationChanged, build(reader, a, std.testing.io, .{}, cut, request, plan.after.schema_json));
    fixture.changed = false;
    fixture.wrong_owner = true;
    try std.testing.expectError(error.GenerationPublicationChanged, build(reader, a, std.testing.io, .{}, cut, request, plan.after.schema_json));
    fixture.wrong_owner = false;
    fixture.old_decoder = true;
    try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, build(reader, a, std.testing.io, .{}, cut, request, plan.after.schema_json));
    fixture.old_decoder = false;
    var foreign_cut = cut;
    foreign_cut.table_guard.target.namespace = "foreign";
    try std.testing.expectError(error.CatalogGenerationChanged, build(reader, a, std.testing.io, .{}, foreign_cut, request, plan.after.schema_json));
    foreign_cut = cut;
    foreign_cut.authority = .raft;
    var replicated = try build(reader, a, std.testing.io, .{}, foreign_cut, request, plan.after.schema_json);
    defer replicated.deinit();
    for (replicated.request.begin.plan.owners) |owner| try std.testing.expectEqual(local.storage_db_relational_index_publication_progress.Authority.raft, owner.receipt_authority);
}

test "relational index publication plan builder preserves standalone native and temporary ownership" {
    const persistence = local.common_topology_records.RelationPersistence;
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const plan = try publication.testing.plan(arena.allocator());
    const owner: persistence.Owner = .{ .connection_id = @splat(2), .wire_epoch = @splat(3), .execution_instance = @splat(4), .connection_generation = 1, .principal_digest = @splat(5) };
    const Fixture = struct {
        plan: publication.Plan,
        descriptor: persistence.Descriptor,
        calls: usize = 0,

        fn sign(_: *anyopaque, _: std.mem.Allocator, _: persistence.Owner, _: local.common_relation_owner_authority.Scope) ![]u8 {
            return error.UnexpectedPeerRequest;
        }

        fn routed(raw: *anyopaque, alloc: std.mem.Allocator, fence: metadata.CatalogRouteFence, group: u64, table: []const u8, key: []const u8, opts: types.LookupOptions, consistency: local.storage_read_consistency.ReadConsistency) !?reads.LookupResponse {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try fence.validate();
            try std.testing.expect(consistency == .read_index and !opts.route_captured_group);
            try std.testing.expectEqualStrings(self.plan.before.name, table);
            try std.testing.expectEqualStrings("", key);
            try std.testing.expectEqual(self.plan.owners[0].range.group_id, group);
            try std.testing.expectEqual(group, fence.route.group_id);
            try std.testing.expect(fence.route.execution == .native_local);
            try std.testing.expect(self.descriptor.eql(fence.route.execution.native_local));
            if (self.descriptor.owner) |expected| {
                try std.testing.expect(expected.eql(fence.admission_sql_relation_owner.?));
                const minter = fence.admission_relation_minter.?;
                try std.testing.expect(minter.ptr == raw and expected.eql(minter.owner));
            } else {
                try std.testing.expect(fence.admission_sql_relation_owner == null and fence.admission_relation_minter == null);
            }
            try std.testing.expectEqual(self.calls == 0, opts.relational_integrity_catalog);
            self.calls += 1;
            const bytes = if (opts.relational_integrity_catalog)
                try std.json.Stringify.valueAlloc(alloc, .{ .catalog = self.plan.catalog_before_b64, .schema_version = @as(u32, 1), .table_id = "101" }, .{})
            else
                try std.json.Stringify.valueAlloc(alloc, .{ .namespace = fence.route.identity_namespace, .catalog_digest = self.plan.owners[0].catalog_digest, .next_epoch = @as(u64, 7), .catalog_checks_identity_supported = true }, .{});
            return .{ .json = bytes, .version = 0 };
        }
    };
    var fixture: Fixture = .{
        .plan = plan,
        .descriptor = .{ .kind = .temporary, .owner_node_id = 8, .owner_store_id = 9, .generation_instance = @splat(1), .data_generation = 1, .owner = owner },
    };
    const reader: OwnerReads = .{
        .source = .{ .ptr = &fixture, .vtable = &.{ .lookup = undefined, .scan = undefined, .query = undefined, .lookup_group_local_routed = Fixture.routed } },
        .distributed = false,
    };
    const request: publication.PrepareRequest = .{ .guard = plan.table_guard, .index_name = plan.index_name };
    var cut: publication.PrepareCut = .{ .metadata_group_id = 17, .metadata_incarnation = "01010101010101010101010101010101".*, .namespace_id = plan.namespace_id, .table_guard = plan.table_guard, .before = plan.before, .ranges = &.{plan.owners[0].range}, .authority = .native };
    cut.before.sql_persistence = fixture.descriptor;
    var fence = publication.testing.commandFence();
    fence.group = cut.metadata_group_id;
    fence.standalone = true;
    fence.backend.incarnation = cut.table_guard.incarnation;
    const context: operation.RequestContext = .{ .sql_command_fence = &fence, .sql_relation_owner = owner, .sql_relation_owner_minter = .{ .ptr = &fixture, .sign_fn = Fixture.sign, .owner = owner } };
    var denied = context;
    denied.sql_command_fence = null;
    try std.testing.expectError(error.SqlTemporaryRelationNotOwned, build(reader, a, std.testing.io, denied, cut, request, plan.after.schema_json));
    denied = context;
    denied.sql_relation_owner_minter = null;
    try std.testing.expectError(error.SqlTemporaryRelationNotOwned, build(reader, a, std.testing.io, denied, cut, request, plan.after.schema_json));
    denied = context;
    denied.sql_relation_owner_minter.?.owner.connection_generation += 1;
    try std.testing.expectError(error.SqlTemporaryRelationNotOwned, build(reader, a, std.testing.io, denied, cut, request, plan.after.schema_json));
    denied = context;
    denied.sql_relation_owner.?.wire_epoch = @splat(9);
    try std.testing.expectError(error.SqlTemporaryRelationNotOwned, build(reader, a, std.testing.io, denied, cut, request, plan.after.schema_json));
    var unsupported = reader;
    unsupported.source.vtable = &.{ .lookup = undefined, .scan = undefined, .query = undefined };
    try std.testing.expectError(error.CatalogRouteFenceUnsupported, build(unsupported, a, std.testing.io, context, cut, request, plan.after.schema_json));
    try std.testing.expectEqual(0, fixture.calls);

    const retirement_cut: OwnerReads.Cut = .{ .metadata_group_id = cut.metadata_group_id, .metadata_incarnation = cut.metadata_incarnation, .before = cut.before, .ranges = cut.ranges };
    try std.testing.expectError(error.SqlTemporaryRelationNotOwned, reader.retirementCatalog(arena.allocator(), retirement_cut, denied, 1));
    denied = context;
    denied.sql_command_fence = null;
    try std.testing.expectError(error.SqlTemporaryRelationNotOwned, reader.retirementCatalog(arena.allocator(), retirement_cut, denied, 1));
    var stale_cut = retirement_cut;
    stale_cut.metadata_group_id += 1;
    try std.testing.expectError(error.CatalogGenerationChanged, reader.retirementCatalog(arena.allocator(), stale_cut, context, 1));
    stale_cut = retirement_cut;
    stale_cut.metadata_incarnation = null;
    try std.testing.expectError(error.CatalogGenerationChanged, reader.retirementCatalog(arena.allocator(), stale_cut, context, 1));
    stale_cut.metadata_incarnation = @splat('2');
    try std.testing.expectError(error.CatalogGenerationChanged, reader.retirementCatalog(arena.allocator(), stale_cut, context, 1));
    try std.testing.expectEqual(0, fixture.calls);
    const catalog = try reader.retirementCatalog(arena.allocator(), retirement_cut, context, 1);
    var observed: publication.Digest = undefined;
    std.crypto.hash.Blake3.hash(catalog, &observed, .{});
    try std.testing.expectEqual(plan.owners[0].catalog_digest, observed);
    fixture.calls = 0;
    try std.testing.expectError(error.CatalogGenerationChanged, reader.retirementCatalog(arena.allocator(), retirement_cut, context, 2));
    fixture.calls = 0;
    var temporary = try build(reader, a, std.testing.io, context, cut, request, plan.after.schema_json);
    defer temporary.deinit();
    try std.testing.expectEqual(2, fixture.calls);
    fixture.calls = 0;
    fixture.descriptor.kind = .unlogged;
    fixture.descriptor.owner = null;
    cut.before.sql_persistence = fixture.descriptor;
    var unlogged_cut = retirement_cut;
    unlogged_cut.before = cut.before;
    try std.testing.expectEqualSlices(u8, catalog, try reader.retirementCatalog(arena.allocator(), unlogged_cut, .{}, 1));
    try std.testing.expectEqual(1, fixture.calls);
    fixture.calls = 0;
    var unlogged = try build(reader, a, std.testing.io, context, cut, request, plan.after.schema_json);
    defer unlogged.deinit();
    try std.testing.expectEqual(2, fixture.calls);
}

test "relational index publication plan builder pins every range and refuses stale or unowned routes" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const plan = try publication.testing.plan(arena.allocator());
    const request: publication.PrepareRequest = .{ .guard = plan.table_guard, .index_name = plan.index_name };
    const cut: publication.PrepareCut = .{
        .metadata_group_id = 17,
        .metadata_incarnation = "01010101010101010101010101010101".*,
        .namespace_id = plan.namespace_id,
        .table_guard = plan.table_guard,
        .before = plan.before,
        .authority = .raft,
        // Key order intentionally differs from numeric group order.
        .ranges = &.{
            .{ .table_id = 101, .group_id = 301, .range_id = 301, .doc_identity_shard_id = 301, .doc_identity_range_id = 301, .start_key = "", .end_key = "m" },
            .{ .table_id = 101, .group_id = 205, .range_id = 207, .doc_identity_shard_id = 401, .doc_identity_range_id = 405, .start_key = "m" },
        },
    };
    const Fixture = struct {
        plan: publication.Plan,
        deadline: u64,
        cancelled: std.atomic.Value(bool) = .init(false),
        mode: enum { ok, moved, cancel } = .ok,
        calls: usize = 0,
        epoch: ?u64 = null,

        fn routed(raw: *anyopaque, alloc: std.mem.Allocator, fence: metadata.CatalogRouteFence, group: u64, table: []const u8, key: []const u8, opts: types.LookupOptions, consistency: local.storage_read_consistency.ReadConsistency) !?reads.LookupResponse {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try fence.validate();
            try std.testing.expect(consistency == .read_index and opts.route_captured_group);
            try std.testing.expect(reads.PrivateLookup.isCapturedGroupRead(key, opts));
            try std.testing.expectEqual(self.deadline, opts.execution_deadline_ns.?);
            try std.testing.expectEqual(self.deadline, fence.admission_deadline_ns.?);
            try std.testing.expect(fence.admission_cancellation.ptr == opts.cancellation.?.ptr);
            try std.testing.expectEqualStrings("physical:101", table);
            try std.testing.expectEqual(17, fence.metadata_group_id);
            try std.testing.expectEqual(101, fence.table_id);
            try std.testing.expectEqualStrings("01010101010101010101010101010101", &fence.metadata_incarnation.?);
            if (self.epoch) |epoch| try std.testing.expectEqual(epoch, fence.topology_epoch);
            self.epoch = fence.topology_epoch;
            self.calls += 1;
            const second = self.calls == 3;
            try std.testing.expectEqual(@as(u64, if (second) 205 else 301), group);
            try std.testing.expectEqual(group, fence.route.group_id);
            try std.testing.expectEqualStrings(if (second) "m" else "", key);
            try std.testing.expectEqual(@as(u64, if (second) 401 else 301), fence.route.identity_namespace.shard_id);
            try std.testing.expectEqual(@as(u64, if (second) 405 else 301), fence.route.identity_namespace.range_id);
            if (second and self.mode == .moved) return error.TopologyChanged;
            if (self.mode == .cancel) self.cancelled.store(true, .release);
            try std.testing.expectEqual(self.calls == 1, opts.relational_integrity_catalog);
            const bytes = if (opts.relational_integrity_catalog)
                try std.json.Stringify.valueAlloc(alloc, .{ .catalog = self.plan.catalog_before_b64, .schema_version = @as(u32, 1), .table_id = "101" }, .{})
            else
                try std.json.Stringify.valueAlloc(alloc, .{ .namespace = fence.route.identity_namespace, .catalog_digest = self.plan.owners[0].catalog_digest, .next_epoch = @as(u64, 7), .catalog_checks_identity_supported = true }, .{});
            return .{ .json = bytes, .version = 0 };
        }
    };
    var fixture: Fixture = .{ .plan = plan, .deadline = @import("antfly_platform").time.monotonicNs() + 60 * std.time.ns_per_s };
    const reader: OwnerReads = .{
        .source = .{ .ptr = &fixture, .vtable = &.{ .lookup = undefined, .scan = undefined, .query = undefined, .lookup_group_local_routed = Fixture.routed } },
        .distributed = true,
    };
    const context: operation.RequestContext = .{ .deadline_ns = fixture.deadline, .cancellation = .fromAtomic(&fixture.cancelled), .bound_catalog_incarnation = plan.table_guard.incarnation };
    var owned = try build(reader, a, std.testing.io, context, cut, request, plan.after.schema_json);
    defer owned.deinit();
    try std.testing.expectEqual(3, fixture.calls);
    try std.testing.expectEqual(2, owned.request.begin.plan.owners.len);
    try std.testing.expectEqual(405, owned.request.begin.plan.owners[1].namespace.range_id);

    fixture.calls = 0;
    var unbound = cut;
    unbound.metadata_group_id = 0;
    try std.testing.expectError(error.InvalidCatalogRecord, build(reader, a, std.testing.io, context, unbound, request, plan.after.schema_json));
    var unsupported = reader;
    unsupported.source.vtable = &.{ .lookup = undefined, .scan = undefined, .query = undefined };
    try std.testing.expectError(error.CatalogRouteFenceUnsupported, build(unsupported, a, std.testing.io, context, cut, request, plan.after.schema_json));
    var foreign = context;
    foreign.bound_catalog_incarnation = @as([16]u8, @splat(2));
    try std.testing.expectError(error.CatalogGenerationChanged, build(reader, a, std.testing.io, foreign, cut, request, plan.after.schema_json));
    var temporary = cut;
    temporary.before.sql_persistence = .{
        .kind = .temporary,
        .owner_node_id = 8,
        .owner_store_id = 9,
        .generation_instance = @splat(1),
        .data_generation = 1,
        .owner = .{ .connection_id = @splat(2), .wire_epoch = @splat(3), .execution_instance = @splat(4), .connection_generation = 1, .principal_digest = @splat(5) },
    };
    try std.testing.expectError(error.SqlTemporaryRelationNotOwned, build(reader, a, std.testing.io, context, temporary, request, plan.after.schema_json));
    try std.testing.expectEqual(0, fixture.calls);
    fixture.mode = .moved;
    try std.testing.expectError(error.TopologyChanged, build(reader, a, std.testing.io, context, cut, request, plan.after.schema_json));
    try std.testing.expectEqual(3, fixture.calls);
    fixture.calls = 0;
    fixture.mode = .cancel;
    try std.testing.expectError(error.Canceled, build(reader, a, std.testing.io, context, cut, request, plan.after.schema_json));
    try std.testing.expectEqual(1, fixture.calls);
}

test "relational index publication retirement journals only the exact owner and initial generation set" {
    var region = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer region.deinit();
    const a = region.allocator();
    const relations = @import("../../system_catalog/relations.zig");
    const journal = @import("../../system_catalog/catalog_mutations.zig");
    const lifecycle = @import("../../metadata/relational_retirement.zig");
    const plan = try publication.testing.plan(a);
    var current = plan.after;
    current.read_schema_json = "";
    var guard = plan.table_guard;
    guard.owner.schema_version = 2;
    guard.owner.schema_digest = lifecycle.digest(current.schema_json);
    const target = try std.mem.replaceOwned(u8, a, plan.before.schema_json, "\"version\":1", "\"version\":3");
    const target_digest = try @import("../../metadata/restore_staging.zig").runtimeSchemaDigestForTable(a, target);
    const set: [32]u8 = @splat(8);
    const job: lifecycle.Job = .{
        .id = lifecycle.jobIdentity(set, target_digest),
        .source_schema_digest = guard.owner.schema_digest,
        .target_schema_digest = target_digest,
        .generation_set = set,
        .generations = &.{@splat(5)},
        .target_schema_json = target,
        .owners = &.{.{ .range_id = 301, .group_id = 301, .start = "", .end = "" }},
    };
    const reservation: relations.IndexRetirement = .{ .guard = guard, .expected = try relations.tableDigest(current), .job_json = try std.json.Stringify.valueAlloc(a, job, .{}) };
    const intent: relations.Intent = .{ .sql_index_retirement = reservation };
    const prepared: relations.Prepared = .{ .intent_digest = try intent.digest(), .change = .{ .sql_index_retirement = reservation } };
    try std.testing.expect(try prepared.matches(intent));
    const before = try relations.tableDigest(current);
    var reserved = try reservation.reserve(a, current);
    try std.testing.expectEqualStrings(reservation.job_json, reserved.relational_retirement_json);
    reserved.relational_retirement_json = "";
    try std.testing.expectEqual(before, try relations.tableDigest(reserved));
    reserved.table_id += 1;
    try std.testing.expectError(error.CatalogGenerationChanged, reservation.reserve(a, reserved));
    reserved = current;
    reserved.description = "changed predecessor";
    try std.testing.expectError(error.CatalogGenerationChanged, reservation.reserve(a, reserved));
    var command: @import("../../metadata/storage/raft_apply_contract.zig").SystemCatalogCommand = .{
        .expected_revision = 8,
        .mutation = relations.mutation(guard, .alter),
        .sql_relation = prepared,
        .sql_catalog_admission = .{ .request = .{ .nonce = @splat(4), .head = 0 }, .incarnation = guard.incarnation },
    };
    try std.testing.expectError(error.InvalidCatalogMutation, journal.validate(command));
    command.sql_catalog_admission.?.request.command_fence = publication.testing.commandFence();
    try journal.validate(command);
    const observed = try journal.observation(a, command);
    try std.testing.expectEqual(@as(u1, 1), observed.revision_delta);
    const frame = try std.json.Stringify.valueAlloc(a, command, .{});
    const reopened = try std.json.parseFromSliceLeaky(@TypeOf(command), a, frame, .{});
    try journal.validate(reopened);
    try std.testing.expectEqual(observed.digest, (try journal.observation(a, reopened)).digest);
    for (0..5) |case| {
        var changed = job;
        switch (case) {
            0 => changed.phase = .ready,
            1 => changed.drop = true,
            2 => changed.source_schema_digest[0] ^= 1,
            3 => changed.target_schema_digest[0] ^= 1,
            4 => changed.generation_set[0] ^= 1,
            else => unreachable,
        }
        var other = prepared;
        other.change.sql_index_retirement.job_json = try std.json.Stringify.valueAlloc(a, changed, .{});
        try std.testing.expectError(error.InvalidCatalogMutation, other.change.sql_index_retirement.reserve(a, current));
        try std.testing.expect(!try other.matches(intent));
        try std.testing.expectError(error.InvalidCatalogMutation, other.validate());
    }
}
