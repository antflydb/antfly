// SPDX-License-Identifier: Apache-2.0

//! The process fixture mounts the same ordered table delegate as the data
//! runtime. Only catalog discovery and the deterministic crash cuts are local.
const std = @import("std");
const antfly = @import("antfly");
const raft = @import("raft_engine");
const sm = antfly.raft.state_machine;
const a = std.heap.c_allocator;
pub const fixture_incarnation: antfly.metadata_api.MetadataClusterIncarnation = "11111111111111111111111111111111".*;
pub const Cut = enum { projection, document };

pub fn parseBatch(body: []const u8) !antfly.public_api.batch.OwnedBatchRequest {
    var parsed = try antfly.public_api.batch.parseBatchRequest(a, body);
    errdefer parsed.deinit(a);
    if (parsed.expected_versions.len != 0 or parsed.req.graph_writes.len != 0 or parsed.req.graph_deletes.len != 0)
        return error.UnsupportedTableCommand;
    return parsed;
}

pub fn runBatchStream(
    io: std.Io,
    endpoint: anytype,
    table: []const u8,
    clients: usize,
    count: usize,
    input: *std.Io.Reader,
    out: *std.Io.Writer,
) !void {
    if (clients == 0 or clients > 64 or count < clients or count > 1024) return error.InvalidBatchStreamSize;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const alloc = arena.allocator();
    const table_name = try alloc.dupe(u8, table);
    const bodies = try alloc.alloc([]const u8, count);
    for (bodies) |*body| body.* = try alloc.dupe(u8, try input.takeDelimiter('\n') orelse return error.EndOfStream);

    const Sample = struct { ns: u64, failure: ?[]const u8 = null };
    const samples = try alloc.alloc(Sample, count);
    const Run = struct {
        io: std.Io,
        target: @TypeOf(endpoint),
        table: []const u8,
        start: std.Io.Event = .unset,
        bodies: []const []const u8,
        samples: []Sample,

        fn drive(self: *@This(), lane: usize, client_count: usize) std.Io.Cancelable!void {
            try self.start.wait(self.io);
            var index = lane;
            while (index < self.bodies.len) : (index += client_count) {
                const began = std.Io.Clock.awake.now(self.io);
                const failure: ?[]const u8 = if (self.target.writeNativeBatch(self.table, self.bodies[index])) |_| null else |err| @errorName(err);
                self.samples[index] = .{ .ns = @intCast(began.durationTo(std.Io.Clock.awake.now(self.io)).nanoseconds), .failure = failure };
            }
        }
    };
    var run = Run{ .io = io, .target = endpoint, .table = table_name, .bodies = bodies, .samples = samples };
    var tasks: std.Io.Group = .init;
    defer tasks.cancel(io);
    for (0..clients) |lane| try tasks.concurrent(io, Run.drive, .{ &run, lane, clients });
    const began = std.Io.Clock.awake.now(io);
    run.start.set(io);
    try tasks.await(io);
    const wall_ns: u64 = @intCast(began.durationTo(std.Io.Clock.awake.now(io)).nanoseconds);
    try std.json.Stringify.value(.{ .wall_ns = wall_ns, .samples = samples }, .{}, out);
    try out.writeByte('\n');
}

pub const Documents = struct {
    catalog_replaced: std.atomic.Value(bool),
    partitioned: bool,
    group: u64,
    table: []const u8,
    storage: antfly.public_api.ProvisionedGroupStorage,
    delegate: antfly.data.runtime.RaftTableApplyStateMachine,
    outcomes: antfly.data.runtime.RaftTableApplyStateMachine.QuePaxaResults,
    fault: *anyopaque,
    visit: *const fn (*anyopaque, Cut) anyerror!void,

    pub fn init(self: *Documents, root: []const u8, group: u64, partitioned: bool, raw: *antfly.data.ApplyStore, fault: *anyopaque, visit: *const fn (*anyopaque, Cut) anyerror!void) !void {
        self.catalog_replaced = .init(false);
        self.partitioned = partitioned;
        self.group = group;
        self.table = switch (group) {
            162 => "docs",
            163 => "ledger",
            else => return error.UnknownGroup,
        };
        self.storage = antfly.public_api.ProvisionedGroupStorage.init(a);
        errdefer self.storage.deinit();
        self.delegate = try antfly.data.runtime.RaftTableApplyStateMachine.init(a, root, self.catalog(), null);
        errdefer self.delegate.deinit();
        self.outcomes = .{ .table = &self.delegate };
        self.fault = fault;
        self.visit = visit;
        self.delegate.attachProvisionedStorage(&self.storage);
        self.delegate.topology_apply_store = raw;
        try self.delegate.write_source.warmTableGroup(a, group, self.table);
    }

    pub fn deinit(self: *Documents) void {
        self.outcomes.deinit();
        self.delegate.deinit();
        self.storage.deinit();
    }

    pub fn machine(self: *Documents) raft.runtime.storage_iface.StateMachine {
        return .{ .ptr = self, .vtable = &.{ .apply_ready = applyReady } };
    }

    fn applyReady(ptr: *anyopaque, id: u64, snapshot: ?raft.core.types.Snapshot, entries: []const raft.core.Entry, reads: []const raft.core.ReadState) !void {
        const self: *Documents = @ptrCast(@alignCast(ptr));
        try self.visit(self.fault, .projection);
        try self.delegate.stateMachine().applyReady(id, snapshot, entries, reads);
        try self.visit(self.fault, .document);
    }

    pub fn row(self: *Documents) !?[]u8 {
        return self.rowByKey("counter");
    }

    pub fn rowByKey(self: *Documents, key: []const u8) !?[]u8 {
        var writer = (try self.delegate.write_source.leaseCachedGroupWriter(a, self.group, self.table)) orelse return error.WriterUnavailable;
        defer writer.deinit(a);
        return writer.db.get(a, key);
    }

    pub fn documentVersion(self: *Documents) !?u64 {
        var writer = (try self.delegate.write_source.leaseCachedGroupWriter(a, self.group, self.table)) orelse return error.WriterUnavailable;
        defer writer.deinit(a);
        var record = (try writer.db.lookup(a, "counter", .{ .include_primary_digest = true })) orelse return null;
        defer record.deinit(a);
        return record.version;
    }

    /// Copy a single ordinary transaction's durable recovery inputs while the
    /// caller holds the peer's quorum-validated application snapshot.
    pub fn transaction(self: *Documents, id: [16]u8) ![]u8 {
        var writer = (try self.delegate.write_source.leaseCachedGroupWriter(a, self.group, self.table)) orelse return error.WriterUnavailable;
        defer writer.deinit(a);
        const records = try writer.db.core.listTransactions(a);
        defer a.free(records);
        for (records) |record| {
            if (!std.mem.eql(u8, &record.txn_id, &id)) continue;
            if (record.external_decision_owner != null or !record.coordinator_known) return error.UnknownDecisionOwner;
            const pending = try writer.db.getUnresolvedTransactionParticipants(a, id);
            defer {
                for (pending) |participant| a.free(participant);
                a.free(pending);
            }
            return std.json.Stringify.valueAlloc(a, .{
                .coordinator = record.coordinator,
                .status = record.status,
                .commit_version = record.commit_version,
                .unresolved = pending,
            }, .{});
        }
        return error.TxnNotFound;
    }

    fn catalog(self: *Documents) antfly.public_api.table_catalog.CatalogSource {
        return .{ .ptr = self, .vtable = &.{
            .admin_snapshot = adminSnapshot,
            .free_admin_snapshot = freeAdmin,
            .routing_snapshot = routingSnapshot,
            .linearizable_routing_snapshot = routingSnapshot,
            .free_routing_snapshot = freeRouting,
        } };
    }

    const tables = [_]antfly.metadata.table_manager.TableRecord{ .{ .table_id = 8, .name = "docs", .placement_role = "data" }, .{ .table_id = 9, .name = "ledger", .placement_role = "data" } };
    const ranges = [_]antfly.metadata.table_manager.RangeRecord{ .{ .group_id = 162, .table_id = 8, .start_key = "", .end_key = null }, .{ .group_id = 163, .table_id = 9, .start_key = "", .end_key = null } };

    const partitioned_ranges = [_]antfly.metadata.table_manager.RangeRecord{
        .{ .group_id = 162, .table_id = 8, .start_key = "", .end_key = "m" },
        .{ .group_id = 164, .table_id = 8, .start_key = "m", .end_key = null },
        ranges[1],
    };

    fn catalogRanges(self: *Documents) []antfly.metadata.table_manager.RangeRecord {
        return if (self.partitioned) @constCast(&partitioned_ranges) else @constCast(&ranges);
    }

    fn catalogIncarnation(self: *Documents) antfly.metadata_api.MetadataClusterIncarnation {
        return if (self.catalog_replaced.load(.acquire)) "22222222222222222222222222222222".* else fixture_incarnation;
    }

    fn adminSnapshot(ptr: *anyopaque) !antfly.metadata_api.AdminSnapshot {
        const self: *Documents = @ptrCast(@alignCast(ptr));
        return .{
            .status = .{ .metadata_group_id = 1, .metadata_epoch = 1, .metadata_incarnation = self.catalogIncarnation(), .metrics = .{} },
            .tables = @constCast(&tables),
            .ranges = self.catalogRanges(),
            .stores = &.{},
            .placement_intents = &.{},
            .split_transitions = &.{},
            .merge_transitions = &.{},
        };
    }

    fn routingSnapshot(ptr: *anyopaque, _: ?u64) !antfly.metadata_api.CatalogRoutingSnapshot {
        const self: *Documents = @ptrCast(@alignCast(ptr));
        const identity = self.catalogIncarnation();
        return .{ .metadata_group_id = 1, .metadata_incarnation = identity, .change_token = .{ .metadata_group_id = 1, .metadata_incarnation = identity }, .tables = @constCast(&tables), .ranges = self.catalogRanges() };
    }

    fn freeAdmin(_: *anyopaque, _: *antfly.metadata_api.AdminSnapshot) void {}
    fn freeRouting(_: *anyopaque, _: *antfly.metadata_api.CatalogRoutingSnapshot) void {}
};
