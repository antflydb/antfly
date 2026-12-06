// SPDX-License-Identifier: Apache-2.0

//! The process fixture mounts the same ordered table delegate as the data
//! runtime. Only catalog discovery and the deterministic crash cuts are local.
const std = @import("std");
const antfly = @import("antfly");
const raft = @import("raft_engine");
const sm = antfly.raft.state_machine;
const table = "docs";
const group = 162;
const a = std.heap.c_allocator;
var catalog_context: u8 = 0;

pub const Cut = enum { projection, document };
pub const Documents = struct {
    storage: antfly.public_api.ProvisionedGroupStorage,
    delegate: antfly.data.runtime.RaftTableApplyStateMachine,
    outcomes: antfly.data.runtime.RaftTableApplyStateMachine.QuePaxaResults,
    fault: *anyopaque,
    visit: *const fn (*anyopaque, Cut) anyerror!void,

    pub fn init(self: *Documents, root: []const u8, raw: *antfly.data.RaftApplyStore, fault: *anyopaque, visit: *const fn (*anyopaque, Cut) anyerror!void) !void {
        self.storage = antfly.public_api.ProvisionedGroupStorage.init(a);
        errdefer self.storage.deinit();
        self.delegate = try antfly.data.runtime.RaftTableApplyStateMachine.init(a, root, catalog(), null);
        errdefer self.delegate.deinit();
        self.outcomes = .{ .table = &self.delegate };
        self.fault = fault;
        self.visit = visit;
        self.delegate.attachProvisionedStorage(&self.storage);
        self.delegate.topology_apply_store = raw;
        try self.delegate.write_source.warmTableGroup(a, group, table);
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
        var writer = (try self.delegate.write_source.leaseCachedGroupWriter(a, group, table)) orelse return error.WriterUnavailable;
        defer writer.deinit(a);
        return writer.db.get(a, "counter");
    }

    fn catalog() antfly.public_api.table_catalog.CatalogSource {
        return .{ .ptr = &catalog_context, .vtable = &.{
            .admin_snapshot = adminSnapshot,
            .free_admin_snapshot = freeAdmin,
            .routing_snapshot = routingSnapshot,
            .linearizable_routing_snapshot = routingSnapshot,
            .free_routing_snapshot = freeRouting,
        } };
    }

    const tables = [_]antfly.metadata.table_manager.TableRecord{.{ .table_id = 8, .name = table, .placement_role = "data" }};
    const ranges = [_]antfly.metadata.table_manager.RangeRecord{.{ .group_id = group, .table_id = 8, .start_key = "", .end_key = null }};

    fn adminSnapshot(_: *anyopaque) !antfly.metadata_api.AdminSnapshot {
        return .{
            .status = .{ .metadata_group_id = 1, .metadata_epoch = 1, .metrics = .{} },
            .tables = @constCast(&tables),
            .ranges = @constCast(&ranges),
            .stores = &.{},
            .placement_intents = &.{},
            .split_transitions = &.{},
            .merge_transitions = &.{},
        };
    }

    fn routingSnapshot(_: *anyopaque, _: ?u64) !antfly.metadata_api.CatalogRoutingSnapshot {
        return .{ .metadata_group_id = 1, .change_token = .{ .metadata_group_id = 1 }, .tables = @constCast(&tables), .ranges = @constCast(&ranges) };
    }

    fn freeAdmin(_: *anyopaque, _: *antfly.metadata_api.AdminSnapshot) void {}
    fn freeRouting(_: *anyopaque, _: *antfly.metadata_api.CatalogRoutingSnapshot) void {}
};
