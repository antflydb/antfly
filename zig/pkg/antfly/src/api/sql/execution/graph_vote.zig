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

//! Live participant admission only. Ordered replay and decided resolution use
//! the immutable stored intent and never perform metadata I/O or refire a VM.
const std = @import("std");
const local = @import("antfly_local_sources");
const graph = @import("../../../system_catalog/graph_preparation.zig");
const catalog = @import("../../table_catalog.zig");
const types = local.storage_db_types;

pub fn require(alloc: std.mem.Allocator, source: catalog.CatalogSource, table: []const u8, request: types.BatchRequest, budget: catalog.RoutingBudget) !void {
    const proof = request.graph_preparation orelse {
        // Preserve the established ordinary atomic graph batch lane. New
        // graph-bearing prepared intents alone require the capability witness.
        if (request.transaction == null and request.trigger_receipts.len == 0) return;
        if (request.graph_writes.len != 0 or request.graph_deletes.len != 0) return error.SqlTriggerCoordinationRequired;
        for (request.transforms) |transform| for (transform.operations) |operation| {
            if (try local.storage_db_transform.graphProjectionPath(operation.path) != null) return error.SqlTriggerCoordinationRequired;
        };
        return;
    };
    try proof.validate();
    if (request.trigger_receipts.len == 0) return error.SqlTriggerCoordinationRequired;
    var region: std.heap.ArenaAllocator = .init(alloc);
    defer region.deinit();
    const selected: graph.Source = .{ .table_id = proof.table_id, .epoch = .{ .incarnation = proof.incarnation, .revision = proof.source_revision }, .schema_digest = proof.schema_digest, .indexes = proof.indexes };
    // This is completed BEFORE acquiring any owner/apply fence. The native
    // vote independently checks the signed body, schema and index generations.
    // The caller and the catalog can borrow different monotonic clocks.
    // Translate the remaining interval, including an already expired request.
    try budget.checkpoint();
    const prepared = try source.graphPreparationRead(region.allocator(), selected, source.deadlineFrom(budget));
    try budget.checkpoint();
    if (prepared.snapshot.graph_intent_protocol < proof.data_protocol or prepared.snapshot.metadata_group_id != proof.metadata_group_id or !std.mem.eql(u8, prepared.snapshot.record.name, table)) return error.CatalogGenerationChanged;
}

test "graph preparation vote preserves ordinary atomic graph batches while new prepared effects fail closed without a witness" {
    const source = catalog.emptyCatalogSource();
    const request: types.BatchRequest = .{ .transforms = &.{.{ .key = "a", .operations = &.{.{ .op = .push, .path = "_edges.g.R", .value_json = "{\"target\":\"b\"}" }} }} };
    try require(std.testing.allocator, source, "docs", request, .{});
    var prepared = request;
    prepared.transaction = .{ .prepare = .{ .txn_id = @splat(1), .topology_epoch = 1 } };
    try std.testing.expectError(error.SqlTriggerCoordinationRequired, require(std.testing.allocator, source, "docs", prepared, .{}));
    prepared.transforms = &.{};
    prepared.graph_writes = &.{.{ .source = "a", .target = "b", .index_name = "g", .edge_type = "R" }};
    try std.testing.expectError(error.SqlTriggerCoordinationRequired, require(std.testing.allocator, source, "docs", prepared, .{}));
}

test "graph preparation vote preserves the request interval across catalog clock epochs" {
    const VoprIo = @import("vopr").vopr_io.VoprIo;
    const second = std.time.ns_per_s;
    var caller = try VoprIo.init(.{ .monotonic_ns = 7 * second });
    defer caller.deinit();
    var owner = try VoprIo.init(.{ .monotonic_ns = 40 * second });
    defer owner.deinit();
    const Fake = struct {
        votes: u32 = 0,
        fn vote(ptr: *anyopaque, _: std.mem.Allocator, _: graph.Source, deadline_ns: ?u64) !graph.Prepared {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.votes += 1;
            try std.testing.expectEqual(@as(?u64, 42 * std.time.ns_per_s), deadline_ns);
            return error.CatalogGenerationChanged;
        }
    };
    var fake: Fake = .{};
    var source = catalog.emptyCatalogSource();
    var callbacks = source.vtable.*;
    callbacks.graph_preparation_read = Fake.vote;
    source.ptr = &fake;
    source.vtable = &callbacks;
    source.io = catalog.RoutingBudget.initIo(null, owner.io()).io;

    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    const receipt = (try local.sql_catalog.trigger_native_admission_tests.configuredAuthorityFixture(arena.allocator())).captured;
    const request: types.BatchRequest = .{
        .graph_preparation = .{
            .metadata_group_id = 1,
            .incarnation = @splat(1),
            .source_revision = 1,
            .table_id = 7,
            .schema_digest = @splat(2),
            .indexes = &.{.{ .name = "g", .digest = @splat(4) }},
        },
        .trigger_receipts = &.{receipt},
    };
    var budget = catalog.RoutingBudget.initIo(9 * second, caller.io());
    try std.testing.expectError(error.CatalogGenerationChanged, require(std.testing.allocator, source, "docs", request, budget));
    budget.deadline_ns = budget.nowNs();
    try std.testing.expectError(error.CatalogRoutingSnapshotTimeout, require(std.testing.allocator, source, "docs", request, budget));
    try std.testing.expectEqual(@as(u32, 1), fake.votes);
}
