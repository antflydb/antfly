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

//! One admission and recovery path for scope and table retirement. A scope
//! has a journaled result. A table step has a receipt for the exact effect.
//! Only the state machine can establish either one.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const A = std.mem.Allocator;
const Context = @import("antfly_local_sources").api_operation.RequestContext;
const transitions = @import("../storage/mod.zig");
const topology = @import("../topology_protocol.zig");
const proof = @import("../catalog_proof_decoder.zig");
const commit = @import("../transition_commit.zig");
const table = @import("table/receipt.zig");
const scope = @import("scope/wire.zig");

pub const Kind = enum { scope, table };

fn observe(
    comptime kind: Kind,
    store: anytype,
    alloc: A,
    group: u64,
    expected: if (kind == .table) table.Request else scope.Query,
) !?[]u8 {
    const bytes = switch (kind) {
        .table => try store.tableRetirementReceiptJson(alloc, group, expected),
        .scope => try store.scopeRetirementObservationJson(alloc, group, expected),
    };
    errdefer alloc.free(bytes);
    const Result = if (kind == .table) table.Observation else scope.Observation;
    var parsed = try record_reader.parseFromSlice(Result, alloc, bytes, .{});
    defer parsed.deinit();
    try parsed.value.requireFor(expected);
    const complete = switch (kind) {
        .table => parsed.value.accepted,
        .scope => parsed.value.outcome != null,
    };
    if (complete) return bytes;
    alloc.free(bytes);
    return null;
}

pub fn submit(comptime kind: Kind, svc: anytype, alloc: A, context: Context, bytes: []const u8) ![]u8 {
    if (!context.schema_validation_authority or !context.setting_admin) return error.Forbidden;
    try context.ensureActive();
    const command: transitions.TransitionCommand = switch (kind) {
        .table => .{ .apply_table_retirement = bytes },
        .scope => .{ .apply_scope_retirement = bytes },
    };
    const minimum = if (kind == .scope or @import("../schema_reader_wire.zig").requiresScopeRetirementAuthority(bytes))
        topology.sql_scope_retirement_version
    else
        topology.table_retirement_public_version;
    const readiness = try svc.ensureTableTopologyProtocolReadyWithContext(context, @max(minimum, proof.envelopeVersion(command)));
    try svc.ensureLinearizableReadWithContext(context);
    svc.lockCatalogMutation();
    var held = true;
    defer if (held) svc.unlockCatalogMutation();
    try svc.validateTableTopologyProtocolReadinessWithContext(context, readiness);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    const group = svc.metadata_group_id;
    const checked = switch (kind) {
        .table => try store.tableRetirementPreflightJson(alloc, group, bytes),
        .scope => try store.scopeRetirementPreflightJson(alloc, group, bytes),
    };
    defer alloc.free(checked);
    const Query = if (kind == .table) table.Request else scope.Query;
    var expected = try record_reader.parseFromSlice(Query, alloc, checked, .{});
    defer expected.deinit();
    if (try observe(kind, store, alloc, group, expected.value)) |prior| return prior;

    const proposal = @import("../service.zig").proposeCatalogWithContext(svc, context, command);
    svc.unlockCatalogMutation();
    held = false;
    // Never retry a possibly admitted command. If the proposal reply or
    // wait was lost, take a fresh read barrier under the original assignment
    // and budget. Even a successful wait must produce the matching receipt.
    try commit.awaitJournal(svc, context, proposal);
    const observed = observe(kind, store, alloc, group, expected.value) catch return error.MetadataMutationOutcomeUnknown;
    return observed orelse error.MetadataMutationOutcomeUnknown;
}

test "catalog retirement resolves only the original applied step after a lost reply" {
    const Server = struct {
        const Self = @This();
        const Mode = enum { retained, wrong_prior, rejected, applied, lost_reply, lost_wait, unavailable, missing, wrong_step };
        const request: table.Request = .{
            .lookup = .{ .group = 41, .table = 7, .id = @splat(2) },
            .effect = .{ .cancellation = 1 },
        };
        metadata_group_id: u64 = 41,
        mode: Mode,
        locked: bool = false,
        submissions: usize = 0,
        barriers: usize = 0,

        pub fn ensureTableTopologyProtocolReadyWithContext(_: *Self, _: Context, floor: u16) !u16 {
            return floor;
        }
        pub fn ensureLinearizableReadWithContext(self: *Self, _: Context) !void {
            if (self.locked) return error.LockHeld;
            self.barriers += 1;
            if (self.barriers > 1 and self.mode == .unavailable) return error.NotLeader;
        }
        pub fn lockCatalogMutation(self: *Self) void {
            std.debug.assert(!self.locked);
            self.locked = true;
        }
        pub fn unlockCatalogMutation(self: *Self) void {
            std.debug.assert(self.locked);
            self.locked = false;
        }
        pub fn validateTableTopologyProtocolReadinessWithContext(_: *Self, _: Context, _: u16) !void {}
        pub fn projectedStore(self: *Self) ?*Self {
            return self;
        }
        pub fn tableRetirementPreflightJson(self: *Self, a: A, _: u64, _: []const u8) ![]u8 {
            try std.testing.expect(self.locked);
            return std.json.Stringify.valueAlloc(a, request, .{});
        }
        pub fn tableRetirementReceiptJson(self: *Self, a: A, group: u64, expected: table.Request) ![]u8 {
            try std.testing.expectEqual(request.lookup.group, group);
            try std.testing.expectEqualDeep(request, expected);
            const prior = self.submissions == 0;
            try std.testing.expectEqual(prior, self.locked);
            const accepted = if (prior) self.mode == .retained or self.mode == .wrong_prior else self.mode != .missing;
            var result: table.Observation = .{
                .request = request,
                .accepted = accepted,
                .head = if (accepted) .{
                    .lookup = request.lookup,
                    .phase = .canceled,
                    .revision = 2,
                    .incarnation = "11111111111111111111111111111111".*,
                    .effects = .{ .digest = @splat(1), .root_table = 7, .survivors = 0, .counters = 0, .views = 0 },
                    .scope = .{ .database = 1, .namespace = 2, .creator = .bootstrap },
                    .participant_count = 1,
                    .range_count = 1,
                    .participants_digest = @splat(4),
                } else null,
            };
            if ((prior and self.mode == .wrong_prior) or (!prior and self.mode == .wrong_step))
                result.request.effect = .{ .cancellation = 2 };
            return std.json.Stringify.valueAlloc(a, result, .{});
        }
        pub fn proposeTransitionCommandWithReceipt(self: *Self, command: transitions.TransitionCommand) anyerror!u64 {
            try std.testing.expect(self.locked and command == .apply_table_retirement);
            self.submissions += 1;
            return switch (self.mode) {
                .rejected => error.NotLeader,
                .lost_reply, .missing, .wrong_step, .unavailable => error.MetadataMutationOutcomeUnknown,
                else => 19,
            };
        }
        pub fn waitForTransitionAppliedWithContext(self: *Self, index: u64, _: Context) !void {
            if (self.locked or index != 19) return error.InvalidReceipt;
            if (self.mode == .lost_wait) return error.DeadlineExceeded;
        }
    };
    const a = std.testing.allocator;
    const context: Context = .{ .schema_validation_authority = true, .setting_admin = true };
    for (std.enums.values(Server.Mode)) |mode| {
        var server: Server = .{ .mode = mode };
        const result = submit(.table, &server, a, context, "{}");
        switch (mode) {
            .retained, .lost_reply, .lost_wait, .applied => {
                const bytes = try result;
                defer a.free(bytes);
                var parsed = try std.json.parseFromSlice(table.Observation, a, bytes, .{});
                defer parsed.deinit();
                try parsed.value.requireFor(Server.request);
                try std.testing.expect(parsed.value.accepted);
            },
            .wrong_prior => try std.testing.expectError(error.InvalidCatalogRecord, result),
            .rejected => try std.testing.expectError(error.NotLeader, result),
            .missing, .wrong_step, .unavailable => try std.testing.expectError(error.MetadataMutationOutcomeUnknown, result),
        }
        try std.testing.expect(!server.locked);
        try std.testing.expectEqual(@as(usize, switch (mode) {
            .retained, .wrong_prior => 0,
            else => 1,
        }), server.submissions);
        try std.testing.expectEqual(@as(usize, switch (mode) {
            .retained, .wrong_prior, .rejected, .applied => 1,
            else => 2,
        }), server.barriers);
    }
}

test "catalog retirement resolves a rejected scope command by nonce and digest" {
    const Store = struct {
        different: bool = false,

        pub fn scopeRetirementObservationJson(self: @This(), a: A, _: u64, expected: scope.Query) ![]u8 {
            var actual = expected;
            if (self.different) actual.digest[0] ^= 1;
            const result: scope.Observation = .{
                .current = null,
                .outcome = .{ .query = actual, .result = .{ .rejected = .SqlDatabaseInUse } },
            };
            return std.json.Stringify.valueAlloc(a, result, .{});
        }
    };
    const a = std.testing.allocator;
    const query: scope.Query = .{
        .lookup = .{ .group = 41, .reference = .{
            .id = @splat(4),
            .digest = @splat(9),
            .database = 7,
            .root = 7,
            .kind = .database,
            .tables = 1,
            .resources = 3,
        } },
        .nonce = @splat(3),
        .digest = @splat(2),
    };
    try std.testing.expectError(error.SequenceAdmissionConflict, observe(.scope, Store{ .different = true }, a, 41, query));
    const prior = (try observe(.scope, Store{}, a, 41, query)) orelse return error.MissingReceipt;
    defer a.free(prior);
    var parsed = try std.json.parseFromSlice(scope.Observation, a, prior, .{});
    defer parsed.deinit();
    try std.testing.expectEqual(.SqlDatabaseInUse, parsed.value.outcome.?.result.rejected);
}
