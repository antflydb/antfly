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

//! SQL DDL whose reducer stores the admission nonce and bound command digest.
//! Each handler supplies its decoder readiness, prepared command and exact
//! outcome lookup. Locks and prepared transactions have their own admission
//! protocols, and use the same journal observation after submission.
const std = @import("std");
const service = @import("../metadata/service.zig");
pub const Command = @import("../metadata/storage/apply_store.zig").SystemCatalogCommand;
const completion = @import("../metadata/transition_commit.zig");
const domain = @import("antfly_local_sources").system_catalog_domain;
const Context = @import("antfly_local_sources").api_operation.RequestContext;
const Outcome = @import("sequence_outcomes.zig").Outcome;

pub fn submit(
    svc: anytype,
    alloc: std.mem.Allocator,
    context: Context,
    readiness: anytype,
    comptime preflight: Preflight,
    command: Command,
    observation: anytype,
    comptime lookup: anytype,
) ![]u8 {
    if (!context.setting_admin) return error.Forbidden;
    try context.ensureActive();
    try service.ensureCatalogMutationRead(svc, context);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;

    const bytes = switch (try prepare(store, alloc, svc.metadata_group_id, preflight, command, observation, lookup)) {
        .retained => |prior| return prior,
        .command => |bytes| bytes,
    };
    defer alloc.free(bytes);
    try context.ensureActive();
    svc.lockCatalogMutation();
    var locked = true;
    defer if (locked) svc.unlockCatalogMutation();
    try svc.validateTableTopologyProtocolReadinessWithContext(context, readiness);
    if (preflight == .catalog) try preflightPublicationEnrollment(store, alloc, svc.metadata_group_id, command);
    try context.ensureActive();
    const proposal = service.proposeJournaledCatalogWithContext(svc, context, .{ .apply_system_catalog = bytes });
    svc.unlockCatalogMutation();
    locked = false;
    return completion.journalResult(svc, context, proposal, store, alloc, observation, lookup);
}

pub const Preflight = enum { catalog, semantic };
pub const Prepared = union(enum) {
    retained: []u8,
    command: []u8,
};

/// Both alternatives transfer ownership to the caller. Hosts must recheck
/// publication enrollment under their admission lock before committing a
/// catalog command. A retained outcome never needs another proposal.
pub fn prepare(
    store: anytype,
    alloc: std.mem.Allocator,
    group: u64,
    comptime preflight: Preflight,
    command: Command,
    observation: anytype,
    comptime lookup: anytype,
) !Prepared {
    // Check the nonce and digest before preparing against today's catalog.
    // A later drop or rename cannot invalidate a retained result or allow a
    // different command to reuse that nonce. Transfer the owned result as-is.
    const previous = try lookup(store, alloc, group, observation);
    if (!std.mem.eql(u8, previous, "null")) return .{ .retained = previous };
    alloc.free(previous);

    if (preflight == .semantic) {
        if (store.prepareSystemCatalogResult(alloc, group, command)) |preview| {
            alloc.free(preview);
        } else |err| {
            // Semantic failures are journaled by the reducer. Admission and
            // storage errors have no outcome and must stop before proposal.
            if (Outcome.fromError(err) == null) return err;
        }
    }
    const bytes = try std.json.Stringify.valueAlloc(alloc, command, .{});
    errdefer alloc.free(bytes);
    if (bytes.len > domain.max_command_bytes) return error.CatalogCommandTooLarge;
    return .{ .command = bytes };
}

pub fn preflightPublicationEnrollment(store: anytype, alloc: std.mem.Allocator, group: u64, command: Command) !void {
    if (command.sql_publication_ddl == null) return;
    const preview = store.prepareSystemCatalogResult(alloc, group, command) catch |err| switch (err) {
        // The reducer retains the nonce outcome for a stale catalog cut.
        error.CatalogGenerationChanged => return,
        else => return err,
    };
    alloc.free(preview);
}

test "catalog journal recovers SQL DDL before preview and preserves a bound semantic rejection" {
    const Backend = struct {
        const Self = @This();
        const Transition = @import("../metadata/storage/mod.zig").TransitionCommand;
        metadata_group_id: u64 = 1,
        applied: ?u64 = null,
        reads: usize = 0,
        previews: usize = 0,
        proposals: usize = 0,
        locked: bool = false,
        fail_preview: bool = false,

        pub fn ensureLinearizableReadWithContext(self: *Self, _: Context) !void {
            try std.testing.expect(!self.locked);
            self.reads += 1;
        }
        pub fn projectedStore(self: *Self) ?*Self {
            return self;
        }
        pub fn prepareSystemCatalogResult(self: *Self, _: std.mem.Allocator, _: u64, _: Command) ![]u8 {
            self.previews += 1;
            return if (self.fail_preview) error.ReadUnavailable else error.SqlDuplicateExtension;
        }
        pub fn lockCatalogMutation(self: *Self) void {
            std.debug.assert(!self.locked);
            self.locked = true;
        }
        pub fn unlockCatalogMutation(self: *Self) void {
            std.debug.assert(self.locked);
            self.locked = false;
        }
        pub fn validateTableTopologyProtocolReadinessWithContext(self: *Self, _: Context, _: u16) !void {
            try std.testing.expect(self.locked);
        }
        pub fn proposeTransitionCommandWithReceipt(self: *Self, command: Transition) anyerror!u64 {
            try std.testing.expect(self.locked and command == .apply_system_catalog);
            self.proposals += 1;
            self.applied = 7;
            return error.MetadataMutationOutcomeUnknown;
        }
        pub fn waitForTransitionAppliedWithContext(_: *Self, _: u64, _: Context) !void {
            return error.UnexpectedWait;
        }
        fn outcome(self: *Self, a: std.mem.Allocator, group: u64, digest: u64) ![]u8 {
            try std.testing.expect(!self.locked);
            try std.testing.expectEqual(self.metadata_group_id, group);
            const prior = self.applied orelse return a.dupe(u8, "null");
            if (digest != prior) return error.SequenceAdmissionConflict;
            return a.dupe(u8, "rejected");
        }
        fn run(self: *Self, digest: u64) ![]u8 {
            return submit(self, std.testing.allocator, .{ .setting_admin = true }, @as(u16, 3), .semantic, .{
                .expected_revision = 0,
                .mutation = .{ .kind = .extension, .action = .create, .database = "db", .name = "sample" },
            }, digest, outcome);
        }
    };

    var backend: Backend = .{};
    const result = try backend.run(7);
    defer std.testing.allocator.free(result);
    try std.testing.expectEqualStrings("rejected", result);
    try std.testing.expectEqual(2, backend.reads);
    backend.fail_preview = true;
    const replay = try backend.run(7);
    defer std.testing.allocator.free(replay);
    try std.testing.expectEqualStrings(result, replay);
    try std.testing.expectError(error.SequenceAdmissionConflict, backend.run(8));
    try std.testing.expectEqual(1, backend.previews);
    try std.testing.expectEqual(1, backend.proposals);
    try std.testing.expect(!backend.locked);

    var unavailable: Backend = .{ .fail_preview = true };
    try std.testing.expectError(error.ReadUnavailable, unavailable.run(7));
    try std.testing.expectEqual(0, unavailable.proposals);
}
