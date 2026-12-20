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

//! Owner-driven bounded reclamation of the SQL notification journal.
//! The catalog work index survives sender disconnect and process replacement.
const std = @import("std");
const Server = @import("../../http_server.zig").ApiHttpServer;
const locks = @import("../../../system_catalog/lock_authority.zig");
const journal = @import("../../../system_catalog/sql_notifications.zig");
const operation = @import("antfly_local_sources").api_operation;
const Call = @import("../../../system_catalog/server_call.zig").Call;
const A = std.mem.Allocator;
pub const Cursor = struct {
    after: ?[32]u8 = null,
    productive: bool = false,
    pub fn accept(self: *Cursor, work: journal.Work) bool {
        self.after = work.next_after;
        if (work.scope != null) {
            self.productive = true;
            return true;
        }
        if (work.next_after != null) return true;
        const again = self.productive;
        self.productive = false;
        return again;
    }
};
pub fn owns(server: *Server) bool {
    if (server.cfg.prepared_transaction_leadership) |leadership| return leadership.isLocalLeader(server.cfg.prepared_transaction_group_id);
    return server.cfg.deployment_mode == .standalone;
}
pub fn advance(server: *Server, cursor: *Cursor) !bool {
    if (!owns(server)) return false;
    const Source = struct {
        server: *Server,

        pub fn systemCatalog(self: @This(), a: A, context: operation.RequestContext, call: Call) ![]u8 {
            if (call == .sql_lock_mutate and !owns(self.server)) return error.NotLeader;
            return self.server.source.systemCatalog(a, context, call);
        }
    };
    var context: operation.RequestContext = .{ .setting_admin = true, .deadline_ns = @import("antfly_platform").time.monotonicNs() +| 250 * std.time.ns_per_ms };
    if (server.cfg.deployment_mode != .standalone) {
        const leadership = server.cfg.prepared_transaction_leadership orelse return false;
        const capture = leadership.vtable.capture_metadata orelse return false;
        context.metadata_work = capture(leadership.ptr, server.cfg.prepared_transaction_group_id, context) catch |err| switch (err) {
            error.NotLeader => return false,
            else => return err,
        };
    }
    return advanceCatalog(server.alloc, server.embedding_provider_runtime.io, Source{ .server = server }, context, server.cfg.prepared_transaction_group_id, server.cfg.deployment_mode == .standalone, cursor) catch |err| switch (err) {
        error.NotLeader => false,
        else => return err,
    };
}

pub fn advanceCatalog(alloc: A, io: std.Io, source: anytype, context: operation.RequestContext, group: u64, standalone: bool, cursor: *Cursor) !bool {
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    const actor: locks.prepared.Actor = .{ .session_user = .bootstrap, .credential = "" };
    const bytes = try source.systemCatalog(a, context, .{ .sql_lock_read = .{ .incarnation = @splat(0), .standalone = standalone, .actor = actor, .database = 0, .notification_work = .{ .after = cursor.after } } });
    const cut = try std.json.parseFromSliceLeaky(locks.Snapshot, a, bytes, .{});
    if (cut.group != group or cut.standalone != standalone) return error.CatalogGenerationChanged;
    if (!cut.notification_capable) return false;
    const work = cut.notification_work orelse return error.InvalidSqlBackendResponse;
    const scope = work.scope orelse return cursor.accept(work);
    if (scope.group != cut.group or !std.mem.eql(u8, &scope.incarnation, &cut.incarnation)) return error.InvalidSqlBackendResponse;
    var nonce: [16]u8 = undefined;
    try io.randomSecure(&nonce);
    const request: locks.Request = .{ .admission = .{ .head = cut.head, .nonce = nonce }, .incarnation = cut.incarnation, .standalone = cut.standalone, .actor = actor, .database = scope.database, .backend = .{ .incarnation = cut.incarnation, .id = @splat(1), .fence = 1 }, .operation = .{ .notification_gc = .{ .scope = scope, .steps = 4 } } };
    const encoded = try source.systemCatalog(a, context, .{ .sql_lock_mutate = request });
    const outcome = try std.json.parseFromSliceLeaky(locks.outcomes.Outcome, a, encoded, .{});
    _ = try outcome.result();
    return cursor.accept(work);
}

test "SQL notifications maintenance cursors keep productive rounds moving and sleep only after a fully idle round" {
    var cursor: Cursor = .{};
    const scope: journal.Scope = .{ .group = 1, .database = 1, .incarnation = @splat(1) };
    try std.testing.expect(cursor.accept(.{ .scope = scope, .next_after = @splat(2) }));
    try std.testing.expect(cursor.accept(.{}));
    try std.testing.expect(cursor.after == null);
    try std.testing.expect(!cursor.accept(.{}));
    // Multiple pages of pinned scopes make bounded progress, then sleep.
    try std.testing.expect(cursor.accept(.{ .next_after = @splat(3) }));
    try std.testing.expect(cursor.accept(.{ .next_after = @splat(4) }));
    try std.testing.expect(!cursor.accept(.{}));
}
