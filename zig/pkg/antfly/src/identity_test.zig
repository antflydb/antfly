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
const model = @import("usermgr/identity_state.zig");
const Directory = model.Directory;
const Catalog = model.Catalog;
const Writer = model.Writer;
const S = []const u8;
const TestTx = struct {
    a: std.mem.Allocator,
    roster_reads: usize = 0,
    items: std.StringHashMapUnmanaged(S) = .empty,
    pub fn get(self: *TestTx, k: S) !S {
        if (std.mem.indexOf(u8, k, ":roster:") != null) self.roster_reads += 1;
        return self.items.get(k) orelse error.NotFound;
    }
    pub fn put(self: *TestTx, k: S, v: S) !void {
        try self.items.put(self.a, k, v);
    }
    pub fn delete(self: *TestTx, k: S) !void {
        _ = self.items.remove(k);
    }
    pub fn openCursor(self: *TestTx) !Cursor {
        return .{ .tx = self };
    }
    const Cursor = struct {
        tx: *TestTx,
        last: ?S = null,
        const Row = struct { key: S };
        pub fn close(_: Cursor) void {}
        pub fn setKeysOnly(_: Cursor) void {}
        pub fn seekAtOrAfter(c: *Cursor, start: S) !?Row {
            var best: ?S = null;
            var it = c.tx.items.keyIterator();
            while (it.next()) |ptr| {
                if (std.mem.order(u8, ptr.*, start) == .lt or (c.last != null and std.mem.eql(u8, c.last.?, ptr.*))) continue;
                if (best == null or std.mem.order(u8, ptr.*, best.?) == .lt) best = ptr.*;
            }
            c.last = best;
            return .{ .key = best orelse return null };
        }
        pub fn next(c: *Cursor) !?Row {
            return c.seekAtOrAfter(c.last orelse return null);
        }
    };
};

test "scoped provisioning is immutable, conditional and replay safe" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const w = Writer{ .authority = "a", .source = .scim, .token_sha256 = "0", .actions = &.{ "identity.read", "identity.provision" } };
    var tx = TestTx{ .a = a };
    const dir = Directory{ .directory = "abcdef0123456789abcdef0123456789", .issuer = "realm", .services = &.{w} };
    var state = try Catalog(TestTx).init(a, &tx, dir);
    const raw =
        \\{"operation_id":"abcdef0123456789abcdef0123456789","expected_revision":"0","change":{"op":"put_user","identity":{"issuer":"realm","subject":"sub"},"user_name":"u","active":true}}
    ;
    const parse = struct {
        fn date(_: S) ?i64 {
            return null;
        }
    }.date;
    try std.testing.expect((try state.apply(w, raw, 1, parse)).changed);
    state = try Catalog(TestTx).init(a, &tx, dir);
    try std.testing.expect(!(try state.apply(w, raw, 2, parse)).changed);
    const res = try state.resolve(.{ .issuer = "realm", .subject = "sub" }, null, 2);
    _ = try res.json(a);
    try std.testing.expectEqual(@as(u64, 1), try state.effectiveRevision(res.user.id));
    _ = try state.list(w, .{ .kind = .users });
    _ = try state.list(w, .{ .kind = .groups });
    try std.testing.expectError(error.Missing, state.resolve(.{ .issuer = "other", .subject = "sub" }, null, 2));
}

const first = "11111111111111111111111111111111";
const second = "22222222222222222222222222222222";

test "directories reject duplicate credentials, IDs and ambiguous verifiers" {
    const oauth = @import("api/oauth.zig");
    const store = @import("api/identity_store.zig");
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const w = Writer{ .authority = first, .source = .scim, .token_sha256 = first ++ first, .actions = &.{"identity.read"} };
    var other = w;
    other.token_sha256 = second ++ second;
    const one = Directory{ .directory = first, .issuer = "realm", .services = &.{w} };
    var two = Directory{ .directory = second, .issuer = "realm", .services = &.{w} };
    try std.testing.expectError(error.InvalidConfig, model.Config.parse(a, try model.encode(a, [_]Directory{ one, two })));
    two.services = &.{other};
    const cfg = try model.Config.parse(a, try model.encode(a, [_]Directory{ one, two }));
    two.directory = first;
    try std.testing.expectError(error.InvalidConfig, model.Config.parse(a, try model.encode(a, [_]Directory{ one, two })));
    const fetch = struct {
        fn get(_: std.mem.Allocator, _: std.Io, _: S, _: ?S) anyerror!S {
            return error.Unexpected;
        }
    }.get;
    const v1 = oauth.Config{ .issuer = "https://first.example", .audience = "db", .managed_directory = first, .jwks_file = "/first", .mappings = &.{.{ .group = "staff", .role = "role:viewer" }} };
    var v2 = v1;
    v2.managed_directory = second;
    v2.issuer = "https://second.example";
    const v = try oauth.Verifier.parse(a, std.testing.io, try model.encode(a, [_]oauth.Config{ v1, v2 }), fetch);
    try store.validate(v, cfg);
    try std.testing.expectError(error.InvalidConfig, store.validate(v, try model.Config.parse(a, try model.encode(a, one))));
    try std.testing.expectError(error.InvalidConfig, oauth.Verifier.parse(a, std.testing.io, try model.encode(a, [_]oauth.Config{ v1, v1 }), fetch));
    const enc = std.base64.url_safe_no_pad.Encoder;
    const claims = try model.encode(a, .{ .antfly_directory = second });
    const token = try std.mem.concat(a, u8, &.{ "head.", enc.encode(try a.alloc(u8, enc.calcSize(claims.len)), claims), ".sig" });
    const selected = try v.select(a, token);
    try std.testing.expectEqualStrings(v2.issuer, selected.config.issuer);
    try std.testing.expect(selected.cache != v.cache);
    _ = selected.cache.accepted.fetchAdd(1, .monotonic);
    try std.testing.expectEqual(@as(u64, 1), v.count("accepted"));
}

test "credential expiry collection is bounded, isolated and keeps the scope" {
    const ledger = @import("usermgr/identity_credentials.zig");
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tx = TestTx{ .a = a };
    const scope = "scope:0000000000000000000000000000000000000000000000000000000000000000";
    const dir = Directory{ .directory = first, .issuer = "realm", .services = &.{} };
    const init = try model.encode(a, .{ .entries = .{.{ .key = scope, .expected_version = "", .version = first, .sealed = first ++ first }} });
    _ = try ledger.update(a, &tx, dir, init, 1);
    try std.testing.expectError(error.Conflict, ledger.update(a, &tx, dir, init, 1));
    for (0..129) |i| {
        const key = try std.mem.concat(a, u8, &.{ "assertion:", try model.digest(a, try model.decimal(a, i)) });
        const data = try model.encode(a, .{ .entries = .{.{ .key = key, .expected_version = "", .version = second, .sealed = second ++ second, .expires_unix = 5 }} });
        _ = try ledger.update(a, &tx, dir, data, 1);
        try std.testing.expect(std.mem.indexOf(u8, try ledger.read(a, &tx, dir, key, 5), second) == null);
    }
    const collect = "{\"collect\":true}";
    for ([_]usize{ 128, 1, 0 }) |n| {
        const result = try ledger.update(a, &tx, dir, collect, 5);
        try std.testing.expectEqualStrings(try model.encode(a, .{ .removed = n }), result.body);
    }
    try std.testing.expectEqual(@as(usize, 1), tx.items.count());
    try std.testing.expect(std.mem.indexOf(u8, try ledger.read(a, &tx, dir, scope, 77), first) != null);
}

test "offboarding never reads rosters, reactivation cannot revive stale contributions and cleanup respects reprovisioning" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tx = TestTx{ .a = a };
    const w = Writer{ .authority = first, .source = .scim, .token_sha256 = first ++ first, .actions = &.{ "identity.read", "identity.provision" } };
    const dir = Directory{ .directory = first, .issuer = "realm", .services = &.{w} };
    const State = Catalog(TestTx);
    var state = try State.init(a, &tx, dir);
    const run = struct {
        fn date(_: S) ?i64 {
            return null;
        }
        fn apply(st: *State, writer: Writer, change: anytype) !S {
            const rev = try model.decimal(st.a, st.meta.revision);
            const op = (try model.digest(st.a, rev))[0..32];
            const req = try model.encode(st.a, .{ .operation_id = op, .expected_revision = rev, .change = change });
            const res = try st.apply(writer, req, 1, date);
            return (try model.decode(struct { id: S, revision: S }, st.a, res.body)).id;
        }
    }.apply;
    const uid = try run(&state, w, .{ .op = "put_user", .identity = .{ .issuer = "realm", .subject = "s" }, .user_name = "u", .active = true });
    var gid: S = "";
    for (0..130) |i| {
        gid = try run(&state, w, .{ .op = "put_group", .external_id = try model.decimal(a, i), .display_name = "group", .members = .{uid} });
    }
    tx.roster_reads = 0;
    _ = try run(&state, w, .{ .op = "deactivate_user", .id = uid });
    try std.testing.expectEqual(@as(usize, 0), tx.roster_reads);
    try std.testing.expectError(error.Missing, state.effectiveRevision(uid));
    _ = try run(&state, w, .{ .op = "activate_user", .id = uid });
    try std.testing.expectEqual(@as(usize, 0), (try state.resolve(null, uid, 1)).groups.len);
    const groups = try state.list(w, .{ .kind = .groups, .limit = 200 });
    try std.testing.expect(std.mem.indexOf(u8, groups, uid) == null);
    _ = try run(&state, w, .{ .op = "put_group", .external_id = "129", .display_name = "group", .members = .{uid}, .id = gid });
    const rev = state.meta.revision;
    for (0..17) |_| {
        state = try State.init(a, &tx, dir);
        tx.roster_reads = 0;
        try std.testing.expect((try state.collect()).changed);
        try std.testing.expect(tx.roster_reads <= 8);
    }
    try std.testing.expect(!(try state.collect()).changed);
    try std.testing.expectEqual(rev, state.meta.revision);
    const active = try state.resolve(null, uid, 1);
    try std.testing.expectEqual(@as(usize, 1), active.groups.len);
    try std.testing.expectEqualStrings(gid, active.groups[0]);
    const page = try state.list(w, .{ .kind = .groups, .resource_id = gid });
    try std.testing.expect(std.mem.indexOf(u8, page, uid) != null);
}
