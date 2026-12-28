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
    advances: usize = 0,
    segment_reads: usize = 0,
    roster_reads: usize = 0,
    group_reads: usize = 0,
    items: std.StringHashMapUnmanaged(S) = .empty,
    pub fn get(self: *TestTx, k: S) !S {
        if (std.mem.indexOf(u8, k, ":roster-part:") != null) self.segment_reads += 1;
        if (std.mem.indexOf(u8, k, ":roster:") != null) self.roster_reads += 1;
        if (std.mem.indexOf(u8, k, ":group:") != null or std.mem.indexOf(u8, k, ":group-policy:") != null) self.group_reads += 1;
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
        const Row = struct { key: S, value: S };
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
            return .{ .key = best orelse return null, .value = c.tx.items.get(best.?).? };
        }
        pub fn next(c: *Cursor) !?Row {
            c.tx.advances += 1;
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

test "a writer that expires waiting for the catalog cannot publish or replay" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tx = TestTx{ .a = a };
    const credential = Writer{ .authority = first, .source = .scim, .token_sha256 = try model.digest(a, second), .expires_unix = 10, .actions = &.{"identity.provision"} };
    const dir = Directory{ .directory = first, .issuer = "realm", .services = &.{credential} };
    const admitted = try dir.authenticate("Bearer " ++ second, 9);
    var state = try Catalog(TestTx).init(a, &tx, dir);
    const command = try model.encode(a, .{ .operation_id = first, .expected_revision = "0", .change = .{ .op = "put_user", .identity = .{ .issuer = "realm", .subject = "s" }, .user_name = "u", .active = true } });
    const parse = struct {
        fn date(_: S) ?i64 {
            return null;
        }
    }.date;
    try std.testing.expectError(error.Unauthorized, state.apply(admitted, command, 10, parse));
    try std.testing.expectEqual(0, tx.items.count());
    try std.testing.expect((try state.apply(admitted, command, 9, parse)).changed);
    try std.testing.expectError(error.Unauthorized, state.apply(admitted, command, 11, parse));
}

test "directories reject duplicate credentials, IDs and ambiguous verifiers" {
    const Spec = model.DirectoryConfig;
    const oauth = @import("api/oauth.zig");
    const store = @import("api/identity_store.zig");
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const w = model.WriterConfig{ .authority = first, .source = .scim, .token_sha256 = first ++ first, .actions = &.{"identity.read"}, .allowed_roles = &.{ first, second } };
    var other = w;
    other.token_sha256 = second ++ second;
    const one = Spec{ .directory = first, .issuer = "realm", .services = &.{w} };
    var two = Spec{ .directory = second, .issuer = "realm", .services = &.{w} };
    try std.testing.expectError(error.InvalidConfig, model.Config.parse(a, try model.encode(a, [_]Spec{ one, two })));
    var services = [_]model.WriterConfig{other};
    two.services = &services;
    const cfg = try model.Config.parse(a, try model.encode(a, [_]Spec{ one, two }));
    const compiled = cfg.lookup(first).?.services[0];
    try std.testing.expect(compiled.allowed_roles.index.contains(second));
    services[0].allowed_roles = &.{ first, first };
    try std.testing.expectError(error.Invalid, model.Config.parse(a, try model.encode(a, two)));
    services[0].allowed_roles = &.{"invalid"};
    try std.testing.expectError(error.Invalid, model.Config.parse(a, try model.encode(a, two)));
    services[0].allowed_roles = &.{};
    two.directory = first;
    try std.testing.expectError(error.InvalidConfig, model.Config.parse(a, try model.encode(a, [_]Spec{ one, two })));
    const fetch = struct {
        fn get(_: std.mem.Allocator, _: std.Io, _: S, _: ?S, _: oauth.JwksTls) anyerror!S {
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

const identityCommand = struct {
    fn date(value: S) ?i64 {
        return if (model.eq(value, "deadline")) 20 else null;
    }
    fn apply(st: *Catalog(TestTx), writer: Writer, change: anytype) !S {
        const rev = try model.decimal(st.a, st.meta.revision);
        const op = (try model.digest(st.a, rev))[0..32];
        const req = try model.encode(st.a, .{ .operation_id = op, .expected_revision = rev, .change = change });
        const res = try st.apply(writer, req, 1, date);
        return (try model.decode(struct { id: S, revision: S }, st.a, res.body)).id;
    }
}.apply;

test "staged rosters publish once and abandon interrupted batches" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tx = TestTx{ .a = a };
    const w = Writer{ .authority = first, .source = .scim, .token_sha256 = first ++ first, .actions = &.{ "identity.read", "identity.provision", "identity.revoke" } };
    const dir = Directory{ .directory = first, .issuer = "realm", .services = &.{w} };
    const State = Catalog(TestTx);
    var state = try State.init(a, &tx, dir);
    const gid = try identityCommand(&state, w, .{ .op = "put_group", .external_id = "staff", .display_name = "Staff", .members = &[_]S{} });
    var ids: [1600]S = undefined;
    for (&ids, 0..) |*uid, i| {
        uid.* = (try model.digest(a, try model.decimal(a, i)))[0..32];
        const key = try std.mem.concat(a, u8, &.{ state.root, "user:", uid.* });
        try tx.put(key, try model.encode(a, .{ .user = .{ .id = uid.*, .identity = .{ .issuer = "realm", .subject = uid.* }, .user_name = uid.*, .active = true }, .revision = 1 }));
    }
    const patch = .{ .op = "patch_members", .id = gid, .add = ids[0..] };
    try std.testing.expectError(error.NeedsPreparation, identityCommand(&state, w, patch));
    var interrupted = state.plan.?;
    state = try State.init(a, &tx, dir);
    try state.prepareBatch(&interrupted);
    try std.testing.expect(interrupted.position > 0 and interrupted.position < ids.len);
    const uid = interrupted.edits[0].uid;
    try std.testing.expectEqual(0, (try state.resolve(null, uid, 1)).groups.len);

    state = try State.init(a, &tx, dir);
    try std.testing.expectError(error.NeedsPreparation, identityCommand(&state, w, patch));
    var plan = state.plan.?;
    while (plan.position < ids.len) {
        state = try State.init(a, &tx, dir);
        try state.prepareBatch(&plan);
        try std.testing.expectError(error.CatalogContention, state.checkPlan(interrupted));
        try std.testing.expectEqual(0, (try state.resolve(null, uid, 1)).groups.len);
    }
    state = try State.init(a, &tx, dir);
    try state.checkPlan(plan);
    state.prepared = &plan;
    _ = try identityCommand(&state, w, patch);
    state = try State.init(a, &tx, dir);
    try std.testing.expectEqual(1, (try state.resolve(null, uid, 1)).groups.len);
    const remove_all = .{ .op = "patch_members", .id = gid, .remove = ids[0..] };
    try std.testing.expectError(error.NeedsPreparation, identityCommand(&state, w, remove_all));
    var removals = state.plan.?;
    state = try State.init(a, &tx, dir);
    try state.prepareBatch(&removals);
    const first_removed = removals.edits[0].uid;
    try std.testing.expectEqual(1, (try state.resolve(null, first_removed, 1)).groups.len);
    // An intervening catalog command fences a delayed publisher even if
    // its staged user records have already reached durable storage.
    _ = try identityCommand(&state, w, .{ .op = "revoke_credentials", .id = first_removed });
    try std.testing.expectError(error.CatalogContention, state.prepareBatch(&removals));
    try std.testing.expectEqual(1, (try state.resolve(null, first_removed, 1)).groups.len);
}

test "large roster shrink retains unchanged sessions and removes members in bounded batches" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tx = TestTx{ .a = a };
    const w = Writer{ .authority = first, .source = .scim, .token_sha256 = first ++ first, .actions = &.{ "identity.read", "identity.provision" } };
    const dir = Directory{ .directory = first, .issuer = "realm", .services = &.{w} };
    const State = Catalog(TestTx);
    var state = try State.init(a, &tx, dir);
    const run = identityCommand;
    var ids: [1026]S = undefined;
    for (&ids, 0..) |*uid, i| {
        uid.* = (try model.digest(a, try model.decimal(a, i)))[0..32];
        const key = try std.mem.concat(a, u8, &.{ state.root, "user:", uid.* });
        try tx.put(key, try model.encode(a, .{ .user = .{ .id = uid.*, .identity = .{ .issuer = "realm", .subject = uid.* }, .user_name = uid.*, .active = true }, .revision = 1 }));
    }
    const gid = try run(&state, w, .{ .op = "put_group", .external_id = "people", .display_name = "People", .members = ids[0..] });
    const before = try state.effectiveRevision(ids[0]);
    tx.segment_reads = 0;
    tx.advances = 0;
    _ = try run(&state, w, .{ .op = "put_group", .id = gid, .external_id = "people", .display_name = "People", .members = .{ids[0]} });
    try std.testing.expectEqual(0, tx.segment_reads);
    try std.testing.expectEqual(0, tx.advances);
    const removed = try state.effectiveRevision(ids[1]);
    try std.testing.expect(removed > before);
    try std.testing.expectEqual(before, try state.effectiveRevision(ids[0]));
    try std.testing.expectEqual(0, (try state.resolve(null, ids[1], 1)).groups.len);
    var remaining: usize = ids.len;
    while (remaining != 0) {
        state = try State.init(a, &tx, dir);
        const batch = try state.collect();
        const n = @min(remaining, 64);
        remaining -= n;
        try std.testing.expectEqualStrings(try model.encode(a, .{ .processed = n, .more = remaining != 0 }), batch.body);
    }
    try std.testing.expectEqual(removed, try state.effectiveRevision(ids[1]));
    try std.testing.expectEqual(before, try state.effectiveRevision(ids[0]));
    try std.testing.expectEqualStrings(gid, (try state.resolve(null, ids[0], 1)).groups[0]);
}

test "a small roster of large records switches to preparation before exhausting the write budget" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tx = TestTx{ .a = a };
    const w = Writer{ .authority = first, .source = .scim, .token_sha256 = first ++ first, .actions = &.{ "identity.read", "identity.provision" } };
    const dir = Directory{ .directory = first, .issuer = "realm", .services = &.{w} };
    const State = Catalog(TestTx);
    var state = try State.init(a, &tx, dir);
    const gid = try identityCommand(&state, w, .{ .op = "put_group", .external_id = "staff", .display_name = "Staff", .members = [_]S{} });
    const display = try a.alloc(u8, 256 * 1024);
    @memset(display, 'x');
    var ids: [10]S = undefined;
    for (&ids, 0..) |*uid, i| {
        uid.* = (try model.digest(a, try model.decimal(a, i)))[0..32];
        const key = try std.mem.concat(a, u8, &.{ state.root, "user:", uid.* });
        try tx.put(key, try model.encode(a, .{ .user = .{ .id = uid.*, .identity = .{ .issuer = "realm", .subject = uid.* }, .user_name = uid.*, .display_name = display, .active = true }, .revision = 1 }));
    }
    // The first transaction aborts after building the plan.
    var probe = TestTx{ .a = a, .items = try tx.items.clone(a) };
    state = try State.init(a, &probe, dir);
    const patch = .{ .op = "patch_members", .id = gid, .add = ids };
    try std.testing.expectError(error.NeedsPreparation, identityCommand(&state, w, patch));
    var plan = state.plan.?;
    try std.testing.expectEqual(ids.len, plan.edits.len);
    try std.testing.expectEqual(0, plan.position);
    state = try State.init(a, &tx, dir);
    try state.prepareBatch(&plan);
    try std.testing.expectEqual(8, plan.position);
    try state.prepareBatch(&plan);
    state = try State.init(a, &tx, dir);
    try state.checkPlan(plan);
    state.prepared = &plan;
    _ = try identityCommand(&state, w, patch);
    for (ids) |uid| try std.testing.expectEqualStrings(gid, (try state.resolve(null, uid, 1)).groups[0]);
}

test "detached roster cleanup budgets observed records even after re-enrollment" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tx = TestTx{ .a = a };
    const w = Writer{ .authority = first, .source = .scim, .token_sha256 = first ++ first, .actions = &.{ "identity.read", "identity.provision" } };
    const dir = Directory{ .directory = first, .issuer = "realm", .services = &.{w} };
    var state = try Catalog(TestTx).init(a, &tx, dir);
    var ids: [5]S = undefined;
    const display = try a.alloc(u8, 256 * 1024);
    @memset(display, 'a');
    for (&ids, 0..) |*uid, i| {
        const name = try model.decimal(a, i);
        uid.* = try identityCommand(&state, w, .{ .op = "put_user", .identity = .{ .issuer = "realm", .subject = name }, .user_name = name, .display_name = display, .active = true });
    }
    const gid = try identityCommand(&state, w, .{ .op = "put_group", .external_id = "people", .display_name = "People", .members = ids });
    _ = try identityCommand(&state, w, .{ .op = "put_group", .id = gid, .external_id = "people", .display_name = "People", .members = [_]S{} });
    _ = try identityCommand(&state, w, .{ .op = "patch_members", .id = gid, .add = ids });
    const rev = state.meta.revision;
    for ([_]usize{ 4, 1 }) |n| {
        const batch = try state.collect();
        try std.testing.expectEqualStrings(try model.encode(a, .{ .processed = n, .more = n == 4 }), batch.body);
    }
    try std.testing.expect(!(try state.collect()).changed);
    for (ids) |uid| {
        try std.testing.expectEqual(rev, try state.effectiveRevision(uid));
        try std.testing.expectEqualStrings(gid, (try state.resolve(null, uid, 1)).groups[0]);
    }
}

test "cleared generations fence credential writes and preserve new memberships across cleanup" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tx = TestTx{ .a = a };
    const w = Writer{ .authority = first, .source = .scim, .token_sha256 = first ++ first, .actions = &.{ "identity.read", "identity.provision" } };
    const dir = Directory{ .directory = first, .issuer = "realm", .services = &.{w} };
    const State = Catalog(TestTx);
    var state = try State.init(a, &tx, dir);
    const run = identityCommand;
    const uid = try run(&state, w, .{ .op = "put_user", .identity = .{ .issuer = "realm", .subject = "s" }, .user_name = "u", .active = true });
    const other = try run(&state, w, .{ .op = "put_user", .identity = .{ .issuer = "realm", .subject = "t" }, .user_name = "v", .active = true });
    const gid = try run(&state, w, .{ .op = "put_group", .external_id = "people", .display_name = "People", .members = .{ uid, other } });
    const before = try state.resolve(null, uid, 1);
    const ledger = @import("usermgr/identity_credentials.zig");
    const scope = "scope:0000000000000000000000000000000000000000000000000000000000000000";
    const init = try model.encode(a, .{ .account = .{ .id = uid, .credential_generation = before.credential_generation, .authorization_revision = before.authorization_revision }, .entries = .{.{ .key = scope, .expected_version = "", .version = first, .sealed = first ++ first }} });
    const clear = .{ .op = "put_group", .id = gid, .external_id = "people", .display_name = "People", .members = [_]S{} };
    const add = .{ .op = "patch_members", .id = gid, .add = .{uid} };
    tx.segment_reads = 0;
    tx.advances = 0;
    _ = try run(&state, w, clear);
    try std.testing.expectEqual(0, tx.segment_reads);
    try std.testing.expectEqual(0, tx.advances);
    try std.testing.expectError(error.Conflict, ledger.update(a, &tx, dir, init, 1));
    const removed = try state.effectiveRevision(other);
    try std.testing.expectEqual(state.meta.revision, removed);
    try std.testing.expectEqual(0, (try state.resolve(null, uid, 1)).groups.len);
    _ = try run(&state, w, clear);
    _ = try run(&state, w, add);
    _ = try run(&state, w, clear);
    _ = try run(&state, w, add);
    const enrolled = try state.resolve(null, uid, 1);
    const guarded = try model.encode(a, .{ .account = .{ .id = uid, .credential_generation = enrolled.credential_generation, .authorization_revision = enrolled.authorization_revision }, .entries = .{.{ .key = scope, .expected_version = "", .version = first, .sealed = first ++ first }} });
    _ = try ledger.update(a, &tx, dir, guarded, 1);
    for (0..2) |_| {
        state = try State.init(a, &tx, dir);
        try std.testing.expect((try state.collect()).changed);
        try std.testing.expectEqual(removed, try state.effectiveRevision(other));
        const current = try state.resolve(null, uid, 1);
        try std.testing.expectEqualStrings(enrolled.authorization_revision, current.authorization_revision);
        try std.testing.expectEqualStrings(gid, current.groups[0]);
    }
    try std.testing.expect(!(try state.collect()).changed);
    _ = try run(&state, w, .{ .op = "remove_group", .id = gid });
    try std.testing.expectEqual(0, (try state.resolve(null, uid, 1)).groups.len);
    const after = try state.effectiveRevision(uid);
    try std.testing.expect((try state.collect()).changed);
    try std.testing.expectEqual(after, try state.effectiveRevision(uid));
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
    const run = identityCommand;
    const uid = try run(&state, w, .{ .op = "put_user", .identity = .{ .issuer = "realm", .subject = "s" }, .user_name = "u", .active = true });
    var gid: S = "";
    for (0..130) |i| {
        gid = try run(&state, w, .{ .op = "put_group", .external_id = try model.decimal(a, i), .display_name = "group", .members = .{uid} });
    }
    // Roster-only associations can be resolved from the user record.
    tx.group_reads = 0;
    const before = try state.effectiveRevision(uid);
    try std.testing.expectEqual(@as(usize, 130), (try state.resolve(null, uid, 1)).groups.len);
    try std.testing.expectEqual(@as(usize, 0), tx.group_reads);
    _ = try run(&state, w, .{ .op = "put_user", .id = uid, .identity = .{ .issuer = "realm", .subject = "s" }, .user_name = "u", .display_name = "Updated", .active = true });
    try std.testing.expectEqual(before, try state.effectiveRevision(uid));
    _ = try run(&state, w, .{ .op = "activate_user", .id = uid });
    try std.testing.expectEqual(before, try state.effectiveRevision(uid));
    const grant_writer = try (model.WriterConfig{
        .authority = w.authority,
        .source = w.source,
        .token_sha256 = w.token_sha256,
        .actions = &.{"identity.assign"},
        .allowed_roles = &.{ first, second },
    }).compile(a);
    const unrelated = try run(&state, w, .{ .op = "put_group", .external_id = "unrelated", .display_name = "other", .members = [_]S{} });
    _ = try run(&state, grant_writer, .{ .op = "replace_roles", .subject_kind = "group", .id = unrelated, .source = "scim", .roles = .{first} });
    tx.group_reads = 0;
    try std.testing.expectEqual(before, try state.effectiveRevision(uid));
    try std.testing.expectEqual(@as(usize, 0), (try state.resolve(null, uid, 1)).roles.len);
    try std.testing.expectEqual(@as(usize, 0), tx.group_reads);
    var runtime = model.DirectoryRuntime{};
    try std.testing.expect(try runtime.current(std.testing.io, state, uid[0..32].*, before));
    _ = try run(&state, grant_writer, .{ .op = "replace_roles", .subject_kind = "group", .id = gid, .source = "scim", .roles = .{ first, second } });
    const assigned = try state.effectiveRevision(uid);
    try std.testing.expect(assigned > before);
    try std.testing.expect(!(try runtime.current(std.testing.io, state, uid[0..32].*, before)));
    tx.group_reads = 0;
    try std.testing.expect(try runtime.current(std.testing.io, state, uid[0..32].*, assigned));
    try std.testing.expectEqual(@as(usize, 0), tx.group_reads);
    try std.testing.expectEqual(@as(usize, 2), (try state.resolve(null, uid, 1)).roles.len);
    try std.testing.expectEqual(@as(usize, 1), tx.group_reads);
    const cache = try model.ResolutionCache.init(a);
    const snapshot = try cache.resolve(true, std.testing.io, state, null, uid, 1);
    tx.group_reads = 0;
    try std.testing.expectEqualStrings(snapshot, try cache.resolve(true, std.testing.io, state, null, uid, 2));
    const hit = try cache.resolve(false, std.testing.io, state, null, uid, 3);
    try std.testing.expectEqual(@as(usize, 2), hit.roles.len);
    try std.testing.expectEqual(@as(usize, 0), tx.group_reads);
    _ = try run(&state, grant_writer, .{ .op = "replace_roles", .subject_kind = "group", .id = gid, .source = "scim", .roles = .{ second, first } });
    _ = try run(&state, grant_writer, .{ .op = "replace_roles", .subject_kind = "user", .id = uid, .source = "scim", .roles = [_]S{} });
    try std.testing.expectEqual(assigned, try state.effectiveRevision(uid));
    _ = try run(&state, w, .{ .op = "put_user", .id = uid, .identity = .{ .issuer = "realm", .subject = "s" }, .user_name = "u", .region = "north", .active = true });
    try std.testing.expect((try state.effectiveRevision(uid)) > assigned);
    const updated = try cache.resolve(false, std.testing.io, state, null, uid, 3);
    try std.testing.expectEqualStrings("north", updated.user.region);
    _ = try run(&state, grant_writer, .{ .op = "replace_roles", .subject_kind = "group", .id = gid, .source = "scim", .roles = .{first}, .expires_at = "deadline" });
    const unexpired = try cache.resolve(false, std.testing.io, state, null, uid, 10);
    try std.testing.expectEqual(@as(i64, 20), unexpired.deadline);
    const warm = try cache.resolve(false, std.testing.io, state, null, uid, 19);
    try std.testing.expectEqual(@as(i64, 20), warm.deadline);
    try std.testing.expectEqual(@as(usize, 1), warm.roles.len);
    const expired = try cache.resolve(false, std.testing.io, state, null, uid, 20);
    try std.testing.expectEqual(@as(usize, 0), expired.roles.len);
    const earlier = try cache.resolve(false, std.testing.io, state, null, uid, 12);
    try std.testing.expectEqual(@as(usize, 1), earlier.roles.len);
    _ = try run(&state, grant_writer, .{ .op = "replace_roles", .subject_kind = "group", .id = gid, .source = "scim", .roles = [_]S{} });
    tx.group_reads = 0;
    const removed = try state.effectiveRevision(uid);
    try std.testing.expect(removed > assigned);
    const cleared = try state.resolve(null, uid, 12);
    try std.testing.expectEqualStrings(try model.decimal(a, removed), cleared.authorization_revision);
    try std.testing.expectEqual(@as(usize, 0), cleared.roles.len);
    try std.testing.expectEqual(@as(usize, 0), tx.group_reads);
    tx.roster_reads = 0;
    _ = try state.list(w, .{ .kind = .groups, .limit = 200, .omit_members = true });
    try std.testing.expectEqual(@as(usize, 0), tx.roster_reads);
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

test "group deletion checks the visible roster of each other writer during retirement" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const owner = Writer{ .authority = first, .source = .scim, .token_sha256 = first ++ first, .actions = &.{"identity.provision"} };
    const other = Writer{ .authority = second, .source = .scim, .token_sha256 = second ++ second, .actions = &.{"identity.provision"} };
    const dir = Directory{ .directory = first, .issuer = "realm", .services = &.{ owner, other } };
    var tx = TestTx{ .a = a };
    var state = try Catalog(TestTx).init(a, &tx, dir);
    const u = try identityCommand(&state, owner, .{ .op = "put_user", .identity = .{ .issuer = "realm", .subject = "s" }, .user_name = "u", .active = true });
    const v = try identityCommand(&state, owner, .{ .op = "put_user", .identity = .{ .issuer = "realm", .subject = "t" }, .user_name = "v", .active = true });
    const gid = try identityCommand(&state, owner, .{ .op = "put_group", .external_id = "people", .display_name = "People", .members = [_]S{} });
    _ = try identityCommand(&state, other, .{ .op = "patch_members", .id = gid, .add = .{ u, v } });
    const remove = .{ .op = "remove_group", .id = gid };
    _ = try identityCommand(&state, owner, .{ .op = "deactivate_user", .id = u });
    try std.testing.expectError(error.Conflict, identityCommand(&state, owner, remove));
    state = try Catalog(TestTx).init(a, &tx, dir);
    _ = try identityCommand(&state, owner, .{ .op = "deactivate_user", .id = v });
    _ = try identityCommand(&state, owner, remove);
    try std.testing.expect((try state.collect()).changed);
    try std.testing.expect(!(try state.collect()).changed);
}

test "native pages bound hidden user records and reject oversized rosters before traversal" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const w = Writer{ .authority = first, .source = .scim, .token_sha256 = first ++ first, .actions = &.{"identity.read"} };
    var tx = TestTx{ .a = a };
    var state = try Catalog(TestTx).init(a, &tx, .{ .directory = first, .issuer = "realm", .services = &.{w} });
    // Large policy records are absent from the public profile, but they
    // still occupy the metadata read transaction until its snapshot closes.
    const role_ids = try a.alloc(S, 1024);
    @memset(role_ids, second);
    for (0..128) |i| {
        const uid = try std.fmt.allocPrint(a, "{x:0>32}", .{i});
        const key = try std.mem.concat(a, u8, &.{ state.root, "user:", uid });
        try tx.put(key, try model.encode(a, .{ .user = .{ .id = uid, .identity = .{ .issuer = "realm", .subject = uid }, .user_name = uid, .active = true }, .revision = 1, .grants = .{.{ .writer = first, .source = "scim", .roles = role_ids }} }));
    }
    state.meta.users = 128;
    const page = try state.list(w, .{ .kind = .users, .limit = 200 });
    const parsed = try std.json.parseFromSliceLeaky(struct { revision: S, total: usize, items: []const struct { id: S } }, a, page, .{ .ignore_unknown_fields = true });
    try std.testing.expectEqual(128, parsed.total);
    try std.testing.expect(parsed.items.len > 0 and parsed.items.len < parsed.total);
    const rest = try state.list(w, .{ .kind = .users, .after = parsed.items[parsed.items.len - 1].id, .revision = parsed.revision, .limit = 200 });
    try std.testing.expectEqual(parsed.total, parsed.items.len + (try std.json.parseFromSliceLeaky(@TypeOf(parsed), a, rest, .{ .ignore_unknown_fields = true })).items.len);

    try tx.put(try std.mem.concat(a, u8, &.{ state.root, "group:", second }), try model.encode(a, .{ .id = second, .external_id = "g", .display_name = "Group", .owner = first, .policy = 1 }));
    try tx.put(try std.mem.concat(a, u8, &.{ state.root, "roster-count:", second, first }), "120000");
    state.meta.groups = 1;
    // The count alone proves overflow even if this pending removal applies.
    state.meta.retired_tail = 1;
    try std.testing.expectError(error.TooLarge, state.list(w, .{ .kind = .groups, .resource_id = second }));
    _ = try state.list(w, .{ .kind = .groups, .resource_id = second, .omit_members = true });
}

test "byte-bounded native group pages resume after the last complete roster" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const w = Writer{ .authority = first, .source = .scim, .token_sha256 = first ++ first, .actions = &.{"identity.read"} };
    var tx = TestTx{ .a = a };
    var state = try Catalog(TestTx).init(a, &tx, .{ .directory = first, .issuer = "realm", .services = &.{w} });
    const count = 52;
    const roster = try a.alloc(S, 2500);
    for (roster, 0..) |*member, i| member.* = try std.fmt.allocPrint(a, "{x:0>32}", .{i});
    const encoded = try model.encode(a, roster);
    for (0..count) |i| {
        const gid = try std.fmt.allocPrint(a, "{x:0>32}", .{i});
        try tx.put(try std.mem.concat(a, u8, &.{ state.root, "group:", gid }), try model.encode(a, .{ .id = gid, .external_id = gid, .display_name = "Engineering", .owner = first, .policy = 1 }));
        try tx.put(try std.mem.concat(a, u8, &.{ state.root, "roster:", gid, first }), encoded);
    }
    state.meta.groups = count;
    var offset: usize = 0;
    while (offset < count) {
        const page = try state.list(w, .{ .kind = .groups, .offset = offset, .limit = 100 });
        try std.testing.expect(page.len <= 4 * 1024 * 1024);
        const result = try model.decode(struct { revision: S, total: usize, items: []const struct { id: S, external_id: S, display_name: S, members: []const S } }, a, page);
        try std.testing.expectEqual(@as(usize, count), result.total);
        try std.testing.expect(result.items.len > 0 and result.items.len < count);
        for (result.items) |item| {
            try std.testing.expectEqualStrings(try std.fmt.allocPrint(a, "{x:0>32}", .{offset}), item.id);
            try std.testing.expectEqual(roster.len, item.members.len);
            offset += 1;
        }
    }
    try std.testing.expectEqual(@as(usize, count), offset);
}

test "resource revisions isolate unrelated provisioning and fence stale writes" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tx = TestTx{ .a = a };
    const w = Writer{ .authority = first, .source = .scim, .token_sha256 = first ++ first, .actions = &.{"identity.provision"} };
    const dir = Directory{ .directory = first, .issuer = "realm", .services = &.{w} };
    const State = Catalog(TestTx);
    const run = struct {
        fn date(_: S) ?i64 {
            return null;
        }
        fn apply(st: *State, writer: Writer, at: u64, change: anytype) !S {
            const op = (try model.digest(st.a, try model.encode(st.a, .{ at, change })))[0..32];
            const req = try model.encode(st.a, .{ .operation_id = op, .resource_revision = try model.decimal(st.a, at), .change = change });
            const res = try st.apply(writer, req, 1, date);
            return (try model.decode(struct { id: S, revision: S }, st.a, res.body)).id;
        }
    }.apply;
    var state = try State.init(a, &tx, dir);
    const create = .{ .op = "put_user", .identity = .{ .issuer = "realm", .subject = "s" }, .user_name = "u", .active = true };
    const uid = try run(&state, w, 0, create);
    const create_group = .{ .op = "put_group", .external_id = "g", .display_name = "group", .members = .{uid} };
    const group = try run(&state, w, 0, create_group);
    try std.testing.expectEqualStrings(uid, try run(&state, w, 0, create));
    _ = try run(&state, w, 1, .{ .op = "deactivate_user", .id = uid });
    try std.testing.expectError(error.Conflict, run(&state, w, 1, .{ .op = "activate_user", .id = uid }));
    _ = try run(&state, w, 3, .{ .op = "activate_user", .id = uid });
    try std.testing.expectError(error.Conflict, run(&state, w, 2, .{ .op = "put_group", .id = group, .external_id = "g", .display_name = "group", .members = .{uid} }));
    state = try State.init(a, &tx, dir);
    try std.testing.expectError(error.Conflict, run(&state, w, 2, .{ .op = "patch_members", .id = group, .add = .{uid} }));
    // Discard the failed write snapshot, then evict the original creation receipt.
    state = try State.init(a, &tx, dir);
    _ = try run(&state, w, 4, .{ .op = "remove_group", .id = group });
    const op = (try model.digest(a, try model.encode(a, .{ @as(u64, 0), create_group })))[0..32];
    const receipt = try std.mem.concat(a, u8, &.{ try model.namespace(a, dir.directory), "receipt:", w.authority, op });
    try std.testing.expect(tx.items.remove(receipt));
    try std.testing.expectError(error.Conflict, run(&state, w, 0, create_group));
}

test "ranked pages seek by offset, bind continuations and update display counts" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tx = TestTx{ .a = a };
    const w = Writer{ .authority = first, .source = .scim, .token_sha256 = first ++ first, .actions = &.{ "identity.read", "identity.provision" } };
    const dir = Directory{ .directory = first, .issuer = "realm", .services = &.{w} };
    var st = try Catalog(TestTx).init(a, &tx, dir);
    const date = struct {
        fn parse(_: S) ?i64 {
            return null;
        }
    }.parse;
    var ids: [48]S = undefined;
    for (&ids, 0..) |*gid, i| {
        const rev = try model.decimal(a, i);
        const req = try model.encode(a, .{ .operation_id = (try model.digest(a, rev))[0..32], .expected_revision = rev, .change = .{ .op = "put_group", .external_id = rev, .display_name = "same", .members = [_]S{} } });
        gid.* = (try model.decode(struct { id: S, revision: S }, a, (try st.apply(w, req, 1, date)).body)).id;
    }
    std.mem.sort(S, &ids, {}, struct {
        fn lt(_: void, x: S, y: S) bool {
            return std.mem.lessThan(u8, x, y);
        }
    }.lt);
    for ([_]bool{ false, true }) |filtered| {
        const q = model.Query{ .kind = .groups, .limit = 2, .field = if (filtered) "displayname" else "", .value = if (filtered) "same" else "", .omit_members = true };
        var offset = q;
        offset.offset = 46;
        tx.advances = 0;
        const last = try st.list(w, offset);
        try std.testing.expect(tx.advances < 5);
        try std.testing.expect(std.mem.indexOf(u8, last, ids[46]) != null);
        var next = q;
        next.after = ids[45];
        next.revision = "48";
        try std.testing.expectEqualStrings(last, try st.list(w, next));
        next.revision = "47";
        try std.testing.expectError(error.Conflict, st.list(w, next));
    }
    const del = try model.encode(a, .{ .operation_id = second, .expected_revision = "48", .change = .{ .op = "remove_group", .id = ids[0] } });
    _ = try st.apply(w, del, 1, date);
    const result = try st.list(w, .{ .kind = .groups, .field = "displayname", .value = "same", .offset = 46, .limit = 1, .omit_members = true });
    try std.testing.expect(std.mem.indexOf(u8, result, ids[47]) != null);
    try std.testing.expect(std.mem.indexOf(u8, result, "\"total\":47") != null);
}

test "legacy roster migrates once and unrelated patches leave segments untouched" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tx = TestTx{ .a = a };
    const w = Writer{ .authority = first, .source = .scim, .token_sha256 = first ++ first, .actions = &.{ "identity.read", "identity.provision" } };
    const dir = Directory{ .directory = first, .issuer = "realm", .services = &.{w} };
    var st = try Catalog(TestTx).init(a, &tx, dir);
    st.meta.revision = 1;
    st.meta.groups = 1;
    const gid = "33333333333333333333333333333333";
    const legacy = try std.mem.concat(a, u8, &.{ st.root, "roster:", gid, first });
    try tx.put(legacy, try model.encode(a, .{ first, second }));
    try tx.put(try std.mem.concat(a, u8, &.{ st.root, "group:", gid }), try model.encode(a, .{ .id = gid, .external_id = "all", .display_name = "All", .owner = first, .policy = 1, .writers = .{first} }));
    const date = struct {
        fn parse(_: S) ?i64 {
            return null;
        }
    }.parse;
    _ = try st.apply(w, try model.encode(a, .{ .operation_id = first, .expected_revision = "1", .change = .{ .op = "patch_members", .id = gid, .display_name = "All" } }), 1, date);
    try std.testing.expect(!tx.items.contains(legacy));
    const old = try st.list(w, .{ .kind = .groups, .resource_id = gid });
    tx.segment_reads = 0;
    _ = try st.apply(w, try model.encode(a, .{ .operation_id = second, .expected_revision = "2", .change = .{ .op = "patch_members", .id = gid, .remove = .{"44444444444444444444444444444444"} } }), 1, date);
    try std.testing.expectEqual(@as(usize, 1), tx.segment_reads);
    const updated = try st.list(w, .{ .kind = .groups, .resource_id = gid });
    for ([_]S{ first, second }) |uid| {
        try std.testing.expect(std.mem.indexOf(u8, old, uid) != null);
        try std.testing.expect(std.mem.indexOf(u8, updated, uid) != null);
    }
}
