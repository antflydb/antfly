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

//! One private, bounded directory snapshot. All mutation inputs are staged
//! in a request arena. Only the enclosing metadata CAS publishes changes.
const std = @import("std");
const model = @import("identity_catalog.zig");
const A = std.mem.Allocator;
const S = []const u8;
const Strings = []const S;
const External = model.ExternalIdentity;
const Sha = std.crypto.hash.sha2.Sha256;
pub const max_bytes = 4 << 20;
pub fn eq(x: S, y: S) bool {
    return std.mem.eql(u8, x, y);
}
fn has(xs: Strings, v: S) bool {
    for (xs) |x| if (eq(x, v)) return true;
    return false;
}
fn hex(s: S, n: usize) bool {
    if (s.len != n) return false;
    for (s) |b| if (!std.ascii.isDigit(b) and (b < 'a' or b > 'f')) return false;
    return true;
}
pub fn id(s: S) bool {
    return hex(s, 32);
}
pub fn decimal(a: A, v: u64) !S {
    return std.fmt.allocPrint(a, "{d}", .{v});
}
pub fn encode(a: A, v: anytype) !S {
    return std.json.Stringify.valueAlloc(a, v, .{});
}
pub fn decode(comptime T: type, a: A, v: S) !T {
    return std.json.parseFromSliceLeaky(T, a, v, .{}) catch return error.Invalid;
}
fn append(a: A, slice: anytype, value: std.meta.Child(@TypeOf(slice.*))) !void {
    const old = slice.*;
    slice.* = try a.alloc(@TypeOf(value), old.len + 1);
    @memcpy(slice.*[0..old.len], old);
    slice.*[old.len] = value;
}
fn remove(slice: anytype, i: usize) void {
    const last = slice.len - 1;
    slice.*[i] = slice.*[last];
    slice.* = slice.*[0..last];
}
fn distinct(a: A, values: Strings) !void {
    var seen: std.StringHashMapUnmanaged(void) = .empty;
    for (values) |v| if (!id(v) or (try seen.getOrPut(a, v)).found_existing) return error.Invalid;
}

const Source = enum { manual, scim, sso };
pub const Writer = struct {
    authority: S,
    source: Source,
    actions: Strings,
    allowed_roles: Strings = &.{},
    token_sha256: S,
    expires_unix: ?i64 = null,
    pub fn require(self: Writer, action: S) !void {
        if (!has(self.actions, action)) return error.Forbidden;
    }
};
pub const Config = struct {
    directory: S,
    issuer: S,
    services: []const Writer,
    pub fn parse(a: A, raw: S) !Config {
        const cfg = try decode(Config, a, raw);
        if (!id(cfg.directory) or cfg.issuer.len == 0 or cfg.services.len == 0) return error.InvalidConfig;
        for (cfg.services, 0..) |w, i| {
            if (!id(w.authority) or !hex(w.token_sha256, 64) or w.actions.len == 0) return error.InvalidConfig;
            try distinct(a, w.allowed_roles);
            for (cfg.services[0..i]) |other| if (eq(other.token_sha256, w.token_sha256) or (eq(other.authority, w.authority) and other.source != w.source)) return error.InvalidConfig;
        }
        return cfg;
    }
    pub fn authenticate(self: Config, header: S, now: i64) !Writer {
        if (!std.mem.startsWith(u8, header, "Bearer ") or header.len < 39 or header.len > 1031) return error.Unauthorized;
        var bytes: [32]u8 = undefined;
        Sha.hash(header[7..], &bytes, .{});
        const digest = std.fmt.bytesToHex(bytes, .lower);
        for (self.services) |w| if (std.crypto.timing_safe.eql([64]u8, digest, w.token_sha256[0..64].*) and now < (w.expires_unix orelse std.math.maxInt(i64))) return w;
        return error.Unauthorized;
    }
};

const User = struct { id: S, identity: External, user_name: S, active: bool, display_name: S = "", region: S = "" };
const Record = struct { user: User, generation: u64 = 1 };
const Roster = struct { writer: S, members: []S };
const Group = struct {
    id: S,
    external_id: S,
    display_name: S,
    owner: S,
    rosters: []Roster = &.{},
    fn members(self: Group, writer: S) Strings {
        for (self.rosters) |r| if (eq(r.writer, writer)) return r.members;
        return &.{};
    }
    fn contains(self: Group, uid: S) bool {
        for (self.rosters) |r| if (has(r.members, uid)) return true;
        return false;
    }
};
const Kind = enum { user, group };
const Grant = struct { writer: S, source: Source, subject_kind: Kind, id: S, roles: Strings, expires_at: ?S = null, deadline: ?i64 = null };
const Op = enum { put_user, put_group, remove_group, activate_user, deactivate_user, revoke_credentials, replace_roles };
const Receipt = struct { writer: S, operation_id: S, digest: S, op: Op, id: S, revision: S, at: i64 };
pub const Resolved = struct {
    user: User,
    groups: Strings,
    group_external_ids: Strings,
    roles: Strings,
    authorization_revision: S,
    credential_generation: S,
    expires_at: ?S,
    deadline: i64,
    pub fn json(self: Resolved, a: A) !S {
        return std.json.Stringify.valueAlloc(a, .{ .user = self.user, .groups = self.groups, .group_external_ids = self.group_external_ids, .roles = self.roles, .authorization_revision = self.authorization_revision, .credential_generation = self.credential_generation, .expires_at = self.expires_at }, .{ .emit_null_optional_fields = false });
    }
};
pub const Query = struct {
    kind: enum { users, groups },
    offset: usize = 0,
    limit: usize = 100,
    field: S = "",
    value: S = "",
    resource_id: S = "",
    fn matches(q: Query, resource_id: S, external: S, name: S, display: S) bool {
        if (q.resource_id.len != 0 and !eq(q.resource_id, resource_id)) return false;
        if (q.field.len == 0) return true;
        return eq(q.value, if (eq(q.field, "externalid")) external else if (eq(q.field, "username")) name else if (eq(q.field, "displayname")) display else resource_id);
    }
};
fn less(comptime T: type) fn (void, T, T) bool {
    return struct {
        fn lt(_: void, l: T, r: T) bool {
            return std.mem.lessThan(u8, l.id, r.id);
        }
    }.lt;
}
pub const State = struct {
    issuer: S,
    users: []Record = &.{},
    groups: []Group = &.{},
    grants: []Grant = &.{},
    audit: []Receipt = &.{},
    fn user(self: State, uid: S) ?*Record {
        for (self.users) |*u| if (eq(u.user.id, uid)) return u;
        return null;
    }
    fn group(self: State, gid: S) ?*Group {
        for (self.groups) |*g| if (eq(g.id, gid)) return g;
        return null;
    }
    pub fn resolve(self: State, a: A, revision: u64, external: ?External, uid: ?S, now: i64) !Resolved {
        const rec = for (self.users) |u| {
            if (!u.user.active) continue;
            if (external) |e| {
                if (u.user.identity.eql(e)) break u;
            } else if (eq(uid.?, u.user.id)) break u;
        } else return error.Missing;
        var groups: std.ArrayList(S) = .empty;
        var names: std.ArrayList(S) = .empty;
        var roles: std.ArrayList(S) = .empty;
        for (self.groups) |g| if (g.contains(rec.user.id)) {
            try groups.append(a, g.id);
            try names.append(a, g.external_id);
        };
        var deadline: i64 = std.math.maxInt(i64);
        var expires: ?S = null;
        for (self.grants) |g| {
            if (if (g.subject_kind == .user) !eq(g.id, rec.user.id) else !has(groups.items, g.id)) continue;
            if (g.deadline) |d| {
                if (d <= now) continue;
                if (d < deadline) {
                    deadline = d;
                    expires = g.expires_at;
                }
            }
            for (g.roles) |role| if (!has(roles.items, role)) try roles.append(a, role);
        }
        return .{ .user = rec.user, .authorization_revision = try decimal(a, revision), .credential_generation = try decimal(a, rec.generation), .groups = groups.items, .group_external_ids = names.items, .roles = roles.items, .expires_at = expires, .deadline = deadline };
    }

    pub fn list(self: State, a: A, revision: u64, writer: Writer, q: Query) !S {
        try writer.require("identity.read");
        if (q.limit > 200 or (q.resource_id.len > 0 and !id(q.resource_id)) or !has(&.{ "", "externalid", "username", "displayname", "id" }, q.field)) return error.Invalid;
        const rev = try decimal(a, revision);
        if (q.kind == .users) {
            var items: std.ArrayList(User) = .empty;
            for (self.users) |r| {
                const u = r.user;
                if (q.matches(u.id, u.identity.subject, u.user_name, u.display_name)) try items.append(a, u);
            }
            std.mem.sort(User, items.items, {}, less(User));
            return encode(a, .{ .revision = rev, .total = items.items.len, .items = items.items[@min(q.offset, items.items.len)..@min(q.offset +| q.limit, items.items.len)] });
        }
        const View = struct { id: S, external_id: S, display_name: S, members: Strings };
        var items: std.ArrayList(View) = .empty;
        for (self.groups) |g| if (q.matches(g.id, g.external_id, "", g.display_name)) try items.append(a, .{ .id = g.id, .external_id = g.external_id, .display_name = g.display_name, .members = g.members(writer.authority) });
        std.mem.sort(View, items.items, {}, less(View));
        return encode(a, .{ .revision = rev, .total = items.items.len, .items = items.items[@min(q.offset, items.items.len)..@min(q.offset +| q.limit, items.items.len)] });
    }

    fn lifecycle(self: *State, rec: *Record, revision: u64, event: model.Account.Change) !void {
        var account = model.Account{ .active = rec.user.active, .id = undefined, .credential_generation = rec.generation, .authorization_revision = revision };
        _ = try std.fmt.hexToBytes(&account.id, rec.user.id);
        const updated = try account.changed(revision, event);
        rec.user.active = updated.active;
        rec.generation = updated.credential_generation;
        if (!updated.active) for (self.groups) |*g| {
            for (g.rosters) |*r| for (r.members, 0..) |uid, i| {
                if (eq(uid, rec.user.id)) {
                    remove(&r.members, i);
                    break;
                }
            };
        };
    }

    pub const Result = struct { body: S, changed: bool };
    pub fn apply(self: *State, a: A, rev: u64, w: Writer, raw: S, now: i64, parseDate: *const fn (S) ?i64) !Result {
        const req = try decode(struct { operation_id: S, expected_revision: S, change: std.json.Value }, a, raw);
        if (!id(req.operation_id) or req.change != .object) return error.Invalid;
        const name = req.change.object.get("op") orelse return error.Invalid;
        if (name != .string) return error.Invalid;
        const op = std.meta.stringToEnum(Op, name.string) orelse return error.Invalid;
        try w.require(switch (op) {
            .replace_roles => "identity.assign",
            .revoke_credentials => "identity.revoke",
            else => "identity.provision",
        });
        var hash: [32]u8 = undefined;
        Sha.hash(raw, &hash, .{});
        const digest = try a.dupe(u8, &std.fmt.bytesToHex(hash, .lower));
        for (self.audit) |r| if (eq(r.writer, w.authority) and eq(r.operation_id, req.operation_id)) {
            if (!eq(digest, r.digest)) return error.Conflict;
            return .{ .body = try encode(a, .{ .id = r.id, .revision = r.revision }), .changed = false };
        };
        if (!eq(req.expected_revision, try decimal(a, rev))) return error.Conflict;
        const next = try decimal(a, try std.math.add(u64, rev, 1));
        const target = try self.mutate(a, rev, w, op, req.change, digest[0..32], now, parseDate);
        if (self.audit.len >= 1024) self.audit = self.audit[1..];
        try append(a, &self.audit, .{ .writer = w.authority, .op = op, .operation_id = req.operation_id, .digest = digest, .id = target, .revision = next, .at = now });
        return .{ .body = try encode(a, .{ .id = target, .revision = next }), .changed = true };
    }
    fn change(comptime T: type, a: A, v: std.json.Value) !T {
        return std.json.parseFromValueLeaky(T, a, v, .{}) catch return error.Invalid;
    }
    fn mutate(self: *State, a: A, rev: u64, w: Writer, op: Op, v: std.json.Value, new_id: S, now: i64, parseDate: *const fn (S) ?i64) !S {
        switch (op) {
            .put_user => {
                const p = try change(struct { op: Op, id: ?S = null, identity: External, user_name: S, display_name: S = "", region: S = "", active: bool }, a, v);
                if (!eq(self.issuer, p.identity.issuer)) return error.Forbidden;
                if (p.identity.subject.len == 0 or p.user_name.len == 0) return error.Invalid;
                const u = User{ .id = p.id orelse new_id, .identity = p.identity, .active = p.active, .user_name = p.user_name, .display_name = p.display_name, .region = p.region };
                for (self.users) |r| if (!eq(u.id, r.user.id) and (eq(u.user_name, r.user.user_name) or u.identity.eql(r.user.identity))) return error.Conflict;
                if (p.id) |uid| {
                    const rec = self.user(uid) orelse return error.Missing;
                    if (!rec.user.identity.eql(p.identity)) return error.Conflict;
                    try self.lifecycle(rec, rev, if (p.active) .activate else .deactivate);
                    rec.user = u;
                } else {
                    if (self.user(u.id) != null) return error.Conflict;
                    try append(a, &self.users, .{ .user = u });
                }
                return u.id;
            },
            .put_group => {
                const g = try change(struct { op: Op, id: ?S = null, external_id: S, display_name: S, members: []S }, a, v);
                if (g.external_id.len == 0 or g.display_name.len == 0) return error.Invalid;
                for ([_]S{ "sso:", "manual:", "role-id:" }) |prefix| if (std.mem.startsWith(u8, g.external_id, prefix)) return error.Invalid;
                try distinct(a, g.members);
                for (g.members) |uid| if (!(self.user(uid) orelse return error.Invalid).user.active) return error.Invalid;
                for (self.groups) |other| if (eq(other.external_id, g.external_id) and !eq(other.id, g.id orelse "")) return error.Conflict;
                if (g.id == null) {
                    if (self.group(new_id) != null) return error.Conflict;
                    try append(a, &self.groups, .{ .id = new_id, .external_id = g.external_id, .display_name = g.display_name, .owner = w.authority });
                }
                const entry = self.group(g.id orelse new_id) orelse return error.Missing;
                if (!eq(entry.external_id, g.external_id)) return error.Conflict;
                if (!eq(entry.owner, w.authority) and !eq(entry.display_name, g.display_name)) return error.Forbidden;
                entry.display_name = g.display_name;
                for (entry.rosters, 0..) |r, i| if (eq(r.writer, w.authority)) {
                    remove(&entry.rosters, i);
                    break;
                };
                if (g.members.len > 0) try append(a, &entry.rosters, .{ .writer = w.authority, .members = g.members });
                return entry.id;
            },
            .replace_roles => {
                const g = try change(struct { op: Op, id: S, subject_kind: Kind, source: Source, roles: Strings, expires_at: ?S = null }, a, v);
                if (g.source != w.source) return error.Forbidden;
                if (if (g.subject_kind == .user) self.user(g.id) == null else self.group(g.id) == null) return error.Missing;
                try distinct(a, g.roles);
                for (g.roles) |role| if (!has(w.allowed_roles, role)) return error.Forbidden;
                const deadline = if (g.expires_at) |date| parseDate(date) orelse return error.Invalid else null;
                if (deadline != null and deadline.? <= now) return error.Invalid;
                for (self.grants, 0..) |prev, i| if (prev.source == g.source and prev.subject_kind == g.subject_kind and eq(prev.writer, w.authority) and eq(prev.id, g.id)) {
                    remove(&self.grants, i);
                    break;
                };
                if (g.roles.len > 0) try append(a, &self.grants, .{ .writer = w.authority, .source = g.source, .subject_kind = g.subject_kind, .id = g.id, .roles = g.roles, .expires_at = g.expires_at, .deadline = deadline });
                return g.id;
            },
            else => {
                const cmd = try change(struct { op: Op, id: S }, a, v);
                if (op == .remove_group) {
                    for (self.groups, 0..) |g, i| if (eq(g.id, cmd.id)) {
                        if (!eq(g.owner, w.authority)) return error.Forbidden;
                        for (g.rosters) |r| if (!eq(r.writer, w.authority)) return error.Conflict;
                        var n = self.grants.len;
                        while (n > 0) {
                            n -= 1;
                            const grant = self.grants[n];
                            if (grant.subject_kind == .group and eq(grant.id, cmd.id)) remove(&self.grants, n);
                        }
                        remove(&self.groups, i);
                        return cmd.id;
                    };
                    return error.Missing;
                }
                try self.lifecycle(self.user(cmd.id) orelse return error.Missing, rev, switch (op) {
                    .deactivate_user => .deactivate,
                    .activate_user => .activate,
                    .revoke_credentials => .revoke_credentials,
                    else => unreachable,
                });
                return cmd.id;
            },
        }
    }
};

test "scoped provisioning is immutable, conditional and replay safe" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const w = Writer{ .authority = "a", .source = .scim, .token_sha256 = "0", .actions = &.{ "identity.read", "identity.provision" } };
    var state = State{ .issuer = "realm" };
    const raw =
        \\{"operation_id":"abcdef0123456789abcdef0123456789","expected_revision":"0","change":{"op":"put_user","identity":{"issuer":"realm","subject":"sub"},"user_name":"u","active":true}}
    ;
    const parse = struct {
        fn date(_: S) ?i64 {
            return null;
        }
    }.date;
    try std.testing.expect((try state.apply(a, 0, w, raw, 1, parse)).changed);
    state = try decode(State, a, try encode(a, state));
    try std.testing.expect(!(try state.apply(a, 1, w, raw, 2, parse)).changed);
    const res = try state.resolve(a, 1, .{ .issuer = "realm", .subject = "sub" }, null, 2);
    _ = try res.json(a);
    _ = try state.list(a, 1, w, .{ .kind = .users });
    _ = try state.list(a, 1, w, .{ .kind = .groups });
    try std.testing.expectError(error.Missing, state.resolve(a, 1, .{ .issuer = "other", .subject = "sub" }, null, 2));
}
