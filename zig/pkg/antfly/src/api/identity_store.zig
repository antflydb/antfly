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

//! The metadata store provides linearizable reads and a Raft compare-and-set
//! on observed keys. Standalone uses the same interface over a private LSM.
//! Never select a node-local store on a distributed issuer.
const std = @import("std");
const catalog = @import("../usermgr/identity_state.zig");
const Store = @import("antfly_local_sources").storage_backend_erased.Store;
const oauth = @import("oauth.zig");
const A = std.mem.Allocator;
const S = []const u8;
pub const Config = catalog.Config;
const prefix = "\x00\x00__antfly_identity_v1__:";
const Key = [prefix.len + 32 + 1]u8;
const Kind = enum(u8) { directory = 1, credentials = 2 };
const Snapshot = struct {
    revision: u64 = 0,
    data: S = "",
    fn load(txn: anytype, key: *const Key) !Snapshot {
        const value = txn.get(key) catch |err| return if (err == error.NotFound) .{} else err;
        if (value.len <= 8 or value.len > catalog.max_bytes + 8) return error.Corrupt;
        return .{ .revision = std.mem.readInt(u64, value[0..8], .big), .data = value[8..] };
    }
    fn directory(self: Snapshot, a: A, issuer: S) !catalog.State {
        if (self.revision == 0) return .{ .issuer = issuer };
        const state = catalog.decode(catalog.State, a, self.data) catch return error.Corrupt;
        if (!catalog.eq(state.issuer, issuer)) return error.Forbidden;
        return state;
    }
};

pub const Binding = struct {
    store: *Store,
    key: Key,
    revision: u64,
    pub fn current(self: Binding) bool {
        var txn = self.store.beginRead() catch return false;
        defer txn.abort();
        const snapshot = Snapshot.load(&txn, &self.key) catch return false;
        return snapshot.revision == self.revision;
    }
};
fn open(server: anytype, kind: Kind) !Binding {
    const config = server.cfg.identity_config orelse return error.Missing;
    // Standby replication does not cover this private system namespace.
    if (server.hotStandbyMutationPolicy().failover_safe_mutations_only) return error.Unavailable;
    if (!server.cfg.auth_enabled or server.cfg.user_manager == null or server.tenantProfile() != null) return error.Forbidden;
    if (server.cfg.deployment_mode != .standalone and server.txn_sessions.durable_scope != .cluster_shared) return error.Unavailable;
    const durable = server.txn_sessions.durable orelse return error.Unavailable;
    const store = switch (durable.backend) {
        .runtime => |s| s,
        else => return error.Unavailable,
    };
    var key: Key = undefined;
    @memcpy(key[0..prefix.len], prefix);
    @memcpy(key[prefix.len..][0..32], config.directory);
    key[key.len - 1] = @backingInt(kind);
    return .{ .store = store, .key = key, .revision = 0 };
}

pub fn bind(server: anytype, a: A, c: oauth.Config, verified: *oauth.Identity, now: i64) !?Binding {
    const directory = c.managed_directory orelse return null;
    var binding = try open(server, .directory);
    const cfg = server.cfg.identity_config.?;
    if (!catalog.eq(directory, cfg.directory) or !catalog.eq(verified.directory, directory)) return error.Unauthorized;
    var txn = try binding.store.beginRead();
    defer txn.abort();
    const snapshot = try Snapshot.load(&txn, &binding.key);
    const state = try snapshot.directory(a, cfg.issuer);
    const r = if (c.managed_subject == .external)
        try state.resolve(a, snapshot.revision, .{ .issuer = c.issuer, .subject = verified.subject }, null, now)
    else
        try state.resolve(a, snapshot.revision, null, verified.subject, now);
    if (!catalog.eq(r.credential_generation, verified.generation) or !catalog.eq(r.authorization_revision, verified.revision)) return error.Unauthorized;
    // Only current rosters and permitted native role IDs select privileges.
    // The portable issuer can additionally contribute manual and SSO grants.
    var roles: std.ArrayList(S) = .empty;
    for (c.mappings) |m| {
        const matched = if (std.mem.startsWith(u8, m.group, "role-id:"))
            oauth.contains(r.roles, m.group["role-id:".len..])
        else if (std.mem.startsWith(u8, m.group, "manual:") or std.mem.startsWith(u8, m.group, "sso:"))
            c.managed_subject == .principal and oauth.contains(verified.groups, m.group)
        else
            oauth.contains(r.group_external_ids, m.group);
        if (matched and !oauth.contains(roles.items, m.role)) try roles.append(a, m.role);
    }
    if (roles.items.len == 0) return error.Unauthorized;
    verified.roles = roles.items;
    verified.username = try std.fmt.allocPrint(a, "oauth:{s}:{s}", .{ directory, r.user.id });
    verified.expires = @min(verified.expires, r.deadline);
    verified.metadata = if (oauth.contains(c.attributes, "attr_region") and r.user.region.len > 0) try catalog.encode(a, .{ .attr_region = r.user.region }) else "{}";
    binding.revision = snapshot.revision;
    return binding;
}

fn parseDate(s: S) ?i64 {
    const ns = @import("antfly_local_sources").datetime.parseRfc3339ToSignedNs(s) orelse return null;
    return std.math.cast(i64, @divFloor(ns, std.time.ns_per_s));
}
fn number(s: ?S, default: usize) !usize {
    return std.fmt.parseInt(usize, s orelse return default, 10) catch return error.Invalid;
}

pub const Action = enum { resolve, provision, resources, credentials, update_credentials };
pub fn handle(server: anytype, a: A, ctx: anytype, action: Action, now: i64) !S {
    const credentials = action == .credentials or action == .update_credentials;
    const binding = try open(server, if (credentials) .credentials else .directory);
    const cfg = server.cfg.identity_config.?;
    const writer = try cfg.authenticate(ctx.header("Authorization") orelse "", now);
    if (!catalog.eq(ctx.param("directory") orelse "", cfg.directory)) return error.Forbidden;
    if (credentials) try writer.require("identity.credentials");
    if (action == .resolve) try writer.require("identity.resolve");
    if (action == .resources) try writer.require("identity.read");
    const raw = (try ctx.body()) orelse "";
    if (raw.len > catalog.max_bytes or (!credentials and raw.len > 512 * 1024)) return error.Invalid;
    if (action == .credentials or action == .resolve or action == .resources) {
        var txn = try binding.store.beginRead();
        defer txn.abort();
        const snap = try Snapshot.load(&txn, &binding.key);
        if (credentials) return catalog.encode(a, .{ .revision = try catalog.decimal(a, snap.revision), .sealed = snap.data });
        const state = try snap.directory(a, cfg.issuer);
        if (action == .resolve) {
            const who = try catalog.decode(@import("../usermgr/identity_catalog.zig").ExternalIdentity, a, raw);
            if (who.subject.len == 0 or who.issuer.len == 0) return error.Invalid;
            const resolved = try state.resolve(a, snap.revision, who, null, now);
            return resolved.json(a);
        }
        const kind = ctx.param("kind") orelse return error.Invalid;
        if ((ctx.query("field") == null) != (ctx.query("value") == null)) return error.Invalid;
        return state.list(a, snap.revision, writer, .{
            .kind = if (catalog.eq(kind, "users")) .users else if (catalog.eq(kind, "groups")) .groups else return error.Invalid,
            .limit = try number(ctx.query("limit"), 100),
            .offset = try number(ctx.query("offset"), 0),
            .resource_id = ctx.query("id") orelse "",
            .field = ctx.query("field") orelse "",
            .value = (try ctx.queryDecoded("value")) orelse "",
        });
    }
    var txn = try binding.store.beginWrite();
    var committed = false;
    defer if (!committed) txn.abort();
    const snap = try Snapshot.load(&txn, &binding.key);
    const next = try std.math.add(u64, snap.revision, 1);
    var data: S = undefined;
    var response: S = undefined;
    if (credentials) {
        const update = try catalog.decode(struct { expected_revision: S, sealed: S }, a, raw);
        if (!catalog.eq(update.expected_revision, try catalog.decimal(a, snap.revision))) return error.Conflict;
        if (update.sealed.len < 40 or std.mem.findNone(u8, update.sealed, "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ-_") != null) return error.Invalid;
        data = update.sealed;
        response = try catalog.encode(a, .{ .revision = try catalog.decimal(a, next) });
    } else {
        var state = try snap.directory(a, cfg.issuer);
        const result = try state.apply(a, snap.revision, writer, raw, now, parseDate);
        if (!result.changed) return result.body;
        data = try catalog.encode(a, state);
        response = result.body;
    }
    if (data.len > catalog.max_bytes) return error.TooLarge;
    const encoded = try a.alloc(u8, 8 + data.len);
    std.mem.writeInt(u64, encoded[0..8], next, .big);
    @memcpy(encoded[8..], data);
    try txn.put(&binding.key, encoded);
    txn.commit() catch |err| return if (err == error.SessionLeaseLost) error.Conflict else err;
    committed = true;
    return response;
}
