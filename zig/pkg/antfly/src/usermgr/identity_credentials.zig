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

//! Independent, sealed credential records with atomic multi-key transitions.
//! The expiry index bounds cleanup work even in an idle directory.
const std = @import("std");
const catalog = @import("identity_state.zig");
const eq = catalog.eq;
const A = std.mem.Allocator;
const S = []const u8;
const scope = "scope:0000000000000000000000000000000000000000000000000000000000000000";
const Entry = struct { version: S = "", sealed: S = "", expires_unix: i64 = 0 };
const Change = struct { key: S, expected_version: S, version: S = "", sealed: S = "", expires_unix: i64 = 0, observe: bool = false };
pub const Request = struct {
    entries: []const Change = &.{},
    collect: bool = false,
    account: ?struct { id: S, credential_generation: S, authorization_revision: S } = null,
};

fn valid(key: S) bool {
    if (eq(key, scope)) return true;
    const kind = std.mem.sliceTo(key, ':');
    if (key.len != kind.len + 65 or !catalog.hex(key[kind.len + 1 ..], 64)) return false;
    for ([_]S{ "device", "code", "browser", "assertion", "family", "refresh" }) |k| if (eq(k, kind)) return true;
    return false;
}
fn load(a: A, tx: anytype, key: S) !Entry {
    const raw = tx.get(key) catch |err| return if (err == error.NotFound) .{} else err;
    return catalog.decode(Entry, a, raw) catch return error.Corrupt;
}
fn live(e: Entry, now: i64) Entry {
    return if (e.expires_unix != 0 and e.expires_unix <= now) .{} else e;
}
fn record(a: A, root: S, key: S) !S {
    if (!valid(key)) return error.Invalid;
    return std.mem.concat(a, u8, &.{ root, "credential:", key });
}
fn expiry(a: A, root: S, key: S, until: i64) !S {
    return std.fmt.allocPrint(a, "{s}expiry:{d:0>20}:{s}", .{ root, @as(u64, @intCast(until)), key });
}
pub fn read(a: A, tx: anytype, dir: catalog.Directory, key: S, now: i64) !S {
    const root = try catalog.namespace(a, dir.directory);
    const entry = try load(a, tx, try record(a, root, key));
    return catalog.encode(a, live(entry, now));
}
fn collect(a: A, tx: anytype, root: S, now: i64) !usize {
    const prefix = try std.mem.concat(a, u8, &.{ root, "expiry:" });
    var keys: std.ArrayList(S) = .empty;
    {
        var cursor = try tx.openCursor();
        defer cursor.close();
        cursor.setKeysOnly();
        var item = try cursor.seekAtOrAfter(prefix);
        while (item) |row| : (item = try cursor.next()) {
            if (!std.mem.startsWith(u8, row.key, prefix)) break;
            const suffix = row.key[prefix.len..];
            if (suffix.len <= 21 or suffix[20] != ':') return error.Corrupt;
            if (try std.fmt.parseInt(i64, suffix[0..20], 10) > now) break;
            try keys.append(a, try a.dupe(u8, row.key));
            if (keys.items.len == 128) break;
        }
    }
    for (keys.items) |marker| {
        const key = try record(a, root, marker[prefix.len + 21 ..]);
        const e = try load(a, tx, key);
        if (e.expires_unix != 0 and e.expires_unix <= now and eq(e.version, try tx.get(marker))) try tx.delete(key);
        try tx.delete(marker);
    }
    return keys.items.len;
}
pub fn update(a: A, tx: anytype, dir: catalog.Directory, raw: S, now: i64) !catalog.Catalog(@TypeOf(tx.*)).Result {
    return updateRequest(a, tx, dir, try catalog.decode(Request, a, raw), now);
}
pub fn updateRequest(a: A, tx: anytype, dir: catalog.Directory, req: Request, now: i64) !catalog.Catalog(@TypeOf(tx.*)).Result {
    const root = try catalog.namespace(a, dir.directory);
    if (req.account) |guard| {
        if (req.collect) return error.Invalid;
        const state = try catalog.Catalog(@TypeOf(tx.*)).init(a, tx, dir);
        state.checkAccount(guard.id, guard.credential_generation, guard.authorization_revision) catch |err| return if (err == error.Missing) error.Conflict else err;
    }
    if (req.collect) {
        if (req.entries.len != 0) return error.Invalid;
        const n = try collect(a, tx, root, now);
        return .{ .changed = n > 0, .body = try catalog.encode(a, .{ .removed = n }) };
    }
    if (req.entries.len == 0 or req.entries.len > 16) return error.Invalid;
    const binding = try record(a, root, scope);
    if ((try load(a, tx, binding)).version.len == 0) {
        if (req.entries.len != 1 or !eq(req.entries[0].key, scope)) return error.Conflict;
        const old = try std.mem.concat(a, u8, &.{ "\x00\x00__antfly_identity_v1__:", dir.directory, "\x02" });
        if (tx.get(old)) |_| return error.LegacyDirectory else |err| if (err != error.NotFound) return err;
    }
    for (req.entries, 0..) |change, i| {
        for (req.entries[0..i]) |other| if (eq(change.key, other.key)) return error.Invalid;
        const key = try record(a, root, change.key);
        const before = try load(a, tx, key);
        if (!eq(live(before, now).version, change.expected_version)) return error.Conflict;
        if (change.observe) {
            if (change.version.len != 0 or change.sealed.len != 0 or change.expires_unix != 0) return error.Invalid;
            continue;
        }
        if (eq(change.key, scope) and (before.version.len != 0 or change.expires_unix != 0 or change.version.len == 0)) return error.Forbidden;
        if (before.expires_unix != 0) try tx.delete(try expiry(a, root, change.key, before.expires_unix));
        if (change.version.len == 0) {
            if (change.sealed.len != 0 or change.expires_unix != 0 or change.expected_version.len == 0) return error.Invalid;
            try tx.delete(key);
            continue;
        }
        if (!catalog.id(change.version) or eq(change.version, before.version) or change.sealed.len < 40 or change.sealed.len > 65536 or std.mem.findNone(u8, change.sealed, "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ-_") != null) return error.Invalid;
        if (!eq(change.key, scope)) {
            if (change.expires_unix <= now or change.expires_unix > now + 25 * 3600) return error.Invalid;
            try tx.put(try expiry(a, root, change.key, change.expires_unix), change.version);
        }
        try tx.put(key, try catalog.encode(a, Entry{ .version = change.version, .sealed = change.sealed, .expires_unix = change.expires_unix }));
    }
    return .{ .changed = true, .body = "{\"committed\":true}" };
}
