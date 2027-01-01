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

//! Private directory records and indexes share a metadata transaction.
//! The provisioning sequence orders mutations. Each principal depends only
//! on the last change to their record and to their current group policies.
const std = @import("std");
const stable_sort = @import("antfly_local_sources").common_stable_sort;
const record_reader = @import("antfly-json").records;
const model = @import("identity_catalog.zig");
const A = std.mem.Allocator;
const S = []const u8;
const Strings = []const S;
pub const External = model.ExternalIdentity;
const Sha = std.crypto.hash.sha2.Sha256;
pub fn eq(x: S, y: S) bool {
    return std.mem.eql(u8, x, y);
}
fn has(xs: Strings, v: S) bool {
    for (xs) |x| if (eq(x, v)) return true;
    return false;
}
pub fn hex(s: S, n: usize) bool {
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
    return record_reader.parseFromSliceLeaky(T, a, v, .{ .allocate = .alloc_always }) catch return error.Invalid;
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
// Build the writer's index once in the configuration arena. A replacement
// reuses its own validation set for the idempotence check.
const RoleSet = struct {
    index: std.StringHashMapUnmanaged(void) = .empty,

    fn init(a: A, values: Strings) !RoleSet {
        var set: RoleSet = .{};
        try set.index.ensureTotalCapacity(a, @intCast(values.len));
        for (values) |v| {
            if (!id(v) or set.index.getOrPutAssumeCapacity(v).found_existing) return error.Invalid;
        }
        return set;
    }
    fn containsAll(self: *const RoleSet, roles: Strings) bool {
        for (roles) |role| if (!self.index.contains(role)) return false;
        return true;
    }
};

const Source = enum { manual, scim, sso };
// Only these two types cross the JSON boundary. Runtime writers always
// have a validated role index, including when allowed_roles was omitted.
pub const DirectoryConfig = struct {
    directory: S,
    issuer: S,
    services: []const WriterConfig,

    fn compile(self: DirectoryConfig, a: A) !Directory {
        const services = try a.alloc(Writer, self.services.len);
        for (self.services, services) |spec, *writer| writer.* = try spec.compile(a);
        return .{ .directory = self.directory, .issuer = self.issuer, .services = services };
    }
};
pub const WriterConfig = struct {
    authority: S,
    source: Source,
    actions: Strings,
    allowed_roles: Strings = &.{},
    token_sha256: S,
    expires_unix: ?i64 = null,

    pub fn compile(self: WriterConfig, a: A) !Writer {
        return .{
            .authority = self.authority,
            .source = self.source,
            .actions = self.actions,
            .allowed_roles = try RoleSet.init(a, self.allowed_roles),
            .token_sha256 = self.token_sha256,
            .expires_unix = self.expires_unix,
        };
    }
};
pub const Writer = struct {
    authority: S,
    source: Source,
    actions: Strings,
    allowed_roles: RoleSet = .{},
    token_sha256: S,
    expires_unix: ?i64 = null,
    pub fn requireCurrent(self: Writer, now: i64) !void {
        if (self.expires_unix) |expiry| if (now >= expiry) return error.Unauthorized;
    }
    pub fn require(self: Writer, action: S) !void {
        if (!has(self.actions, action)) return error.Forbidden;
    }
};
pub const Directory = struct {
    directory: S,
    issuer: S,
    services: []const Writer,
    fn validate(cfg: Directory) !void {
        if (!id(cfg.directory) or cfg.issuer.len == 0 or cfg.services.len == 0) return error.InvalidConfig;
        for (cfg.services, 0..) |w, i| {
            if (!id(w.authority) or !hex(w.token_sha256, 64) or w.actions.len == 0) return error.InvalidConfig;
            for (cfg.services[0..i]) |other| if (eq(other.token_sha256, w.token_sha256) or (eq(other.authority, w.authority) and other.source != w.source)) return error.InvalidConfig;
        }
    }
    pub fn authenticate(self: Directory, header: S, now: i64) !Writer {
        if (!std.mem.startsWith(u8, header, "Bearer ") or header.len < 39 or header.len > 1031) return error.Unauthorized;
        var bytes: [32]u8 = undefined;
        Sha.hash(header[7..], &bytes, .{});
        const fingerprint = std.fmt.bytesToHex(bytes, .lower);
        for (self.services) |w| {
            if (!std.crypto.timing_safe.eql([64]u8, fingerprint, w.token_sha256[0..64].*)) continue;
            try w.requireCurrent(now);
            return w;
        }
        return error.Unauthorized;
    }
};

// All server configuration copies share the same per-directory state.
pub const DirectoryRuntime = struct {
    catalog_writer: std.Io.Mutex = .init,
    credential_writer: std.Io.Mutex = .init,
    revision_lock: std.Io.Mutex = .init,
    entries: [256]Entry = @splat(.{}),
    const Entry = struct { uid: [32]u8 = undefined, directory: u64 = 0, revision: u64 = 0 };

    // Only reuse a result for the same immutable metadata revision and user.
    pub fn current(self: *DirectoryRuntime, io: std.Io, state: anytype, uid: [32]u8, expected: u64) !bool {
        const slot = &self.entries[std.hash.Wyhash.hash(0, &uid) % self.entries.len];
        const at = state.meta.revision;
        if (at == 0) return false;
        self.revision_lock.lockUncancelable(io);
        const cached = slot.*;
        self.revision_lock.unlock(io);
        if (cached.directory == at and eq(&cached.uid, &uid)) return cached.revision == expected;
        const revision = try state.effectiveRevision(&uid);
        self.revision_lock.lockUncancelable(io);
        slot.* = .{ .uid = uid, .directory = at, .revision = revision };
        self.revision_lock.unlock(io);
        return revision == expected;
    }
};

// Shared across the configured directories. The cache owns no transaction
// memory. It can only answer after reading a fresh metadata snapshot, for
// that exact directory revision and before the first effective grant expires.
// A collision, oversized projection or clock rollback simply takes the read path.
pub const ResolutionCache = struct {
    const Entry = struct {
        lock: std.Io.Mutex = .init,
        key: [32]u8 = undefined,
        revision: u64 = 0,
        computed: i64 = 0,
        deadline: i64 = 0,
        bytes: []u8,
        len: usize = 0,
    };
    entries: []Entry,

    pub fn init(a: A) !ResolutionCache {
        const entries = try a.alloc(Entry, 16);
        for (entries) |*entry| entry.* = .{ .bytes = try a.alloc(u8, 128 * 1024) };
        return .{ .entries = entries };
    }

    pub fn resolve(self: ResolutionCache, comptime as_json: bool, io: std.Io, state: anytype, external: ?External, uid: ?S, now: i64) !(if (as_json) S else Resolved) {
        if (external) |who| if (!eq(who.issuer, state.meta.issuer)) return error.Missing;
        var hash = Sha.init(.{});
        hash.update(state.root);
        hash.update(if (external != null) "external:" else "principal:");
        hash.update(if (external) |who| who.subject else uid orelse return error.Invalid);
        var key: [32]u8 = undefined;
        hash.final(&key);
        const slot = &self.entries[key[0] % self.entries.len];
        var deadline: i64 = undefined;
        const cached: ?S = hit: {
            slot.lock.lockUncancelable(io);
            defer slot.lock.unlock(io);
            if (slot.len != 0 and slot.revision == state.meta.revision and now >= slot.computed and now < slot.deadline and eq(&slot.key, &key)) {
                deadline = slot.deadline;
                break :hit try state.a.dupe(u8, slot.bytes[0..slot.len]);
            }
            break :hit null;
        };
        if (cached) |bytes| {
            if (as_json) return bytes;
            return decodeProjection(state.a, bytes, deadline);
        }
        const r = try state.resolve(external, uid, now);
        if (!as_json and r.groups.len < 16) return r;
        const bytes = try r.json(state.a);
        if (bytes.len <= slot.bytes.len) {
            slot.lock.lockUncancelable(io);
            defer slot.lock.unlock(io);
            @memcpy(slot.bytes[0..bytes.len], bytes);
            slot.key = key;
            slot.revision = state.meta.revision;
            slot.computed = now;
            slot.deadline = r.deadline;
            slot.len = bytes.len;
        }
        return if (as_json) bytes else r;
    }
    fn decodeProjection(a: A, bytes: S, deadline: i64) !Resolved {
        var r = try record_reader.parseFromSliceLeaky(Resolved, a, bytes, .{});
        r.deadline = deadline;
        return r;
    }
};

pub const Config = struct {
    resolutions: ResolutionCache,
    runtime: []DirectoryRuntime,
    directories: []const Directory,
    pub fn runtimeFor(self: Config, directory: S) *DirectoryRuntime {
        for (self.directories, 0..) |dir, i| if (eq(dir.directory, directory)) return &self.runtime[i];
        unreachable;
    }
    pub fn parse(a: A, raw: S) !Config {
        const specs = if (std.mem.startsWith(u8, std.mem.trimStart(u8, raw, " \n\r\t"), "["))
            try decode([]const DirectoryConfig, a, raw)
        else
            &[_]DirectoryConfig{try decode(DirectoryConfig, a, raw)};
        if (specs.len == 0) return error.InvalidConfig;
        const dirs = try a.alloc(Directory, specs.len);
        var ids: std.StringHashMapUnmanaged(void) = .empty;
        var tokens: std.StringHashMapUnmanaged(void) = .empty;
        for (specs, dirs) |spec, *dir| {
            dir.* = try spec.compile(a);
            try dir.validate();
            if ((try ids.getOrPut(a, dir.directory)).found_existing) return error.InvalidConfig;
            for (dir.services) |w| if ((try tokens.getOrPut(a, w.token_sha256)).found_existing) return error.InvalidConfig;
        }
        const runtime = try a.alloc(DirectoryRuntime, dirs.len);
        @memset(runtime, .{});
        return .{ .directories = dirs, .runtime = runtime, .resolutions = try .init(a) };
    }
    pub fn lookup(self: Config, directory: S) ?Directory {
        for (self.directories) |dir| if (eq(dir.directory, directory)) return dir;
        return null;
    }
};

pub fn digest(a: A, bytes: S) !S {
    var hash: [32]u8 = undefined;
    Sha.hash(bytes, &hash, .{});
    return a.dupe(u8, &std.fmt.bytesToHex(hash, .lower));
}
pub fn namespace(a: A, dir: S) !S {
    return std.mem.concat(a, u8, &.{ "\x00\x00__antfly_identity_v2__:", dir, ":" });
}

const Meta = struct { issuer: S, stage_seq: u64 = 0, ranked: bool = false, revision: u64 = 0, users: usize = 0, groups: usize = 0, last_group_policy: u64 = 0, retired_head: u64 = 0, retired_tail: u64 = 0, indexed_from: ?u64 = null, detached_head: u64 = 0, detached_tail: u64 = 0 };
const User = struct { id: S, identity: External, user_name: S, active: bool, display_name: S = "", region: S = "" };
const Detached = struct { gid: S, writer: S, epoch: u64, revision: u64, remaining: usize };
const Retirement = struct { uid: S, revision: u64, links: []const Link, last: bool };
// The group external ID is immutable. Roster-only links need no group
// read until a policy changes. Older links fall back to full resolution.
const Link = struct { group: S, writer: S, external_id: S = "", enrolled: u64 = 0, epoch: u64 = 0 };
const Grant = struct { writer: S, source: Source, roles: Strings, expires_at: ?S = null, deadline: ?i64 = null };
// At most one tentative edit per user. A subsequent write folds a published
// edit into links or discards an abandoned one. Publication uses one durable
// bit per ticket, independent of the receipt retention window.
const Staged = struct { ticket: u64, link: Link, remove: bool, revision: u64 };
const Edit = struct { uid: S, adding: bool, enrolled: u64 = 0 };
pub const RosterPlan = struct {
    base: u64,
    ticket: u64,
    group: S,
    writer: S,
    external_id: S,
    epoch: u64,
    carry_epoch: ?u64,
    observed: ?u64,
    edits: []Edit,
    position: usize = 0,
};
const Record = struct { user: User, staged: ?Staged = null, active_since: u64 = 0, generation: u64 = 1, revision: u64, links: []Link = &.{}, grants: []Grant = &.{} };
const Group = struct { id: S, external_id: S, display_name: S, owner: S, policy: u64, writers: []S = &.{}, grants: []Grant = &.{} };
const View = struct { id: S, external_id: S, display_name: S, members: Strings };
const roster_batch_bytes = 2 * 1024 * 1024;
const max_projection_bytes = 4 * 1024 * 1024;
// A quoted 32-digit member ID, plus its array separator.
const max_projection_members = max_projection_bytes / 35;
const Kind = enum { user, group };
const Op = enum { put_user, create_users, put_group, patch_members, remove_group, activate_user, deactivate_user, revoke_credentials, replace_roles };
const Receipt = struct {
    writer: S,
    operation_id: S,
    digest: S,
    op: Op,
    id: S,
    revision: S,
    at: i64,
    ids: ?Strings = null,
    projection: ?Strings = null,
    fn result(r: Receipt, a: A) !S {
        if (r.ids) |items| return encode(a, .{ .ids = items, .revision = r.revision });
        return encode(a, .{ .id = r.id, .revision = r.revision });
    }
};
const Profile = struct { identity: External, user_name: S, display_name: S = "", region: S = "", active: bool };
pub const Resolved = struct {
    user: User,
    groups: Strings,
    group_external_ids: Strings,
    roles: Strings,
    authorization_revision: S,
    credential_generation: S,
    directory_revision: S,
    expires_at: ?S = null,
    deadline: i64 = std.math.maxInt(i64),
    pub fn json(self: Resolved, a: A) !S {
        return std.json.Stringify.valueAlloc(a, .{
            .user = self.user,
            .groups = self.groups,
            .group_external_ids = self.group_external_ids,
            .roles = self.roles,
            .authorization_revision = self.authorization_revision,
            .directory_revision = self.directory_revision,
            .credential_generation = self.credential_generation,
            .expires_at = self.expires_at,
        }, .{ .emit_null_optional_fields = false });
    }
};
pub const Query = struct { after: S = "", revision: S = "", kind: enum { users, groups }, offset: usize = 0, limit: usize = 100, field: S = "", value: S = "", resource_id: S = "", omit_members: bool = false };
const Effective = struct {
    seen: std.StringHashMapUnmanaged(void) = .empty,
    roles: std.ArrayList(S) = .empty,
    deadline: i64 = std.math.maxInt(i64),
    expires: ?S = null,
    fn add(self: *Effective, a: A, grants: []const Grant, now: i64) !void {
        for (grants) |g| {
            if (g.deadline) |d| {
                if (d <= now) continue;
                if (d < self.deadline) {
                    self.deadline = d;
                    self.expires = g.expires_at;
                }
            }
            for (g.roles) |role| if (!(try self.seen.getOrPut(a, role)).found_existing) try self.roles.append(a, role);
        }
    }
};
fn change(comptime T: type, a: A, v: std.json.Value) !T {
    return record_reader.parseFromValueLeaky(T, a, v, .{}) catch return error.Invalid;
}

pub fn Catalog(comptime Tx: type) type {
    return struct {
        const Self = @This();
        a: A,
        tx: *Tx,
        root: S,
        meta: Meta,
        plan: ?RosterPlan = null,
        prepared: ?*const RosterPlan = null,
        ranks: std.StringHashMapUnmanaged(*Rank) = .empty,
        pub fn init(a: A, tx: *Tx, dir: Directory) !Self {
            var self = Self{ .a = a, .tx = tx, .root = try namespace(a, dir.directory), .meta = .{ .issuer = dir.issuer, .ranked = true } };
            if (try self.get(Meta, "meta", "")) |m| {
                if (!eq(m.issuer, dir.issuer)) return error.Forbidden;
                self.meta = m;
            } else {
                // Never silently start an empty catalog over the old preview.
                const old = try std.mem.concat(a, u8, &.{ "\x00\x00__antfly_identity_v1__:", dir.directory, "\x01" });
                if (try self.raw(old) != null) return error.LegacyDirectory;
            }
            return self;
        }
        fn key(self: Self, tag: S, suffix: S) !S {
            return std.mem.concat(self.a, u8, &.{ self.root, tag, ":", suffix });
        }
        fn raw(self: Self, k: S) !?S {
            return self.tx.get(k) catch |err| if (err == error.NotFound) null else err;
        }
        fn get(self: Self, comptime T: type, tag: S, suffix: S) !?T {
            const value = try self.raw(try self.key(tag, suffix)) orelse return null;
            return decode(T, self.a, value) catch return error.Corrupt;
        }
        fn put(self: Self, tag: S, suffix: S, value: anytype) !void {
            try self.tx.put(try self.key(tag, suffix), try encode(self.a, value));
        }
        fn del(self: Self, tag: S, suffix: S) !void {
            try self.tx.delete(try self.key(tag, suffix));
        }
        fn index(self: Self, tag: S, value: S) !?S {
            return self.get(S, tag, try digest(self.a, value));
        }
        fn unique(self: Self, tag: S, value: S, uid: S) !void {
            if (try self.index(tag, value)) |other| {
                if (!eq(other, uid)) return error.Conflict;
            } else try self.put(tag, try digest(self.a, value), uid);
        }
        fn displayKey(self: Self, name: S, uid: S) !S {
            return std.mem.concat(self.a, u8, &.{ try digest(self.a, name), ":", uid });
        }
        fn retirementKey(self: Self, rev: u64, uid: S) !S {
            return std.fmt.allocPrint(self.a, "{d:0>20}:{s}", .{ rev, uid });
        }
        // Partition by the leading byte of the immutable random user ID.
        // An edge's enrollment revision remains unchanged when other members
        // in that partition change. The count includes pending retirements.
        const Edge = struct { uid: S, enrolled: u64 };
        // Epoch zero preserves the original partition keys. Subsequent
        // generations occupy disjoint ranges, even during repeated resets.
        fn partition(self: Self, suffix: S, epoch: u64) !S {
            if (epoch == 0) return suffix;
            return std.fmt.allocPrint(self.a, "v{d}:{s}", .{ epoch, suffix });
        }
        fn rosterEpoch(self: Self, suffix: S) !u64 {
            return try self.get(u64, "roster-epoch", suffix) orelse 0;
        }

        // Merge ordered index entries with just the keys in this
        // projection. Seek over gaps instead of walking a directory backlog.
        fn intersect(self: Self, comptime Value: type, tag: S, keys: []S) !std.StringHashMapUnmanaged(Value) {
            var found: std.StringHashMapUnmanaged(Value) = .empty;
            if (keys.len == 0) return found;
            stable_sort.sort(S, keys, {}, groupLess);
            const prefix = try self.key(tag, "");
            var c = try self.tx.openCursor();
            defer c.close();
            var i: usize = 0;
            var item = try c.seekAtOrAfter(try self.key(tag, keys[0]));
            while (item) |row| {
                if (!std.mem.startsWith(u8, row.key, prefix)) break;
                const suffix = row.key[prefix.len..];
                while (i < keys.len and groupLess({}, keys[i], suffix)) i += 1;
                if (i == keys.len) break;
                if (eq(keys[i], suffix)) {
                    const value = if (Value == Policy)
                        try Policy.read(row.value)
                    else
                        std.fmt.parseInt(u64, row.value, 10) catch return error.Corrupt;
                    try found.put(self.a, keys[i], value);
                    while (i < keys.len and eq(keys[i], suffix)) i += 1;
                    if (i == keys.len) break;
                    item = try c.next();
                } else item = try c.seekAtOrAfter(try self.key(tag, keys[i]));
            }
            return found;
        }
        const Parts = std.StringHashMapUnmanaged(std.ArrayList(Edge));
        fn partKey(self: Self, suffix: S, prefix: S) !S {
            return std.mem.concat(self.a, u8, &.{ suffix, prefix });
        }
        fn writePart(self: Self, key_suffix: S, edges: []const Edge) !void {
            if (edges.len == 0) return self.del("roster-part", key_suffix);
            try self.put("roster-part", key_suffix, edges);
        }
        fn visibleRoster(self: Self, gid: S, writer: S, limit: usize) ![]S {
            const suffix = try std.mem.concat(self.a, u8, &.{ gid, writer });
            var out: std.ArrayList(S) = .empty;
            var stamps: std.ArrayList(u64) = .empty;
            const jobs = self.meta.retired_tail - self.meta.retired_head;
            const pending = jobs != 0;
            if (try self.get(usize, "roster-count", suffix)) |count| {
                // At most one edge per cleanup job can be hidden from this
                // roster. Reject a proven overflow before opening a cursor.
                if (count -| jobs > limit) return error.TooLarge;
                const prefix = try self.key("roster-part", try self.partition(suffix, try self.rosterEpoch(suffix)));
                var cursor = try self.tx.openCursor();
                defer cursor.close();
                var scratch = std.heap.ArenaAllocator.init(self.a);
                defer scratch.deinit();
                var seen: usize = 0;
                var item = try cursor.seekAtOrAfter(prefix);
                while (item) |row| : (item = try cursor.next()) {
                    if (!std.mem.startsWith(u8, row.key, prefix)) break;
                    // A very large retirement backlog may still leave a
                    // small visible roster. Filter these partitions one at
                    // a time. Normal rosters use a single index intersection.
                    if (count > limit) {
                        _ = scratch.reset(.retain_capacity);
                        var part = self;
                        part.a = scratch.allocator();
                        const edges = try decode([]Edge, part.a, row.value);
                        seen += edges.len;
                        const uids = try part.a.alloc(S, edges.len);
                        const enrolled = try part.a.alloc(u64, edges.len);
                        for (edges, uids, enrolled) |edge, *uid, *stamp| {
                            uid.* = edge.uid;
                            stamp.* = edge.enrolled;
                        }
                        const live = try part.filterRetired(uids, enrolled);
                        if (live.len > limit - out.items.len) return error.TooLarge;
                        for (live) |uid| try out.append(self.a, try self.a.dupe(u8, uid));
                        continue;
                    }
                    const edges = try decode([]Edge, self.a, row.value);
                    for (edges) |edge| {
                        try out.append(self.a, edge.uid);
                        if (pending) try stamps.append(self.a, edge.enrolled);
                    }
                }
                if (count > limit) {
                    if (seen != count) return error.Corrupt;
                    return out.items;
                }
                if (out.items.len != count) return error.Corrupt;
            } else {
                const members = try self.get([]S, "roster", suffix) orelse return &.{};
                if (members.len -| jobs > limit) return error.TooLarge;
                if (!pending) return members;
                out = .fromOwnedSlice(members);
                const stamp = try self.get(u64, "roster-rev", suffix) orelse 0;
                try stamps.appendNTimes(self.a, stamp, members.len);
            }
            if (!pending or out.items.len == 0) return out.items;
            const live = try self.filterRetired(out.items, stamps.items);
            if (live.len > limit) return error.TooLarge;
            return live;
        }
        fn filterRetired(self: Self, uids: []S, stamps: []const u64) ![]S {
            const retired = try self.intersect(u64, "retired-user", try self.a.dupe(S, uids));
            const legacy = self.meta.retired_head < (self.meta.indexed_from orelse self.meta.retired_tail);
            var kept: usize = 0;
            for (uids, stamps) |uid, enrolled| {
                if ((retired.get(uid) orelse 0) > enrolled) continue;
                // Pre-index queue entries can be checked against each
                // candidate's authoritative activity, without scanning jobs.
                if (legacy) {
                    const user = try self.loadUser(uid);
                    if (!user.user.active or user.active_since > enrolled) continue;
                }
                uids[kept] = uid;
                kept += 1;
            }
            return uids[0..kept];
        }
        fn loadUser(self: Self, uid: S) !Record {
            return self.readUser(uid, null);
        }
        fn readUser(self: Self, uid: S, size: ?*usize) !Record {
            if (!id(uid)) return error.Invalid;
            const data = try self.raw(try self.key("user", uid)) orelse return error.Missing;
            if (size) |n| n.* = data.len;
            var rec = decode(Record, self.a, data) catch return error.Corrupt;
            if (rec.staged) |edit| {
                rec.staged = null;
                const bits = try self.get(u64, "published", try decimal(self.a, edit.ticket / 64)) orelse 0;
                if (bits & ticketBit(edit.ticket) != 0) try self.installLink(&rec, edit);
            }
            return rec;
        }
        fn ticketBit(ticket: u64) u64 {
            return @as(u64, 1) << @truncate(ticket);
        }
        fn installLink(self: Self, rec: *Record, edit: Staged) !void {
            rec.revision = edit.revision;
            for (rec.links, 0..) |link, i| {
                if (eq(link.group, edit.link.group) and eq(link.writer, edit.link.writer)) {
                    if (edit.remove) remove(&rec.links, i) else rec.links[i] = edit.link;
                    return;
                }
            }
            if (edit.remove) return error.Corrupt;
            try append(self.a, &rec.links, edit.link);
        }
        fn loadGroup(self: Self, gid: S) !Group {
            if (!id(gid)) return error.Invalid;
            return try self.get(Group, "group", gid) orelse error.Missing;
        }
        // Only groups that have had a role change have a group-policy key.
        // Retain the key even after the last grant is removed. Intersect the
        // ordered index with older inline links in this same read snapshot.
        // Seek across unrelated policies and skip entire gaps between keys.
        const Policy = struct {
            revision: u64,
            grants: bool,

            fn read(value: S) !Policy {
                // Older markers were decimal revisions with unknown grants.
                if (value.len != 0 and std.ascii.isDigit(value[0]))
                    return .{ .revision = std.fmt.parseInt(u64, value, 10) catch return error.Corrupt, .grants = true };
                if (value.len != 9 or value[0] > 1) return error.Corrupt;
                return .{ .revision = std.mem.readInt(u64, value[1..9], .little), .grants = value[0] != 0 };
            }
        };
        const PolicySet = std.StringHashMapUnmanaged(Policy);
        fn groupLess(_: void, left: S, right: S) bool {
            return std.mem.lessThan(u8, left, right);
        }
        fn changedPolicies(self: Self, links: []const Link) !PolicySet {
            var candidates: std.ArrayList(S) = .empty;
            for (links) |link| {
                if (link.external_id.len == 0 or link.enrolled < self.meta.last_group_policy)
                    try candidates.append(self.a, link.group);
            }
            return self.intersect(Policy, "group-policy", candidates.items);
        }

        // A detached generation stops contributing immediately. Fold its
        // revision into the user both here and during physical cleanup.
        fn activeLinks(self: Self, rec: *Record) !void {
            if (self.meta.detached_head == self.meta.detached_tail or rec.links.len == 0) return;
            const keys = try self.a.alloc(S, rec.links.len);
            for (rec.links, keys) |link, *k| k.* = try self.partition(try std.mem.concat(self.a, u8, &.{ link.group, link.writer }), link.epoch);
            const detached = try self.intersect(u64, "detached", try self.a.dupe(S, keys));
            var kept: usize = 0;
            for (rec.links, keys) |link, k| {
                if (detached.get(k)) |stamp| {
                    rec.revision = @max(rec.revision, stamp);
                    continue;
                }
                rec.links[kept] = link;
                kept += 1;
            }
            rec.links = rec.links[0..kept];
        }
        // Every stamp is drawn from the same monotonic directory sequence.
        // Removing a membership stamps its user, so the former maximum cannot
        // return after removal. Group policy writes never fan out to members.
        pub fn effectiveRevision(self: Self, uid: S) !u64 {
            return self.accountRevision(try self.loadUser(uid));
        }
        fn accountRevision(self: Self, record: Record) !u64 {
            var rec = record;
            try self.activeLinks(&rec);
            if (!rec.user.active) return error.Missing;
            const policies = try self.changedPolicies(rec.links);
            var rev = rec.revision;
            for (rec.links) |link| {
                if (policies.get(link.group)) |policy| {
                    rev = @max(rev, policy.revision);
                } else if (link.external_id.len == 0) {
                    rev = @max(rev, (try self.loadGroup(link.group)).policy);
                }
            }
            return rev;
        }
        pub fn checkAccount(self: Self, uid: S, generation: S, revision: S) !void {
            const rec = try self.loadUser(uid);
            if (!rec.user.active or !eq(generation, try decimal(self.a, rec.generation)) or
                !eq(revision, try decimal(self.a, try self.accountRevision(rec)))) return error.Conflict;
        }
        pub fn resolve(self: Self, external: ?External, uid: ?S, now: i64) !Resolved {
            const principal = if (external) |e| blk: {
                if (!eq(self.meta.issuer, e.issuer)) return error.Missing;
                break :blk try self.index("subject", e.subject) orelse return error.Missing;
            } else uid orelse return error.Invalid;
            var rec = try self.loadUser(principal);
            try self.activeLinks(&rec);
            if (!rec.user.active or (external != null and !external.?.eql(rec.user.identity))) return error.Missing;
            var effective = Effective{};
            try effective.add(self.a, rec.grants, now);
            var groups: std.ArrayList(S) = .empty;
            var names: std.ArrayList(S) = .empty;
            const policies = try self.changedPolicies(rec.links);
            var rev = rec.revision;
            var seen: std.StringHashMapUnmanaged(void) = .empty;
            for (rec.links) |link| {
                if ((try seen.getOrPut(self.a, link.group)).found_existing) continue;
                const policy = policies.get(link.group);
                if (policy) |stamp| rev = @max(rev, stamp.revision);
                if (link.external_id.len != 0 and (policy == null or !policy.?.grants)) {
                    try groups.append(self.a, link.group);
                    try names.append(self.a, link.external_id);
                    continue;
                }
                const g = try self.loadGroup(link.group);
                rev = @max(rev, g.policy);
                try groups.append(self.a, g.id);
                try names.append(self.a, g.external_id);
                try effective.add(self.a, g.grants, now);
            }
            return .{ .user = rec.user, .authorization_revision = try decimal(self.a, rev), .directory_revision = try decimal(self.a, self.meta.revision), .credential_generation = try decimal(self.a, rec.generation), .groups = groups.items, .group_external_ids = names.items, .roles = effective.roles.items, .expires_at = effective.expires, .deadline = effective.deadline };
        }

        // Two radix levels give exact offsets without discarding all
        // preceding keys. Each sparse node has at most 256 counters and
        // is read and written only once per transaction, including batches.
        const Rank = struct {
            counts: [256]u64 = @splat(0),
            fn locate(self: *const Rank, skip: *usize) !u8 {
                for (self.counts, 0..) |n, i| {
                    if (skip.* < n) return @intCast(i);
                    skip.* -= @intCast(n);
                }
                return error.Corrupt;
            }
            fn total(self: *const Rank) usize {
                var n: usize = 0;
                for (self.counts) |count| n += @intCast(count);
                return n;
            }
        };
        fn readRank(self: Self, prefix: S) !?*Rank {
            const data = try self.raw(try self.key("rank", prefix[self.root.len..])) orelse return null;
            if (data.len % 9 != 0 or data.len > 256 * 9) return error.Corrupt;
            const node = try self.a.create(Rank);
            node.* = .{};
            var pos: usize = 0;
            while (pos < data.len) : (pos += 9) {
                node.counts[data[pos]] = std.mem.readInt(u64, data[pos + 1 ..][0..8], .little);
            }
            return node;
        }
        fn incrementRank(self: *Self, prefix: S, uid: S, insert: bool) !void {
            for ([_]usize{ 0, 2 }) |depth| {
                const key_prefix = try std.mem.concat(self.a, u8, &.{ prefix, uid[0..depth] });
                const cached = try self.ranks.getOrPut(self.a, key_prefix);
                if (!cached.found_existing) {
                    cached.value_ptr.* = try self.readRank(key_prefix) orelse blk: {
                        const fresh = try self.a.create(Rank);
                        fresh.* = .{};
                        // Before the first write to an older unindexed range,
                        // count its existing keys in this same transaction.
                        if (!self.meta.ranked) {
                            var cursor = try self.tx.openCursor();
                            defer cursor.close();
                            cursor.setKeysOnly();
                            var item = try cursor.seekAtOrAfter(key_prefix);
                            while (item) |row| : (item = try cursor.next()) {
                                if (!std.mem.startsWith(u8, row.key, key_prefix)) break;
                                if (row.key.len != prefix.len + 32) return error.Corrupt;
                                fresh.counts[try std.fmt.parseInt(u8, row.key[key_prefix.len..][0..2], 16)] += 1;
                            }
                        }
                        break :blk fresh;
                    };
                }
                const n = &cached.value_ptr.*.counts[try std.fmt.parseInt(u8, uid[depth..][0..2], 16)];
                if (!insert and n.* == 0) return error.Corrupt;
                n.* = if (insert) n.* + 1 else n.* - 1;
            }
        }
        fn flushRanks(self: *Self) !void {
            var it = self.ranks.iterator();
            while (it.next()) |entry| {
                const k = try self.key("rank", entry.key_ptr.*[self.root.len..]);
                var data: std.ArrayList(u8) = .empty;
                for (entry.value_ptr.*.counts, 0..) |n, i| {
                    if (n == 0) continue;
                    const bytes = try data.addManyAsSlice(self.a, 9);
                    bytes[0] = @intCast(i);
                    std.mem.writeInt(u64, bytes[1..9], n, .little);
                }
                if (data.items.len == 0) try self.tx.delete(k) else try self.tx.put(k, data.items);
            }
            self.ranks = .empty;
        }
        fn indexDisplay(self: *Self, tag: S, name: S, uid: S, insert: bool) !void {
            const prefix = try self.key(tag, try self.displayKey(name, ""));
            try self.incrementRank(prefix, uid, insert);
            const k = try std.mem.concat(self.a, u8, &.{ prefix, uid });
            if (insert) try self.tx.put(k, "true") else try self.tx.delete(k);
        }
        fn rankStart(self: Self, prefix: S, root_node: *const Rank, skip: *usize) !S {
            const top = try root_node.locate(skip);
            const first = try std.mem.concat(self.a, u8, &.{ prefix, &std.fmt.bytesToHex([_]u8{top}, .lower) });
            const child = try self.readRank(first) orelse {
                if (self.meta.ranked) return error.Corrupt;
                return first;
            };
            const second = try child.locate(skip);
            return std.mem.concat(self.a, u8, &.{ first, &std.fmt.bytesToHex([_]u8{second}, .lower) });
        }

        fn page(self: Self, comptime T: type, writer: Writer, q: Query) !S {
            const users = T == User;
            const tag = if (users) "user" else "group";
            const display = if (users) "user-display" else "group-display";
            const by_display = eq(q.field, "displayname");
            const a = self.a;
            var ids: std.ArrayList(S) = .empty;
            var total: usize = 0;
            if (eq(q.field, "id") or q.resource_id.len > 0 or eq(q.field, "externalid") or eq(q.field, "username")) {
                const candidate: ?S = if (q.resource_id.len != 0) q.resource_id else if (eq(q.field, "id")) q.value else if (eq(q.field, "username"))
                    if (users) try self.index("username", q.value) else null
                else
                    try self.index(if (users) "subject" else "external", q.value);
                if (candidate) |uid| if (id(uid) and try self.raw(try self.key(tag, uid)) != null) {
                    total = 1;
                    if (q.offset == 0 and q.limit != 0) try ids.append(a, uid);
                };
            } else {
                const prefix = if (by_display) try self.key(display, try self.displayKey(q.value, "")) else try self.key(tag, "");
                const ranked = if (by_display or q.offset != 0) try self.readRank(prefix) else null;
                const count_display = by_display and ranked == null and !self.meta.ranked;
                total = if (by_display) (if (ranked) |node| node.total() else 0) else if (users) self.meta.users else self.meta.groups;
                if (count_display or (q.limit != 0 and q.offset < total)) {
                    var cursor = try self.tx.openCursor();
                    defer cursor.close();
                    cursor.setKeysOnly();
                    var skip = q.offset;
                    const start = if (q.after.len != 0 and !count_display)
                        try std.mem.concat(a, u8, &.{ prefix, q.after, "\x00" })
                    else if (ranked != null and skip > 0)
                        try self.rankStart(prefix, ranked.?, &skip)
                    else
                        prefix;
                    var item = try cursor.seekAtOrAfter(start);
                    while (item) |row| : (item = try cursor.next()) {
                        if (!std.mem.startsWith(u8, row.key, prefix)) break;
                        if (count_display) total += 1;
                        const uid = row.key[prefix.len..];
                        if (skip > 0) {
                            skip -= 1;
                            continue;
                        }
                        if (count_display and q.after.len != 0 and !groupLess({}, q.after, uid)) continue;
                        if (ids.items.len < q.limit) try ids.append(a, try a.dupe(u8, uid));
                        if (!count_display and ids.items.len == q.limit) break;
                    }
                }
            }
            // Encode at most a page plus one candidate. A short page still
            // reports the full match count, so offset + items.len resumes it.
            var out: std.Io.Writer.Allocating = .init(a);
            const stream = &out.writer;
            try stream.print("{{\"revision\":\"{d}\",\"total\":{d},\"items\":[", .{ self.meta.revision, total });
            var scratch = std.heap.ArenaAllocator.init(a);
            defer scratch.deinit();
            var observed: usize = 0;
            for (ids.items, 0..) |uid, i| {
                // A read snapshot retains raw values. Bound hidden policy
                // data too and skip decoding links, grants and staged edits.
                if (observed >= max_projection_bytes) break;
                if (!id(uid)) return error.Corrupt;
                const raw_record = try self.raw(try self.key(tag, uid)) orelse return error.Missing;
                observed += raw_record.len;
                const Fields = if (users) struct { user: User } else struct { id: S, external_id: S, display_name: S };
                const fields = record_reader.parseFromSliceLeaky(Fields, a, raw_record, .{ .ignore_unknown_fields = true }) catch return error.Corrupt;
                const before = stream.end;
                if (i != 0) try stream.writeByte(',');
                if (users) {
                    try std.json.Stringify.value(fields.user, .{}, stream);
                } else {
                    // Release hidden edges after encoding each group.
                    _ = scratch.reset(.retain_capacity);
                    var group = self;
                    group.a = scratch.allocator();
                    const members: Strings = if (q.omit_members) &.{} else group.visibleRoster(uid, writer.authority, (max_projection_bytes - stream.end) / 35) catch |err| {
                        if (err != error.TooLarge or i == 0) return err;
                        stream.end = before;
                        break;
                    };
                    try std.json.Stringify.value(T{ .id = fields.id, .external_id = fields.external_id, .display_name = fields.display_name, .members = members }, .{}, stream);
                }
                if (stream.end + 2 > max_projection_bytes) {
                    if (i == 0) return error.TooLarge;
                    stream.end = before;
                    break;
                }
            }
            try stream.writeAll("]}");
            return out.written();
        }
        pub fn list(self: Self, w: Writer, q: Query) !S {
            try w.require("identity.read");
            if (q.after.len != 0 and (!id(q.after) or q.offset != 0 or q.resource_id.len != 0 or !has(&.{ "", "displayname" }, q.field) or q.revision.len == 0)) return error.Invalid;
            if (q.revision.len != 0 and !eq(q.revision, try decimal(self.a, self.meta.revision))) return error.Conflict;
            if (q.limit > 200 or (q.resource_id.len > 0 and (!id(q.resource_id) or q.field.len > 0)) or !has(&.{ "", "externalid", "username", "displayname", "id" }, q.field)) return error.Invalid;
            return switch (q.kind) {
                .users => self.page(User, w, q),
                .groups => self.page(View, w, q),
            };
        }

        fn storeGroup(self: Self, g: Group) !void {
            try self.put("group", g.id, g);
        }
        fn replaceRoster(self: *Self, g: *Group, writer: S, members: Strings, observed: ?u64) !void {
            if (members.len == 0) return self.detachRoster(g, writer);
            const suffix = try std.mem.concat(self.a, u8, &.{ g.id, writer });
            // Detaching rewrites every retained user. Only do that when
            // the new roster is smaller than the minimum removal set.
            const count = try self.get(usize, "roster-count", suffix) orelse 0;
            if (count > members.len + 1024 and count > 2 * members.len) {
                const prior = try self.rosterEpoch(suffix);
                try self.detachRoster(g, writer);
                return self.patchRoster(g, writer, members, &.{}, observed, prior);
            }
            const old = try self.visibleRoster(g.id, writer, std.math.maxInt(usize));
            var next: std.StringHashMapUnmanaged(bool) = .empty;
            for (members) |uid| {
                if (!id(uid) or next.contains(uid)) return error.Invalid;
                try next.put(self.a, uid, false);
            }
            var additions: std.ArrayList(S) = .empty;
            var removals: std.ArrayList(S) = .empty;
            for (old) |uid| {
                if (next.getPtr(uid)) |unchanged| {
                    unchanged.* = true;
                } else try removals.append(self.a, uid);
            }
            for (members) |uid| if (!next.get(uid).?) {
                try additions.append(self.a, uid);
            };
            try self.patchRoster(g, writer, additions.items, removals.items, observed, null);
        }

        fn editUser(self: Self, plan: RosterPlan, edit: *Edit, staging: bool) !usize {
            // Even an unchanged member contributes its observed value to
            // the replicated read set. Bound both reads and rewrites.
            var observed_bytes: usize = 0;
            var rec = self.readUser(edit.uid, &observed_bytes) catch |err| {
                if (err == error.Missing and !edit.adding) return 0;
                return if (err == error.Missing) error.Invalid else err;
            };
            var prior: ?Link = null;
            for (rec.links) |link| {
                if (eq(link.writer, plan.writer) and eq(link.group, plan.group)) {
                    if (link.epoch == plan.epoch or link.epoch == plan.carry_epoch) prior = link;
                    break;
                }
            }
            const revision = plan.base + 1;
            var link = prior orelse Link{ .writer = plan.writer, .group = plan.group, .external_id = plan.external_id, .enrolled = revision };
            if (edit.adding) {
                if (plan.observed) |at| if (rec.active_since > at or !rec.user.active) return error.Conflict;
                if (!rec.user.active) return error.Invalid;
                edit.enrolled = link.enrolled;
                if (prior != null and link.epoch == plan.epoch) return observed_bytes;
                link.epoch = plan.epoch;
            } else if (prior == null) return observed_bytes;
            // Migrating a retained link into a new epoch preserves authority.
            const change_ = Staged{ .ticket = plan.ticket, .link = link, .remove = !edit.adding, .revision = if (edit.adding and prior != null) rec.revision else revision };
            if (staging) rec.staged = change_ else try self.installLink(&rec, change_);
            const data = try encode(self.a, rec);
            try self.tx.put(try self.key("user", edit.uid), data);
            return @max(observed_bytes, data.len);
        }

        pub fn checkPlan(self: Self, plan: RosterPlan) !void {
            if (self.meta.revision != plan.base or self.meta.stage_seq != plan.ticket) return error.CatalogContention;
        }

        // Each batch observes the catalog fence. A new preparation, a logical
        // write or a maintenance pass invalidates any interrupted publisher.
        pub fn prepareBatch(self: *Self, plan: *RosterPlan) !void {
            try self.checkPlan(plan.*);
            if (plan.position == 0) {
                self.meta.stage_seq = try std.math.add(u64, self.meta.stage_seq, 1);
                plan.ticket = self.meta.stage_seq;
                try self.put("meta", "", self.meta);
            }
            var bytes: usize = 0;
            const stop = @min(plan.position + 1024, plan.edits.len);
            while (plan.position < stop and bytes < roster_batch_bytes) : (plan.position += 1) {
                bytes += try self.editUser(plan.*, &plan.edits[plan.position], true);
            }
        }

        fn patchRoster(self: *Self, g: *Group, writer: S, additions: Strings, removals: Strings, observed: ?u64, carry_epoch: ?u64) !void {
            const a = self.a;
            const suffix = try std.mem.concat(a, u8, &.{ g.id, writer });
            const epoch = try self.rosterEpoch(suffix);
            const base = try self.partition(suffix, epoch);
            var parts: Parts = .empty;
            const existing = try self.get(usize, "roster-count", suffix);
            var count: usize = existing orelse 0;
            if (existing == null and has(g.writers, writer)) {
                const old = try self.visibleRoster(g.id, writer, std.math.maxInt(usize));
                for (old) |uid| {
                    const entry = try parts.getOrPut(a, uid[0..2]);
                    if (!entry.found_existing) entry.value_ptr.* = .empty;
                    try entry.value_ptr.append(a, .{ .uid = uid, .enrolled = self.meta.revision });
                }
                count = old.len;
                try self.del("roster", suffix);
                try self.del("roster-rev", suffix);
            }
            // Last-state deltas are disjoint. Each touched user and segment
            // is observed once and committed under the same resource fence.
            var changes: std.StringHashMapUnmanaged(bool) = .empty;
            for ([_]Strings{ removals, additions }, 0..) |ids, index_| {
                for (ids) |uid| {
                    if (!id(uid) or changes.contains(uid)) return error.Invalid;
                    try changes.put(a, uid, index_ == 1);
                    const entry = try parts.getOrPut(a, uid[0..2]);
                    if (!entry.found_existing) {
                        entry.value_ptr.* = .empty;
                        if (existing != null) {
                            const part = try self.partKey(base, uid[0..2]);
                            if (try self.get([]Edge, "roster-part", part)) |edges| entry.value_ptr.* = .fromOwnedSlice(edges);
                        }
                    }
                }
            }
            var iter = parts.iterator();
            while (iter.next()) |part| {
                var kept: usize = 0;
                const edges = part.value_ptr;
                for (edges.items) |edge| {
                    if (!changes.contains(edge.uid)) {
                        edges.items[kept] = edge;
                        kept += 1;
                    }
                }
                count -= edges.items.len - kept;
                edges.items.len = kept;
            }
            if (changes.count() != 0) {
                const prepared = self.prepared;
                const plan = prepared orelse blk: {
                    const edits = try a.alloc(Edit, changes.count());
                    var it = changes.iterator();
                    for (edits) |*edit| {
                        const e = it.next().?;
                        edit.* = .{ .uid = e.key_ptr.*, .adding = e.value_ptr.* };
                    }
                    self.plan = .{
                        .base = self.meta.revision - 1,
                        .ticket = self.meta.stage_seq,
                        .group = g.id,
                        .writer = writer,
                        .epoch = epoch,
                        .carry_epoch = carry_epoch,
                        .observed = observed,
                        .external_id = if (g.grants.len == 0 and g.external_id.len <= 96) g.external_id else "",
                        .edits = edits,
                    };
                    // Allow for a previous publication read per user, roster
                    // partitions and indexes within the 4096-key Raft limit.
                    if (edits.len > 1536) return error.NeedsPreparation;
                    break :blk &self.plan.?;
                };
                if (prepared != null) {
                    if (plan.position != plan.edits.len or plan.edits.len != changes.count() or
                        !eq(plan.group, g.id) or !eq(plan.writer, writer) or plan.epoch != epoch or
                        plan.carry_epoch != carry_epoch) return error.CatalogContention;
                    const slot = try decimal(a, plan.ticket / 64);
                    const bits = try self.get(u64, "published", slot) orelse 0;
                    try self.put("published", slot, bits | ticketBit(plan.ticket));
                }
                var bytes: usize = 0;
                for (plan.edits) |*edit| {
                    if (prepared == null) {
                        // Bound the first attempt too. Waiting for commit to
                        // reject it would retain every decoded profile here.
                        if (bytes >= roster_batch_bytes) return error.NeedsPreparation;
                        bytes += try self.editUser(plan.*, edit, false);
                    } else if (changes.get(edit.uid) != edit.adding) return error.CatalogContention;
                    if (edit.adding) {
                        try parts.getPtr(edit.uid[0..2]).?.append(a, .{ .uid = edit.uid, .enrolled = edit.enrolled });
                        count += 1;
                    }
                }
            }
            iter = parts.iterator();
            while (iter.next()) |part| {
                try self.writePart(try self.partKey(base, part.key_ptr.*), part.value_ptr.items);
            }
            if (count != 0) {
                if (!has(g.writers, writer)) try append(a, &g.writers, writer);
                if (existing != count) try self.put("roster-count", suffix, count);
            } else if (has(g.writers, writer)) try self.dropRoster(g, writer, suffix);
        }
        // Switch only this writer's generation. No member record is read
        // on the clear/delete path, regardless of the roster's size.
        fn detachRoster(self: *Self, g: *Group, writer: S) !void {
            if (!has(g.writers, writer)) return;
            const a = self.a;
            const suffix = try std.mem.concat(a, u8, &.{ g.id, writer });
            if (try self.get(usize, "roster-count", suffix) == null)
                try self.patchRoster(g, writer, &.{}, &.{}, null, null); // one-time legacy split
            const count = try self.get(usize, "roster-count", suffix) orelse return;
            const epoch = try self.rosterEpoch(suffix);
            const base = try self.partition(suffix, epoch);
            const slot = try decimal(a, self.meta.detached_tail);
            self.meta.detached_tail = try std.math.add(u64, self.meta.detached_tail, 1);
            try self.put("detach-job", slot, Detached{ .gid = g.id, .writer = writer, .epoch = epoch, .revision = self.meta.revision, .remaining = count });
            try self.put("detached", base, self.meta.revision);
            try self.put("roster-epoch", suffix, self.meta.revision);
            try self.dropRoster(g, writer, suffix);
        }

        fn collectDetached(self: *Self) !usize {
            if (self.meta.detached_head == self.meta.detached_tail) return 0;
            const a = self.a;
            const slot = try decimal(a, self.meta.detached_head);
            var job = try self.get(Detached, "detach-job", slot) orelse return error.Corrupt;
            const suffix = try std.mem.concat(a, u8, &.{ job.gid, job.writer });
            const base = try self.partition(suffix, job.epoch);
            const prefix = try self.key("roster-part", base);
            // First capture a bounded batch from an immutable range. Close
            // the cursor before editing the transaction's write set.
            const Part = struct { key_suffix: S, edges: []Edge, take: usize };
            var parts: std.ArrayList(Part) = .empty;
            var count: usize = 0;
            {
                var c = try self.tx.openCursor();
                defer c.close();
                var item = try c.seekAtOrAfter(prefix);
                while (item) |row| : (item = try c.next()) {
                    if (!std.mem.startsWith(u8, row.key, prefix)) break;
                    const edges = try decode([]Edge, a, row.value);
                    const take = @min(64 - count, edges.len);
                    if (take == 0) return error.Corrupt;
                    try parts.append(a, .{ .key_suffix = try self.partKey(base, row.key[prefix.len..]), .edges = edges, .take = take });
                    count += take;
                    if (count == 64) break;
                }
            }
            if (count == 0 or count > job.remaining) return error.Corrupt;
            // Every observed user contributes to the Raft preconditions,
            // including users who re-enrolled and need no rewrite.
            var bytes: usize = 0;
            count = 0;
            for (parts.items) |part| {
                var taken: usize = 0;
                for (part.edges[0..part.take]) |edge| {
                    taken += 1;
                    var size: usize = 0;
                    var rec = try self.readUser(edge.uid, &size);
                    for (rec.links, 0..) |link, i| {
                        if (link.epoch == job.epoch and eq(link.group, job.gid) and eq(link.writer, job.writer)) {
                            remove(&rec.links, i);
                            rec.revision = @max(rec.revision, job.revision);
                            const data = try encode(a, rec);
                            size = @max(size, data.len);
                            try self.tx.put(try self.key("user", edge.uid), data);
                            break;
                        }
                    }
                    bytes += size;
                    if (bytes >= 1 << 20) break;
                }
                count += taken;
                try self.writePart(part.key_suffix, part.edges[taken..]);
                if (bytes >= 1 << 20) break;
            }
            job.remaining -= count;
            if (job.remaining == 0) {
                try self.del("detached", base);
                try self.del("detach-job", slot);
                self.meta.detached_head += 1;
            } else try self.put("detach-job", slot, job);
            return count;
        }

        fn dropRoster(self: Self, g: *Group, writer: S, suffix: S) !void {
            for (g.writers, 0..) |other, i| {
                if (eq(writer, other)) {
                    remove(&g.writers, i);
                    break;
                }
            }
            try self.del("roster-count", suffix);
            try self.del("roster", suffix);
            try self.del("roster-rev", suffix);
        }

        // Drain a bounded FIFO batch independently of provisioning. All reads,
        // including roster versions, are commit preconditions. Do not advance
        // policy revisions or overwrite a later explicit re-enrollment.
        pub fn collect(self: *Self) !Result {
            const limit = 8;
            var processed: usize = 0;
            while (processed < limit and self.meta.retired_head != self.meta.retired_tail) {
                const slot = try decimal(self.a, self.meta.retired_head);
                var job = try self.get(Retirement, "cleanup", slot) orelse return error.Corrupt;
                if (job.links.len == 0) return error.Corrupt;
                const count = @min(job.links.len, limit - processed);
                for (job.links[0..count]) |link| {
                    const suffix = try std.mem.concat(self.a, u8, &.{ link.group, link.writer });
                    if (try self.rosterEpoch(suffix) != link.epoch) continue;
                    if (try self.get(usize, "roster-count", suffix)) |total| {
                        const part = try self.partKey(try self.partition(suffix, link.epoch), job.uid[0..2]);
                        var edges = try self.get([]Edge, "roster-part", part) orelse continue;
                        for (edges, 0..) |edge, i| {
                            if (eq(edge.uid, job.uid) and edge.enrolled < job.revision) {
                                remove(&edges, i);
                                try self.writePart(part, edges);
                                if (total > 1) {
                                    try self.put("roster-count", suffix, total - 1);
                                } else if (try self.get(Group, "group", link.group)) |existing| {
                                    var group = existing;
                                    try self.dropRoster(&group, link.writer, suffix);
                                    try self.storeGroup(group);
                                } else try self.del("roster-count", suffix);
                                break;
                            }
                        }
                        continue;
                    }
                    if ((try self.get(u64, "roster-rev", suffix) orelse 0) > job.revision) continue;
                    var members = try self.get([]S, "roster", suffix) orelse continue;
                    if (members.len == 0) continue;
                    for (members, 0..) |uid, i| {
                        if (eq(uid, job.uid)) {
                            remove(&members, i);
                            break;
                        }
                    } else continue;
                    if (members.len > 0) {
                        try self.put("roster", suffix, members);
                    } else if (try self.get(Group, "group", link.group)) |existing| {
                        var group = existing;
                        try self.dropRoster(&group, link.writer, suffix);
                        try self.storeGroup(group);
                    } else {
                        try self.del("roster", suffix);
                        try self.del("roster-rev", suffix);
                    }
                }
                processed += count;
                job.links = job.links[count..];
                if (job.links.len == 0) {
                    try self.del("cleanup", slot);
                    if (job.last) {
                        if (self.meta.retired_head < (self.meta.indexed_from orelse self.meta.retired_tail))
                            try self.del("retired", try self.retirementKey(job.revision, job.uid))
                        else if ((try self.get(u64, "retired-user", job.uid) orelse 0) == job.revision)
                            try self.del("retired-user", job.uid);
                    }
                    self.meta.retired_head += 1;
                } else try self.put("cleanup", slot, job);
            }
            processed += try self.collectDetached();
            if (processed != 0) {
                self.meta.stage_seq = try std.math.add(u64, self.meta.stage_seq, 1);
                try self.put("meta", "", self.meta);
            }
            return .{ .changed = processed != 0, .body = try encode(self.a, .{ .processed = processed, .more = self.meta.retired_head != self.meta.retired_tail or self.meta.detached_head != self.meta.detached_tail }) };
        }

        fn lifecycle(self: *Self, rec: *Record, event: model.Account.Change) !void {
            var account = model.Account{ .active = rec.user.active, .id = undefined, .credential_generation = rec.generation, .authorization_revision = rec.revision };
            _ = try std.fmt.hexToBytes(&account.id, rec.user.id);
            const updated = try account.changed(rec.revision, event);
            if (updated.active == rec.user.active and updated.credential_generation == rec.generation) return;
            if (updated.active and !rec.user.active) rec.active_since = self.meta.revision;
            rec.user.active = updated.active;
            rec.generation = updated.credential_generation;
            rec.revision = self.meta.revision;
            if (!updated.active and rec.links.len != 0) {
                // Persist only references. Small chunks also bound the bytes
                // a maintenance transaction must copy for a high fan-out user.
                if (self.meta.indexed_from == null) self.meta.indexed_from = self.meta.retired_tail;
                var links = rec.links;
                while (links.len != 0) {
                    const slot = try decimal(self.a, self.meta.retired_tail);
                    self.meta.retired_tail = try std.math.add(u64, self.meta.retired_tail, 1);
                    const count = @min(links.len, 128);
                    try self.put("cleanup", slot, Retirement{ .uid = rec.user.id, .revision = self.meta.revision, .links = links[0..count], .last = count == links.len });
                    links = links[count..];
                }
                try self.put("retired-user", rec.user.id, self.meta.revision);
                rec.links = &.{};
            }
        }
        fn putUser(self: *Self, p: Profile, existing: ?S, uid: S) !void {
            if (!eq(self.meta.issuer, p.identity.issuer)) return error.Forbidden;
            if (p.identity.subject.len == 0 or p.user_name.len == 0 or !id(uid)) return error.Invalid;
            const user = User{ .id = uid, .identity = p.identity, .active = p.active, .user_name = p.user_name, .display_name = p.display_name, .region = p.region };
            var rec = Record{ .user = user, .revision = self.meta.revision };
            if (existing != null) {
                rec = try self.loadUser(uid);
                if (!rec.user.identity.eql(p.identity)) return error.Conflict;
                if (!eq(rec.user.user_name, p.user_name)) try self.del("username", try digest(self.a, rec.user.user_name));
                if (!eq(rec.user.display_name, p.display_name)) {
                    try self.indexDisplay("user-display", rec.user.display_name, uid, false);
                    try self.indexDisplay("user-display", p.display_name, uid, true);
                }
                try self.lifecycle(&rec, if (p.active) .activate else .deactivate);
                // Region is the only profile attribute used in database policy.
                if (!eq(rec.user.region, user.region)) rec.revision = self.meta.revision;
                rec.user = user;
            } else {
                if (try self.raw(try self.key("user", uid)) != null) return error.Conflict;
                try self.incrementRank(try self.key("user", ""), uid, true);
                try self.indexDisplay("user-display", p.display_name, uid, true);
                self.meta.users += 1;
            }
            try self.unique("username", p.user_name, uid);
            try self.unique("subject", p.identity.subject, uid);
            try self.put("user", uid, rec);
        }

        // Receipts expire in revision order. Share unchanged response fragments
        // across patches and reclaim each one when its newest receipt expires.
        // Keep the small last-reference record separate so extending retention
        // doesn't copy the fragment into the Raft read/write set.
        fn retainFragment(self: Self, bytes: S) !S {
            const key_hash = try digest(self.a, bytes);
            if (try self.raw(try self.key("projection-last", key_hash)) == null)
                try self.tx.put(try self.key("projection-data", key_hash), bytes);
            try self.put("projection-last", key_hash, self.meta.revision);
            return key_hash;
        }

        fn expireReceipt(self: Self, rid: S) !void {
            const old = try self.get(Receipt, "receipt", rid) orelse return error.Corrupt;
            if (old.projection) |parts| {
                const revision = try std.fmt.parseInt(u64, old.revision, 10);
                for (parts) |part| {
                    const last = try self.get(u64, "projection-last", part) orelse return error.Corrupt;
                    if (last == revision) {
                        try self.del("projection-data", part);
                        try self.del("projection-last", part);
                    }
                }
            }
            try self.del("receipt", rid);
        }

        fn replay(self: Self, receipt: Receipt) !S {
            const parts = receipt.projection orelse return receipt.result(self.a);
            var out: std.Io.Writer.Allocating = .init(self.a);
            for (parts) |part| {
                const bytes = try self.raw(try self.key("projection-data", part)) orelse return error.Corrupt;
                try out.writer.writeAll(bytes);
            }
            return out.written();
        }

        // Read our own roster edits, including pending account retirements,
        // before committing. Split at stable partition boundaries so inserting
        // one member doesn't shift the rest of a large serialized response.
        fn projectGroup(self: Self, receipt: *Receipt, group: Group) !S {
            const members = try self.visibleRoster(group.id, receipt.writer, max_projection_members);
            var out: std.Io.Writer.Allocating = .init(self.a);
            var json: std.json.Stringify = .{ .writer = &out.writer };
            try json.beginObject();
            try json.objectField("id");
            try json.write(group.id);
            try json.objectField("revision");
            try json.write(receipt.revision);
            try json.objectField("group");
            try json.beginObject();
            try json.objectField("id");
            try json.write(group.id);
            try json.objectField("external_id");
            try json.write(group.external_id);
            try json.objectField("display_name");
            try json.write(group.display_name);
            try json.objectField("members");
            try json.beginArray();
            var parts: std.ArrayList(S) = .empty;
            const prefix: usize = if (members.len > 16384) 2 else if (members.len > 512) 1 else 0;
            var start: usize = 0;
            for (members, 0..) |uid, i| {
                if (!id(uid)) return error.Corrupt;
                if (i != 0 and !eq(members[i - 1][0..prefix], uid[0..prefix])) {
                    try parts.append(self.a, try self.retainFragment(out.written()[start..]));
                    start = out.writer.end;
                }
                try json.write(uid);
            }
            try json.endArray();
            try json.endObject();
            try json.endObject();
            if (out.writer.end > max_projection_bytes) return error.TooLarge;
            try parts.append(self.a, try self.retainFragment(out.written()[start..]));
            receipt.projection = parts.items;
            return out.written();
        }

        pub const Result = struct { body: S, changed: bool };
        pub fn apply(self: *Self, w: Writer, raw_body: S, now: i64, parseDate: *const fn (S) ?i64) !Result {
            try w.requireCurrent(now);
            const a = self.a;
            const req = try decode(struct { operation_id: S, expected_revision: ?S = null, resource_revision: ?S = null, change: std.json.Value }, a, raw_body);
            if (!id(req.operation_id) or req.change != .object) return error.Invalid;
            const name = req.change.object.get("op") orelse return error.Invalid;
            if (name != .string) return error.Invalid;
            const op = std.meta.stringToEnum(Op, name.string) orelse return error.Invalid;
            try w.require(switch (op) {
                .replace_roles => "identity.assign",
                .revoke_credentials => "identity.revoke",
                else => "identity.provision",
            });
            const Patch = struct { op: Op, id: S, add: Strings = &.{}, remove: Strings = &.{}, display_name: ?S = null, return_group: bool = false };
            const membership = if (op == .patch_members) try change(Patch, a, req.change) else null;
            if (membership) |patch| if (patch.return_group) try w.require("identity.read");
            const hash = try digest(a, raw_body);
            const rid = try std.mem.concat(a, u8, &.{ w.authority, req.operation_id });
            if (try self.get(Receipt, "receipt", rid)) |prior| {
                if (!eq(prior.digest, hash)) return error.Conflict;
                return .{ .body = try self.replay(prior), .changed = false };
            }
            // Directory CAS remains exact. A scoped operation instead names
            // the snapshot that supplied this resource. Fence even no-op
            // deliveries, without changing the authorization revision.
            if ((req.expected_revision == null) == (req.resource_revision == null)) return error.Invalid;
            var observed: ?u64 = null;
            if (req.expected_revision) |expected| {
                if (!eq(expected, try decimal(a, self.meta.revision))) return error.Conflict;
            } else {
                const observed_text = req.resource_revision.?;
                const at = std.fmt.parseInt(u64, observed_text, 10) catch return error.Invalid;
                if (!eq(observed_text, try decimal(a, at)) or op == .create_users) return error.Invalid;
                if (at > self.meta.revision) return error.Conflict;
                if (req.change.object.get("id")) |target| {
                    if (target != .string or !id(target.string) or at == 0) return error.Invalid;
                    if ((try self.get(u64, "resource-rev", target.string) orelse 0) > at) return error.Conflict;
                    observed = at;
                } else if (at != 0 or (op != .put_user and op != .put_group)) return error.Invalid;
            }
            self.meta.revision = try std.math.add(u64, self.meta.revision, 1);
            const v = req.change;
            var projected: ?S = null;
            var receipt = Receipt{ .writer = w.authority, .operation_id = req.operation_id, .digest = hash, .op = op, .id = hash[0..32], .revision = try decimal(a, self.meta.revision), .at = now };
            switch (op) {
                .put_user => {
                    const p = try change(struct { op: Op, id: ?S = null, identity: External, user_name: S, display_name: S = "", region: S = "", active: bool }, a, v);
                    receipt.id = p.id orelse receipt.id;
                    try self.putUser(.{ .identity = p.identity, .user_name = p.user_name, .display_name = p.display_name, .region = p.region, .active = p.active }, p.id, receipt.id);
                },
                .create_users => {
                    const batch = try change(struct { op: Op, users: []const Profile }, a, v);
                    if (batch.users.len == 0 or batch.users.len > 256) return error.Invalid;
                    const ids = try a.alloc(S, batch.users.len);
                    for (batch.users, 0..) |p, i| {
                        ids[i] = (try digest(a, try std.fmt.allocPrint(a, "{s}/{d}", .{ hash, i })))[0..32];
                        try self.putUser(p, null, ids[i]);
                        try self.put("resource-rev", ids[i], self.meta.revision);
                    }
                    receipt.ids = ids;
                },
                .put_group => {
                    const g = try change(struct { op: Op, id: ?S = null, external_id: S, display_name: S, members: Strings }, a, v);
                    if (g.external_id.len == 0 or g.display_name.len == 0) return error.Invalid;
                    for ([_]S{ "sso:", "manual:", "role-id:" }) |prefix| if (std.mem.startsWith(u8, g.external_id, prefix)) return error.Invalid;
                    receipt.id = g.id orelse receipt.id;
                    var entry = Group{ .id = receipt.id, .external_id = g.external_id, .display_name = g.display_name, .owner = w.authority, .policy = self.meta.revision };
                    if (g.id) |gid| {
                        entry = try self.loadGroup(gid);
                        if (!eq(entry.external_id, g.external_id)) return error.Conflict;
                        if (!eq(entry.display_name, g.display_name)) {
                            if (!eq(entry.owner, w.authority)) return error.Forbidden;
                            try self.indexDisplay("group-display", entry.display_name, gid, false);
                            try self.indexDisplay("group-display", g.display_name, gid, true);
                            entry.display_name = g.display_name;
                        }
                    } else {
                        // A scoped create has no directory precondition. Its
                        // deterministic ID must remain retired after deletion,
                        // even when the original replay receipt has expired.
                        if (try self.raw(try self.key("resource-rev", entry.id)) != null or
                            try self.raw(try self.key("group", entry.id)) != null) return error.Conflict;
                        try self.unique("external", entry.external_id, entry.id);
                        try self.incrementRank(try self.key("group", ""), entry.id, true);
                        try self.indexDisplay("group-display", entry.display_name, entry.id, true);
                        self.meta.groups += 1;
                    }
                    try self.replaceRoster(&entry, w.authority, g.members, observed);
                    try self.storeGroup(entry);
                },
                .patch_members => {
                    const patch = membership.?;
                    var entry = try self.loadGroup(patch.id);
                    receipt.id = entry.id;
                    if (patch.display_name) |name_| {
                        if (name_.len == 0) return error.Invalid;
                        if (!eq(name_, entry.display_name)) {
                            if (!eq(entry.owner, w.authority)) return error.Forbidden;
                            try self.indexDisplay("group-display", entry.display_name, entry.id, false);
                            entry.display_name = name_;
                            try self.indexDisplay("group-display", name_, entry.id, true);
                        }
                    }
                    try self.patchRoster(&entry, w.authority, patch.add, patch.remove, observed, null);
                    try self.storeGroup(entry);
                    if (patch.return_group) projected = try self.projectGroup(&receipt, entry);
                },
                .replace_roles => assign: {
                    const g = try change(struct { op: Op, id: S, subject_kind: Kind, source: Source, roles: Strings, expires_at: ?S = null }, a, v);
                    if (g.source != w.source) return error.Forbidden;
                    const requested = try RoleSet.init(a, g.roles);
                    if (!w.allowed_roles.containsAll(g.roles)) return error.Forbidden;
                    const deadline = if (g.expires_at) |date| parseDate(date) orelse return error.Invalid else null;
                    if (deadline != null and deadline.? <= now) return error.Invalid;
                    receipt.id = g.id;
                    var user: Record = undefined;
                    var group: Group = undefined;
                    const grants = if (g.subject_kind == .user) blk: {
                        user = try self.loadUser(g.id);
                        break :blk &user.grants;
                    } else blk: {
                        group = try self.loadGroup(g.id);
                        break :blk &group.grants;
                    };
                    for (grants.*, 0..) |prev, i| {
                        if (prev.source != g.source or !eq(prev.writer, w.authority)) continue;
                        if (prev.deadline == deadline and prev.roles.len == g.roles.len and requested.containsAll(prev.roles)) break :assign;
                        remove(grants, i);
                        break;
                    } else if (g.roles.len == 0) break :assign;
                    if (g.roles.len > 0) try append(a, grants, .{ .writer = w.authority, .source = g.source, .roles = g.roles, .expires_at = g.expires_at, .deadline = deadline });
                    if (g.subject_kind == .user) {
                        user.revision = self.meta.revision;
                        try self.put("user", g.id, user);
                    } else {
                        group.policy = self.meta.revision;
                        self.meta.last_group_policy = group.policy;
                        const summary = try a.alloc(u8, 9);
                        summary[0] = @intFromBool(group.grants.len != 0);
                        std.mem.writeInt(u64, summary[1..9], group.policy, .little);
                        try self.tx.put(try self.key("group-policy", g.id), summary);
                        try self.storeGroup(group);
                    }
                },
                else => {
                    const cmd = try change(struct { op: Op, id: S }, a, v);
                    receipt.id = cmd.id;
                    if (op == .remove_group) {
                        var g = try self.loadGroup(cmd.id);
                        if (!eq(g.owner, w.authority)) return error.Forbidden;
                        for (g.writers) |other| {
                            if (eq(other, w.authority)) continue;
                            _ = self.visibleRoster(g.id, other, 0) catch |err| return if (err == error.TooLarge) error.Conflict else err;
                        }
                        try self.replaceRoster(&g, w.authority, &.{}, null);
                        try self.del("external", try digest(a, g.external_id));
                        try self.indexDisplay("group-display", g.display_name, g.id, false);
                        try self.incrementRank(try self.key("group", ""), g.id, false);
                        try self.del("group-policy", g.id);
                        try self.del("group", g.id);
                        self.meta.groups -= 1;
                    } else {
                        var rec = try self.loadUser(cmd.id);
                        try self.lifecycle(&rec, switch (op) {
                            .deactivate_user => .deactivate,
                            .activate_user => .activate,
                            .revoke_credentials => .revoke_credentials,
                            else => unreachable,
                        });
                        try self.put("user", cmd.id, rec);
                    }
                },
            }
            try self.flushRanks();
            if (op != .create_users) {
                try self.put("resource-rev", receipt.id, self.meta.revision);
            }
            const slot = try decimal(a, self.meta.revision % 1024);
            if (try self.get(S, "audit", slot)) |old| try self.expireReceipt(old);
            try self.put("receipt", rid, receipt);
            try self.put("audit", slot, rid);
            try self.put("meta", "", self.meta);
            return .{ .body = projected orelse try receipt.result(a), .changed = true };
        }
    };
}
