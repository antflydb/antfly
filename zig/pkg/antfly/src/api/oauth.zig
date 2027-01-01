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

//! Direct OAuth access tokens. The caller owns a bounded request arena.
//! Never use token fields for key discovery or accept gateway capabilities.
const std = @import("std");
const stable_sort = @import("antfly_local_sources").common_stable_sort;
const record_reader = @import("antfly-json").records;
const max_token_bytes = @import("../oauth_limits.zig").max_token_bytes;
const Allocator = std.mem.Allocator;
const eq = std.mem.eql;
const Mapping = struct { group: []const u8, role: []const u8 };
const TableGrant = struct { role: []const u8, table: []const u8, operation: enum { read, write } };
pub const JwksTls = enum { require_hybrid, require_mlkem1024, require_mlkem1024_mldsa87 };
pub const Config = struct {
    issuer: []const u8,
    audience: []const u8,
    jwks_file: ?[]const u8 = null,
    jwks_uri: ?[]const u8 = null,
    discovery: bool = false,
    jwks_ca_file: ?[]const u8 = null,
    jwks_tls_key_exchange: ?JwksTls = null,
    jwks_refresh_seconds: i64 = 60,
    jwks_max_age_seconds: i64 = 300,
    managed_directory: ?[]const u8 = null,
    managed_subject: enum { principal, external } = .principal,
    groups_claim: []const u8 = "groups",
    mappings: []const Mapping,
    attributes: []const []const u8 = &.{},
    // Optional grants for deployments without stored Casbin role policies.
    table_grants: []const TableGrant = &.{},
    max_lifetime_seconds: i64 = 300,

    pub fn parse(a: Allocator, json: []const u8) !Config {
        const cfg = try record_reader.parseFromSliceLeaky(Config, a, json, .{});
        _ = try httpsAuthority(cfg.issuer);
        if (@as(u8, @intFromBool(cfg.jwks_file != null)) + @as(u8, @intFromBool(cfg.jwks_uri != null)) + @as(u8, @intFromBool(cfg.discovery)) != 1) return error.InvalidConfig;
        if (cfg.jwks_file) |file| if (!std.fs.path.isAbsolute(file) or cfg.jwks_ca_file != null or cfg.jwks_tls_key_exchange != null) return error.InvalidConfig;
        if (cfg.jwks_uri) |url| {
            _ = try httpsAuthority(url);
        }
        if (cfg.jwks_ca_file) |file| if (!std.fs.path.isAbsolute(file)) return error.InvalidConfig;
        if (cfg.jwks_refresh_seconds < 5 or cfg.jwks_max_age_seconds < cfg.jwks_refresh_seconds or cfg.jwks_max_age_seconds > 3600) return error.InvalidConfig;
        if (cfg.audience.len == 0 or cfg.mappings.len == 0 or cfg.groups_claim.len == 0 or cfg.max_lifetime_seconds <= 0 or cfg.max_lifetime_seconds > 3600) return error.InvalidConfig;
        for (cfg.mappings) |m| if (m.group.len == 0 or !std.mem.startsWith(u8, m.role, "role:") or m.role.len <= 5) return error.InvalidConfig;
        for (cfg.table_grants) |grant| if (grant.table.len == 0 or !std.mem.startsWith(u8, grant.role, "role:")) return error.InvalidConfig;
        return cfg;
    }
};

// The verifier arena owns the indexes and all strings they reference. Keep
// the three sources separate even if their unprefixed names coincide.
const Selectors = std.StringHashMapUnmanaged(std.ArrayList(usize));
const Strings = []const []const u8;
const RoleIndex = struct {
    mappings: []const Mapping,
    groups: Selectors = .empty,
    native_roles: Selectors = .empty,
    issuer_groups: Selectors = .empty,
    grants: std.StringHashMapUnmanaged(std.ArrayList(TableGrant)) = .empty,

    fn compile(a: Allocator, c: Config) !*const RoleIndex {
        const index = try a.create(RoleIndex);
        index.* = .{ .mappings = c.mappings };
        for (c.mappings, 0..) |m, i| {
            var selectors = &index.groups;
            var key = m.group;
            if (c.managed_directory != null) {
                if (std.mem.startsWith(u8, key, "role-id:")) {
                    selectors = &index.native_roles;
                    key = key["role-id:".len..];
                } else if (std.mem.startsWith(u8, key, "manual:") or std.mem.startsWith(u8, key, "sso:")) {
                    if (c.managed_subject != .principal) continue;
                    selectors = &index.issuer_groups;
                }
            }
            const entry = try selectors.getOrPut(a, key);
            if (!entry.found_existing) entry.value_ptr.* = .empty;
            try entry.value_ptr.append(a, i);
        }
        for (c.table_grants) |g| {
            const entry = try index.grants.getOrPut(a, g.role);
            if (!entry.found_existing) entry.value_ptr.* = .empty;
            try entry.value_ptr.append(a, g);
        }
        return index;
    }

    pub fn tableGrants(self: *const RoleIndex, role: []const u8) []const TableGrant {
        return if (self.grants.get(role)) |list| list.items else &.{};
    }

    // Retain the first matching mapping per role. For a native binding the
    // first mapping is defined by configuration order, irrespective of the
    // order in which the catalog returned groups and roles. Direct tokens
    // preserve the issuer's group order instead.
    pub fn resolve(self: *const RoleIndex, a: Allocator, groups: Strings, native_roles: Strings, issuer_groups: Strings, comptime managed: bool) !Strings {
        var seen: std.StringHashMapUnmanaged(usize) = .empty;
        var selected: std.ArrayList(usize) = .empty;
        for ([_]*const Selectors{ &self.groups, &self.native_roles, &self.issuer_groups }, [_]Strings{ groups, native_roles, issuer_groups }) |selectors, names| {
            if (selectors.count() == 0) continue;
            for (names) |name| {
                const matches = selectors.get(name) orelse continue;
                for (matches.items) |i| {
                    const entry = try seen.getOrPut(a, self.mappings[i].role);
                    if (!entry.found_existing) {
                        entry.value_ptr.* = selected.items.len;
                        try selected.append(a, i);
                    } else if (managed) {
                        const prev = &selected.items[entry.value_ptr.*];
                        prev.* = @min(prev.*, i);
                    }
                }
            }
        }
        if (selected.items.len == 0) return error.Unauthorized;
        if (managed) stable_sort.sort(usize, selected.items, {}, std.sort.asc(usize));
        const roles = try a.alloc([]const u8, selected.items.len);
        for (roles, selected.items) |*role, i| role.* = self.mappings[i].role;
        return roles;
    }
};

const max_keys_bytes = 128 * 1024;
const Header = struct { alg: []const u8, typ: []const u8, kid: []const u8 };
const Fetch = *const fn (Allocator, std.Io, []const u8, ?[]const u8, JwksTls) anyerror![]const u8;

fn httpsAuthority(url: []const u8) ![]const u8 {
    if (url.len > 2048 or !std.mem.startsWith(u8, url, "https://") or std.mem.indexOfAny(u8, url, "\\ \t\r\n?#") != null) return error.InvalidConfig;
    const uri = std.Uri.parse(url) catch return error.InvalidConfig;
    const authority = std.mem.sliceTo(url[8..], '/');
    if (uri.host == null or authority.len == 0 or uri.user != null or uri.password != null or std.mem.indexOfAny(u8, authority, "@%") != null) return error.InvalidConfig;
    return authority;
}

fn readHeader(a: Allocator, compact: []const u8) !Header {
    const header = try record_reader.parseFromSliceLeaky(Header, a, try decode(a, compact), .{});
    if (!eq(u8, header.alg, "RS256") or !std.ascii.eqlIgnoreCase(header.typ, "at+jwt") or header.kid.len == 0 or header.kid.len > 256) return error.Unauthorized;
    return header;
}

// The parsed RSA value owns its limbs. Copy just the selected key into
// the request so refreshes never pin a reader or borrow a request arena.
const VerificationKey = struct {
    public: std.crypto.Certificate.rsa.PublicKey,
    len: usize,
};
const CachedKey = struct {
    id: [256]u8 = undefined,
    size: usize,
    value: VerificationKey,
};
fn selectKey(keys: []const CachedKey, kid: []const u8) ?VerificationKey {
    for (keys) |*k| if (eq(u8, k.id[0..k.size], kid)) return k.value;
    return null;
}
fn keySet(a: Allocator, bytes: []const u8) ![]const CachedKey {
    if (bytes.len > max_keys_bytes) return error.InvalidKeySet;
    const jwks = try record_reader.parseFromSliceLeaky(struct { keys: []const Key }, a, bytes, .{ .ignore_unknown_fields = true });
    if (jwks.keys.len > 256) return error.InvalidKeySet;
    const entries = try a.alloc(CachedKey, jwks.keys.len);
    var count: usize = 0;
    var ids: std.StringHashMapUnmanaged(void) = .empty;
    for (jwks.keys) |k| {
        if (k.kid.len == 0) continue;
        if (k.kid.len > 256 or (try ids.getOrPut(a, k.kid)).found_existing) return error.InvalidKeySet;
        if (!eq(u8, k.kty, "RSA") or !eq(u8, k.use, "sig") or !eq(u8, k.alg, "RS256")) continue;
        if (k.key_ops) |ops| if (!contains(ops, "verify")) continue;
        const n = try decode(a, k.n);
        if ((n.len != 256 and n.len != 384 and n.len != 512) or n[0] < 128) return error.InvalidKeySet;
        entries[count] = .{ .size = k.kid.len, .value = .{ .public = try std.crypto.Certificate.rsa.PublicKey.fromBytes(try decode(a, k.e), n), .len = n.len } };
        @memcpy(entries[count].id[0..k.kid.len], k.kid);
        count += 1;
    }
    return entries[0..count];
}

fn download(a: Allocator, io: std.Io, c: Config, fetch: Fetch) ![]const CachedKey {
    const tls = c.jwks_tls_key_exchange orelse .require_hybrid;
    const uri = c.jwks_uri orelse blk: {
        const endpoint = try std.fmt.allocPrint(a, "{s}/.well-known/openid-configuration", .{std.mem.trimEnd(u8, c.issuer, "/")});
        const body = try fetch(a, io, endpoint, c.jwks_ca_file, tls);
        const meta = try record_reader.parseFromSliceLeaky(struct { issuer: []const u8, jwks_uri: []const u8 }, a, body, .{ .ignore_unknown_fields = true });
        if (!eq(u8, meta.issuer, c.issuer) or !std.ascii.eqlIgnoreCase(try httpsAuthority(c.issuer), try httpsAuthority(meta.jwks_uri))) return error.InvalidDiscovery;
        break :blk meta.jwks_uri;
    };
    const bytes = try fetch(a, io, uri, c.jwks_ca_file, tls);
    return keySet(a, bytes);
}

const Counter = std.atomic.Value(u64);
pub const KeyCache = struct {
    mutex: std.Io.Mutex = .init,
    changed: std.Io.Condition = .init,
    keys: [256]CachedKey = undefined,
    file_digest: ?[32]u8 = null,
    loaded: bool = false,
    failed: bool = false,
    size: usize = 0,
    updated: i64 = 0,
    retry_after: i64 = 0,
    refreshing: bool = false,
    successes: Counter = .init(0),
    failures: Counter = .init(0),
    accepted: Counter = .init(0),
    rejected: Counter = .init(0),

    fn install(self: *KeyCache, keys: []const CachedKey) void {
        @memcpy(self.keys[0..keys.len], keys);
        self.size = keys.len;
    }

    // Local verifiers reread the file on every admission. Key parsing is
    // shared only for identical bytes, independent of mtime or file size.
    fn fileKey(self: *KeyCache, a: Allocator, io: std.Io, bytes: []const u8, kid: []const u8) !?VerificationKey {
        var digest: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(bytes, &digest, .{});
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        if (self.file_digest == null or !eq(u8, &digest, &self.file_digest.?)) {
            self.install(try keySet(a, bytes));
            self.file_digest = digest;
        }
        return selectKey(self.keys[0..self.size], kid);
    }

    // Keep serving a known key inside its hard lifetime. Cold readers and
    // readers waiting for a newly rotated kid join the single bounded fetch.
    fn snapshot(self: *KeyCache, a: Allocator, io: std.Io, c: Config, fetch: Fetch, kid: []const u8, now: i64) !?VerificationKey {
        const started = std.Io.Timestamp.now(io, .awake);
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        const timeout: std.Io.Timeout = .{ .duration = .{ .clock = .awake, .raw = .fromSeconds(7) } };
        const deadline = timeout.toDeadline(io);
        var joined = false;
        while (true) {
            const elapsed = started.durationTo(std.Io.Timestamp.now(io, .awake)).toSeconds();
            const current = now +| elapsed;
            const age = current -| self.updated;
            const usable = self.loaded and age >= 0 and age < c.jwks_max_age_seconds;
            const key = if (usable) selectKey(self.keys[0..self.size], kid) else null;
            if (key != null and (self.refreshing or age < c.jwks_refresh_seconds)) return key;
            if (self.refreshing) {
                self.changed.waitTimeout(io, &self.mutex, deadline) catch return error.KeyRefreshUnavailable;
                joined = true;
                continue;
            }
            if (joined or current < self.retry_after) {
                if (!usable or (self.failed and (key == null or age +| 1 >= c.jwks_max_age_seconds))) return error.KeyRefreshUnavailable;
                return key;
            }
            self.refreshing = true;
            self.mutex.unlock(io);
            const result = download(a, io, c, fetch);
            self.mutex.lockUncancelable(io);
            self.refreshing = false;
            self.changed.broadcast(io);
            self.retry_after = current +| 5;
            joined = true;
            if (result) |keys| {
                self.install(keys);
                self.loaded = true;
                self.failed = false;
                self.updated = current;
                _ = self.successes.fetchAdd(1, .monotonic);
            } else |_| {
                self.failed = true;
                _ = self.failures.fetchAdd(1, .monotonic);
                std.log.warn("OAuth key refresh failed", .{});
            }
        }
    }
};

pub const Verifier = struct {
    config: Config,
    role_index: *const RoleIndex,
    io: std.Io,
    cache: *KeyCache,
    fetch: Fetch,
    others: []const Verifier = &.{},

    pub fn parse(a: Allocator, io: std.Io, raw: []const u8, fetch: Fetch) !Verifier {
        const array = std.mem.startsWith(u8, std.mem.trimStart(u8, raw, " \n\r\t"), "[");
        const entries = if (array) try record_reader.parseFromSliceLeaky([]const std.json.Value, a, raw, .{}) else &[_]std.json.Value{.null};
        if (entries.len == 0 or entries.len > 128) return error.InvalidConfig;
        const all = try a.alloc(Verifier, entries.len);
        var seen: std.StringHashMapUnmanaged(void) = .empty;
        for (entries, all) |entry, *v| {
            const c = try Config.parse(a, if (array) try std.json.Stringify.valueAlloc(a, entry, .{}) else raw);
            if (entries.len > 1) {
                const dir = c.managed_directory orelse return error.InvalidConfig;
                if ((try seen.getOrPut(a, dir)).found_existing) return error.InvalidConfig;
            }
            const cache = try a.create(KeyCache);
            cache.* = .{};
            v.* = .{ .io = io, .config = c, .role_index = try RoleIndex.compile(a, c), .cache = cache, .fetch = fetch };
        }
        all[0].others = all[1..];
        return all[0];
    }

    // The directory hint selects a fixed local verifier. No claim is trusted
    // until signature verification and the subsequent catalog binding.
    pub fn select(self: Verifier, a: Allocator, token: []const u8) !Verifier {
        if (self.others.len == 0) return self;
        if (token.len > max_token_bytes) return error.Unauthorized;
        var parts = std.mem.splitScalar(u8, token, '.');
        _ = parts.next();
        const payload = try decode(a, parts.next() orelse return error.Unauthorized);
        const claims = try std.json.parseFromSliceLeaky(std.json.Value, a, payload, .{});
        if (claims != .object) return error.Unauthorized;
        const hint = try string(claims, "antfly_directory");
        if (std.mem.eql(u8, hint, self.config.managed_directory.?)) return self;
        for (self.others) |v| if (std.mem.eql(u8, hint, v.config.managed_directory.?)) return v;
        return error.Unauthorized;
    }

    pub fn count(self: Verifier, comptime field: []const u8) u64 {
        var total = @field(self.cache.*, field).load(.monotonic);
        for (self.others) |v| total +%= @field(v.cache.*, field).load(.monotonic);
        return total;
    }

    pub fn verify(self: Verifier, a: Allocator, token: []const u8, now: i64) !Identity {
        if (token.len > max_token_bytes) return error.Unauthorized;
        const started = std.Io.Timestamp.now(self.io, .awake);
        const h = try readHeader(a, std.mem.sliceTo(token, '.'));
        const key = if (self.config.jwks_file) |path|
            try self.cache.fileKey(a, self.io, try std.Io.Dir.cwd().readFileAlloc(self.io, path, a, .limited(max_keys_bytes)), h.kid)
        else
            try self.cache.snapshot(a, self.io, self.config, self.fetch, h.kid, now);
        const elapsed = started.durationTo(std.Io.Timestamp.now(self.io, .awake)).toSeconds();
        return verifySelected(a, self.config, self.role_index, key orelse return error.Unauthorized, token, now +| elapsed);
    }
};
pub const Identity = struct {
    subject: []const u8,
    groups: []const []const u8,
    directory: []const u8,
    generation: []const u8,
    revision: []const u8,
    username: []const u8,
    credential: []const u8,
    roles: []const []const u8,
    metadata: []const u8,
    expires: i64,
};

fn decode(a: Allocator, value: []const u8) ![]u8 {
    const d = std.base64.url_safe_no_pad.Decoder;
    const out = try a.alloc(u8, try d.calcSizeForSlice(value));
    try d.decode(out, value);
    return out;
}

const Key = struct { kid: []const u8 = "", kty: []const u8, alg: []const u8 = "RS256", use: []const u8 = "sig", n: []const u8 = "", e: []const u8 = "", key_ops: ?[]const []const u8 = null };
pub fn contains(list: []const []const u8, s: []const u8) bool {
    for (list) |v| if (eq(u8, v, s)) return true;
    return false;
}

fn verifyToken(a: Allocator, c: Config, keys: []const u8, token: []const u8, now: i64) !Identity {
    const header = try readHeader(a, std.mem.sliceTo(token, '.'));
    const key = selectKey(try keySet(a, keys), header.kid) orelse return error.Unauthorized;
    return verifySelected(a, c, try RoleIndex.compile(a, c), key, token, now);
}

fn verifySelected(a: Allocator, c: Config, index: *const RoleIndex, key: VerificationKey, token: []const u8, now: i64) !Identity {
    if (token.len > max_token_bytes) return error.Unauthorized;
    var parts = std.mem.splitScalar(u8, token, '.');
    const h = parts.next() orelse return error.Unauthorized;
    const p = parts.next() orelse return error.Unauthorized;
    const s = parts.next() orelse return error.Unauthorized;
    if (parts.next() != null) return error.Unauthorized;
    const rsa = std.crypto.Certificate.rsa;
    const sig = try decode(a, s);
    switch (key.len) {
        inline 256, 384, 512 => |len| {
            if (sig.len != len) return error.Unauthorized;
            const public = key.public;
            const signature = rsa.PKCS1v1_5Signature.fromBytes(len, sig);
            try rsa.PKCS1v1_5Signature.concatVerify(len, &signature, &.{token[0 .. h.len + 1 + p.len]}, public, std.crypto.hash.sha2.Sha256);
        },
        else => return error.Unauthorized,
    }
    const claims = try std.json.parseFromSliceLeaky(std.json.Value, a, try decode(a, p), .{});
    return mapClaims(a, c, index, claims, now);
}

fn string(obj: std.json.Value, name: []const u8) ![]const u8 {
    const v = obj.object.get(name) orelse return error.Unauthorized;
    if (v != .string or v.string.len == 0) return error.Unauthorized;
    return v.string;
}
fn timestamp(obj: std.json.Value, name: []const u8) !i64 {
    const v = obj.object.get(name) orelse return error.Unauthorized;
    if (v != .integer or v.integer < 0) return error.Unauthorized;
    return v.integer;
}
fn mapClaims(a: Allocator, c: Config, index: *const RoleIndex, obj: std.json.Value, now: i64) !Identity {
    if (obj != .object or !eq(u8, try string(obj, "iss"), c.issuer) or !eq(u8, try string(obj, "aud"), c.audience)) return error.Unauthorized;
    const issued = try timestamp(obj, "iat");
    const expires = try timestamp(obj, "exp");
    if (issued > now or expires <= now or expires - issued > c.max_lifetime_seconds or (obj.object.contains("nbf") and try timestamp(obj, "nbf") > now)) return error.Unauthorized;
    const sub = try string(obj, "sub");
    const groups = obj.object.get(c.groups_claim) orelse return error.Unauthorized;
    if (groups != .array or groups.array.items.len > 256) return error.Unauthorized;
    const names = try a.alloc([]const u8, groups.array.items.len);
    for (groups.array.items, 0..) |g, i| {
        if (g != .string) return error.Unauthorized;
        names[i] = g.string;
    }
    // Managed tokens acquire roles only after resolving the current catalog.
    const roles: Strings = if (c.managed_directory == null) try index.resolve(a, names, &.{}, &.{}, false) else &.{};
    var metadata = std.json.Value{ .object = .empty };
    for (c.attributes) |attr| if (obj.object.get(attr)) |v| {
        if (v != .string) return error.Unauthorized;
        try metadata.object.put(a, attr, v);
    };
    // Fixed-width names prevent ambiguous issuer/subject concatenation.
    const hash = std.crypto.hash.sha2.Sha256;
    var id: [32]u8 = undefined;
    var ctx = hash.init(.{});
    ctx.update(&std.mem.toBytes(std.mem.nativeToBig(u64, c.issuer.len)));
    ctx.update(c.issuer);
    ctx.update(sub);
    ctx.final(&id);
    const name = try std.fmt.allocPrint(a, "oauth:{x}", .{&id});
    // Bind continuations to this token's permissions and lifetime.
    const encoded = try std.json.Stringify.valueAlloc(a, obj, .{});
    hash.hash(encoded, &id, .{});
    if (c.managed_directory == null and (obj.object.contains("antfly_directory") or obj.object.contains("antfly_generation") or obj.object.contains("antfly_revision"))) return error.Unauthorized;
    return .{ .groups = names, .subject = sub, .directory = if (c.managed_directory != null) try string(obj, "antfly_directory") else "", .generation = if (c.managed_directory != null) try string(obj, "antfly_generation") else "", .revision = if (c.managed_directory != null) try string(obj, "antfly_revision") else "", .username = name, .credential = try std.fmt.allocPrint(a, "oauth-token:{x}", .{&id}), .roles = roles, .metadata = try std.json.Stringify.valueAlloc(a, metadata, .{}), .expires = expires };
}

test "OAuth group allowlist and audience" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var cfg = try Config.parse(a,
        \\{"issuer":"https://id","audience":"db","jwks_file":"/keys","mappings":[{"group":"one","role":"role:reader"}],"attributes":["region"]}
    );
    const claim = try std.json.parseFromSliceLeaky(std.json.Value, a,
        \\{"iss":"https://id","aud":"db","sub":"alice","iat":10,"exp":60,"groups":["one","admin"],"admin":true,"region":"west"}
    , .{});
    const index = try RoleIndex.compile(a, cfg);
    const id = try mapClaims(a, cfg, index, claim, 10);
    try std.testing.expectEqualStrings("role:reader", id.roles[0]);
    try std.testing.expectEqualStrings("{\"region\":\"west\"}", id.metadata);
    try std.testing.expectError(error.Unauthorized, mapClaims(a, cfg, index, claim, 60));
    cfg.audience = "wrong";
    try std.testing.expectError(error.Unauthorized, mapClaims(a, cfg, index, claim, 10));
}

test "indexed role mappings preserve source, first match and grant order" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var cfg = Config{
        .issuer = "https://id.example",
        .audience = "antfly",
        .managed_directory = "directory",
        .mappings = &.{
            .{ .group = "absent", .role = "role:shared" },
            .{ .group = "role-id:one", .role = "role:first" },
            .{ .group = "sso:one", .role = "role:shared" },
            .{ .group = "manual:one", .role = "role:manual" },
            .{ .group = "one", .role = "role:group" },
            .{ .group = "one", .role = "role:shared" },
        },
        .table_grants = &.{
            .{ .role = "role:shared", .table = "a", .operation = .read },
            .{ .role = "role:group", .table = "b", .operation = .read },
            .{ .role = "role:shared", .table = "c", .operation = .write },
        },
    };
    const index = try RoleIndex.compile(a, cfg);
    const mapped = try index.resolve(a, &.{"one"}, &.{"one"}, &.{ "manual:one", "sso:one", "manual:one" }, true);
    try std.testing.expectEqualDeep(@as(Strings, &.{ "role:first", "role:shared", "role:manual", "role:group" }), mapped);
    try std.testing.expectError(error.Unauthorized, index.resolve(a, &.{ "sso:one", "role-id:one" }, &.{}, &.{ "one", "role-id:one" }, true));
    const grants = index.tableGrants("role:shared");
    try std.testing.expectEqual(@as(usize, 2), grants.len);
    try std.testing.expectEqualDeep(cfg.table_grants[0], grants[0]);
    try std.testing.expectEqualDeep(cfg.table_grants[2], grants[1]);
    try std.testing.expectEqual(@as(usize, 0), index.tableGrants("role:absent").len);

    cfg.managed_subject = .external;
    const external = try RoleIndex.compile(a, cfg);
    try std.testing.expectError(error.Unauthorized, external.resolve(a, &.{}, &.{}, &.{ "manual:one", "sso:one" }, true));
    cfg.managed_directory = null;
    const direct = try RoleIndex.compile(a, cfg);
    const roles = try direct.resolve(a, &.{ "one", "one", "role-id:one" }, &.{}, &.{}, false);
    try std.testing.expectEqualDeep(@as(Strings, &.{ "role:group", "role:shared", "role:first" }), roles);
}

test "large managed role mappings reuse the compiled index for sparse and dense bindings" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const mappings = try a.alloc(Mapping, 4000);
    const ids = try a.alloc([]const u8, mappings.len);
    for (mappings, 0..) |*m, i| {
        const id = try std.fmt.allocPrint(a, "{x:0>32}", .{i});
        ids[ids.len - 1 - i] = id;
        m.* = .{ .group = try std.mem.concat(a, u8, &.{ "role-id:", id }), .role = try std.mem.concat(a, u8, &.{ "role:", id }) };
    }
    const index = try RoleIndex.compile(a, .{ .issuer = "https://example.org", .audience = "db", .managed_directory = "dir", .mappings = mappings });
    const all = try index.resolve(a, &.{}, ids, &.{}, true);
    try std.testing.expectEqual(mappings.len, all.len);
    for (mappings, all) |m, role| try std.testing.expectEqualStrings(m.role, role);
    // The request arena for a single match must not scale with directory size.
    var scratch: [2048]u8 = undefined;
    var fixed = std.heap.FixedBufferAllocator.init(&scratch);
    const one = try index.resolve(fixed.allocator(), &.{}, ids[0..1], &.{}, true);
    try std.testing.expectEqualDeep(@as(Strings, &.{mappings[mappings.len - 1].role}), one);
}

test "OAuth RS256 access token from portable issuer verifies against rotated JWKS" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const config = Config{ .issuer = "https://id.example", .audience = "antfly", .jwks_file = "/keys", .mappings = &.{.{ .group = "engineering", .role = "role:reader" }}, .attributes = &.{"attr_region"} };
    const token = @embedFile("fixtures/oauth.jwt");
    const keys = @embedFile("fixtures/oauth.jwks");
    const user = try verifyToken(a, config, keys, token, 1700000001);
    try std.testing.expectEqualStrings("role:reader", user.roles[0]);
    try std.testing.expectError(error.Unauthorized, verifyToken(a, config, "{\"keys\":[]}", token, 1700000001));
    try std.testing.expectError(error.Unauthorized, verifyToken(a, config, keys, token, 1700000300));
}

test "discovery is issuer bound, refreshes on a new kid and has a hard outage limit" {
    const Mock = struct {
        var unavailable = false;
        var other = false;
        var empty = false;
        var calls: usize = 0;
        fn fetch(_: Allocator, _: std.Io, url: []const u8, _: ?[]const u8, tls: JwksTls) ![]const u8 {
            try std.testing.expectEqual(JwksTls.require_hybrid, tls);
            calls += 1;
            if (unavailable) return error.Timeout;
            if (eq(u8, url, "https://id.example/.well-known/openid-configuration")) {
                if (other) return "{\"issuer\":\"https://other\",\"jwks_uri\":\"https://id.example/keys\"}";
                return "{\"issuer\":\"https://id.example\",\"jwks_uri\":\"https://id.example/keys\"}";
            }
            if (!eq(u8, url, "https://id.example/keys")) return error.BadRequest;
            if (empty) return "{\"keys\":[]}";
            return @embedFile("fixtures/oauth.jwks");
        }
    };
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const cache = try a.create(KeyCache);
    cache.* = .{};
    const cfg = try Config.parse(a, "{\"issuer\":\"https://id.example\",\"audience\":\"antfly\",\"discovery\":true,\"jwks_refresh_seconds\":10,\"jwks_max_age_seconds\":30,\"mappings\":[{\"group\":\"engineering\",\"role\":\"role:reader\"}]}");
    const v = Verifier{ .config = cfg, .role_index = try RoleIndex.compile(a, cfg), .io = std.testing.io, .cache = cache, .fetch = Mock.fetch };
    const now = 1700000001;
    const token = @embedFile("fixtures/oauth.jwt");
    Mock.other = true;
    try std.testing.expectError(error.KeyRefreshUnavailable, v.verify(a, token, now));
    Mock.other = false;
    _ = try v.verify(a, token, now + 5);
    _ = try v.verify(a, token, now + 7);
    try std.testing.expectEqual(@as(usize, 3), Mock.calls);
    _ = try cache.snapshot(a, std.testing.io, cfg, Mock.fetch, "new", now + 11);
    _ = try cache.snapshot(a, std.testing.io, cfg, Mock.fetch, "also-new", now + 12);
    try std.testing.expectEqual(@as(usize, 5), Mock.calls);
    Mock.unavailable = true;
    _ = try v.verify(a, token, now + 25);
    try std.testing.expectError(error.KeyRefreshUnavailable, v.verify(a, token, now + 41));
    Mock.unavailable = false;
    Mock.empty = true;
    try std.testing.expectError(error.Unauthorized, v.verify(a, token, now + 47));
    try std.testing.expectError(error.InvalidConfig, httpsAuthority("https://alice@example.org"));
    try std.testing.expectError(error.InvalidConfig, httpsAuthority("http://example.org"));
}

test "local JWKS reuses parsed keys only for matching contents" {
    const io = std.testing.io;
    const cache = try std.testing.allocator.create(KeyCache);
    defer std.testing.allocator.destroy(cache);
    cache.* = .{};
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const keys = @embedFile("fixtures/oauth.jwks");
    const token = @embedFile("fixtures/oauth.jwt");
    const kid = (try readHeader(a, std.mem.sliceTo(token, '.'))).kid;
    {
        var first = std.heap.ArenaAllocator.init(std.testing.allocator);
        defer first.deinit();
        try std.testing.expect(try cache.fileKey(first.allocator(), io, keys, kid) != null);
    }
    // The first request's arena is gone. Hits and misses on unchanged
    // bytes must need no parsing or per-key allocations.
    const key = (try cache.fileKey(std.testing.failing_allocator, io, keys, kid)).?;
    try std.testing.expect(try cache.fileKey(std.testing.failing_allocator, io, keys, "unknown") == null);
    const c = Config{ .issuer = "https://id.example", .audience = "antfly", .jwks_file = "/keys", .mappings = &.{.{ .group = "engineering", .role = "role:reader" }} };
    _ = try verifySelected(a, c, try RoleIndex.compile(a, c), key, token, 1700000001);

    // An invalid replacement must never fall back to a previous file.
    for (0..2) |_| try std.testing.expectError(error.SyntaxError, cache.fileKey(a, io, "}", kid));
    const rotated = try a.dupe(u8, keys);
    const start = std.mem.indexOf(u8, keys, kid).?;
    rotated[start] = if (kid[0] == 'x') 'y' else 'x';
    try std.testing.expectEqual(keys.len, rotated.len);
    try std.testing.expect(try cache.fileKey(a, io, rotated, kid) == null);
    try std.testing.expect(try cache.fileKey(a, io, keys, kid) != null);
}

test "remote JWKS binds its TLS minimum to every fetch and rejects local policy" {
    const Mock = struct {
        var calls: usize = 0;
        fn fetch(_: Allocator, _: std.Io, url: []const u8, _: ?[]const u8, tls: JwksTls) ![]const u8 {
            try std.testing.expectEqual(JwksTls.require_mlkem1024_mldsa87, tls);
            calls += 1;
            if (eq(u8, url, "https://id/.well-known/openid-configuration")) return
            \\{"issuer":"https://id","jwks_uri":"https://id/keys"}
            ;
            try std.testing.expectEqualStrings("https://id/keys", url);
            return @embedFile("fixtures/oauth.jwks");
        }
    };
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const base =
        \\{"issuer":"https://id","audience":"db","mappings":[{"group":"one","role":"role:reader"}],
    ;
    const policy =
        \\"jwks_tls_key_exchange":"require_mlkem1024_mldsa87"}
    ;
    try std.testing.expectError(error.InvalidConfig, Config.parse(a, base ++ "\"jwks_file\":\"/keys\"," ++ policy));
    try std.testing.expectError(error.InvalidEnumTag, Config.parse(a, base ++ "\"discovery\":true,\"jwks_tls_key_exchange\":\"classical\"}"));
    for ([_][]const u8{ base ++ "\"discovery\":true," ++ policy, base ++ "\"jwks_uri\":\"https://id/keys\"," ++ policy }) |json| {
        _ = try download(a, std.testing.io, try Config.parse(a, json), Mock.fetch);
    }
    try std.testing.expectEqual(3, Mock.calls);
}
