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
const Allocator = std.mem.Allocator;
const eq = std.mem.eql;
const Mapping = struct { group: []const u8, role: []const u8 };
pub const Config = struct {
    issuer: []const u8,
    audience: []const u8,
    jwks_file: []const u8,
    groups_claim: []const u8 = "groups",
    mappings: []const Mapping,
    attributes: []const []const u8 = &.{},
    // Optional grants for deployments without stored Casbin role policies.
    table_grants: []const struct { role: []const u8, table: []const u8, operation: enum { read, write } } = &.{},
    max_lifetime_seconds: i64 = 300,

    pub fn parse(a: Allocator, json: []const u8) !Config {
        const cfg = try std.json.parseFromSliceLeaky(Config, a, json, .{});
        if (!std.mem.startsWith(u8, cfg.issuer, "https://") or cfg.audience.len == 0 or !std.fs.path.isAbsolute(cfg.jwks_file) or cfg.mappings.len == 0 or cfg.groups_claim.len == 0 or cfg.max_lifetime_seconds <= 0 or cfg.max_lifetime_seconds > 3600) return error.InvalidConfig;
        for (cfg.mappings) |m| if (m.group.len == 0 or !std.mem.startsWith(u8, m.role, "role:") or m.role.len <= 5) return error.InvalidConfig;
        for (cfg.table_grants) |grant| if (grant.table.len == 0 or !std.mem.startsWith(u8, grant.role, "role:")) return error.InvalidConfig;
        return cfg;
    }
};

pub const Verifier = struct {
    config: Config,
    io: std.Io,
    pub fn verify(self: Verifier, a: Allocator, token: []const u8, now: i64) !Identity {
        const keys = try std.Io.Dir.cwd().readFileAlloc(self.io, self.config.jwks_file, a, .limited(128 * 1024));
        return verifyToken(a, self.config, keys, token, now);
    }
};

pub const Identity = struct {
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
fn contains(list: []const []const u8, s: []const u8) bool {
    for (list) |v| if (eq(u8, v, s)) return true;
    return false;
}

fn verifyToken(a: Allocator, c: Config, keys: []const u8, token: []const u8, now: i64) !Identity {
    if (token.len > 16384) return error.Unauthorized;
    var parts = std.mem.splitScalar(u8, token, '.');
    const h = parts.next() orelse return error.Unauthorized;
    const p = parts.next() orelse return error.Unauthorized;
    const s = parts.next() orelse return error.Unauthorized;
    if (parts.next() != null) return error.Unauthorized;
    const header = try std.json.parseFromSliceLeaky(struct { alg: []const u8, typ: []const u8, kid: []const u8 }, a, try decode(a, h), .{});
    if (!eq(u8, header.alg, "RS256") or !std.ascii.eqlIgnoreCase(header.typ, "at+jwt") or header.kid.len == 0) return error.Unauthorized;
    const jwks = try std.json.parseFromSliceLeaky(struct { keys: []const Key }, a, keys, .{ .ignore_unknown_fields = true });
    var selected: ?Key = null;
    for (jwks.keys) |key| if (eq(u8, key.kid, header.kid)) {
        if (selected != null) return error.Unauthorized;
        selected = key;
    };
    const key = selected orelse return error.Unauthorized;
    if (!eq(u8, key.kty, "RSA") or !eq(u8, key.alg, "RS256") or !eq(u8, key.use, "sig")) return error.Unauthorized;
    if (key.key_ops) |ops| if (!contains(ops, "verify")) return error.Unauthorized;
    const rsa = std.crypto.Certificate.rsa;
    const n = try decode(a, key.n);
    const sig = try decode(a, s);
    switch (n.len) {
        inline 256, 384, 512 => |len| {
            if (sig.len != len or n[0] < 128) return error.Unauthorized;
            const public = try rsa.PublicKey.fromBytes(try decode(a, key.e), n);
            const signature = rsa.PKCS1v1_5Signature.fromBytes(len, sig);
            try rsa.PKCS1v1_5Signature.concatVerify(len, &signature, &.{token[0 .. h.len + 1 + p.len]}, public, std.crypto.hash.sha2.Sha256);
        },
        else => return error.Unauthorized,
    }
    const claims = try std.json.parseFromSliceLeaky(std.json.Value, a, try decode(a, p), .{});
    return mapClaims(a, c, claims, now);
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
fn mapClaims(a: Allocator, c: Config, obj: std.json.Value, now: i64) !Identity {
    if (obj != .object or !eq(u8, try string(obj, "iss"), c.issuer) or !eq(u8, try string(obj, "aud"), c.audience)) return error.Unauthorized;
    const issued = try timestamp(obj, "iat");
    const expires = try timestamp(obj, "exp");
    if (issued > now or expires <= now or expires - issued > c.max_lifetime_seconds or (obj.object.contains("nbf") and try timestamp(obj, "nbf") > now)) return error.Unauthorized;
    const sub = try string(obj, "sub");
    const groups = obj.object.get(c.groups_claim) orelse return error.Unauthorized;
    if (groups != .array or groups.array.items.len > 256) return error.Unauthorized;
    var roles: std.ArrayList([]const u8) = .empty;
    for (groups.array.items) |g| {
        if (g != .string) return error.Unauthorized;
        for (c.mappings) |m| if (eq(u8, m.group, g.string) and !contains(roles.items, m.role)) try roles.append(a, m.role);
    }
    if (roles.items.len == 0) return error.Unauthorized;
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
    return .{ .username = name, .credential = try std.fmt.allocPrint(a, "oauth-token:{x}", .{&id}), .roles = roles.items, .metadata = try std.json.Stringify.valueAlloc(a, metadata, .{}), .expires = expires };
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
    const id = try mapClaims(a, cfg, claim, 10);
    try std.testing.expectEqualStrings("role:reader", id.roles[0]);
    try std.testing.expectEqualStrings("{\"region\":\"west\"}", id.metadata);
    try std.testing.expectError(error.Unauthorized, mapClaims(a, cfg, claim, 60));
    cfg.audience = "wrong";
    try std.testing.expectError(error.Unauthorized, mapClaims(a, cfg, claim, 10));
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
