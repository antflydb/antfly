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

//! Selection is part of the authenticated credential. A list of memberships
//! never implies permission to read their union, even for one-element lists.
const std = @import("std");
const Allocator = std.mem.Allocator;

fn valid(id: []const u8) bool {
    return id.len != 0 and id.len <= 256 and std.mem.indexOfScalar(u8, id, 0) == null and std.unicode.utf8ValidateSlice(id);
}

pub fn selected(a: Allocator, metadata: []const u8) !?[]const u8 {
    if (metadata.len == 0 or std.mem.eql(u8, metadata, "{}")) return null;
    var parsed = std.json.parseFromSlice(std.json.Value, a, metadata, .{}) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.InvalidTenantClaim,
    };
    defer parsed.deinit();
    if (parsed.value != .object) return error.InvalidTenantClaim;
    const members = parsed.value.object.get("tenant_ids");
    const tenant = parsed.value.object.get("tenant_id") orelse {
        if (members != null) return error.InvalidTenantClaim;
        return null;
    };
    if (tenant != .string or !valid(tenant.string)) return error.InvalidTenantClaim;
    if (members) |ids| {
        if (ids != .array or ids.array.items.len > 1024) return error.InvalidTenantClaim;
        var seen: std.StringHashMapUnmanaged(void) = .empty;
        defer seen.deinit(a);
        for (ids.array.items) |id| {
            if (id != .string or !valid(id.string) or (try seen.getOrPut(a, id.string)).found_existing) return error.InvalidTenantClaim;
        }
        if (!seen.contains(tenant.string)) return error.InvalidTenantClaim;
    }
    return try a.dupe(u8, tenant.string);
}

pub const Session = [prefix.len + 64]u8;
pub const prefix = "tenant-session-v1:";

// Sessions outlive individual proofs. Keep stable renewals within an issuer,
// credential and tenant, and fence user recreation or gateway revocation.
// Length-prefix both strings so embedded delimiters cannot alias another key.
pub fn session(credential: []const u8, instance: ?[16]u8, tenant: []const u8, revision: u64) Session {
    var hash = std.crypto.hash.Blake3.init(.{});
    hash.update(prefix);
    hash.update(&(instance orelse @as([16]u8, @splat(0))));
    var buf: [8]u8 = undefined;
    std.mem.writeInt(u64, &buf, revision, .big);
    hash.update(&buf);
    for ([_][]const u8{ credential, tenant }) |part| {
        std.mem.writeInt(u64, &buf, part.len, .big);
        hash.update(&buf);
        hash.update(part);
    }
    var result: [32]u8 = undefined;
    hash.final(&result);
    return prefix.* ++ std.fmt.bytesToHex(result, .lower);
}

test "single selection is required and must be an exact membership" {
    const a = std.testing.allocator;
    for ([_][]const u8{
        \\{"tenant_ids":["a"]}
        ,
        \\{"tenant_id":"a","tenant_ids":[]}
        ,
        \\{"tenant_id":"a","tenant_ids":["A"]}
        ,
        \\{"tenant_id":"a","tenant_ids":["a","a"]}
        ,
        \\{"tenant_id":"a","tenant_ids":["a",null]}
        ,
        \\{"tenant_id":"a","tenant_ids":"a"}
        ,
        \\{"tenant_id":"a","tenant_id":"b"}
        ,
        \\{"tenant_id":"a\u0000b"}
        ,
    }) |input| try std.testing.expectError(error.InvalidTenantClaim, selected(a, input));
    try std.testing.expect(try selected(a, "{}") == null);
    const chosen = (try selected(a,
        \\{"tenant_ids":["a","b"],"tenant_id":"b"}
    )).?;
    defer a.free(chosen);
    try std.testing.expectEqualStrings("b", chosen);
}

test "tenant sessions fence membership changes, key changes, recreation and revocation" {
    const first = session("trusted:x:y", null, "a", 1);
    try std.testing.expectEqual(first, session("trusted:x:y", null, "a", 1));
    for ([_]Session{
        session("trusted:x:y", null, "b", 1),
        session("trusted:x:y", null, "a", 2),
        session("trusted:x", null, "y:a", 1),
        session("trusted:x:y", @splat(1), "a", 1),
        session("api-key:x:y", null, "a", 1),
    }) |other| try std.testing.expect(!std.mem.eql(u8, &first, &other));
}

pub const Range = struct {
    from: []const u8,
    to: []const u8,
    inclusive: bool,

    pub fn accepts(key_prefix: []const u8, id: []const u8) bool {
        if (!std.mem.startsWith(u8, id, key_prefix) or id.len <= key_prefix.len or id.len > 1024) return false;
        for (id[key_prefix.len..]) |c| if (!std.ascii.isAlphanumeric(c) and c != '-' and c != '_') return false;
        return true;
    }

    /// Same leading component as sdk.NewTenantPartition. A narrower
    /// continuation is never replaced by the beginning of the tenant.
    pub fn init(a: Allocator, tenant: []const u8, after: ?[]const u8) !Range {
        if (!valid(tenant)) return error.InvalidTenantClaim;
        const codec = std.base64.url_safe_no_pad.Encoder;
        const n = codec.calcSize(tenant.len);
        const bytes = try a.alloc(u8, n + 3);
        errdefer a.free(bytes);
        @memcpy(bytes[0..2], "t/");
        _ = codec.encode(bytes[2..][0..n], tenant);
        bytes[n + 2] = '/';
        if (after) |key| {
            if (!std.mem.startsWith(u8, key, bytes)) return error.Forbidden;
        }
        const upper = try a.dupe(u8, bytes);
        upper[n + 2] = '0';
        if (after != null) a.free(bytes);
        return .{ .from = after orelse bytes, .to = upper, .inclusive = after == null };
    }
};

test "tenant routing matches the SDK and preserves exclusive continuations" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const first = try Range.init(a, "a/b", null);
    try std.testing.expectEqualStrings("t/YS9i/", first.from);
    try std.testing.expectEqualStrings("t/YS9i0", first.to);
    try std.testing.expect(first.inclusive);
    const next = try Range.init(a, "a/b", "t/YS9i/eA");
    try std.testing.expect(!next.inclusive);
    try std.testing.expectEqualStrings("t/YS9i/eA", next.from);
    try std.testing.expectError(error.Forbidden, Range.init(a, "a/b", "t/YQ/eA"));
    try std.testing.expectError(error.Forbidden, Range.init(a, "a/b", first.to));
}
