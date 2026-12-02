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

//! Integrity-protected `requestState` for multi round-trip requests (MRTR).
//! A stateless server returns `InputRequiredResult.requestState`; the client
//! echoes it verbatim on the retry. Because the retry may carry authority
//! (for example a confirmed destructive operation), the state binds the
//! principal, the tool, a digest of the exact arguments and an expiry, and is
//! authenticated with HMAC-SHA256 so a client cannot forge or transplant it.
//!
//! The state is authenticated, not encrypted: it must not carry secrets.

const std = @import("std");

const HmacSha256 = std.crypto.auth.hmac.sha2.HmacSha256;
const base64 = std.base64.url_safe_no_pad;
const version_prefix = "mrtr1.";

pub const Claims = struct {
    principal: []const u8,
    tool: []const u8,
    /// Hex sha256 of the canonical tool arguments.
    arguments: []const u8,
    /// Server-chosen purpose, e.g. "confirm-drop-table".
    purpose: []const u8,
    expires_at_ms: u64,
};

pub const OpenError = error{ InvalidRequestState, ExpiredRequestState, RequestStateMismatch } || std.mem.Allocator.Error;

pub const Sealer = struct {
    key: [32]u8,

    pub fn seal(self: Sealer, alloc: std.mem.Allocator, claims: Claims) ![]u8 {
        const payload = try std.json.Stringify.valueAlloc(alloc, claims, .{});
        defer alloc.free(payload);
        var mac: [HmacSha256.mac_length]u8 = undefined;
        HmacSha256.create(&mac, payload, &self.key);
        const payload_len = base64.Encoder.calcSize(payload.len);
        const mac_len = base64.Encoder.calcSize(mac.len);
        const out = try alloc.alloc(u8, version_prefix.len + payload_len + 1 + mac_len);
        @memcpy(out[0..version_prefix.len], version_prefix);
        _ = base64.Encoder.encode(out[version_prefix.len..][0..payload_len], payload);
        out[version_prefix.len + payload_len] = '.';
        _ = base64.Encoder.encode(out[version_prefix.len + payload_len + 1 ..], &mac);
        return out;
    }

    /// Verify the state and that it was issued for exactly this principal,
    /// tool, arguments and purpose. Every failure is indistinguishable to the
    /// caller except expiry, which tells the client to start over.
    pub fn open(self: Sealer, alloc: std.mem.Allocator, token: []const u8, expected: Claims, now_ms: u64) OpenError!void {
        if (token.len > 4096 or !std.mem.startsWith(u8, token, version_prefix)) return error.InvalidRequestState;
        const body = token[version_prefix.len..];
        const dot = std.mem.indexOfScalar(u8, body, '.') orelse return error.InvalidRequestState;
        const payload_b64 = body[0..dot];
        const mac_b64 = body[dot + 1 ..];
        const payload_len = base64.Decoder.calcSizeForSlice(payload_b64) catch return error.InvalidRequestState;
        const payload = try alloc.alloc(u8, payload_len);
        defer alloc.free(payload);
        base64.Decoder.decode(payload, payload_b64) catch return error.InvalidRequestState;
        var mac: [HmacSha256.mac_length]u8 = undefined;
        if ((base64.Decoder.calcSizeForSlice(mac_b64) catch return error.InvalidRequestState) != mac.len) return error.InvalidRequestState;
        base64.Decoder.decode(&mac, mac_b64) catch return error.InvalidRequestState;
        var expected_mac: [HmacSha256.mac_length]u8 = undefined;
        HmacSha256.create(&expected_mac, payload, &self.key);
        if (!std.crypto.timing_safe.eql([HmacSha256.mac_length]u8, mac, expected_mac)) return error.InvalidRequestState;

        const parsed = std.json.parseFromSlice(Claims, alloc, payload, .{}) catch return error.InvalidRequestState;
        defer parsed.deinit();
        const claims = parsed.value;
        if (!std.mem.eql(u8, claims.principal, expected.principal) or
            !std.mem.eql(u8, claims.tool, expected.tool) or
            !std.mem.eql(u8, claims.arguments, expected.arguments) or
            !std.mem.eql(u8, claims.purpose, expected.purpose)) return error.RequestStateMismatch;
        if (now_ms >= claims.expires_at_ms) return error.ExpiredRequestState;
    }
};

/// Hex sha256 of a canonical encoding (object keys sorted recursively), so a
/// client that re-serializes the same arguments still matches.
pub fn argumentsDigest(alloc: std.mem.Allocator, value: std.json.Value) ![64]u8 {
    var arena_impl = std.heap.ArenaAllocator.init(alloc);
    defer arena_impl.deinit();
    const arena = arena_impl.allocator();
    var out: std.Io.Writer.Allocating = .init(arena);
    try writeCanonical(arena, &out.writer, value, 0);
    var hash: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(out.written(), &hash, .{});
    return std.fmt.bytesToHex(hash, .lower);
}

fn writeCanonical(alloc: std.mem.Allocator, writer: *std.Io.Writer, value: std.json.Value, depth: usize) !void {
    if (depth > 128) return error.ArgumentsTooDeep;
    switch (value) {
        .object => |object| {
            const keys = try alloc.dupe([]const u8, object.keys());
            defer alloc.free(keys);
            std.mem.sort([]const u8, keys, {}, struct {
                fn less(_: void, lhs: []const u8, rhs: []const u8) bool {
                    return std.mem.lessThan(u8, lhs, rhs);
                }
            }.less);
            try writer.writeByte('{');
            for (keys, 0..) |key, i| {
                if (i > 0) try writer.writeByte(',');
                try std.json.Stringify.value(key, .{}, writer);
                try writer.writeByte(':');
                try writeCanonical(alloc, writer, object.get(key).?, depth + 1);
            }
            try writer.writeByte('}');
        },
        .array => |array| {
            try writer.writeByte('[');
            for (array.items, 0..) |item, i| {
                if (i > 0) try writer.writeByte(',');
                try writeCanonical(alloc, writer, item, depth + 1);
            }
            try writer.writeByte(']');
        },
        else => try std.json.Stringify.value(value, .{}, writer),
    }
}

test "request state round-trips only for the same principal, tool, arguments and purpose" {
    const alloc = std.testing.allocator;
    const sealer: Sealer = .{ .key = @splat(7) };
    const claims: Claims = .{ .principal = "alice", .tool = "drop_table", .arguments = "aa", .purpose = "confirm", .expires_at_ms = 1000 };
    const token = try sealer.seal(alloc, claims);
    defer alloc.free(token);
    try sealer.open(alloc, token, claims, 999);
    try std.testing.expectError(error.ExpiredRequestState, sealer.open(alloc, token, claims, 1000));
    var other = claims;
    other.principal = "mallory";
    try std.testing.expectError(error.RequestStateMismatch, sealer.open(alloc, token, other, 1));
    other = claims;
    other.arguments = "bb";
    try std.testing.expectError(error.RequestStateMismatch, sealer.open(alloc, token, other, 1));
    const wrong_key: Sealer = .{ .key = @splat(8) };
    try std.testing.expectError(error.InvalidRequestState, wrong_key.open(alloc, token, claims, 1));
    try std.testing.expectError(error.InvalidRequestState, sealer.open(alloc, "mrtr1.e30.AAAA", claims, 1));
    try std.testing.expectError(error.InvalidRequestState, sealer.open(alloc, "garbage", claims, 1));
}

test "argument digests ignore object key order" {
    const alloc = std.testing.allocator;
    const a = try std.json.parseFromSlice(std.json.Value, alloc, "{\"b\":[1,{\"y\":2,\"x\":1}],\"a\":\"t\"}", .{});
    defer a.deinit();
    const b = try std.json.parseFromSlice(std.json.Value, alloc, "{\"a\":\"t\",\"b\":[1,{\"x\":1,\"y\":2}]}", .{});
    defer b.deinit();
    const c = try std.json.parseFromSlice(std.json.Value, alloc, "{\"a\":\"u\",\"b\":[1,{\"x\":1,\"y\":2}]}", .{});
    defer c.deinit();
    try std.testing.expectEqualSlices(u8, &(try argumentsDigest(alloc, a.value)), &(try argumentsDigest(alloc, b.value)));
    try std.testing.expect(!std.mem.eql(u8, &(try argumentsDigest(alloc, a.value)), &(try argumentsDigest(alloc, c.value))));
}
