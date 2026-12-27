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
const WindowedScope = @import("windowed_request_scope.zig").WindowedScope;
const Mac = std.crypto.auth.hmac.sha2.HmacSha256;

pub const prefix = "windowed-v1.";
const claims_size = 8 + 32 + 16;
pub const encoded_size = prefix.len + 2 * (claims_size + Mac.mac_length);

pub const Binding = struct {
    table: []const u8,
    principal: ?[]const u8,
};

pub const Claims = struct {
    scope: WindowedScope,
    id: u128,

    pub fn issue(self: Claims, key: []const u8, binding: Binding) [encoded_size]u8 {
        var bytes: [claims_size + Mac.mac_length]u8 = undefined;
        std.mem.writeInt(u64, bytes[0..8], self.scope.group, .big);
        bytes[8..40].* = self.scope.incarnation;
        std.mem.writeInt(u128, bytes[40..56], self.id, .big);
        bytes[claims_size..].* = tag(bytes[0..claims_size], key, binding);
        var token: [encoded_size]u8 = undefined;
        token[0..prefix.len].* = prefix.*;
        token[prefix.len..].* = std.fmt.bytesToHex(bytes, .lower);
        return token;
    }

    pub fn open(token: []const u8, key: []const u8, prior: ?[]const u8, binding: Binding) !Claims {
        if (token.len != encoded_size or !std.mem.startsWith(u8, token, prefix)) return error.InvalidRequestIdentity;
        var bytes: [claims_size + Mac.mac_length]u8 = undefined;
        _ = std.fmt.hexToBytes(&bytes, token[prefix.len..]) catch return error.InvalidRequestIdentity;
        const actual = bytes[claims_size..].*;
        const expected = tag(bytes[0..claims_size], key, binding);
        if (!std.crypto.timing_safe.eql([Mac.mac_length]u8, actual, expected)) {
            const overlap = prior orelse return error.InvalidRequestIdentity;
            const rotated = tag(bytes[0..claims_size], overlap, binding);
            if (!std.crypto.timing_safe.eql([Mac.mac_length]u8, actual, rotated)) return error.InvalidRequestIdentity;
        }
        const group = std.mem.readInt(u64, bytes[0..8], .big);
        const id = std.mem.readInt(u128, bytes[40..56], .big);
        if (group == 0 or id == 0) return error.InvalidRequestIdentity;
        return .{ .scope = .{ .group = group, .incarnation = bytes[8..40].* }, .id = id };
    }
};

fn tag(claims: []const u8, key: []const u8, binding: Binding) [Mac.mac_length]u8 {
    var mac = Mac.init(key);
    mac.update("Antfly public windowed batch token v1");
    mac.update(claims);
    const principal = binding.principal orelse "";
    var lengths: [17]u8 = undefined;
    std.mem.writeInt(u64, lengths[0..8], binding.table.len, .big);
    lengths[8] = @intFromBool(binding.principal != null);
    std.mem.writeInt(u64, lengths[9..17], principal.len, .big);
    mac.update(&lengths);
    mac.update(binding.table);
    mac.update(principal);
    return mac.finalResult();
}

test "windowed token binds the original shard, table, principal and signing key" {
    const claims: Claims = .{ .scope = .{ .group = 7, .incarnation = @splat(9) }, .id = (@as(u128, 41) << 64) | 17 };
    const binding: Binding = .{ .table = "docs", .principal = "writer" };
    var encoded = claims.issue("current signing key", binding);
    try std.testing.expectEqualDeep(claims, try Claims.open(&encoded, "current signing key", null, binding));
    try std.testing.expectEqualDeep(claims, try Claims.open(&encoded, "rotated signing key", "current signing key", binding));
    try std.testing.expectError(error.InvalidRequestIdentity, Claims.open(&encoded, "rotated signing key", null, binding));
    try std.testing.expectError(error.InvalidRequestIdentity, Claims.open(&encoded, "current signing key", null, .{ .table = "other", .principal = binding.principal }));
    try std.testing.expectError(error.InvalidRequestIdentity, Claims.open(&encoded, "current signing key", null, .{ .table = binding.table, .principal = null }));
    encoded[prefix.len + 2] = '1';
    try std.testing.expectError(error.InvalidRequestIdentity, Claims.open(&encoded, "current signing key", null, binding));
}
