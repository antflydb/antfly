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

pub const WindowedScope = struct {
    group: u64,
    incarnation: [32]u8,

    pub const encoded_size = 2 * (8 + 32);

    pub fn encode(self: WindowedScope) [encoded_size]u8 {
        var bytes: [8 + 32]u8 = undefined;
        std.mem.writeInt(u64, bytes[0..8], self.group, .big);
        bytes[8..].* = self.incarnation;
        return std.fmt.bytesToHex(bytes, .lower);
    }

    pub fn decode(encoded: []const u8) !WindowedScope {
        if (encoded.len != encoded_size) return error.InvalidRequestIdentity;
        var bytes: [8 + 32]u8 = undefined;
        _ = std.fmt.hexToBytes(&bytes, encoded) catch return error.InvalidRequestIdentity;
        return .{ .group = std.mem.readInt(u64, bytes[0..8], .big), .incarnation = bytes[8..].* };
    }
};

test "windowed request scope has a canonical group and incarnation encoding" {
    const scope: WindowedScope = .{ .group = 0x102030405060708, .incarnation = @splat(0xaf) };
    var encoded = scope.encode();
    try std.testing.expectEqualStrings("0102030405060708", encoded[0..16]);
    try std.testing.expectEqualDeep(scope, try WindowedScope.decode(&encoded));
    try std.testing.expectError(error.InvalidRequestIdentity, WindowedScope.decode(encoded[0 .. encoded.len - 1]));
    encoded[16] = 'z';
    try std.testing.expectError(error.InvalidRequestIdentity, WindowedScope.decode(&encoded));
}
