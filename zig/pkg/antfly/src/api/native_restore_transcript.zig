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
const Sha256 = std.crypto.hash.sha2.Sha256;

pub const Digest = [Sha256.digest_length]u8;
pub const empty: Digest = @splat(0);

pub const Row = struct {
    key: []const u8,
    json: []const u8,
    version: u64 = 0,
    ttl_source_ns: ?i128 = null,

    pub fn digest(self: Row) Digest {
        var hash = Sha256.init(.{});
        hash.update("antfly/native-restore-row/v1");
        for ([_][]const u8{ self.key, self.json }) |bytes| {
            var length: [8]u8 = undefined;
            std.mem.writeInt(u64, &length, bytes.len, .big);
            hash.update(&length);
            hash.update(bytes);
        }
        var sidecar: [25]u8 = undefined;
        std.mem.writeInt(u64, sidecar[0..8], self.version, .big);
        sidecar[8] = @intFromBool(self.ttl_source_ns != null);
        std.mem.writeInt(i128, sidecar[9..25], self.ttl_source_ns orelse 0, .big);
        hash.update(&sidecar);
        var result: Digest = undefined;
        hash.final(&result);
        return result;
    }
};

/// A completed range depends on the row sequence, regardless of page
/// boundaries or whether replay resumed from an intermediate cursor.
pub fn append(previous: Digest, row_digest: Digest) Digest {
    var hash = Sha256.init(.{});
    hash.update("antfly/native-restore-range-rows/v1");
    hash.update(&previous);
    hash.update(&row_digest);
    var result: Digest = undefined;
    hash.final(&result);
    return result;
}

test "restore row transcript resumes at the exact prefix and binds original metadata" {
    const rows = [_]Row{
        .{ .key = "a", .json = "{}", .version = 1 },
        .{ .key = "b", .json = "{\"x\":1}", .version = 2, .ttl_source_ns = -1 },
    };
    var complete = empty;
    for (rows) |row| complete = append(complete, row.digest());
    try std.testing.expectEqualStrings("1e6d625336a2e7fcd2aacbca4209224426b5e315e1ecfb2e7f53ffa18be6e9a9", &std.fmt.bytesToHex(complete, .lower));
    const persisted = append(empty, rows[0].digest());
    try std.testing.expectEqual(complete, append(persisted, rows[1].digest()));
    try std.testing.expect(!std.mem.eql(u8, &complete, &append(append(empty, rows[1].digest()), rows[0].digest())));
    var changed = rows[1];
    changed.ttl_source_ns = null;
    try std.testing.expect(!std.mem.eql(u8, &complete, &append(persisted, changed.digest())));
    changed = rows[1];
    changed.version += 1;
    try std.testing.expect(!std.mem.eql(u8, &complete, &append(persisted, changed.digest())));
    changed = rows[1];
    changed.json = "{}";
    try std.testing.expect(!std.mem.eql(u8, &complete, &append(persisted, changed.digest())));
}
