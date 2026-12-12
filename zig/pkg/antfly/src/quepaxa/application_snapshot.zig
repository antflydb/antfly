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

//! An authenticated cut of the table's two application stores and outcomes.
//! The receiver must independently have the matching retained consensus log.
const std = @import("std");

pub const Snapshot = struct {
    const magic = "AFQASNP1";
    const header_len = 88;
    const tag_len = 32;

    pub const Images = struct {
        index: u64,
        projection: []const u8,
        native: []const u8,
    };

    pub const Cut = struct {
        group: u64,
        application: u64,
        index: u64,
        prefix: [32]u8,
    };

    cut: Cut,
    images: Images,
    results: []const u8,
    tag: [32]u8,

    pub fn encodedSize(projection: usize, native: usize, results: usize) !usize {
        const images = try std.math.add(usize, projection, native);
        const payload = try std.math.add(usize, images, results);
        return std.math.add(usize, payload, header_len + tag_len);
    }

    pub fn seal(a: std.mem.Allocator, cut: Cut, images: Images, results: []const u8, key: [32]u8) ![]u8 {
        if (cut.index == 0 or cut.index != images.index or images.projection.len == 0 or images.native.len == 0)
            return error.InvalidApplicationSnapshot;
        const bytes = try a.alloc(u8, try encodedSize(images.projection.len, images.native.len, results.len));
        const header = bytes[0..header_len];
        header[0..8].* = magic.*;
        std.mem.writeInt(u64, header[8..16], cut.group, .big);
        std.mem.writeInt(u64, header[16..24], cut.application, .big);
        std.mem.writeInt(u64, header[24..32], cut.index, .big);
        header[32..64].* = cut.prefix;
        std.mem.writeInt(u64, header[64..72], images.projection.len, .big);
        std.mem.writeInt(u64, header[72..80], images.native.len, .big);
        std.mem.writeInt(u64, header[80..88], results.len, .big);
        const native_at = header_len + images.projection.len;
        const results_at = native_at + images.native.len;
        const tag_at = results_at + results.len;
        @memcpy(bytes[header_len..native_at], images.projection);
        @memcpy(bytes[native_at..results_at], images.native);
        @memcpy(bytes[results_at..tag_at], results);
        bytes[tag_at..][0..tag_len].* = authenticate(key, bytes[0..tag_at]);
        return bytes;
    }

    pub fn open(bytes: []const u8, key: [32]u8, limit: usize) !Snapshot {
        if (bytes.len > limit) return error.SnapshotTooLarge;
        if (bytes.len <= header_len + tag_len) return error.InvalidApplicationSnapshot;
        const header = bytes[0..header_len];
        if (!std.mem.eql(u8, header[0..8], magic)) return error.InvalidApplicationSnapshot;
        const index = std.mem.readInt(u64, header[24..32], .big);
        const projection_len = try sizeFrom(header[64..72]);
        const native_len = try sizeFrom(header[72..80]);
        const results_len = try sizeFrom(header[80..88]);
        const total = encodedSize(projection_len, native_len, results_len) catch return error.InvalidApplicationSnapshot;
        if (index == 0 or projection_len == 0 or native_len == 0 or bytes.len != total)
            return error.InvalidApplicationSnapshot;
        const tag_at = total - tag_len;
        const tag = bytes[tag_at..][0..tag_len].*;
        if (!std.crypto.timing_safe.eql([tag_len]u8, tag, authenticate(key, bytes[0..tag_at])))
            return error.InvalidApplicationSnapshot;
        const native_at = header_len + projection_len;
        const results_at = native_at + native_len;
        return .{
            .cut = .{
                .group = std.mem.readInt(u64, header[8..16], .big),
                .application = std.mem.readInt(u64, header[16..24], .big),
                .index = index,
                .prefix = header[32..64].*,
            },
            .images = .{ .index = index, .projection = bytes[header_len..native_at], .native = bytes[native_at..results_at] },
            .results = bytes[results_at..tag_at],
            .tag = tag,
        };
    }

    fn sizeFrom(bytes: *const [8]u8) !usize {
        return std.math.cast(usize, std.mem.readInt(u64, bytes, .big)) orelse error.InvalidApplicationSnapshot;
    }

    fn authenticate(key: [32]u8, bytes: []const u8) [tag_len]u8 {
        var mac = std.crypto.auth.hmac.sha2.HmacSha256.init(&key);
        mac.update("Antfly QuePaxa table application snapshot v1");
        mac.update(bytes);
        return mac.finalResult();
    }
};

test "application snapshot at imported base has an empty post-import result journal" {
    const a = std.testing.allocator;
    const cut: Snapshot.Cut = .{ .group = 3, .application = 7, .index = 701, .prefix = @splat(4) };
    const images: Snapshot.Images = .{ .index = cut.index, .projection = "metadata", .native = "rows" };
    const key: [32]u8 = @splat(9);
    const bytes = try Snapshot.seal(a, cut, images, &.{}, key);
    defer a.free(bytes);
    const opened = try Snapshot.open(bytes, key, bytes.len);
    try std.testing.expectEqualDeep(cut, opened.cut);
    try std.testing.expectEqualDeep(images, opened.images);
    try std.testing.expectEqual(0, opened.results.len);
}
