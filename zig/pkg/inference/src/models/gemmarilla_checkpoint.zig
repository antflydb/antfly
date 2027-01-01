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

//! Full-reader SafeTensors. Only the payload changes. The header must
//! exactly match the pinned release plus the following two metadata fields.
const std = @import("std");
const digest = @import("memorilla.zig").digest;
const prefix = "\"__metadata__\":{\"antfly_base_sha256\":\"";
const middle = "\",\"antfly_payload_sha256\":\"";
const suffix = "\"},";
const extra = std.mem.alignForward(usize, prefix.len + middle.len + suffix.len + 128, 8);
pub const max_size = 80 * 1024 * 1024;

fn metadata(base: [64]u8, payload: []const u8) [extra]u8 {
    var buf: [extra]u8 = @splat(' ');
    _ = std.fmt.bufPrint(&buf, "{s}{s}{s}{s}{s}", .{ prefix, base, middle, digest(payload), suffix }) catch unreachable;
    return buf;
}

/// header is the verified release header, including the length field.
pub fn encode(a: std.mem.Allocator, base: [64]u8, header: []const u8, payload: []const u8) ![]u8 {
    const out = try a.alloc(u8, header.len + extra + payload.len);
    std.mem.writeInt(u64, out[0..8], header.len - 8 + extra, .little);
    out[8] = '{';
    @memcpy(out[9..][0..extra], &metadata(base, payload));
    @memcpy(out[9 + extra ..][0 .. header.len - 9], header[9..]);
    @memcpy(out[header.len + extra ..], payload);
    return out;
}

/// Never parse offsets or allocate based on an adapter's contents.
pub fn verify(bytes: []const u8, base: [64]u8, header: []const u8, payload_len: usize) ![]const u8 {
    if (bytes.len != header.len + extra + payload_len or std.mem.readInt(u64, bytes[0..8], .little) != header.len - 8 + extra or bytes[8] != '{' or
        !std.mem.eql(u8, bytes[9 + extra ..][0 .. header.len - 9], header[9..])) return error.InvalidReaderCheckpoint;
    const payload = bytes[header.len + extra ..];
    if (!std.mem.eql(u8, bytes[9..][0..extra], &metadata(base, payload))) return error.ReaderDigestMismatch;
    return payload;
}

test "Gemmarilla full reader verifies header, base and payload" {
    try @import("../architectures/built.zig").skipUnless(.gpt);
    const a = std.testing.allocator;
    const header = "12345678{\"tensor\":{}}";
    const base = digest("base");
    const bytes = try encode(a, base, header, "data");
    defer a.free(bytes);
    try std.testing.expectEqualStrings("data", try verify(bytes, base, header, 4));
    try std.testing.expectError(error.ReaderDigestMismatch, verify(bytes, digest("other"), header, 4));
    try std.testing.expectError(error.InvalidReaderCheckpoint, verify(bytes[1..], base, header, 4));
    bytes[9 + extra] ^= 1;
    try std.testing.expectError(error.InvalidReaderCheckpoint, verify(bytes, base, header, 4));
    bytes[9 + extra] ^= 1;
    bytes[bytes.len - 1] ^= 1;
    try std.testing.expectError(error.ReaderDigestMismatch, verify(bytes, base, header, 4));
}
