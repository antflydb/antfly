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

//! A terminal decision names the ordered voters in exactly one successor.
const std = @import("std");

pub const Anchor = struct {
    index: u64,
    hash: [32]u8,
};

pub const History = struct { group: u64, epoch: u64, application: u64, incarnation: ?[32]u8 = null, anchor: Anchor };

/// The caller has already verified this canonical terminal entry.
pub fn contains(bytes: []const u8, node: u64) bool {
    if (!std.mem.startsWith(u8, bytes, "QPS1")) return false;
    var pos: usize = 12;
    while (pos + 8 <= bytes.len) : (pos += 8) {
        if (std.mem.readInt(u64, bytes[pos..][0..8], .little) == node) return true;
    }
    return false;
}

/// A terminal record with no QuePaxa successor. The host's authorized
/// Raft migration plan names the recipient and authenticates the image.
pub const RaftReturn = struct {
    cut: u64,
    plan_digest: [32]u8,

    pub fn encode(self: RaftReturn, successor_epoch: u64) ![52]u8 {
        if (successor_epoch < 2 or self.cut == 0 or
            std.mem.allEqual(u8, &self.plan_digest, 0)) return error.InvalidConfiguration;
        var bytes: [52]u8 = undefined;
        bytes[0..4].* = "QPR1".*;
        std.mem.writeInt(u64, bytes[4..12], successor_epoch, .little);
        std.mem.writeInt(u64, bytes[12..20], self.cut, .little);
        bytes[20..52].* = self.plan_digest;
        return bytes;
    }

    pub fn decode(bytes: []const u8, successor_epoch: u64) !RaftReturn {
        if (bytes.len != 52 or !std.mem.eql(u8, bytes[0..4], "QPR1"))
            return error.InvalidConfiguration;
        const plan: RaftReturn = .{
            .cut = std.mem.readInt(u64, bytes[12..20], .little),
            .plan_digest = bytes[20..52].*,
        };
        if (!std.mem.eql(u8, bytes, &(try plan.encode(successor_epoch)))) return error.InvalidConfiguration;
        return plan;
    }
};

/// Use a separate hash function for terminal decisions. Every SHA-256
/// client digest and every 128-bit client request ID keeps its original meaning.
pub fn digest(data: []const u8) u256 {
    var hash = std.crypto.hash.Blake3.init(.{});
    hash.update("QuePaxa terminal entry v1");
    hash.update(data);
    var bytes: [32]u8 = undefined;
    hash.final(&bytes);
    return std.mem.readInt(u256, &bytes, .big);
}

pub fn encode(a: std.mem.Allocator, epoch: u64, members: []const u64) ![]u8 {
    if (members.len == 0 or members.len > 255) return error.InvalidConfiguration;
    const bytes = try a.alloc(u8, 12 + 8 * members.len);
    errdefer a.free(bytes);
    @memcpy(bytes[0..4], "QPS1");
    std.mem.writeInt(u64, bytes[4..12], epoch, .little);
    for (members, 0..) |member, i| std.mem.writeInt(u64, bytes[12 + i * 8 ..][0..8], member, .little);
    try validate(bytes, epoch);
    return bytes;
}

pub fn validate(bytes: []const u8, epoch: u64) !void {
    if (bytes.len < 20 or bytes.len > 12 + 255 * 8 or (bytes.len - 12) % 8 != 0 or
        !std.mem.eql(u8, bytes[0..4], "QPS1") or epoch < 2 or
        std.mem.readInt(u64, bytes[4..12], .little) != epoch) return error.InvalidConfiguration;
    var pos: usize = 12;
    while (pos < bytes.len) : (pos += 8) {
        const member = bytes[pos..][0..8];
        if (std.mem.readInt(u64, member, .little) == 0) return error.InvalidConfiguration;
        var prev: usize = 12;
        while (prev < pos) : (prev += 8) if (std.mem.eql(u8, member, bytes[prev..][0..8])) {
            return error.InvalidConfiguration;
        };
    }
}

/// Commits to the order, original epoch and exact contents of inherited slots.
pub fn extend(prior: [32]u8, epoch: u64, value: u256) [32]u8 {
    var data: [72]u8 = undefined;
    data[0..32].* = prior;
    std.mem.writeInt(u64, data[32..40], epoch, .little);
    std.mem.writeInt(u256, data[40..72], value, .big);
    var result: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(&data, &result, .{});
    return result;
}
