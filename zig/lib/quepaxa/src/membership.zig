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

pub const History = struct {
    group: u64,
    epoch: u64,
    application: u64,
    incarnation: ?[32]u8 = null,
    anchor: Anchor,
    snapshot_base: ?Anchor = null,
    /// Some application payloads through this index need a checkpoint.
    compacted_through: u64 = 0,
};

/// The caller has already verified this canonical terminal entry.
pub fn contains(bytes: []const u8, node: u64) bool {
    const roster = voterBytes(bytes) orelse return false;
    for (0..roster.len / 8) |index| {
        if (std.mem.readInt(u64, roster[index * 8 ..][0..8], .little) == node) return true;
    }
    return false;
}

fn voterBytes(bytes: []const u8) ?[]const u8 {
    const start: usize = if (std.mem.startsWith(u8, bytes, "QPS1"))
        12
    else if (std.mem.startsWith(u8, bytes, "QPS2"))
        44
    else
        return null;
    if (bytes.len < start + 8 or bytes.len > start + 255 * 8 or (bytes.len - start) % 8 != 0)
        return null;
    return bytes[start..];
}

pub fn planDigest(bytes: []const u8, epoch: u64) !?[32]u8 {
    try validate(bytes, epoch);
    return if (std.mem.startsWith(u8, bytes, "QPS2")) bytes[12..44].* else null;
}

pub fn matchesVoters(bytes: []const u8, epoch: u64, members: []const u64) bool {
    validate(bytes, epoch) catch return false;
    const roster = voterBytes(bytes).?;
    if (members.len != roster.len / 8) return false;
    for (members, 0..) |member, index| {
        if (std.mem.readInt(u64, roster[index * 8 ..][0..8], .little) != member) return false;
    }
    return true;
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
    return encodeWithPlan(a, epoch, members, null);
}

pub fn encodePlanned(a: std.mem.Allocator, epoch: u64, members: []const u64, plan: [32]u8) ![]u8 {
    return encodeWithPlan(a, epoch, members, plan);
}

fn encodeWithPlan(a: std.mem.Allocator, epoch: u64, members: []const u64, plan: ?[32]u8) ![]u8 {
    if (members.len == 0 or members.len > 255) return error.InvalidConfiguration;
    const start: usize = if (plan == null) 12 else 44;
    const bytes = try a.alloc(u8, start + 8 * members.len);
    errdefer a.free(bytes);
    @memcpy(bytes[0..4], if (plan == null) "QPS1" else "QPS2");
    std.mem.writeInt(u64, bytes[4..12], epoch, .little);
    if (plan) |digest_bytes| bytes[12..44].* = digest_bytes;
    for (members, 0..) |member, i| std.mem.writeInt(u64, bytes[start + i * 8 ..][0..8], member, .little);
    try validate(bytes, epoch);
    return bytes;
}

pub fn validate(bytes: []const u8, epoch: u64) !void {
    const roster = voterBytes(bytes) orelse return error.InvalidConfiguration;
    if (epoch < 2 or (std.mem.startsWith(u8, bytes, "QPS2") and std.mem.allEqual(u8, bytes[12..44], 0)) or
        std.mem.readInt(u64, bytes[4..12], .little) != epoch) return error.InvalidConfiguration;
    var pos: usize = 0;
    while (pos < roster.len) : (pos += 8) {
        const member = roster[pos..][0..8];
        if (std.mem.readInt(u64, member, .little) == 0) return error.InvalidConfiguration;
        var prev: usize = 0;
        while (prev < pos) : (prev += 8) if (std.mem.eql(u8, member, roster[prev..][0..8])) {
            return error.InvalidConfiguration;
        };
    }
}

/// Immutable inputs for reconstructing a certified prefix off the log lock.
/// A streaming caller supplies candidate decision digests and compares the
/// resulting chain with the certified endpoint before using its output.
pub const PrefixProof = struct {
    base: Anchor,
    end: Anchor,
    current_epoch: u64,
    parent_index: ?u64,
    inherited_cuts: []const u64,

    pub fn deinit(self: PrefixProof, a: std.mem.Allocator) void {
        a.free(self.inherited_cuts);
    }

    pub fn extendAt(self: PrefixProof, index: u64, prior: [32]u8, value: u256) [32]u8 {
        return extend(prior, originalEpoch(self.current_epoch, self.parent_index, self.inherited_cuts, index), value);
    }
};

pub fn originalEpoch(current: u64, parent_index: ?u64, inherited_cuts: []const u64, index: u64) u64 {
    // Each cut ends one old epoch, starting with genesis epoch one.
    if (index > (parent_index orelse return current)) return current;
    return 1 + std.sort.lowerBound(u64, inherited_cuts, index, struct {
        fn order(lhs: u64, rhs: u64) std.math.Order {
            return std.math.order(lhs, rhs);
        }
    }.order);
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
