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

//! Shard work assignments are ordered alongside their publications.
const std = @import("std");

pub const Token = struct {
    group: u64,
    application: u64,
    incarnation: [32]u8,
    configuration: u64,
    node: u64,
    generation: u64,
    /// The value chosen for the assignment, including its unique request ID.
    decision: u256,

    pub const Encoded = [104]u8;

    pub fn encode(self: Token) Encoded {
        var bytes: Encoded = undefined;
        std.mem.writeInt(u64, bytes[0..8], self.group, .big);
        std.mem.writeInt(u64, bytes[8..16], self.application, .big);
        bytes[16..48].* = self.incarnation;
        std.mem.writeInt(u64, bytes[48..56], self.configuration, .big);
        std.mem.writeInt(u64, bytes[56..64], self.node, .big);
        std.mem.writeInt(u64, bytes[64..72], self.generation, .big);
        std.mem.writeInt(u256, bytes[72..104], self.decision, .big);
        return bytes;
    }

    pub fn decode(bytes: Encoded) Token {
        return .{
            .group = std.mem.readInt(u64, bytes[0..8], .big),
            .application = std.mem.readInt(u64, bytes[8..16], .big),
            .incarnation = bytes[16..48].*,
            .configuration = std.mem.readInt(u64, bytes[48..56], .big),
            .node = std.mem.readInt(u64, bytes[56..64], .big),
            .generation = std.mem.readInt(u64, bytes[64..72], .big),
            .decision = std.mem.readInt(u256, bytes[72..104], .big),
        };
    }

    pub fn requireCurrent(self: Token, current: Token) !void {
        if (!self.equals(current)) return error.ShardWorkChanged;
    }

    pub fn equals(self: Token, other: Token) bool {
        return std.meta.eql(self, other);
    }
};

pub const Claim = struct {
    previous: u64,
    node: u64,

    /// Every voter in the assignment's configuration advertised support,
    /// and the context decoder barrier was applied before this assignment.
    context_ready: bool = false,

    const magic = "QWO1";
    const ordered = "QWO2";

    /// The claim and its position-preserving close occupy one chosen slot.
    /// Assignment storage keeps the original fixed-width claim encoding.
    pub fn atStatement(self: Claim, a: std.mem.Allocator, close: []const u8) ![]u8 {
        if (self.node == 0 or close.len == 0) return error.InvalidShardWorkClaim;
        return std.mem.concat(a, u8, &.{ ordered, &self.encode(), close });
    }

    pub fn isStatement(bytes: []const u8) bool {
        return std.mem.startsWith(u8, bytes, ordered);
    }

    pub const Entry = struct { claim: Claim, close: ?[]const u8 = null };

    pub fn entry(bytes: []const u8) !?Entry {
        if (isStatement(bytes)) {
            const offset = ordered.len + size;
            if (bytes.len <= offset) return error.InvalidShardWorkClaim;
            return .{
                .claim = try decode(bytes[ordered.len..offset]) orelse return error.InvalidShardWorkClaim,
                .close = bytes[offset..],
            };
        }
        return .{ .claim = try decode(bytes) orelse return null };
    }

    pub const size = magic.len + 17;

    pub fn encode(self: Claim) [size]u8 {
        var bytes: [size]u8 = undefined;
        bytes[0..4].* = magic.*;
        std.mem.writeInt(u64, bytes[4..12], self.previous, .big);
        std.mem.writeInt(u64, bytes[12..20], self.node, .big);
        bytes[20] = @intFromBool(self.context_ready);
        return bytes;
    }

    pub fn decode(bytes: []const u8) !?Claim {
        if (!std.mem.startsWith(u8, bytes, magic)) return null;
        if (bytes.len != size or bytes[20] > 1) return error.InvalidShardWorkClaim;
        const claim = Claim{
            .context_ready = bytes[20] == 1,
            .previous = std.mem.readInt(u64, bytes[4..12], .big),
            .node = std.mem.readInt(u64, bytes[12..20], .big),
        };
        if (claim.node == 0) return error.InvalidShardWorkClaim;
        return claim;
    }
};

pub const Assignment = struct {
    claim: Claim,
    generation: u64,
    configuration: u64,

    pub const size = Claim.size + 16;

    pub fn encode(self: Assignment) [size]u8 {
        var bytes: [size]u8 = undefined;
        bytes[0..Claim.size].* = self.claim.encode();
        std.mem.writeInt(u64, bytes[Claim.size..][0..8], self.generation, .big);
        std.mem.writeInt(u64, bytes[Claim.size + 8 ..][0..8], self.configuration, .big);
        return bytes;
    }

    pub fn decode(bytes: []const u8) !Assignment {
        if (bytes.len != size) return error.InvalidShardWorkClaim;
        const result: Assignment = .{
            .claim = (try Claim.decode(bytes[0..Claim.size])) orelse return error.InvalidShardWorkClaim,
            .generation = std.mem.readInt(u64, bytes[Claim.size..][0..8], .big),
            .configuration = std.mem.readInt(u64, bytes[Claim.size + 8 ..][0..8], .big),
        };
        if (result.configuration == 0 or result.generation <= result.claim.previous)
            return error.InvalidShardWorkClaim;
        return result;
    }

    /// A stale claim is an ordered no-op. A valid successor is scoped to
    /// the exact log position and configuration that admitted the claim.
    pub fn advance(current: ?Assignment, claim: Claim, index: u64, configuration: u64) !?Assignment {
        const previous = if (current) |old| old.generation else 0;
        if (previous != claim.previous) return current;
        if (index <= previous or configuration == 0) return error.InvalidShardWorkClaim;
        return .{ .claim = claim, .generation = index, .configuration = configuration };
    }

    pub fn requireLocal(self: Assignment, config: anytype, decision: u256) !Token {
        const current = self.token(config, decision) orelse return error.ShardWorkChanged;
        if (current.node != config.node) return error.ShardWorkChanged;
        return current;
    }

    pub fn contextReady(self: Assignment, configuration: u64) bool {
        return self.configuration == configuration and self.claim.context_ready;
    }

    pub fn token(self: Assignment, config: anytype, decision: u256) ?Token {
        if (self.configuration != config.epoch or
            std.mem.indexOfScalar(u64, &config.members, self.claim.node) == null) return null;
        return .{
            .group = config.group,
            .application = config.application,
            .incarnation = config.incarnation orelse return null,
            .configuration = config.epoch,
            .node = self.claim.node,
            .generation = self.generation,
            .decision = decision,
        };
    }
};

test "QuePaxa shard work transfers between voters bind activation to the configuration" {
    const active: Assignment = .{
        .claim = .{ .previous = 1, .node = 4, .context_ready = true },
        .generation = 5,
        .configuration = 2,
    };
    // The ordered form must bind the context proof as well as the close.
    const command = try active.claim.atStatement(std.testing.allocator, "close");
    defer std.testing.allocator.free(command);
    const entry = (try Claim.entry(command)).?;
    try std.testing.expectEqualDeep(active.claim, entry.claim);
    try std.testing.expectEqualStrings("close", entry.close.?);
    command[Claim.ordered.len + 20] = 2;
    try std.testing.expectError(error.InvalidShardWorkClaim, Claim.entry(command));
    try std.testing.expectError(error.InvalidShardWorkClaim, Claim.entry(command[0 .. Claim.ordered.len + Claim.size]));
    var bytes = active.encode();
    const restored = try Assignment.decode(&bytes);
    try std.testing.expectEqualDeep(active, restored);
    try std.testing.expect(restored.contextReady(2));
    try std.testing.expect(!restored.contextReady(3));
    bytes[20] = 2;
    try std.testing.expectError(error.InvalidShardWorkClaim, Assignment.decode(&bytes));
}
