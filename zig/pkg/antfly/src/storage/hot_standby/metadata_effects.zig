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

//! Incremental metadata KV effects and bounded full-authority checkpoints.
const std = @import("std");
const stable_sort = @import("antfly_local_sources").common_stable_sort;
const capture_mod = @import("antfly_local_sources").storage_txn_mutation_capture;
const root_enrollment = @import("../../metadata/store_root_enrollment.zig");
const GroupFloor = @import("../../metadata/hybrid_proof.zig").GroupFloor;
pub const prefix = "\x00\x00__metadata__:standalone_ha:";
pub const source_key = prefix ++ "source";
pub const sequence_key = prefix ++ "sequence";
pub const outbox_key = prefix ++ "outbox";
pub const replay_key = prefix ++ "replay";
pub const digest_key = prefix ++ "digest";
pub const max_effect_bytes = 256 * 1024 * 1024;
pub const max_row_bytes = 128 * 1024 * 1024;
pub const legacy_magic = "AFMH";
pub const native_restore_pq_magic = "AFMP";
const PolicyBits = u6;

/// Wire order is fixed. A reader must understand every proof policy in
/// an effect or checkpoint before it can replay or promote that state.
pub const ProofPolicies = packed struct(PolicyBits) {
    native_restore: bool = false,
    replication_bootstrap: bool = false,
    initial_child: bool = false,
    managed_checkpoint: bool = false,
    signed_manifest: bool = false,
    replication_receipts: bool = false,

    /// A new group policy must have a named wire bit. The enum order is
    /// independent of the historical packed order used by both codecs.
    fn captureFloor(self: *ProofPolicies, group: u64, key: []const u8) !void {
        const address = GroupFloor.address(key) orelse return;
        if (address.group != group) return error.InvalidMetadataHAEffect;
        switch (address.floor) {
            inline else => |floor| @field(self, @tagName(floor)) = true,
        }
    }

    pub fn observeFloor(self: ProofPolicies, seen: *ProofPolicies, group: u64, row: Row, comptime invalid: anyerror) !void {
        const address = GroupFloor.address(row.key) orelse return;
        if (address.group != group) return invalid;
        switch (address.floor) {
            inline else => |floor| {
                const name = @tagName(floor);
                if (!@field(self, name) or @field(seen, name)) return invalid;
                if (!std.mem.eql(u8, row.value orelse return invalid, floor.descriptor().marker)) return invalid;
                @field(seen, name) = true;
            },
        }
    }

    pub fn sameFloors(self: ProofPolicies, seen: ProofPolicies) bool {
        inline for (comptime std.meta.tags(GroupFloor).*) |floor| {
            if (@field(self, @tagName(floor)) != @field(seen, @tagName(floor))) return false;
        }
        return true;
    }

    const effects = [1 << @bitSizeOf(PolicyBits)]*const [4]u8{
        legacy_magic, native_restore_pq_magic, "AFMQ", "AFMR", "AFMT", "AFMU", "AFMV", "AFMW",
        "AFC0",       "AFC1",                  "AFC2", "AFC3", "AFC4", "AFC5", "AFC6", "AFC7",
        "AFR0",       "AFR1",                  "AFR2", "AFR3", "AFR4", "AFR5", "AFR6", "AFR7",
        "AFR8",       "AFR9",                  "AFRa", "AFRb", "AFRc", "AFRd", "AFRe", "AFRf",
        "AFT0",       "AFT1",                  "AFT2", "AFT3", "AFT4", "AFT5", "AFT6", "AFT7",
        "AFT8",       "AFT9",                  "AFTa", "AFTb", "AFTc", "AFTd", "AFTe", "AFTf",
        "AFTg",       "AFTh",                  "AFTi", "AFTj", "AFTk", "AFTl", "AFTm", "AFTn",
        "AFTo",       "AFTp",                  "AFTq", "AFTr", "AFTs", "AFTt", "AFTu", "AFTv",
    };
    const checkpoints = blk: {
        @setEvalBranchQuota(200_000);
        var codes: [effects.len]*const [8]u8 = undefined;
        for (&codes, 1..) |*code, index| code.* = std.fmt.comptimePrint("AFMCHK{d:0>2}", .{index});
        break :blk codes;
    };

    fn effectMagic(self: ProofPolicies) *const [4]u8 {
        return effects[@as(PolicyBits, @bitCast(self))];
    }

    fn fromEffect(magic: *const [4]u8) !ProofPolicies {
        for (effects, 0..) |code, i| if (std.mem.eql(u8, code, magic)) return @bitCast(@as(PolicyBits, @intCast(i)));
        return error.InvalidMetadataHAEffect;
    }

    pub fn checkpointMagic(self: ProofPolicies) *const [8]u8 {
        return checkpoints[@as(PolicyBits, @bitCast(self))];
    }

    pub fn fromCheckpoint(magic: *const [8]u8) !ProofPolicies {
        for (checkpoints, 0..) |code, i| if (std.mem.eql(u8, code, magic)) return @bitCast(@as(PolicyBits, @intCast(i)));
        return error.InvalidMetadataHACheckpoint;
    }
};

test "metadata HA proof policy wire combinations" {
    for (0..ProofPolicies.effects.len) |i| {
        const flags: ProofPolicies = @bitCast(@as(PolicyBits, @intCast(i)));
        try std.testing.expectEqual(flags, try ProofPolicies.fromEffect(flags.effectMagic()));
        try std.testing.expectEqual(flags, try ProofPolicies.fromCheckpoint(flags.checkpointMagic()));
    }
    try std.testing.expectEqual(ProofPolicies{ .native_restore = true }, try ProofPolicies.fromEffect("AFMP"));
    try std.testing.expectEqual(ProofPolicies{ .replication_bootstrap = true }, try ProofPolicies.fromCheckpoint("AFMCHK03"));
    var all: ProofPolicies = .{
        .native_restore = true,
        .replication_bootstrap = true,
        .initial_child = true,
        .managed_checkpoint = true,
        .signed_manifest = true,
    };
    try std.testing.expectEqual(all, try ProofPolicies.fromEffect("AFRf"));
    try std.testing.expectEqual(all, try ProofPolicies.fromCheckpoint("AFMCHK32"));
    all.replication_receipts = true;
    try std.testing.expectEqual(all, try ProofPolicies.fromEffect("AFTv"));
    try std.testing.expectEqual(all, try ProofPolicies.fromCheckpoint("AFMCHK64"));
    try std.testing.expectError(error.InvalidMetadataHAEffect, ProofPolicies.fromEffect("AFMS"));
    try std.testing.expectError(error.InvalidMetadataHAEffect, ProofPolicies.fromEffect("AFTw"));
    try std.testing.expectError(error.InvalidMetadataHACheckpoint, ProofPolicies.fromCheckpoint("AFMCHK65"));
}

test "metadata HA proof policy binds every group marker to its historical wire bit" {
    const testing = std.testing;
    inline for (comptime std.meta.tags(GroupFloor).*) |floor| {
        const policy = comptime floor.descriptor();
        const wire = switch (floor) {
            .replication_bootstrap => .{ ":replication-bootstrap-mldsa87", "mldsa87", "AFMQ", "AFMCHK03" },
            .initial_child => .{ ":initial-child-mldsa87", "mldsa87", "AFMT", "AFMCHK05" },
            .signed_manifest => .{ ":native-restore-manifest-required", "v1", "AFR0", "AFMCHK17" },
            .replication_receipts => .{ ":replication-receipts-mldsa87", "mldsa87", "AFT0", "AFMCHK33" },
        };
        var buf: [96]u8 = undefined;
        const key = try policy.key(&buf, 0xabcd);
        try testing.expectEqualStrings("metadata:000000000000abcd" ++ wire[0], key);
        try testing.expectEqualStrings(wire[1], policy.marker);
        var flags: ProofPolicies = .{};
        try testing.expectError(error.InvalidMetadataHAEffect, flags.captureFloor(7, key));
        try flags.captureFloor(0xabcd, key);
        try testing.expectEqualStrings(wire[2], flags.effectMagic());
        try testing.expectEqualStrings(wire[3], flags.checkpointMagic());
        const row = Row{ .key = key, .value = policy.marker };
        inline for (.{ error.InvalidMetadataHAEffect, error.InvalidMetadataHACheckpoint }) |invalid| {
            var seen: ProofPolicies = .{};
            const empty: ProofPolicies = .{};
            try testing.expectError(invalid, empty.observeFloor(&seen, 0xabcd, row, invalid));
            try testing.expectError(invalid, flags.observeFloor(&seen, 7, row, invalid));
            try testing.expectError(invalid, flags.observeFloor(&seen, 0xabcd, .{ .key = key, .value = null }, invalid));
            try testing.expectError(invalid, flags.observeFloor(&seen, 0xabcd, .{ .key = key, .value = "other" }, invalid));
            try testing.expect(!flags.sameFloors(seen));
            try flags.observeFloor(&seen, 0xabcd, row, invalid);
            try testing.expect(flags.sameFloors(seen));
            try testing.expectError(invalid, flags.observeFloor(&seen, 0xabcd, row, invalid));
        }
    }
}

pub const Header = struct {
    source: [16]u8,
    sequence: u64,
    group_id: u64,
    count: u32,
    policies: ProofPolicies = .{},
};
pub const Row = struct { key: []const u8, value: ?[]const u8 };

pub fn decodeHeader(bytes: *const [40]u8) !Header {
    return .{
        .source = bytes[4..20].*,
        .sequence = std.mem.readInt(u64, bytes[20..28], .little),
        .group_id = std.mem.readInt(u64, bytes[28..36], .little),
        .count = std.mem.readInt(u32, bytes[36..40], .little),
        .policies = try ProofPolicies.fromEffect(bytes[0..4]),
    };
}

fn appendInt(alloc: std.mem.Allocator, out: *std.ArrayList(u8), comptime T: type, value: T) !void {
    var bytes: [@sizeOf(T)]u8 = undefined;
    std.mem.writeInt(T, &bytes, value, .little);
    try out.appendSlice(alloc, &bytes);
}

pub fn encode(alloc: std.mem.Allocator, capture: *capture_mod.Capture, txn: anytype, header: Header) ![]u8 {
    const keys = try alloc.alloc([]const u8, capture.keys.count());
    defer alloc.free(keys);
    var iterator = capture.keys.keyIterator();
    var index: usize = 0;
    var policies: ProofPolicies = .{};
    while (iterator.next()) |key| {
        if (@import("../../metadata/managed_table_file.zig").isWorkKey(key.*)) continue;
        policies.native_restore = policies.native_restore or root_enrollment.nativeRestorePqRequiredParent(header.group_id, key.*) != null;
        policies.managed_checkpoint = policies.managed_checkpoint or @import("../../metadata/managed_checkpoint_rollout.zig").isRecordKey(key.*) or
            @import("../../metadata/managed_successor_archive.zig").isRecordKey(key.*) or
            @import("../../metadata/managed_checkpoint_change.zig").isRecordKey(key.*);
        try policies.captureFloor(header.group_id, key.*);
        keys[index] = key.*;
        index += 1;
    }
    const replicated = keys[0..index];
    stable_sort.sort([]const u8, replicated, {}, struct {
        fn less(_: void, a: []const u8, b: []const u8) bool {
            return std.mem.lessThan(u8, a, b);
        }
    }.less);
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(alloc);
    try out.appendSlice(alloc, policies.effectMagic());
    try out.appendSlice(alloc, &header.source);
    try appendInt(alloc, &out, u64, header.sequence);
    try appendInt(alloc, &out, u64, header.group_id);
    try appendInt(alloc, &out, u32, @intCast(replicated.len));
    for (replicated) |key| {
        if (std.mem.startsWith(u8, key, prefix)) return error.InvalidMetadataHAEffect;
        const value = txn.get(key) catch |err| switch (err) {
            error.NotFound => null,
            else => return err,
        };
        const added = key.len +| (if (value) |bytes| bytes.len else 0) +| 12;
        // Every admitted mutation must also fit the streaming seed row
        // envelope; accepting a larger value would make future seeding fail.
        if (added > max_row_bytes + 12) return error.MetadataHAEffectTooLarge;
        if (out.items.len +| added +| 32 > max_effect_bytes) return error.MetadataHAEffectTooLarge;
        try appendInt(alloc, &out, u32, @intCast(key.len));
        try appendInt(alloc, &out, u64, if (value) |bytes| bytes.len else std.math.maxInt(u64));
        try out.appendSlice(alloc, key);
        if (value) |bytes| try out.appendSlice(alloc, bytes);
    }
    var checksum: [32]u8 = undefined;
    std.crypto.hash.Blake3.hash(out.items, &checksum, .{});
    try out.appendSlice(alloc, &checksum);
    return out.toOwnedSlice(alloc);
}

pub const Decoder = struct {
    bytes: []const u8,
    header: Header,
    offset: usize = 40,
    remaining: u32,
    previous: ?[]const u8 = null,
    pub fn init(bytes: []const u8) !Decoder {
        if (bytes.len < 72 or bytes.len > max_effect_bytes) return error.InvalidMetadataHAEffect;
        const header = try decodeHeader(bytes[0..40]);
        var digest: [32]u8 = undefined;
        std.crypto.hash.Blake3.hash(bytes[0 .. bytes.len - 32], &digest, .{});
        if (!std.mem.eql(u8, &digest, bytes[bytes.len - 32 ..])) return error.InvalidMetadataHAEffect;
        if (header.sequence == 0 or header.group_id == 0 or std.mem.allEqual(u8, &header.source, 0)) return error.InvalidMetadataHAEffect;
        return .{ .bytes = bytes[0 .. bytes.len - 32], .header = header, .remaining = header.count };
    }
    pub fn next(self: *Decoder) !?Row {
        if (self.remaining == 0) {
            if (self.offset != self.bytes.len) return error.InvalidMetadataHAEffect;
            return null;
        }
        if (self.bytes.len - self.offset < 12) return error.InvalidMetadataHAEffect;
        const key_len = std.mem.readInt(u32, self.bytes[self.offset..][0..4], .little);
        const value_len = std.mem.readInt(u64, self.bytes[self.offset + 4 ..][0..8], .little);
        self.offset += 12;
        if (key_len == 0 or key_len > self.bytes.len - self.offset) return error.InvalidMetadataHAEffect;
        const key = self.bytes[self.offset..][0..key_len];
        self.offset += key_len;
        if (std.mem.startsWith(u8, key, prefix)) return error.InvalidMetadataHAEffect;
        if (self.previous) |previous| if (!std.mem.lessThan(u8, previous, key)) return error.InvalidMetadataHAEffect;
        self.previous = key;
        const value: ?[]const u8 = if (value_len == std.math.maxInt(u64)) null else blk: {
            if (value_len > self.bytes.len - self.offset) return error.InvalidMetadataHAEffect;
            if (key_len +| value_len > max_row_bytes) return error.InvalidMetadataHAEffect;
            const value = self.bytes[self.offset..][0..@intCast(value_len)];
            self.offset += @intCast(value_len);
            break :blk value;
        };
        self.remaining -= 1;
        return .{ .key = key, .value = value };
    }
};

pub const CheckpointArtifact = struct { size_bytes: u64, sha256: [32]u8 };
pub const CheckpointWriter = struct {
    file: std.Io.File,
    io: std.Io,
    buffer: [64 * 1024]u8 = undefined,
    buffered: usize = 0,
    size: u64 = 0,
    hash: std.crypto.hash.sha2.Sha256 = .init(.{}),
    pub fn write(self: *CheckpointWriter, bytes: []const u8) !void {
        self.hash.update(bytes);
        self.size += bytes.len;
        var rest = bytes;
        while (rest.len != 0) {
            const count = @min(rest.len, self.buffer.len - self.buffered);
            @memcpy(self.buffer[self.buffered..][0..count], rest[0..count]);
            self.buffered += count;
            rest = rest[count..];
            if (self.buffered == self.buffer.len) {
                try self.file.writeStreamingAll(self.io, &self.buffer);
                self.buffered = 0;
            }
        }
    }
    pub fn finish(self: *CheckpointWriter) !CheckpointArtifact {
        if (self.buffered != 0) try self.file.writeStreamingAll(self.io, self.buffer[0..self.buffered]);
        try self.file.sync(self.io);
        var digest: [32]u8 = undefined;
        self.hash.final(&digest);
        return .{ .size_bytes = self.size, .sha256 = digest };
    }
};

pub fn checkpointHeader(key_len: usize, value_len: usize) ![12]u8 {
    if (key_len == 0 or key_len +| value_len > max_row_bytes) return error.MetadataHACheckpointTooLarge;
    var out: [12]u8 = undefined;
    std.mem.writeInt(u32, out[0..4], @intCast(key_len), .little);
    std.mem.writeInt(u64, out[4..12], value_len, .little);
    return out;
}
