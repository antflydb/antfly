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

//! Persisted pending replication effects. This owner contains only storage
//! keys and codecs; replication log publication and acknowledgement belong to
//! the replication adapter. Keep formats stable across crash/reopen and upgrades.
const std = @import("std");
const Allocator = std.mem.Allocator;
pub const Kind = enum(u8) {
    batch = 0,
    replay = 1,
    schema = 2,
    restore_batch = 3,
    primary_effect = 4,
    row_policy = 5,
    /// Ordered owner metadata controls always retain their local obligation,
    /// including when ordinary row/schema mirrors use asynchronous policy.
    metadata_control = 6,
};

pub const replication_batch_outbox_key = "\x00\x00__metadata__:ha_batch_outbox_v1";

pub const replication_replay_outbox_key = "\x00\x00__metadata__:ha_replay_outbox_v1";

pub const replication_schema_outbox_key = "\x00\x00__metadata__:ha_schema_outbox_v1";

pub const replication_outbox_v2_prefix = "\x00\x00__metadata__:ha_outbox_v2:";

pub const replication_outbox_id_len: usize = 16;

pub const Id = [replication_outbox_id_len]u8;
pub const Key = [replication_outbox_v2_prefix.len + 1 + replication_outbox_id_len]u8;

pub fn keyFor(kind: Kind, id: Id) Key {
    return replication_outbox_v2_prefix.* ++ [_]u8{@backingInt(kind)} ++ id;
}

pub fn idFor(key: []const u8, expected: Kind) !Id {
    if (try durableReplicationOutboxKindFromKey(key) != expected) return error.InvalidHAOutbox;
    return key[replication_outbox_v2_prefix.len + 1 ..][0..replication_outbox_id_len].*;
}

pub const replication_outbox_magic = "AHO1";

pub const replication_outbox_header_len: usize = 16;

pub const replication_outbox_checksum_len: usize = 4;

pub const replication_outbox_recovery_batch_size: usize = 16;

/// Persist the minimum acknowledgement independently of the publisher
/// attached after restart. The adapter identifies its eligible voter set
/// and selection rule. Storage never interprets slot names or membership.
pub const Acknowledgement = struct {
    pub const Level = enum(u8) { received = 1, applied = 2 };
    level: Level,
    required: u64,
    electorate: [16]u8,

    const wire_len = 1 + 8 + 16;

    pub fn satisfiedBy(self: @This(), active: ?@This()) bool {
        const current = active orelse return false;
        return @backingInt(current.level) >= @backingInt(self.level) and
            current.required >= self.required and
            std.mem.eql(u8, &current.electorate, &self.electorate);
    }

    fn encode(self: @This(), buffer: *[wire_len]u8) void {
        buffer[0] = @backingInt(self.level);
        std.mem.writeInt(u64, buffer[1..9], self.required, .little);
        @memcpy(buffer[9..], &self.electorate);
    }

    fn decode(buffer: *const [wire_len]u8) !@This() {
        const required = std.mem.readInt(u64, buffer[1..9], .little);
        if (required == 0) return error.InvalidHAOutbox;
        return .{
            .level = switch (buffer[0]) {
                1 => .received,
                2 => .applied,
                else => return error.InvalidHAOutbox,
            },
            .required = required,
            .electorate = buffer[9..].*,
        };
    }
};

pub const DurableReplicationOutbox = struct {
    from_lsn: u64,
    payload: []const u8,
    acknowledgement: ?Acknowledgement = null,
};

pub fn durableReplicationOutboxKeyAlloc(
    alloc: Allocator,
    kind: Kind,
    from_lsn: u64,
    root_generation: u64,
    payload: []const u8,
) ![]u8 {
    if (from_lsn == 0) return error.InvalidHAOutbox;
    // Bind the identity to both the WAL fence and logical mutation. Schema
    // requests prepare before apply admission and may observe the same next
    // LSN; distinct payloads must still never overwrite each other's outbox.
    var hasher = std.crypto.hash.Blake3.init(.{});
    hasher.update(&.{@backingInt(kind)});
    var identity_context: [16]u8 = undefined;
    std.mem.writeInt(u64, identity_context[0..8], root_generation, .big);
    std.mem.writeInt(u64, identity_context[8..16], from_lsn, .big);
    hasher.update(&identity_context);
    hasher.update(payload);
    var digest: [std.crypto.hash.Blake3.digest_length]u8 = undefined;
    hasher.final(&digest);
    return alloc.dupe(u8, &keyFor(kind, digest[0..replication_outbox_id_len].*));
}

pub fn durableReplicationOutboxKindFromKey(key: []const u8) !Kind {
    if (!std.mem.startsWith(u8, key, replication_outbox_v2_prefix) or
        key.len != replication_outbox_v2_prefix.len + 1 + replication_outbox_id_len)
        return error.InvalidHAOutbox;
    return switch (key[replication_outbox_v2_prefix.len]) {
        @backingInt(Kind.batch) => .batch,
        @backingInt(Kind.replay) => .replay,
        @backingInt(Kind.schema) => .schema,
        @backingInt(Kind.restore_batch) => .restore_batch,
        @backingInt(Kind.primary_effect) => .primary_effect,
        @backingInt(Kind.row_policy) => .row_policy,
        @backingInt(Kind.metadata_control) => .metadata_control,
        else => error.InvalidHAOutbox,
    };
}

/// The payload aliases the owned encoded value. Never transmit the local
/// recovery policy as part of the replicated mutation or its receipt key.
pub const Encoded = struct {
    value: []u8,
    payload: []u8,
};

pub fn encodeDurableReplicationOutboxAlloc(alloc: Allocator, from_lsn: u64, payload: []const u8) ![]u8 {
    return (try encodePending(alloc, from_lsn, payload, null)).value;
}

pub fn encodePending(alloc: Allocator, from_lsn: u64, payload: []const u8, acknowledgement: ?Acknowledgement) !Encoded {
    if (from_lsn == 0) return error.InvalidHAOutbox;
    const payload_len = std.math.cast(u32, payload.len) orelse return error.InvalidHAOutbox;
    if (acknowledgement) |ack| if (ack.required == 0) return error.InvalidHAOutbox;
    const start = replication_outbox_header_len + if (acknowledgement != null) @as(usize, Acknowledgement.wire_len) else 0;
    const out = try alloc.alloc(u8, start + payload.len + replication_outbox_checksum_len);
    @memcpy(out[0..4], if (acknowledgement != null) "AHO2" else replication_outbox_magic);
    std.mem.writeInt(u64, out[4..12], from_lsn, .little);
    std.mem.writeInt(u32, out[12..16], payload_len, .little);
    if (acknowledgement) |ack| ack.encode(out[replication_outbox_header_len..][0..Acknowledgement.wire_len]);
    const body = out[start..][0..payload.len];
    @memcpy(body, payload);
    const checksum = @import("antfly_hash").Crc32.hash(out[0 .. start + payload.len]);
    std.mem.writeInt(u32, out[start + payload.len ..][0..replication_outbox_checksum_len], checksum, .little);
    return .{ .value = out, .payload = body };
}

pub fn decodeDurableReplicationOutbox(raw: []const u8) !DurableReplicationOutbox {
    if (raw.len < replication_outbox_header_len + replication_outbox_checksum_len) return error.InvalidHAOutbox;
    const sealed = std.mem.eql(u8, raw[0..4], "AHO2");
    if (!sealed and !std.mem.eql(u8, raw[0..4], replication_outbox_magic)) return error.InvalidHAOutbox;
    const start = replication_outbox_header_len + if (sealed) @as(usize, Acknowledgement.wire_len) else 0;
    const end = raw.len - replication_outbox_checksum_len;
    if (end < start or std.mem.readInt(u32, raw[12..16], .little) != end - start) return error.InvalidHAOutbox;
    const checksum = std.mem.readInt(u32, raw[end..][0..replication_outbox_checksum_len], .little);
    if (@import("antfly_hash").Crc32.hash(raw[0..end]) != checksum) return error.InvalidHAOutbox;
    const from_lsn = std.mem.readInt(u64, raw[4..12], .little);
    if (from_lsn == 0) return error.InvalidHAOutbox;
    return .{
        .from_lsn = from_lsn,
        .payload = raw[start..end],
        .acknowledgement = if (sealed) try Acknowledgement.decode(raw[replication_outbox_header_len..][0..Acknowledgement.wire_len]) else null,
    };
}

test "storage.hot_standby durable outbox binds the acknowledgement without changing the mutation" {
    const t = std.testing;
    const original = Acknowledgement{ .level = .applied, .required = 2, .electorate = @splat(7) };
    const encoded = try encodePending(t.allocator, 17, "write", original);
    defer t.allocator.free(encoded.value);
    const parsed = try decodeDurableReplicationOutbox(encoded.value);
    try t.expectEqualDeep(original, parsed.acknowledgement.?);
    try t.expectEqualStrings("write", parsed.payload);
    try t.expect(encoded.payload.ptr == parsed.payload.ptr);
    try t.expect(!original.satisfiedBy(null));
    var weaker = original;
    weaker.required = 1;
    try t.expect(!original.satisfiedBy(weaker));
    try t.expect(weaker.satisfiedBy(original));
    weaker = original;
    weaker.level = .received;
    try t.expect(!original.satisfiedBy(weaker));
    try t.expect(weaker.satisfiedBy(original));
    weaker = original;
    weaker.electorate[0] ^= 1;
    try t.expect(!original.satisfiedBy(weaker));
    for (0..encoded.value.len) |end| try t.expectError(error.InvalidHAOutbox, decodeDurableReplicationOutbox(encoded.value[0..end]));
    encoded.value[replication_outbox_header_len] = @backingInt(Acknowledgement.Level.received);
    try t.expectError(error.InvalidHAOutbox, decodeDurableReplicationOutbox(encoded.value));
}

test "storage.hot_standby durable outbox codec preserves pre-extraction persisted bytes" {
    // Independent fixture: AHO1, little-endian LSN and length, payload, IEEE CRC32.
    const fixture = [_]u8{ 0x41, 0x48, 0x4f, 0x31, 0x08, 0x07, 0x06, 0x05, 0x04, 0x03, 0x02, 0x01, 0x03, 0x00, 0x00, 0x00, 0x61, 0x62, 0x63, 0x7e, 0x55, 0xb7, 0xf9 };
    const decoded = try decodeDurableReplicationOutbox(&fixture);
    try std.testing.expectEqual(@as(u64, 0x0102030405060708), decoded.from_lsn);
    try std.testing.expectEqualStrings("abc", decoded.payload);
    const encoded = try encodeDurableReplicationOutboxAlloc(std.testing.allocator, decoded.from_lsn, decoded.payload);
    defer std.testing.allocator.free(encoded);
    try std.testing.expectEqualSlices(u8, &fixture, encoded);
}

test "storage.hot_standby durable outbox codec rejects corrupt and incomplete obligations" {
    const alloc = std.testing.allocator;
    const valid = try encodeDurableReplicationOutboxAlloc(alloc, 7, "pending mutation");
    defer alloc.free(valid);
    for (0..valid.len) |i| {
        const corrupt = try alloc.dupe(u8, valid);
        defer alloc.free(corrupt);
        corrupt[i] ^= 1;
        try std.testing.expectError(error.InvalidHAOutbox, decodeDurableReplicationOutbox(corrupt));
        try std.testing.expectError(error.InvalidHAOutbox, decodeDurableReplicationOutbox(valid[0..i]));
    }
    // Valid checksum alone cannot authorize a record with no WAL fence.
    @memset(valid[4..12], 0);
    std.mem.writeInt(u32, valid[valid.len - 4 ..][0..4], @import("antfly_hash").Crc32.hash(valid[0 .. valid.len - 4]), .little);
    try std.testing.expectError(error.InvalidHAOutbox, decodeDurableReplicationOutbox(valid));
    try std.testing.expectError(error.InvalidHAOutbox, encodeDurableReplicationOutboxAlloc(alloc, 0, "pending"));
}

test "storage.hot_standby durable outbox keys isolate payload generation fence and kind" {
    const alloc = std.testing.allocator;
    const baseline = try durableReplicationOutboxKeyAlloc(alloc, .batch, 7, 2, "first");
    defer alloc.free(baseline);
    const duplicate = try durableReplicationOutboxKeyAlloc(alloc, .batch, 7, 2, "first");
    defer alloc.free(duplicate);
    try std.testing.expectEqualSlices(u8, baseline, duplicate);
    const variants = [_]struct { kind: Kind = .batch, lsn: u64 = 7, generation: u64 = 2, payload: []const u8 = "first" }{
        .{ .payload = "second" }, .{ .generation = 3 }, .{ .lsn = 8 }, .{ .kind = .schema },
    };
    for (variants) |variant| {
        const key = try durableReplicationOutboxKeyAlloc(alloc, variant.kind, variant.lsn, variant.generation, variant.payload);
        defer alloc.free(key);
        try std.testing.expect(!std.mem.eql(u8, baseline, key));
        try std.testing.expectEqual(variant.kind, try durableReplicationOutboxKindFromKey(key));
    }
    baseline[replication_outbox_v2_prefix.len] = 255;
    try std.testing.expectError(error.InvalidHAOutbox, durableReplicationOutboxKindFromKey(baseline));
    try std.testing.expectError(error.InvalidHAOutbox, durableReplicationOutboxKindFromKey(replication_batch_outbox_key));
    try std.testing.expectError(error.InvalidHAOutbox, durableReplicationOutboxKindFromKey(duplicate[0 .. duplicate.len - 1]));
}
