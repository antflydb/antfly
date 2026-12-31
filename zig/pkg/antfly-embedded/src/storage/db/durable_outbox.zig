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

/// A physical acknowledgement is meaningful only for the original leader
/// and its durable stores. A wildcard table or shard belongs to the group
/// publisher. Managed store IDs survive rewrap but change on re-enrollment.
pub const Authority = struct {
    cluster_id: u64,
    table_id: u64,
    shard_id: u64,
    timeline_id: u64,
    epoch: u64,
    log_store_id: ?[16]u8 = null,
    slot_store_id: ?[16]u8 = null,

    pub fn validate(self: Authority) !void {
        if (self.cluster_id == 0 or self.timeline_id == 0 or self.epoch == 0) return error.InvalidHAOutbox;
    }
};

/// Shared by local outboxes only. The replicated payload and the client
/// receipt must remain byte-for-byte independent of the local publisher.
pub const RecoveryBinding = struct {
    authority: Authority,
    acknowledgement: ?Acknowledgement = null,

    pub const wire_len = 40 + 1 + 16 + 16 + Acknowledgement.wire_len;
    const fields = .{ "cluster_id", "table_id", "shard_id", "timeline_id", "epoch" };

    pub fn encode(self: RecoveryBinding, buffer: *[wire_len]u8) !void {
        try self.authority.validate();
        @memset(buffer, 0);
        inline for (fields, 0..) |name, i|
            std.mem.writeInt(u64, buffer[8 * i ..][0..8], @field(self.authority, name), .little);
        if (self.authority.log_store_id) |id| {
            buffer[40] |= 1;
            @memcpy(buffer[41..57], &id);
        }
        if (self.authority.slot_store_id) |id| {
            buffer[40] |= 2;
            @memcpy(buffer[57..73], &id);
        }
        if (self.acknowledgement) |ack| {
            if (ack.required == 0) return error.InvalidHAOutbox;
            buffer[40] |= 4;
            ack.encode(buffer[73..]);
        }
    }

    pub fn decode(buffer: *const [wire_len]u8) !RecoveryBinding {
        const flags = buffer[40];
        if (flags > 7 or
            (flags & 1 == 0 and !std.mem.allEqual(u8, buffer[41..57], 0)) or
            (flags & 2 == 0 and !std.mem.allEqual(u8, buffer[57..73], 0)) or
            (flags & 4 == 0 and !std.mem.allEqual(u8, buffer[73..], 0))) return error.InvalidHAOutbox;
        var authority: Authority = undefined;
        inline for (fields, 0..) |name, i|
            @field(authority, name) = std.mem.readInt(u64, buffer[8 * i ..][0..8], .little);
        authority.log_store_id = if (flags & 1 != 0) buffer[41..57].* else null;
        authority.slot_store_id = if (flags & 2 != 0) buffer[57..73].* else null;
        try authority.validate();
        return .{ .authority = authority, .acknowledgement = if (flags & 4 != 0) try Acknowledgement.decode(buffer[73..]) else null };
    }
};

pub const DurableReplicationOutbox = struct {
    from_lsn: u64,
    authority: ?Authority = null,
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

fn encodePending(alloc: Allocator, from_lsn: u64, payload: []const u8, acknowledgement: ?Acknowledgement) !Encoded {
    if (acknowledgement) |ack| {
        if (ack.required == 0) return error.InvalidHAOutbox;
        var encoded: [Acknowledgement.wire_len]u8 = undefined;
        ack.encode(&encoded);
        return encodeEnvelope(.borrow, alloc, from_lsn, payload, "AHO2", &encoded);
    }
    return encodeEnvelope(.borrow, alloc, from_lsn, payload, replication_outbox_magic, "");
}

pub fn encodeBoundPending(alloc: Allocator, from_lsn: u64, payload: []const u8, binding: RecoveryBinding) !Encoded {
    var encoded: [RecoveryBinding.wire_len]u8 = undefined;
    try binding.encode(&encoded);
    return encodeEnvelope(.borrow, alloc, from_lsn, payload, "AHO3", &encoded);
}

/// Consume one uniquely owned allocation on success. The caller keeps
/// its original payload, including ownership, on every error.
pub fn takeBoundPending(alloc: Allocator, from_lsn: u64, owner: *?[]u8, binding: RecoveryBinding) !Encoded {
    var encoded: [RecoveryBinding.wire_len]u8 = undefined;
    try binding.encode(&encoded);
    const pending = try encodeEnvelope(.take, alloc, from_lsn, owner.* orelse return error.InvalidHAOutbox, "AHO3", &encoded);
    owner.* = null;
    return pending;
}

fn encodeEnvelope(
    comptime ownership: enum { borrow, take },
    alloc: Allocator,
    from_lsn: u64,
    payload: if (ownership == .take) []u8 else []const u8,
    magic: *const [4]u8,
    policy: []const u8,
) !Encoded {
    if (from_lsn == 0) return error.InvalidHAOutbox;
    const payload_len = std.math.cast(u32, payload.len) orelse return error.InvalidHAOutbox;
    const start = replication_outbox_header_len + policy.len;
    const length = std.math.add(usize, start + replication_outbox_checksum_len, payload.len) catch return error.InvalidHAOutbox;
    // Finish all validation before remapping. When growth cannot happen
    // in place, charge the full replacement while the original is live.
    const out = blk: {
        if (ownership == .take) {
            if (payload.len != 0) if (alloc.remap(payload, length)) |grown| {
                std.mem.copyBackwards(u8, grown[start..][0..payload_len], grown[0..payload_len]);
                break :blk grown;
            };
        }
        const fresh = try alloc.alloc(u8, length);
        @memcpy(fresh[start..][0..payload_len], payload);
        if (ownership == .take) alloc.free(payload);
        break :blk fresh;
    };
    @memcpy(out[0..4], magic);
    std.mem.writeInt(u64, out[4..12], from_lsn, .little);
    std.mem.writeInt(u32, out[12..16], payload_len, .little);
    @memcpy(out[replication_outbox_header_len..start], policy);
    const body = out[start..][0..payload_len];
    const checksum = @import("antfly_hash").Crc32.hash(out[0 .. length - replication_outbox_checksum_len]);
    std.mem.writeInt(u32, out[length - replication_outbox_checksum_len ..][0..replication_outbox_checksum_len], checksum, .little);
    return .{ .value = out, .payload = body };
}

pub fn decodeDurableReplicationOutbox(raw: []const u8) !DurableReplicationOutbox {
    if (raw.len < replication_outbox_header_len + replication_outbox_checksum_len) return error.InvalidHAOutbox;
    const sealed = std.mem.eql(u8, raw[0..4], "AHO2");
    const bound = std.mem.eql(u8, raw[0..4], "AHO3");
    if (!sealed and !bound and !std.mem.eql(u8, raw[0..4], replication_outbox_magic)) return error.InvalidHAOutbox;
    const prefix: usize = if (bound) RecoveryBinding.wire_len else if (sealed) Acknowledgement.wire_len else 0;
    const start = replication_outbox_header_len + prefix;
    const end = raw.len - replication_outbox_checksum_len;
    if (end < start or std.mem.readInt(u32, raw[12..16], .little) != end - start) return error.InvalidHAOutbox;
    const checksum = std.mem.readInt(u32, raw[end..][0..replication_outbox_checksum_len], .little);
    if (@import("antfly_hash").Crc32.hash(raw[0..end]) != checksum) return error.InvalidHAOutbox;
    const from_lsn = std.mem.readInt(u64, raw[4..12], .little);
    if (from_lsn == 0) return error.InvalidHAOutbox;
    // AHO1 predates acknowledgement pinning. AHO2 has no authority.
    const policy = raw[replication_outbox_header_len..start];
    const binding = if (bound) try RecoveryBinding.decode(policy[0..RecoveryBinding.wire_len]) else null;
    return .{
        .from_lsn = from_lsn,
        .payload = raw[start..end],
        .authority = if (binding) |evidence| evidence.authority else null,
        .acknowledgement = if (binding) |evidence| evidence.acknowledgement else if (sealed) try Acknowledgement.decode(policy[0..Acknowledgement.wire_len]) else null,
    };
}

test "storage.hot_standby durable outbox consumes a budgeted batch only after successful framing" {
    const t = std.testing;
    const binding: RecoveryBinding = .{ .authority = .{ .cluster_id = 1, .table_id = 2, .shard_id = 3, .timeline_id = 4, .epoch = 5 } };
    var payload: [513]u8 = undefined;
    for (&payload, 0..) |*byte, i| byte.* = @truncate(i);
    const reference = try encodeBoundPending(t.allocator, 1, &payload, binding);
    defer t.allocator.free(reference.value);

    // A non-final buffer cannot grow in the fixed allocator. Exercise
    // space for just the envelope, one byte below peak and the exact peak.
    const size = replication_outbox_header_len + RecoveryBinding.wire_len + payload.len + replication_outbox_checksum_len;
    for ([_]usize{ 0, payload.len - 1, payload.len }) |spare| {
        var storage: [size + 1 + payload.len]u8 = undefined;
        var fixed = std.heap.FixedBufferAllocator.init(storage[0 .. size + spare + @as(usize, @intFromBool(spare != 0))]);
        const alloc = fixed.allocator();
        var owner: ?[]u8 = try alloc.dupe(u8, &payload);
        defer if (owner) |bytes| alloc.free(bytes);
        const original = @intFromPtr(owner.?.ptr);
        try t.expectError(error.InvalidHAOutbox, takeBoundPending(alloc, 0, &owner, binding));
        try t.expectEqualSlices(u8, &payload, owner.?);
        const blocker = if (spare != 0) try alloc.alloc(u8, 1) else null;
        defer if (blocker) |bytes| alloc.free(bytes);
        if (spare == payload.len - 1) {
            try t.expectError(error.OutOfMemory, takeBoundPending(alloc, 1, &owner, binding));
            try t.expectEqual(original, @intFromPtr(owner.?.ptr));
            try t.expectEqualSlices(u8, &payload, owner.?);
            continue;
        }
        const pending = try takeBoundPending(alloc, 1, &owner, binding);
        defer alloc.free(pending.value);
        try t.expect(owner == null);
        try t.expectEqual(spare == 0, original == @intFromPtr(pending.value.ptr));
        try t.expectEqualSlices(u8, reference.value, pending.value);
        try t.expectEqualSlices(u8, &payload, pending.payload);
    }
}

test "storage.hot_standby durable outbox pins publisher and managed WAL dependencies independently" {
    const t = std.testing;
    const authority: Authority = .{ .cluster_id = 3, .table_id = 4, .shard_id = 5, .timeline_id = 6, .epoch = 7 };
    for (0..8) |flags| {
        var expected: RecoveryBinding = .{ .authority = authority };
        if (flags & 1 != 0) expected.authority.log_store_id = @as([16]u8, @splat(5));
        if (flags & 2 != 0) expected.authority.slot_store_id = @as([16]u8, @splat(6));
        if (flags & 4 != 0) expected.acknowledgement = .{ .level = .applied, .required = 2, .electorate = @splat(9) };
        const encoded = try encodeBoundPending(t.allocator, 17, "write", expected);
        defer t.allocator.free(encoded.value);
        try t.expectEqualStrings("AHO3", encoded.value[0..4]);
        const restored = try decodeDurableReplicationOutbox(encoded.value);
        try t.expectEqualDeep(expected.authority, restored.authority.?);
        try t.expectEqualDeep(expected.acknowledgement, restored.acknowledgement);
        try t.expectEqualStrings("write", restored.payload);
        try t.expect(encoded.payload.ptr == restored.payload.ptr);
        for (0..encoded.value.len) |end| try t.expectError(error.InvalidHAOutbox, decodeDurableReplicationOutbox(encoded.value[0..end]));
        encoded.value[replication_outbox_header_len + 40] ^= 1;
        try t.expectError(error.InvalidHAOutbox, decodeDurableReplicationOutbox(encoded.value));
    }
    const clear: RecoveryBinding = .{ .authority = authority };
    var bytes: [RecoveryBinding.wire_len]u8 = undefined;
    for ([_]usize{ 40, 41, 57, 73 }) |index| {
        try clear.encode(&bytes);
        bytes[index] = 0xff;
        try t.expectError(error.InvalidHAOutbox, RecoveryBinding.decode(&bytes));
    }
    try clear.encode(&bytes);
    @memset(bytes[32..40], 0);
    try t.expectError(error.InvalidHAOutbox, RecoveryBinding.decode(&bytes));
}

test "storage.hot_standby durable outbox binds the acknowledgement without changing the mutation" {
    const t = std.testing;
    const original = Acknowledgement{ .level = .applied, .required = 2, .electorate = @splat(7) };
    const encoded = try encodePending(t.allocator, 17, "write", original);
    defer t.allocator.free(encoded.value);
    const parsed = try decodeDurableReplicationOutbox(encoded.value);
    try t.expectEqualDeep(original, parsed.acknowledgement.?);
    try t.expect(parsed.authority == null);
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
