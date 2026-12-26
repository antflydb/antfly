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

//! Ordered row commands for a single enrolled managed Raft cohort.
const std = @import("std");
const ByteRange = @import("antfly_local_sources").storage_byte_range.ByteRange;
pub const Operation = @import("antfly_local_sources").storage_managed_operation.Operation;

const magic = "AFMLROW1";
const conditional_magic = "AFMLROW2";
const tracked_magic = "AFMLROW3";
const no_match_magic = "AFMLROW4";
const header_len = magic.len + 32 + 8 + 1 + 2;
const mutation_header_len = 2 + 4 + 4;
const condition_len = 1 + 8;
const deleted = std.math.maxInt(u32);
pub const max_rows = 1024;
pub const max_document = 256 * 1024;
pub const max_private_value = 64 * 1024;
const projection_prefix = "\x00managed-row-digest:";
const outcome_prefix = "\x00managed-row-result:";
pub const max_bytes = 16 * 1024 * 1024;

/// Capability proof for enabling the conditional decoder on an existing
/// cohort. The enrolled root keys sign one fresh challenge in Raft term
/// order. Signatures are encoded in the immutable cohort's voter order.
pub const Activation = struct {
    const magic_bytes = "AFMLACT2";
    const operation_magic_bytes = "AFMLACT4";
    const no_match_magic_bytes = "AFMLACT5";
    const transcript_domain = "antfly/managed-conditional-row-decoder/v2";
    const operation_transcript_domain = "antfly/managed-conditional-row-decoder/v4";
    const no_match_transcript_domain = "antfly/managed-conditional-row-decoder/v5";
    const transcript_len = transcript_domain.len + 32 + 8 + 32;
    const header_bytes = magic_bytes.len + 32 + 8 + 32 + 1;
    const signature_bytes = 64;
    pub const max_voters = std.math.maxInt(u8);
    const signing = @import("antfly_local_sources").storage_db_root_signing_identity;
    const hybrid_tag = "AFMLPQ01";
    const public_size = @sizeOf(signing.PqPublicKey);
    pub const Contribution = [public_size + @sizeOf(signing.PqSignature)]u8;
    pub const max_encoded_bytes = header_bytes + hybrid_tag.len + @as(usize, max_voters) * (signature_bytes + @sizeOf(Contribution));
    pub const Purpose = enum { request, approval };
    fn family(purpose: Purpose) @import("../metadata/detached_proof.zig").Family {
        return switch (purpose) {
            .request => .activation_request,
            .approval => .activation_approval,
        };
    }

    fn message(transcript: []const u8, classical: [64]u8, id: [32]u8) [48]u8 {
        var hash = std.crypto.hash.sha2.Sha384.init(.{});
        hash.update(transcript);
        hash.update(&classical);
        hash.update(&id);
        return hash.finalResult();
    }

    pub const Signer = struct {
        root: signing.PqIdentity,
        public: signing.PqPublicKey,

        pub fn init(root: *const signing.PqIdentity, pin: [32]u8) !Signer {
            if (!std.crypto.timing_safe.eql([32]u8, pin, root.key_id)) return error.StoreRootEnrollmentChanged;
            const public = root.verifier() catch return error.StoreRootEnrollmentChanged;
            return .{ .root = root.*, .public = public };
        }

        pub fn countersign(self: *const Signer, purpose: Purpose, transcript: []const u8, classical: [64]u8) !Contribution {
            const signature = try family(purpose).signRaw(&self.root, &message(transcript, classical, self.root.key_id));
            return self.public ++ signature;
        }
    };

    pub fn verifyContribution(proof: *const Contribution, pin: [32]u8, purpose: Purpose, transcript: []const u8, classical: [64]u8) !void {
        const public = proof[0..public_size];
        try family(purpose).verifyPinned(pin, public, &message(transcript, classical, pin), proof[public_size..]);
    }
    pub const Protocol = enum { protected_wal, operation_wal, no_match_wal };

    pub const Challenge = struct {
        cohort_digest: [32]u8,
        term: u64,
        nonce: [32]u8,
        protocol: Protocol = .protected_wal,

        pub fn transcript(self: Challenge) ![transcript_len]u8 {
            if (self.term == 0 or std.mem.allEqual(u8, &self.cohort_digest, 0) or std.mem.allEqual(u8, &self.nonce, 0))
                return error.InvalidManagedApplyIdentity;
            var output: [transcript_len]u8 = undefined;
            output[0..transcript_domain.len].* = switch (self.protocol) {
                .protected_wal => transcript_domain.*,
                .operation_wal => operation_transcript_domain.*,
                .no_match_wal => no_match_transcript_domain.*,
            };
            self.write(output[transcript_domain.len..][0..72]);
            return output;
        }

        fn write(self: Challenge, bytes: *[72]u8) void {
            bytes[0..32].* = self.cohort_digest;
            std.mem.writeInt(u64, bytes[32..40], self.term, .big);
            bytes[40..72].* = self.nonce;
        }
    };

    challenge: Challenge,
    signatures: []const [signature_bytes]u8,
    /// One contribution per pinned voter in immutable membership order.
    /// No extension is emitted for historical, unpinned memberships.
    contributions: []const Contribution,

    pub fn hasPrefix(bytes: []const u8) bool {
        return std.mem.startsWith(u8, bytes, magic_bytes) or isOperationActivation(bytes) or isNoMatchActivation(bytes);
    }

    pub fn isOperationActivation(bytes: []const u8) bool {
        return std.mem.startsWith(u8, bytes, operation_magic_bytes);
    }

    pub fn isNoMatchActivation(bytes: []const u8) bool {
        return std.mem.startsWith(u8, bytes, no_match_magic_bytes);
    }

    pub fn encode(self: Activation, a: std.mem.Allocator) ![]u8 {
        _ = try self.challenge.transcript();
        if (self.signatures.len == 0 or self.signatures.len > max_voters) return error.InvalidManagedApplyIdentity;
        if (self.contributions.len != self.signatures.len)
            return error.InvalidManagedApplyIdentity;
        const classical_end = header_bytes + self.signatures.len * signature_bytes;
        const tail = hybrid_tag.len + self.contributions.len * @sizeOf(Contribution);
        const output = try a.alloc(u8, classical_end + tail);
        output[0..magic_bytes.len].* = switch (self.challenge.protocol) {
            .protected_wal => magic_bytes.*,
            .operation_wal => operation_magic_bytes.*,
            .no_match_wal => no_match_magic_bytes.*,
        };
        self.challenge.write(output[magic_bytes.len..][0..72]);
        output[header_bytes - 1] = @intCast(self.signatures.len);
        @memcpy(output[header_bytes..classical_end], std.mem.sliceAsBytes(self.signatures));
        @memcpy(output[classical_end..][0..hybrid_tag.len], hybrid_tag);
        @memcpy(output[classical_end + hybrid_tag.len ..], std.mem.sliceAsBytes(self.contributions));
        return output;
    }

    pub fn decode(bytes: []const u8) !Activation {
        if (bytes.len < header_bytes or bytes.len > max_encoded_bytes or !hasPrefix(bytes)) return error.InvalidManagedApplyIdentity;
        const count = bytes[header_bytes - 1];
        const classical_end = header_bytes + @as(usize, count) * signature_bytes;
        if (count == 0 or bytes.len < classical_end) return error.InvalidManagedApplyIdentity;
        const tail = bytes[classical_end..];
        if (tail.len != hybrid_tag.len + @as(usize, count) * @sizeOf(Contribution) or !std.mem.startsWith(u8, tail, hybrid_tag))
            return error.InvalidManagedApplyIdentity;
        const contributions = std.mem.bytesAsSlice(Contribution, tail[hybrid_tag.len..]);
        const body = bytes[magic_bytes.len..];
        const result: Activation = .{
            .challenge = .{
                .cohort_digest = body[0..32].*,
                .term = std.mem.readInt(u64, body[32..40], .big),
                .nonce = body[40..72].*,
                .protocol = if (isNoMatchActivation(bytes))
                    .no_match_wal
                else if (isOperationActivation(bytes))
                    .operation_wal
                else
                    .protected_wal,
            },
            .signatures = std.mem.bytesAsSlice([signature_bytes]u8, bytes[header_bytes..classical_end]),
            .contributions = contributions,
        };
        _ = try result.challenge.transcript();
        return result;
    }

    pub fn verifyPinned(self: Activation, cohort_digest: [32]u8, term: u64, voter_keys: []const [32]u8, pins: []const [32]u8) !void {
        if (self.contributions.len != voter_keys.len or pins.len != voter_keys.len) return error.InvalidManagedApplyIdentity;
        if (self.challenge.term != term or self.signatures.len == 0 or self.signatures.len != voter_keys.len or
            !std.crypto.timing_safe.eql([32]u8, self.challenge.cohort_digest, cohort_digest)) return error.InvalidManagedApplyIdentity;
        const transcript = try self.challenge.transcript();
        const Ed25519 = std.crypto.sign.Ed25519;
        for (self.signatures, voter_keys, pins, self.contributions) |signature, key, pin, *contribution| {
            const verifier = Ed25519.PublicKey.fromBytes(key) catch return error.InvalidManagedApplyIdentity;
            Ed25519.Signature.fromBytes(signature).verify(&transcript, verifier) catch return error.InvalidManagedApplyIdentity;
            verifyContribution(contribution, pin, .approval, &transcript, signature) catch return error.InvalidManagedApplyIdentity;
        }
    }
};

pub const Outcome = @import("antfly_local_sources").storage_managed_operation.Outcome;
pub const Projection = struct {
    digest: [32]u8,
    outcome: ?Outcome = null,

    pub const legacy_bytes = projection_prefix.len + 32;
    pub const max_encoded_bytes = outcome_prefix.len + 32 + 1;

    /// Publish only a command digest and an optional terminal outcome. The
    /// owner, term and index come from the surrounding projection entry.
    pub fn encode(self: Projection, output: *[max_encoded_bytes]u8) []const u8 {
        const prefix = if (self.outcome == null) projection_prefix else outcome_prefix;
        @memcpy(output[0..prefix.len], prefix);
        output[prefix.len..][0..32].* = self.digest;
        const end = prefix.len + 32;
        if (self.outcome) |outcome| {
            output[end] = @backingInt(outcome);
            return output[0 .. end + 1];
        }
        return output[0..end];
    }

    pub fn decode(bytes: []const u8) !Projection {
        if (bytes.len == legacy_bytes and std.mem.startsWith(u8, bytes, projection_prefix))
            return .{ .digest = bytes[projection_prefix.len..][0..32].* };
        if (bytes.len == max_encoded_bytes and std.mem.startsWith(u8, bytes, outcome_prefix))
            return .{
                .digest = bytes[outcome_prefix.len..][0..32].*,
                .outcome = std.enums.fromInt(Outcome, bytes[max_encoded_bytes - 1]) orelse return error.InvalidManagedApplyIdentity,
            };
        return error.InvalidManagedApplyIdentity;
    }
};

pub const Kind = enum(u8) {
    document = 1,
    relational = 2,
    relational_columns = 3,

    pub fn fromDefinition(definition: @import("antfly_local_sources").storage_lite_protected_documents.definition.Definition) Kind {
        if (definition.relational_schema == null) return .document;
        return if (definition.policy.fields.len != 0) .relational_columns else .relational;
    }
};
pub const Condition = union(enum(u8)) {
    absent = 1,
    version: u64 = 2,
    preserve_private: u64 = 3,
    no_match_update = 4,
    no_match_delete = 5,
    replace_private_columns: u64 = 6,

    pub fn isNoMatch(self: Condition) bool {
        return self == .no_match_update or self == .no_match_delete;
    }
};
const ConditionTag = std.meta.Tag(Condition);

pub const Row = struct {
    key: []const u8,
    json: ?[]const u8,
    private: []const u8 = "",
    condition: ?Condition = null,
};

pub const Command = struct {
    cohort_digest: [32]u8,
    committed_at_ns: i64,
    kind: Kind,
    count: u16,
    encoded_rows: []const u8,
    conditional: bool,
    operation: ?Operation = null,

    pub fn iterator(self: Command) Iterator {
        return .{ .bytes = self.encoded_rows, .count = self.count, .conditional = self.conditional };
    }

    pub fn requireOwner(self: Command, cohort_digest: [32]u8, kind: Kind) !void {
        if (self.kind != kind or !std.crypto.timing_safe.eql([32]u8, self.cohort_digest, cohort_digest))
            return error.InvalidManagedApplyIdentity;
    }
};

pub const Iterator = struct {
    bytes: []const u8,
    count: u16,
    conditional: bool,

    pub fn next(self: *Iterator) !?Row {
        if (self.count == 0) {
            if (self.bytes.len != 0) return error.InvalidManagedRowCommand;
            return null;
        }
        const prefix_len = mutation_header_len + if (self.conditional) condition_len else @as(usize, 0);
        if (self.bytes.len < prefix_len) return error.InvalidManagedRowCommand;
        const key_len = std.mem.readInt(u16, self.bytes[0..2], .big);
        const json_len = std.mem.readInt(u32, self.bytes[2..6], .big);
        const private_len = std.mem.readInt(u32, self.bytes[6..10], .big);
        if (key_len == 0 or key_len > 1024 or (json_len != deleted and json_len > max_document) or
            private_len > max_private_value or (json_len == deleted and private_len != 0))
            return error.InvalidManagedRowCommand;
        const json_end: usize = @as(usize, key_len) + if (json_len == deleted) @as(usize, 0) else json_len;
        const row_end = json_end + private_len;
        const condition: ?Condition = if (self.conditional) blk: {
            const version = std.mem.readInt(u64, self.bytes[mutation_header_len + 1 ..][0..8], .big);
            const tag = std.enums.fromInt(ConditionTag, self.bytes[mutation_header_len]) orelse return error.InvalidManagedRowCommand;
            break :blk switch (tag) {
                .absent => if (version == 0 and json_len != deleted) .absent else return error.InvalidManagedRowCommand,
                .version => if (version != 0) .{ .version = version } else return error.InvalidManagedRowCommand,
                .preserve_private => if (version != 0 and json_len != deleted and private_len == 0)
                    .{ .preserve_private = version }
                else
                    return error.InvalidManagedRowCommand,
                .replace_private_columns => if (version != 0 and json_len != deleted and private_len != 0)
                    .{ .replace_private_columns = version }
                else
                    return error.InvalidManagedRowCommand,
                .no_match_update, .no_match_delete => if (version == 0 and json_len == deleted)
                    if (tag == .no_match_update) .no_match_update else .no_match_delete
                else
                    return error.InvalidManagedRowCommand,
            };
        } else null;
        const body = self.bytes[prefix_len..];
        if (row_end > body.len) return error.InvalidManagedRowCommand;
        self.count -= 1;
        self.bytes = body[row_end..];
        return .{
            .key = body[0..key_len],
            .json = if (json_len == deleted) null else body[key_len..json_end],
            .private = body[json_end..row_end],
            .condition = condition,
        };
    }
};

pub fn looksLike(bytes: []const u8) bool {
    return std.mem.startsWith(u8, bytes, magic) or hasConditions(bytes);
}

pub fn hasConditions(bytes: []const u8) bool {
    return std.mem.startsWith(u8, bytes, conditional_magic) or hasOperation(bytes);
}

pub fn hasOperation(bytes: []const u8) bool {
    return std.mem.startsWith(u8, bytes, tracked_magic) or hasNoMatch(bytes);
}

pub fn hasNoMatch(bytes: []const u8) bool {
    return std.mem.startsWith(u8, bytes, no_match_magic);
}

pub fn decode(bytes: []const u8) !Command {
    return decodeBounded(bytes, null);
}

pub fn decodeBounded(bytes: []const u8, bounds: ?ByteRange) !Command {
    if (bytes.len < header_len or bytes.len > max_bytes or !looksLike(bytes)) return error.InvalidManagedRowCommand;
    const binding = bytes[magic.len..][0..32].*;
    const time = std.mem.readInt(i64, bytes[magic.len + 32 ..][0..8], .big);
    const kind = std.enums.fromInt(Kind, bytes[header_len - 3]) orelse return error.InvalidManagedRowCommand;
    const conditional = hasConditions(bytes);
    if ((kind == .document and conditional) or (kind == .relational_columns and !conditional)) return error.InvalidManagedRowCommand;
    const count = std.mem.readInt(u16, bytes[header_len - 2 ..][0..2], .big);
    if (time <= 0 or count == 0 or count > max_rows or std.mem.allEqual(u8, &binding, 0)) return error.InvalidManagedRowCommand;
    const no_match = hasNoMatch(bytes);
    if (no_match and count != 1) return error.InvalidManagedRowCommand;
    const row_start = header_len + if (hasOperation(bytes)) Operation.wire_len else @as(usize, 0);
    if (bytes.len < row_start) return error.InvalidManagedRowCommand;
    const result: Command = .{
        .cohort_digest = binding,
        .committed_at_ns = time,
        .kind = kind,
        .count = count,
        .encoded_rows = bytes[row_start..],
        .conditional = conditional,
        .operation = if (hasOperation(bytes)) try Operation.decode(bytes[header_len..][0..Operation.wire_len]) else null,
    };
    var rows = result.iterator();
    while (try rows.next()) |row| {
        if (row.key[0] == 0 or (kind == .document and row.private.len != 0)) return error.InvalidManagedRowCommand;
        if (row.condition) |condition| {
            if (condition.isNoMatch() != no_match or
                (condition == .replace_private_columns and kind != .relational_columns) or
                (kind == .relational_columns and condition == .version and row.json != null))
                return error.InvalidManagedRowCommand;
        }
        if (bounds) |range| if (!range.contains(row.key)) return error.ManagedRowOutsideRange;
    }
    return result;
}

pub fn encode(a: std.mem.Allocator, digest: [32]u8, time: i64, kind: Kind, rows: []const Row) ![]u8 {
    return encodeWithOperation(a, digest, time, kind, rows, null);
}

pub fn encodeWithOperation(a: std.mem.Allocator, digest: [32]u8, time: i64, kind: Kind, rows: []const Row, operation: ?Operation) ![]u8 {
    if (rows.len == 0 or rows.len > max_rows) return error.InvalidManagedRowCommand;
    const conditional = rows[0].condition != null;
    const no_match = if (rows[0].condition) |condition| condition.isNoMatch() else false;
    if (operation != null and !conditional) return error.InvalidManagedRowCommand;
    if (no_match and (operation == null or rows.len != 1)) return error.InvalidManagedRowCommand;
    const prefix_len = mutation_header_len + if (conditional) condition_len else @as(usize, 0);
    const row_start = header_len + if (operation != null) Operation.wire_len else @as(usize, 0);
    var size = row_start;
    for (rows) |row| {
        if ((row.condition != null) != conditional) return error.InvalidManagedRowCommand;
        const json_len = if (row.json) |json| json.len else 0;
        if (row.key.len == 0 or row.key.len > 1024 or json_len > max_document or row.private.len > max_private_value)
            return error.InvalidManagedRowCommand;
        size += prefix_len + row.key.len + json_len + row.private.len;
        if (size > max_bytes) return error.InvalidManagedRowCommand;
    }
    const output = try a.alloc(u8, size);
    errdefer {
        std.crypto.secureZero(u8, output);
        a.free(output);
    }
    @memcpy(output[0..magic.len], if (no_match) no_match_magic else if (operation != null) tracked_magic else if (conditional) conditional_magic else magic);
    output[magic.len..][0..32].* = digest;
    std.mem.writeInt(i64, output[magic.len + 32 ..][0..8], time, .big);
    output[header_len - 3] = @backingInt(kind);
    std.mem.writeInt(u16, output[header_len - 2 ..][0..2], @intCast(rows.len), .big);
    if (operation) |tracked| tracked.encode(output[header_len..][0..Operation.wire_len]);
    var next = output[row_start..];
    for (rows) |row| {
        const json = row.json orelse "";
        std.mem.writeInt(u16, next[0..2], @intCast(row.key.len), .big);
        std.mem.writeInt(u32, next[2..6], if (row.json != null) @intCast(json.len) else deleted, .big);
        std.mem.writeInt(u32, next[6..10], @intCast(row.private.len), .big);
        if (row.condition) |condition| {
            next[mutation_header_len] = @backingInt(std.meta.activeTag(condition));
            const version = switch (condition) {
                .absent, .no_match_update, .no_match_delete => 0,
                .version, .preserve_private, .replace_private_columns => |value| value,
            };
            std.mem.writeInt(u64, next[mutation_header_len + 1 ..][0..8], version, .big);
        }
        next = next[prefix_len..];
        @memcpy(next[0..row.key.len], row.key);
        next = next[row.key.len..];
        @memcpy(next[0..json.len], json);
        next = next[json.len..];
        @memcpy(next[0..row.private.len], row.private);
        next = next[row.private.len..];
    }
    _ = try decode(output);
    return output;
}

test "managed row command preserves binary values and fences other cohorts" {
    const a = std.testing.allocator;
    const digest: [32]u8 = @splat(4);
    const encoded = try encode(a, digest, 36, .relational, &.{
        .{ .key = "r\x00key", .json = "{\"visits\":3}", .private = "\x00\xff" },
        .{ .key = "old", .json = null },
    });
    defer a.free(encoded);
    try std.testing.expectEqualStrings(magic, encoded[0..magic.len]);
    const command = try decode(encoded);
    try command.requireOwner(digest, .relational);
    try std.testing.expectError(error.InvalidManagedApplyIdentity, command.requireOwner(@splat(3), .relational));
    try std.testing.expectError(error.InvalidManagedApplyIdentity, command.requireOwner(digest, .document));
    var rows = command.iterator();
    const first = (try rows.next()).?;
    try std.testing.expectEqualStrings("r\x00key", first.key);
    try std.testing.expectEqualStrings("\x00\xff", first.private);
    try std.testing.expect((try rows.next()).?.json == null);
    try std.testing.expect((try rows.next()) == null);
    try std.testing.expectError(error.InvalidManagedRowCommand, decode(encoded[0 .. encoded.len - 1]));
    try std.testing.expectError(error.InvalidManagedRowCommand, encode(a, digest, 36, .document, &.{.{ .key = "r", .json = "{}", .private = "private" }}));
}

test "managed conditional row command preserves write preconditions and rejects inconsistent operations" {
    const a = std.testing.allocator;
    const digest: [32]u8 = @splat(4);
    const mutations: []const Row = &.{
        .{ .key = "new", .json = "{}", .condition = .absent },
        .{ .key = "update", .json = "{}", .condition = .{ .preserve_private = 25 } },
        .{ .key = "delete", .json = null, .condition = .{ .version = 33 } },
        .{ .key = "replace", .json = "{}", .private = "\x00\xff", .condition = .{ .version = 42 } },
    };
    const encoded = try encode(a, digest, 50, .relational, mutations);
    defer a.free(encoded);
    try std.testing.expectEqualStrings(conditional_magic, encoded[0..magic.len]);
    const command = try decode(encoded);
    try std.testing.expect(command.conditional);
    var rows = command.iterator();
    for (mutations) |expected| try std.testing.expectEqualDeep(expected, (try rows.next()).?);
    try std.testing.expect((try rows.next()) == null);
    try std.testing.expectError(error.InvalidManagedRowCommand, decode(encoded[0 .. encoded.len - 1]));
    try std.testing.expectError(error.InvalidManagedRowCommand, encode(a, digest, 50, .document, mutations));
    for ([_]Row{
        .{ .key = "bad", .json = null, .condition = .absent },
        .{ .key = "bad", .json = "{}", .condition = .{ .version = 0 } },
        .{ .key = "bad", .json = null, .condition = .{ .preserve_private = 37 } },
        .{ .key = "bad", .json = "{}", .private = "replacement", .condition = .{ .preserve_private = 37 } },
        .{ .key = "bad", .json = "{}" },
    }) |bad| try std.testing.expectError(error.InvalidManagedRowCommand, encode(a, digest, 50, .relational, &.{ mutations[0], bad }));
}

test "managed row projections preserve legacy digests and conditional outcomes" {
    const digest: [32]u8 = @splat(42);
    var buffer: [Projection.max_encoded_bytes]u8 = undefined;
    const old: Projection = .{ .digest = digest };
    const legacy = old.encode(&buffer);
    try std.testing.expectEqualSlices(u8, projection_prefix ++ digest, legacy);
    try std.testing.expectEqualDeep(old, try Projection.decode(legacy));
    for (std.enums.values(Outcome)) |outcome| {
        const projection: Projection = .{ .digest = digest, .outcome = outcome };
        const encoded = projection.encode(&buffer);
        try std.testing.expectEqualDeep(projection, try Projection.decode(encoded));
        try std.testing.expectError(error.InvalidManagedApplyIdentity, Projection.decode(encoded[0 .. encoded.len - 1]));
    }
    buffer[Projection.max_encoded_bytes - 1] = 0;
    try std.testing.expectError(error.InvalidManagedApplyIdentity, Projection.decode(&buffer));
}

test "managed tracked row commands bind the principal and logical operation" {
    const a = std.testing.allocator;
    const operation: Operation = .{ .observed_index = 900, .principal = @splat(4), .id = @splat(3), .intent_digest = @splat(6) };
    const rows: []const Row = &.{.{ .key = "r", .json = "{}", .private = "\x00\xff", .condition = .absent }};
    const bytes = try encodeWithOperation(a, @splat(5), 60, .relational, rows, operation);
    defer a.free(bytes);
    try std.testing.expect(hasOperation(bytes));
    const command = try decode(bytes);
    try std.testing.expect(command.conditional);
    try std.testing.expectEqualDeep(operation, command.operation.?);
    var decoded_rows = command.iterator();
    try std.testing.expectEqualDeep(rows[0], (try decoded_rows.next()).?);
    try std.testing.expectError(error.InvalidManagedRowCommand, decode(bytes[0 .. header_len + Operation.wire_len - 1]));
    var missing_principal = operation;
    missing_principal.principal = @splat(0);
    try std.testing.expectError(error.InvalidManagedApplyIdentity, encodeWithOperation(a, @splat(5), 60, .relational, rows, missing_principal));
    try std.testing.expectError(error.InvalidManagedRowCommand, encodeWithOperation(a, @splat(5), 60, .document, rows, operation));
    try std.testing.expectError(error.InvalidManagedRowCommand, encodeWithOperation(a, @splat(5), 60, .relational, &.{.{ .key = "r", .json = "{}" }}, operation));
}

test "managed zero-row results require one tracked relational absence check" {
    const a = std.testing.allocator;
    const operation: Operation = .{ .observed_index = 9, .principal = @splat(4), .id = @splat(3), .intent_digest = @splat(6) };
    const digest: [32]u8 = @splat(5);
    for ([_]Condition{ .no_match_update, .no_match_delete }) |condition| {
        const row: Row = .{ .key = "absent", .json = null, .condition = condition };
        const encoded = try encodeWithOperation(a, digest, 60, .relational, &.{row}, operation);
        defer a.free(encoded);
        var rows = (try decode(encoded)).iterator();
        try std.testing.expect(hasNoMatch(encoded));
        try std.testing.expectEqualDeep(row, (try rows.next()).?);
        try std.testing.expect((try rows.next()) == null);
        try std.testing.expectError(error.InvalidManagedRowCommand, encode(a, digest, 60, .relational, &.{row}));
        try std.testing.expectError(error.InvalidManagedRowCommand, encodeWithOperation(a, digest, 60, .relational, &.{ row, row }, operation));
        var malformed = row;
        malformed.json = "{}";
        try std.testing.expectError(error.InvalidManagedRowCommand, encodeWithOperation(a, digest, 60, .relational, &.{malformed}, operation));
        @memcpy(encoded[0..magic.len], tracked_magic);
        try std.testing.expectError(error.InvalidManagedRowCommand, decode(encoded));
    }
}

test "managed conditional decoder activation preserves both hybrid signature domains" {
    const keys = Activation.signing;
    var pair = try keys.MLDSA87.KeyPair.generateDeterministic(@splat(51));
    defer std.crypto.secureZero(u8, std.mem.asBytes(&pair.secret_key));
    const public = pair.public_key.toBytes();
    const pin = keys.pqKeyId(&public);
    const pq: keys.PqIdentity = .{ .seed = @splat(51), .root_incarnation = 5, .key_id = pin };
    try std.testing.expectError(error.StoreRootEnrollmentChanged, Activation.Signer.init(&pq, @splat(0)));
    var mismatched = pq;
    mismatched.seed[0] ^= 1;
    try std.testing.expectError(error.StoreRootEnrollmentChanged, Activation.Signer.init(&mismatched, pin));
    const signer = try Activation.Signer.init(&pq, pin);
    try std.testing.expectEqualSlices(u8, &public, &signer.public);
    const classical: [64]u8 = @splat(28);
    const transcript = "cohort activation";
    const digest = Activation.message(transcript, classical, pin);
    inline for (.{ Activation.Purpose.request, Activation.Purpose.approval }) |purpose| {
        const domain = if (purpose == .request) "antfly/managed-raft/activation-request/mldsa87/v1" else "antfly/managed-raft/activation-approval/mldsa87/v1";
        const other: Activation.Purpose = if (purpose == .request) .approval else .request;
        const proof = try signer.countersign(purpose, transcript, classical);
        try keys.verifyPq(&public, &digest, domain, proof[Activation.public_size..]);
        try Activation.verifyContribution(&proof, pin, purpose, transcript, classical);
        try std.testing.expectError(error.Forbidden, Activation.verifyContribution(&proof, pin, other, transcript, classical));
        try std.testing.expectError(error.Forbidden, Activation.verifyContribution(&proof, @splat(0), purpose, transcript, classical));
        try std.testing.expectError(error.Forbidden, Activation.verifyContribution(&proof, pin, purpose, transcript, @splat(1)));
    }
}

test "managed conditional decoder activation requires every enrolled voter in the elected term" {
    const a = std.testing.allocator;
    const Ed25519 = std.crypto.sign.Ed25519;
    const first = try Ed25519.KeyPair.generateDeterministic(@splat(1));
    const second = try Ed25519.KeyPair.generateDeterministic(@splat(2));
    const voters = [_][32]u8{ first.public_key.toBytes(), second.public_key.toBytes() };
    const signing = Activation.signing;
    var pins: [2][32]u8 = undefined;
    var signers: [2]Activation.Signer = undefined;
    defer std.crypto.secureZero(u8, std.mem.asBytes(&signers));
    for (&signers, &pins, 0..) |*signer, *pin, i| {
        const seed: [32]u8 = @splat(@intCast(51 + i));
        var pair = try signing.MLDSA87.KeyPair.generateDeterministic(seed);
        defer std.crypto.secureZero(u8, std.mem.asBytes(&pair.secret_key));
        pin.* = signing.pqKeyId(&pair.public_key.toBytes());
        signer.* = try Activation.Signer.init(&.{ .root_incarnation = i + 1, .seed = seed, .key_id = pin.* }, pin.*);
    }
    for ([_]Activation.Protocol{ .protected_wal, .operation_wal, .no_match_wal }) |protocol| {
        const challenge: Activation.Challenge = .{ .cohort_digest = @splat(3), .term = 19, .nonce = @splat(4), .protocol = protocol };
        const transcript = try challenge.transcript();
        const signatures = [_][64]u8{ (try first.sign(&transcript, null)).toBytes(), (try second.sign(&transcript, null)).toBytes() };
        var contributions: [2]Activation.Contribution = undefined;
        for (&signers, signatures, &contributions) |*signer, signature, *proof| proof.* = try signer.countersign(.approval, &transcript, signature);
        var activation: Activation = .{ .challenge = challenge, .signatures = &signatures, .contributions = &contributions };
        const encoded = try activation.encode(a);
        defer a.free(encoded);
        const decoded = try Activation.decode(encoded);
        try std.testing.expectEqual(protocol, decoded.challenge.protocol);
        try decoded.verifyPinned(challenge.cohort_digest, challenge.term, &voters, &pins);
        try std.testing.expectError(error.InvalidManagedApplyIdentity, decoded.verifyPinned(challenge.cohort_digest, challenge.term, &voters, &.{ pins[1], pins[0] }));
        try std.testing.expectError(error.Forbidden, Activation.verifyContribution(&contributions[0], pins[0], .request, &transcript, signatures[0]));
        try std.testing.expectError(error.InvalidManagedApplyIdentity, decoded.verifyPinned(challenge.cohort_digest, 20, &voters, &pins));
        try std.testing.expectError(error.InvalidManagedApplyIdentity, decoded.verifyPinned(@splat(5), challenge.term, &voters, &pins));
        try std.testing.expectError(error.InvalidManagedApplyIdentity, decoded.verifyPinned(challenge.cohort_digest, challenge.term, &voters, pins[0..1]));
        try std.testing.expectError(error.InvalidManagedApplyIdentity, decoded.verifyPinned(challenge.cohort_digest, challenge.term, &.{ voters[1], voters[0] }, &pins));
        for (0..2) |count| {
            activation.contributions = contributions[0..count];
            try std.testing.expectError(error.InvalidManagedApplyIdentity, activation.encode(a));
            try std.testing.expectError(error.InvalidManagedApplyIdentity, Activation.decode(encoded[0 .. encoded.len - (2 - count) * @sizeOf(Activation.Contribution)]));
        }
        try std.testing.expectError(error.InvalidManagedApplyIdentity, Activation.decode(encoded[0 .. Activation.header_bytes + 2 * Activation.signature_bytes]));
        try std.testing.expectError(error.InvalidManagedApplyIdentity, Activation.decode(encoded[0 .. encoded.len - 1]));
        @memcpy(encoded[0..Activation.magic_bytes.len], if (protocol == .protected_wal) Activation.operation_magic_bytes else Activation.magic_bytes);
        try std.testing.expectError(error.InvalidManagedApplyIdentity, (try Activation.decode(encoded)).verifyPinned(challenge.cohort_digest, challenge.term, &voters, &pins));
    }
}

test "managed multi-column row command fences its decoder and preserves the expected version" {
    const a = std.testing.allocator;
    const digest = @as([32]u8, @splat(6));
    const replacement: Row = .{
        .key = "row",
        .json = "{}",
        .private = "AFPC1",
        .condition = .{ .replace_private_columns = 9 },
    };
    const frame = try encode(a, digest, 35, .relational_columns, &.{replacement});
    defer a.free(frame);
    const command = try decode(frame);
    try command.requireOwner(digest, .relational_columns);
    try std.testing.expectError(error.InvalidManagedApplyIdentity, command.requireOwner(digest, .relational));
    var rows = command.iterator();
    try std.testing.expectEqualDeep(replacement, (try rows.next()).?);
    try std.testing.expectError(error.InvalidManagedRowCommand, encode(a, digest, 35, .relational, &.{replacement}));
    var invalid = replacement;
    invalid.private = "";
    try std.testing.expectError(error.InvalidManagedRowCommand, encode(a, digest, 35, .relational_columns, &.{invalid}));
    invalid.condition = null;
    try std.testing.expectError(error.InvalidManagedRowCommand, encode(a, digest, 35, .relational_columns, &.{invalid}));
}
