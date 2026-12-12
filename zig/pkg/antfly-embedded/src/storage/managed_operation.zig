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

/// The identity of one logical write within an enrolled Raft range.
pub const Operation = struct {
    observed_index: u64,
    principal: [16]u8,
    id: [16]u8,
    /// Excludes the transient preimage, Raft term and source clock.
    intent_digest: [32]u8,

    pub const retention_positions: u64 = 64 * 1024;
    pub const identity_len = 8 + 16 + 16;
    pub const wire_len = identity_len + 32;

    pub fn validate(self: Operation) !void {
        if (std.mem.allEqual(u8, &self.principal, 0) or std.mem.allEqual(u8, &self.id, 0) or
            std.mem.allEqual(u8, &self.intent_digest, 0)) return error.InvalidManagedApplyIdentity;
    }

    pub fn writeIdentity(self: Operation, out: *[identity_len]u8) void {
        std.mem.writeInt(u64, out[0..8], self.observed_index, .big);
        out[8..24].* = self.principal;
        out[24..40].* = self.id;
    }

    pub fn encode(self: Operation, out: *[wire_len]u8) void {
        self.writeIdentity(out[0..identity_len]);
        out[identity_len..].* = self.intent_digest;
    }

    pub fn decode(bytes: *const [wire_len]u8) !Operation {
        const result: Operation = .{
            .observed_index = std.mem.readInt(u64, bytes[0..8], .big),
            .principal = bytes[8..24].*,
            .id = bytes[24..40].*,
            .intent_digest = bytes[identity_len..].*,
        };
        try result.validate();
        return result;
    }
};

/// A client can retain this token across reconnects without learning its
/// principal incarnation or obtaining an offline hash of the write input.
pub const Ticket = struct {
    pub const Action = enum(u8) { insert = 1, update = 2, delete = 3 };
    pub const Scope = struct {
        range: [16]u8,
        row_digest: [32]u8,
        action: Action,
    };

    const Hmac = std.crypto.auth.hmac.sha2.HmacSha256;
    const b64 = std.base64.url_safe_no_pad;
    const prefix = "AFMOT001";
    const body_len = prefix.len + 8 + 16;
    const wire_len = body_len + Hmac.mac_length;
    pub const encoded_len = b64.Encoder.calcSize(wire_len);
    pub const Encoded = [encoded_len]u8;

    pub fn issue(secret: []const u8, scope: Scope, operation: Operation) !Encoded {
        try operation.validate();
        if (secret.len == 0 or operation.observed_index == 0) return error.InvalidManagedApplyIdentity;
        var wire: [wire_len]u8 = undefined;
        wire[0..prefix.len].* = prefix.*;
        std.mem.writeInt(u64, wire[prefix.len..][0..8], operation.observed_index, .big);
        wire[prefix.len + 8 .. body_len].* = operation.id;
        wire[body_len..].* = tag(secret, scope, operation);
        var encoded: Encoded = undefined;
        _ = b64.Encoder.encode(&encoded, &wire);
        return encoded;
    }

    pub fn verify(secret: []const u8, scope: Scope, principal: [16]u8, intent_digest: [32]u8, token: []const u8) !Operation {
        if (secret.len == 0 or token.len != encoded_len) return error.Forbidden;
        var wire: [wire_len]u8 = undefined;
        b64.Decoder.decode(&wire, token) catch return error.Forbidden;
        if (!std.mem.startsWith(u8, &wire, prefix)) return error.Forbidden;
        const result: Operation = .{
            .observed_index = std.mem.readInt(u64, wire[prefix.len..][0..8], .big),
            .id = wire[prefix.len + 8 .. body_len].*,
            .principal = principal,
            .intent_digest = intent_digest,
        };
        result.validate() catch return error.Forbidden;
        if (result.observed_index == 0 or !std.crypto.timing_safe.eql([Hmac.mac_length]u8, wire[body_len..].*, tag(secret, scope, result))) return error.Forbidden;
        return result;
    }

    fn tag(secret: []const u8, scope: Scope, operation: Operation) [Hmac.mac_length]u8 {
        var encoded: [Operation.wire_len]u8 = undefined;
        operation.encode(&encoded);
        var signer = Hmac.init(secret);
        signer.update("antfly/managed-sql-operation-ticket/v1\x00");
        signer.update(&encoded);
        signer.update(&scope.range);
        signer.update(&scope.row_digest);
        signer.update(&.{@backingInt(scope.action)});
        var mac: [Hmac.mac_length]u8 = undefined;
        signer.final(&mac);
        return mac;
    }
};

pub const Outcome = enum(u8) {
    applied = 1,
    version_conflict = 2,
    duplicate_key = 3,
    operation_id_conflict = 4,
    operation_id_expired = 5,
    no_match = 6,
    value_too_large = 7,
};

pub const Observation = union(Tag) {
    unknown,
    expired,
    intent_conflict,
    committed: struct { term: u64, index: u64, outcome: Outcome },

    const Tag = enum(u8) { unknown = 1, expired = 2, intent_conflict = 3, committed = 4 };
    const magic = "AFMOPR01";
    pub const wire_len = magic.len + 1 + 8 + 8 + 1;

    pub fn outcome(self: Observation) ?Outcome {
        return switch (self) {
            .unknown => null,
            .expired => .operation_id_expired,
            .intent_conflict => .operation_id_conflict,
            .committed => |receipt| receipt.outcome,
        };
    }

    pub fn encode(self: Observation, out: *[wire_len]u8) void {
        out[0..magic.len].* = magic.*;
        out[magic.len] = @backingInt(std.meta.activeTag(self));
        const payload = out[magic.len + 1 ..];
        @memset(payload, 0);
        if (self == .committed) {
            std.mem.writeInt(u64, payload[0..8], self.committed.term, .big);
            std.mem.writeInt(u64, payload[8..16], self.committed.index, .big);
            payload[16] = @backingInt(self.committed.outcome);
        }
    }

    pub fn decode(bytes: []const u8) !Observation {
        if (bytes.len != wire_len or !std.mem.startsWith(u8, bytes, magic)) return error.InvalidManagedReadResult;
        const tag = std.enums.fromInt(Tag, bytes[magic.len]) orelse return error.InvalidManagedReadResult;
        const payload = bytes[magic.len + 1 ..];
        if (tag != .committed and !std.mem.allEqual(u8, payload, 0)) return error.InvalidManagedReadResult;
        return switch (tag) {
            .unknown => .unknown,
            .expired => .expired,
            .intent_conflict => .intent_conflict,
            .committed => result: {
                const term = std.mem.readInt(u64, payload[0..8], .big);
                const index = std.mem.readInt(u64, payload[8..16], .big);
                const terminal = std.enums.fromInt(Outcome, payload[16]) orelse return error.InvalidManagedReadResult;
                if (term == 0 or index == 0 or terminal == .operation_id_conflict or terminal == .operation_id_expired)
                    return error.InvalidManagedReadResult;
                break :result .{ .committed = .{ .term = term, .index = index, .outcome = terminal } };
            },
        };
    }
};

/// Carries the durable position established by an authorized quorum read.
/// The primary transaction may already include a later committed outcome.
pub const QualifiedObservation = struct {
    observation: Observation,
    applied_index: u64,

    pub const wire_len = Observation.wire_len + 8;

    pub fn encode(self: QualifiedObservation, out: *[wire_len]u8) void {
        self.observation.encode(out[0..Observation.wire_len]);
        std.mem.writeInt(u64, out[Observation.wire_len..], self.applied_index, .big);
    }

    pub fn decode(bytes: []const u8) !QualifiedObservation {
        if (bytes.len != wire_len) return error.InvalidManagedReadResult;
        const applied_index = std.mem.readInt(u64, bytes[Observation.wire_len..][0..8], .big);
        if (applied_index == 0) return error.InvalidManagedReadResult;
        return .{
            .observation = try Observation.decode(bytes[0..Observation.wire_len]),
            .applied_index = applied_index,
        };
    }
};

test "operation observations preserve exact Raft positions and reject invalid outcomes" {
    var bytes: [Observation.wire_len]u8 = undefined;
    for ([_]Observation{
        .unknown,
        .expired,
        .intent_conflict,
        .{ .committed = .{ .term = 7, .index = 9, .outcome = .no_match } },
        .{ .committed = .{ .term = 8, .index = (1 << 53) + 9, .outcome = .version_conflict } },
    }) |expected| {
        expected.encode(&bytes);
        try std.testing.expectEqualDeep(expected, try Observation.decode(&bytes));
        try std.testing.expectError(error.InvalidManagedReadResult, Observation.decode(bytes[0 .. bytes.len - 1]));
    }
    bytes[bytes.len - 1] = @backingInt(Outcome.operation_id_expired);
    try std.testing.expectError(error.InvalidManagedReadResult, Observation.decode(&bytes));
    const unknown: Observation = .unknown;
    unknown.encode(&bytes);
    bytes[bytes.len - 1] = 1;
    try std.testing.expectError(error.InvalidManagedReadResult, Observation.decode(&bytes));
}

test "quorum observations include the exact authenticated cut" {
    const observed: QualifiedObservation = .{ .observation = .unknown, .applied_index = (1 << 53) + 19 };
    var bytes: [QualifiedObservation.wire_len]u8 = undefined;
    observed.encode(&bytes);
    try std.testing.expectEqualDeep(observed, try QualifiedObservation.decode(&bytes));
    try std.testing.expectError(error.InvalidManagedReadResult, QualifiedObservation.decode(bytes[0..Observation.wire_len]));
    @memset(bytes[Observation.wire_len..], 0);
    try std.testing.expectError(error.InvalidManagedReadResult, QualifiedObservation.decode(&bytes));
}

test "managed SQL tickets bind the cut, principal, range, row, action and intent" {
    const secret = "managed-grant-signing-key";
    const scope: Ticket.Scope = .{ .range = @splat(2), .row_digest = @splat(3), .action = .update };
    const operation: Operation = .{ .observed_index = (1 << 53) + 77, .principal = @splat(5), .id = @splat(7), .intent_digest = @splat(9) };
    const token = try Ticket.issue(secret, scope, operation);
    try std.testing.expectEqualDeep(operation, try Ticket.verify(secret, scope, operation.principal, operation.intent_digest, &token));
    try std.testing.expectError(error.Forbidden, Ticket.verify("other signing key", scope, operation.principal, operation.intent_digest, &token));
    try std.testing.expectError(error.Forbidden, Ticket.verify(secret, scope, @splat(6), operation.intent_digest, &token));
    try std.testing.expectError(error.Forbidden, Ticket.verify(secret, scope, operation.principal, @splat(10), &token));
    for ([_]Ticket.Scope{
        .{ .range = @splat(4), .row_digest = scope.row_digest, .action = scope.action },
        .{ .range = scope.range, .row_digest = @splat(4), .action = scope.action },
        .{ .range = scope.range, .row_digest = scope.row_digest, .action = .delete },
    }) |modified| {
        try std.testing.expectError(error.Forbidden, Ticket.verify(secret, modified, operation.principal, operation.intent_digest, &token));
    }
    try std.testing.expectError(error.Forbidden, Ticket.verify(secret, scope, operation.principal, operation.intent_digest, token[1..]));
    var wire: [Ticket.wire_len]u8 = undefined;
    try Ticket.b64.Decoder.decode(&wire, &token);
    wire[Ticket.prefix.len + 7] ^= 1;
    var altered: Ticket.Encoded = undefined;
    _ = Ticket.b64.Encoder.encode(&altered, &wire);
    try std.testing.expectError(error.Forbidden, Ticket.verify(secret, scope, operation.principal, operation.intent_digest, &altered));
}
