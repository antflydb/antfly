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

//! Logical identity committed alongside an admitted document batch.
const std = @import("std");

pub const Digest = [32]u8;
const field = "{\"request_digest\":\"";
const suffix = "\",";

pub fn digest(canonical: []const u8) Digest {
    var hash: Digest = undefined;
    std.crypto.hash.sha2.Sha256.hash(canonical, &hash, .{});
    return hash;
}

/// Reservations compete with document mutations for the same request ID.
/// Domain separation lets the receipt archive distinguish their outcomes
/// without reopening the command payload.
pub fn graphReservation(fingerprint: Digest) Digest {
    var hash = std.crypto.hash.sha2.Sha256.init(.{});
    hash.update("antfly:graph-reservation:v1\x00");
    hash.update(&fingerprint);
    return hash.finalResult();
}

/// The reserved prefix is inside the exact bytes attested by consensus.
pub fn fromAdmitted(batch: []const u8) !?Digest {
    if (!std.mem.startsWith(u8, batch, field)) return null;
    const end = field.len + 2 * @sizeOf(Digest);
    if (batch.len < end + suffix.len or !std.mem.startsWith(u8, batch[end..], suffix))
        return error.InvalidRequestIdentity;
    var result: Digest = undefined;
    _ = std.fmt.hexToBytes(&result, batch[field.len..end]) catch return error.InvalidRequestIdentity;
    return result;
}

/// Return the rest of a canonical identified object, excluding the
/// opening brace. Never search for a marker inside a user document.
pub fn admittedFields(batch: []const u8) !?[]const u8 {
    _ = try fromAdmitted(batch) orelse return null;
    return batch[field.len + 2 * @sizeOf(Digest) + suffix.len ..];
}

pub fn addToBatch(alloc: std.mem.Allocator, fingerprint: Digest, batch: []const u8) ![]u8 {
    if (batch.len == 0 or batch[0] != '{') return error.InvalidReplicatedBatch;
    const hex = std.fmt.bytesToHex(fingerprint, .lower);
    return std.mem.concat(alloc, u8, &.{ field, &hex, suffix, batch[1..] });
}

/// An identified Raft command carries its ID in the replicated bytes. The
/// outer table and batch are deliberately invalid to older row decoders.
pub const RaftRequest = struct {
    id: u128,
    fingerprint: Digest,
    admitted: []const u8,

    const prefix = "{\"table\":null,\"batch\":null,\"raft_request_id\":\"";
    const digest_prefix = "\",\"request_digest\":\"";
    const admitted_prefix = "\",\"admitted\":";
    const end_marker = ",\"raft_request_end\":true}";

    pub fn encode(alloc: std.mem.Allocator, id: u128, fingerprint: Digest, batch: []const u8) ![]u8 {
        if (id == 0 or batch.len < 2 or batch[0] != '{' or batch[batch.len - 1] != '}' or
            try fromAdmitted(batch) != null or std.mem.startsWith(u8, batch, prefix))
            return error.InvalidRequestIdentity;
        var raw_id: [16]u8 = undefined;
        std.mem.writeInt(u128, &raw_id, id, .big);
        const hex_id = std.fmt.bytesToHex(raw_id, .lower);
        const hex_digest = std.fmt.bytesToHex(fingerprint, .lower);
        return std.mem.concat(alloc, u8, &.{ prefix, &hex_id, digest_prefix, &hex_digest, admitted_prefix, batch, end_marker });
    }

    /// The ID is already part of the exact Raft command bytes.
    pub fn commandDigest(bytes: []const u8) u256 {
        return std.mem.readInt(u256, &digest(bytes), .big);
    }

    pub fn isEnvelope(bytes: []const u8) bool {
        return std.mem.startsWith(u8, bytes, prefix);
    }

    pub fn decode(bytes: []const u8) !?RaftRequest {
        if (!isEnvelope(bytes)) return null;
        const id_end = prefix.len + 32;
        const digest_start = id_end + digest_prefix.len;
        const digest_end = digest_start + 64;
        const admitted_start = digest_end + admitted_prefix.len;
        if (bytes.len < admitted_start + 2 + end_marker.len or
            !std.mem.eql(u8, bytes[id_end..digest_start], digest_prefix) or
            !std.mem.eql(u8, bytes[digest_end..admitted_start], admitted_prefix) or !std.mem.endsWith(u8, bytes, end_marker))
            return error.InvalidRequestIdentity;
        var raw_id: [16]u8 = undefined;
        _ = std.fmt.hexToBytes(&raw_id, bytes[prefix.len..id_end]) catch return error.InvalidRequestIdentity;
        const id = std.mem.readInt(u128, &raw_id, .big);
        var fingerprint: Digest = undefined;
        _ = std.fmt.hexToBytes(&fingerprint, bytes[digest_start..digest_end]) catch return error.InvalidRequestIdentity;
        const admitted = bytes[admitted_start .. bytes.len - end_marker.len];
        if (id == 0 or admitted[0] != '{' or admitted[admitted.len - 1] != '}' or
            try fromAdmitted(admitted) != null or std.mem.startsWith(u8, admitted, prefix))
            return error.InvalidRequestIdentity;
        return .{ .id = id, .fingerprint = fingerprint, .admitted = admitted };
    }
};

test "identified Raft command preserves the client identity and exact admitted bytes" {
    const a = std.testing.allocator;
    const admitted = "{\"table\":\"docs\",\"batch\":{\"writes\":[]}}";
    const id: u128 = (1 << 120) + 5;
    const fingerprint = digest("canonical");
    const bytes = try RaftRequest.encode(a, id, fingerprint, admitted);
    defer a.free(bytes);
    const request = (try RaftRequest.decode(bytes)).?;
    try std.testing.expectEqual(id, request.id);
    try std.testing.expectEqual(fingerprint, request.fingerprint);
    try std.testing.expectEqualStrings(admitted, request.admitted);
    try std.testing.expect((try RaftRequest.decode(admitted)) == null);
    try std.testing.expectError(error.InvalidRequestIdentity, RaftRequest.decode(bytes[0 .. bytes.len - 1]));
    try std.testing.expectError(error.InvalidRequestIdentity, RaftRequest.encode(a, 0, fingerprint, admitted));
    try std.testing.expectError(error.InvalidRequestIdentity, RaftRequest.encode(a, id, fingerprint, bytes));
}
