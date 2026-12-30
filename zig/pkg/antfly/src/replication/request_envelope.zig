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

//! Storage-independent request bytes shared by the two logs and cold
//! handoff. An imported prefix does not need to construct a storage owner.
const std = @import("std");

pub const Digest = [32]u8;
const field = "{\"request_digest\":\"";
const suffix = "\",";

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

/// Raft and QuePaxa replicate identical statement bytes. The original
/// fingerprint remains first for log receipt lookup. Applying replicas
/// need no side channel to record the exact client identity with the rows.
pub const Statement = struct {
    // A windowed identity is already scoped to the quorum log's
    // incarnation and retry window. It must never become a client marker.
    id: ?u128,
    fingerprint: Digest,
    fields: []const u8,

    const window = "\"statement_windowed\":true,";
    const member = "\"statement_request_id\":\"";

    pub fn decode(bytes: []const u8) !?Statement {
        const fingerprint = try fromAdmitted(bytes) orelse return null;
        const tail = bytes[field.len + 2 * @sizeOf(Digest) + suffix.len ..];
        if (!std.mem.eql(u8, bytes[field.len..][0..64], &std.fmt.bytesToHex(fingerprint, .lower)))
            return error.InvalidReplicatedBatch;
        if (std.mem.startsWith(u8, tail, window)) {
            if (tail.len <= window.len) return error.InvalidReplicatedBatch;
            return .{ .id = null, .fingerprint = fingerprint, .fields = tail[window.len..] };
        }
        const end = member.len + 32;
        if (tail.len <= end + suffix.len or !std.mem.startsWith(u8, tail, member) or
            !std.mem.startsWith(u8, tail[end..], suffix)) return error.InvalidReplicatedBatch;
        var buf: [16]u8 = undefined;
        _ = std.fmt.hexToBytes(&buf, tail[member.len..end]) catch return error.InvalidReplicatedBatch;
        const id = std.mem.readInt(u128, &buf, .big);
        if (id == 0 or !std.mem.eql(u8, tail[member.len..end], &std.fmt.bytesToHex(buf, .lower)))
            return error.InvalidReplicatedBatch;
        return .{ .id = id, .fingerprint = fingerprint, .fields = tail[end + suffix.len ..] };
    }

    pub fn encodeWindowed(a: std.mem.Allocator, fingerprint: Digest, batch: []const u8) ![]u8 {
        if (batch.len < 2 or batch[0] != '{' or batch[batch.len - 1] != '}') return error.InvalidReplicatedBatch;
        return std.mem.concat(a, u8, &.{ field, &std.fmt.bytesToHex(fingerprint, .lower), suffix, window, batch[1..] });
    }

    pub fn encode(a: std.mem.Allocator, id: u128, fingerprint: Digest, batch: []const u8) ![]u8 {
        if (id == 0 or batch.len < 2 or batch[0] != '{' or batch[batch.len - 1] != '}') return error.InvalidReplicatedBatch;
        var buf: [16]u8 = undefined;
        std.mem.writeInt(u128, &buf, id, .big);
        return std.mem.concat(a, u8, &.{ field, &std.fmt.bytesToHex(fingerprint, .lower), suffix, member, &std.fmt.bytesToHex(buf, .lower), suffix, batch[1..] });
    }
};

pub fn addToBatch(alloc: std.mem.Allocator, fingerprint: Digest, batch: []const u8) ![]u8 {
    if (batch.len == 0 or batch[0] != '{') return error.InvalidReplicatedBatch;
    const hex = std.fmt.bytesToHex(fingerprint, .lower);
    return std.mem.concat(alloc, u8, &.{ field, &hex, suffix, batch[1..] });
}
