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

pub fn addToBatch(alloc: std.mem.Allocator, fingerprint: Digest, batch: []const u8) ![]u8 {
    if (batch.len == 0 or batch[0] != '{') return error.InvalidReplicatedBatch;
    const hex = std.fmt.bytesToHex(fingerprint, .lower);
    return std.mem.concat(alloc, u8, &.{ field, &hex, suffix, batch[1..] });
}
