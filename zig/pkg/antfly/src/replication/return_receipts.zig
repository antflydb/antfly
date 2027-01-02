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

//! Request-ordered receipt encoding shared by protected QuePaxa handoffs
//! and the immutable imported history in Raft checkpoints.
const std = @import("std");
const request_identity = @import("request_identity.zig");
const Sha256 = std.crypto.hash.sha2.Sha256;

pub const receipt_prefix = "\x00\x00__metadata__:raft_return_receipt_v1:";
const header_len = 8 + 32;
const outcome_end = header_len + 4;
pub const max_record_len = outcome_end + @sizeOf(request_identity.Digest);

pub fn encodeRecord(raw: *[max_record_len]u8, index: u64, value: u256, outcome: [4]u8, request_digest: ?request_identity.Digest) []const u8 {
    std.mem.writeInt(u64, raw[0..8], index, .little);
    std.mem.writeInt(u256, raw[8..header_len], value, .big);
    raw[header_len..outcome_end].* = outcome;
    if (request_digest) |fingerprint| {
        raw[outcome_end..].* = fingerprint;
        return raw;
    }
    return raw[0..outcome_end];
}

fn recordIndex(raw: []const u8) !u64 {
    if (raw.len != outcome_end and raw.len != max_record_len) return error.InvalidGroupStateSnapshot;
    return std.mem.readInt(u64, raw[0..8], .little);
}

// The storage owner attaches its own typed request matching interface.
pub fn decodeRecord(comptime Record: type, raw: []const u8) !Record {
    const index = try recordIndex(raw);
    return .{
        .index = index,
        .value = std.mem.readInt(u256, raw[8..header_len], .big),
        .outcome = raw[header_len..outcome_end].*,
        .request_digest = if (raw.len == max_record_len) raw[outcome_end..][0..@sizeOf(request_identity.Digest)].* else null,
    };
}

pub const Key = [receipt_prefix.len + 16]u8;

pub fn keyFor(request: u128) Key {
    var key: Key = undefined;
    key[0..receipt_prefix.len].* = receipt_prefix.*;
    std.mem.writeInt(u128, key[receipt_prefix.len..], request, .big);
    return key;
}

pub const Stream = struct {
    hash: Sha256,
    last: ?u128 = null,
    count: u64 = 0,
    identified: bool = false,

    pub fn init() Stream {
        var hash = Sha256.init(.{});
        hash.update("Antfly Raft return receipt snapshot v1");
        return .{ .hash = hash };
    }

    pub fn add(self: *Stream, cut: u64, key: []const u8, record: []const u8) !void {
        if (key.len != @sizeOf(Key) or !std.mem.startsWith(u8, key, receipt_prefix))
            return error.InvalidGroupStateSnapshot;
        const id = std.mem.readInt(u128, key[receipt_prefix.len..][0..16], .big);
        if (self.last) |last| if (id <= last) return error.InvalidGroupStateSnapshot;
        const index = try recordIndex(record);
        if (index == 0 or index >= cut) return error.InvalidGroupStateSnapshot;
        self.identified = self.identified or record.len == max_record_len;
        var length: [8]u8 = undefined;
        std.mem.writeInt(u64, &length, @intCast(record.len), .little);
        self.hash.update(key[receipt_prefix.len..]);
        self.hash.update(&length);
        self.hash.update(record);
        self.last = id;
        self.count += 1;
    }

    pub fn finish(self: Stream) [32]u8 {
        var copy = self.hash;
        return copy.finalResult();
    }

    pub fn validate(self: Stream, manifest: anytype) !void {
        if (self.count != manifest.count or self.identified != manifest.identified or
            !std.mem.eql(u8, &self.finish(), &manifest.digest))
            return error.InvalidGroupStateSnapshot;
    }
};
