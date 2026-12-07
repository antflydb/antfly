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

// SPDX-License-Identifier: Apache-2.0
//! Snapshot controls for the immutable receipt set of a returned Raft shard.
const std = @import("std");
const Sha256 = std.crypto.hash.sha2.Sha256;

pub const manifest_key = "\x00\x00__metadata__:raft_return_manifest_v1";
pub const receipt_prefix = "\x00\x00__metadata__:raft_return_receipt_v1:";
pub const receipt_header_len = 8 + 32;
pub const Key = [receipt_prefix.len + 16]u8;

pub fn keyFor(request: u128) Key {
    var key: Key = undefined;
    key[0..receipt_prefix.len].* = receipt_prefix.*;
    std.mem.writeInt(u128, key[receipt_prefix.len..], request, .big);
    return key;
}

pub const Manifest = struct {
    plan: [32]u8,
    cut: u64,
    count: u64,
    digest: [32]u8,

    pub fn encode(self: Manifest) [80]u8 {
        var raw: [80]u8 = undefined;
        raw[0..32].* = self.plan;
        std.mem.writeInt(u64, raw[32..40], self.cut, .little);
        std.mem.writeInt(u64, raw[40..48], self.count, .little);
        raw[48..80].* = self.digest;
        return raw;
    }

    pub fn decode(raw: []const u8) !Manifest {
        if (raw.len != 80 or std.mem.allEqual(u8, raw[0..32], 0))
            return error.InvalidGroupStateSnapshot;
        const cut = std.mem.readInt(u64, raw[32..40], .little);
        const count = std.mem.readInt(u64, raw[40..48], .little);
        if (cut == 0 or count >= cut) return error.InvalidGroupStateSnapshot;
        return .{ .plan = raw[0..32].*, .cut = cut, .count = count, .digest = raw[48..80].* };
    }
};

pub const Stream = struct {
    hash: Sha256,
    last: ?u128 = null,
    count: u64 = 0,

    pub fn init() Stream {
        var hash = Sha256.init(.{});
        hash.update("Antfly Raft return receipt snapshot v1");
        return .{ .hash = hash };
    }

    pub fn add(self: *Stream, cut: u64, key: []const u8, record: []const u8) !void {
        if (key.len != @sizeOf(Key) or !std.mem.startsWith(u8, key, receipt_prefix) or
            record.len < receipt_header_len)
            return error.InvalidGroupStateSnapshot;
        const id = std.mem.readInt(u128, key[receipt_prefix.len..][0..16], .big);
        if (self.last) |last| if (id <= last) return error.InvalidGroupStateSnapshot;
        const index = std.mem.readInt(u64, record[0..8], .little);
        if (index == 0 or index >= cut) return error.InvalidGroupStateSnapshot;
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

    pub fn validate(self: Stream, manifest: Manifest) !void {
        if (self.count != manifest.count or !std.mem.eql(u8, &self.finish(), &manifest.digest))
            return error.InvalidGroupStateSnapshot;
    }
};
