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
const request_identity = @import("../../replication/request_identity.zig");
const Sha256 = std.crypto.hash.sha2.Sha256;

pub const manifest_key = "\x00\x00__metadata__:raft_return_manifest_v1";
pub const receipt_prefix = "\x00\x00__metadata__:raft_return_receipt_v1:";
const header_len = 8 + 32;
const outcome_end = header_len + 4;
pub const max_record_len = outcome_end + @sizeOf(request_identity.Digest);

pub const Match = @import("../../storage/data_raft_projection_wire.zig").ReturnReceiptMatch;

pub const Record = struct {
    index: u64,
    value: u256,
    outcome: [4]u8,
    request_digest: ?request_identity.Digest = null,

    pub fn encode(self: Record, raw: *[max_record_len]u8) []const u8 {
        std.mem.writeInt(u64, raw[0..8], self.index, .little);
        std.mem.writeInt(u256, raw[8..header_len], self.value, .big);
        raw[header_len..outcome_end].* = self.outcome;
        if (self.request_digest) |fingerprint| {
            raw[outcome_end..].* = fingerprint;
            return raw;
        }
        return raw[0..outcome_end];
    }

    pub fn decode(raw: []const u8) !Record {
        if (raw.len != outcome_end and raw.len != max_record_len) return error.InvalidGroupStateSnapshot;
        return .{
            .index = std.mem.readInt(u64, raw[0..8], .little),
            .value = std.mem.readInt(u256, raw[8..header_len], .big),
            .outcome = raw[header_len..outcome_end].*,
            .request_digest = if (raw.len == max_record_len) raw[outcome_end..][0..@sizeOf(request_identity.Digest)].* else null,
        };
    }

    pub fn matches(self: Record, match: Match) bool {
        return switch (match) {
            .encoded => |value| self.value == value,
            .logical => |wanted| if (self.request_digest) |fingerprint| std.mem.eql(u8, &fingerprint, &wanted) else false,
        };
    }
};
pub const Key = [receipt_prefix.len + 16]u8;

pub fn keyFor(request: u128) Key {
    var key: Key = undefined;
    key[0..receipt_prefix.len].* = receipt_prefix.*;
    std.mem.writeInt(u128, key[receipt_prefix.len..], request, .big);
    return key;
}

// Fresh Raft results extend the returned history without changing the signed
// QuePaxa manifest or its immutable receipt digest.
pub const raft_receipt_prefix = "\x00\x00__metadata__:raft_return_local_receipt_v1:";
pub const RaftKey = [raft_receipt_prefix.len + 16]u8;

pub fn raftKeyFor(request: u128) RaftKey {
    var key: RaftKey = undefined;
    key[0..raft_receipt_prefix.len].* = raft_receipt_prefix.*;
    std.mem.writeInt(u128, key[raft_receipt_prefix.len..], request, .big);
    return key;
}

pub fn decodeRaftRecord(key: []const u8, value: []const u8, cut: u64, through: u64) !Record {
    if (key.len != @sizeOf(RaftKey) or !std.mem.startsWith(u8, key, raft_receipt_prefix)) return error.InvalidGroupStateSnapshot;
    if (std.mem.readInt(u128, key[raft_receipt_prefix.len..][0..16], .big) == 0) return error.InvalidGroupStateSnapshot;
    const record = try Record.decode(value);
    if (record.index <= cut or record.index > through or record.request_digest == null)
        return error.InvalidGroupStateSnapshot;
    return record;
}

pub const NativeFloor = struct {
    namespace: [24]u8,
    index: u64,
    term: u64,

    pub fn require(self: NativeFloor, namespace: [24]u8, index: u64, term: u64) !void {
        if (!std.mem.eql(u8, &self.namespace, &namespace)) return error.ConflictingHandoff;
        if (index < self.index or term < self.term or
            (index == self.index and term != self.term)) return error.IncompleteHandoff;
    }
};

/// The origin manifest is immutable. A later snapshot may discard command
/// terms but keeps the successful request receipts. In that case the last
/// such index is still a lower bound on the installed primary.
pub const NativeRequirement = struct {
    floor: NativeFloor,
    last_success_index: u64,

    pub fn require(self: NativeRequirement, namespace: [24]u8, index: u64, term: u64) !void {
        try self.floor.require(namespace, index, term);
        if (index < self.last_success_index or (index != 0 and term == 0)) return error.IncompleteHandoff;
    }
};

pub const Manifest = struct {
    plan: [32]u8,
    cut: u64,
    count: u64,
    digest: [32]u8,
    identified: bool = false,
    native_floor: ?NativeFloor = null,

    const identified_len = 81;
    pub const max_encoded_len = 122;

    pub fn encode(self: Manifest, raw: *[max_encoded_len]u8) []const u8 {
        raw[0..32].* = self.plan;
        std.mem.writeInt(u64, raw[32..40], self.cut, .little);
        std.mem.writeInt(u64, raw[40..48], self.count, .little);
        raw[48..80].* = self.digest;
        if (self.native_floor) |floor| {
            raw[80] = 3;
            raw[81] = @intFromBool(self.identified);
            raw[82..106].* = floor.namespace;
            std.mem.writeInt(u64, raw[106..114], floor.index, .little);
            std.mem.writeInt(u64, raw[114..122], floor.term, .little);
            return raw;
        }
        // A v1-only reader must refuse an identified receipt set at startup.
        if (self.identified) {
            raw[80] = 2;
            return raw[0..identified_len];
        }
        return raw[0..80];
    }

    pub fn decode(raw: []const u8) !Manifest {
        const native = raw.len == max_encoded_len and raw[80] == 3 and raw[81] <= 1;
        const identified = if (native) raw[81] == 1 else raw.len == identified_len and raw[80] == 2;
        if ((raw.len != 80 and !native and !identified) or std.mem.allEqual(u8, raw[0..32], 0))
            return error.InvalidGroupStateSnapshot;
        const cut = std.mem.readInt(u64, raw[32..40], .little);
        const count = std.mem.readInt(u64, raw[40..48], .little);
        if (cut == 0 or count >= cut) return error.InvalidGroupStateSnapshot;
        const floor: ?NativeFloor = if (native) .{
            .namespace = raw[82..106].*,
            .index = std.mem.readInt(u64, raw[106..114], .little),
            .term = std.mem.readInt(u64, raw[114..122], .little),
        } else null;
        if (floor) |value| {
            if (value.index >= cut or (value.index == 0) != (value.term == 0) or
                std.mem.allEqual(u8, &value.namespace, 0)) return error.InvalidGroupStateSnapshot;
        }
        return .{ .plan = raw[0..32].*, .cut = cut, .count = count, .digest = raw[48..80].*, .identified = identified, .native_floor = floor };
    }
};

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
        const decoded = try Record.decode(record);
        if (decoded.index == 0 or decoded.index >= cut) return error.InvalidGroupStateSnapshot;
        self.identified = self.identified or decoded.request_digest != null;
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
        if (self.count != manifest.count or self.identified != manifest.identified or
            !std.mem.eql(u8, &self.finish(), &manifest.digest))
            return error.InvalidGroupStateSnapshot;
    }
};
