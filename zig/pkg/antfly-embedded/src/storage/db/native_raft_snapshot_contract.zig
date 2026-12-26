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

//! Pure frozen-image provenance shared by the native writer and restore
//! producer. No DB implementation, file owner, key, or publication authority.
const std = @import("std");
const schema_contract = @import("relational/schema_change/schema_owner_contract.zig");
pub const Origin = @import("native_backup_origin.zig").Origin;
pub const InstalledOrigin = @import("native_backup_origin.zig").Installation;
pub const header_size = 80;
pub const through_index_offset = 40;
pub const frozen_header_bytes = 104;
pub const frozen_magic = "NRSP3\x00\x00\x00";
pub const managed_magic = "NRSP4\x00\x00\x00";
const frozen = @import("relational/rows/frozen_contract.zig");

pub const ManagedCutKeys = struct {
    primary: @import("../../common/directory_key.zig").Managed,
    frozen: ?@import("../../common/directory_key.zig").Managed = null,
    change_journal: ?@import("../../common/directory_key.zig").Managed = null,
};

pub const Identity = struct {
    group_id: u64,
    namespace: [24]u8,
    through_index: u64,
    native_term: u64,
    native_index: u64,
    origin: ?Origin = null,
    schema_header: ?schema_contract.Header = null,
    frozen_base: ?frozen.Binding = null,

    pub fn nativeJsonSkipField(self: Identity, comptime name: []const u8) bool {
        return std.mem.eql(u8, name, "frozen_base") and self.frozen_base == null;
    }

    pub fn jsonStringify(self: Identity, writer: anytype) @TypeOf(writer.*).Error!void {
        try @import("relational/integrity/json.zig").write(self, writer);
    }

    pub fn validate(self: Identity) !void {
        if (self.group_id == 0 or self.native_index > self.through_index or
            (self.native_index == 0) != (self.native_term == 0)) return error.InvalidSnapshot;
        if (self.frozen_base) |base| {
            try base.validate();
            if (self.origin == null or base.namespace.shard_id != self.group_id or
                !std.mem.eql(u8, &@import("online_source_contract.zig").namespaceBytes(base.namespace), &self.namespace))
                return error.InvalidSnapshot;
        }
        if (self.origin) |origin| {
            try origin.requireRaftTransfer(self.namespace, self.through_index);
            if ((if (origin.applied) |cut| cut.index else 0) != self.native_index or
                (if (origin.applied) |cut| cut.term else 0) != self.native_term) return error.InvalidSnapshot;
            if ((self.schema_header != null) != (origin.schema_header != null)) return error.InvalidSnapshot;
            if (self.schema_header) |header| {
                try header.validate();
                if (header.binding.authority != .raft or header.updated != .raft or
                    header.binding.fence.owner_group_id != self.group_id or
                    !std.mem.eql(u8, &@import("online_source_contract.zig").namespaceBytes(header.binding.fence.namespace), &self.namespace) or
                    header.updated.raft.index > self.native_index or header.updated.raft.term > self.native_term) return error.InvalidSnapshot;
                var buffer: [schema_contract.max_header + 44]u8 = undefined;
                var fixed = std.heap.FixedBufferAllocator.init(&buffer);
                if (!std.mem.eql(u8, &schema_contract.hash(try header.encode(fixed.allocator())), &origin.schema_header.?)) return error.InvalidSnapshot;
            }
        } else if (self.schema_header != null) return error.InvalidSnapshot;
    }
};

pub const max_identity_prefix = header_size + Origin.encoded_len + 4 + schema_contract.max_header + 44 + frozen_header_bytes;

/// Size of the bounded identity prefix, checked against the declared total
/// before reading the optional source schema or frozen-cut binding.
pub fn identityPrefixSize(header: *const [header_size]u8, total: u64) !usize {
    const extension = std.mem.readInt(u64, header[72..80], .little);
    if (total < header_size + 32 or extension > max_identity_prefix - header_size or extension > total - header_size - 32)
        return error.InvalidSnapshot;
    return header_size + @as(usize, @intCast(extension));
}

pub fn decodeIdentity(raw: []const u8) !Identity {
    if (raw.len < header_size) return error.InvalidSnapshot;
    const size = try identityPrefixSize(raw[0..header_size], raw.len);
    return identityPrefix(raw[0..size], raw.len);
}

pub fn identityPrefix(raw: []const u8, total: u64) !Identity {
    if (raw.len < header_size or raw.len != try identityPrefixSize(raw[0..header_size], total)) return error.InvalidSnapshot;
    const v3 = std.mem.eql(u8, raw[0..8], frozen_magic);
    const v2 = std.mem.eql(u8, raw[0..8], "NRSP2\x00\x00\x00");
    const v4 = std.mem.eql(u8, raw[0..8], managed_magic);
    const origin_size = std.mem.readInt(u64, raw[72..80], .little);
    var schema_header: ?schema_contract.Header = null;
    var has_archive = v3;
    const origin: ?Origin = if (v2 or v3 or (v4 and origin_size != 0)) blk: {
        if (origin_size < Origin.encoded_len + 4) return error.InvalidSnapshot;
        const length = std.mem.readInt(u32, raw[header_size + Origin.encoded_len ..][0..4], .little);
        const normal_size = Origin.encoded_len + 4 + @as(u64, length);
        if (v4) has_archive = origin_size == normal_size + frozen_header_bytes;
        if (origin_size != normal_size + @as(u64, if (has_archive) frozen_header_bytes else 0)) return error.InvalidSnapshot;
        if (length != 0) schema_header = schema_contract.Header.decode(raw[header_size + Origin.encoded_len + 4 ..][0..length]) catch return error.InvalidSnapshot;
        break :blk Origin.decode(raw[header_size..][0..Origin.encoded_len]) catch return error.InvalidSnapshot;
    } else blk: {
        if ((!v4 and !std.mem.eql(u8, raw[0..8], "NRSP1\x00\x00\x00")) or origin_size != 0) return error.InvalidSnapshot;
        break :blk null;
    };
    const archive_binding: ?frozen.Binding = if (has_archive) blk: {
        const base = raw[header_size + @as(usize, @intCast(origin_size)) - frozen_header_bytes ..][0..frozen_header_bytes];
        break :blk .{
            .scope = base[0..32].*,
            .population = base[32..64].*,
            .content = base[64..96].*,
            .rows = std.mem.readInt(u64, base[96..104], .little),
            .namespace = .{
                .table_id = std.mem.readInt(u64, raw[16..24], .big),
                .shard_id = std.mem.readInt(u64, raw[24..32], .big),
                .range_id = std.mem.readInt(u64, raw[32..40], .big),
            },
        };
    } else null;
    const value: Identity = .{
        .group_id = std.mem.readInt(u64, raw[8..16], .little),
        .namespace = raw[16..40].*,
        .through_index = std.mem.readInt(u64, raw[40..48], .little),
        .native_term = std.mem.readInt(u64, raw[48..56], .little),
        .native_index = std.mem.readInt(u64, raw[56..64], .little),
        .origin = origin,
        .schema_header = schema_header,
        .frozen_base = archive_binding,
    };
    try value.validate();
    return value;
}

/// Actual completed native stream, not evidence that an outer artifact was
/// durably published. A producer must join that separate lifecycle decision.
pub const StreamReceipt = struct { identity: Identity, footer_digest: [32]u8 };

/// Application metadata copied from the actual writer, never a durability
/// decision. The enclosing payload envelope binds it to the complete payload;
/// a grant producer must additionally join the committed replica checkpoint.
pub const MaterializationWitness = struct {
    kind: enum { native_replica_stream } = .native_replica_stream,
    version: u8 = 1,
    native_offset: u64,
    native_size: u64,
    stream: StreamReceipt,

    pub fn validate(self: @This(), payload_size: u64) !void {
        if (self.version != 1 or self.native_offset > payload_size or self.native_size < header_size + 32 or
            self.native_size != payload_size - self.native_offset or self.stream.identity.origin == null or
            std.mem.allEqual(u8, &self.stream.footer_digest, 0)) return error.InvalidSnapshot;
        try self.stream.identity.validate();
    }

    pub fn requireFor(self: @This(), group_id: u64, index: u64, term: u64, payload_size: u64) !void {
        try self.validate(payload_size);
        if (group_id != self.stream.identity.group_id or index == 0 or term == 0 or
            index != self.stream.identity.through_index or self.stream.identity.native_term > term) return error.InvalidSnapshot;
    }
};
