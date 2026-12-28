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
const Keys = @This();
const Buffer = std.ArrayListUnmanaged(u8);
const internal = @import("../../internal_keys.zig");
const Parent = struct { offset: usize, first: usize };

allocator: std.mem.Allocator,
previous: Buffer = .empty,
seen: Buffer = .empty,
document: Buffer = .empty,
has_seen: bool = false,
parents: std.ArrayListUnmanaged(Parent) = .empty,
identities: Buffer = .empty,

pub fn deinit(self: *Keys) void {
    self.previous.deinit(self.allocator);
    self.seen.deinit(self.allocator);
    self.document.deinit(self.allocator);
    self.parents.deinit(self.allocator);
    self.identities.deinit(self.allocator);
}

/// The scan may advance past metadata after its last indexed document.
/// Reserve both destinations before changing either cursor. Growth failure
/// leaves prior progress readable and owned by the same buffers.
pub fn remember(self: *Keys, key: []const u8, mapped: bool) !void {
    try self.seen.ensureTotalCapacity(self.allocator, key.len);
    if (mapped) try self.document.ensureTotalCapacity(self.allocator, key.len);
    self.seen.clearRetainingCapacity();
    self.seen.appendSliceAssumeCapacity(key);
    if (mapped) {
        self.document.clearRetainingCapacity();
        self.document.appendSliceAssumeCapacity(key);
    }
    self.has_seen = true;
}

/// Every member shares its source document's ordinal. Physical scans are
/// already grouped and sorted by the escaped parent component, so build a
/// single ordered lookup per distinct parent without decoding or sorting.
pub fn noteParent(self: *Keys, physical: []const u8, first: usize) !void {
    const end = (internal.findComponentTerminator(physical, 1) orelse return error.InvalidInternalUserKey) + 2;
    const encoded = physical[1..end];
    if (self.parents.getLastOrNull()) |previous| {
        if (std.mem.eql(u8, self.identities.items[previous.offset + 2 ..], encoded)) return;
    }
    try self.parents.ensureUnusedCapacity(self.allocator, 1);
    try self.identities.ensureUnusedCapacity(self.allocator, 2 + encoded.len);
    self.parents.appendAssumeCapacity(.{ .offset = self.identities.items.len, .first = first });
    self.identities.appendSliceAssumeCapacity(&.{ internal.identity_namespace, internal.identity_doc_to_ordinal_kind });
    self.identities.appendSliceAssumeCapacity(encoded);
}

/// Release backend scratch with the page even during a long pinned repair.
pub fn assignOrdinals(self: *Keys, txn: *@import("../../docstore.zig").DocStore.Txn, docs: []@import("../document_mapper.zig").MapperDoc) !void {
    const groups = self.parents.items;
    if (groups.len == 0) return;
    var reads = try @import("../document_read_scratch.zig").Scratch.init(self.allocator, groups.len);
    defer reads.deinit();
    for (groups, reads.keys, 0..) |group, *key, i| {
        const end = if (i + 1 < groups.len) groups[i + 1].offset else self.identities.items.len;
        key.* = self.identities.items[group.offset..end];
    }
    var read = try txn.openReadScope(self.allocator);
    defer read.close();
    try read.getManySorted(reads.keys, reads.values);
    for (groups, reads.values, 0..) |group, result, i| {
        const raw = result orelse continue;
        if (raw.len != @sizeOf(u32)) return error.InvalidDocIdentity;
        const ordinal = std.mem.readInt(u32, raw[0..4], .big);
        const end = if (i + 1 < groups.len) groups[i + 1].first else docs.len;
        for (docs[group.first..end]) |*doc| doc.doc_ordinal = ordinal;
    }
}

/// Keep the exclusive lower bound stable until the next scan returns.
/// The checkpoint key remains valid through the following batch flush.
pub fn advance(self: *Keys) ?[]const u8 {
    self.parents.clearRetainingCapacity();
    self.identities.clearRetainingCapacity();
    if (!self.has_seen) return null;
    std.mem.swap(Buffer, &self.previous, &self.seen);
    self.has_seen = false;
    return self.previous.items;
}
