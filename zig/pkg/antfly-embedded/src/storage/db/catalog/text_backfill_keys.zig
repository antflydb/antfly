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

allocator: std.mem.Allocator,
previous: Buffer = .empty,
seen: Buffer = .empty,
document: Buffer = .empty,
has_seen: bool = false,

pub fn deinit(self: *Keys) void {
    self.previous.deinit(self.allocator);
    self.seen.deinit(self.allocator);
    self.document.deinit(self.allocator);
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

/// Keep the exclusive lower bound stable until the next scan returns.
/// The checkpoint key remains valid through the following batch flush.
pub fn advance(self: *Keys) ?[]const u8 {
    if (!self.has_seen) return null;
    std.mem.swap(Buffer, &self.previous, &self.seen);
    self.has_seen = false;
    return self.previous.items;
}
