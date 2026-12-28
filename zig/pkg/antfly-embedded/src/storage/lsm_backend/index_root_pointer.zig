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

//! Shared identity and payload checks for publication, reopen and offline audit.
const std = @import("std");
pub const frame = @import("wal_checkpoint.zig");
pub const filename = ".antfly-active-index-root";
pub const magic_v1 = "antfly-active-index-root-v1\n";
pub const magic_v2 = "antfly-active-index-root-v2\n";
pub const repair_shadow_root_prefix = ".repair-shadow-";
pub const max_bytes = 4096;
pub const domain = "antfly/directory/active-index-root/v1";
pub const Pointer = struct { relative: []u8, native_v2: bool };

pub fn parse(alloc: std.mem.Allocator, name: []const u8, raw: []const u8) !Pointer {
    if (raw.len > max_bytes or name.len == 0) return error.InvalidIndexRootPointer;
    const is_v2 = std.mem.startsWith(u8, raw, magic_v2);
    const magic = if (is_v2)
        magic_v2
    else if (std.mem.startsWith(u8, raw, magic_v1))
        magic_v1
    else
        return error.InvalidIndexRootPointer;
    const trimmed = std.mem.trim(u8, raw[magic.len..], "\r\n");
    if (!validRelativeRepairIndexRoot(name, trimmed)) return error.InvalidIndexRootPointer;
    return .{ .relative = try alloc.dupe(u8, trimmed), .native_v2 = is_v2 };
}

pub fn validRelativeRepairIndexRoot(index_name: []const u8, relative_path: []const u8) bool {
    if (relative_path.len == 0) return false;
    if (std.fs.path.isAbsolute(relative_path)) return false;

    var iter = std.mem.splitScalar(u8, relative_path, '/');
    const root = iter.next() orelse return false;
    const indexes = iter.next() orelse return false;
    const name = iter.next() orelse return false;
    return iter.next() == null and std.mem.eql(u8, name, index_name) and validRepairIndexComponents(root, indexes, name);
}

/// The pointer carries a portable relative path. The generation writer and
/// reader extract the same three components from a native storage path.
pub fn validRepairIndexComponents(root: []const u8, indexes: []const u8, name: []const u8) bool {
    return root.len > repair_shadow_root_prefix.len and std.mem.startsWith(u8, root, repair_shadow_root_prefix) and
        std.mem.eql(u8, indexes, "indexes") and name.len != 0 and
        !std.mem.eql(u8, name, ".") and !std.mem.eql(u8, name, "..");
}
