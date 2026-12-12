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

//! Join an HTTP base URI and endpoint path without duplicating the separator.
const std = @import("std");

pub fn join(alloc: std.mem.Allocator, base: []const u8, path: []const u8) ![]u8 {
    const total_len, const trimmed_base, const needs_separator = joinParts(base, path);
    const joined = try alloc.alloc(u8, total_len);
    errdefer alloc.free(joined);
    writeJoined(joined, trimmed_base, path, needs_separator);
    return joined;
}

pub fn joinInto(buf: []u8, base: []const u8, path: []const u8) error{NoSpace}![]u8 {
    const total_len, const trimmed_base, const needs_separator = joinParts(base, path);
    if (total_len > buf.len) return error.NoSpace;
    writeJoined(buf[0..total_len], trimmed_base, path, needs_separator);
    return buf[0..total_len];
}

fn joinParts(base: []const u8, path: []const u8) struct { usize, []const u8, bool } {
    const trimmed_base = if (std.mem.endsWith(u8, base, "/") and std.mem.startsWith(u8, path, "/"))
        base[0 .. base.len - 1]
    else
        base;
    const needs_separator = !std.mem.endsWith(u8, trimmed_base, "/") and !std.mem.startsWith(u8, path, "/");
    const total_len = trimmed_base.len + @intFromBool(needs_separator) + path.len;
    return .{ total_len, trimmed_base, needs_separator };
}

fn writeJoined(joined: []u8, trimmed_base: []const u8, path: []const u8, needs_separator: bool) void {
    @memcpy(joined[0..trimmed_base.len], trimmed_base);
    var offset = trimmed_base.len;
    if (needs_separator) {
        joined[offset] = '/';
        offset += 1;
    }
    @memcpy(joined[offset .. offset + path.len], path);
}
