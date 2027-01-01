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

/// Preserve the JSON wire format and field order for pinned text reads.
pub fn encode(a: std.mem.Allocator, field: []const u8) error{OutOfMemory}![]u8 {
    const prefix = "{\"type\":\"full_text\",\"field\":";
    var out = try std.Io.Writer.Allocating.initCapacity(a, prefix.len + 3 + field.len);
    defer out.deinit();
    out.writer.writeAll(prefix) catch return error.OutOfMemory;
    std.json.Stringify.encodeJsonString(field, .{}, &out.writer) catch return error.OutOfMemory;
    out.writer.writeByte('}') catch return error.OutOfMemory;
    return out.toOwnedSlice();
}

test "full text projection is byte compatible with the JSON contract" {
    const a = std.testing.allocator;
    for ([_][]const u8{ "", "body", "é\t\\\"\x00\n", &@as([512]u8, @splat(120)) }) |field| {
        const old = try std.json.Stringify.valueAlloc(a, .{ .type = "full_text", .field = field }, .{});
        defer a.free(old);
        const result = try encode(a, field);
        defer a.free(result);
        try std.testing.expectEqualStrings(old, result);
    }
}
