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

//! Semantic defaults for an independently validated isolated batch control.
//! This predicate grants no control authority and never classifies row effects.
const std = @import("std");

pub fn isolatedFieldMatchesDefault(comptime field_name: []const u8, value: anytype, expected: @TypeOf(value)) bool {
    if (comptime std.mem.eql(u8, field_name, "document_version_scheme")) {
        // Local ingress and untagged replay are neutral for a control with no
        // document effects. A revision envelope remains an explicit nondefault.
        return switch (value) {
            .legacy, .admit_current => true,
            .revision_v1 => false,
        };
    }
    // std.meta.eql compares slice pointers. An empty slice decoded from the
    // wire or laid out by another build mode is still the empty default.
    const info = @typeInfo(@TypeOf(value));
    if (comptime info == .pointer and info.pointer.size == .slice) {
        if (value.len == 0 and expected.len == 0) return true;
    }
    return std.meta.eql(value, expected);
}

test "isolated control fields treat every empty slice as its default" {
    const Request = struct { writes: []const u32 = &.{}, version: u8 = 0 };
    const defaults: Request = .{};
    var storage = [_]u32{ 1, 2 };
    const empty: []const u32 = storage[0..0];
    try std.testing.expect(empty.ptr != defaults.writes.ptr);
    try std.testing.expect(isolatedFieldMatchesDefault("writes", empty, defaults.writes));
    try std.testing.expect(!isolatedFieldMatchesDefault("writes", @as([]const u32, storage[0..1]), defaults.writes));
    try std.testing.expect(!isolatedFieldMatchesDefault("version", @as(u8, 1), defaults.version));
}
