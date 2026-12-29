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

//! Compile generated OpenAPI metadata to data only. The parser never needs
//! to know the record type, retain field callbacks or compare Zig type names.
const std = @import("std");

pub const Kind = enum(u8) {
    boolean,
    signed,
    unsigned,
    small_signed,
    small_unsigned,
    real,
    small_real,
    text,
    strings,

    pub fn Type(comptime self: Kind) type {
        return switch (self) {
            .boolean => bool,
            .signed => i64,
            .unsigned => u64,
            .small_signed => i32,
            .small_unsigned => u32,
            .real => f64,
            .small_real => f32,
            .text => []const u8,
            .strings => []const []const u8,
        };
    }

    fn of(comptime T: type) ?Kind {
        inline for (std.meta.tags(Kind)) |k| if (T == k.Type()) return k;
        return null;
    }
};

pub const Field = struct {
    name: []const u8,
    offset: u32,
    kind: Kind,
    optional: bool,
    reject_null: bool,
};

pub const Layout = struct {
    fields: []const Field,
    slots: []const u8,
    required: u64,

    // A cheap initial bucket followed by exact matching and linear probing.
    // At least half of the slots are empty, including for colliding schemas.
    fn bucket(name: []const u8, mask: usize) usize {
        if (name.len == 0) return 0;
        return (name.len *% 31 +% @as(usize, name[0]) *% 7 +% name[name.len - 1]) & mask;
    }

    pub fn find(self: *const Layout, name: []const u8) ?u6 {
        const mask = self.slots.len - 1;
        var i = bucket(name, mask);
        while (self.slots[i] != 0) : (i = (i + 1) & mask) {
            const index: u6 = @intCast(self.slots[i] - 1);
            if (std.mem.eql(u8, name, self.fields[index].name)) return index;
        }
        return null;
    }
};

pub fn supports(comptime T: type) bool {
    return comptime eligible(T);
}

fn eligible(comptime T: type) bool {
    @setEvalBranchQuota(100_000);
    if (@typeInfo(T) != .@"struct" or !@hasDecl(T, "openApiFieldMetadata") or std.meta.hasFn(T, "jsonParseFromSliceLeaky")) return false;
    const info = @typeInfo(T).@"struct";
    if (info.layout != .auto or info.is_tuple or info.field_names.len == 0 or info.field_names.len > 64 or info.field_names.len != T.openApiFieldMetadata.len or @sizeOf(T) > std.math.maxInt(u32)) return false;
    inline for (info.field_names, info.field_types, info.field_attrs, T.openApiFieldMetadata) |name, F, attrs, meta| {
        if (attrs.@"comptime" or !std.mem.eql(u8, name, meta[1]) or @offsetOf(T, name) % @alignOf(F) != 0 or @alignOf(T) < @alignOf(F)) return false;
        const optional = @typeInfo(F) == .optional;
        if (Kind.of(if (optional) @typeInfo(F).optional.child else F) == null) return false;
        if (attrs.defaultValue(F)) |default| {
            if (!optional or default != null) return false;
        }
    }
    return true;
}

pub fn get(comptime T: type) *const Layout {
    return comptime blk: {
        @setEvalBranchQuota(100_000);
        if (!supports(T)) @compileError("unsupported OpenAPI record: " ++ @typeName(T));
        const info = @typeInfo(T).@"struct";
        const n = info.field_names.len;
        const capacity = std.math.ceilPowerOfTwoAssert(usize, n * 2);
        var fields: [n]Field = undefined;
        var slots: [capacity]u8 = @splat(0);
        var required: u64 = 0;
        for (info.field_names, info.field_types, info.field_attrs, T.openApiFieldMetadata, 0..) |name, F, attrs, meta, i| {
            const optional = @typeInfo(F) == .optional;
            fields[i] = .{ .name = meta[0], .offset = @offsetOf(T, name), .kind = Kind.of(if (optional) @typeInfo(F).optional.child else F).?, .optional = optional, .reject_null = meta[2] };
            if (attrs.default_value_ptr == null) required |= @as(u64, 1) << @intCast(i);
            var slot = Layout.bucket(meta[0], capacity - 1);
            while (slots[slot] != 0) slot = (slot + 1) & (capacity - 1);
            slots[slot] = i + 1;
        }
        const table = slots;
        const values = fields;
        const result = Layout{ .fields = &values, .slots = &table, .required = required };
        break :blk &result;
    };
}
