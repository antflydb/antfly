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

//! Primitive fields use compact type IDs. Only complex values need typed
//! adapters. All records share the same lookup loop.
const std = @import("std");
const Parser = @import("simd_typed.zig").Parser;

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

    pub fn of(comptime T: type) ?Kind {
        inline for (std.meta.tags(Kind)) |k| if (T == k.Type()) return k;
        return null;
    }
};

pub const Reader = *const fn (*Parser, ?[*]u8) std.json.ParseError(std.json.Scanner)!void;

pub const Field = struct {
    name: []const u8,
    offset: u32,
    // Keep the tag next to the offset to fit each descriptor in 32 bytes.
    payload: union { nested: *const Layout, adapter: ?Reader },
    nested: bool,
    kind: Kind,
    optional: bool,
    reject_null: bool,
};

pub const Layout = struct {
    fields: []const Field,
    slots: []const u8,
    required: u64,
    // The compiler constructs the typed defaults once, including optional
    // tags and pointers. Required slots remain undefined until read and the
    // required mask prevents returning an incomplete record.
    initial: ?[*]const u8,
    size: usize,
    // Let Zig establish the optional payload address and tag for each type.
    set_optional: *const fn ([*]u8, bool) ?[*]u8,

    // A cheap initial bucket followed by exact matching and linear probing.
    // At least half of the slots are empty, including for colliding schemas.
    pub fn bucket(name: []const u8, mask: usize) usize {
        if (name.len == 0) return 0;
        return (name.len *% 31 +% @as(usize, name[0]) *% 7 +% name[name.len - 1]) & mask;
    }

    pub fn find(self: *const Layout, name: []const u8) ?u6 {
        return findField(u6, self.fields, self.slots, name);
    }

    pub inline fn findField(comptime Index: type, fields: anytype, slots: []const u8, name: []const u8) ?Index {
        const mask = slots.len - 1;
        var i = bucket(name, mask);
        while (slots[i] != 0) : (i = (i + 1) & mask) {
            const index: Index = @intCast(slots[i] - 1);
            if (std.mem.eql(u8, name, fields[index].name)) return index;
        }
        return null;
    }
};

pub fn collection(comptime T: type) bool {
    return switch (@typeInfo(T)) {
        .array => |a| a.sentinel() == null and (supports(a.child) or collection(a.child)),
        .pointer => |p| p.size == .slice and (T == []p.child or T == []const p.child) and (supports(p.child) or collection(p.child)),
        .optional => |o| supports(o.child) or collection(o.child),
        else => false,
    };
}

pub fn supports(comptime T: type) bool {
    return comptime eligible(T, false);
}

// Preserve the original primitive-only benchmark population.
pub fn flat(comptime T: type) bool {
    return comptime eligible(T, true);
}

// Codegen emits plain structs when wire names match and there are no
// extra nullability constraints. Never bypass a custom parser on those.
pub fn metadata(comptime T: type) [@typeInfo(T).@"struct".field_names.len]struct { []const u8, []const u8, bool } {
    const names = @typeInfo(T).@"struct".field_names;
    var result: [names.len]struct { []const u8, []const u8, bool } = undefined;
    for (names, 0..) |name, i| {
        result[i] = if (@hasDecl(T, "openApiFieldMetadata")) .{ T.openApiFieldMetadata[i][0], T.openApiFieldMetadata[i][1], T.openApiFieldMetadata[i][2] } else .{ name, name, false };
    }
    return result;
}

fn eligible(comptime T: type, comptime primitive_only: bool) bool {
    @setEvalBranchQuota(100_000);
    if (@typeInfo(T) != .@"struct" or std.meta.hasFn(T, "jsonParseFromSliceLeaky")) return false;
    const info = @typeInfo(T).@"struct";
    if (@hasDecl(T, "openApiFieldMetadata")) {
        if (info.field_names.len != T.openApiFieldMetadata.len) return false;
    } else if (primitive_only or std.meta.hasFn(T, "jsonParse")) return false;
    if (@sizeOf(T) == 0 or info.layout != .auto or info.is_tuple or info.field_names.len == 0 or info.field_names.len > 64 or @sizeOf(T) > std.math.maxInt(u32)) return false;
    inline for (info.field_names, info.field_types, info.field_attrs, metadata(T)) |name, F, attrs, meta| {
        if (attrs.@"comptime" or !std.mem.eql(u8, name, meta[1]) or @offsetOf(T, name) % @alignOf(F) != 0 or @alignOf(T) < @alignOf(F)) return false;
        if (!primitive_only) continue;
        const optional = @typeInfo(F) == .optional;
        if (Kind.of(if (optional) @typeInfo(F).optional.child else F) == null) return false;
        if (attrs.defaultValue(F)) |default| {
            if (!optional or default != null) return false;
        }
    }
    return true;
}

fn adapter(comptime F: type) Reader {
    return struct {
        fn read(parser: *Parser, address: ?[*]u8) std.json.ParseError(std.json.Scanner)!void {
            // Share the child decoder between nullable and required fields.
            const value: F = if (@typeInfo(F) == .optional)
                (if (parser.consumeNull()) null else try parser.readNested(@typeInfo(F).optional.child))
            else
                try parser.readNested(F);
            if (@sizeOf(F) == 0) return;
            if (address) |ptr| {
                const field: *F = @ptrCast(@alignCast(ptr));
                field.* = value;
            }
        }
    }.read;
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
        var defaults: T = undefined;
        for (info.field_names, info.field_types, info.field_attrs, metadata(T), 0..) |name, F, attrs, meta, i| {
            const optional = @typeInfo(F) == .optional;
            const kind = Kind.of(if (optional) @typeInfo(F).optional.child else F);
            if (attrs.defaultValue(F)) |value| @field(defaults, name) = value;
            const Child = if (optional) @typeInfo(F).optional.child else F;
            const nested = supports(Child);
            fields[i] = .{
                .name = meta[0],
                .offset = @offsetOf(T, name),
                .kind = kind orelse .boolean,
                .nested = nested,
                .payload = if (nested)
                    .{ .nested = get(Child) }
                else
                    .{ .adapter = if (kind == null) adapter(F) else null },
                .optional = optional,
                .reject_null = meta[2],
            };
            if (attrs.default_value_ptr == null) required |= @as(u64, 1) << @intCast(i);
            var slot = Layout.bucket(meta[0], capacity - 1);
            while (slots[slot] != 0) slot = (slot + 1) & (capacity - 1);
            slots[slot] = i + 1;
        }
        const table = slots;
        const values = fields;
        const initial = defaults;
        const result = Layout{
            .initial = if (@popCount(required) == n) null else @ptrCast(&initial),
            .fields = &values,
            .slots = &table,
            .required = required,
            .size = @sizeOf(T),
            .set_optional = struct {
                fn set(address: [*]u8, present: bool) ?[*]u8 {
                    const ptr: *?T = @ptrCast(@alignCast(address));
                    if (!present) {
                        ptr.* = null;
                        return null;
                    }
                    ptr.* = @as(T, undefined);
                    return @ptrCast(&ptr.*.?);
                }
            }.set,
        };
        break :blk &result;
    };
}
