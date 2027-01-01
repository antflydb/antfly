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

//! Compare separate generic instantiations with the shared Debug paths.
const std = @import("std");
const baseline = @import("options").baseline;
const rounds = if (@import("builtin").mode == .debug) 256 else 4096;

fn cache(comptime T: type, a: std.mem.Allocator, keys: *const [128][8]u8) !u64 {
    const Map = if (baseline) std.StringHashMapUnmanaged(*T) else @import("pointer_map").StringPointerMap(T);
    var map: Map = .empty;
    defer map.deinit(a);
    var rows: [128]T = undefined;
    for (&rows, keys, 0..) |*row, *key, i| {
        row.* = .{ .index = @intCast(i) };
        try map.put(a, key, row);
    }
    var sum: u64 = 0;
    for (keys) |*key| sum +%= map.get(key).?.index;
    for (keys[0..64]) |*key| sum +%= map.fetchRemove(key).?.value.index;
    var it = map.iterator();
    while (it.next()) |entry| sum +%= (if (baseline) entry.value_ptr.* else entry.value).index;
    return sum;
}

// Exercise the insert and existing-key paths used by projection tries and
// registries, then retrieve each canonical key together with its pointer.
fn slots(comptime T: type, a: std.mem.Allocator, keys: *const [128][8]u8) !u64 {
    const Map = if (baseline) std.StringHashMapUnmanaged(*T) else @import("pointer_map").StringPointerMap(T);
    var map: Map = .empty;
    defer map.deinit(a);
    var rows: [128]T = undefined;
    var sum: u64 = 0;
    for (0..2) |_| {
        for (&rows, keys, 0..) |*row, *key, i| {
            const slot = try map.getOrPut(a, key);
            if (slot.found_existing) {
                sum +%= (if (baseline) slot.value_ptr.* else slot.value()).index;
            } else {
                row.* = .{ .index = @intCast(i) };
                if (baseline) slot.value_ptr.* = row else slot.set(row);
            }
        }
    }
    for (keys) |*key| {
        const entry = map.getEntry(key).?;
        const name = if (baseline) entry.key_ptr.* else entry.key;
        sum +%= name[0];
        sum +%= (if (baseline) entry.value_ptr.* else entry.value).index;
    }
    return sum;
}

// Scalar programs borrow three distinct kinds of folded constant. Include
// negative lookups because most instructions have no entry in any one map.
fn constants(comptime T: type, a: std.mem.Allocator) !u64 {
    const Map = if (baseline) std.AutoHashMapUnmanaged(u32, *const T) else @import("constant_map").ConstantMap(T);
    var map: Map = .empty;
    defer map.deinit(a);
    var values: [128]T = undefined;
    for (&values, 0..) |*v, i| {
        v.* = .{ .index = @intCast(i + 1) };
        try map.put(a, @intCast(i * 7), v);
    }
    var sum: u64 = map.count();
    for (0..512) |i| {
        const k: u32 = @intCast((i * 41 % 256) * 7);
        if (map.get(k)) |entry| sum +%= entry.index;
        sum +%= @intFromBool(map.contains(k));
    }
    return sum;
}

// Model the before-image index used by graph writes and trigger preparation.
// Capture one observation per distinct key, then look up the original order.
fn captured(a: std.mem.Allocator, keys: []const [8]u8) !u64 {
    const Row = struct { version: u64, json: []const u8, digest: [32]u8, null_fields: []const []const u8 };
    var positions: std.StringHashMapUnmanaged(usize) = .empty;
    defer positions.deinit(a);
    var previous: std.StringHashMapUnmanaged(?Row) = .empty;
    defer previous.deinit(a);
    var distinct: std.StringHashMapUnmanaged(void) = .empty;
    defer distinct.deinit(a);
    for (0..2) |_| for (keys) |*key| {
        if (baseline) try distinct.put(a, key, {}) else try positions.put(a, key, 0);
    };
    const dense = if (baseline) &.{} else try a.alloc(?Row, positions.count());
    defer if (!baseline) a.free(dense);
    var it = if (baseline) distinct.iterator() else positions.iterator();
    var i: usize = 0;
    while (it.next()) |entry| : (i += 1) {
        const key = entry.key_ptr.*;
        const row: ?Row = if (key[0] % 4 == 1) null else .{ .version = @as(u64, key[0]) + 1, .json = "{}", .digest = @splat(key[0]), .null_fields = &.{} };
        if (baseline) {
            try previous.put(a, key, row);
            try positions.put(a, key, i);
        } else {
            entry.value_ptr.* = i;
            dense[i] = row;
        }
    }
    var sum: u64 = positions.count();
    for (keys) |*key| {
        const row = if (baseline) previous.get(key).? else dense[positions.get(key).?];
        sum = sum *% 31 +% (if (row) |v| v.version else 0);
    }
    return sum;
}

fn envelope(comptime T: type, a: std.mem.Allocator, sequence: usize) !u64 {
    const writer = if (baseline) std.json.Stringify else @import("json").recordWriter;
    const value: T = .{ .schema_version = 3, .request = .{}, .payload = .{ .sequence = @intCast(sequence) } };
    const bytes = try writer.valueAlloc(a, value, .{ .emit_strings_as_arrays = true });
    defer a.free(bytes);
    return std.hash.Wyhash.hash(0, bytes);
}

pub fn run(comptime now: fn () u64) !void {
    var keys: [128][8]u8 = undefined;
    for (&keys, 0..) |*key, i| std.mem.writeInt(u64, key, i, .little);
    var buf: [65536]u8 = undefined;
    var pool = std.heap.FixedBufferAllocator.init(&buf);
    var sum: u64 = 0;
    const start = now();
    for (0..rounds) |_| {
        inline for (.{ u16, u32, u64 }) |I| {
            pool.reset();
            sum +%= try cache(struct { index: I }, pool.allocator(), &keys);
        }
    }
    std.debug.print("cache-cycle {d} {d}\n", .{ (now() - start) / rounds, sum });

    sum = 0;
    const slot_start = now();
    for (0..rounds) |_| {
        inline for (.{ u16, u32, u64 }) |I| {
            pool.reset();
            sum +%= try slots(struct { index: I }, pool.allocator(), &keys);
        }
    }
    std.debug.print("map-slots {d} {d}\n", .{ (now() - slot_start) / rounds, sum });

    sum = 0;
    const folded_start = now();
    for (0..rounds) |_| {
        inline for (.{ u16, u32, u64 }) |I| {
            pool.reset();
            sum +%= try constants(struct { index: I }, pool.allocator());
        }
    }
    std.debug.print("folded-constants {d} {d}\n", .{ (now() - folded_start) / rounds, sum });

    sum = 0;
    const capture_start = now();
    for (0..rounds) |_| {
        pool.reset();
        sum +%= try captured(pool.allocator(), keys[0..64]);
    }
    std.debug.print("captured-rows {d} {d}\n", .{ (now() - capture_start) / rounds, sum });

    sum = 0;
    const write_start = now();
    for (0..rounds) |i| {
        inline for (.{ u16, u32, u64, i32, i64 }) |I| {
            const Record = struct {
                schema_version: u32,
                request: struct {},
                payload: struct { sequence: I, id: []const u8 = "row", enabled: bool = true },
            };
            pool.reset();
            sum +%= try envelope(Record, pool.allocator(), i);
        }
    }
    std.debug.print("write-envelopes {d} {d}\n", .{ (now() - write_start) / rounds, sum });
}
