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

const builtin = @import("builtin");
const std = @import("std");
fn nowNs() u64 {
    const clock_id: std.posix.clockid_t = switch (builtin.os.tag) {
        .driverkit, .ios, .maccatalyst, .macos, .tvos, .visionos, .watchos => std.posix.CLOCK.UPTIME_RAW,
        else => std.posix.CLOCK.MONOTONIC,
    };
    var ts: std.posix.timespec = undefined;
    switch (std.posix.errno(std.posix.system.clock_gettime(clock_id, &ts))) {
        .SUCCESS => return @intCast(@as(u128, @intCast(ts.sec)) * std.time.ns_per_s + @as(u128, @intCast(ts.nsec))),
        else => return 0,
    }
}

const api = @import("api");
const opts = @import("options");
const json = if (opts.baseline) std.json else @import("json");
const alloc = std.heap.smp_allocator;

fn measure(comptime T: type, input: []const u8, expected: T, n: usize) !void {
    if (!opts.write and T != std.json.Value) {
        const decoded = try json.parseFromSlice(T, alloc, input, .{ .ignore_unknown_fields = true });
        defer decoded.deinit();
        try std.testing.expectEqualDeep(expected, decoded.value);
    }
    var checksum: u64 = 0;
    const start = nowNs();
    for (0..n) |_| {
        if (opts.write) {
            const bytes = try std.json.Stringify.valueAlloc(alloc, expected, .{ .emit_null_optional_fields = false });
            defer alloc.free(bytes);
            checksum +%= std.hash.Wyhash.hash(0, bytes);
        } else {
            const decoded = try json.parseFromSlice(T, alloc, input, .{ .ignore_unknown_fields = true });
            defer decoded.deinit();
            std.mem.doNotOptimizeAway(&decoded.value);
        }
    }
    const elapsed = nowNs() - start;
    const label = if (T == std.json.Value and input.len > 1024) "Batch" else @typeName(T);
    std.debug.print("{s} {d} {d}\n", .{ label, elapsed / n, checksum });
}

pub fn main() !void {
    if (opts.components) return measureComponents();
    if (opts.corpus) return measureCorpus();
    const n = if (builtin.mode == .debug) 2000 else 30000;
    const request =
        \\{"future":{"note":"a\nb"},"payload":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","kind":"batch","shard_id":42,"table_id":5,"sync_policy":{"mode":"sync","selection":"any","required":1,"standby_names":["a","b"]}}
    ;
    if (!opts.write) {
        const doc = try json.parseFromSlice(std.json.Value, alloc, request, .{});
        defer doc.deinit();
        const obj = doc.value.object;
        try std.testing.expectEqualStrings("a\nb", obj.get("future").?.object.get("note").?.string);
        try std.testing.expectEqual(42, obj.get("shard_id").?.integer);
        try measure(std.json.Value, request, .null, n);
        const batch = "[" ++ request ++ "," ++ request ++ "," ++ request ++ "," ++ request ++ "]";
        const parsed = try json.parseFromSlice(std.json.Value, alloc, batch, .{});
        defer parsed.deinit();
        try std.testing.expectEqual(4, parsed.value.array.items.len);
        try measure(std.json.Value, batch, .null, n / 4);
    }
    try measure(api.CommitAppendRequest, request, .{ .payload = &@as([160]u8, @splat('a')), .kind = "batch", .shard_id = 42, .table_id = 5, .sync_policy = .{ .mode = "sync", .selection = "any", .required = 1, .standby_names = &.{ "a", "b" } } }, n);
    try measure(api.OwnerJobCheckRequest,
        \\{"role":"worker","kind":"replay","expected_identity":{"cluster_id":1,"shard_id":2,"table_id":3,"timeline_id":4,"epoch":5}}
    , .{ .role = "worker", .kind = "replay", .expected_identity = .{ .cluster_id = 1, .shard_id = 2, .table_id = 3, .timeline_id = 4, .epoch = 5 } }, n);
    try measure(api.PromotionAssessRequest,
        \\{"required_lsn":null,"fencing_confirmed":true,"force":false,"use_current_fence":false}
    , .{ .required_lsn = null, .fencing_confirmed = true, .force = false, .use_current_fence = false }, n);
    try measure(api.StandbyCurrentFenceResponse,
        \\{"schema_version":1,"held":false}
    , .{ .schema_version = 1, .held = false }, n);
}

// Construct valid immutable values at compile time. Exercise populated scalar
// optionals, empty collections and the first case of each required union.
fn sample(comptime T: type) T {
    if (T == std.json.Value) return .null;
    if (T == []const u8) return "wire\nfield";
    return switch (@typeInfo(T)) {
        .optional => |o| switch (@typeInfo(o.child)) {
            .int, .float, .bool => sample(o.child),
            .pointer => |ptr| if (ptr.size == .slice) sample(o.child) else null,
            else => null,
        },
        .pointer => &.{},
        .int, .float => 1,
        .bool => true,
        .@"enum" => |e| @field(T, e.field_names[0]),
        .@"union" => |u| @unionInit(T, u.field_names[0], sample(u.field_types[0])),
        .void => {},
        .@"struct" => |s| blk: {
            var result: T = undefined;
            inline for (s.field_names, s.field_types, s.field_attrs) |name, F, attrs| @field(result, name) = if (@typeInfo(F) == .optional) sample(F) else attrs.defaultValue(F) orelse sample(F);
            break :blk result;
        },
        else => @compileError(@typeName(T)),
    };
}

fn recordWriter(comptime T: type) *const fn () anyerror!u64 {
    return struct {
        fn emit() !u64 {
            const obj = comptime sample(T);
            const bytes = try std.json.Stringify.valueAlloc(alloc, obj, .{ .emit_null_optional_fields = false });
            defer alloc.free(bytes);
            return std.hash.Wyhash.hash(0, bytes);
        }
    }.emit;
}

fn measureCorpus() !void {
    @setEvalBranchQuota(2_000_000);
    const schema = @import("corpus");
    const writers = comptime blk: {
        const names = std.meta.declarations(schema);
        var all: [names.len]*const fn () anyerror!u64 = undefined;
        var count = 0;
        for (names) |name| {
            const T = @field(schema, name);
            if (@TypeOf(T) != type or @typeInfo(T) != .@"struct" or !@hasDecl(T, "openApiFieldMetadata") or !@hasDecl(T, "jsonStringify")) continue;
            all[count] = recordWriter(T);
            count += 1;
        }
        if (count < 200) @compileError("writer corpus too small");
        break :blk all[0..count].*;
    };
    const rounds = if (builtin.mode == .debug) 30 else 300;
    var checksum: u64 = 0;
    const start = nowNs();
    for (0..rounds) |_| {
        for (writers) |write| checksum = std.math.rotl(u64, checksum, 1) +% try write();
    }
    std.debug.print("Corpus{d} {d} {d}\n", .{ writers.len, (nowNs() - start) / (rounds * writers.len), checksum });
}

const probe = @import("probe");
const Component = enum { index_heap, index_fixed, fields, reordered, plain, escaped, owned };

fn component(comptime which: Component, comptime T: type, input: []const u8, n: usize) !void {
    var storage: [32768]u8 = undefined;
    var fixed = std.heap.FixedBufferAllocator.init(&storage);
    var index = try probe.index(alloc, input);
    defer index.deinit(alloc);
    const start = nowNs();
    for (0..n) |_| {
        fixed.reset();
        const a = if (which == .index_heap) alloc else fixed.allocator();
        if (which == .index_heap or which == .index_fixed) {
            var built = try probe.index(a, input);
            defer built.deinit(a);
            std.mem.doNotOptimizeAway(&built);
        } else {
            const result = try probe.decode(T, a, input, .{ .allocate = if (which == .owned) .alloc_always else .alloc_if_needed }, index);
            std.mem.doNotOptimizeAway(&result);
        }
    }
    const elapsed = nowNs() - start;
    fixed.reset();
    const result = try probe.decode(T, fixed.allocator(), input, .{ .allocate = if (which == .owned) .alloc_always else .alloc_if_needed }, index);
    const canonical = try std.json.Stringify.valueAlloc(alloc, result, .{});
    defer alloc.free(canonical);
    std.debug.print("{s} {d} {d}\n", .{ @tagName(which), elapsed / n, std.hash.Wyhash.hash(0, canonical) });
}

fn measureComponents() !void {
    const Row = struct { a: u32, b: u32, c: u32, d: u32, e: u32, f: u32, g: u32, h: u32, i: u32, j: u32 };
    const row =
        \\{"a":1,"b":2,"c":3,"d":4,"e":5,"f":6,"g":7,"h":8,"i":9,"j":10}
    ;
    const reverse =
        \\{"j":10,"i":9,"h":8,"g":7,"f":6,"e":5,"d":4,"c":3,"b":2,"a":1}
    ;
    const rows = "[" ++ row ++ "," ++ row ++ "," ++ row ++ "," ++ row ++ "]";
    const n = if (builtin.mode == .debug) 2000 else 30000;
    try component(.index_heap, [4]Row, rows, n);
    try component(.index_fixed, [4]Row, rows, n);
    try component(.fields, [4]Row, rows, n);
    try component(.reordered, [4]Row, "[" ++ reverse ++ "," ++ reverse ++ "," ++ reverse ++ "," ++ reverse ++ "]", n);
    const plain = "\"A short line with a newline then another one\"";
    try component(.plain, []const u8, plain, n);
    try component(.owned, []const u8, plain, n);
    try component(.escaped, []const u8, "\"A short line with a newline\\nthen another one\"", n);
}
