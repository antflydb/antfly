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
const baseline = @import("options").baseline;
const shared = @import("json").internal;
const Child = struct { key: []const u8, id: u64, active: bool = true };
const Row = struct { name: []const u8, id: u64, revision: i64 = 0, field: ?[]const u8 = null, child: ?Child = null, enabled: bool = true };
const Wide = struct { source: Row, dest: Row, generation: u64 = 3, flags: []const []const u8 = &.{}, new_state: ?Row = null, event: Child, rows: []const Child = &.{} };
fn wrapped(comptime T: type) type {
    return struct {
        value: T,
        pub fn jsonParse(a: std.mem.Allocator, source: anytype, opts: std.json.ParseOptions) !@This() {
            return .{ .value = try (if (baseline) std.json.innerParse else shared.innerParse)(T, a, source, opts) };
        }
        pub fn jsonStringify(self: *const @This(), w: *std.json.Stringify) !void {
            if (baseline) try w.write(self.value) else try shared.write(w, &self.value);
        }
    };
}
fn measure(comptime T: type, comptime name: []const u8, raw: []const u8) !void {
    try measureOwned(T, name, raw);
    const W = wrapped(T);
    var buf: [65536]u8 = undefined;
    var pool = std.heap.FixedBufferAllocator.init(&buf);
    const a = pool.allocator();
    const count = if (builtin.mode == .debug) 1500 else 12000;
    const start = nowNs();
    for (0..count) |_| {
        pool.reset();
        const decoded = try std.json.parseFromSliceLeaky(W, a, raw, .{});
        std.mem.doNotOptimizeAway(&decoded);
    }
    const mid = nowNs();
    pool.reset();
    const decoded = try std.json.parseFromSliceLeaky(W, a, raw, .{});
    var bytes: [8192]u8 = undefined;
    const write_start = nowNs();
    for (0..count) |_| {
        var out = std.Io.Writer.fixed(&bytes);
        try std.json.Stringify.value(decoded, .{}, &out);
        std.mem.doNotOptimizeAway(out.buffered());
    }
    const stop = nowNs();
    var check = std.Io.Writer.fixed(&bytes);
    try std.json.Stringify.value(decoded, .{}, &check);
    const hash = std.hash.Wyhash.hash(0, check.buffered());
    std.debug.print("read-{s} {d} {d}\nwrite-{s} {d} {d}\n", .{ name, (mid - start) / count, hash, name, (stop - write_start) / count, hash });
}
fn measureOwned(comptime T: type, comptime name: []const u8, raw: []const u8) !void {
    const read = if (baseline) std.json.parseFromSlice else shared.parseFromSlice;
    const emit = if (baseline) std.json.Stringify.valueAlloc else shared.valueAlloc;
    var buf: [65536]u8 = undefined;
    var pool = std.heap.FixedBufferAllocator.init(&buf);
    const a = pool.allocator();
    const count = if (builtin.mode == .debug) 1500 else 12000;
    const start = nowNs();
    for (0..count) |_| {
        pool.reset();
        const decoded = try read(T, a, raw, .{ .allocate = .alloc_always });
        defer decoded.deinit();
        std.mem.doNotOptimizeAway(&decoded);
    }
    const mid = nowNs();
    const input = try read(T, std.heap.page_allocator, raw, .{});
    defer input.deinit();
    const writing = nowNs();
    for (0..count) |_| {
        pool.reset();
        const bytes = try emit(a, input.value, .{});
        defer a.free(bytes);
        std.mem.doNotOptimizeAway(bytes);
    }
    const stop = nowNs();
    pool.reset();
    const decoded = try read(T, a, raw, .{ .allocate = .alloc_always });
    defer decoded.deinit();
    const bytes = try emit(a, decoded.value, .{});
    defer a.free(bytes);
    const hash = std.hash.Wyhash.hash(0, bytes);
    std.debug.print("owned-read-{s} {d} {d}\nowned-write-{s} {d} {d}\n", .{ name, (mid - start) / count, hash, name, (stop - writing) / count, hash });
}

fn measureKeys(comptime name: []const u8, raw: []const u8) !void {
    var buf: [4096]u8 = undefined;
    var pool = std.heap.FixedBufferAllocator.init(&buf);
    const a = pool.allocator();
    const count = if (builtin.mode == .debug) 3000 else 24000;
    var checksum: u64 = 0;
    const start = nowNs();
    for (0..count) |_| {
        pool.reset();
        var scanner = std.json.Scanner.initCompleteInput(a, raw);
        defer scanner.deinit();
        _ = try scanner.next();
        while (true) {
            const token = if (baseline) try scanner.nextAllocMax(a, .alloc_if_needed, raw.len) else try shared.nextKey(&scanner, a, raw.len);
            const key = switch (token) {
                .object_end => break,
                inline .string, .allocated_string => |s| s,
                else => return error.UnexpectedToken,
            };
            defer if (token == .allocated_string) a.free(key);
            checksum = std.hash.Wyhash.hash(checksum, key);
            _ = try scanner.next();
        }
    }
    std.debug.print("keys-{s} {d} {d}\n", .{ name, (nowNs() - start) / count, checksum });
}

fn measureCollection(comptime T: type, comptime reader: enum { existing, generated, record, tree }, name: []const u8, raw: []const u8) !void {
    const codec = if (baseline) std.json else @import("json").records;
    const read = switch (reader) {
        .existing => @import("json").openApi.parseFromSlice,
        .generated => if (baseline) std.json.parseFromSlice else @import("json").openApi.parseFromSlice,
        .record => codec.parseFromSlice,
        .tree => codec.parseFromValue,
    };
    const tree = if (reader == .tree) try std.json.parseFromSlice(std.json.Value, std.heap.page_allocator, raw, .{});
    defer if (reader == .tree) tree.deinit();
    const input = if (reader == .tree) tree.value else raw;
    var buf: [65536]u8 = undefined;
    var pool = std.heap.FixedBufferAllocator.init(&buf);
    const a = pool.allocator();
    const count = if (builtin.mode == .debug) 1500 else 12000;
    const start = nowNs();
    for (0..count) |_| {
        pool.reset();
        const decoded = try read(T, a, input, .{ .allocate = .alloc_always });
        defer decoded.deinit();
        std.mem.doNotOptimizeAway(&decoded);
    }
    const elapsed = nowNs() - start;
    pool.reset();
    const decoded = try read(T, a, input, .{ .allocate = .alloc_always });
    defer decoded.deinit();
    const bytes = try std.json.Stringify.valueAlloc(a, decoded.value, .{});
    defer a.free(bytes);
    std.debug.print("{s} {d} {d}\n", .{ name, elapsed / count, std.hash.Wyhash.hash(0, bytes) });
}

pub fn main() !void {
    if (@import("options").cache_wire) return @import("cache_wire.zig").run(nowNs);
    if (@import("options").collections) {
        const Item = struct {
            key: []const u8,
            id: u64,
            pub const openApiFieldMetadata = .{ .{ "key", "key", false }, .{ "id", "id", false } };
        };
        const payload =
            \\[[{"key":"one","id":1},null],[{"key":"two","id":2},{"key":"three","id":3}]]
        ;
        // Both builds already use the generated reader for direct record slices.
        // Measure the incremental cost of admitting nested collections.
        try measureCollection([]const Item, .existing, "direct", "[{\"key\":\"one\",\"id\":1}]");
        try measureCollection(?[]const [2]?Item, .generated, "nullable", payload);
        try measureCollection([]const []const ?Item, .generated, "nested", payload);
        try measureCollection(struct { key: []const u8 }, .record, "single", "{\"key\":\"one\"}");
        try measureCollection(Item, .record, "pair", "{\"key\":\"one\",\"id\":1}");
        try measureCollection(?[]const [2]?Item, .record, "fixed", payload);
        const Action = union(enum) { insert: []const Item, remove: Item, clear };
        const insert =
            \\{"insert":[{"key":"one","id":1},{"key":"two","id":2},{"key":"three","id":3}]}
        ;
        try measureCollection(Action, .record, "tagged", insert);
        try measureCollection(Action, .tree, "from-value", insert);
        const Change = union(enum) { update: Row, clear };
        try measureCollection(Change, .tree, "value-record",
            \\{"update":{"name":"table","id":42,"revision":12,"field":"title","child":{"key":"item","id":19},"enabled":true}}
        );
        const Version = struct { name: []const u8, id: u64, revision: i64, field: ?[]const u8, enabled: bool, generation: u64, epoch: u64, archived: bool };
        try measureCollection(Version, .tree, "value-wide",
            \\{"name":"table","id":42,"revision":12,"field":"title","enabled":true,"generation":32,"epoch":7,"archived":false}
        );
        return;
    }
    if (@import("options").structures) return @import("structures.zig").run(nowNs);
    try measureKeys("plain",
        \\{"table_id":true,"revision":true,"field":true,"enabled":true}
    );
    try measureKeys("escaped",
        \\{"\u0074able_id":true,"revision":true,"fi\u0065ld":true,"enabled":true}
    );
    const row =
        \\{"name":"table","id":42,"revision":12,"field":"title","child":{"key":"item","id":19},"enabled":true}
    ;
    const Sync = struct { upserts: []const Row = &.{}, removals: []const Child = &.{} };
    try measureOwned(Sync, "sync", "{\"upserts\":[" ++ row ++ "," ++ row ++ "],\"removals\":[{\"key\":\"test\",\"id\":22}]}");
    try measure(Child, "small",
        \\{"key":"sample","id":111,"active":true}
    );
    try measure(Row, "sparse",
        \\{"id":22,"name":"table"}
    );
    try measure(Row, "populated", row);
    const rows = "[" ++ row ++ "," ++ row ++ "," ++ row ++ "," ++ row ++ "]";
    try measure([]const Row, "rows", rows);
    const Page = struct { id: u64, rows: ?[]const Row = null, next: ?[]const u8 = null };
    try measure(Page, "page", "{\"id\":1,\"rows\":" ++ rows ++ "}");
    try measure(Wide, "nested", "{\"source\":" ++ row ++ ",\"dest\":" ++ row ++ ",\"event\":{\"key\":\"item\",\"id\":43},\"rows\":[{\"key\":\"test\",\"id\":22},{\"key\":\"foo\",\"id\":35}]}");
}
