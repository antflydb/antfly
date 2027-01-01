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
const Allocator = std.mem.Allocator;
const Buffer = std.heap.FixedBufferAllocator;
const Alignment = std.mem.Alignment;

fn repeat(comptime item: []const u8, comptime count: usize) []const u8 {
    var result: []const u8 = item;
    for (1..count) |_| result = result ++ "," ++ item;
    return result;
}

fn documents() []const u8 {
    var result: []const u8 = "";
    for (0..48) |i| {
        result = result ++ (if (i == 0) "" else ",") ++ std.fmt.comptimePrint("\"doc-{d}\":", .{i}) ++
            \\{"title":"Rain \u2603","tags":["news","local"],"visits":15}
        ;
    }
    return result;
}

pub const labels = [_][]const u8{ "Query", "Results", "Batch", "Inference", "Escapes", "EscapedStrings", "UnknownFields", "Defaults", "Numbers" };
pub const query = "{\"table\":\"stories\",\"query\":{\"match\":\"local\"},\"limit\":128,\"vector\":[" ++
    repeat("0.125,-0.0625,0.75", 128) ++ "],\"fields\":[\"title\",\"tags\"],\"search_after\":[1.25,\"doc-8\"]}";
pub const results = "{\"took\":32,\"status\":200,\"hits\":{\"total\":{\"value\":128,\"relation\":\"eq\"},\"hits\":[" ++ repeat(
    \\{"_id":"doc-12","_score":0.75,"_computed":{"price":3},"_source":{"title":"Rain \u2603","tags":["news","local"]},"_sort":[1.25,"doc-12"]}
, 128) ++ "]}}";
pub const batch = "{\"inserts\":{" ++ documents() ++ "},\"transforms\":[" ++ repeat(
    \\{"key":"counter","operations":[{"op":"$inc","path":"visits","value":1},{"op":"$set","path":"public","value":true}]}
, 16) ++ "],\"sync_level\":\"write\"}";
pub const inference =
    \\{"resources":{"memory":{"limit":8192}},"inference":{"max_loaded_models":4,"prompt_cache":{"enabled":true,"ttl_ms":60000},"preload":[{"kind":"generator","name":"local","memory_budget_mb":1024},{"kind":"embedder","name":"dense","pin":true}],"generation_batching":{"size":4}}}
;
pub const escaped_strings =
    \\{"sta\u0074us":"ok","connection_id":"a\"b\uD83D\uDE80"}
;
pub const unknown_fields = "{\"unknown\":[" ++ repeat(
    \\{"ignored":[null,true,"abc",{"n":123}]}
, 64) ++ "]}";
pub const numbers = "{\"values\":[" ++ repeat("0.125,-0.0625,0.75", 128) ++ "]}";
pub const escapes = "{\"sta\\u0074us\":\"ok\",\"connection_id\":\"a\\\"b\\uD83D\\uDE80\",\"unknown\":[" ++ repeat(
    \\{"ignored":[null,true,"ab\\cd\n\u2603",{"n":123}]}
, 64) ++ "]}";

// Count successful allocator calls and the arena high-water mark separately
// from the timed loop. Resizes that fit in place are not new allocations.
const Meter = struct {
    buffer: *Buffer,
    calls: usize = 0,
    peak: usize = 0,

    fn alloc(ctx: *anyopaque, n: usize, alignment: Alignment, ra: usize) ?[*]u8 {
        const self: *Meter = @ptrCast(@alignCast(ctx));
        const ptr = Buffer.alloc(self.buffer, n, alignment, ra) orelse return null;
        self.calls += 1;
        self.peak = @max(self.peak, self.buffer.end_index);
        return ptr;
    }
    fn resize(ctx: *anyopaque, bytes: []u8, alignment: Alignment, n: usize, ra: usize) bool {
        const self: *Meter = @ptrCast(@alignCast(ctx));
        if (!Buffer.resize(self.buffer, bytes, alignment, n, ra)) return false;
        self.peak = @max(self.peak, self.buffer.end_index);
        return true;
    }
    fn remap(ctx: *anyopaque, bytes: []u8, alignment: Alignment, n: usize, ra: usize) ?[*]u8 {
        return if (resize(ctx, bytes, alignment, n, ra)) bytes.ptr else null;
    }
    fn free(ctx: *anyopaque, bytes: []u8, alignment: Alignment, ra: usize) void {
        const self: *Meter = @ptrCast(@alignCast(ctx));
        Buffer.free(self.buffer, bytes, alignment, ra);
    }
};

var storage: [4 * 1024 * 1024]u8 align(64) = undefined;
pub fn run(cases: anytype, comptime names: []const []const u8, comptime check: bool, nowNs: *const fn () u64) !void {
    const repeats = if (@import("builtin").mode == .debug) 12 else 160;
    var buffer = Buffer.init(&storage);
    for (cases, names) |case, label| {
        buffer.reset();
        var meter = Meter{ .buffer = &buffer };
        try case.run(.{ .ptr = &meter, .vtable = &.{ .alloc = Meter.alloc, .resize = Meter.resize, .remap = Meter.remap, .free = Meter.free } }, case.raw);
        // Empty responses take ~100 ns in Debug. Use millisecond-scale
        // samples even for this case and keep correctness checks single-shot.
        const count: usize = if (check) 1 else switch (case.raw.len) {
            0 => repeats * 1600,
            1...99 => repeats * 80,
            else => repeats,
        };
        const start = nowNs();
        for (0..count) |_| {
            buffer.reset();
            try case.run(buffer.allocator(), case.raw);
        }
        std.debug.print("{s} {d} {d} {d} {d}\n", .{ label, (nowNs() - start) / count, case.raw.len, meter.calls, meter.peak });
    }
}
