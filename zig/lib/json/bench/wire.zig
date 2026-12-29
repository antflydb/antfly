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
