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
const builtin = @import("builtin");
const client = @import("client");
const probe = @import("antfly-json");
const reader = @import("options").reader;
const responses = @import("options").responses;
const Allocator = std.mem.Allocator;
const opts: std.json.ParseOptions = .{ .allocate = .alloc_always, .ignore_unknown_fields = true };

fn literal(comptime T: type) []const u8 {
    if (T == []const u8) return "\"a\\nb\"";
    if (T == []const []const u8) return "[\"a\",\"b\"]";
    return switch (@typeInfo(T)) {
        .optional => |o| literal(o.child),
        .int => "17",
        .float => "1.25",
        .bool => "true",
        else => unreachable,
    };
}

fn fixture(comptime T: type) []const u8 {
    comptime {
        var raw: []const u8 = "{";
        for (T.openApiFieldMetadata) |meta| {
            raw = raw ++ "\"" ++ meta[0] ++ "\":" ++ literal(@FieldType(T, meta[1])) ++ ",";
        }
        return raw ++ "\"__unknown\":[null,{}]}";
    }
}

fn parse(comptime T: type, a: Allocator, input: []const u8) !T {
    return switch (reader) {
        .standard => std.json.parseFromSliceLeaky(T, a, input, opts),
        .indexed => blk: {
            var idx = try probe.index(a, input);
            defer idx.deinit(a);
            break :blk probe.decode(T, a, input, opts, idx);
        },
        .descriptor => probe.records.openApi.parseFromSliceLeaky(T, a, input, opts),
        .check => unreachable,
    };
}

const Case = struct {
    raw: []const u8,
    run: *const fn (Allocator, []const u8) anyerror!void,
};
fn makeCase(comptime T: type) Case {
    return .{ .raw = fixture(T), .run = struct {
        fn run(a: Allocator, input: []const u8) !void {
            if (reader == .check) {
                const expected = try std.json.parseFromSliceLeaky(T, a, input, opts);
                const actual = try probe.records.openApi.parseFromSliceLeaky(T, a, input, opts);
                try std.testing.expectEqualDeep(expected, actual);
                var idx = try probe.index(a, input);
                defer idx.deinit(a);
                try std.testing.expectEqualDeep(expected, try probe.decode(T, a, input, opts, idx));
                return;
            }
            const result = try parse(T, a, input);
            std.mem.doNotOptimizeAway(&result);
        }
    }.run };
}

pub fn main() !void {
    @setEvalBranchQuota(12_000_000);
    const cases = comptime blk: {
        // Fixed sample of the six eligible types returned directly by client
        // methods at 12b4ea2dec. Keep the small deployment case comparable
        // when the larger schema corpus changes.
        const names = if (responses) [_][]const u8{
            "ChatGPTOutcome",              "DocumentArtifactReprocessResponse", "InferenceTranscriptionSession",
            "StoreRootEnrollmentIdentity", "SuccessMessage",                    "TransactionSessionCleanupResponse",
        } else std.meta.declarations(client);
        var all: [names.len]Case = undefined;
        var count = 0;
        for (names) |name| {
            const T = @field(client, name);
            if (@TypeOf(T) != type or !probe.records.openApi.supportsRecord(T)) continue;
            all[count] = makeCase(T);
            count += 1;
        }
        if (count < (if (responses) 6 else 100)) @compileError("expected a representative record corpus");
        break :blk all[0..count].*;
    };
    var storage: [128 * 1024]u8 = undefined;
    var arena = std.heap.FixedBufferAllocator.init(&storage);
    const repetitions = if (builtin.mode == .debug) 25 else 400;
    const n = if (reader == .check) 1 else repetitions * (if (responses) 40 else 1);
    const start = nowNs();
    for (0..n) |_| {
        for (&cases) |*case| {
            arena.reset();
            try case.run(arena.allocator(), case.raw);
        }
    }
    std.debug.print("Records{d} {d} 0\n", .{ cases.len, (nowNs() - start) / (n * cases.len) });
}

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
