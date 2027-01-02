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

//! Alternate order within a process. Count allocations in a separate pass,
//! so allocator instrumentation never enters the timed loop.
const std = @import("std");
const time = @import("antfly_platform").time;
const samples = 31;

fn median(values: *[samples]u64) u64 {
    std.mem.sort(u64, values, {}, std.sort.asc(u64));
    return values[samples / 2];
}

pub fn measure(label: []const u8, iterations: usize, work: anytype) !void {
    const allocator = std.heap.c_allocator;
    var times: [2][samples]u64 = undefined;
    var counts: [2]usize = undefined;
    var sizes: [2]usize = undefined;
    var expected: u64 = undefined;
    inline for (.{ false, true }, 0..) |candidate, i| {
        var counter = std.testing.FailingAllocator.init(allocator, .{});
        const digest = try work.run(counter.allocator(), candidate);
        try std.testing.expectEqual(counter.allocated_bytes, counter.freed_bytes);
        counts[i] = counter.alloc_index;
        sizes[i] = counter.allocated_bytes;
        if (candidate) try std.testing.expectEqual(expected, digest) else expected = digest;
    }
    for (0..samples) |pair| {
        for (0..2) |position| {
            const index = (pair + position) % 2;
            var checksum: u64 = 0;
            const start = time.monotonicNs();
            if (index == 0) {
                for (0..iterations) |_| checksum +%= try work.run(allocator, false);
            } else {
                for (0..iterations) |_| checksum +%= try work.run(allocator, true);
            }
            times[index][pair] = @intCast(time.monotonicNs() - start);
            try std.testing.expectEqual(expected *% iterations, checksum);
        }
    }
    for (&times, 0..) |*values, i| {
        const elapsed = median(values);
        std.debug.print("{s} {s} pairs={d} ns/op={d} ops/s={d} allocs/op={d} bytes/op={d} checksum={x}\n", .{
            label, if (i == 0) "reference" else "candidate", samples, elapsed / iterations, iterations * std.time.ns_per_s / elapsed, counts[i], sizes[i], expected,
        });
    }
}
