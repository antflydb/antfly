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
const time = @import("antfly_platform").time;
const supported = builtin.is_test and builtin.link_libc and builtin.os.tag == .linux;
var next = std.atomic.Value(u64).init(1);
threadlocal var current: u64 = 0;

// Record logical range misses at submission on the sorted probe's thread.
// Do not expose file names, keys or values. The token is local to this run.
pub fn begin(keys: usize) u64 {
    if (!supported) return 0;
    const previous = current;
    if (std.c.getenv("ANTFLY_BENCH_PROJECTION_TRACE") != null) {
        current = next.fetchAdd(1, .monotonic);
        std.debug.print("PROJECTION_BEGIN id={d} keys={d} ns={d}\n", .{ current, keys, time.monotonicNs() });
    }
    return previous;
}

pub fn end(previous: u64) void {
    if (!supported or current == previous) return;
    std.debug.print("PROJECTION_END id={d} ns={d}\n", .{ current, time.monotonicNs() });
    current = previous;
}

pub fn request(comptime mode: []const u8, path: []const u8, offset: u64, len: usize) void {
    if (!supported or current == 0) return;
    std.debug.print("PROJECTION_RANGE id={d} mode={s} file={x} offset={d} len={d} ns={d}\n", .{ current, mode, std.hash.Wyhash.hash(0, path), offset, len, time.monotonicNs() });
}
