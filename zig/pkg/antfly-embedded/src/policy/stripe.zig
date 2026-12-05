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

//! Per-thread stripes for counters that many threads update on hot paths.
//! Each thread is assigned a stripe once; threads sharing a stripe still use
//! atomic updates, so sharing costs contention, never correctness.
const std = @import("std");
const builtin = @import("builtin");

pub const count: usize = if (builtin.single_threaded) 1 else 16;

threadlocal var assigned: u8 = 0xff;
var next: std.atomic.Value(u8) = .init(0);

/// This thread's stripe.
pub fn index() usize {
    if (comptime count == 1) return 0;
    if (assigned == 0xff) assigned = @intCast(next.fetchAdd(1, .monotonic) % count);
    return assigned;
}

/// A cache line of `n` atomic words, one per stripe.
pub fn Line(comptime n: usize) type {
    return struct {
        values: [n]std.atomic.Value(u64) align(std.atomic.cache_line) = @splat(.init(0)),
    };
}

test "a thread keeps its stripe" {
    const a = index();
    try std.testing.expectEqual(a, index());
    try std.testing.expect(a < count);
}
