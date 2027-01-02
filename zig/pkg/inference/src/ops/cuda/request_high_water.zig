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

//! Request-scoped reuse of idle device temporaries.
//!
//! A long forward allocates the same per-layer temporaries in every layer.
//! When they exceed the ordinary temporary cache (1 GiB by default), each one
//! goes back to the driver after use and the next layer allocates it again;
//! on the GB10 a `cuMemAlloc` of a gigabyte costs about 20 ms. Within one
//! request this keeps idle temporaries as long as the bytes the context holds
//! (in use plus idle) stay under the most it had in use during that request,
//! and gives back idle buffers that did not fit before a fresh allocation
//! would pass that mark. The request therefore never holds more device memory
//! than it already needed at its peak (plus the ordinary budget, unless the
//! session releases idle temporaries), and at its end the cache is trimmed to
//! the ordinary budget (or emptied), so an idle server holds what it held
//! before.

const std = @import("std");

pub const State = struct {
    /// Set at load for the sessions that open requests.
    enabled: bool = false,
    /// Idle temporaries stay cached only under the request's in-use peak,
    /// with no ordinary-budget allowance beside it, and the request's end
    /// releases them all (`idleBudget`). Set at load for LightOnOCR-3: its
    /// pages' planes (up to 1 GiB each) otherwise left up to the ordinary
    /// budget idle beside the next request's own peak.
    release_idle: bool = false,
    /// A request is running.
    active: bool = false,
    /// Device bytes in use at their highest during the current request.
    peak: usize = 0,
    retained: usize = 0,
    evictions: usize = 0,
    /// Bytes by which the buffers handed out during the request exceed what
    /// their temporaries asked for.
    waste: usize = 0,
    /// Temporary cache counters when the request began (trace only).
    hits_at_begin: usize = 0,
    misses_at_begin: usize = 0,

    pub fn begin(self: *State) void {
        if (!self.enabled) return;
        self.active = true;
        self.peak = 0;
        self.waste = 0;
    }

    pub fn end(self: *State) void {
        self.active = false;
        self.peak = 0;
        self.waste = 0;
    }

    pub fn note(self: *State, in_use: usize) void {
        if (self.active) self.peak = @max(self.peak, in_use);
    }

    /// The idle bytes allowed beside what a request holds in use, and kept
    /// cached after it ends: the ordinary cache budget, or none.
    pub fn idleBudget(self: *const State, ordinary: usize) usize {
        return if (self.release_idle) 0 else ordinary;
    }
};

/// Whether a released temporary may stay idle: the bytes held after the
/// release (unchanged by caching it) must not exceed the request's in-use
/// peak, or the ordinary cache budget above what stays in use.
pub fn retains(held: usize, in_use_after: usize, peak: usize, budget: usize) bool {
    return held <= @max(peak, in_use_after +| budget);
}

/// Idle bytes that may stay cached when a fresh allocation of `len` bytes
/// misses: the bytes held after it must stay under the peak (which the
/// allocation itself may raise), or idle bytes under the ordinary budget.
pub fn idleAllowance(in_use: usize, len: usize, peak: usize, budget: usize) usize {
    const ceiling = @max(peak, in_use +| len);
    return @max(ceiling -| (in_use +| len), budget);
}

/// Whether an idle buffer of `cached` bytes may serve a request of `len`
/// while the request's buffers already exceed their temporaries by `waste`:
/// the excess may reach the ordinary cache budget, no more, so a large idle
/// buffer serves a small temporary only while that cannot raise the peak by
/// more than the cache already holds.
pub fn fits(cached: usize, len: usize, waste: usize, budget: usize) bool {
    return cached >= len and cached - len <= budget -| waste;
}

test "request high-water reuse bounds the excess of larger buffers by the cache budget" {
    const mb: usize = 1 << 20;
    try std.testing.expect(fits(4 * mb, 4 * mb, 1024 * mb, 1024 * mb));
    try std.testing.expect(fits(512 * mb, mb, 0, 1024 * mb));
    try std.testing.expect(!fits(512 * mb, mb, 600 * mb, 1024 * mb));
    try std.testing.expect(!fits(mb - 1, mb, 0, 1024 * mb));
}

test "request high-water reuse never holds more than the request had in use" {
    const gb: usize = 1 << 30;
    // 10 GB in use at the peak: 11 GB held after a release is refused,
    // 10 GB is kept.
    try std.testing.expect(!retains(11 * gb, 8 * gb, 10 * gb, 0));
    try std.testing.expect(retains(10 * gb, 7 * gb, 10 * gb, 0));
    // The ordinary budget still applies before the request has a peak.
    try std.testing.expect(retains(3 * gb, 2 * gb, 0, gb));
    try std.testing.expect(!retains(4 * gb, 2 * gb, 0, gb));
    // A 2 GB miss with 6 GB in use under a 10 GB peak keeps 2 GB idle.
    try std.testing.expectEqual(2 * gb, idleAllowance(6 * gb, 2 * gb, 10 * gb, 0));
    // A new peak keeps no idle bytes beyond the ordinary budget.
    try std.testing.expectEqual(@as(usize, 0), idleAllowance(9 * gb, 2 * gb, 10 * gb, 0));
    try std.testing.expectEqual(gb, idleAllowance(9 * gb, gb / 2, 0, gb));
}

test "request high-water release keeps idle bytes under the in-use peak and none after the request" {
    const gb: usize = 1 << 30;
    var state = State{ .enabled = true, .release_idle = true };
    try std.testing.expectEqual(@as(usize, 0), state.idleBudget(gb));
    // Under a 10 GB peak a release that leaves 10 GB held is kept; one GB
    // more is refused, where the ordinary budget would have kept it.
    try std.testing.expect(retains(10 * gb, 7 * gb, 10 * gb, state.idleBudget(gb)));
    try std.testing.expect(!retains(11 * gb, 10 * gb, 10 * gb, state.idleBudget(gb)));
    try std.testing.expect(retains(11 * gb, 10 * gb, 10 * gb, gb));
    // A miss that raises the peak keeps no idle bytes; one under the peak
    // keeps what fits beneath it.
    try std.testing.expectEqual(@as(usize, 0), idleAllowance(9 * gb, 2 * gb, 10 * gb, state.idleBudget(gb)));
    try std.testing.expectEqual(2 * gb, idleAllowance(6 * gb, 2 * gb, 10 * gb, state.idleBudget(gb)));
    state.release_idle = false;
    try std.testing.expectEqual(gb, state.idleBudget(gb));
}

test "request high-water state tracks one request at a time" {
    var state = State{};
    state.begin();
    try std.testing.expect(!state.active);
    state.enabled = true;
    state.begin();
    state.note(5);
    state.note(3);
    try std.testing.expectEqual(@as(usize, 5), state.peak);
    state.end();
    try std.testing.expect(!state.active);
    state.note(9);
    try std.testing.expectEqual(@as(usize, 0), state.peak);
}
