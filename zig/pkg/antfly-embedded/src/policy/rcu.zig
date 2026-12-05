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

//! A two-epoch read section for data that is read on hot paths and replaced
//! rarely. Readers count themselves in the current epoch's stripe, with no
//! shared write; a writer publishes a replacement, flips the epoch and waits
//! until the old epoch's readers leave before freeing what it replaced.
//!
//! A reader validates the epoch after counting itself, and reads published
//! pointers only after that, so a reader counted in the new epoch sees the
//! replacement. Writers must be serialized by the caller and must not wait
//! from inside a read section.
const std = @import("std");
const builtin = @import("builtin");
const stripe = @import("stripe.zig");

pub const Domain = struct {
    epoch: std.atomic.Value(u8) = .init(0),
    readers: [2][stripe.count]stripe.Line(1) = @splat(@splat(.{})),

    pub const Guard = struct { epoch: u8, stripe: usize };

    pub fn enter(d: *Domain) Guard {
        const s = stripe.index();
        while (true) {
            const e = d.epoch.load(.seq_cst);
            _ = d.readers[e][s].values[0].fetchAdd(1, .seq_cst);
            if (d.epoch.load(.seq_cst) == e) return .{ .epoch = e, .stripe = s };
            _ = d.readers[e][s].values[0].fetchSub(1, .release);
        }
    }

    pub fn exit(d: *Domain, g: Guard) void {
        _ = d.readers[g.epoch][g.stripe].values[0].fetchSub(1, .release);
    }

    /// Waits until every reader that could have seen data published before
    /// this call has left. Call after publishing, before freeing.
    pub fn synchronize(d: *Domain) void {
        const old = d.epoch.load(.seq_cst);
        d.epoch.store(1 - old, .seq_cst);
        var spins: u32 = 0;
        while (d.count(old) != 0) {
            spins += 1;
            if (spins < 64 or builtin.single_threaded) {
                std.atomic.spinLoopHint();
            } else std.Thread.yield() catch std.atomic.spinLoopHint();
        }
    }

    fn count(d: *Domain, e: u8) u64 {
        var n: u64 = 0;
        for (&d.readers[e]) |*line| n +%= line.values[0].load(.seq_cst);
        return n;
    }
};

test "synchronize waits for readers of the old epoch" {
    if (builtin.single_threaded) return error.SkipZigTest;
    var d: Domain = .{};
    var published: std.atomic.Value(u32) = .init(1);
    var freed: std.atomic.Value(bool) = .init(false);
    var saw_freed: std.atomic.Value(bool) = .init(false);
    var stop: std.atomic.Value(bool) = .init(false);

    const Reader = struct {
        fn run(dom: *Domain, p: *std.atomic.Value(u32), f: *std.atomic.Value(bool), bad: *std.atomic.Value(bool), done: *std.atomic.Value(bool)) void {
            while (!done.load(.acquire)) {
                const g = dom.enter();
                // Version 1 is "freed" once the writer finishes; a reader
                // that still sees it must never observe the free.
                if (p.load(.seq_cst) == 1 and f.load(.seq_cst)) bad.store(true, .release);
                dom.exit(g);
            }
        }
    };
    var threads: [4]std.Thread = undefined;
    for (&threads) |*t| t.* = try std.Thread.spawn(.{}, Reader.run, .{ &d, &published, &freed, &saw_freed, &stop });
    for (0..200) |_| {
        published.store(2, .seq_cst);
        d.synchronize();
        freed.store(true, .seq_cst);
        // Reset for the next round: publish 1 again before un-freeing it.
        freed.store(false, .seq_cst);
        published.store(1, .seq_cst);
        d.synchronize();
    }
    stop.store(true, .release);
    for (threads) |t| t.join();
    try std.testing.expect(!saw_freed.load(.acquire));
}
