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

//! Decode steps of concurrent Whisper windows as shared steps.
//!
//! Each window decodes on its own thread with its own decoder and caches.
//! A greedy step past the prompt posts its row here instead of running
//! alone; the first poster waits briefly for the other windows' rows (every
//! decoder that is stepping), then runs them as one step
//! (`whisper.plannedRowsCached`) and hands each row its result. A row the
//! shared step could not take reports why, and its window runs the step on
//! its own.

const std = @import("std");
const platform = @import("antfly_platform");
const whisper_arch = @import("../architectures/whisper.zig");

/// How long a shared step's first row waits for the other stepping windows'
/// rows. Their decoders post again within microseconds of taking their
/// previous results; a window busy elsewhere (its encoder, its text) is not
/// waited for past this.
pub const gather_ns: u64 = 500 * std.time.ns_per_us;

pub const Rows = struct {
    lock: std.atomic.Mutex = .unlocked,
    /// Windows being transcribed (`enterWindow`): more than one means a
    /// window decodes in shared steps, not pipelined on its own.
    windows: std.atomic.Value(u32) = .init(0),
    /// Decoders whose steps can share (`beginSteps`), under `lock`.
    stepping: usize = 0,
    pending: [whisper_arch.max_batch_rows]*Entry = undefined,
    pending_len: usize = 0,
    /// A poster is gathering or running a shared step, under `lock`.
    leading: bool = false,
    /// Bumped as each shared step publishes its results.
    published: std.atomic.Value(u32) = .init(0),

    /// One window's row of a shared step.
    pub const Entry = struct {
        row: whisper_arch.BatchRow,
        /// The window's decoder (the runner's type).
        owner: *anyopaque,
        result: ?whisper_arch.StepResult = null,
        failed: ?anyerror = null,
        done: bool = false,
    };

    /// Runs `entries` as one step and sets each one's `result` or `failed`.
    /// `leader` is the owner of the entry whose thread runs it.
    pub const Runner = struct {
        context: *anyopaque,
        run: *const fn (context: *anyopaque, entries: []const *Entry) void,
    };

    pub fn enterWindow(self: *Rows) void {
        _ = self.windows.fetchAdd(1, .acq_rel);
    }

    pub fn leaveWindow(self: *Rows) void {
        _ = self.windows.fetchSub(1, .acq_rel);
    }

    /// Other windows are being transcribed beside the caller's.
    pub fn crowded(self: *const Rows) bool {
        return self.windows.load(.acquire) > 1;
    }

    pub fn beginSteps(self: *Rows) void {
        platform.sync.lockYielding(&self.lock);
        defer self.lock.unlock();
        self.stepping += 1;
    }

    pub fn endSteps(self: *Rows) void {
        platform.sync.lockYielding(&self.lock);
        defer self.lock.unlock();
        self.stepping -|= 1;
    }

    /// Whether another decoder steps beside the caller's.
    pub fn shared(self: *Rows) bool {
        platform.sync.lockYielding(&self.lock);
        defer self.lock.unlock();
        return self.stepping > 1;
    }

    /// Post `entry` and wait until a shared step has taken it. False when
    /// the step is full: the caller runs its row alone.
    pub fn step(self: *Rows, entry: *Entry, runner: Runner) bool {
        platform.sync.lockYielding(&self.lock);
        if (self.pending_len == self.pending.len) {
            self.lock.unlock();
            return false;
        }
        self.pending[self.pending_len] = entry;
        self.pending_len += 1;
        while (!entry.done) {
            if (!self.leading) {
                self.leading = true;
                const deadline = platform.time.monotonicNs() + gather_ns;
                while (self.pending_len < @min(self.stepping, self.pending.len) and platform.time.monotonicNs() < deadline) {
                    self.lock.unlock();
                    platform.time.yieldBriefly();
                    platform.sync.lockYielding(&self.lock);
                }
                var taken: [whisper_arch.max_batch_rows]*Entry = undefined;
                const count = self.pending_len;
                @memcpy(taken[0..count], self.pending[0..count]);
                self.pending_len = 0;
                self.lock.unlock();
                runner.run(runner.context, taken[0..count]);
                for (taken[0..count]) |taken_entry| {
                    if (taken_entry.result == null and taken_entry.failed == null) taken_entry.failed = error.NoDecoderOutput;
                }
                platform.sync.lockYielding(&self.lock);
                for (taken[0..count]) |taken_entry| taken_entry.done = true;
                self.leading = false;
                _ = self.published.fetchAdd(1, .release);
                platform.sync.futexWakeShared(@ptrCast(&self.published.raw));
                continue;
            }
            const seen = self.published.load(.acquire);
            self.lock.unlock();
            while (self.published.load(.acquire) == seen) platform.sync.rawFutexWaitShared(@ptrCast(&self.published.raw), seen, 5);
            platform.sync.lockYielding(&self.lock);
        }
        self.lock.unlock();
        return true;
    }
};

test "shared Whisper steps run every posted row once and hand each its own result" {
    const Fake = struct {
        runs: std.atomic.Value(u32) = .init(0),
        rows: std.atomic.Value(u32) = .init(0),
        fn run(context: *anyopaque, entries: []const *Rows.Entry) void {
            const self: *@This() = @ptrCast(@alignCast(context));
            _ = self.runs.fetchAdd(1, .monotonic);
            _ = self.rows.fetchAdd(@intCast(entries.len), .monotonic);
            for (entries) |entry| entry.result = .{ .stats = @splat(@floatFromInt(entry.row.token)) };
        }
    };
    var rows = Rows{};
    var fake = Fake{};
    const threads = 4;
    const steps = 50;
    for (0..threads) |_| rows.beginSteps();
    const Worker = struct {
        fn go(shared: *Rows, runner: *Fake, index: usize) void {
            for (0..steps) |step| {
                var entry = Rows.Entry{ .row = .{ .cache = undefined, .token = @intCast(index * 1000 + step), .request = undefined }, .owner = runner };
                std.debug.assert(shared.step(&entry, .{ .context = runner, .run = Fake.run }));
                std.debug.assert(entry.failed == null);
                std.debug.assert(entry.result.?.stats[0] == @as(f32, @floatFromInt(index * 1000 + step)));
            }
            shared.endSteps();
        }
    };
    var handles: [threads]std.Thread = undefined;
    for (&handles, 0..) |*handle, index| handle.* = try std.Thread.spawn(.{}, Worker.go, .{ &rows, &fake, index });
    for (handles) |handle| handle.join();
    try std.testing.expectEqual(@as(u32, threads * steps), fake.rows.load(.monotonic));
    try std.testing.expect(fake.runs.load(.monotonic) <= threads * steps);
    try std.testing.expectEqual(@as(usize, 0), rows.stepping);
}
