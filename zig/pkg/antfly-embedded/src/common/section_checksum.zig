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

/// Verify an immutable byte range once. A completed result needs only one
/// atomic load. Independent sections have independent wait queues.
pub const SectionChecksum = struct {
    pub const valid: u8 = 1;
    pub const invalid: u8 = 2;
    mutex: std.Io.Mutex = .init,

    pub fn verify(self: *SectionChecksum, state: *std.atomic.Value(u8), source: anytype, bytes: []const u8, expected: u32) error{CrcMismatch}!void {
        switch (state.load(.acquire)) {
            valid => return,
            invalid => return error.CrcMismatch,
            else => {},
        }
        const io: std.Io = if (@import("builtin").os.tag == .freestanding) .failing else std.Io.Threaded.global_single_threaded.io();
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        switch (state.load(.acquire)) {
            valid => return,
            invalid => return error.CrcMismatch,
            else => {},
        }
        const matches = source.hash(bytes) == expected;
        state.store(if (matches) valid else invalid, .release);
        if (!matches) return error.CrcMismatch;
    }
};

test "concurrent readers share successful and failed immutable checksums" {
    const Probe = struct {
        checksum: SectionChecksum = .{},
        state: std.atomic.Value(u8) = .init(0),
        entered: std.Io.Event = .unset,
        release: std.Io.Event = .unset,
        second_started: std.Io.Event = .unset,
        calls: std.atomic.Value(u32) = .init(0),
        expected: u32,

        pub fn hash(self: *@This(), bytes: []const u8) u32 {
            _ = self.calls.fetchAdd(1, .monotonic);
            self.entered.set(std.testing.io);
            self.release.waitUncancelable(std.testing.io);
            return bytes[0];
        }

        fn read(self: *@This(), second: bool, mismatch: *bool) void {
            if (second) self.second_started.set(std.testing.io);
            self.checksum.verify(&self.state, self, "a", self.expected) catch {
                mismatch.* = true;
            };
        }
    };
    for ([_]u32{ 'a', 'b' }) |expected| {
        var p: Probe = .{ .expected = expected };
        var failed: [3]bool = @splat(false);
        const first = try std.Thread.spawn(.{}, Probe.read, .{ &p, false, &failed[0] });
        p.entered.waitUncancelable(std.testing.io);
        const second = std.Thread.spawn(.{}, Probe.read, .{ &p, true, &failed[1] }) catch |err| {
            p.release.set(std.testing.io);
            first.join();
            return err;
        };
        p.second_started.waitUncancelable(std.testing.io);
        // The contended mutex state proves the second reader reached the
        // verification path while the first one still owns the cold bytes.
        const start = std.Io.Clock.awake.now(std.testing.io);
        var contended = false;
        while (start.durationTo(std.Io.Clock.awake.now(std.testing.io)).toMilliseconds() < 2000) {
            if (p.checksum.mutex.state.load(.acquire) == .contended) {
                contended = true;
                break;
            }
            std.Io.sleep(std.testing.io, .fromMilliseconds(1), .awake) catch break;
        }
        p.release.set(std.testing.io);
        first.join();
        second.join();
        // The owner published before the waiting reader completed.
        p.checksum.verify(&p.state, &p, "a", expected) catch {
            failed[2] = true;
        };
        try std.testing.expectEqual(@as(u32, 1), p.calls.load(.acquire));
        try std.testing.expect(contended);
        try std.testing.expectEqual(expected != 'a', failed[0]);
        try std.testing.expectEqual(expected != 'a', failed[1]);
        try std.testing.expectEqual(expected != 'a', failed[2]);
    }
}
