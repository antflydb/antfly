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

//! One native turn of an offline migration or field-key rotation. The only
//! durable cursor is the one in the encrypted candidate. On retry the caller
//! supplies a fresh time budget and the last acknowledged row count.
const std = @import("std");
const Token = @import("antfly_cancellation").CancellationToken;

const maximum_batch_bytes = 2 * 1024 * 1024;

pub const Limits = struct {
    timeout_ms: ?u32 = null,
    max_batch_bytes: ?u32 = null,

    pub fn start(limits: Limits, io: std.Io) !Work {
        const bytes = limits.max_batch_bytes orelse maximum_batch_bytes;
        if (bytes == 0 or bytes > maximum_batch_bytes) return error.InvalidArgument;
        var result: Work = .{ .batch_bytes = bytes };
        if (limits.timeout_ms) |ms| {
            if (ms == 0) return error.InvalidArgument;
            const now = std.Io.Clock.awake.now(io).nanoseconds;
            result.deadline = .{ .io = io, .ns = now +| @as(i96, ms) * std.time.ns_per_ms };
        }
        return result;
    }
};

pub const Work = struct {
    batch_bytes: usize = maximum_batch_bytes,
    deadline: ?struct { io: std.Io, ns: i96 } = null,

    fn expired(self: *const Work) bool {
        const end = self.deadline orelse return false;
        return std.Io.Clock.awake.now(end.io).nanoseconds >= end.ns;
    }

    pub fn check(self: *const Work) !void {
        if (self.expired()) return error.Canceled;
    }

    /// Borrow only for a synchronous scan, hash or import call. Long readers
    /// use the same cancellation protocol as ordinary backup and restore.
    pub fn cancellation(self: *const Work) Token {
        if (self.deadline == null) return .none;
        return .{ .ptr = self, .is_cancelled_fn = struct {
            fn canceled(raw: *const anyopaque) bool {
                const work: *const Work = @ptrCast(@alignCast(raw));
                return work.expired();
            }
        }.canceled };
    }

    /// Account for both the retained primary key and the encoded record.
    /// An indivisible row must fit even when the batch is empty.
    pub fn needsFlush(self: *const Work, pending: usize, key: usize, ciphertext: usize) !bool {
        try self.check();
        if (key > self.batch_bytes or ciphertext > self.batch_bytes - key) return error.ProtectedFieldTooLarge;
        return pending > self.batch_bytes - key - ciphertext;
    }
};

test "managed copy work shares cancellation and accounts for one ciphertext batch" {
    const t = std.testing;
    try t.expectError(error.InvalidArgument, (Limits{ .timeout_ms = 0 }).start(t.io));
    try t.expectError(error.InvalidArgument, (Limits{ .max_batch_bytes = 0 }).start(t.io));
    try t.expectError(error.InvalidArgument, (Limits{ .max_batch_bytes = maximum_batch_bytes + 1 }).start(t.io));
    const plain = try (Limits{ .max_batch_bytes = 12 }).start(t.io);
    try plain.cancellation().check();
    try t.expect(!try plain.needsFlush(4, 2, 6));
    try t.expect(try plain.needsFlush(5, 2, 6));
    try t.expectError(error.ProtectedFieldTooLarge, plain.needsFlush(0, 2, 11));
    try t.expectError(error.ProtectedFieldTooLarge, plain.needsFlush(0, std.math.maxInt(usize), 1));
    var work = try (Limits{ .timeout_ms = std.math.maxInt(u32) }).start(t.io);
    const token = work.cancellation();
    try token.check();
    work.deadline.?.ns = std.math.minInt(i96);
    try t.expectError(error.Canceled, work.check());
    try t.expectError(error.Canceled, token.check());
    try t.expectError(error.Canceled, work.needsFlush(0, 1, 1));
}
