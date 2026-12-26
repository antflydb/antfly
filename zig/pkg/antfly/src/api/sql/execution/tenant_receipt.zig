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

//! Private idempotency record, shared by the coordinator and replay model.
const std = @import("std");
const Hash = std.crypto.hash.sha2.Sha256;
const S = []const u8;
pub const Receipt = struct {
    digest: [32]u8,
    rows: usize,

    pub fn init(request: S, scopes: []const S, rows: usize) Receipt {
        var hash = Hash.init(.{});
        hash.update("antfly/tenant-transaction/v1");
        field(&hash, request);
        for (scopes) |scope| field(&hash, scope);
        return .{ .digest = hash.finalResult(), .rows = rows };
    }
    fn field(hash: *Hash, value: S) void {
        var buf: [8]u8 = undefined;
        std.mem.writeInt(u64, &buf, value.len, .big);
        hash.update(&buf);
        hash.update(value);
    }
    pub fn validate(self: Receipt, requested: Receipt) error{VersionConflict}!void {
        if (self.rows != requested.rows or !std.meta.eql(self.digest, requested.digest)) return error.VersionConflict;
    }

    /// Reconcile an attempt without calling the writer again. A competing
    /// retry can win between the initial lookup and predicate validation.
    /// Only a receipt from the atomic commit can establish success.
    pub fn reconcile(self: Receipt, probe: anytype, failure: anyerror) !usize {
        for (0..5) |attempt| {
            if (attempt != 0) probe.pause(@as(u32, 10) << @intCast(attempt - 1)) catch return failure;
            if (probe.read() catch return failure) |saved| {
                try saved.validate(self);
                return saved.rows;
            }
            // Wait for propagation only after a possible submission.
            if (failure != error.SqlMutationOutcomeUnknown) break;
        }
        return failure;
    }
};

test "tenant transaction reconciles a concurrent winner only with the exact receipt" {
    const Probe = struct {
        saved: ?Receipt = null,
        reads: usize = 0,
        visible_after: usize = 1,
        cancelled: bool = false,

        fn read(self: *@This()) !?Receipt {
            self.reads += 1;
            return if (self.reads >= self.visible_after) self.saved else null;
        }

        fn pause(self: *@This(), _: u32) !void {
            if (self.cancelled) return error.Cancelled;
        }
    };
    const expected = Receipt.init("batch", &.{"grant-a"}, 4096);
    var probe = Probe{ .saved = expected };
    try std.testing.expectEqual(@as(usize, 4096), try expected.reconcile(&probe, error.IntentConflict));
    probe = .{ .saved = expected, .visible_after = 3 };
    try std.testing.expectEqual(@as(usize, 4096), try expected.reconcile(&probe, error.SqlMutationOutcomeUnknown));
    try std.testing.expectEqual(@as(usize, 3), probe.reads);
    for ([_]Receipt{ Receipt.init("other", &.{"grant-a"}, 4096), Receipt.init("batch", &.{"grant-b"}, 4096), Receipt.init("batch", &.{"grant-a"}, 1) }) |other| {
        probe = .{ .saved = other };
        try std.testing.expectError(error.VersionConflict, expected.reconcile(&probe, error.SqlMutationOutcomeUnknown));
    }
    probe = .{};
    try std.testing.expectError(error.VersionConflict, expected.reconcile(&probe, error.VersionConflict));
    try std.testing.expectEqual(@as(usize, 1), probe.reads);
    probe = .{};
    try std.testing.expectError(error.SqlMutationOutcomeUnknown, expected.reconcile(&probe, error.SqlMutationOutcomeUnknown));
    try std.testing.expectEqual(@as(usize, 5), probe.reads);
    probe = .{ .cancelled = true };
    try std.testing.expectError(error.SqlMutationOutcomeUnknown, expected.reconcile(&probe, error.SqlMutationOutcomeUnknown));
    try std.testing.expectEqual(@as(usize, 1), probe.reads);
}
