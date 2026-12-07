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

// SPDX-License-Identifier: Apache-2.0
//! Admission for a Raft shard carrying a sealed QuePaxa receipt set.
const std = @import("std");
const qp = @import("quepaxa");
const write_contract = @import("../common/replicated_write.zig");
const failure = @import("kernel_error_identity");

/// Persist stable failure identities rather than process-local Zig error IDs.
pub fn encodeOutcome(rejection: ?anyerror) ![4]u8 {
    const status = if (rejection) |err| failure.statusFromError(err) else .ok;
    if (status == .internal) return error.UnsupportedReturnOutcome;
    var bytes: [4]u8 = undefined;
    std.mem.writeInt(u32, &bytes, @backingInt(status), .little);
    return bytes;
}

fn decodeOutcome(bytes: []const u8) !?anyerror {
    if (bytes.len != 4) return error.UnsupportedReturnOutcome;
    const raw = std.mem.readInt(u32, bytes[0..4], .little);
    const status = std.enums.fromInt(failure.Status, raw) orelse return error.UnsupportedReturnOutcome;
    failure.statusToError(status) catch |rejection| {
        if (failure.statusFromError(rejection) != status or status == .internal)
            return error.UnsupportedReturnOutcome;
        return @as(?anyerror, rejection);
    };
    return null;
}

/// Borrow the guarded projection and the ordinary writer for the same mounted
/// group. Only requests already executed by QuePaxa are deduplicated here.
pub fn Writer(comptime Store: type) type {
    return struct {
        alloc: std.mem.Allocator,
        store: *Store,
        group: u64,
        plan: [32]u8,
        next: write_contract.GroupWriter,

        pub fn write(self: *@This(), comptime guarantee: write_contract.Guarantee, command: write_contract.Command) !write_contract.Receipt(guarantee) {
            const value = qp.commandDigest(command.request_id, command.bytes);
            const original = (try self.store.raftReturnReceipt(self.alloc, self.group, self.plan, command.request_id, value)) orelse
                return self.next.write(guarantee, command);
            defer original.deinit(self.alloc);
            return switch (guarantee) {
                .accepted => .{ .accepted_index = original.index },
                .committed => .{ .committed_index = original.index },
                .applied => .{ .applied_index = original.index },
                .result => .{ .applied_index = original.index, .rejection = try decodeOutcome(original.outcome()) },
            };
        }
    };
}
