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

//! Stable command outcomes carried by a QuePaxa-to-Raft handoff.
const std = @import("std");
const failure = @import("kernel_error_identity");

/// Persist stable failure identities rather than process-local Zig error IDs.
pub fn encode(rejection: ?anyerror) ![4]u8 {
    const status = if (rejection) |err| failure.statusFromError(err) else .ok;
    if (status == .internal) return error.UnsupportedReturnOutcome;
    var bytes: [4]u8 = undefined;
    std.mem.writeInt(u32, &bytes, @backingInt(status), .little);
    return bytes;
}

pub fn decode(bytes: []const u8) !?anyerror {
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

/// Per-slot resolution. A key conflict consumes the slot while the keyed
/// receipt continues to describe the original command.
pub const RowResult = struct {
    bytes: [5]u8,

    pub const success: RowResult = .{ .bytes = @splat(0) };
    pub const conflict: RowResult = .{ .bytes = .{ 1, 0, 0, 0, 0 } };

    pub fn fromRejection(failure_code: ?anyerror) !RowResult {
        if (failure_code == @as(?anyerror, error.RequestConflict)) return conflict;
        return .{ .bytes = .{0} ++ (try encode(failure_code)) };
    }

    pub fn rejection(self: RowResult) !?anyerror {
        if (std.mem.eql(u8, &self.bytes, &conflict.bytes)) return @as(?anyerror, error.RequestConflict);
        if (self.bytes[0] != 0) return error.UnsupportedReturnOutcome;
        return decode(self.bytes[1..]);
    }
};

pub const RowDecision = union(enum) {
    execute,
    reject: RowResult,
    replay: RowResult,
    durable: RowResult,
};
