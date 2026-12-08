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

/// The identity of one logical write within an enrolled Raft range.
pub const Operation = struct {
    observed_index: u64,
    principal: [16]u8,
    id: [16]u8,
    /// Excludes the transient preimage, Raft term and source clock.
    intent_digest: [32]u8,

    pub const retention_positions: u64 = 64 * 1024;
    pub const identity_len = 8 + 16 + 16;
    pub const wire_len = identity_len + 32;

    pub fn validate(self: Operation) !void {
        if (std.mem.allEqual(u8, &self.principal, 0) or std.mem.allEqual(u8, &self.id, 0) or
            std.mem.allEqual(u8, &self.intent_digest, 0)) return error.InvalidManagedApplyIdentity;
    }

    pub fn writeIdentity(self: Operation, out: *[identity_len]u8) void {
        std.mem.writeInt(u64, out[0..8], self.observed_index, .big);
        out[8..24].* = self.principal;
        out[24..40].* = self.id;
    }

    pub fn encode(self: Operation, out: *[wire_len]u8) void {
        self.writeIdentity(out[0..identity_len]);
        out[identity_len..].* = self.intent_digest;
    }

    pub fn decode(bytes: *const [wire_len]u8) !Operation {
        const result: Operation = .{
            .observed_index = std.mem.readInt(u64, bytes[0..8], .big),
            .principal = bytes[8..24].*,
            .id = bytes[24..40].*,
            .intent_digest = bytes[identity_len..].*,
        };
        try result.validate();
        return result;
    }
};
