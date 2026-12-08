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
const outcome_codec = @import("../raft/storage/quepaxa_return_outcome.zig");

pub const encodeOutcome = outcome_codec.encode;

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
                .result => .{ .applied_index = original.index, .rejection = try outcome_codec.decode(original.outcome()) },
            };
        }
    };
}
