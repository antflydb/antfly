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

//! Ordered delivery to the existing shard and metadata state machines. The
//! cursor must represent completion of every mounted apply delegate. A store
//! may use its projection cursor directly when it is the only delegate.
const raft = @import("raft_engine");

pub const QuePaxaApply = struct {
    machine: raft.runtime.storage_iface.StateMachine,
    cursor_ctx: *anyopaque,
    read_cursor: *const fn (*anyopaque, u64) anyerror!u64,

    pub fn appliedIndex(self: *QuePaxaApply, group: u64) !u64 {
        return self.read_cursor(self.cursor_ctx, group);
    }

    pub fn applyEntry(self: *QuePaxaApply, entry: anytype) !void {
        return deliver(self.machine, entry);
    }
};

pub fn deliver(machine: raft.runtime.storage_iface.StateMachine, entry: anytype) !void {
    try machine.applyReady(entry.slot.group, null, &.{committedEntry(entry)}, &.{});
}

pub fn committedEntry(entry: anytype) raft.core.Entry {
    // (configuration, index) is the replay position. Authority to serve
    // reads or run owner-only work is established separately.
    return .{ .term = entry.slot.configuration, .index = entry.slot.index, .data = @constCast(commandBytes(entry)) };
}

pub fn commandBytes(entry: anytype) []const u8 {
    // Duplicate and conflicting requests consume a slot without applying its payload.
    return if (entry.disposition == .execute) entry.content.bytes() else &.{};
}
