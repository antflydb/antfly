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

//! One gate per mounted catalog. A read result is reusable only after a
//! fresh linearizable barrier at the same applied index. Unrelated writes
//! can evict results, but no catalog or outcome change can escape the key.
const std = @import("std");
const reads = @import("../system_catalog/replicated_reads.zig");
const operation = @import("antfly_local_sources").api_operation;
const Call = @import("../system_catalog/server_call.zig").Call;

pub const key = "quepaxa/catalog-ranked-sql-v1";
pub const capability: u64 = 1 << 1;
pub const Action = enum { status, activate, deactivate, drain };
pub const State = struct { epoch: u64 = 0, active: bool = false };

// A fixed-size record allows exact compare-and-set across upgrades and
// preserves the previous epoch across a change of transport generation.
pub const Record = [115]u8;
pub fn encode(binding: [74]u8, generation: ?[32]u8, state: State) Record {
    var bytes: Record = undefined;
    bytes[0..74].* = binding;
    bytes[74..106].* = generation orelse @splat(0);
    std.mem.writeInt(u64, bytes[106..114], state.epoch, .big);
    bytes[114] = @intFromBool(state.active);
    return bytes;
}

pub fn decode(bytes: ?[]const u8, binding: [74]u8, generation: ?[32]u8) !State {
    const raw = bytes orelse return .{};
    if (raw.len != @sizeOf(Record) or raw[114] > 1) return error.InvalidCatalogActivation;
    const epoch = std.mem.readInt(u64, raw[106..114], .big);
    if (epoch == 0) return error.InvalidCatalogActivation;
    return .{ .epoch = epoch, .active = std.mem.eql(u8, raw, &encode(binding, generation, .{ .epoch = epoch, .active = true })) };
}

const Slot = struct {
    mutex: std.Io.Mutex = .init,
    index: u64 = 0,
    name: [512]u8 = undefined,
    name_len: usize = 0,
    value: [4096]u8 = undefined,
    value_len: usize = 0,
};

pub const Gate = struct {
    generation: ?[32]u8 = null,
    // Held shared through projection. Exclusive control operations wait for
    // all previously admitted local snapshots to finish using the catalog.
    readers: std.Io.RwLock = .init,
    tickets: std.atomic.Value(u64) = .init(0),
    batch: std.Io.Mutex = .init,
    through: u64 = 0,
    verified_index: u64 = 0,
    slots: [16]Slot = @splat(.{}),

    pub fn barrier(self: *Gate, group: anytype) !u64 {
        const io = group.peer.io;
        const ticket = @import("../quepaxa/read_ticket.zig").register(&self.tickets);
        try self.batch.lock(io);
        defer self.batch.unlock(io);
        try io.checkCancel();
        // Never let an arrival join a read that began before it arrived.
        // Only publish the high-water mark after a successful quorum.
        if (ticket != null and ticket.? <= self.through) return self.verified_index;
        const cohort = self.tickets.load(.seq_cst);
        const index = try group.activatedRankedBarrier(self.verified_index);
        self.verified_index = index;
        self.through = cohort;
        return index;
    }

    pub fn project(self: *Gate, group: anytype, a: std.mem.Allocator, context: operation.RequestContext, input: Call, index: u64) ![]u8 {
        const cfg = group.peer.log.config;
        // Both authorized selectors depend only on their complete input
        // and the catalog cut. Large keys and bodies bypass retention.
        var buf: [512]u8 = undefined;
        var writer = std.Io.Writer.fixed(&buf);
        switch (input) {
            inline .sql_cast_snapshot, .sql_routine_snapshot => |request, tag| {
                std.json.Stringify.value(.{ .kind = @tagName(tag), .request = request }, .{}, &writer) catch
                    return reads.project(group.store, a, cfg.group, cfg.incarnation, context, input);
            },
            else => unreachable,
        }
        const name = writer.buffered();
        const slot = &self.slots[std.hash.Wyhash.hash(0, name) % self.slots.len];
        try slot.mutex.lock(group.peer.io);
        defer slot.mutex.unlock(group.peer.io);
        try context.ensureActive();
        if (slot.index == index and std.mem.eql(u8, slot.name[0..slot.name_len], name))
            return a.dupe(u8, slot.value[0..slot.value_len]);

        const bytes = try reads.project(group.store, a, cfg.group, cfg.incarnation, context, input);
        errdefer a.free(bytes);
        if (bytes.len <= slot.value.len and index >= slot.index and group.peer.mutex.tryLock()) {
            defer group.peer.mutex.unlock(group.peer.io);
            // Never publish a newer projection under an earlier read cut.
            if (group.peer.log.committed == index) {
                @memcpy(slot.name[0..name.len], name);
                @memcpy(slot.value[0..bytes.len], bytes);
                slot.name_len = name.len;
                slot.value_len = bytes.len;
                slot.index = index;
            }
        }
        return bytes;
    }
};
