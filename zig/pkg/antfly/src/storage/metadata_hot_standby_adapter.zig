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

//! This adapter always executes in the archive that owns the HA Primary.
const hot_standby_publisher_adapter = @import("hot_standby/db_commit.zig");
const std = @import("std");
const policy = @import("antfly_local_sources").storage_db_replication_contract;
const port = @import("metadata_hot_standby_port.zig");
const chunks = @import("hot_standby/metadata_effect_chunks.zig");

pub const Adapter = struct {
    alloc: std.mem.Allocator,
    io_impl: std.Io.Threaded,
    gate: ?policy.WriteGate,
    mirror: ?policy.AsyncEffectMirror,

    pub fn asPort(self: *Adapter) port.Port {
        return .{ .ptr = self, .vtable = &.{ .lock = lock, .unlock = unlock, .check = check, .identity = identity, .publish_and_lock = publishAndLock }, .has_mirror = self.mirror != null };
    }
    fn cast(ptr: *anyopaque) *Adapter {
        return @ptrCast(@alignCast(ptr));
    }
    fn lock(ptr: *anyopaque) !void {
        const self = cast(ptr);
        if (self.mirror) |mirror| if (mirror.transition_mutex) |mutex| {
            @import("antfly_platform").sync.lockYieldingIo(mutex, self.io_impl.io());
        };
    }
    fn unlock(ptr: *anyopaque) void {
        if (cast(ptr).mirror) |mirror| if (mirror.transition_mutex) |mutex| mutex.unlock();
    }
    fn check(ptr: *anyopaque) !void {
        if (cast(ptr).gate) |gate| try gate.check();
    }
    fn identity(ptr: *anyopaque) !port.Identity {
        const mirror = cast(ptr).mirror orelse return error.MetadataHAOutboxPending;
        return .{ .next_lsn = mirror.publisher.nextLsn(), .timeline_id = mirror.publisher.identity().timeline_id, .epoch = mirror.publisher.identity().epoch };
    }
    fn publishAndLock(ptr: *anyopaque, raw: []const u8, wait_for_apply: bool) !void {
        const self = cast(ptr);
        const mirror = self.mirror orelse return error.MetadataHAOutboxPending;
        if (raw.len < 24) return error.InvalidMetadataHAEffect;
        const descriptor = try chunks.Descriptor.fromEffect(raw[24..]);
        try lock(ptr);
        var locked = true;
        errdefer if (locked) unlock(ptr);
        const gate = if (self.gate) |value| value.pinned() else null;
        if (gate) |value| try value.check();
        const same_timeline = std.mem.readInt(u64, raw[8..16], .little) == mirror.publisher.identity().timeline_id and std.mem.readInt(u64, raw[16..24], .little) == mirror.publisher.identity().epoch;
        var search_from = std.mem.readInt(u64, raw[0..8], .little);
        var lsn: u64 = 0;
        var index: u32 = 0;
        while (index < descriptor.chunk_count) : (index += 1) {
            unlock(ptr);
            locked = false;
            const offset = @as(usize, index) * chunks.max_chunk_payload_bytes;
            const end = @min(raw.len - 24, offset + chunks.max_chunk_payload_bytes);
            const frame = try chunks.encodeFrame(self.alloc, descriptor, index, raw[24..][offset..end]);
            defer self.alloc.free(frame);
            try lock(ptr);
            locked = true;
            if (gate) |value| try value.check();
            const prior = if (same_timeline) try (try hot_standby_publisher_adapter.runtimePrimary(mirror)).findMatchingRecordFrom(search_from, .metadata_mutation, frame, 0, 0) else null;
            lsn = prior orelse try (try hot_standby_publisher_adapter.runtimePrimary(mirror)).append(.{ .kind = .metadata_mutation, .payload_codec = .binary, .shard_id = 0, .table_id = 0, .payload = frame });
            search_from = lsn +| 1;
        }
        if (hot_standby_publisher_adapter.options(mirror).last_lsn) |last| last.store(lsn, .release);
        unlock(ptr);
        locked = false;
        if (hot_standby_publisher_adapter.options(mirror).sync_policy.mode != .async) {
            if (wait_for_apply) if (hot_standby_publisher_adapter.options(mirror).sync_wait_fn) |wait| try wait(hot_standby_publisher_adapter.options(mirror).sync_wait_ctx orelse return error.HASyncCommitWaitMissingContext, mirror.publisher.ptr, lsn, hot_standby_publisher_adapter.options(mirror).sync_policy);
            const decision = try @import("../replication/hot_standby/commit_gate.zig").evaluate(try hot_standby_publisher_adapter.runtimePrimary(mirror), lsn, hot_standby_publisher_adapter.options(mirror).sync_policy);
            if (!decision.shouldAcknowledge()) return error.HASyncCommitWouldBlock;
        }
        try lock(ptr);
        locked = true;
        if (gate) |value| try value.check();
    }
};
