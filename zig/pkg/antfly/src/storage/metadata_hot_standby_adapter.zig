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
const effects = @import("hot_standby/metadata_effects.zig");
const outbox = @import("antfly_local_sources").storage_db_durable_outbox;

pub fn capture(mirror: policy.AsyncEffectMirror) !port.Identity {
    var identity: port.Identity = .{ .next_lsn = mirror.publisher.nextLsn(), .recovery = undefined };
    if (identity.next_lsn == 0) return error.InvalidMetadataHAEffect;
    mirror.recoveryBinding().encode(&identity.recovery) catch return error.InvalidMetadataHAEffect;
    return identity;
}

const Pending = struct {
    from_lsn: u64,
    payload: []const u8,
    descriptor: chunks.Descriptor,
    recovery: union(enum) {
        bound: outbox.RecoveryBinding,
        released: struct { timeline: u64, epoch: u64 },
    },

    fn decode(raw: []const u8) !Pending {
        // v0.3.12 and v0.3.13-rc.6 prefixed an AFMH effect with three
        // little-endian integers. Its LSN can start with arbitrary bytes.
        // Admit this shape only after checking the complete effect digest.
        if (raw.len >= 28 and std.mem.eql(u8, raw[24..28], effects.legacy_magic)) {
            if (chunks.Descriptor.fromEffect(raw[24..])) |descriptor| {
                const lsn = std.mem.readInt(u64, raw[0..8], .little);
                const timeline = std.mem.readInt(u64, raw[8..16], .little);
                const epoch = std.mem.readInt(u64, raw[16..24], .little);
                if (lsn == 0 or timeline == 0 or epoch == 0) return error.InvalidMetadataHAEffect;
                return .{
                    .from_lsn = lsn,
                    .payload = raw[24..],
                    .descriptor = descriptor,
                    .recovery = .{ .released = .{ .timeline = timeline, .epoch = epoch } },
                };
            } else |_| {}
        }
        const entry = outbox.decodeDurableReplicationOutbox(raw) catch return error.InvalidMetadataHAEffect;
        return .{
            .from_lsn = entry.from_lsn,
            .payload = entry.payload,
            .descriptor = try chunks.Descriptor.fromEffect(entry.payload),
            .recovery = .{ .bound = .{
                .authority = entry.authority orelse return error.InvalidMetadataHAEffect,
                .acknowledgement = entry.acknowledgement,
            } },
        };
    }

    fn expected(self: Pending, mirror: policy.AsyncEffectMirror) !outbox.RecoveryBinding {
        switch (self.recovery) {
            .bound => |binding| return binding,
            .released => |legacy| {
                // A released plaintext outbox cannot certify a new managed
                // publisher. Keep its exact original timeline and epoch.
                const active = mirror.recoveryBinding();
                const authority = active.authority;
                if (authority.timeline_id != legacy.timeline or authority.epoch != legacy.epoch or
                    authority.log_store_id != null or authority.slot_store_id != null)
                    return error.PrimaryFenced;
                return active;
            },
        }
    }
};

pub fn lockTransition(io: std.Io, mirror: policy.AsyncEffectMirror) void {
    if (mirror.transition_mutex) |mutex| @import("antfly_platform").sync.lockYieldingIo(mutex, io);
}

pub fn unlockTransition(mirror: policy.AsyncEffectMirror) void {
    if (mirror.transition_mutex) |mutex| mutex.unlock();
}

fn requirePublisher(mirror: policy.AsyncEffectMirror, expected: outbox.RecoveryBinding, gate: ?policy.WriteGate) !void {
    if (gate) |value| try value.check();
    mirror.requireRecoveryBinding(expected) catch |err| switch (err) {
        error.InvalidHAOutbox => return error.InvalidMetadataHAEffect,
        else => return err,
    };
}

/// The in-process and compiled metadata owners share one append and recovery
/// path. Success transfers the transition lock to the durable deletion.
pub fn publishPendingAndLock(
    alloc: std.mem.Allocator,
    io: std.Io,
    writer: ?policy.WriteGate,
    mirror: policy.AsyncEffectMirror,
    raw: []const u8,
    wait_for_apply: bool,
) !void {
    const pending = try Pending.decode(raw);
    lockTransition(io, mirror);
    var locked = true;
    errdefer if (locked) unlockTransition(mirror);
    const gate = if (writer) |value| value.pinned() else null;
    if (gate) |value| try value.check();
    const binding = try pending.expected(mirror);
    try requirePublisher(mirror, binding, null);
    const primary = try hot_standby_publisher_adapter.runtimePrimary(mirror);
    const options = hot_standby_publisher_adapter.options(mirror);
    var search_from = pending.from_lsn;
    var lsn: u64 = 0;
    var index: u32 = 0;
    while (index < pending.descriptor.chunk_count) : (index += 1) {
        unlockTransition(mirror);
        locked = false;
        const offset = @as(usize, index) * chunks.max_chunk_payload_bytes;
        const end = @min(pending.payload.len, offset + chunks.max_chunk_payload_bytes);
        const frame = try chunks.encodeFrame(alloc, pending.descriptor, index, pending.payload[offset..end]);
        defer alloc.free(frame);
        lockTransition(io, mirror);
        locked = true;
        try requirePublisher(mirror, binding, gate);
        if (search_from > primary.nextLsn()) return error.PrimaryFenced;
        const prior = try primary.findMatchingRecordFromWithCodec(search_from, .metadata_mutation, .binary, frame, 0, 0);
        lsn = prior orelse try primary.append(.{ .kind = .metadata_mutation, .payload_codec = .binary, .shard_id = 0, .table_id = 0, .payload = frame });
        search_from = lsn +| 1;
    }
    if (options.last_lsn) |last| last.store(lsn, .release);
    if (wait_for_apply and options.sync_policy.mode != .async) {
        if (options.sync_wait_fn) |wait| {
            unlockTransition(mirror);
            locked = false;
            try wait(options.sync_wait_ctx orelse return error.HASyncCommitWaitMissingContext, mirror.publisher.ptr, lsn, options.sync_policy);
            lockTransition(io, mirror);
            locked = true;
        }
    }
    try requirePublisher(mirror, binding, gate);
    if (options.sync_policy.mode != .async) {
        const decision = try @import("../replication/hot_standby/commit_gate.zig").evaluate(primary, lsn, options.sync_policy);
        if (!decision.shouldAcknowledge()) return error.HASyncCommitWouldBlock;
    }
}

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
        if (self.mirror) |mirror| lockTransition(self.io_impl.io(), mirror);
    }
    fn unlock(ptr: *anyopaque) void {
        if (cast(ptr).mirror) |mirror| unlockTransition(mirror);
    }
    fn check(ptr: *anyopaque) !void {
        if (cast(ptr).gate) |gate| try gate.check();
    }
    fn identity(ptr: *anyopaque) !port.Identity {
        const mirror = cast(ptr).mirror orelse return error.MetadataHAOutboxPending;
        return capture(mirror);
    }
    fn publishAndLock(ptr: *anyopaque, raw: []const u8, wait_for_apply: bool) !void {
        const self = cast(ptr);
        const mirror = self.mirror orelse return error.MetadataHAOutboxPending;
        return publishPendingAndLock(self.alloc, self.io_impl.io(), self.gate, mirror, raw, wait_for_apply);
    }
};
