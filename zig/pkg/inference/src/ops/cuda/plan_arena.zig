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

//! The planned device arena of CUDA plan forwards.
//!
//! The plan executor brackets each guided forward with
//! `regions.plan_segment.begin_forward` and `end_forward`. Inside one,
//! tensor and operation-scratch allocations go through a `layout.Planner`:
//! the first forward under a key records them, later ones take their planned
//! offsets in one device buffer. Released places are free for the next
//! allocation at once, which is safe because the backend runs on one stream.
//!
//! This is what lets plan segments be captured as CUDA graphs: an allocation
//! from the arena never calls `cuMemAlloc`, which a capture cannot record.
//! `ANTFLY_INFERENCE_PLAN_CUDA_ARENA=0` turns the arena off.

const std = @import("std");
const platform = @import("antfly_platform");
const buffer_mod = @import("buffer.zig");
const layout = @import("../../plan/layout.zig");
const cuda_compute = @import("cuda_compute.zig");
const plan_frame = @import("plan_frame.zig");
const CudaCompute = cuda_compute.CudaCompute;

pub const Stats = layout.Stats;

pub const State = struct {
    lock: std.atomic.Mutex = .unlocked,
    planner: ?layout.Planner = null,
    buffer: buffer_mod.DeviceBuffer = .{},
    /// Recorded behind the stream's work to ask whether the device is idle
    /// (`streamIdle`).
    idle_probe: @import("driver.zig").CUevent = null,
    /// Replayed forwards that parted from their recording, and the first
    /// such divergence of the last one (`divergence`).
    diverged: u64 = 0,
    last_divergence: ?layout.Planner.Divergence = null,
    /// Storage of the results a recorded forward kept past its end (an
    /// escaped slot: state the caller carries into the next forward, such
    /// as a convolution's next history). The arena cannot place them, so
    /// each replay would allocate them as usual, which a relaunched frame
    /// cannot repeat. Each escaped slot of a layout gets two buffers of its
    /// own: a replay takes the first one whose last result was released.
    /// A forward whose result the next forward under the same key still
    /// reads (one key for every decode step) so alternates between the
    /// two, and each side's recordings relaunch (`plan_frame` keys them by
    /// the arena state, which holds which side is live).
    escapes: [max_escapes]Escape = undefined,
    escape_count: usize = 0,
    escape_bytes: usize = 0,
    /// The escapes' liveness at `replayCheckpoint`.
    saved_live: [max_escapes][2]bool = @splat(@splat(false)),
    /// Escapes by forward key and slot, and by their buffers' addresses
    /// (index * 2 + side): a release looks one up for every buffer it frees.
    escape_slots: std.AutoHashMapUnmanaged([2]u64, u32) = .empty,
    escape_addresses: std.AutoHashMapUnmanaged(u64, u32) = .empty,
    /// A forward replay's whole position (`beginSequence`): the planner and
    /// the escapes' liveness, apart from the per-frame checkpoints that
    /// `relaunchFrame` takes inside it (they reuse `saved_live`).
    sequence: ?layout.Planner.Checkpoint = null,
    sequence_live: [max_escapes][2]bool = @splat(@splat(false)),
    sequence_escapes: usize = 0,
    sequence_hash: u64 = 0,
    /// Replays whose arena could not be put back as saved (an escape made
    /// during the sequence, or escapes that disagree after the restore):
    /// the forward's layout was forgotten, so the next one records anew.
    sequence_untrusted: u64 = 0,
};

const Escape = struct {
    key: u64,
    index: usize,
    buffers: [2]buffer_mod.DeviceBuffer,
    live: [2]bool = .{ false, false },
};
const max_escapes = 1024;
/// Escaped slots this large or larger stay ordinary allocations, and the
/// escapes together stay under the total: they are kept for the backend's
/// life. A slot may take up to a quarter of the planned arena (at least
/// 4 MiB), the escapes together a quarter too (at least 64 MiB), so one
/// slot's two buffers can take the whole total. A forward whose result is
/// large beside its arena gets escape storage: a vision tower's projected
/// rows (6.7 MB for 1,098 E2B tokens beside a 455 MB arena) and Whisper's
/// encoder output (1,500 rows: 4.6 MB on small, 7.7 MB on large-v3-turbo,
/// beside arenas whose sixteenth is under 4 MiB). An ordinary allocation is
/// one a relaunched frame cannot repeat ("arena place missed"), so the
/// forward never relaunched.
const min_escape_bytes: usize = 4 << 20;
const min_escape_total: usize = 64 << 20;

fn maxEscapeBytes(arena_bytes: usize) usize {
    return @max(min_escape_bytes, arena_bytes / 4);
}

fn maxEscapeTotal(arena_bytes: usize) usize {
    return @max(min_escape_total, arena_bytes / 4);
}

fn findEscape(state: *State, key: u64, index: usize) ?*Escape {
    const at = state.escape_slots.get(.{ key, index }) orelse return null;
    return &state.escapes[at];
}

/// After a recording: storage for its escaped slots. A slot whose storage
/// is at least the recording's size keeps it; smaller storage with neither
/// side held is replaced. A re-recorded layout can put a larger result at
/// an index (an allocation the earlier recording made inside the forward
/// and this one before it shifts every later index), and a replay handed
/// the earlier, smaller storage wrote past it.
fn provideEscapes(self: *CudaCompute, key: u64) void {
    const state = &self.plan_arena;
    const planner = &state.planner.?;
    var slots: [max_escapes]layout.Planner.EscapedSlot = undefined;
    const count = planner.escapedSlots(key, &slots);
    // The arena this layout needs: a first recording runs before the
    // arena has grown to it.
    const arena_bytes = @max(state.buffer.len, if (planner.layouts.get(key)) |planned| planned.bytes else 0);
    for (slots[0..count]) |slot| {
        if (slot.bytes >= maxEscapeBytes(arena_bytes)) continue;
        if (findEscape(state, key, slot.index)) |escape| {
            if (escape.buffers[0].len >= slot.bytes) continue;
            if (escape.live[0] or escape.live[1]) continue;
            if (state.escape_bytes - 2 * escape.buffers[0].len + 2 * slot.bytes > maxEscapeTotal(arena_bytes)) continue;
            var grown: [2]buffer_mod.DeviceBuffer = .{ .{}, .{} };
            grown[0] = buffer_mod.DeviceBuffer.allocWithPurpose(&self.ctx, slot.bytes, .command_workspace) catch continue;
            grown[1] = buffer_mod.DeviceBuffer.allocWithPurpose(&self.ctx, slot.bytes, .command_workspace) catch {
                grown[0].free(&self.ctx);
                continue;
            };
            const at = state.escape_slots.get(.{ key, slot.index }).?;
            state.escape_bytes = state.escape_bytes - 2 * escape.buffers[0].len + 2 * slot.bytes;
            for (&escape.buffers, grown, 0..) |*buffer, fresh, side| {
                _ = state.escape_addresses.remove(buffer.ptr);
                cuda_compute.retireDeviceBuffer(self, buffer);
                buffer.* = fresh;
                state.escape_addresses.putAssumeCapacity(fresh.ptr, at * 2 + @as(u32, @intCast(side)));
            }
            continue;
        }
        if (state.escape_count == max_escapes) continue;
        if (state.escape_bytes + 2 * slot.bytes > maxEscapeTotal(arena_bytes)) continue;
        var buffers: [2]buffer_mod.DeviceBuffer = .{ .{}, .{} };
        buffers[0] = buffer_mod.DeviceBuffer.allocWithPurpose(&self.ctx, slot.bytes, .command_workspace) catch continue;
        buffers[1] = buffer_mod.DeviceBuffer.allocWithPurpose(&self.ctx, slot.bytes, .command_workspace) catch {
            buffers[0].free(&self.ctx);
            continue;
        };
        const at: u32 = @intCast(state.escape_count);
        const indexed = blk: {
            state.escape_slots.ensureUnusedCapacity(self.allocator, 1) catch break :blk false;
            state.escape_addresses.ensureUnusedCapacity(self.allocator, 2) catch break :blk false;
            break :blk true;
        };
        if (!indexed) {
            for (&buffers) |*buffer| buffer.free(&self.ctx);
            continue;
        }
        state.escape_slots.putAssumeCapacity(.{ key, slot.index }, at);
        for (buffers, 0..) |buffer, side| state.escape_addresses.putAssumeCapacity(buffer.ptr, at * 2 + @as(u32, @intCast(side)));
        state.escapes[state.escape_count] = .{ .key = key, .index = slot.index, .buffers = buffers };
        state.escape_count += 1;
        state.escape_bytes += 2 * slot.bytes;
    }
    noteEscapes(state, arena_bytes);
}

/// Under `ANTFLY_INFERENCE_PLAN_STATS=1`, the escape storage after a
/// recording provided it: slots, bytes held for the backend's life and the
/// caps for this arena, so a model near the total shows it.
fn noteEscapes(state: *const State, arena_bytes: usize) void {
    const value = platform.env.getenv("ANTFLY_INFERENCE_PLAN_STATS") orelse return;
    if (!std.mem.eql(u8, value, "1")) return;
    std.log.info("cuda plan arena: escapes {d} slots, {d} bytes (caps {d} per slot, {d} total, arena {d} bytes)", .{ state.escape_count, state.escape_bytes, maxEscapeBytes(arena_bytes), maxEscapeTotal(arena_bytes), arena_bytes });
}

/// The replay's next allocation from its escaped slot's own storage, the
/// first side whose last result was released.
fn takeEscape(state: *State, planner: *layout.Planner, len: usize) ?u64 {
    if (state.escape_count == 0) return null;
    const index = planner.nextEscaped(len, buffer_mod.DeviceBuffer.allocation_alignment) orelse return null;
    const escape = findEscape(state, planner.key, index) orelse {
        noteEscapeMiss(planner.key, index, len, "no storage", state.escape_count);
        return null;
    };
    const side: usize = if (!escape.live[0]) 0 else if (!escape.live[1]) 1 else {
        noteEscapeMiss(planner.key, index, len, "both sides still held", state.escape_count);
        return null;
    };
    // Storage kept from an earlier layout under this key may be smaller
    // than this one's slot at the same index: the owner allocates it then.
    if (escape.buffers[side].len < len) {
        noteEscapeMiss(planner.key, index, len, "storage smaller than the slot", state.escape_count);
        return null;
    }
    planner.skipEscaped();
    escape.live[side] = true;
    noteEscapeEvent("take", planner.key, index, escape.buffers[side].ptr);
    return escape.buffers[side].ptr;
}

/// Under `ANTFLY_INFERENCE_PLAN_STATS=1`, the first escaped slots a replay
/// could not take from their own storage, and why.
var escape_miss_logged: u8 = 0;
fn noteEscapeMiss(key: u64, index: usize, len: usize, why: []const u8, count: usize) void {
    if (escape_miss_logged >= 16 or !statsLogging()) return;
    escape_miss_logged += 1;
    std.log.info("cuda plan arena: forward {x} escaped slot {d} ({d} bytes): {s} ({d} escapes kept)", .{ key, index, len, why, count });
}

/// Under `ANTFLY_INFERENCE_PLAN_ESCAPE_TRACE=1`, each escape taken and
/// released (the first 400).
var escape_events_logged: u16 = 0;
fn noteEscapeEvent(what: []const u8, key: u64, index: usize, address: u64) void {
    // The first two escaped slots of each forward tell the story.
    if (index > 8 and index != std.math.maxInt(usize)) return;
    if (escape_events_logged >= 3000 or !platform.env.getenvBool("ANTFLY_INFERENCE_PLAN_ESCAPE_TRACE")) return;
    escape_events_logged += 1;
    std.log.info("cuda plan arena escape: {s} forward {x} slot {d} at {x}", .{ what, key, index, address });
}

fn releaseEscape(state: *State, address: u64) bool {
    const code = state.escape_addresses.get(address) orelse return false;
    const escape = &state.escapes[code / 2];
    const side = code % 2;
    if (!escape.live[side]) {
        noteEscapeEvent("release of an idle escape", escape.key, escape.index, address);
        return false;
    }
    escape.live[side] = false;
    noteEscapeEvent("release", escape.key, escape.index, address);
    return true;
}

fn escapesHash(state: *const State) u64 {
    var hasher = std.hash.Wyhash.init(0x657363);
    for (state.escapes[0..state.escape_count]) |escape| hasher.update(&.{ @intFromBool(escape.live[0]), @intFromBool(escape.live[1]) });
    return hasher.final();
}

fn statsLogging() bool {
    const value = platform.env.getenv("ANTFLY_INFERENCE_PLAN_STATS") orelse return false;
    return std.mem.eql(u8, value, "1");
}

fn enabled() bool {
    const value = platform.env.getenv("ANTFLY_INFERENCE_PLAN_CUDA_ARENA") orelse return true;
    return !std.mem.eql(u8, value, "0");
}

/// Under `ANTFLY_INFERENCE_PLAN_STATS=1`, each growth of the arena and the
/// temporary cache beside it.
fn noteGrow(old: usize, new: usize, cache_before: usize, cache_after: usize) void {
    const value = platform.env.getenv("ANTFLY_INFERENCE_PLAN_STATS") orelse return;
    if (!std.mem.eql(u8, value, "1")) return;
    std.log.info("cuda plan arena: grows {d} to {d} bytes; temporary cache {d} to {d} bytes", .{ old, new, cache_before, cache_after });
}

fn compute(ctx: *anyopaque) *CudaCompute {
    return @ptrCast(@alignCast(ctx));
}

const Owner = struct {
    self: *CudaCompute,

    pub fn grow(owner: Owner, bytes: usize) ?u64 {
        const self = owner.self;
        const before = self.temp_buffers.bytes;
        // A replayed forward places what earlier forwards cached as idle
        // temporaries: give back as much of the cache as the arena takes, so
        // the device holds the arena instead of both (the Decider at 8,192
        // tokens held about 1 GiB of each; Whisper large-v3's planned peak
        // stacked the same way). Through the deferred frees, without waiting
        // for the device: a decode step's first replay grows the arena while
        // the step before it runs, and emptying the whole cache with a
        // synchronization (A4B after a 31,775-token prefill: 636 MB) held
        // that replay's launch 9 ms behind the device.
        cuda_compute.retireIdleTemporaries(self, bytes -| self.plan_arena.buffer.len);
        const grown = buffer_mod.DeviceBuffer.allocWithPurpose(&self.ctx, bytes, .command_workspace) catch return null;
        noteGrow(self.plan_arena.buffer.len, bytes, before, self.temp_buffers.bytes);
        var old = self.plan_arena.buffer;
        self.plan_arena.buffer = grown;
        // Growth never synchronizes: the old buffer and the retired cache
        // go to the deferred frees past their budget too, and the next
        // synchronization frees them.
        if (old.ptr != 0) cuda_compute.deferFreeWithoutWait(self, &old);
        // With nothing queued (a request's first forward, an encoder), the
        // frees cost no wait: make them now, so the device does not hold
        // the retired cache beside the arena until the next synchronization.
        if (streamIdle(self)) cuda_compute.synchronizeAndDrainDeferredDeviceFrees(self) catch {};
        return grown.ptr;
    }
};

/// Whether the stream has finished everything queued on it, asked without
/// waiting. False when it cannot tell.
fn streamIdle(self: *CudaCompute) bool {
    const state = &self.plan_arena;
    if (self.ctx.streamCaptureActive() catch true) return false;
    if (state.idle_probe == null) state.idle_probe = self.ctx.createStreamEvent() catch return false;
    self.ctx.recordEvent(state.idle_probe) catch return false;
    return self.ctx.driver.fns.cuEventQuery(state.idle_probe) == @import("driver.zig").CUDA_SUCCESS;
}

/// False while the forward is being recorded: its allocations still go to
/// the allocation cache, which a capture cannot grow.
pub fn beginForward(ctx: *anyopaque, key: u64) bool {
    const self = compute(ctx);
    if (!enabled()) return true;
    const state = &self.plan_arena;
    platform.sync.lockYielding(&state.lock);
    defer state.lock.unlock();
    if (state.planner == null) {
        state.planner = .init(self.allocator, buffer_mod.DeviceBuffer.allocation_alignment);
        // Its layouts back relaunched CUDA graphs (`plan_frame.zig`).
        state.planner.?.relayout_on_miss = true;
    }
    const planner = &state.planner.?;
    planner.begin(key, Owner{ .self = self });
    noteEscapeEvent(if (planner.recording()) "forward begins recording" else if (planner.idle()) "forward begins unplanned" else "forward begins replaying", key, std.math.maxInt(usize), 0);
    if (planner.idle() and planner.hasLayout(key)) noteIdle(planner, key);
    if (planner.recording()) dropIdleArenaForRecording(self);
    return !planner.recording();
}

/// A recorded forward allocates its whole working set as usual, beside the
/// arena: a new shape's recording held both (GLiNER2.5's 8×384 batch: 170
/// MB recorded beside a 198 MB arena). With nothing placed in the arena and
/// the stream idle, its buffer is freed for the recording; the next replay
/// grows it again. A recording queued behind running work (a decode step)
/// keeps the arena: freeing would wait for that work.
fn dropIdleArenaForRecording(self: *CudaCompute) void {
    const state = &self.plan_arena;
    const planner = &state.planner.?;
    if (state.buffer.ptr == 0 or planner.busy() or !streamIdle(self)) return;
    planner.dropBuffer();
    noteGrow(state.buffer.len, 0, self.temp_buffers.bytes, self.temp_buffers.bytes);
    cuda_compute.deferFreeWithoutWait(self, &state.buffer);
    state.buffer = .{};
    cuda_compute.synchronizeAndDrainDeferredDeviceFrees(self) catch {};
}

/// Under `ANTFLY_INFERENCE_PLAN_STATS=1`, the first forwards whose layout
/// could not be replayed (the buffer too small while places are live).
var idle_logged: u8 = 0;
fn noteIdle(planner: *const layout.Planner, key: u64) void {
    if (idle_logged >= 8) return;
    const value = platform.env.getenv("ANTFLY_INFERENCE_PLAN_STATS") orelse return;
    if (!std.mem.eql(u8, value, "1")) return;
    idle_logged += 1;
    std.log.info("cuda plan arena: forward {x} not replayed: buffer {d} bytes, {d} places live", .{ key, planner.stats.buffer_bytes, planner.live.items.len });
}

pub fn endForward(ctx: *anyopaque, keep: bool) void {
    const state = &compute(ctx).plan_arena;
    platform.sync.lockYielding(&state.lock);
    defer state.lock.unlock();
    const planner = if (state.planner) |*planner| planner else return;
    // A sequence the replay never ended is kept as it stands.
    if (state.sequence) |saved| {
        state.sequence = null;
        planner.drop(saved);
    }
    const key = planner.key;
    const recorded = planner.recording();
    noteEscapeEvent(if (keep) "forward ends" else "forward ends, failed", key, std.math.maxInt(usize), 0);
    planner.end(keep);
    if (recorded and keep) provideEscapes(compute(ctx), key);
    if (planner.first_divergence) |parted| {
        planner.first_divergence = null;
        state.diverged += 1;
        state.last_divergence = parted;
        noteDivergence(key, parted);
    }
}

/// The first allocation where the last diverging replay parted from the
/// forward that recorded its layout, and how many replays did. A replay
/// that parts cannot relaunch its frames: its recording must make the same
/// allocations with the same sizes in the same order (route and scratch
/// size chosen from static bounds, `cuda_compute.fixedLayout`).
pub fn divergence(self: *const CudaCompute) struct { count: u64, first: ?layout.Planner.Divergence } {
    return .{ .count = self.plan_arena.diverged, .first = self.plan_arena.last_divergence };
}

/// Under `ANTFLY_INFERENCE_PLAN_STATS=1`, the first replays that parted from
/// their recording: where, why, and which calls asked.
var divergence_logged: u8 = 0;
fn noteDivergence(key: u64, parted: layout.Planner.Divergence) void {
    if (divergence_logged >= 16 or !statsLogging()) return;
    divergence_logged += 1;
    std.log.info("cuda plan arena: forward {x} parted from its recording at allocation {d} ({s}): replay asked {d} bytes in {s}, recording made {d} bytes in {s}", .{ key, parted.index, @tagName(parted.why), parted.requested, parted.replay_tag, parted.recorded, parted.recorded_tag });
}

pub fn forgetForward(ctx: *anyopaque, key: u64) void {
    const state = &compute(ctx).plan_arena;
    platform.sync.lockYielding(&state.lock);
    defer state.lock.unlock();
    if (state.planner) |*planner| planner.forget(key);
}

/// A keyed plan forward opens request high-water reuse of its idle
/// temporaries (`request_high_water.zig`) where the model enabled it: what a
/// replayed forward does not place in the arena, and every allocation of a
/// forward that is unguided or still recorded, stays cached under the
/// forward's in-use peak instead of going back to the driver.
pub fn beginTemporaries(ctx: *anyopaque) bool {
    const self = compute(ctx);
    if (!self.request_high_water.enabled or self.request_high_water.active or self.resident_training_cache or
        self.execution_scope != null or self.debug_cuda_graph_capture_active or self.ctx.debug_graph_capture_active) return false;
    cuda_compute.beginHighWaterRequest(self);
    return self.request_high_water.active;
}

pub fn endTemporaries(ctx: *anyopaque) void {
    cuda_compute.endHighWaterRequest(compute(ctx));
}

pub fn stats(self: *CudaCompute) Stats {
    return if (self.plan_arena.planner) |planner| planner.stats else .{};
}

/// Whether a replayed forward places its allocations in the arena now.
pub fn active(self: *const CudaCompute) bool {
    const planner = if (self.plan_arena.planner) |*planner| planner else return false;
    return !planner.idle();
}

/// A place for an allocation of a replayed forward, or null to allocate it
/// as usual.
var miss_sizes_logged: u8 = 0;

pub fn place(self: *CudaCompute, len: usize) ?buffer_mod.DeviceBuffer {
    const state = &self.plan_arena;
    const planner = if (state.planner) |*planner| planner else return null;
    if (planner.idle()) return null;
    platform.sync.lockYielding(&state.lock);
    defer state.lock.unlock();
    planner.next_tag = @import("../../plan/compute.zig").runningOpName();
    if (takeEscape(state, planner, len)) |address| {
        plan_frame.notePlace(self, len, address);
        return .{ .ptr = address, .len = len, .borrowed = true };
    }
    const address = planner.place(len, buffer_mod.DeviceBuffer.allocation_alignment) orelse {
        plan_frame.notePlaceMissed(self, len, planner.last_miss);
        if (planner.last_miss == .other_size and miss_sizes_logged < 8) if (platform.env.getenv("ANTFLY_INFERENCE_PLAN_STATS")) |value| if (std.mem.eql(u8, value, "1")) {
            miss_sizes_logged += 1;
            var requested: [8]usize = undefined;
            var recorded: [8]usize = undefined;
            planner.recentSizes(&requested, &recorded);
            var ops: [8][]const u8 = @splat("?");
            for (0..8) |back| {
                const position = planner.cursor -| (8 - back);
                if (position < planner.slots.len and position < planner.cursor) ops[back] = planner.slots[position].tag;
            }
            std.log.info("cuda plan arena: allocation {d} in {s} asked {any}, recorded {any} by {s} {s} {s} {s} {s} {s} {s} {s}", .{ planner.cursor -| 1, @import("../../plan/compute.zig").runningOpName(), requested, recorded, ops[0], ops[1], ops[2], ops[3], ops[4], ops[5], ops[6], ops[7] });
        };
        return null;
    };
    plan_frame.notePlace(self, len, address);
    return .{ .ptr = address, .len = len, .borrowed = true };
}

/// An allocation a recorded forward made as usual.
pub fn record(self: *CudaCompute, buffer: buffer_mod.DeviceBuffer, len: usize) void {
    const state = &self.plan_arena;
    const planner = if (state.planner) |*planner| planner else return;
    plan_frame.noteOrdinaryAllocation(self, len);
    if (!planner.recording() or buffer.ptr == 0) return;
    platform.sync.lockYielding(&state.lock);
    defer state.lock.unlock();
    planner.next_tag = @import("../../plan/compute.zig").runningOpName();
    planner.record(buffer.ptr, len, buffer_mod.DeviceBuffer.allocation_alignment);
}

/// True when `buffer` was placed in the arena: its place is free again and
/// it must not be freed. Otherwise a recording notes the release.
pub fn release(self: *CudaCompute, buffer: *buffer_mod.DeviceBuffer) bool {
    const state = &self.plan_arena;
    const planner = if (state.planner) |*planner| planner else return false;
    if (state.escape_count != 0) {
        platform.sync.lockYielding(&state.lock);
        const escaped = releaseEscape(state, buffer.ptr);
        state.lock.unlock();
        if (escaped) {
            plan_frame.noteRelease(self, buffer.ptr);
            buffer.* = .{};
            return true;
        }
    }
    if (!planner.owns(buffer.ptr) and !planner.recording()) {
        plan_frame.noteOrdinaryRelease(self, buffer.len);
        return false;
    }
    platform.sync.lockYielding(&state.lock);
    defer state.lock.unlock();
    if (!planner.release(buffer.ptr)) {
        plan_frame.noteOrdinaryRelease(self, buffer.len);
        return false;
    }
    plan_frame.noteRelease(self, buffer.ptr);
    buffer.* = .{};
    return true;
}

/// The planner's state (`layout.Planner.state`), or null outside a
/// replayed forward.
pub fn plannerState(self: *CudaCompute) ?u64 {
    const state = &self.plan_arena;
    const planner = if (state.planner) |*planner| planner else return null;
    platform.sync.lockYielding(&state.lock);
    defer state.lock.unlock();
    if (planner.idle() or planner.recording()) return null;
    return planner.state() ^ escapesHash(state);
}

/// The planner's replay position, to put back with `replayRestore` or
/// drop with `replayKeep`.
pub fn replayCheckpoint(self: *CudaCompute) ?layout.Planner.Checkpoint {
    const state = &self.plan_arena;
    const planner = if (state.planner) |*planner| planner else return null;
    platform.sync.lockYielding(&state.lock);
    defer state.lock.unlock();
    for (state.escapes[0..state.escape_count], 0..) |escape, index| state.saved_live[index] = escape.live;
    return planner.checkpoint() catch null;
}

pub fn replayRestore(self: *CudaCompute, saved: layout.Planner.Checkpoint) void {
    const state = &self.plan_arena;
    platform.sync.lockYielding(&state.lock);
    defer state.lock.unlock();
    for (state.escapes[0..state.escape_count], 0..) |*escape, index| escape.live = state.saved_live[index];
    state.planner.?.restore(saved);
}

pub fn replayKeep(self: *CudaCompute, saved: layout.Planner.Checkpoint) void {
    self.plan_arena.planner.?.drop(saved);
}

/// Save a replayed forward's whole position for a forward replay
/// (`regions.plan_segment.begin_sequence`). False outside a replayed
/// forward, or when one is already saved.
pub fn beginSequence(ctx: *anyopaque) bool {
    const self = compute(ctx);
    const state = &self.plan_arena;
    const planner = if (state.planner) |*planner| planner else return false;
    platform.sync.lockYielding(&state.lock);
    defer state.lock.unlock();
    if (state.sequence != null or planner.idle() or planner.recording()) return false;
    state.sequence = planner.checkpoint() catch return false;
    for (state.escapes[0..state.escape_count], 0..) |escape, index| state.sequence_live[index] = escape.live;
    state.sequence_escapes = state.escape_count;
    state.sequence_hash = escapesHash(state);
    return true;
}

/// Keep the replay's position, or put back the one `beginSequence` saved:
/// every place, release and escape take or release the relaunched frames
/// made is undone, without waiting for the device (their kernels run
/// before whatever reuses the places, on the one stream).
pub fn endSequence(ctx: *anyopaque, keep: bool) void {
    const self = compute(ctx);
    const state = &self.plan_arena;
    platform.sync.lockYielding(&state.lock);
    defer state.lock.unlock();
    const saved = state.sequence orelse return;
    state.sequence = null;
    const planner = &state.planner.?;
    if (keep) return planner.drop(saved);
    // Escapes made after the save (none should be, while replaying) keep
    // their liveness; the rest go back as they were.
    const escapes = @min(state.escape_count, state.sequence_escapes);
    for (state.escapes[0..escapes], 0..) |*escape, index| escape.live = state.sequence_live[index];
    planner.restore(saved);
    if (state.escape_count != state.sequence_escapes or escapesHash(state) != state.sequence_hash) {
        // What the frames did is not fully undone: the layout is not to be
        // trusted, so the next forward under this key records a new one.
        state.sequence_untrusted += 1;
        planner.forget(planner.key);
    }
}

/// `plannerState` as `regions.plan_segment.arena_state`.
pub fn arenaState(ctx: *anyopaque) ?u64 {
    return plannerState(compute(ctx));
}

/// Take the next planned place, as `place` would, without noting it.
pub fn replayPlace(self: *CudaCompute, len: usize) ?u64 {
    const state = &self.plan_arena;
    const planner = if (state.planner) |*planner| planner else return null;
    platform.sync.lockYielding(&state.lock);
    defer state.lock.unlock();
    if (takeEscape(state, planner, len)) |address| return address;
    return planner.place(len, buffer_mod.DeviceBuffer.allocation_alignment);
}

/// Free a planned place, as `release` would, without noting it.
pub fn replayRelease(self: *CudaCompute, address: u64) bool {
    const state = &self.plan_arena;
    const planner = if (state.planner) |*planner| planner else return false;
    platform.sync.lockYielding(&state.lock);
    defer state.lock.unlock();
    if (releaseEscape(state, address)) return true;
    return planner.owns(address) and planner.release(address);
}

pub fn deinit(self: *CudaCompute) void {
    const state = &self.plan_arena;
    var busy = false;
    if (state.planner) |*planner| {
        if (state.sequence) |saved| planner.drop(saved);
        state.sequence = null;
        busy = planner.busy();
        planner.deinit();
        state.planner = null;
    }
    // Tensors that outlive the backend keep pointing at the buffer; they
    // release it as borrowed storage.
    if (!busy and state.buffer.ptr != 0) cuda_compute.retireDeviceBuffer(self, &state.buffer);
    if (state.idle_probe != null) self.ctx.destroyEventChecked(&state.idle_probe) catch {};
    // A result still held outside the backend keeps its storage.
    for (state.escapes[0..state.escape_count]) |*escape| for (&escape.buffers, escape.live) |*buffer, live| if (!live) cuda_compute.retireDeviceBuffer(self, buffer);
    state.escape_count = 0;
    state.escape_slots.deinit(self.allocator);
    state.escape_addresses.deinit(self.allocator);
    state.buffer = .{};
}

test "a replay takes escape storage only when it holds the slot's size" {
    const allocator = std.testing.allocator;
    var planner = layout.Planner.init(allocator, buffer_mod.DeviceBuffer.allocation_alignment);
    defer planner.deinit();
    const Owner0 = struct {
        pub fn grow(_: *@This(), _: usize) ?u64 {
            return 1 << 40;
        }
    };
    var owner: Owner0 = .{};
    const key = 7;
    // A recording whose one allocation outlives the forward: an escaped slot.
    planner.begin(key, &owner);
    planner.record(0x1000_0000, 4096, buffer_mod.DeviceBuffer.allocation_alignment);
    planner.end(true);
    var state: State = .{};
    defer state.escape_slots.deinit(allocator);
    try state.escape_slots.put(allocator, .{ key, 0 }, 0);
    // Storage an earlier layout under the key sized at 1,024 bytes.
    state.escapes[0] = .{ .key = key, .index = 0, .buffers = .{ .{ .ptr = 0x2000_0000, .len = 1024 }, .{ .ptr = 0x3000_0000, .len = 1024 } } };
    state.escape_count = 1;

    planner.begin(key, &owner);
    try std.testing.expectEqual(@as(?u64, null), takeEscape(&state, &planner, 4096));
    try std.testing.expect(!state.escapes[0].live[0] and !state.escapes[0].live[1]);
    planner.end(true);

    // Storage of the slot's size is taken.
    state.escapes[0].buffers = .{ .{ .ptr = 0x2000_0000, .len = 4096 }, .{ .ptr = 0x3000_0000, .len = 4096 } };
    planner.begin(key, &owner);
    try std.testing.expectEqual(@as(?u64, 0x2000_0000), takeEscape(&state, &planner, 4096));
    try std.testing.expect(state.escapes[0].live[0]);
    planner.end(true);
}

test "CUDA plan arena escape bounds follow the planned arena" {
    // Small forwards keep the flat floors.
    try std.testing.expectEqual(min_escape_bytes, maxEscapeBytes(0));
    try std.testing.expectEqual(min_escape_total, maxEscapeTotal(16 << 20));
    // A 1,098-token E2B tower: 6,746,112 projected bytes beside a 455 MB
    // arena get escape storage, both sides within the total.
    const tower_arena: usize = 455_362_560;
    try std.testing.expect(6_746_112 < maxEscapeBytes(tower_arena));
    try std.testing.expect(2 * 6_746_112 <= maxEscapeTotal(tower_arena));
    // Whisper small's encoder output, just over the 4 MiB floor, beside a
    // small arena (a sixteenth of it is under the floor): escape storage.
    const encoder_arena: usize = 40 << 20;
    try std.testing.expect(encoder_arena / 16 < min_escape_bytes);
    try std.testing.expect(4_608_000 < maxEscapeBytes(encoder_arena));
    try std.testing.expect(2 * 4_608_000 <= maxEscapeTotal(encoder_arena));
}
