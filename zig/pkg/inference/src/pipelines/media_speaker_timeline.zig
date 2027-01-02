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

//! Copy-on-write speaker timelines. Only the last block is mutable; published
//! readers pin blocks independently of cache entries and request allocators.
const std = @import("std");
const speakers = @import("inference_chunker").diarization;
const memory = @import("../runtime/tier/memory.zig");
pub const block_size = 256;
pub const Admission = struct { context: *anyopaque, acquire: *const fn (*anyopaque, usize) anyerror!memory.AdmissionLease };
const Hash = std.crypto.hash.sha2.Sha256;
pub fn hashSpan(hash: *Hash, span: speakers.Span) void {
    var raw: [20]u8 = undefined;
    std.mem.writeInt(i64, raw[0..8], span.start_ns, .little);
    std.mem.writeInt(i64, raw[8..16], span.end_ns, .little);
    std.mem.writeInt(u32, raw[16..20], span.stateWord(), .little);
    hash.update(&raw);
}
pub const Block = struct {
    refs: std.atomic.Value(usize) = .init(1),
    allocator: std.mem.Allocator,
    lease: ?memory.AdmissionLease = null,
    prefix: Hash = .init(.{}),
    /// Union of the speakers in this block and every earlier one.
    speakers_seen: u8 = 0,
    /// Whether this block or an earlier one has an unseparated span.
    unseparated_seen: bool = false,
    spans: [block_size]speakers.Span = undefined,
    fn create(a: std.mem.Allocator, admission: ?Admission) !*Block {
        var lease: ?memory.AdmissionLease = if (admission) |admit| try admit.acquire(admit.context, @sizeOf(Block)) else null;
        errdefer if (lease) |*owned| owned.release();
        const block = try a.create(Block);
        block.* = .{ .allocator = a, .lease = lease };
        return block;
    }
    fn release(self: *Block) void {
        if (self.refs.fetchSub(1, .acq_rel) == 1) {
            const a = self.allocator;
            var lease = self.lease;
            a.destroy(self);
            if (lease) |*owned| owned.release();
        }
    }
};
pub const View = struct {
    blocks: []const *Block,
    count: usize,
    pub fn at(self: View, i: usize) speakers.Span {
        std.debug.assert(i < self.count);
        return self.blocks[i / block_size].spans[i % block_size];
    }
    pub fn prefixDigest(self: View, count: usize) [32]u8 {
        std.debug.assert(count <= self.count);
        if (count == 0) {
            var hash = Hash.init(.{});
            return hash.finalResult();
        }
        const index = (count - 1) / block_size;
        var hash = self.blocks[index].prefix;
        for (self.blocks[index].spans[0 .. count - index * block_size]) |span| hashSpan(&hash, span);
        return hash.finalResult();
    }
    pub fn copy(self: View, a: std.mem.Allocator) !View {
        const blocks = try a.dupe(*Block, self.blocks);
        for (blocks) |block| _ = block.refs.fetchAdd(1, .monotonic);
        return .{ .blocks = blocks, .count = self.count };
    }
    pub fn releaseBlocks(self: View) void {
        for (self.blocks) |block| block.release();
    }
    pub fn deinit(self: View, a: std.mem.Allocator) void {
        self.releaseBlocks();
        a.free(self.blocks);
    }
    pub fn validate(self: View, max_speakers: u8) !void {
        if (self.count > speakers.max_spans or self.blocks.len != (self.count + block_size - 1) / block_size) return error.InvalidSpeakerCheckpoint;
        if (self.count != 0 and self.blocks[self.blocks.len - 1].speakers_seen & ~(speakers.Config{ .max_speakers = max_speakers }).mask() != 0) return error.InvalidSpeakerCheckpoint;
    }
};
/// Read-only geometry from immutable blocks or a decoded checkpoint.
pub const ReadView = union(enum) {
    shared: View,
    flat: []const speakers.Span,

    pub fn len(self: ReadView) usize {
        return switch (self) {
            .shared => |view| view.count,
            .flat => |spans| spans.len,
        };
    }
    pub fn at(self: ReadView, i: usize) speakers.Span {
        return switch (self) {
            .shared => |view| view.at(i),
            .flat => |spans| spans[i],
        };
    }
    /// Union before an exclusive time boundary. Shared blocks already
    /// carry cumulative masks, so only the last partial block is scanned.
    pub fn seenBefore(self: ReadView, end: i64) u8 {
        if (end <= 0) return 0;
        const count = @min(self.len(), self.first(end - 1) + 1);
        const full = if (self == .shared) count / block_size else 0;
        var seen: u8 = if (full == 0) 0 else self.shared.blocks[full - 1].speakers_seen;
        for (full * block_size..count) |i| {
            const span = self.at(i);
            if (span.start_ns >= end) break;
            seen |= span.speakers;
        }
        return seen;
    }

    /// Whether a span starting before `end` heard a voice the diarizer had
    /// no slot for (`speakers.Span.unseparated`).
    pub fn unseparatedBefore(self: ReadView, end: i64) bool {
        if (end <= 0) return false;
        const count = @min(self.len(), self.first(end - 1) + 1);
        const full = if (self == .shared) count / block_size else 0;
        if (full != 0 and self.shared.blocks[full - 1].unseparated_seen) return true;
        for (full * block_size..count) |i| {
            const span = self.at(i);
            if (span.start_ns >= end) break;
            if (span.unseparated) return true;
        }
        return false;
    }

    pub fn coverage(self: ReadView) i64 {
        return if (self.len() == 0) 0 else self.at(self.len() - 1).end_ns;
    }
    const Q = speakers.Queries(ReadView);
    pub const first = Q.first;
    pub const heard = Q.heard;
    pub const label = Q.label;
    pub const turnEnd = Q.turnEnd;
    pub const speakerSpans = Q.speakerSpans;
};

pub const Timeline = struct {
    blocks: std.ArrayList(*Block) = .empty,
    count: usize = 0,
    max_blocks: usize = speakers.max_spans / block_size,
    admission: ?Admission = null,
    backing: std.mem.Allocator = std.heap.smp_allocator,
    pub fn view(self: Timeline) View {
        return .{ .blocks = self.blocks.items, .count = self.count };
    }
    pub fn len(self: Timeline) usize {
        return self.count;
    }
    pub fn at(self: Timeline, i: usize) speakers.Span {
        return self.view().at(i);
    }
    pub fn deinit(self: *Timeline, a: std.mem.Allocator) void {
        self.view().releaseBlocks();
        self.blocks.deinit(a);
        self.blocks = .empty;
        self.count = 0;
    }
    pub fn restore(self: *Timeline, a: std.mem.Allocator, view_: View) !void {
        if (view_.blocks.len > self.max_blocks) return error.ChunkWorkingBudgetExceeded;
        const saved = try view_.copy(a);
        self.deinit(a);
        self.blocks = .fromOwnedSlice(@constCast(saved.blocks));
        self.count = saved.count;
    }
    fn mutableLast(self: *Timeline) !*Block {
        const index = self.blocks.items.len - 1;
        const old = self.blocks.items[index];
        if (old.refs.load(.acquire) == 1) return old;
        const block = try Block.create(self.backing, self.admission);
        block.prefix = old.prefix;
        block.speakers_seen = old.speakers_seen;
        block.unseparated_seen = old.unseparated_seen;
        const n = self.count - index * block_size;
        @memcpy(block.spans[0..n], old.spans[0..n]);
        self.blocks.items[index] = block;
        old.release();
        return block;
    }
    pub fn append(self: *Timeline, a: std.mem.Allocator, span: speakers.Span) !void {
        return self.appendImpl(a, span, true);
    }
    pub fn appendRecorded(self: *Timeline, a: std.mem.Allocator, span: speakers.Span) !void {
        return self.appendImpl(a, span, false);
    }
    fn appendImpl(self: *Timeline, a: std.mem.Allocator, span: speakers.Span, merge: bool) !void {
        if (span.start_ns < 0 or span.end_ns <= span.start_ns) return error.InvalidSpeakerTimeline;
        if (self.count > 0) {
            const last = self.at(self.count - 1);
            if (last.end_ns != span.start_ns) return error.InvalidSpeakerTimeline;
            if (merge and last.sameState(span)) {
                const block = try self.mutableLast();
                block.spans[(self.count - 1) % block_size].end_ns = span.end_ns;
                return;
            }
        } else if (span.start_ns != 0) return error.InvalidSpeakerTimeline;
        if (self.count == speakers.max_spans) return error.SpeakerTimelineTooLarge;
        if (self.count % block_size == 0) {
            if (self.blocks.items.len >= self.max_blocks) return error.ChunkWorkingBudgetExceeded;
            try self.blocks.ensureUnusedCapacity(a, 1);
            const block = try Block.create(self.backing, self.admission);
            if (self.count > 0) {
                const previous = self.blocks.items[self.blocks.items.len - 1];
                block.prefix = previous.prefix;
                for (previous.spans) |item| hashSpan(&block.prefix, item);
                block.speakers_seen = previous.speakers_seen;
                block.unseparated_seen = previous.unseparated_seen;
            }
            self.blocks.appendAssumeCapacity(block);
        }
        const block = try self.mutableLast();
        block.spans[self.count % block_size] = span;
        block.speakers_seen |= span.speakers;
        block.unseparated_seen = block.unseparated_seen or span.unseparated;
        self.count += 1;
    }
    const Q = speakers.Queries(Timeline);
    pub const first = Q.first;
    pub const heard = Q.heard;
    pub const label = Q.label;
    pub const turnEnd = Q.turnEnd;
    pub const speakerSpans = Q.speakerSpans;
};

test "model aware media shared speaker blocks isolate open turns and retain incremental prefix hashes" {
    const a = std.testing.allocator;
    var original = Timeline{ .backing = a };
    defer original.deinit(a);
    for (0..512) |i| try original.append(a, .{ .start_ns = @intCast(i * 10), .end_ns = @intCast((i + 1) * 10), .speakers = @intCast(i % 2 + 1) });
    const saved = try original.view().copy(a);
    defer saved.deinit(a);
    var resumed = Timeline{ .backing = a };
    defer resumed.deinit(a);
    try resumed.restore(a, saved);
    try std.testing.expect(resumed.blocks.items[0] == saved.blocks[0]);
    try std.testing.expect(resumed.blocks.items[1] == saved.blocks[1]);
    try resumed.append(a, .{ .start_ns = 5120, .end_ns = 5130, .speakers = 0b10 });
    try std.testing.expect(resumed.blocks.items[0] == saved.blocks[0]);
    try std.testing.expect(resumed.blocks.items[1] != saved.blocks[1]);
    try std.testing.expectEqual(@as(i64, 5120), saved.at(511).end_ns);
    try std.testing.expectEqual(@as(i64, 5130), resumed.at(511).end_ns);
    try resumed.append(a, .{ .start_ns = 5130, .end_ns = 5140, .speakers = 0b01 });
    for ([_]usize{ 0, 1, 255, 256, 257, 511, 512, 513 }) |count| {
        var hash = Hash.init(.{});
        for (0..count) |i| hashSpan(&hash, resumed.at(i));
        try std.testing.expectEqualSlices(u8, &hash.finalResult(), &resumed.view().prefixDigest(count));
    }
    try saved.validate(2);
    try std.testing.expectError(error.InvalidSpeakerCheckpoint, saved.validate(1));
    const spans = try resumed.speakerSpans(a, 5105, 5135, 0xff);
    defer a.free(spans);
    try std.testing.expectEqual(@as(usize, 3), spans.len);
    try std.testing.expectEqual(@as(i64, 5105), spans[0].start_ns);
    try std.testing.expectEqual(@as(i64, 5135), spans[2].end_ns);
}

test "model aware media speaker block allocation faults release shared roots and writable tails" {
    const Case = struct {
        fn run(a: std.mem.Allocator) !void {
            var timeline_ = Timeline{ .backing = a };
            defer timeline_.deinit(a);
            for (0..257) |i| try timeline_.append(a, .{ .start_ns = @intCast(i), .end_ns = @intCast(i + 1), .speakers = @intCast(i % 2 + 1) });
            const view_ = try timeline_.view().copy(a);
            defer view_.deinit(a);
            var next = Timeline{ .backing = a };
            defer next.deinit(a);
            try next.restore(a, view_);
            try next.append(a, .{ .start_ns = 257, .end_ns = 258, .speakers = 0b01 });
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Case.run, .{});
}

test "model aware media shared speaker blocks keep admission until the last reader releases" {
    const a = std.testing.allocator;
    const Owner = struct {
        controller: memory.AdmissionController = .{},
        fn acquire(raw: *anyopaque, size: usize) !memory.AdmissionLease {
            const self: *@This() = @ptrCast(@alignCast(raw));
            return self.controller.tryAcquire(.cpu, .{ .host_limit_bytes = 1024 * 1024 }, .{ .host_scratch_bytes = size }, false);
        }
    };
    var owner: Owner = .{};
    var timeline_ = Timeline{ .backing = a, .admission = .{ .context = &owner, .acquire = Owner.acquire } };
    defer timeline_.deinit(a);
    try timeline_.append(a, .{ .start_ns = 0, .end_ns = 10, .speakers = 0b01 });
    const saved = try timeline_.view().copy(a);
    defer saved.deinit(a);
    try timeline_.append(a, .{ .start_ns = 10, .end_ns = 20, .speakers = 0b01 });
    try std.testing.expectEqual(@as(usize, @sizeOf(Block) * 2), owner.controller.snapshot().hostTotalBytes());
    timeline_.deinit(a);
    try std.testing.expectEqual(@as(usize, @sizeOf(Block)), owner.controller.snapshot().hostTotalBytes());
}

test "model aware media incremental speaker blocks respect small working budgets" {
    const a = std.testing.allocator;
    var timeline_ = Timeline{ .backing = a, .max_blocks = 1 };
    defer timeline_.deinit(a);
    for (0..block_size) |i| try timeline_.append(a, .{ .start_ns = @intCast(i), .end_ns = @intCast(i + 1), .speakers = @intCast(i % 2 + 1) });
    try std.testing.expectError(error.ChunkWorkingBudgetExceeded, timeline_.append(a, .{ .start_ns = block_size, .end_ns = block_size + 1, .speakers = 0b01 }));
}

test "diarization prefix masks stop at the requested window across block boundaries" {
    const a = std.testing.allocator;
    var timeline = Timeline{ .backing = a };
    defer timeline.deinit(a);
    for (0..block_size + 2) |i| {
        try timeline.appendRecorded(a, .{ .start_ns = @intCast(i), .end_ns = @intCast(i + 1), .speakers = if (i == 0) 1 else if (i == block_size) 2 else if (i > block_size) 4 else 0 });
    }
    const view = ReadView{ .shared = timeline.view() };
    try std.testing.expectEqual(1, view.seenBefore(block_size));
    try std.testing.expectEqual(3, view.seenBefore(block_size + 1));
    try std.testing.expectEqual(7, view.seenBefore(block_size + 2));
}
