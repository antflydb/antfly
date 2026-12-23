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

//! Shared extraction inventory comparisons for foreground and replay writers.
const std = @import("std");
const Allocator = std.mem.Allocator;
const Descriptor = @import("execution_resources.zig").DocumentExtractionUnitDescriptor;
const Keys = []const []const u8;

/// Most replacements preserve order, even when all text changes. Compare
/// by ordinal first. On a shift or reorder, build one index of borrowed
/// entries, without copying any keys, descriptors or fingerprints.
fn Membership(comptime Entry: type) type {
    const Context = struct {
        entries: []const Entry,

        // Store four-byte ordinals in the fallback index. Probes can
        // supply either another ordinal or a borrowed external entry.
        fn resolve(self: @This(), query: anytype) *const Entry {
            return if (@TypeOf(query) == u32) &self.entries[query] else query;
        }

        fn key(item: *const Entry) []const u8 {
            return if (Entry == Descriptor) item.key else item.*;
        }

        pub fn hash(self: @This(), query: anytype) u64 {
            return std.hash.Wyhash.hash(0, key(self.resolve(query)));
        }

        pub fn eql(self: @This(), query: anytype, index: u32) bool {
            return same(self.resolve(query), &self.entries[index]);
        }

        fn same(a: *const Entry, b: *const Entry) bool {
            return std.mem.eql(u8, key(a), key(b)) and
                (Entry != Descriptor or std.mem.eql(u8, a.fingerprint, b.fingerprint));
        }
    };
    return struct {
        entries: []const Entry,
        index: std.HashMapUnmanaged(u32, void, Context, 80) = .empty,

        pub fn deinit(self: *@This(), alloc: Allocator) void {
            self.index.deinit(alloc);
        }

        pub fn contains(self: *@This(), alloc: Allocator, position: usize, entry: Entry) !bool {
            if (self.entries.len == 0) return false;
            if (Entry == Descriptor and entry.fingerprint.len == 0) return false;
            const ctx = Context{ .entries = self.entries };
            if (position < self.entries.len and Context.same(&self.entries[position], &entry)) return true;
            if (self.entries.len <= 8) {
                for (self.entries) |*candidate| if (Context.same(candidate, &entry)) return true;
                return false;
            }
            if (self.index.count() == 0) {
                try self.index.ensureTotalCapacityContext(alloc, std.math.cast(u32, self.entries.len) orelse return error.InvalidDocumentExtractionState, ctx);
                for (0..self.entries.len) |i| self.index.putAssumeCapacityContext(@intCast(i), {}, ctx);
            }
            return self.index.containsAdapted(&entry, ctx);
        }
    };
}

pub const Units = Membership(Descriptor);
pub const Members = Membership([]const u8);

const Span = struct {
    first: []const u8 = "",
    last: []const u8 = "",
    count: usize = 0,

    fn include(self: *@This(), key: []const u8) void {
        if (self.count == 0) self.first = key;
        self.last = key;
        self.count += 1;
    }

    fn write(self: Span, writer: *std.Io.Writer, first: *bool, op: []const u8, kind: []const u8, artifact: []const u8, matched: ?bool) !void {
        if (self.count == 0) return;
        if (!first.*) try writer.writeByte(',');
        first.* = false;
        try std.json.Stringify.value(.{
            .op = op,
            .range_kind = kind,
            .artifact_name = artifact,
            .first_key = self.first,
            .last_key = self.last,
            .key_count = self.count,
            .fingerprint_match = matched,
        }, .{ .emit_null_optional_fields = false }, writer);
    }
};

/// Accumulate the manifest operations while deciding which rows the
/// writer will retire. Only the endpoints and counts survive each scan.
pub const Operations = struct {
    keep: Span = .{},
    upsert: Span = .{},
    removed_units: Span = .{},
    removed_chunks: Span = .{},

    pub fn include(self: *@This(), key: []const u8, matched: bool) void {
        if (matched) self.keep.include(key) else self.upsert.include(key);
    }

    pub fn classify(alloc: Allocator, descriptors: []const Descriptor, previous: []const Descriptor) !Operations {
        var prior = Units{ .entries = previous };
        defer prior.deinit(alloc);
        var ops = Operations{};
        for (descriptors, 0..) |unit, i| ops.include(unit.key, try prior.contains(alloc, i, unit));
        return ops;
    }

    pub fn retire(self: *@This(), alloc: Allocator, kind: enum { unit, chunk }, previous: Keys, desired: Keys, sink: anytype) !void {
        var members = Members{ .entries = desired };
        defer members.deinit(alloc);
        const span = if (kind == .unit) &self.removed_units else &self.removed_chunks;
        for (previous, 0..) |key, i| {
            if (try members.contains(alloc, i, key)) continue;
            if (comptime @TypeOf(sink) != @TypeOf(null)) try sink.remove(key);
            span.include(key);
        }
    }

    pub fn append(self: *const @This(), alloc: Allocator, out: *std.ArrayListUnmanaged(u8), artifact: []const u8, chunks: Keys) !void {
        const all_chunks = if (chunks.len == 0) Span{} else Span{ .first = chunks[0], .last = chunks[chunks.len - 1], .count = chunks.len };
        var buffer = std.Io.Writer.Allocating.fromArrayList(alloc, out);
        defer out.* = buffer.toArrayList();
        var first = true;
        self.keep.write(&buffer.writer, &first, "keep", "unit", artifact, true) catch return error.OutOfMemory;
        self.upsert.write(&buffer.writer, &first, "upsert", "unit", artifact, false) catch return error.OutOfMemory;
        all_chunks.write(&buffer.writer, &first, "upsert", "chunk", "derived_chunks", null) catch return error.OutOfMemory;
        self.removed_units.write(&buffer.writer, &first, "delete", "unit", artifact, null) catch return error.OutOfMemory;
        self.removed_chunks.write(&buffer.writer, &first, "delete", "chunk", "derived_chunks", null) catch return error.OutOfMemory;
    }
};

test "producer readiness local receipt migration preserves merge order across shifts and allocation failures" {
    const Case = struct {
        fn run(a: Allocator) !void {
            const old = [_][]const u8{ "a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k" };
            const current = [_][]const u8{ "k", "i", "h", "g", "e", "d", "c", "b", "a", "z" };
            var before: [old.len]Descriptor = undefined;
            var after: [current.len]Descriptor = undefined;
            for (&before, old) |*d, key| d.* = .{ .key = key, .fingerprint = "same" };
            for (&after, current) |*d, key| d.* = .{ .key = key, .fingerprint = "same" };
            after[2].fingerprint = "changed";
            after[6].fingerprint = "";
            var body: std.ArrayList(u8) = .empty;
            defer body.deinit(a);
            var ops = try Operations.classify(a, &after, &before);
            try ops.retire(a, .unit, &old, &current, null);
            try ops.retire(a, .chunk, &old, &current, null);
            try ops.append(a, &body, "asset", &current);
            try std.testing.expect(std.mem.indexOf(u8, body.items, "\"first_key\":\"k\",\"last_key\":\"a\",\"key_count\":7,\"fingerprint_match\":true") != null);
            try std.testing.expect(std.mem.indexOf(u8, body.items, "\"first_key\":\"h\",\"last_key\":\"z\",\"key_count\":3,\"fingerprint_match\":false") != null);
            try std.testing.expectEqual(@as(usize, 2), std.mem.count(u8, body.items, "\"first_key\":\"f\",\"last_key\":\"j\",\"key_count\":2}"));
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Case.run, .{});
}
