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
const Allocator = std.mem.Allocator;
const ByteRange = @import("byte_range.zig").ByteRange;
const keys = @import("internal_keys.zig");
const lock = @import("antfly_platform").sync.lockYielding;

pub const Scope = struct {
    range: ByteRange,
    members: bool,

    pub fn contains(self: Scope, alloc: Allocator, key: []const u8) !bool {
        if (self.members and (keys.isChunkArtifactRecordKey(key) or keys.isDocumentUnitArtifactRecordKey(key) or keys.isAssetArtifactKey(key))) {
            const owner = (try keys.decodeDocumentComponentAlloc(alloc, key)) orelse return error.InvalidSegment;
            defer alloc.free(owner);
            return self.range.contains(owner);
        }
        return self.range.contains(key);
    }
};

/// One cached ownership projection per immutable physical segment. Retained
/// readers can finish against the previous range while a split replaces it.
/// Tombstones remain independent, matching IndexSnapshot.scoringDocCount.
pub const Cache = struct {
    mutex: std.atomic.Mutex = .unlocked,
    current: ?*Projection = null,

    pub fn deinit(self: *Cache) void {
        if (self.current) |p| p.release();
    }

    pub fn get(self: *Cache, scope: Scope) ?*Projection {
        lock(&self.mutex);
        defer self.mutex.unlock();
        const p = self.current orelse return null;
        if (p.scope.members != scope.members or !std.mem.eql(u8, p.scope.range.start, scope.range.start) or
            !std.mem.eql(u8, p.scope.range.end, scope.range.end)) return null;
        _ = p.refs.fetchAdd(1, .monotonic);
        return p;
    }

    pub fn publish(self: *Cache, p: *Projection) void {
        lock(&self.mutex);
        const old = self.current;
        _ = p.refs.fetchAdd(1, .monotonic);
        self.current = p;
        self.mutex.unlock();
        if (old) |previous| previous.release();
    }
};

pub const Projection = struct {
    alloc: Allocator,
    scope: Scope,
    refs: std.atomic.Value(u32) = .init(1),
    count: u32 = 0,
    mixed: ?std.DynamicBitSetUnmanaged = null,
    mutex: std.atomic.Mutex = .unlocked,
    lengths: std.StringHashMapUnmanaged(u64) = .empty,

    pub fn create(a: Allocator, scope: Scope) !*Projection {
        const p = try a.create(Projection);
        errdefer a.destroy(p);
        const start = try a.dupe(u8, scope.range.start);
        errdefer a.free(start);
        p.* = .{ .alloc = a, .scope = .{ .members = scope.members, .range = .{ .start = start, .end = try a.dupe(u8, scope.range.end) } } };
        return p;
    }

    pub fn release(self: *Projection) void {
        if (self.refs.fetchSub(1, .acq_rel) != 1) return;
        const a = self.alloc;
        if (self.mixed) |*mask| mask.deinit(a);
        var names = self.lengths.keyIterator();
        while (names.next()) |name| a.free(name.*);
        self.lengths.deinit(a);
        self.scope.range.deinit(a);
        a.destroy(self);
    }

    pub fn contains(self: *const Projection, doc: u32) bool {
        return if (self.mixed) |mask| mask.isSet(doc) else self.count != 0;
    }

    pub fn length(self: *Projection, field: []const u8) ?u64 {
        lock(&self.mutex);
        defer self.mutex.unlock();
        return self.lengths.get(field);
    }

    /// Only fields actually present in the segment are admitted.
    pub fn rememberLength(self: *Projection, field: []const u8, value: u64) !void {
        lock(&self.mutex);
        defer self.mutex.unlock();
        if (self.lengths.contains(field)) return;
        const key = try self.alloc.dupe(u8, field);
        errdefer self.alloc.free(key);
        try self.lengths.put(self.alloc, key, value);
    }
};
