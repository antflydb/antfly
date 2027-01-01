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

//! Prepared point-addressed coverage layout for an ordered producer epoch.
//! Old replica-local marker generations are never scanned into distributed
//! authority. An epoch starts empty and its ordered publications establish
//! coverage while the baseline cursor establishes the required obligations.
const std = @import("std");
const keys = @import("../internal_keys.zig");
const inventory = @import("artifact_inventory.zig");
const epoch = @import("artifact_coverage_epoch.zig");

pub const Layout = struct {
    arena: std.heap.ArenaAllocator,
    entries: []Entry,
    const Entry = struct { prefix: []const u8, counters: [3][]const u8 };
    pub const outcomes = [_][]const u8{ "produced", "skipped", "terminal_failed" };

    pub fn prepare(alloc: std.mem.Allocator, catalogs: inventory.Catalogs, authority: @import("artifact_publication.zig").Authority) !Layout {
        var arena = std.heap.ArenaAllocator.init(alloc);
        errdefer arena.deinit();
        const owned = arena.allocator();
        if (catalogs.indexes.len == 0) return .{ .arena = arena, .entries = &.{} };
        const configs = try @import("catalog/index_manager.zig").deserializeCatalog(owned, catalogs.indexes);
        var entries: std.ArrayList(Entry) = .empty;
        for (configs) |config| {
            if (config.kind != .dense_vector and config.kind != .sparse_vector and config.kind != .graph and config.kind != .full_text) continue;
            const generation = keys.derivedCoverageGenerationForConfig(config.coverage_generation, config.config_json);
            var entry: Entry = .{ .prefix = try epoch.markerPrefix(owned, authority, config.name, generation), .counters = undefined };
            for (outcomes, 0..) |outcome, i| entry.counters[i] = try epoch.counter(owned, authority, config.name, generation, outcome);
            try entries.append(owned, entry);
        }
        return .{ .arena = arena, .entries = entries.items };
    }

    pub fn deinit(self: *Layout) void {
        self.arena.deinit();
    }

    const Reason = enum { publication, primary_delete, retained_delete };

    /// A range shrink already removed retained documents from the counters.
    /// Scrubbing their physical rows still withdraws this epoch's markers.
    pub fn retirePrimary(self: *const Layout, alloc: std.mem.Allocator, txn: anytype, document: []const u8) !void {
        if (self.entries.len == 0) return;
        const ranges = @import("range_state.zig");
        const raw = txn.get(ranges.range_key) catch |err| switch (err) {
            error.NotFound => return self.retire(alloc, txn, document),
            else => return err,
        };
        if ((try ranges.decodeRangeBorrowed(raw)).contains(document)) return self.retire(alloc, txn, document);
        return self.removeMarkers(alloc, txn, document, .retained_delete);
    }

    /// Guarded rollback has its own proof that these outcomes were counted.
    pub fn retire(self: *const Layout, alloc: std.mem.Allocator, txn: anytype, document: []const u8) !void {
        return self.removeMarkers(alloc, txn, document, .primary_delete);
    }

    /// Withdraw outcomes even without a physical artifact (skips and failures).
    fn removeMarkers(self: *const Layout, alloc: std.mem.Allocator, txn: anytype, document: []const u8, comptime reason: Reason) !void {
        for (self.entries) |entry| {
            const marker = try alloc.alloc(u8, entry.prefix.len + keys.encodedComponentLen(document));
            defer alloc.free(marker);
            @memcpy(marker[0..entry.prefix.len], entry.prefix);
            _ = keys.encodeComponent(marker[entry.prefix.len..], document);
            try transition(txn, marker, entry.counters, null, reason);
        }
    }

    pub fn transition(txn: anytype, marker: []const u8, counters: [3][]const u8, target: ?usize, comptime reason: Reason) !void {
        const previous_raw = txn.get(marker) catch |err| switch (err) {
            error.NotFound => null,
            else => return err,
        };
        const previous: ?usize = if (previous_raw) |raw| for (outcomes, 0..) |name, index| {
            if (std.mem.eql(u8, name, raw)) break index;
        } else return error.InvalidDerivedCoverageOutcome else null;
        if (reason != .publication and previous == null) return;
        var counts: [3]u64 = undefined;
        for (counters, 0..) |counter, index| {
            const raw = txn.get(counter) catch |err| switch (err) {
                error.NotFound => return error.ArtifactCoverageBaselinePending,
                else => return err,
            };
            counts[index] = try keys.decodeDerivedCoverageOutcomeCount(raw);
        }
        // Even an unchanged marker needs a complete accounting baseline.
        // Otherwise an old marker can certify a new publication while its
        // generation is still missing the counters required for drain/seal.
        if (reason == .retained_delete) return txn.delete(marker);
        if (previous == target) return;
        for (counts, 0..) |old_count, index| {
            if (previous != index and target != index) continue;
            var count = old_count;
            if (previous == index) count = std.math.sub(u64, count, 1) catch return error.InvalidDerivedCoverageCounter;
            if (target == index) count = std.math.add(u64, count, 1) catch return error.InvalidDerivedCoverageCounter;
            var encoded: [8]u8 = undefined;
            std.mem.writeInt(u64, &encoded, count, .little);
            try txn.put(counters[index], &encoded);
        }
        if (target) |index| try txn.put(marker, outcomes[index]) else try txn.delete(marker);
    }

    pub fn initializeEmpty(self: *const Layout, txn: anytype) !bool {
        var complete = true;
        for (self.entries) |entry| {
            var counts: [3]?u64 = @splat(null);
            for (entry.counters, 0..) |key, i| {
                const raw = txn.get(key) catch |err| switch (err) {
                    error.NotFound => continue,
                    else => return err,
                };
                counts[i] = try keys.decodeDerivedCoverageOutcomeCount(raw);
            }
            if (counts[0] != null and counts[1] != null and counts[2] != null) continue;
            var cursor = try txn.openPhysicalCursorAdapter();
            const first = cursor.seekAtOrAfter(entry.prefix) catch |err| {
                cursor.close();
                return err;
            };
            const populated = if (first) |item| std.mem.startsWith(u8, item.key, entry.prefix) else false;
            cursor.close();
            if (populated) {
                complete = false;
                continue;
            }
            // Partial preexisting counters must agree with the empty range.
            for (counts) |count| if (count != null and count.? != 0) return error.InvalidDerivedCoverageCounter;
            const zero: [8]u8 = @splat(0);
            for (entry.counters, counts) |key, count| if (count == null) {
                try txn.put(key, &zero);
            };
        }
        return complete;
    }
};
