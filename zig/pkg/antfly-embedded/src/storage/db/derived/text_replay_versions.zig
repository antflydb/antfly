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
const mapper = @import("../document_mapper.zig");
const persistent_mod = @import("../../persistent.zig");
const derived_types = @import("derived_types.zig");

pub const TextReplayVersions = struct {
    const Allocator = std.mem.Allocator;
    alloc: Allocator,
    batch: derived_types.DerivedBatch,
    indexed: std.StringHashMapUnmanaged(u64) = .empty,

    pub const Deletes = struct {
        keys: []const []const u8,
        versions: []const u64 = &.{},

        pub fn deinit(self: *Deletes, alloc: Allocator) void {
            if (self.keys.len != 0) alloc.free(self.keys);
            if (self.versions.len != 0) alloc.free(self.versions);
        }
    };

    /// Positions belong to the original journal record. Collectors sort
    /// and filter, and workers may coalesce records or resume mid-record.
    pub fn init(alloc: Allocator, batch: derived_types.DerivedBatch, docs: []mapper.MapperDoc, journal_keys: ?[]const []const u8) !TextReplayVersions {
        var self: TextReplayVersions = .{ .alloc = alloc, .batch = batch };
        errdefer self.deinit();
        // One map for both source matching and subsequent delete suppression.
        // Filtered-out journal keys never need a slot.
        for (docs) |doc| try self.indexed.put(alloc, doc.key, 0);
        if (journal_keys) |keys| {
            for (keys, 0..) |key, i| if (self.indexed.getPtr(key)) |version| {
                if (version.* == 0) version.* = try persistent_mod.DocVersion.of(batch.sequence, i + 1);
            };
        } else {
            var positions: derived_types.TextSourcePositions = .{};
            defer positions.deinit(alloc);
            for (batch.documents) |doc| {
                const position = try positions.of(alloc, doc);
                if (position == 0) continue;
                if (self.indexed.getPtr(doc.key)) |version| {
                    const sequence = if (doc.sequence != 0) doc.sequence else self.keySequence();
                    version.* = try persistent_mod.DocVersion.of(sequence, position);
                }
            }
        }
        for (docs) |*doc| {
            const version = self.indexed.get(doc.key).?;
            if (version == 0) return error.InvalidDocVersion;
            doc.doc_version = version;
        }
        return self;
    }

    pub fn deinit(self: *TextReplayVersions) void {
        self.indexed.deinit(self.alloc);
    }

    fn keySequence(self: *const TextReplayVersions) u64 {
        return if (self.batch.key_sequence != 0) self.batch.key_sequence else self.batch.sequence;
    }

    /// The keys this batch deletes without indexing a new copy, at
    /// their records' versions. A key indexed again needs no delete:
    /// its new copy supersedes the old one.
    pub fn deletesAlloc(self: *TextReplayVersions, delete_keys: []const []const u8) !Deletes {
        var sequences = std.StringHashMapUnmanaged(u64).empty;
        defer sequences.deinit(self.alloc);
        if (self.batch.delete_sequences.len == self.batch.overwritten_doc_keys.len) {
            for (self.batch.overwritten_doc_keys, self.batch.delete_sequences) |key, sequence| if (sequence != 0) try sequences.put(self.alloc, key, sequence);
        }
        if (self.batch.deleted_sequences.len == self.batch.deleted_keys.len) {
            for (self.batch.deleted_keys, self.batch.deleted_sequences) |key, sequence| if (sequence != 0) try sequences.put(self.alloc, key, sequence);
        }
        var keys = std.ArrayListUnmanaged([]const u8).empty;
        errdefer keys.deinit(self.alloc);
        var versions = std.ArrayListUnmanaged(u64).empty;
        errdefer versions.deinit(self.alloc);
        for (delete_keys) |key| {
            if (self.indexed.contains(key)) continue;
            try versions.append(self.alloc, try persistent_mod.DocVersion.of(sequences.get(key) orelse self.keySequence(), 0));
            try keys.append(self.alloc, key);
        }
        const owned_keys = try keys.toOwnedSlice(self.alloc);
        errdefer self.alloc.free(owned_keys);
        return .{ .keys = owned_keys, .versions = try versions.toOwnedSlice(self.alloc) };
    }
};
