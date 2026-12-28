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
const db_mod = @import("antfly_local_sources").storage_db_selected_root.db;
const db_query_search = @import("antfly_local_sources").storage_db_query_search_exec;
const feature_reads = @import("feature_reads.zig");
const read_gate = @import("read_gate.zig");

fn cleanupTestDir(path: []const u8) void {
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    std.Io.Dir.cwd().deleteTree(io_impl.io(), path) catch {};
}

pub const FeatureDBReads = struct {
    group_id: u64,
    reads: feature_reads.FeatureReads,

    pub fn init(group_id: u64, read_safety_barrier: read_gate.ReadSafetyBarrier) FeatureDBReads {
        return .{
            .group_id = group_id,
            .reads = feature_reads.FeatureReads.init(read_safety_barrier),
        };
    }

    pub fn initCallback(
        group_id: u64,
        callback_requester: *const read_gate.CallbackReadSafetyBarrier,
    ) FeatureDBReads {
        return init(group_id, callback_requester.barrier());
    }

    pub fn lookup(
        self: FeatureDBReads,
        alloc: std.mem.Allocator,
        db: *db_mod.DB,
        key: []const u8,
        opts: db_mod.types.LookupOptions,
    ) !?db_mod.types.LookupResult {
        return try self.lookupWithConsistency(alloc, db, key, opts, .read_index);
    }

    pub fn lookupWithConsistency(
        self: FeatureDBReads,
        alloc: std.mem.Allocator,
        db: *db_mod.DB,
        key: []const u8,
        opts: db_mod.types.LookupOptions,
        consistency: read_gate.ReadConsistency,
    ) !?db_mod.types.LookupResult {
        try self.reads.prepareLookupWithConsistency(self.group_id, key, opts, consistency);
        return try db.lookup(alloc, key, opts);
    }

    pub fn documentArtifactManifestWithConsistency(
        self: FeatureDBReads,
        alloc: std.mem.Allocator,
        db: *db_mod.DB,
        doc_key: []const u8,
        artifact_name: []const u8,
        consistency: read_gate.ReadConsistency,
    ) !?db_mod.types.DocumentArtifactManifest {
        return documentArtifactManifestWithConsistencyControlled(self, alloc, db, doc_key, artifact_name, consistency, .{});
    }

    pub fn documentArtifactManifestWithConsistencyControlled(
        self: FeatureDBReads,
        alloc: std.mem.Allocator,
        db: *db_mod.DB,
        doc_key: []const u8,
        artifact_name: []const u8,
        consistency: read_gate.ReadConsistency,
        opts: db_mod.types.LookupOptions,
    ) !?db_mod.types.DocumentArtifactManifest {
        try self.reads.prepareLookupWithConsistency(self.group_id, doc_key, opts, consistency);
        return try db.getDocumentArtifactManifest(alloc, doc_key, artifact_name);
    }

    pub fn documentArtifactManifestsWithConsistency(
        self: FeatureDBReads,
        alloc: std.mem.Allocator,
        db: *db_mod.DB,
        doc_key: []const u8,
        consistency: read_gate.ReadConsistency,
    ) !db_mod.types.DocumentArtifactManifestList {
        return self.documentArtifactManifestsWithConsistencyControlled(alloc, db, doc_key, consistency, .{});
    }

    pub fn documentArtifactManifestsWithConsistencyControlled(
        self: FeatureDBReads,
        alloc: std.mem.Allocator,
        db: *db_mod.DB,
        doc_key: []const u8,
        consistency: read_gate.ReadConsistency,
        opts: db_mod.types.LookupOptions,
    ) !db_mod.types.DocumentArtifactManifestList {
        try self.reads.prepareLookupWithConsistency(self.group_id, doc_key, opts, consistency);
        return try db.listDocumentArtifactManifests(alloc, doc_key);
    }

    pub fn search(
        self: FeatureDBReads,
        alloc: std.mem.Allocator,
        db: *db_mod.DB,
        req: db_mod.types.SearchRequest,
    ) !db_mod.types.SearchResult {
        return try self.searchWithConsistency(alloc, db, req, .read_index);
    }

    pub fn searchWithConsistency(
        self: FeatureDBReads,
        alloc: std.mem.Allocator,
        db: *db_mod.DB,
        req: db_mod.types.SearchRequest,
        consistency: read_gate.ReadConsistency,
    ) !db_mod.types.SearchResult {
        try self.reads.prepareSearchWithConsistency(self.group_id, req, consistency);
        return try db.search(alloc, req);
    }

    pub fn searchDenseProfiledWithConsistency(
        self: FeatureDBReads,
        alloc: std.mem.Allocator,
        db: *db_mod.DB,
        req: db_mod.types.SearchRequest,
        dense: db_mod.types.DenseKnnQuery,
        consistency: read_gate.ReadConsistency,
    ) !db_query_search.ProfiledDenseSearchResult {
        try self.reads.prepareSearchWithConsistency(self.group_id, req, consistency);
        return try db.searchDenseProfiled(alloc, req, dense);
    }

    pub fn scan(
        self: FeatureDBReads,
        alloc: std.mem.Allocator,
        db: *db_mod.DB,
        from_key: []const u8,
        to_key: []const u8,
        opts: db_mod.types.ScanOptions,
    ) !db_mod.types.ScanResult {
        return try self.scanWithConsistency(alloc, db, from_key, to_key, opts, .read_index);
    }

    pub fn scanWithConsistency(
        self: FeatureDBReads,
        alloc: std.mem.Allocator,
        db: *db_mod.DB,
        from_key: []const u8,
        to_key: []const u8,
        opts: db_mod.types.ScanOptions,
        consistency: read_gate.ReadConsistency,
    ) !db_mod.types.ScanResult {
        try self.reads.prepareScanWithConsistency(self.group_id, from_key, to_key, opts, consistency);
        return try db.scan(alloc, from_key, to_key, opts);
    }

    pub fn scanVisitWithConsistency(
        self: FeatureDBReads,
        alloc: std.mem.Allocator,
        db: *db_mod.DB,
        from_key: []const u8,
        to_key: []const u8,
        opts: db_mod.types.ScanOptions,
        consistency: read_gate.ReadConsistency,
        visitor: db_mod.types.ScanVisitor,
    ) !void {
        try self.reads.prepareScanWithConsistency(self.group_id, from_key, to_key, opts, consistency);
        try db.scanVisit(alloc, from_key, to_key, opts, visitor);
    }
};

test "feature db reads honor per-read consistency" {
    const Recorder = struct {
        group_ids: [3]u64 = .{ 0, 0, 0 },
        contexts: [3][32]u8 = @as([3][32]u8, @splat(@as([32]u8, @splat(0)))),
        context_lens: [3]usize = .{ 0, 0, 0 },
        count: usize = 0,

        fn barrier(self: *@This()) read_gate.ReadSafetyBarrier {
            return .{
                .ptr = self,
                .vtable = &.{
                    .wait_read_safe = waitReadSafe,
                },
            };
        }

        fn waitReadSafe(ptr: *anyopaque, group_id: u64, request_ctx: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (self.count >= self.contexts.len or request_ctx.len > self.contexts[self.count].len) return error.TestUnexpectedResult;
            self.group_ids[self.count] = group_id;
            @memcpy(self.contexts[self.count][0..request_ctx.len], request_ctx);
            self.context_lens[self.count] = request_ctx.len;
            self.count += 1;
        }
    };

    const alloc = std.testing.allocator;
    const path = "/tmp/antfly-feature-db-reads";
    cleanupTestDir(path);

    var db = try db_mod.DB.open(alloc, path, .{});
    defer {
        db.close();
        cleanupTestDir(path);
    }

    try db.batch(.{
        .writes = &.{
            .{
                .key = "doc:a",
                .value = "{\"title\":\"alpha\"}",
            },
        },
        .sync_level = .full_index,
    });

    var recorder = Recorder{};
    const reads = FeatureDBReads.init(77, recorder.barrier());

    var lookup = (try reads.lookupWithConsistency(alloc, &db, "doc:a", .{}, .leader_lease)).?;
    defer lookup.deinit(alloc);

    var scan = try reads.scanWithConsistency(alloc, &db, "doc:a", "doc:z", .{
        .include_documents = false,
        .limit = 10,
    }, .stale);
    defer scan.deinit(alloc);

    var search = try reads.searchWithConsistency(alloc, &db, .{
        .query = .{ .match_all = {} },
        .limit = 1,
        .include_stored = false,
    }, .read_index);
    defer search.deinit();

    try std.testing.expectEqual(@as(usize, 2), recorder.count);
    try std.testing.expectEqual(@as(u64, 77), recorder.group_ids[0]);
    try std.testing.expectEqual(@as(u64, 77), recorder.group_ids[1]);
    try std.testing.expectEqualStrings("enrichment:lookup:leader_lease", recorder.contexts[0][0..recorder.context_lens[0]]);
    try std.testing.expectEqualStrings("enrichment:search:read_index", recorder.contexts[1][0..recorder.context_lens[1]]);
}

test "feature db reads can use callback read safety barrier" {
    const Recorder = struct {
        count: usize = 0,

        fn callback(ctx: ?*anyopaque, _: u64, _: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ctx.?));
            self.count += 1;
        }
    };

    var recorder = Recorder{};
    const callback_barrier = read_gate.CallbackReadSafetyBarrier.init(&recorder, Recorder.callback);
    const reads = FeatureDBReads.initCallback(9, &callback_barrier);
    try reads.reads.prepareLookup(9, "doc:a", .{});
    try std.testing.expectEqual(@as(usize, 1), recorder.count);
}
