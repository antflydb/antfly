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

//! Parsed listing metadata of managed model directories, reused while their
//! publication generation is unchanged.
//!
//! A request path that binds a model consults its listing manifest several
//! times (binding preflight, verification before and after execution, option
//! validation). Each of those loads reads and parses every metadata sidecar.
//! A managed publication's sidecars are immutable for a generation, so the
//! parse is kept per directory and generation and handed out as clones.
//!
//! What stays on every request, hit or miss:
//!   - the publication generation is read from the receipt and compared, so a
//!     manifest is never served across a generation change;
//!   - the directory's physical root and inode must still be the ones the
//!     manifest was read from, so a replaced directory is read again.
//!
//! What a hit does not repeat: reading the sidecars and checking their bytes
//! against the receipt. That matches a loaded model, whose manifest is reused
//! for its generation without reading the directory again.
//!
//! Only `.listing` manifests are kept. Execution and reader-admission
//! manifests are parsed differently and are never substituted for a listing
//! manifest or the reverse. Unmanaged directories have no generation and are
//! always read from disk.

const std = @import("std");
const manifest_mod = @import("manifest.zig");
const managed_receipt = @import("../registry/managed_receipt.zig");

const ModelManifest = manifest_mod.ModelManifest;

/// The owner passes the same long-lived allocator to every call; entries are
/// allocated from it. Results are cloned into the caller's allocator.
pub const Cache = struct {
    /// False reads every manifest from the directory.
    enabled: bool = true,
    mutex: std.atomic.Mutex = .unlocked,
    entries: [capacity]?Entry = @splat(null),
    clock: u64 = 0,
    stats: Stats = .{},

    pub const capacity = 16;

    pub const Stats = struct {
        hits: u64 = 0,
        loads: u64 = 0,
    };

    const Entry = struct {
        path: []u8,
        generation: [32]u8,
        manifest: ModelManifest,
        used: u64,

        fn deinit(self: *Entry, allocator: std.mem.Allocator) void {
            allocator.free(self.path);
            self.manifest.deinit();
            self.* = undefined;
        }
    };

    pub fn deinit(self: *Cache, owner: std.mem.Allocator) void {
        for (&self.entries) |*slot| if (slot.*) |*entry| entry.deinit(owner);
        self.* = undefined;
    }

    pub fn snapshotStats(self: *Cache) Stats {
        self.lock();
        defer self.mutex.unlock();
        return self.stats;
    }

    /// `manifest.loadBoundMetadata(.., expected, .listing)` with reuse. The
    /// caller owns the result.
    pub fn loadBound(self: *Cache, owner: std.mem.Allocator, a: std.mem.Allocator, io: std.Io, path: []const u8, expected: ?[32]u8) !ModelManifest {
        const generation = expected orelse return manifest_mod.loadBoundMetadata(a, io, path, null, .listing);
        if (!self.enabled) return manifest_mod.loadBoundMetadata(a, io, path, expected, .listing);
        if (!std.meta.eql(expected, try managed_receipt.publicationGeneration(a, io, path))) return error.ModelArtifactsChanging;
        if (try self.lookup(owner, a, io, path, generation)) |manifest| return manifest;
        var manifest = try manifest_mod.loadBoundMetadata(a, io, path, expected, .listing);
        self.store(owner, path, generation, &manifest);
        return manifest;
    }

    /// `manifest.loadListingFromDir` with reuse, for callers that hold a path
    /// and no publication. The current generation is read here; a directory
    /// without one, or any failure on the bound path, falls back to the plain
    /// load so results and errors are those of `loadListingFromDir`.
    pub fn load(self: *Cache, owner: std.mem.Allocator, a: std.mem.Allocator, io: std.Io, path: []const u8) !ModelManifest {
        if (self.enabled) reuse: {
            const generation = (managed_receipt.publicationGeneration(a, io, path) catch |err| switch (err) {
                error.OutOfMemory => return err,
                else => break :reuse,
            }) orelse break :reuse;
            if (try self.lookup(owner, a, io, path, generation)) |manifest| return manifest;
            var manifest = manifest_mod.loadBoundMetadata(a, io, path, generation, .listing) catch |err| switch (err) {
                error.OutOfMemory => return err,
                else => break :reuse,
            };
            self.store(owner, path, generation, &manifest);
            return manifest;
        }
        return manifest_mod.loadListingFromDir(a, path);
    }

    fn lock(self: *Cache) void {
        while (!self.mutex.tryLock()) std.atomic.spinLoopHint();
    }

    fn lookup(self: *Cache, owner: std.mem.Allocator, a: std.mem.Allocator, io: std.Io, path: []const u8, generation: [32]u8) !?ModelManifest {
        // Resolve the directory outside the lock. A path that no longer
        // resolves is a miss; the load then reports the real failure.
        const physical = std.Io.Dir.cwd().realPathFileAlloc(io, path, a) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return null,
        };
        defer a.free(physical);
        self.lock();
        defer self.mutex.unlock();
        for (&self.entries) |*slot| {
            const entry = if (slot.*) |*value| value else continue;
            if (!std.mem.eql(u8, entry.path, path)) continue;
            const current = std.mem.eql(u8, &entry.generation, &generation) and
                if (entry.manifest.verifyBoundRoot(io, physical)) |_| true else |_| false;
            if (!current) {
                entry.deinit(owner);
                slot.* = null;
                return null;
            }
            const copy = try entry.manifest.clone(a);
            self.clock += 1;
            entry.used = self.clock;
            self.stats.hits += 1;
            return copy;
        }
        return null;
    }

    /// Keep a copy of a manifest just read under `generation`. Best effort:
    /// a failed copy only means the next request reads the directory again.
    fn store(self: *Cache, owner: std.mem.Allocator, path: []const u8, generation: [32]u8, manifest: *const ModelManifest) void {
        self.lock();
        defer self.mutex.unlock();
        self.stats.loads += 1;
        // The root identity checked on reuse comes from the manifest, and the
        // manifest must be the one read for this generation.
        if (manifest.source_root == null or manifest.source_root_inode == null) return;
        if (!std.meta.eql(manifest.managed_publication, @as(?[32]u8, generation))) return;
        const owned_path = owner.dupe(u8, path) catch return;
        const copy = manifest.clone(owner) catch {
            owner.free(owned_path);
            return;
        };
        // Replace this directory's entry, else take a free slot, else evict
        // the least recently used directory.
        var target: *?Entry = &self.entries[0];
        for (&self.entries) |*slot| {
            const entry = if (slot.*) |*value| value else {
                target = slot;
                continue;
            };
            if (std.mem.eql(u8, entry.path, path)) {
                target = slot;
                break;
            }
            if (target.*) |*candidate| {
                if (entry.used < candidate.used) target = slot;
            }
        }
        if (target.*) |*evicted| evicted.deinit(owner);
        self.clock += 1;
        target.* = .{ .path = owned_path, .generation = generation, .manifest = copy, .used = self.clock };
    }
};

const TestModel = struct {
    tmp: std.testing.TmpDir,
    path: []u8,

    fn init(a: std.mem.Allocator, io: std.Io) !TestModel {
        var tmp = std.testing.tmpDir(.{});
        errdefer tmp.cleanup();
        try tmp.dir.createDirPath(io, "model");
        const root = try tmp.dir.realPathFileAlloc(io, ".", a);
        defer a.free(root);
        return .{ .tmp = tmp, .path = try std.fs.path.join(a, &.{ root, "model" }) };
    }

    fn deinit(self: *TestModel, a: std.mem.Allocator) void {
        a.free(self.path);
        self.tmp.cleanup();
    }

    /// Publish `declaration` as the model's metadata with a matching receipt.
    /// `note` (hex digits) only varies the receipt revision, and with them the generation.
    fn publish(self: *TestModel, a: std.mem.Allocator, io: std.Io, declaration: []const u8, note: []const u8) ![32]u8 {
        try self.tmp.dir.writeFile(io, .{ .sub_path = "model/model_manifest.json", .data = declaration });
        // A receipt must name a weight payload; the listing never opens it.
        try self.tmp.dir.writeFile(io, .{ .sub_path = "model/model.safetensors", .data = "" });
        var revision: [40]u8 = @splat('0');
        @memcpy(revision[0..note.len], note);
        const receipt = try std.json.Stringify.valueAlloc(a, .{ .version = @as(u32, 2), .source = .{ .owner = "acme", .name = "model", .variant = "native", .resolved_revision = @as([]const u8, &revision) }, .artifacts = .{ .{ .path = "model_manifest.json", .size = declaration.len }, .{ .path = "model.safetensors", .size = @as(usize, 0) } } }, .{});
        defer a.free(receipt);
        try self.tmp.dir.writeFile(io, .{ .sub_path = "model/" ++ managed_receipt.complete_filename, .data = receipt });
        return (try managed_receipt.publicationGeneration(a, io, self.path)).?;
    }
};

const text_generator = "{\"type\":\"generator\",\"tasks\":[\"generate\"],\"inputs\":[\"text\"]}";
const audio_generator = "{\"type\":\"generator\",\"tasks\":[\"generate\"],\"inputs\":[\"audio\"]}";

test "listing manifest cache reuses a managed generation and reloads when it changes" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var model = try TestModel.init(a, io);
    defer model.deinit(a);
    var cache = Cache{};
    defer cache.deinit(a);

    const first = try model.publish(a, io, text_generator, "one");
    {
        var loaded = try cache.loadBound(a, a, io, model.path, first);
        defer loaded.deinit();
        try std.testing.expect(loaded.hasInput("text") and !loaded.hasInput("audio"));
        try std.testing.expectEqual(@as(?[32]u8, first), loaded.managed_publication);
    }
    try std.testing.expectEqual(Cache.Stats{ .hits = 0, .loads = 1 }, cache.snapshotStats());
    {
        // Same generation: the bound and the path-only entry share one parse,
        // and a hit equals a fresh load.
        var bound = try cache.loadBound(a, a, io, model.path, first);
        defer bound.deinit();
        var unbound = try cache.load(a, a, io, model.path);
        defer unbound.deinit();
        var fresh = try manifest_mod.loadListingFromDir(a, model.path);
        defer fresh.deinit();
        inline for (.{ &bound, &unbound }) |reused| {
            try std.testing.expectEqual(fresh.model_type, reused.model_type);
            try std.testing.expectEqual(fresh.managed_publication, reused.managed_publication);
            try std.testing.expectEqualStrings(fresh.source_root.?, reused.source_root.?);
            try std.testing.expectEqual(fresh.source_root_inode, reused.source_root_inode);
            try std.testing.expectEqual(fresh.inputs.len, reused.inputs.len);
            try std.testing.expect(reused.hasInput("text") and !reused.hasInput("audio"));
        }
    }
    try std.testing.expectEqual(Cache.Stats{ .hits = 2, .loads = 1 }, cache.snapshotStats());

    // A new publication changes the receipt and so the generation. The old
    // generation is refused and the new one is read from disk, never served
    // from the entry kept for the old one.
    const second = try model.publish(a, io, audio_generator, "two");
    try std.testing.expect(!std.mem.eql(u8, &first, &second));
    try std.testing.expectError(error.ModelArtifactsChanging, cache.loadBound(a, a, io, model.path, first));
    {
        var unbound = try cache.load(a, a, io, model.path);
        defer unbound.deinit();
        try std.testing.expect(unbound.hasInput("audio") and !unbound.hasInput("text"));
        try std.testing.expectEqual(@as(?[32]u8, second), unbound.managed_publication);
        var bound = try cache.loadBound(a, a, io, model.path, second);
        defer bound.deinit();
        try std.testing.expect(bound.hasInput("audio") and !bound.hasInput("text"));
    }
    try std.testing.expectEqual(Cache.Stats{ .hits = 3, .loads = 2 }, cache.snapshotStats());

    // Publishing the first content again restores its generation; the entry
    // for it was dropped, so it is read again rather than resurrected.
    const again = try model.publish(a, io, text_generator, "one");
    try std.testing.expectEqualSlices(u8, &first, &again);
    {
        var bound = try cache.loadBound(a, a, io, model.path, first);
        defer bound.deinit();
        try std.testing.expect(bound.hasInput("text") and !bound.hasInput("audio"));
    }
    try std.testing.expectEqual(Cache.Stats{ .hits = 3, .loads = 3 }, cache.snapshotStats());
}

test "listing manifest cache rereads a replaced directory and never keeps unmanaged metadata" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var model = try TestModel.init(a, io);
    defer model.deinit(a);
    var cache = Cache{};
    defer cache.deinit(a);

    const generation = try model.publish(a, io, text_generator, "one");
    {
        var loaded = try cache.load(a, a, io, model.path);
        defer loaded.deinit();
    }
    // The same receipt bytes in a different directory at the same path: the
    // generation matches, the root identity does not.
    try model.tmp.dir.rename("model", model.tmp.dir, "retired", io);
    try model.tmp.dir.createDirPath(io, "model");
    try std.testing.expectEqualSlices(u8, &generation, &try model.publish(a, io, text_generator, "one"));
    {
        var loaded = try cache.loadBound(a, a, io, model.path, generation);
        defer loaded.deinit();
        try std.testing.expect(loaded.hasInput("text"));
    }
    try std.testing.expectEqual(Cache.Stats{ .hits = 0, .loads = 2 }, cache.snapshotStats());

    // Without a receipt the directory has no generation: every load reads
    // the files, so an edit is visible at once.
    try model.tmp.dir.deleteFile(io, "model/" ++ managed_receipt.complete_filename);
    inline for (.{ audio_generator, text_generator }, .{ "audio", "text" }) |declaration, input| {
        try model.tmp.dir.writeFile(io, .{ .sub_path = "model/model_manifest.json", .data = declaration });
        var loaded = try cache.load(a, a, io, model.path);
        defer loaded.deinit();
        try std.testing.expect(loaded.hasInput(input));
        try std.testing.expectEqual(@as(?[32]u8, null), loaded.managed_publication);
        var bound = try cache.loadBound(a, a, io, model.path, null);
        defer bound.deinit();
        try std.testing.expect(bound.hasInput(input));
    }
    try std.testing.expectError(error.ModelArtifactsChanging, cache.loadBound(a, a, io, model.path, generation));
    try std.testing.expectEqual(Cache.Stats{ .hits = 0, .loads = 2 }, cache.snapshotStats());
}

test "listing manifest cache kill switch reads the directory on every load" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var model = try TestModel.init(a, io);
    defer model.deinit(a);
    var cache = Cache{ .enabled = false };
    defer cache.deinit(a);

    const generation = try model.publish(a, io, text_generator, "one");
    for (0..2) |_| {
        var bound = try cache.loadBound(a, a, io, model.path, generation);
        defer bound.deinit();
        var unbound = try cache.load(a, a, io, model.path);
        defer unbound.deinit();
        try std.testing.expect(bound.hasInput("text") and unbound.hasInput("text"));
    }
    try std.testing.expectEqual(Cache.Stats{}, cache.snapshotStats());
}

test "listing manifest cache evicts the least recently used directory" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var cache = Cache{};
    defer cache.deinit(a);
    var models: [Cache.capacity + 1]TestModel = undefined;
    var generations: [Cache.capacity + 1][32]u8 = undefined;
    var made: usize = 0;
    defer for (models[0..made]) |*model| model.deinit(a);
    for (&models, &generations) |*model, *generation| {
        model.* = try TestModel.init(a, io);
        made += 1;
        generation.* = try model.publish(a, io, text_generator, "one");
        var loaded = try cache.loadBound(a, a, io, model.path, generation.*);
        defer loaded.deinit();
        // Keep the first directory the most recently used throughout.
        var first = try cache.loadBound(a, a, io, models[0].path, generations[0]);
        defer first.deinit();
    }
    const before = cache.snapshotStats();
    try std.testing.expectEqual(@as(u64, Cache.capacity + 1), before.loads);
    // The second directory was the least recently used when the last one
    // arrived, so it alone is read again.
    {
        var kept = try cache.loadBound(a, a, io, models[0].path, generations[0]);
        defer kept.deinit();
        var newest = try cache.loadBound(a, a, io, models[Cache.capacity].path, generations[Cache.capacity]);
        defer newest.deinit();
    }
    try std.testing.expectEqual(before.loads, cache.snapshotStats().loads);
    {
        var evicted = try cache.loadBound(a, a, io, models[1].path, generations[1]);
        defer evicted.deinit();
    }
    try std.testing.expectEqual(before.loads + 1, cache.snapshotStats().loads);
}
