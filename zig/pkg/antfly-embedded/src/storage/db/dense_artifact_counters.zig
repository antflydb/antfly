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

//! Dense artifact accounting shared by live mutations and staged imports.

const std = @import("std");
const Allocator = std.mem.Allocator;
const index_manager_mod = @import("catalog/index_manager.zig");
const types = @import("types.zig");

pub const dense_artifact_target_counter_prefix = "\x00\x00__metadata__:dense_artifact_target_count:";

pub const dense_artifact_counter_bootstrap_prefix = "\x00\x00__metadata__:dense_artifact_counter_bootstrap:";

pub fn denseArtifactCounterBootstrapKeyAlloc(alloc: Allocator, index_name: []const u8) ![]u8 {
    return try std.fmt.allocPrint(alloc, "{s}{s}", .{ dense_artifact_counter_bootstrap_prefix, index_name });
}

pub fn denseArtifactNameForEntry(entry: anytype) []const u8 {
    return entry.embedding_name orelse entry.config.name;
}

pub fn denseArtifactTargetCounterKeyAlloc(alloc: Allocator, index_name: []const u8) ![]u8 {
    return try std.fmt.allocPrint(alloc, "{s}{s}", .{ dense_artifact_target_counter_prefix, index_name });
}

/// A synchronous scan already certified the count. Publish it alongside its
/// catalog owner and remove any previous incarnation's bootstrap delta.
pub fn stageScannedTarget(alloc: Allocator, txn: anytype, index_name: []const u8, target: u64) !void {
    const key = try denseArtifactTargetCounterKeyAlloc(alloc, index_name);
    defer alloc.free(key);
    const bootstrap = try denseArtifactCounterBootstrapKeyAlloc(alloc, index_name);
    defer alloc.free(bootstrap);
    var value: [8]u8 = undefined;
    std.mem.writeInt(u64, &value, target, .little);
    try txn.put(key, &value);
    txn.delete(bootstrap) catch |err| switch (err) {
        error.NotFound => {},
        else => return err,
    };
}

pub const DenseArtifactCounterCatalog = struct {
    targets: std.ArrayListUnmanaged(DenseArtifactCounterTarget) = .empty,
    by_artifact: std.HashMapUnmanaged(DenseArtifactTargetKey, std.ArrayListUnmanaged(usize), DenseArtifactTargetKeyContext, 80) = .empty,

    pub fn deinit(self: *@This(), alloc: Allocator) void {
        var values = self.by_artifact.valueIterator();
        while (values.next()) |indices| indices.deinit(alloc);
        self.by_artifact.deinit(alloc);
        for (self.targets.items) |*target| target.deinit(alloc);
        self.targets.deinit(alloc);
        self.* = .{};
    }

    fn indexTarget(self: *const @This(), index_name: []const u8) ?usize {
        for (self.targets.items, 0..) |target, i| {
            if (std.mem.eql(u8, target.index_name, index_name)) return i;
        }
        return null;
    }

    fn add(
        self: *@This(),
        alloc: Allocator,
        index_name: []const u8,
        artifact_name: []const u8,
        dims: u32,
    ) !void {
        if (self.indexTarget(index_name)) |target_idx| {
            const target = &self.targets.items[target_idx];
            for (target.artifact_names.items) |configured| {
                if (std.mem.eql(u8, configured, artifact_name)) return;
            }
            try target.artifact_names.ensureUnusedCapacity(alloc, 1);
            const owned_name = try alloc.dupe(u8, artifact_name);
            target.artifact_names.appendAssumeCapacity(owned_name);
            const key: DenseArtifactTargetKey = .{ .artifact_name = owned_name, .dims = dims };
            var entry = try self.by_artifact.getOrPut(alloc, key);
            if (!entry.found_existing) entry.value_ptr.* = .empty;
            try entry.value_ptr.append(alloc, target_idx);
            return;
        }
        var owned_index_name: ?[]u8 = try alloc.dupe(u8, index_name);
        errdefer if (owned_index_name) |value| alloc.free(value);
        var owned_artifact_name: ?[]u8 = try alloc.dupe(u8, artifact_name);
        errdefer if (owned_artifact_name) |value| alloc.free(value);
        var artifact_names = std.ArrayListUnmanaged([]u8).empty;
        errdefer artifact_names.deinit(alloc);
        try artifact_names.append(alloc, owned_artifact_name.?);
        try self.targets.append(alloc, .{
            .index_name = owned_index_name.?,
            .artifact_names = artifact_names,
            .dims = dims,
        });
        artifact_names = .empty;
        owned_index_name = null;
        owned_artifact_name = null;
        var keep_target = false;
        errdefer if (!keep_target) {
            var removed = self.targets.pop().?;
            removed.deinit(alloc);
        };

        const target_idx = self.targets.items.len - 1;
        const target = &self.targets.items[target_idx];
        const key: DenseArtifactTargetKey = .{
            .artifact_name = target.artifact_names.items[0],
            .dims = target.dims,
        };
        var entry = try self.by_artifact.getOrPut(alloc, key);
        if (!entry.found_existing) entry.value_ptr.* = .empty;
        errdefer if (!entry.found_existing) {
            entry.value_ptr.deinit(alloc);
            _ = self.by_artifact.remove(key);
        };
        try entry.value_ptr.append(alloc, target_idx);
        keep_target = true;
    }

    pub fn init(
        alloc: Allocator,
        index_manager: *const index_manager_mod.IndexManager,
    ) !DenseArtifactCounterCatalog {
        var catalog: DenseArtifactCounterCatalog = .{};
        errdefer catalog.deinit(alloc);

        for (index_manager.dense_indexes.items) |*entry| {
            const artifact_backed = entry.external or entry.chunk_name != null or entry.embedding_name != null or entry.embedding_names.len > 0;
            if (!artifact_backed) continue;
            if (entry.embedding_names.len > 0) {
                for (entry.embedding_names) |artifact_name| try catalog.add(alloc, entry.config.name, artifact_name, entry.dims);
            } else {
                try catalog.add(alloc, entry.config.name, denseArtifactNameForEntry(entry), entry.dims);
            }
        }
        try catalog.addConfigs(alloc, index_manager.status_only_index_configs);
        return catalog;
    }

    /// The counters must also follow catalog entries without a resident
    /// runtime. This includes quarantined indexes and unpublished imports.
    pub fn addConfigs(catalog: *@This(), alloc: Allocator, configs: []const types.IndexConfig) !void {
        for (configs) |cfg| {
            if (cfg.kind != .dense_vector or catalog.indexTarget(cfg.name) != null) continue;
            const config = index_manager_mod.DenseArtifactConfig.init(alloc, cfg) catch |err| switch (err) {
                error.OutOfMemory => return err,
                // A quarantined config must not block healthy indexes.
                else => continue,
            };
            defer config.deinit(alloc);
            if (!config.requiresCoverage()) continue;
            for (config.names()) |name| try catalog.add(alloc, cfg.name, name, config.dense.dims);
        }
    }

    pub fn targetsFor(
        self: *const @This(),
        artifact_name: []const u8,
        dims: u32,
    ) []const usize {
        const indices = self.by_artifact.get(.{
            .artifact_name = artifact_name,
            .dims = dims,
        }) orelse return &.{};
        return indices.items;
    }
};

pub const DenseArtifactCounterTarget = struct {
    index_name: []u8,
    artifact_names: std.ArrayListUnmanaged([]u8) = .empty,
    dims: u32,

    pub fn deinit(self: *@This(), alloc: Allocator) void {
        alloc.free(self.index_name);
        for (self.artifact_names.items) |name| alloc.free(name);
        self.artifact_names.deinit(alloc);
        self.* = undefined;
    }
};

pub const DenseArtifactTargetKey = struct {
    artifact_name: []const u8,
    dims: u32,
};

pub const DenseArtifactTargetKeyContext = struct {
    pub fn hash(_: @This(), key: DenseArtifactTargetKey) u64 {
        var hasher = std.hash.Wyhash.init(0);
        const artifact_name_len: u64 = @intCast(key.artifact_name.len);
        hasher.update(std.mem.asBytes(&artifact_name_len));
        hasher.update(key.artifact_name);
        hasher.update(std.mem.asBytes(&key.dims));
        return hasher.final();
    }

    pub fn eql(_: @This(), lhs: DenseArtifactTargetKey, rhs: DenseArtifactTargetKey) bool {
        return lhs.dims == rhs.dims and std.mem.eql(u8, lhs.artifact_name, rhs.artifact_name);
    }
};
