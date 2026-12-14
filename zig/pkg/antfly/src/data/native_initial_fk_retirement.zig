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

//! Local discovery journal for hidden native FK images. Metadata decides
//! cancellation. This journal makes the image discoverable across a crash
//! before the first provision receipt, including an interrupted first open.
const std = @import("std");
const local = @import("antfly_local_sources");
const fs = @import("antfly_runtime_fs").fs_paths;
const publication = @import("../metadata/fk_generation_publication.zig");

const directory = "native-initial-fk";
const max_marker_bytes = 4096;

pub const Marker = struct {
    group_id: u64,
    metadata_incarnation: local.metadata_incarnation.MetadataClusterIncarnation,
    namespace: local.storage_db_doc_identity_namespace.Namespace,
    plan_id: publication.Id,
    plan_digest: publication.Digest,
    descriptor_fingerprint: [32]u8,

    pub fn validate(self: Marker) !void {
        if (self.group_id == 0 or self.namespace.table_id == 0 or self.namespace.shard_id == 0 or self.namespace.range_id == 0 or
            !local.metadata_incarnation.isValid(self.metadata_incarnation) or
            std.mem.allEqual(u8, &self.plan_id, 0) or std.mem.allEqual(u8, &self.plan_digest, 0) or
            std.mem.allEqual(u8, &self.descriptor_fingerprint, 0)) return error.InvalidInitialChildPublication;
    }

    pub fn matches(self: Marker, state: publication.InitialPublication) bool {
        return state.plan.child.table_id == self.namespace.table_id and
            std.mem.eql(u8, &state.plan.id, &self.plan_id) and
            std.mem.eql(u8, &state.plan_digest, &self.plan_digest);
    }

    pub fn requireColdImage(
        self: Marker,
        image: local.common_topology_records.RelationPersistence.UnpublishedImageInspection,
        initialized_root: ?u128,
    ) !void {
        if ((image.has_user_data orelse false) or (image.has_transaction_state orelse false)) return error.InitialChildPublicationChanged;
        if (!image.primary_present) {
            if (image.initial_child != null or (image.root_present and initialized_root != null)) return error.InitialChildPublicationChanged;
            return;
        }
        const descriptor = image.descriptor orelse return error.InitialChildPublicationChanged;
        const namespace = image.namespace orelse return error.InitialChildPublicationChanged;
        if (namespace.table_id != self.namespace.table_id or namespace.shard_id != self.namespace.shard_id or namespace.range_id != self.namespace.range_id or
            image.has_user_data != false or image.has_transaction_state != false or
            !std.mem.eql(u8, &self.descriptor_fingerprint, &try descriptor.fingerprint()))
            return error.InitialChildPublicationChanged;
        if (initialized_root) |root| {
            if (image.physical_root_incarnation != root or image.initial_child == null) return error.InitialChildPublicationChanged;
        }
        if (image.initial_child) |record| {
            if (record.row_count != 0 or
                !std.mem.eql(u8, &self.plan_id, &record.plan_id) or
                !std.mem.eql(u8, &self.plan_digest, &record.plan_digest)) return error.InitialChildPublicationChanged;
        }
    }
};

fn fileName(buffer: []u8, group: u64) ![]const u8 {
    return std.fmt.bufPrint(buffer, "{x:0>16}.json", .{group});
}

pub fn persist(a: std.mem.Allocator, io: std.Io, root: []const u8, marker: Marker) !void {
    try marker.validate();
    const path = try std.fs.path.join(a, &.{ root, directory });
    defer a.free(path);
    try fs.createDirPathPortable(io, path);
    var dir = try std.Io.Dir.cwd().openDir(io, path, .{ .follow_symlinks = false });
    defer dir.close(io);
    var name_buf: [21]u8 = undefined;
    const name = try fileName(&name_buf, marker.group_id);
    const encoded = try std.json.Stringify.valueAlloc(a, marker, .{});
    defer a.free(encoded);
    var file = try dir.createFileAtomic(io, name, .{ .replace = false });
    defer file.deinit(io);
    try file.file.writeStreamingAll(io, encoded);
    try file.file.sync(io);
    file.link(io) catch |err| switch (err) {
        error.PathAlreadyExists => {
            const before = try read(a, io, dir, name);
            if (before == null or !std.meta.eql(before.?, marker)) return error.InitialChildPublicationChanged;
        },
        else => return err,
    };
    try fs.syncDirectoryHandlePortable(io, dir);
    try fs.syncDirPortable(io, root);
}

fn read(a: std.mem.Allocator, io: std.Io, dir: std.Io.Dir, name: []const u8) !?Marker {
    const bytes = dir.readFileAlloc(io, name, a, .limited(max_marker_bytes)) catch |err| switch (err) {
        error.FileNotFound => return null,
        else => return err,
    };
    defer a.free(bytes);
    const parsed = try std.json.parseFromSlice(Marker, a, bytes, .{});
    defer parsed.deinit();
    try parsed.value.validate();
    var canonical: [21]u8 = undefined;
    if (!std.mem.eql(u8, name, try fileName(&canonical, parsed.value.group_id)))
        return error.InvalidInitialChildPublication;
    return parsed.value;
}

pub const Cursor = struct {
    recovery: @import("fk_retirement_worker.zig").RecoveryCursor = .{},

    pub fn deinit(self: *Cursor) void {
        self.recovery.deinit();
    }

    pub fn next(self: *Cursor, a: std.mem.Allocator, io: std.Io, root: []const u8) !?Marker {
        const path = try std.fs.path.join(a, &.{ root, directory });
        defer a.free(path);
        if (!try self.recovery.ensure(io, path)) return null;
        const entry = (try self.recovery.iterator.next(io)) orelse {
            self.deinit();
            return null;
        };
        if (entry.kind != .file or !std.mem.endsWith(u8, entry.name, ".json")) return null;
        return read(a, io, self.recovery.dir.?, entry.name);
    }

    pub fn complete(self: *Cursor, io: std.Io, marker: Marker) !void {
        const dir = self.recovery.dir orelse return error.InvalidInitialChildPublication;
        var name_buf: [21]u8 = undefined;
        const name = try fileName(&name_buf, marker.group_id);
        dir.deleteFile(io, name) catch |err| if (err != error.FileNotFound) return err;
        try fs.syncDirectoryHandlePortable(io, dir);
    }
};
