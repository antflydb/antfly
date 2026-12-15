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

const SignedBinding = @import("../metadata/sql/relation_lifecycle/attestation.zig").SignedBinding;

pub fn persist(a: std.mem.Allocator, io: std.Io, root: []const u8, marker: Marker) !void {
    try marker.validate();
    var name: [21]u8 = undefined;
    try writeImmutable(a, io, root, try fileName(&name, marker.group_id), marker);
}

fn provisionName(buffer: []u8, group: u64) ![]const u8 {
    return std.fmt.bufPrint(buffer, "{x:0>16}.binding", .{group});
}

pub fn persistProvision(a: std.mem.Allocator, io: std.Io, root: []const u8, marker: Marker, proof: SignedBinding) !void {
    try requireProvision(marker, proof);
    var name: [24]u8 = undefined;
    try writeImmutable(a, io, root, try provisionName(&name, marker.group_id), proof);
}

fn replacementName(buffer: []u8, group: u64) ![]const u8 {
    return std.fmt.bufPrint(buffer, "{x:0>16}.replacement", .{group});
}

/// Reserve the absent physical path before the first replacement open. A
/// restart may reopen a partial replacement only with the exact reservation.
pub fn reserveReplacement(a: std.mem.Allocator, io: std.Io, root: []const u8, marker: Marker, old_root: u128, previous: [32]u8, image: local.common_topology_records.RelationPersistence.UnpublishedImageInspection) !bool {
    if (image.physical_root_incarnation == old_root) return false;
    const path = try std.fs.path.join(a, &.{ root, directory });
    defer a.free(path);
    var dir = try std.Io.Dir.cwd().openDir(io, path, .{ .follow_symlinks = false });
    defer dir.close(io);
    var buffer: [32]u8 = undefined;
    const name = try replacementName(&buffer, marker.group_id);
    const current = dir.readFileAlloc(io, name, a, .limited(previous.len + 1)) catch |err| switch (err) {
        error.FileNotFound => null,
        else => return err,
    };
    defer if (current) |bytes| a.free(bytes);
    if (current) |bytes| {
        if (bytes.len != previous.len) return error.InitialChildPublicationChanged;
        if (std.mem.eql(u8, bytes, &previous)) {
            if (image.primary_present and !image.catalog_present) {
                if (image.has_user_data != false or image.has_transaction_state != false or image.initial_child != null or
                    (image.namespace != null and !std.meta.eql(image.namespace.?, .{ .table_id = marker.namespace.table_id, .shard_id = marker.namespace.shard_id, .range_id = marker.namespace.range_id })))
                    return error.InitialChildPublicationChanged;
            } else try marker.requireColdImage(image, null);
            return true;
        }
    }
    if (image.root_present or image.primary_present) return error.InitialChildPublicationChanged;
    var file = try dir.createFileAtomic(io, name, .{ .replace = true });
    defer file.deinit(io);
    try file.file.writeStreamingAll(io, &previous);
    try file.file.sync(io);
    try file.link(io);
    try fs.syncDirectoryHandlePortable(io, dir);
    return true;
}

fn requireProvision(marker: Marker, proof: SignedBinding) !void {
    try proof.verify();
    const scope = proof.creation_scope orelse return error.InitialChildPublicationChanged;
    const image = proof.binding;
    if (proof.kind != .initialized or
        !std.mem.eql(u8, &proof.identity.metadata_incarnation, &marker.metadata_incarnation) or
        !std.mem.eql(u8, &scope.plan_id, &marker.plan_id) or
        !std.mem.eql(u8, &scope.plan_digest, &marker.plan_digest) or
        image.table_id != marker.namespace.table_id or image.shard_id != marker.namespace.shard_id or image.range_id != marker.namespace.range_id or
        !std.mem.eql(u8, &try image.descriptor.fingerprint(), &marker.descriptor_fingerprint))
        return error.InitialChildPublicationChanged;
}

fn writeImmutable(a: std.mem.Allocator, io: std.Io, root: []const u8, name: []const u8, value: anytype) !void {
    const path = try std.fs.path.join(a, &.{ root, directory });
    defer a.free(path);
    try fs.createDirPathPortable(io, path);
    var dir = try std.Io.Dir.cwd().openDir(io, path, .{ .follow_symlinks = false });
    defer dir.close(io);
    const encoded = try std.json.Stringify.valueAlloc(a, value, .{});
    defer a.free(encoded);
    var file = try dir.createFileAtomic(io, name, .{ .replace = false });
    defer file.deinit(io);
    try file.file.writeStreamingAll(io, encoded);
    try file.file.sync(io);
    file.link(io) catch |err| switch (err) {
        error.PathAlreadyExists => {
            const before = try dir.readFileAlloc(io, name, a, .limited(max_marker_bytes));
            defer a.free(before);
            if (!std.mem.eql(u8, before, encoded)) return error.InitialChildPublicationChanged;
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

pub fn loadProvision(a: std.mem.Allocator, io: std.Io, root: []const u8, marker: Marker) !?SignedBinding {
    const path = try std.fs.path.join(a, &.{ root, directory });
    defer a.free(path);
    var dir = std.Io.Dir.cwd().openDir(io, path, .{ .follow_symlinks = false }) catch |err| switch (err) {
        error.FileNotFound => return null,
        else => return err,
    };
    defer dir.close(io);
    return readProvision(a, io, dir, marker);
}

fn readProvision(a: std.mem.Allocator, io: std.Io, dir: std.Io.Dir, marker: Marker) !?SignedBinding {
    var name: [24]u8 = undefined;
    const bytes = dir.readFileAlloc(io, try provisionName(&name, marker.group_id), a, .limited(max_marker_bytes)) catch |err| switch (err) {
        error.FileNotFound => return null,
        else => return err,
    };
    defer a.free(bytes);
    const parsed = try std.json.parseFromSlice(SignedBinding, a, bytes, .{});
    defer parsed.deinit();
    try requireProvision(marker, parsed.value);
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
        while (try self.recovery.iterator.next(io)) |entry| {
            if (entry.kind != .file or !std.mem.endsWith(u8, entry.name, ".json")) continue;
            if (try read(a, io, self.recovery.dir.?, entry.name)) |marker| return marker;
        }
        self.deinit();
        return null;
    }

    pub fn loadProvision(self: *Cursor, a: std.mem.Allocator, io: std.Io, marker: Marker) !?SignedBinding {
        const dir = self.recovery.dir orelse return error.InvalidInitialChildPublication;
        return readProvision(a, io, dir, marker);
    }

    pub fn complete(self: *Cursor, io: std.Io, marker: Marker) !void {
        const dir = self.recovery.dir orelse return error.InvalidInitialChildPublication;
        var provision: [24]u8 = undefined;
        dir.deleteFile(io, try provisionName(&provision, marker.group_id)) catch |err| if (err != error.FileNotFound) return err;
        var replacement: [32]u8 = undefined;
        dir.deleteFile(io, try replacementName(&replacement, marker.group_id)) catch |err| if (err != error.FileNotFound) return err;
        var name_buf: [21]u8 = undefined;
        const name = try fileName(&name_buf, marker.group_id);
        dir.deleteFile(io, name) catch |err| if (err != error.FileNotFound) return err;
        try fs.syncDirectoryHandlePortable(io, dir);
    }
};

test "native FK replacement reserves only a missing path and retries the same empty attempt" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}", .{tmp.sub_path});
    defer a.free(root);
    const marker: Marker = .{
        .group_id = 17,
        .metadata_incarnation = @splat('1'),
        .namespace = .{ .table_id = 2, .shard_id = 3, .range_id = 4 },
        .plan_id = @splat(5),
        .plan_digest = @splat(6),
        .descriptor_fingerprint = @splat(7),
    };
    try persist(a, io, root, marker);
    const before: [32]u8 = @splat(8);
    const Image = local.common_topology_records.RelationPersistence.UnpublishedImageInspection;
    const absent: Image = .{ .root_present = false, .primary_present = false };
    const original: Image = .{ .root_present = true, .primary_present = true, .physical_root_incarnation = 9 };
    var partial: Image = .{
        .root_present = true,
        .primary_present = true,
        .physical_root_incarnation = 10,
        .has_user_data = false,
        .has_transaction_state = false,
    };
    try std.testing.expect(!try reserveReplacement(a, io, root, marker, 9, before, original));
    try std.testing.expectError(error.InitialChildPublicationChanged, reserveReplacement(a, io, root, marker, 9, before, partial));
    try std.testing.expect(try reserveReplacement(a, io, root, marker, 9, before, absent));
    try std.testing.expect(try reserveReplacement(a, io, root, marker, 9, before, partial));
    try std.testing.expectError(error.InitialChildPublicationChanged, reserveReplacement(a, io, root, marker, 9, @splat(11), partial));
    partial.has_user_data = true;
    try std.testing.expectError(error.InitialChildPublicationChanged, reserveReplacement(a, io, root, marker, 9, before, partial));
}
