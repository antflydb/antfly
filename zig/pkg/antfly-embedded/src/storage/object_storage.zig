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
const objectstore = @import("objectstore");

const Allocator = std.mem.Allocator;

pub const transactional_store = objectstore.transactional_store;
pub const immutable_log = objectstore.immutable_log;
pub const ObjectStorage = objectstore.Client;
pub const ObjectMetadata = objectstore.ObjectMetadata;
pub const ObjectRevision = objectstore.ObjectRevision;
pub const ObjectChecksum = objectstore.ObjectChecksum;
pub const ObjectChecksumAlgorithm = objectstore.ObjectChecksumAlgorithm;
pub const ObjectChecksumType = objectstore.ObjectChecksumType;
pub const ObjectChecksumScope = objectstore.ObjectChecksumScope;
pub const UploadSource = objectstore.UploadSource;
pub const FileUploadSource = objectstore.FileUploadSource;
pub const PutOptions = objectstore.PutOptions;
pub const BucketOptions = objectstore.BucketOptions;
pub const GetOptions = objectstore.GetOptions;
pub const CancellationToken = objectstore.CancellationToken;
pub const DeleteOptions = objectstore.DeleteOptions;
pub const ListOptions = objectstore.ListOptions;
pub const ListObjectVersionsOptions = objectstore.ListObjectVersionsOptions;
pub const ByteRange = objectstore.ByteRange;
pub const PutResult = objectstore.PutResult;
pub const GetResult = objectstore.GetResult;
pub const ObjectPart = objectstore.ObjectPart;
pub const ObjectAttributes = objectstore.ObjectAttributes;
pub const ListEntry = objectstore.ListEntry;
pub const ListResult = objectstore.ListResult;
pub const ObjectVersionEntry = objectstore.ObjectVersionEntry;
pub const ListObjectVersionsResult = objectstore.ListObjectVersionsResult;
pub const StoredCopy = objectstore.StoredCopy;
pub const ListStoredCopiesOptions = objectstore.ListStoredCopiesOptions;
pub const ListStoredCopiesResult = objectstore.ListStoredCopiesResult;

pub const FilesystemObjectStorage = objectstore.FilesystemClient;
pub const MemoryObjectStorage = objectstore.MemoryClient;
pub const S3 = objectstore.S3;
pub const Gcs = objectstore.Gcs;
pub const Azure = objectstore.Azure;
pub const ordered_reads = objectstore.ordered_reads;
pub const purge = objectstore.purge;
pub const parallel = objectstore.parallel;
pub const transfer = objectstore.transfer;

/// Thin wrapper for host-provided object storage callbacks.
/// Hosts can provide an object-oriented blob implementation without exposing
/// the underlying transport details to serverless or future external segment paths.
/// Conditional writes must be atomic. Conditional reads and writes must enforce
/// `if_match_etag` and report a mismatch as `error.PreconditionFailed` without
/// returning stale data. Failed `if_none_match` writes use the same error. Successful writes
/// must become readable promptly; immutable manifest publication tolerates a
/// short bounded visibility delay after a lost conditional-create race and then
/// fails closed rather than assuming the winner's content.
pub const HostObjectStorage = struct {
    allocator: Allocator,
    ptr: *anyopaque,
    vtable: *const objectstore.Client.VTable,

    pub fn init(allocator: Allocator, ptr: *anyopaque, vtable: *const objectstore.Client.VTable) HostObjectStorage {
        return .{
            .allocator = allocator,
            .ptr = ptr,
            .vtable = vtable,
        };
    }

    pub fn objectStorage(self: HostObjectStorage) ObjectStorage {
        return .{
            .allocator = self.allocator,
            .ptr = self.ptr,
            .vtable = self.vtable,
        };
    }
};

test "host object storage delegates through callbacks" {
    var backing = MemoryObjectStorage.init(std.testing.allocator);
    defer backing.deinit();

    const HostContext = struct {
        backing: *MemoryObjectStorage,

        pub fn deinit(_: Allocator, ptr: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            _ = self;
        }

        fn bucketExists(ptr: *anyopaque, bucket: []const u8, opts: BucketOptions) !bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            var client = self.backing.client();
            return try client.bucketExistsWithOptions(bucket, opts);
        }

        fn makeBucket(ptr: *anyopaque, bucket: []const u8, opts: BucketOptions) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            var client = self.backing.client();
            try client.makeBucketWithOptions(bucket, opts);
        }

        fn putObject(
            ptr: *anyopaque,
            alloc: Allocator,
            bucket: []const u8,
            key: []const u8,
            body: []const u8,
            opts: PutOptions,
        ) !PutResult {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            var client = self.backing.client();
            client.allocator = alloc;
            return try client.putObject(bucket, key, body, opts);
        }

        fn getObject(
            ptr: *anyopaque,
            alloc: Allocator,
            bucket: []const u8,
            key: []const u8,
            opts: GetOptions,
        ) !GetResult {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            var client = self.backing.client();
            client.allocator = alloc;
            return try client.getObject(bucket, key, opts);
        }

        fn getObjectAttributes(ptr: *anyopaque, alloc: Allocator, bucket: []const u8, key: []const u8) !ObjectAttributes {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            var client = self.backing.client();
            client.allocator = alloc;
            return try client.getObjectAttributes(bucket, key);
        }

        fn statObject(ptr: *anyopaque, alloc: Allocator, bucket: []const u8, key: []const u8) !ObjectMetadata {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            var client = self.backing.client();
            client.allocator = alloc;
            return try client.statObject(bucket, key);
        }

        fn deleteObject(ptr: *anyopaque, bucket: []const u8, key: []const u8, opts: DeleteOptions) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            var client = self.backing.client();
            try client.deleteObject(bucket, key, opts);
        }

        fn listObjects(ptr: *anyopaque, alloc: Allocator, bucket: []const u8, opts: ListOptions) !ListResult {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            var client = self.backing.client();
            client.allocator = alloc;
            return try client.listObjects(bucket, opts);
        }
    };

    const host_vtable: ObjectStorage.VTable = .{
        .deinit = HostContext.deinit,
        .bucket_exists = HostContext.bucketExists,
        .make_bucket = HostContext.makeBucket,
        .put_object = HostContext.putObject,
        .get_object = HostContext.getObject,
        .get_object_attributes = HostContext.getObjectAttributes,
        .stat_object = HostContext.statObject,
        .delete_object = HostContext.deleteObject,
        .list_objects = HostContext.listObjects,
    };

    var host_ctx = HostContext{ .backing = &backing };
    var storage = HostObjectStorage.init(std.testing.allocator, &host_ctx, &host_vtable).objectStorage();

    try storage.makeBucket("bucket");

    var put = try storage.putObject("bucket", "docs/a.txt", "alpha", .{ .content_type = "text/plain" });
    defer put.deinit(std.testing.allocator);

    var got = try storage.getObject("bucket", "docs/a.txt", .{});
    defer got.deinit(std.testing.allocator);
    try std.testing.expectEqualStrings("alpha", got.body);

    try std.testing.expectError(
        error.PreconditionFailed,
        storage.getObject("bucket", "docs/a.txt", .{ .if_match_etag = "stale" }),
    );
    var metadata = try storage.statObject("bucket", "docs/a.txt");
    defer metadata.deinit(std.testing.allocator);
    var matched = try storage.getObject("bucket", "docs/a.txt", .{ .if_match_etag = metadata.etag.? });
    defer matched.deinit(std.testing.allocator);
    try std.testing.expectEqualStrings("alpha", matched.body);

    var listed = try storage.listObjects("bucket", .{ .prefix = "docs/" });
    defer listed.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(usize, 1), listed.entries.len);
    try std.testing.expectEqualStrings("docs/a.txt", listed.entries[0].key);
}
