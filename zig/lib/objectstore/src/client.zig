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
const operation_metrics = @import("operation_metrics.zig");

const parallel = @import("parallel.zig");
const transfer = @import("transfer.zig");
const types = @import("types.zig");

const Allocator = std.mem.Allocator;

/// Charge the entire request round trip (rounded upward), conservatively
/// covering the unknown point during that request when Date was sampled.
fn providerTimeAfterTransfer(observed_ms: u64, started_ns: u64) ?u64 {
    const finished = @import("antfly_platform").time.monotonicNs();
    if (finished < started_ns) return null;
    const elapsed_ms = (finished - started_ns) / std.time.ns_per_ms + 1;
    return std.math.add(u64, observed_ms, elapsed_ms) catch null;
}

const fallback_upload_limit_bytes: u64 = 64 * 1024 * 1024;
const max_list_page_keys: u32 = 10_000;

pub const Client = struct {
    allocator: Allocator,
    ptr: *anyopaque,
    vtable: *const VTable,

    pub const VTable = struct {
        /// Provider state supports overlapping requests when its construction
        /// allocator and each result allocator are also concurrency-safe.
        /// Custom transports and in-memory implementations opt in explicitly.
        supports_concurrent_requests: bool = false,
        /// The runtime that this client's requests run on.
        request_io: ?*const fn (*anyopaque) ?std.Io = null,
        supports_guarded_put: bool = false,
        put_at_revision: ?*const fn (*anyopaque, Allocator, []const u8, []const u8, []const u8, types.ObjectRevision, types.PutOptions) anyerror!types.PutResult = null,
        delete_at_revision: ?*const fn (*anyopaque, []const u8, []const u8, types.ObjectRevision, types.DeleteOptions) anyerror!void = null,
        supports_object_versions: ?*const fn (*anyopaque, Allocator, []const u8, ?types.CancellationToken) anyerror!bool = null,
        /// Optional provider-enforced protection of current object names against
        /// deletion AND replacement. Version retention alone is insufficient.
        immutable_prefix_until: ?*const fn (*anyopaque, []const u8, []const u8, ?types.CancellationToken) anyerror!?u64 = null,
        validate_immutable_until: ?*const fn (*anyopaque, []const u8, u64, ?types.CancellationToken) anyerror!bool = null,
        /// Exact generation retention, separate from current-name protection.
        version_retention: ?*const fn (*anyopaque, Allocator, []const u8, []const u8, []const u8, ?types.CancellationToken) anyerror!?types.VersionRetention = null,
        provider_time: ?*const fn (*anyopaque, Allocator, []const u8, ?types.CancellationToken) anyerror!?u64 = null,
        deinit: *const fn (Allocator, *anyopaque) void,
        bucket_exists: *const fn (*anyopaque, []const u8, types.BucketOptions) anyerror!bool,
        make_bucket: *const fn (*anyopaque, []const u8, types.BucketOptions) anyerror!void,
        put_object: *const fn (*anyopaque, Allocator, []const u8, []const u8, []const u8, types.PutOptions) anyerror!types.PutResult,
        put_objects: ?*const fn (*anyopaque, Allocator, []const u8, []const types.PutObjectRequest) anyerror![]types.PutResult = null,
        put_source: ?*const fn (*anyopaque, Allocator, []const u8, []const u8, types.UploadSource, types.PutOptions) anyerror!types.PutResult = null,
        get_file: ?*const fn (*anyopaque, Allocator, std.Io, []const u8, []const u8, []const u8) anyerror!void = null,
        get_file_with_options: ?*const fn (*anyopaque, Allocator, std.Io, []const u8, []const u8, []const u8, types.FileDownloadOptions) anyerror!void = null,
        get_prefix: ?*const fn (*anyopaque, Allocator, std.Io, []const u8, []const u8, []const u8, types.PrefixControl) anyerror!usize = null,
        /// Preferred speculative read window, bounded by the caller's own cap.
        /// Match the transport's useful parallelism rather than issuing extra
        /// waves of misses on short tails. Exact requested batches are unchanged.
        preferred_read_window: u8 = 8,
        get_objects: ?*const fn (*anyopaque, Allocator, []const u8, []const types.GetObjectRequest) anyerror![]?types.GetResult = null,
        get_object: *const fn (*anyopaque, Allocator, []const u8, []const u8, types.GetOptions) anyerror!types.GetResult,
        get_object_attributes: *const fn (*anyopaque, Allocator, []const u8, []const u8) anyerror!types.ObjectAttributes,
        stat_object: *const fn (*anyopaque, Allocator, []const u8, []const u8) anyerror!types.ObjectMetadata,
        stat_object_with_options: ?*const fn (*anyopaque, Allocator, []const u8, []const u8, types.StatOptions) anyerror!types.ObjectMetadata = null,
        delete_object: *const fn (*anyopaque, []const u8, []const u8, types.DeleteOptions) anyerror!void,
        list_objects: *const fn (*anyopaque, Allocator, []const u8, types.ListOptions) anyerror!types.ListResult,
        list_object_versions: ?*const fn (*anyopaque, Allocator, []const u8, types.ListObjectVersionsOptions) anyerror!types.ListObjectVersionsResult = null,
        /// Providers whose physical copies are not all exact versions implement
        /// this pair. Others derive it from version listing.
        list_stored_copies: ?*const fn (*anyopaque, Allocator, []const u8, types.ListStoredCopiesOptions) anyerror!types.ListStoredCopiesResult = null,
        delete_stored_copy: ?*const fn (*anyopaque, []const u8, types.StoredCopy, ?types.CancellationToken) anyerror!void = null,
    };

    /// The runtime for overlapping requests, or null when requests must be sent
    /// one at a time.
    pub fn fanOutIo(self: *const Client) ?std.Io {
        if (!self.vtable.supports_concurrent_requests) return null;
        const request_io = self.vtable.request_io orelse return null;
        return request_io(self.ptr);
    }

    /// Availability of version operations, independently of bucket versioning
    /// state. Permission/transport errors never authorize name-only deletion.
    pub fn supportsObjectVersions(self: Client, bucket: []const u8, token: ?types.CancellationToken) !bool {
        const operation = operation_metrics.runtime.start(.version_support);
        defer operation.finish();
        errdefer operation.failed();
        if (token) |value| try value.check();
        const supported = if (self.vtable.supports_object_versions) |call| try call(self.ptr, self.allocator, bucket, token) else self.vtable.list_object_versions != null;
        if (token) |value| try value.check();
        return supported;
    }
    pub fn immutablePrefixUntil(self: *Client, bucket: []const u8, prefix: []const u8, token: ?types.CancellationToken) !?u64 {
        const operation = operation_metrics.runtime.start(.retention);
        defer operation.finish();
        errdefer operation.failed();
        if (token) |value| try value.check();
        const call = self.vtable.immutable_prefix_until orelse return null;
        return call(self.ptr, bucket, prefix, token);
    }
    pub fn validateImmutableUntil(self: *Client, bucket: []const u8, until_ms: u64, token: ?types.CancellationToken) !bool {
        const operation = operation_metrics.runtime.start(.retention);
        defer operation.finish();
        errdefer operation.failed();
        if (token) |value| try value.check();
        const call = self.vtable.validate_immutable_until orelse return false;
        return call(self.ptr, bucket, until_ms, token);
    }
    pub fn versionRetention(self: *Client, bucket: []const u8, key: []const u8, version: []const u8, token: ?types.CancellationToken) !?types.VersionRetention {
        const operation = operation_metrics.runtime.start(.retention);
        defer operation.finish();
        errdefer operation.failed();
        if (token) |value| try value.check();
        // S3's null version can be replaced when versioning is suspended.
        if (version.len == 0 or version.len > 4096 or std.mem.eql(u8, version, "null")) return null;
        const call = self.vtable.version_retention orelse return null;
        const started = @import("antfly_platform").time.monotonicNs();
        const observed = try call(self.ptr, self.allocator, bucket, key, version, token);
        if (token) |value| try value.check();
        var result = observed orelse return null;
        result.observed_ms = providerTimeAfterTransfer(result.observed_ms, started) orelse return null;
        if (!result.protectsThrough(result.observed_ms)) return null;
        return result;
    }
    pub fn providerTime(self: *Client, bucket: []const u8, token: ?types.CancellationToken) !?u64 {
        const operation = operation_metrics.runtime.start(.provider_time);
        defer operation.finish();
        errdefer operation.failed();
        if (token) |value| try value.check();
        const call = self.vtable.provider_time orelse return null;
        const started = @import("antfly_platform").time.monotonicNs();
        const result = try call(self.ptr, self.allocator, bucket, token);
        if (token) |value| try value.check();
        return providerTimeAfterTransfer(result orelse return null, started);
    }
    pub fn deinit(self: *Client) void {
        self.vtable.deinit(self.allocator, self.ptr);
        self.* = undefined;
    }

    pub fn bucketExists(self: *Client, bucket: []const u8) !bool {
        return try self.bucketExistsWithOptions(bucket, .{});
    }

    pub fn bucketExistsWithOptions(self: *Client, bucket: []const u8, opts: types.BucketOptions) !bool {
        const operation = operation_metrics.runtime.start(.bucket_probe);
        defer operation.finish();
        errdefer operation.failed();
        if (opts.cancellation) |token| try token.check();
        return try self.vtable.bucket_exists(self.ptr, bucket, opts);
    }

    pub fn makeBucket(self: *Client, bucket: []const u8) !void {
        try self.makeBucketWithOptions(bucket, .{});
    }

    pub fn makeBucketWithOptions(self: *Client, bucket: []const u8, opts: types.BucketOptions) !void {
        const operation = operation_metrics.runtime.start(.bucket_create);
        defer operation.finish();
        errdefer operation.failed();
        if (opts.cancellation) |token| try token.check();
        try self.vtable.make_bucket(self.ptr, bucket, opts);
    }

    /// Null means create-only. A non-null revision must come from the same
    /// object's captured payload/metadata. No read/check/unconditional fallback.
    pub fn compareAndPut(self: *Client, bucket: []const u8, key: []const u8, body: []const u8, revision: ?types.ObjectRevision, opts: types.PutOptions) !types.PutResult {
        const operation = operation_metrics.runtime.start(.conditional_put);
        defer operation.finish();
        errdefer operation.failed();
        if (opts.if_match_etag != null or opts.if_none_match) return error.InvalidArgument;
        if (opts.cancellation) |token| try token.check();
        if (opts.guard != null and !self.vtable.supports_guarded_put) return error.ObjectOperationUnsupported;
        operation.input(body.len);
        var conditional = opts;
        if (revision) |value| switch (value) {
            .etag => |etag| {
                if (etag.len == 0) return error.InvalidArgument;
                conditional.if_match_etag = etag;
            },
            .generation => |generation| {
                if (generation.len == 0) return error.InvalidArgument;
                const call = self.vtable.put_at_revision orelse return error.ObjectOperationUnsupported;
                return call(self.ptr, self.allocator, bucket, key, body, value, opts);
            },
        } else conditional.if_none_match = true;
        return self.putObject(bucket, key, body, conditional);
    }

    pub fn compareAndDelete(self: *Client, bucket: []const u8, key: []const u8, revision: types.ObjectRevision, opts: types.DeleteOptions) !void {
        const operation = operation_metrics.runtime.start(.conditional_delete);
        defer operation.finish();
        errdefer operation.failed();
        if (opts.if_match_etag != null or opts.version_id != null) return error.InvalidArgument;
        if (opts.cancellation) |token| try token.check();
        switch (revision) {
            .etag => |etag| {
                if (etag.len == 0) return error.InvalidArgument;
                var conditional = opts;
                conditional.if_match_etag = etag;
                return self.deleteObject(bucket, key, conditional);
            },
            .generation => |generation| {
                if (generation.len == 0) return error.InvalidArgument;
                const call = self.vtable.delete_at_revision orelse return error.ObjectOperationUnsupported;
                return call(self.ptr, bucket, key, revision, opts);
            },
        }
    }

    pub fn putObject(self: *Client, bucket: []const u8, key: []const u8, body: []const u8, opts: types.PutOptions) !types.PutResult {
        const operation = operation_metrics.runtime.start(.put);
        defer operation.finish();
        errdefer operation.failed();
        if (opts.cancellation) |token| try token.check();
        if (opts.guard != null and !self.vtable.supports_guarded_put) return error.ObjectOperationUnsupported;
        operation.input(body.len);
        return try self.vtable.put_object(self.ptr, self.allocator, bucket, key, body, opts);
    }

    /// No atomicity or ordering guarantee. Callers publish references only after
    /// every upload succeeds and must tolerate immutable orphan objects.
    pub fn putObjects(self: *Client, bucket: []const u8, items: []const types.PutObjectRequest) ![]types.PutResult {
        const operation = operation_metrics.runtime.start(.put_batch);
        defer operation.finish();
        errdefer operation.failed();
        if (items.len == 0 or items.len > 8) return error.InvalidObjectBatch;
        for (items) |item| if (item.options.guard != null) return error.ObjectOperationUnsupported;
        for (items) |item| if (item.options.cancellation) |token| try token.check();
        for (items) |item| operation.input(item.body.len);
        if (self.vtable.put_objects) |call| return call(self.ptr, self.allocator, bucket, items);
        const results = try self.allocator.alloc(types.PutResult, items.len);
        var initialized: usize = 0;
        errdefer {
            for (results[0..initialized]) |*result| result.deinit(self.allocator);
            self.allocator.free(results);
        }
        for (items, results) |item, *result| {
            result.* = try self.putObject(bucket, item.key, item.body, item.options);
            initialized += 1;
        }
        return results;
    }

    pub fn putFile(self: *Client, bucket: []const u8, key: []const u8, src_path: []const u8, opts: types.PutOptions) !types.PutResult {
        if (opts.guard != null) return error.ObjectOperationUnsupported;
        var io_impl = threadedIo();
        defer io_impl.deinit();
        return try self.putFileWithIo(io_impl.io(), bucket, key, src_path, opts);
    }

    pub fn putFileWithIo(self: *Client, io: std.Io, bucket: []const u8, key: []const u8, src_path: []const u8, opts: types.PutOptions) !types.PutResult {
        if (opts.guard != null) return error.ObjectOperationUnsupported;
        if (opts.cancellation) |token| try token.check();
        const file = try openFilePath(io, src_path);
        defer file.close(io);
        var pinned = try types.FileUploadSource.init(io, file);
        return self.putSource(bucket, key, pinned.source(), opts);
    }

    pub fn putSource(self: *Client, bucket: []const u8, key: []const u8, source: types.UploadSource, opts: types.PutOptions) !types.PutResult {
        if (opts.guard != null) return error.ObjectOperationUnsupported;
        if (opts.cancellation) |token| try token.check();
        try source.validate(source.ptr);
        if (self.vtable.put_source) |put_source| return put_source(self.ptr, self.allocator, bucket, key, source, opts);
        if (source.size > fallback_upload_limit_bytes) return error.StreamingUploadUnsupported;
        const body = try self.allocator.alloc(u8, @intCast(source.size));
        defer self.allocator.free(body);
        defer std.crypto.secureZero(u8, body);
        try source.readExact(0, body, opts.cancellation);
        try source.verifyEnd(opts.cancellation);
        return self.putObject(bucket, key, body, opts);
    }

    pub fn getObject(self: *Client, bucket: []const u8, key: []const u8, opts: types.GetOptions) !types.GetResult {
        const operation = operation_metrics.runtime.start(.get);
        defer operation.finish();
        errdefer operation.failed();
        // Providers may pin GET to an ETag obtained by their metadata probe.
        // Mutable catalog/WAL heads can change between those requests. A fresh
        // probe is safe only when the caller did not bind an object version;
        // explicit snapshot conditions must never be weakened by a retry.
        var attempts: usize = 0;
        while (true) {
            if (opts.cancellation) |token| try token.check();
            var result = self.vtable.get_object(self.ptr, self.allocator, bucket, key, opts) catch |err| {
                attempts += 1;
                if (err == error.PreconditionFailed and opts.version_id == null and opts.if_match_etag == null and attempts < 4) {
                    _ = operation_metrics.runtime.retries.fetchAdd(1, .monotonic);
                    continue;
                }
                return err;
            };
            operation.output(result.body.len);
            errdefer result.deinit(self.allocator);
            if (opts.cancellation) |token| try token.check();
            return result;
        }
    }

    /// No cross-object atomicity. Every started read settles before an error;
    /// callers own all returned bodies and metadata. Providers without a batch
    /// capability preserve the normal getObject retry/cancellation semantics.
    pub fn getObjects(self: *Client, bucket: []const u8, items: []const types.GetObjectRequest) ![]?types.GetResult {
        const operation = operation_metrics.runtime.start(.get_batch);
        defer operation.finish();
        errdefer operation.failed();
        if (items.len == 0 or items.len > 8) return error.InvalidObjectBatch;
        for (items) |item| if (item.options.cancellation) |token| try token.check();
        if (self.vtable.get_objects) |call| {
            const results = try call(self.ptr, self.allocator, bucket, items);
            errdefer {
                for (results) |*result| if (result.*) |*value| value.deinit(self.allocator);
                self.allocator.free(results);
            }
            if (results.len != items.len) return error.InvalidObjectBatch;
            for (results) |result| if (result) |value| operation.output(value.body.len);
            for (items) |item| if (item.options.cancellation) |token| try token.check();
            return results;
        }
        const results = try self.allocator.alloc(?types.GetResult, items.len);
        var initialized: usize = 0;
        errdefer {
            for (results[0..initialized]) |*result| if (result.*) |*value| value.deinit(self.allocator);
            self.allocator.free(results);
        }
        for (items, results) |item, *result| {
            result.* = self.getObject(bucket, item.key, item.options) catch |err| switch (err) {
                error.FileNotFound => null,
                else => return err,
            };
            if (result.*) |value| operation.output(value.body.len);
            initialized += 1;
        }
        return results;
    }

    pub fn getFile(self: *Client, bucket: []const u8, key: []const u8, dest_path: []const u8, opts: types.GetOptions) !void {
        var io_impl = threadedIo();
        defer io_impl.deinit();
        return try self.getFileWithIo(io_impl.io(), bucket, key, dest_path, opts);
    }

    pub fn getFileWithIo(self: *Client, io: std.Io, bucket: []const u8, key: []const u8, dest_path: []const u8, opts: types.GetOptions) !void {
        if (opts.version_id == null and
            opts.range == null and
            opts.if_match_etag == null and
            opts.part_number == null and
            opts.max_response_bytes == null)
        {
            return try self.getWholeFileWithIo(io, bucket, key, dest_path, opts.cancellation);
        }
        var object = try self.getObject(bucket, key, opts);
        defer object.deinit(self.allocator);
        var staged = try transfer.stageDownload(io, dest_path, opts.cancellation);
        defer staged.deinit(io);
        var offset: usize = 0;
        while (offset < object.body.len) {
            if (opts.cancellation) |token| try token.check();
            const end = @min(object.body.len, offset +| 1024 * 1024);
            try staged.file.writePositionalAll(io, object.body[offset..end], offset);
            offset = end;
        }
        try transfer.publishDownload(&staged, io, opts.cancellation);
    }

    /// Like `getFileWithIo` for an object whose size and ETag are already known,
    /// for example from a listing. Fails if the object has changed since.
    pub fn getFileVersionWithIo(self: *Client, io: std.Io, bucket: []const u8, key: []const u8, dest_path: []const u8, size: u64, etag: []const u8, cancellation: ?types.CancellationToken) !void {
        if (cancellation) |token| try token.check();
        if (etag.len == 0) return error.PreconditionFailed;
        if (self.vtable.get_file_with_options) |get_file| {
            return get_file(self.ptr, self.allocator, io, bucket, key, dest_path, .{
                .cancellation = cancellation,
                .listed = .{ .size = size, .etag = etag },
            });
        }
        return self.downloadFile(io, .{ .store = self, .io = io, .bucket = bucket, .key = key, .size = size, .etag = etag }, dest_path, cancellation);
    }

    fn getWholeFileWithIo(
        self: *Client,
        io: std.Io,
        bucket: []const u8,
        key: []const u8,
        dest_path: []const u8,
        cancellation: ?types.CancellationToken,
    ) !void {
        if (cancellation) |token| try token.check();
        if (self.vtable.get_file_with_options) |get_file_with_options| {
            return try get_file_with_options(self.ptr, self.allocator, io, bucket, key, dest_path, .{ .cancellation = cancellation });
        }
        if (cancellation == null) {
            if (self.vtable.get_file) |get_file| return try get_file(self.ptr, self.allocator, io, bucket, key, dest_path);
        }
        var meta = try self.statObjectWithOptions(bucket, key, .{ .cancellation = cancellation });
        defer meta.deinit(self.allocator);
        try self.downloadFile(io, .{
            .store = self,
            .io = io,
            .bucket = bucket,
            .key = key,
            .size = meta.content_length,
            .etag = meta.etag,
            .version = meta.version_id,
        }, dest_path, cancellation);
    }

    fn downloadFile(self: *Client, io: std.Io, source: FileDownload, dest_path: []const u8, cancellation: ?types.CancellationToken) !void {
        var staged = try transfer.stageDownload(io, dest_path, cancellation);
        defer staged.deinit(io);
        var download = source;
        download.file = staged.file;
        try parallel.forEach(&download, .{
            .alloc = self.allocator,
            .io = self.fanOutIo(),
            // Even an empty listing needs a conditional read before publishing.
            .count = std.math.cast(usize, std.math.divCeil(u64, @max(1, download.size), transfer.download_part_bytes) catch unreachable) orelse return error.ObjectTooLarge,
            .cancellation = cancellation,
        });
        try transfer.publishDownload(&staged, io, cancellation);
    }

    const FileDownload = struct {
        store: *Client,
        io: std.Io,
        file: std.Io.File = undefined,
        bucket: []const u8,
        key: []const u8,
        size: u64,
        etag: ?[]const u8,
        version: ?[]const u8 = null,

        pub fn run(self: *const FileDownload, index: usize, _: []u8, cancellation: ?types.CancellationToken) !void {
            const offset = index * transfer.download_part_bytes;
            const length = @min(transfer.download_part_bytes, self.size - offset);
            var part = try self.store.getObject(self.bucket, self.key, .{
                // Single-part reads need no Range header. This also covers empty
                // objects, for which a byte range would be unsatisfiable.
                .range = if (self.size > length) .{ .offset = offset, .length = length } else null,
                .if_match_etag = self.etag,
                .skip_metadata_probe = true,
                .max_response_bytes = @intCast(@max(length, 1)),
                .cancellation = cancellation,
            });
            defer part.deinit(self.store.allocator);
            if (self.version) |expected| if (part.metadata.version_id) |actual| {
                if (!std.mem.eql(u8, expected, actual)) return error.PreconditionFailed;
            };
            if (part.body.len > length) return error.PreconditionFailed;
            if (part.body.len != length) return error.ShortObjectRead;
            try self.file.writePositionalAll(self.io, part.body, offset);
        }
    };

    pub fn getObjectAttributes(self: *Client, bucket: []const u8, key: []const u8) !types.ObjectAttributes {
        const operation = operation_metrics.runtime.start(.attributes);
        defer operation.finish();
        errdefer operation.failed();
        return try self.vtable.get_object_attributes(self.ptr, self.allocator, bucket, key);
    }

    /// Returns null when the provider has no native prefix transfer. A
    /// non-null count is the number of files atomically published below dest.
    pub fn getPrefixWithIo(self: *Client, io: std.Io, bucket: []const u8, prefix: []const u8, dest_path: []const u8) !?usize {
        return self.getPrefixWithControl(io, bucket, prefix, dest_path, .{});
    }

    /// The provider borrows control until this call returns. It must check
    /// the owner on this task between files, including during a native walk.
    pub fn getPrefixWithControl(self: *Client, io: std.Io, bucket: []const u8, prefix: []const u8, dest_path: []const u8, control: types.PrefixControl) !?usize {
        const get_prefix = self.vtable.get_prefix orelse return null;
        try control.check();
        const count = try get_prefix(self.ptr, self.allocator, io, bucket, prefix, dest_path, control);
        try control.check();
        return count;
    }

    pub fn statObject(self: *Client, bucket: []const u8, key: []const u8) !types.ObjectMetadata {
        return try self.statObjectWithOptions(bucket, key, .{});
    }

    pub fn statObjectWithOptions(self: *Client, bucket: []const u8, key: []const u8, opts: types.StatOptions) !types.ObjectMetadata {
        const operation = operation_metrics.runtime.start(.stat);
        defer operation.finish();
        errdefer operation.failed();
        if (opts.cancellation) |token| try token.check();
        var metadata = if (self.vtable.stat_object_with_options) |stat_with_options|
            try stat_with_options(self.ptr, self.allocator, bucket, key, opts)
        else
            try self.vtable.stat_object(self.ptr, self.allocator, bucket, key);
        errdefer metadata.deinit(self.allocator);
        if (opts.version_id) |expected| if (metadata.version_id) |actual| {
            if (!std.mem.eql(u8, actual, expected)) return error.PreconditionFailed;
        };
        if (opts.cancellation) |token| try token.check();
        return metadata;
    }

    pub fn deleteObject(self: *Client, bucket: []const u8, key: []const u8, opts: types.DeleteOptions) !void {
        var dispatched: bool = undefined;
        return self.deleteObjectTracked(bucket, key, opts, &dispatched);
    }

    /// Distinguish cancellation at admission from an interrupted provider
    /// call. Once dispatched, the operation consumes a cleanup budget slot
    /// even when the caller loses the reply or the object was already gone.
    pub fn deleteObjectTracked(self: *Client, bucket: []const u8, key: []const u8, opts: types.DeleteOptions, dispatched: *bool) !void {
        dispatched.* = false;
        const operation = operation_metrics.runtime.start(.delete);
        defer operation.finish();
        errdefer operation.failed();
        if (opts.cancellation) |token| try token.check();
        dispatched.* = true;
        self.vtable.delete_object(self.ptr, bucket, key, opts) catch |err| {
            // The parallel executor retries this item on the calling worker
            // once the temporary shortage of execution slots has cleared.
            if (err == error.ConcurrencyUnavailable) dispatched.* = false;
            return err;
        };
        if (opts.cancellation) |token| try token.check();
    }

    pub fn listObjects(self: *Client, bucket: []const u8, opts: types.ListOptions) !types.ListResult {
        const operation = operation_metrics.runtime.start(.list);
        defer operation.finish();
        errdefer operation.failed();
        if (opts.max_keys == 0) return error.InvalidPageSize;
        if (opts.max_keys > max_list_page_keys) return error.PageSizeTooLarge;
        if (opts.start_after != null and opts.continuation_token != null) return error.AmbiguousContinuation;
        if (opts.cancellation) |token| try token.check();
        var result = try self.vtable.list_objects(self.ptr, self.allocator, bucket, opts);
        errdefer result.deinit(self.allocator);
        if (opts.cancellation) |token| try token.check();
        return result;
    }

    pub fn listObjectVersions(self: *Client, bucket: []const u8, opts: types.ListObjectVersionsOptions) !types.ListObjectVersionsResult {
        const operation = operation_metrics.runtime.start(.list_versions);
        defer operation.finish();
        errdefer operation.failed();
        if (opts.max_keys == 0) return error.InvalidPageSize;
        if (opts.max_keys > max_list_page_keys) return error.PageSizeTooLarge;
        if (opts.version_id_marker != null and opts.key_marker == null)
            return error.InvalidVersionPagination;
        if (opts.continuation_token != null and (opts.key_marker != null or opts.version_id_marker != null)) return error.AmbiguousContinuation;
        if (opts.cancellation) |token| try token.check();
        const list_versions = self.vtable.list_object_versions orelse return error.ObjectVersionListingUnsupported;
        var result = try list_versions(self.ptr, self.allocator, bucket, opts);
        errdefer result.deinit(self.allocator);
        if (opts.cancellation) |token| try token.check();
        return result;
    }

    /// Lists every physical copy under a prefix, including history and copies
    /// retained by soft delete. A missing bucket is an error, not an empty list.
    pub fn listStoredCopies(self: *Client, bucket: []const u8, opts: types.ListStoredCopiesOptions) !types.ListStoredCopiesResult {
        if (opts.max_keys == 0) return error.InvalidPageSize;
        if (opts.max_keys > max_list_page_keys) return error.PageSizeTooLarge;
        const list = self.vtable.list_stored_copies orelse return self.storedCopiesFromVersions(bucket, opts);
        const operation = operation_metrics.runtime.start(.list_versions);
        defer operation.finish();
        errdefer operation.failed();
        if (opts.cancellation) |token| try token.check();
        var result = try list(self.ptr, self.allocator, bucket, opts);
        errdefer result.deinit(self.allocator);
        if (opts.cancellation) |token| try token.check();
        return result;
    }

    fn storedCopiesFromVersions(self: *Client, bucket: []const u8, opts: types.ListStoredCopiesOptions) !types.ListStoredCopiesResult {
        const alloc = self.allocator;
        var request: types.ListObjectVersionsOptions = .{ .prefix = opts.prefix, .max_keys = opts.max_keys, .cancellation = opts.cancellation };
        // `c` carries an opaque cursor, `k` a key marker, and `m` a key and
        // version marker separated by NUL, which XML listings cannot contain.
        if (opts.continuation_token) |token| {
            if (token.len == 0) return error.InvalidContinuationToken;
            const value = token[1..];
            switch (token[0]) {
                'c' => request.continuation_token = value,
                'k' => request.key_marker = value,
                'm' => {
                    const split = std.mem.indexOfScalar(u8, value, 0) orelse return error.InvalidContinuationToken;
                    request.key_marker = value[0..split];
                    request.version_id_marker = value[split + 1 ..];
                },
                else => return error.InvalidContinuationToken,
            }
        }
        var page = try self.listObjectVersions(bucket, request);
        defer page.deinit(alloc);
        const next: ?[]u8 = if (!page.is_truncated)
            null
        else if (page.next_continuation_token) |value|
            try std.fmt.allocPrint(alloc, "c{s}", .{value})
        else if (page.next_key_marker) |key|
            (if (page.next_version_id_marker) |version|
                try std.fmt.allocPrint(alloc, "m{s}\x00{s}", .{ key, version })
            else
                try std.fmt.allocPrint(alloc, "k{s}", .{key}))
        else
            return error.InvalidListVersionsResponse;
        errdefer if (next) |value| alloc.free(value);
        const entries = try alloc.alloc(types.StoredCopy, page.entries.len);
        // The IDs move; empty placeholders keep the version page releasable.
        for (entries, page.entries) |*copy, *entry| {
            copy.* = .{ .key = entry.key, .id = entry.version_id, .kind = if (entry.is_delete_marker) .delete_marker else .version };
            entry.key = &.{};
            entry.version_id = &.{};
        }
        return .{ .entries = entries, .next_continuation_token = next };
    }

    /// Deletes one listed copy. Deleting `current` on a versioned provider can
    /// leave a `version` behind, so callers relist until nothing remains.
    pub fn deleteStoredCopy(self: *Client, bucket: []const u8, copy: types.StoredCopy, cancellation: ?types.CancellationToken) !void {
        if (copy.kind == .retained) return error.ObjectRetentionActive;
        if (self.vtable.delete_stored_copy) |delete| {
            const operation = operation_metrics.runtime.start(.delete);
            defer operation.finish();
            errdefer operation.failed();
            if (cancellation) |token| try token.check();
            return delete(self.ptr, bucket, copy, cancellation);
        }
        return switch (copy.kind) {
            .current => self.deleteObject(bucket, copy.key, .{ .cancellation = cancellation }),
            .version, .delete_marker => self.deleteObject(bucket, copy.key, .{ .version_id = copy.id, .cancellation = cancellation }),
            .snapshot, .retained => error.InvalidArgument,
        };
    }
};

fn threadedIo() std.Io.Threaded {
    return std.Io.Threaded.init(std.heap.page_allocator, .{});
}

/// Reads a pinned file with bounded cancellation latency.
pub fn readPositionalAllWithCancellation(
    file: std.Io.File,
    io: std.Io,
    body: []u8,
    cancellation: ?types.CancellationToken,
) !void {
    var pinned = try types.FileUploadSource.init(io, file);
    try pinned.source().readExact(0, body, cancellation);
}

test "bounded fallback reads short positional chunks and preserves the previous object on failure" {
    const a = std.testing.allocator;
    var memory = @import("memory.zig").MemoryClient.init(a);
    defer memory.deinit();
    var client = memory.client();
    try client.makeBucket("test");
    const Probe = struct {
        bytes: []const u8 = "pinned body",
        reads: usize = 0,
        changed: bool = false,
        fn read(raw: *anyopaque, off: u64, dst: []u8) !usize {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.reads += 1;
            if (off >= self.bytes.len) return 0;
            const n = @min(2, dst.len, self.bytes.len - off);
            @memcpy(dst[0..n], self.bytes[@intCast(off)..][0..n]);
            return @intCast(n);
        }
        fn validate(raw: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (self.changed and self.reads > 0) return error.SourceFileChanged;
        }
    };
    var probe: Probe = .{};
    var source: types.UploadSource = .{ .size = probe.bytes.len, .ptr = &probe, .read_at = Probe.read, .validate = Probe.validate };
    var written = try client.putSource("test", "key", source, .{});
    defer written.deinit(a);
    try std.testing.expect(probe.reads > 2);

    probe.bytes = "other input";
    probe.reads = 0;
    probe.changed = true;
    try std.testing.expectError(error.SourceFileChanged, client.putSource("test", "key", source, .{}));
    probe.changed = false;
    source.size -= 1;
    try std.testing.expectError(error.SourceFileChanged, client.putSource("test", "key", source, .{}));
    source.size += 2;
    try std.testing.expectError(error.SourceFileChanged, client.putSource("test", "key", source, .{}));
    probe.reads = 0;
    source.size = fallback_upload_limit_bytes + 1;
    try std.testing.expectError(error.StreamingUploadUnsupported, client.putSource("test", "key", source, .{}));
    try std.testing.expectEqual(0, probe.reads);
    var result = try client.getObject("test", "key", .{});
    defer result.deinit(a);
    try std.testing.expectEqualStrings("pinned body", result.body);
}

test "objectstore unpinned reads retry metadata races but preserve explicit versions and cancellation" {
    const a = std.testing.allocator;
    var memory = @import("memory.zig").MemoryClient.init(a);
    defer memory.deinit();
    var base = memory.client();
    try base.makeBucket("test");
    var written = try base.putObject("test", "head", "latest", .{});
    defer written.deinit(a);
    const Probe = struct {
        base: *Client,
        calls: usize = 0,
        failures: usize = 1,
        fn read(raw: *anyopaque, _: Allocator, bucket: []const u8, key: []const u8, opts: types.GetOptions) !types.GetResult {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            if (self.calls <= self.failures) return error.PreconditionFailed;
            return self.base.getObject(bucket, key, opts);
        }
        fn cancelled(raw: *const anyopaque) bool {
            const self: *const @This() = @ptrCast(@alignCast(raw));
            return self.calls != 0;
        }
    };
    var probe = Probe{ .base = &base };
    var vtable = base.vtable.*;
    vtable.get_object = Probe.read;
    var client = Client{ .allocator = a, .ptr = &probe, .vtable = &vtable };
    var read = try client.getObject("test", "head", .{});
    defer read.deinit(a);
    try std.testing.expectEqualStrings("latest", read.body);
    try std.testing.expectEqual(@as(usize, 2), probe.calls);
    probe.calls = 0;
    try std.testing.expectError(error.PreconditionFailed, client.getObject("test", "head", .{ .if_match_etag = written.etag }));
    try std.testing.expectEqual(@as(usize, 1), probe.calls);
    probe.calls = 0;
    try std.testing.expectError(error.PreconditionFailed, client.getObject("test", "head", .{ .version_id = "pinned" }));
    try std.testing.expectEqual(@as(usize, 1), probe.calls);
    probe.calls = 0;
    probe.failures = 10;
    try std.testing.expectError(error.PreconditionFailed, client.getObject("test", "head", .{}));
    try std.testing.expectEqual(@as(usize, 4), probe.calls);
    probe.calls = 0;
    try std.testing.expectError(error.Canceled, client.getObject("test", "head", .{ .cancellation = .{ .ptr = &probe, .is_cancelled_fn = Probe.cancelled } }));
    try std.testing.expectEqual(@as(usize, 1), probe.calls);
}

test "objectstore file reads observe cancellation between bounded chunks" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    const path = try std.fmt.allocPrint(alloc, "/tmp/antfly-objectstore-cancel-read-{d}", .{uniqueNs(io)});
    defer alloc.free(path);
    defer std.Io.Dir.deleteFileAbsolute(io, path) catch {};
    const source_bytes = try alloc.alloc(u8, 3 * 1024 * 1024);
    defer alloc.free(source_bytes);
    @memset(source_bytes, 0x5a);
    {
        var output = try std.Io.Dir.createFileAbsolute(io, path, .{ .truncate = true });
        defer output.close(io);
        try output.writePositionalAll(io, source_bytes, 0);
    }
    const source = try std.Io.Dir.openFileAbsolute(io, path, .{});
    defer source.close(io);
    const body = try alloc.alloc(u8, source_bytes.len);
    defer alloc.free(body);
    @memset(body, 0);
    const State = struct {
        calls: usize = 0,
        fn cancelled(ptr: *const anyopaque) bool {
            const self: *@This() = @ptrCast(@alignCast(@constCast(ptr)));
            self.calls += 1;
            return self.calls >= 2;
        }
    };
    var state = State{};
    const cancellation = types.CancellationToken{ .ptr = &state, .is_cancelled_fn = State.cancelled };
    try std.testing.expectError(error.Canceled, readPositionalAllWithCancellation(source, io, body, cancellation));
    try std.testing.expectEqual(@as(u8, 0x5a), body[0]);
    try std.testing.expectEqual(@as(u8, 0), body[1024 * 1024]);
}

fn openFilePath(io: std.Io, path: []const u8) !std.Io.File {
    return if (std.fs.path.isAbsolute(path))
        try std.Io.Dir.openFileAbsolute(io, path, .{})
    else
        try std.Io.Dir.cwd().openFile(io, path, .{});
}

var unique_counter: std.atomic.Value(u64) = .init(0);

fn uniqueNs(io: std.Io) u64 {
    const now = std.Io.Timestamp.now(io, .awake);
    return @as(u64, @intCast(now.toNanoseconds())) +% unique_counter.fetchAdd(1, .monotonic);
}

test "guarded objectstore writes fail closed without transactional capability" {
    const a = std.testing.allocator;
    var memory = @import("memory.zig").MemoryClient.init(a);
    defer memory.deinit();
    var client = memory.client();
    try client.makeBucket("fixture");
    const options: types.PutOptions = .{ .guard = .{ .key = "progress/HEAD", .etag = "old-epoch" } };
    try std.testing.expectError(error.ObjectOperationUnsupported, client.putObject("fixture", "progress/REINDEX", "checkpoint", options));
    try std.testing.expectError(error.ObjectOperationUnsupported, client.putObjects("fixture", &.{.{ .key = "progress/REINDEX", .body = "checkpoint", .options = options }}));
    try std.testing.expectError(error.ObjectOperationUnsupported, client.putFile("fixture", "progress/REINDEX", "missing-file", options));
    try std.testing.expectError(error.ObjectOperationUnsupported, client.putFileWithIo(std.testing.io, "fixture", "progress/REINDEX", "missing-file", options));
    try std.testing.expectError(error.FileNotFound, client.statObject("fixture", "progress/REINDEX"));
}

test "revision conditional publication is atomic and unsupported generation never falls back" {
    const a = std.testing.allocator;
    var memory = @import("memory.zig").MemoryClient.init(a);
    defer memory.deinit();
    var client = memory.client();
    try client.makeBucket("db");
    var first = try client.compareAndPut("db", "HEAD", "one", null, .{});
    defer first.deinit(a);
    try std.testing.expectError(error.PreconditionFailed, client.compareAndPut("db", "HEAD", "overwrite", null, .{}));
    var captured = try client.getObject("db", "HEAD", .{});
    defer captured.deinit(a);
    const revision = captured.metadata.writeRevision().?;
    var owned = try revision.clone(a);
    defer owned.deinit(a);
    var next = try client.compareAndPut("db", "HEAD", "two", owned, .{});
    defer next.deinit(a);
    try std.testing.expectError(error.PreconditionFailed, client.compareAndPut("db", "HEAD", "stale", owned, .{}));
    try std.testing.expectError(error.PreconditionFailed, client.compareAndDelete("db", "HEAD", owned, .{}));
    try std.testing.expectError(error.ObjectOperationUnsupported, client.compareAndPut("db", "HEAD", "bad", .{ .generation = "1" }, .{}));
    try std.testing.expectError(error.ObjectOperationUnsupported, client.compareAndDelete("db", "HEAD", .{ .generation = "1" }, .{}));
    var unchanged = try client.getObject("db", "HEAD", .{});
    defer unchanged.deinit(a);
    try std.testing.expectEqualStrings("two", unchanged.body);
}

test "object read batches preserve misses and release every allocation on fallback failure" {
    const Harness = struct {
        fn run(a: Allocator) !void {
            var memory = @import("memory.zig").MemoryClient.init(std.testing.allocator);
            defer memory.deinit();
            var base = memory.client();
            try base.makeBucket("db");
            var stored = try base.putObject("db", "one", "first", .{});
            stored.deinit(std.testing.allocator);
            stored = try base.putObject("db", "two", "second", .{});
            stored.deinit(std.testing.allocator);
            base.allocator = a;
            const results = try base.getObjects("db", &.{ .{ .key = "one" }, .{ .key = "missing" }, .{ .key = "two" } });
            defer {
                for (results) |*result| if (result.*) |*value| value.deinit(a);
                a.free(results);
            }
            try std.testing.expectEqualStrings("first", results[0].?.body);
            try std.testing.expectEqual(null, results[1]);
            try std.testing.expectEqualStrings("second", results[2].?.body);
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Harness.run, .{});
}

test "listed downloads publish private files only for the listed object" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    for ([_]bool{ false, true }) |native| {
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();
        const root = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/objects", .{tmp.sub_path});
        defer alloc.free(root);
        const dest = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/restore/tree/file", .{tmp.sub_path});
        defer alloc.free(dest);
        var memory = @import("memory.zig").MemoryClient.init(alloc);
        defer memory.deinit();
        var filesystem = try @import("filesystem.zig").FilesystemClient.initWithIo(alloc, root, io);
        defer filesystem.deinit();
        var store = if (native) filesystem.client() else memory.client();
        var empty = try store.putObject("bucket", "snap", "", .{});
        defer empty.deinit(alloc);
        try store.getFileVersionWithIo(io, "bucket", "snap", dest, 0, empty.etag.?, null);
        var buf: [16]u8 = undefined;
        const relative = "restore/tree/file";
        try std.testing.expectEqualStrings("", try tmp.dir.readFile(io, relative, &buf));
        var first = try store.putObject("bucket", "snap", "alpha", .{});
        defer first.deinit(alloc);
        try store.getFileVersionWithIo(io, "bucket", "snap", dest, 5, first.etag.?, null);
        if (@import("builtin").os.tag != .windows)
            try std.testing.expect((try tmp.dir.statFile(io, relative, .{})).permissions.toMode() & 0o077 == 0);
        var next = try store.putObject("bucket", "snap", "bravo", .{});
        defer next.deinit(alloc);
        try std.testing.expectError(error.PreconditionFailed, store.getFileVersionWithIo(io, "bucket", "snap", dest, 0, empty.etag.?, null));
        try std.testing.expectError(error.PreconditionFailed, store.getFileVersionWithIo(io, "bucket", "snap", dest, 5, first.etag.?, null));
        try std.testing.expectError(error.PreconditionFailed, store.getFileVersionWithIo(io, "bucket", "snap", dest, 5, "", null));
        try std.testing.expectEqualStrings("alpha", try tmp.dir.readFile(io, relative, &buf));
        try store.getFileWithIo(io, "bucket", "snap", dest, .{ .range = .{ .offset = 1, .length = 2 } });
        try std.testing.expectEqualStrings("ra", try tmp.dir.readFile(io, relative, &buf));
        if (@import("builtin").os.tag != .windows)
            try std.testing.expect((try tmp.dir.statFile(io, relative, .{})).permissions.toMode() & 0o077 == 0);
        var dir = try tmp.dir.openDir(io, "restore/tree", .{ .iterate = true });
        defer dir.close(io);
        var iter = dir.iterate();
        try std.testing.expectEqualStrings("file", (try iter.next(io)).?.name);
        try std.testing.expect(try iter.next(io) == null);
    }
}

test "every provider downloads file ranges in parallel with one request each" {
    const alloc = std.testing.allocator;
    var threaded = std.Io.Threaded.init(alloc, .{});
    defer threaded.deinit();
    const io = threaded.io();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/nested/copy", .{tmp.sub_path});
    defer alloc.free(path);
    const size = 2 * transfer.download_part_bytes + 5;

    inline for (.{ @import("s3.zig").Client, @import("gcs.zig").JsonApiClient, @import("azure.zig").Client }, 0..) |Provider, index| {
        var server: @import("test_support.zig").UploadServer = try .init(io);
        defer server.deinit();
        server.await_overlap = true;
        try server.start();
        const endpoint = try server.endpointAlloc(alloc, if (index == 0) "" else "http://");
        var provider = switch (index) {
            0 => try Provider.init(alloc, .{ .addressing_style = .path, .io = io, .credentials = .{
                .endpoint = endpoint,
                .use_ssl = false,
                .access_key_id = try alloc.dupe(u8, "id"),
                .secret_access_key = try alloc.dupe(u8, "key"),
                .region = try alloc.dupe(u8, "us-east-1"),
            } }),
            1 => blk: {
                defer alloc.free(endpoint);
                break :blk try Provider.init(alloc, try @import("gcs.zig").clientConfigForCredentialsAlloc(alloc, .{
                    .source = .bearer_token,
                    .bearer_token = @constCast("token"),
                }, null, endpoint, null, io, io));
            },
            else => blk: {
                defer alloc.free(endpoint);
                break :blk try Provider.init(alloc, try @import("azure.zig").configAlloc(alloc, .{
                    .source = .sas,
                    .sas_token = @constCast("sv=1&sig=a"),
                }, "acct", endpoint, null, io, io));
            },
        };
        defer provider.deinit();
        var store = provider.client();
        try store.getFileVersionWithIo(io, "bucket", "key", path, size, "v1", null);
        const body = try std.Io.Dir.cwd().readFileAlloc(io, path, alloc, .unlimited);
        defer alloc.free(body);
        try std.testing.expectEqual(size, body.len);
        for (body, 0..) |byte, at| if (byte != at >> 20) return error.TestUnexpectedResult;
        try std.testing.expectEqual(3, server.reads.load(.monotonic));
        try std.testing.expect(server.peak.load(.monotonic) > 1);
    }
}

test "tracked delete accounts for cancellation on either side of provider admission" {
    const a = std.testing.allocator;
    var memory = @import("memory.zig").MemoryClient.init(a);
    defer memory.deinit();
    const Provider = struct {
        stop: std.atomic.Value(bool) = .init(true),
        calls: usize = 0,

        fn remove(ptr: *anyopaque, _: []const u8, key: []const u8, _: types.DeleteOptions) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            if (std.mem.eql(u8, key, "busy")) return error.ConcurrencyUnavailable;
            if (std.mem.eql(u8, key, "denied")) return error.AccessDenied;
            self.stop.store(true, .release);
        }
    };
    var provider: Provider = .{};
    var client = memory.client();
    var table = client.vtable.*;
    table.delete_object = Provider.remove;
    client.vtable = &table;
    client.ptr = &provider;
    const opts: types.DeleteOptions = .{ .cancellation = .fromAtomic(&provider.stop) };
    var dispatched = true;
    try std.testing.expectError(error.Canceled, client.deleteObjectTracked("bucket", "early", opts, &dispatched));
    try std.testing.expect(!dispatched);
    try std.testing.expectEqual(0, provider.calls);
    provider.stop.store(false, .release);
    try std.testing.expectError(error.ConcurrencyUnavailable, client.deleteObjectTracked("bucket", "busy", opts, &dispatched));
    try std.testing.expect(!dispatched);
    try std.testing.expectError(error.AccessDenied, client.deleteObjectTracked("bucket", "denied", opts, &dispatched));
    try std.testing.expect(dispatched);
    try std.testing.expectError(error.Canceled, client.deleteObjectTracked("bucket", "late", opts, &dispatched));
    try std.testing.expect(dispatched);
    try std.testing.expectEqual(3, provider.calls);
}

test "conditional mutations require the captured provider token and refuse empty revisions" {
    var payload = "v123".*;
    var meta: types.ObjectMetadata = .{ .bucket = &.{}, .key = &.{}, .content_length = 0 };
    var result: types.PutResult = .{};
    var memory = @import("memory.zig").MemoryClient.init(std.testing.allocator);
    defer memory.deinit();
    var client = memory.client();
    for ([_]bool{ false, true }) |generation| {
        meta.revision_kind = if (generation) .generation else .etag;
        result.revision_kind = if (generation) .generation else .etag;
        for ([_]?[]u8{ null, payload[0..0] }) |absent| {
            meta.etag = if (generation) &payload else absent;
            meta.version_id = if (generation) absent else &payload;
            result.etag = meta.etag;
            result.version_id = meta.version_id;
            try std.testing.expect(meta.writeRevision() == null);
            try std.testing.expect(result.writeRevision() == null);
        }
        const empty: types.ObjectRevision = if (generation) .{ .generation = "" } else .{ .etag = "" };
        try std.testing.expectError(error.InvalidArgument, client.compareAndPut("store", "record", "update", empty, .{}));
        try std.testing.expectError(error.InvalidArgument, client.compareAndDelete("store", "record", empty, .{}));
    }
    try std.testing.expectEqual(0, memory.operationCount());
}
