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

/// Borrowed transport-neutral cancellation source for one object operation.
/// The callback and context must remain valid until the synchronous operation
/// returns. Providers adapt this directly to their HTTP transport so an active
/// request can be interrupted instead of merely discarded after completion.
pub const CancellationToken = struct {
    ptr: *const anyopaque,
    is_cancelled_fn: *const fn (*const anyopaque) bool,

    pub fn fromAtomic(signal: *const std.atomic.Value(bool)) CancellationToken {
        return .{
            .ptr = signal,
            .is_cancelled_fn = struct {
                fn call(raw: *const anyopaque) bool {
                    const value: *const std.atomic.Value(bool) = @ptrCast(@alignCast(raw));
                    return value.load(.acquire);
                }
            }.call,
        };
    }

    pub fn fromCallback(
        ptr: ?*const anyopaque,
        is_cancelled_fn: ?*const fn (*const anyopaque) bool,
    ) ?CancellationToken {
        return .{
            .ptr = ptr orelse return null,
            .is_cancelled_fn = is_cancelled_fn orelse return null,
        };
    }

    pub fn isCancelled(self: CancellationToken) bool {
        return self.is_cancelled_fn(self.ptr);
    }

    pub fn check(self: CancellationToken) !void {
        if (self.isCancelled()) return error.Canceled;
    }
};

/// A native download must validate a listed version on the handle used
/// for the transfer. An unguarded read after a stat is insufficient.
pub const FileDownloadOptions = struct {
    cancellation: ?CancellationToken = null,
    listed: ?struct { size: u64, etag: []const u8 } = null,
};

/// A prefix walk can renew a lease on the calling task. Only the
/// lightweight cancellation probe may be forwarded to file I/O workers.
pub const PrefixControl = struct {
    cancellation: ?CancellationToken = null,
    owner: ?struct {
        ptr: *const anyopaque,
        check_fn: *const fn (*const anyopaque) anyerror!void,
    } = null,

    pub fn check(self: PrefixControl) !void {
        if (self.owner) |owner| try owner.check_fn(owner.ptr);
        if (self.cancellation) |token| try token.check();
    }
};

pub const ObjectChecksumAlgorithm = enum {
    crc32_base64,
    crc32c_base64,
    crc64nvme_base64,
    sha1_base64,
    sha256_hex,
    sha256_base64,
    sha512_base64,
    md5_base64,
    xxhash64_base64,
    xxhash3_base64,
    xxhash128_base64,
};

pub const ObjectChecksumType = enum {
    full_object,
    composite,
    unknown,
};

pub const ObjectChecksum = struct {
    algorithm: ObjectChecksumAlgorithm,
    value: []u8,
    checksum_type: ObjectChecksumType = .full_object,
    /// Number of source parts represented by a composite checksum, when the
    /// provider exposes it separately from the encoded digest.
    part_count: ?u32 = null,

    pub fn clone(self: ObjectChecksum, alloc: Allocator) !ObjectChecksum {
        return .{
            .algorithm = self.algorithm,
            .value = try alloc.dupe(u8, self.value),
            .checksum_type = self.checksum_type,
            .part_count = self.part_count,
        };
    }

    pub fn deinit(self: *ObjectChecksum, alloc: Allocator) void {
        alloc.free(self.value);
        self.* = undefined;
    }
};

pub const ObjectChecksumScope = enum {
    object,
    response_body,
};

/// A provider's atomic current-object publication token. An S3 version ID is
/// not an ETag, and a GCS generation is not an HTTP ETag. Borrowed unless cloned.
pub const ObjectRevision = union(enum) {
    etag: []const u8,
    generation: []const u8,

    /// Only the provider's designated token can guard a write. An empty
    /// token is missing even if another identity is available on the read.
    fn captured(source: anytype) ?ObjectRevision {
        const revision: ObjectRevision = switch (source.revision_kind) {
            .etag => .{ .etag = source.etag orelse return null },
            .generation => .{ .generation = source.version_id orelse return null },
        };
        return if (revision.token().len == 0) null else revision;
    }

    pub fn token(self: ObjectRevision) []const u8 {
        return switch (self) {
            inline else => |bytes| bytes,
        };
    }

    pub fn clone(self: ObjectRevision, alloc: Allocator) !ObjectRevision {
        return switch (self) {
            .etag => |value| .{ .etag = try alloc.dupe(u8, value) },
            .generation => |value| .{ .generation = try alloc.dupe(u8, value) },
        };
    }
    pub fn deinit(self: *ObjectRevision, alloc: Allocator) void {
        switch (self.*) {
            inline else => |value| alloc.free(value),
        }
        self.* = undefined;
    }
};

pub const ObjectMetadata = struct {
    bucket: []u8,
    key: []u8,
    etag: ?[]u8 = null,
    version_id: ?[]u8 = null,
    revision_kind: enum { etag, generation } = .etag,
    checksum: ?ObjectChecksum = null,
    checksum_scope: ObjectChecksumScope = .object,
    content_length: u64,
    content_type: ?[]u8 = null,
    last_modified_unix_ms: ?i64 = null,

    pub fn writeRevision(self: ObjectMetadata) ?ObjectRevision {
        return ObjectRevision.captured(self);
    }

    pub fn deinit(self: *ObjectMetadata, alloc: Allocator) void {
        alloc.free(self.bucket);
        alloc.free(self.key);
        if (self.etag) |value| alloc.free(value);
        if (self.version_id) |value| alloc.free(value);
        if (self.checksum) |*value| value.deinit(alloc);
        if (self.content_type) |value| alloc.free(value);
        self.* = undefined;
    }
};

/// Evidence applies only to the exact non-null generation supplied to the
/// request. It never proves immutability of the current name. Expiry comes from
/// the provider. observed_ms bounds its Date upward for precision and transfer
/// time; callers must refresh provider time before reusing persisted evidence
/// and account for elapsed time and their operation deadline thereafter.
pub const VersionRetention = struct {
    observed_ms: u64,
    until_ms: u64,
    pub fn protectsThrough(self: @This(), deadline_ms: u64) bool {
        return self.observed_ms < self.until_ms and deadline_ms < self.until_ms;
    }
};

/// A stable, repeatable body borrowed for one synchronous upload. The reader
/// may return a short count, including zero at EOF. Validation checks the
/// underlying identity and length captured by the caller.
pub const UploadSource = struct {
    size: u64,
    ptr: *anyopaque,
    read_at: *const fn (*anyopaque, u64, []u8) anyerror!usize,
    validate: *const fn (*anyopaque) anyerror!void,

    pub fn readExact(self: UploadSource, offset: u64, dest: []u8, cancellation: ?CancellationToken) !void {
        if (offset > self.size or dest.len > self.size - offset) return error.SourceFileChanged;
        var copied: usize = 0;
        while (copied < dest.len) {
            if (cancellation) |token| try token.check();
            const chunk = dest[copied..][0..@min(dest.len - copied, 1024 * 1024)];
            const n = try self.read_at(self.ptr, offset + copied, chunk);
            if (n == 0 or n > chunk.len) return error.SourceFileChanged;
            copied += n;
        }
        if (cancellation) |token| try token.check();
    }

    /// Archive readers may share decryption scratch. Serialize their callbacks
    /// while allowing network requests with independent buffers to overlap.
    pub fn readPart(self: UploadSource, io: ?std.Io, mutex: *std.Io.Mutex, offset: u64, dest: []u8, cancellation: ?CancellationToken) !void {
        if (io) |runtime| try mutex.lock(runtime);
        defer if (io) |runtime| mutex.unlock(runtime);
        try self.readExact(offset, dest, cancellation);
        try self.validate(self.ptr);
    }

    pub fn verifyEnd(self: UploadSource, cancellation: ?CancellationToken) !void {
        if (cancellation) |token| try token.check();
        var extra: [1]u8 = undefined;
        if (try self.read_at(self.ptr, self.size, &extra) != 0) return error.SourceFileChanged;
        try self.validate(self.ptr);
        if (cancellation) |token| try token.check();
    }
};

/// The caller owns the open descriptor throughout the upload. Replacing the
/// original path cannot redirect a multipart read to another file.
pub const FileUploadSource = struct {
    io: std.Io,
    file: std.Io.File,
    initial: std.Io.File.Stat,

    pub fn init(io: std.Io, file: std.Io.File) !FileUploadSource {
        const initial = try file.stat(io);
        if (initial.kind != .file) return error.UnsupportedBackupArtifact;
        return .{ .io = io, .file = file, .initial = initial };
    }

    pub fn source(self: *FileUploadSource) UploadSource {
        return .{ .size = self.initial.size, .ptr = self, .read_at = readAt, .validate = validate };
    }

    fn readAt(ptr: *anyopaque, offset: u64, bytes: []u8) !usize {
        const self: *FileUploadSource = @ptrCast(@alignCast(ptr));
        return self.file.readPositionalAll(self.io, bytes, offset);
    }

    fn validate(ptr: *anyopaque) !void {
        const self: *FileUploadSource = @ptrCast(@alignCast(ptr));
        const stat = try self.file.stat(self.io);
        if (stat.inode != self.initial.inode or stat.size != self.initial.size or !std.meta.eql(stat.mtime, self.initial.mtime))
            return error.SourceFileChanged;
    }
};

pub const PutOptions = struct {
    /// Atomically compare another coordination key with this write. Providers
    /// without a transactional namespace must reject this capability.
    guard: ?struct { key: []const u8, etag: []const u8 } = null,
    content_type: ?[]const u8 = null,
    if_match_etag: ?[]const u8 = null,
    if_none_match: bool = false,
    /// Optional full-object SHA-256 supplied by callers that already hashed
    /// the body. S3-compatible implementations persist this as provider
    /// checksum metadata so later integrity checks remain metadata-only.
    checksum_sha256_base64: ?[]const u8 = null,
    /// Optional caller-computed SHA-256 in lowercase hexadecimal form. GCS JSON
    /// uploads persist this as informational custom metadata only. Providers do
    /// not validate custom metadata against object bytes, so consumers must not
    /// treat it as an authenticated `ObjectChecksum`.
    checksum_sha256_hex: ?[]const u8 = null,
    /// Borrowed for the duration of this operation. Remote providers interrupt
    /// their active transport; streaming providers check between bounded
    /// chunks and before the final publication step.
    cancellation: ?CancellationToken = null,
};

pub const BucketOptions = struct {
    /// Borrowed for the duration of bucket discovery or creation. Remote
    /// providers must attach it to the active transport, since provisioning is
    /// part of the caller's operation budget rather than repository startup.
    cancellation: ?CancellationToken = null,
};

pub const GetOptions = struct {
    version_id: ?[]const u8 = null,
    range: ?ByteRange = null,
    /// Strong conditional read. Implementations must return
    /// `error.PreconditionFailed` rather than data from another object version.
    if_match_etag: ?[]const u8 = null,
    part_number: ?u32 = null,
    /// Skip the initial metadata request when response-derived metadata is
    /// sufficient. A conditional read may still need a bounded lookup of
    /// the exact generation to verify a different media ETag (GCS).
    skip_metadata_probe: bool = false,
    /// Bound successful body bytes buffered by transports for this request.
    /// Provider error responses may use a separate bounded transport ceiling.
    max_response_bytes: ?usize = null,
    /// Borrowed for the duration of this operation. Remote providers interrupt
    /// their active transport; local providers check between bounded chunks.
    cancellation: ?CancellationToken = null,
};

pub const StatOptions = struct {
    version_id: ?[]const u8 = null,
    cancellation: ?CancellationToken = null,
};

pub const DeleteOptions = struct {
    version_id: ?[]const u8 = null,
    if_match_etag: ?[]const u8 = null,
    /// Borrowed for the duration of this operation. Remote providers interrupt
    /// their active transport; local providers check before committing delete.
    cancellation: ?CancellationToken = null,
};

pub const ListOptions = struct {
    prefix: []const u8 = "",
    recursive: bool = true,
    delimiter: []const u8 = "/",
    /// Exclusive lexicographic lower bound. Providers with an inclusive native
    /// primitive (notably GCS `startOffset`) must normalize their first page.
    start_after: ?[]const u8 = null,
    /// Opaque provider cursor. Mutually exclusive with `start_after`.
    continuation_token: ?[]const u8 = null,
    max_keys: u32 = 1000,
    /// Borrowed for the duration of one listing page. Providers attach this
    /// to remote transport and local implementations check it while walking
    /// bounded candidates.
    cancellation: ?CancellationToken = null,
};

/// One immutable entry returned by a provider's object-version inventory.
/// Delete markers are entries too and must be deleted by version ID when a
/// caller needs to prove that a versioned prefix is physically empty.
pub const ObjectVersionEntry = struct {
    key: []u8,
    version_id: []u8,
    is_delete_marker: bool,

    pub fn deinit(self: *ObjectVersionEntry, alloc: Allocator) void {
        alloc.free(self.key);
        alloc.free(self.version_id);
        self.* = undefined;
    }
};

/// One physical copy held under a key, for callers that must prove a prefix
/// empty. Unlike `ObjectVersionEntry`, this covers copies which a provider
/// cannot address by version ID alone.
pub const StoredCopy = struct {
    key: []u8,
    /// Version or snapshot ID. Empty for a current object without one.
    id: []u8,
    kind: Kind,
    /// When a `retained` copy disappears, if the provider reports it.
    retained_until_ms: ?u64 = null,

    pub const Kind = enum {
        /// Deleted by name. Versioned providers may demote it to `version`.
        current,
        version,
        delete_marker,
        snapshot,
        /// Already deleted, but still held by a soft-delete policy. Callers
        /// cannot remove it before the provider's retention ends.
        retained,
    };

    pub fn deinit(self: *StoredCopy, alloc: Allocator) void {
        alloc.free(self.key);
        alloc.free(self.id);
        self.* = undefined;
    }
};

pub const ListStoredCopiesOptions = struct {
    prefix: []const u8 = "",
    /// Opaque cursor from the previous page of the same listing.
    continuation_token: ?[]const u8 = null,
    max_keys: u32 = 1000,
    cancellation: ?CancellationToken = null,
};

/// An empty page can still have a continuation token.
pub const ListStoredCopiesResult = struct {
    entries: []StoredCopy,
    next_continuation_token: ?[]u8 = null,
    soft_delete: SoftDelete = .not_reported,

    pub const SoftDelete = enum {
        /// This page does not say. The provider has no such listing, or
        /// answers it on another page, or always shows retained copies.
        not_reported,
        /// This page lists soft-deleted copies.
        listed,
        /// The provider will not list them because no policy is active. Copies
        /// deleted under an earlier policy may still be held, unseen.
        unavailable,
    };

    pub fn deinit(self: *ListStoredCopiesResult, alloc: Allocator) void {
        for (self.entries) |*entry| entry.deinit(alloc);
        alloc.free(self.entries);
        if (self.next_continuation_token) |value| alloc.free(value);
        self.* = undefined;
    }
};

pub const ListObjectVersionsOptions = struct {
    continuation_token: ?[]const u8 = null,
    cancellation: ?CancellationToken = null,
    prefix: []const u8 = "",
    /// S3-style pagination is a tuple. `version_id_marker` is invalid without
    /// `key_marker`; a key marker alone is permitted by the provider API.
    key_marker: ?[]const u8 = null,
    version_id_marker: ?[]const u8 = null,
    max_keys: u32 = 1000,
};

pub const ByteRange = struct {
    offset: u64,
    length: ?u64 = null,
};

/// Independent writes; a failed batch may leave successful uploads behind.
pub const PutObjectRequest = struct {
    key: []const u8,
    body: []const u8,
    options: PutOptions = .{},
};

/// Independent reads; missing objects are returned as null entries.
pub const GetObjectRequest = struct { key: []const u8, options: GetOptions = .{} };

pub const PutResult = struct {
    etag: ?[]u8 = null,
    version_id: ?[]u8 = null,
    revision_kind: enum { etag, generation } = .etag,
    pub fn writeRevision(self: PutResult) ?ObjectRevision {
        return ObjectRevision.captured(self);
    }

    pub fn deinit(self: *PutResult, alloc: Allocator) void {
        if (self.etag) |value| alloc.free(value);
        if (self.version_id) |value| alloc.free(value);
        self.* = undefined;
    }
};

pub const GetResult = struct {
    /// Wire response metadata; local providers leave these null.
    response_status: ?u16 = null,
    response_etag_strong: bool = false,
    response_range: ?ContentRange = null,
    /// The provider adapter verified the supplied If-Match condition for
    /// the returned object. When media and JSON ETags differ, the adapter
    /// can verify the tag against metadata for the same generation.
    /// Hosts that do not supply this proof retain response-evidence validation.
    conditional_etag_verified: bool = false,
    body: []u8,
    metadata: ObjectMetadata,

    pub fn deinit(self: *GetResult, alloc: Allocator) void {
        alloc.free(self.body);
        self.metadata.deinit(alloc);
        self.* = undefined;
    }
};

pub const ListEntry = struct {
    /// Provider-computed earliest deletion/replacement time, not user metadata.
    retention_until_ms: ?u64 = null,
    key: []u8,
    etag: ?[]u8 = null,
    size: u64,
    last_modified_unix_ms: ?i64 = null,

    pub fn deinit(self: *ListEntry, alloc: Allocator) void {
        alloc.free(self.key);
        if (self.etag) |value| alloc.free(value);
        self.* = undefined;
    }
};

pub const ObjectPart = struct {
    part_number: u32,
    size: u64,
    etag: ?[]u8 = null,

    pub fn deinit(self: *ObjectPart, alloc: Allocator) void {
        if (self.etag) |value| alloc.free(value);
        self.* = undefined;
    }
};

pub const ObjectAttributes = struct {
    etag: ?[]u8 = null,
    version_id: ?[]u8 = null,
    content_length: u64,
    content_type: ?[]u8 = null,
    parts: []ObjectPart,

    pub fn deinit(self: *ObjectAttributes, alloc: Allocator) void {
        if (self.etag) |value| alloc.free(value);
        if (self.version_id) |value| alloc.free(value);
        if (self.content_type) |value| alloc.free(value);
        for (self.parts) |*part| part.deinit(alloc);
        alloc.free(self.parts);
        self.* = undefined;
    }
};

pub const ListResult = struct {
    entries: []ListEntry,
    common_prefixes: [][]u8 = &.{},
    next_continuation_token: ?[]u8 = null,

    pub fn deinit(self: *ListResult, alloc: Allocator) void {
        for (self.entries) |*entry| entry.deinit(alloc);
        alloc.free(self.entries);
        for (self.common_prefixes) |prefix| alloc.free(prefix);
        alloc.free(self.common_prefixes);
        if (self.next_continuation_token) |value| alloc.free(value);
        self.* = undefined;
    }
};

pub const ListObjectVersionsResult = struct {
    next_continuation_token: ?[]u8 = null,
    entries: []ObjectVersionEntry,
    is_truncated: bool,
    next_key_marker: ?[]u8 = null,
    next_version_id_marker: ?[]u8 = null,

    pub fn deinit(self: *ListObjectVersionsResult, alloc: Allocator) void {
        for (self.entries) |*entry| entry.deinit(alloc);
        alloc.free(self.entries);
        if (self.next_continuation_token) |value| alloc.free(value);
        if (self.next_key_marker) |value| alloc.free(value);
        if (self.next_version_id_marker) |value| alloc.free(value);
        self.* = undefined;
    }
};

test "object metadata owns strings" {
    const alloc = std.testing.allocator;
    var meta = ObjectMetadata{
        .bucket = try alloc.dupe(u8, "bucket"),
        .key = try alloc.dupe(u8, "key"),
        .etag = try alloc.dupe(u8, "etag"),
        .checksum = .{
            .algorithm = .sha256_hex,
            .value = try alloc.dupe(u8, "abcd"),
            .checksum_type = .full_object,
        },
        .content_length = 1,
    };
    meta.deinit(alloc);
}

test "object attributes own part metadata" {
    const alloc = std.testing.allocator;
    var attrs = ObjectAttributes{
        .etag = try alloc.dupe(u8, "etag"),
        .version_id = try alloc.dupe(u8, "v1"),
        .content_length = 42,
        .content_type = try alloc.dupe(u8, "application/octet-stream"),
        .parts = try alloc.alloc(ObjectPart, 1),
    };
    attrs.parts[0] = .{
        .part_number = 1,
        .size = 42,
        .etag = try alloc.dupe(u8, "part-etag"),
    };
    attrs.deinit(alloc);
}

/// A single, closed HTTP byte range. Wildcard totals and multipart ranges are
/// unsuitable for immutable random access and deliberately rejected.
pub const ContentRange = struct {
    offset: u64,
    length: u64,
    total: u64,
    pub fn parse(value: []const u8) !ContentRange {
        if (!std.mem.startsWith(u8, value, "bytes ")) return error.InvalidContentRange;
        const dash = std.mem.indexOfScalarPos(u8, value, 6, '-') orelse return error.InvalidContentRange;
        const slash = std.mem.indexOfScalarPos(u8, value, dash + 1, '/') orelse return error.InvalidContentRange;
        const offset = try decimal(value[6..dash]);
        const end = try decimal(value[dash + 1 .. slash]);
        const total = try decimal(value[slash + 1 ..]);
        if (end < offset or end >= total) return error.InvalidContentRange;
        return .{ .offset = offset, .length = end - offset + 1, .total = total };
    }
    fn decimal(value: []const u8) !u64 {
        if (value.len == 0) return error.InvalidContentRange;
        for (value) |byte| if (byte < '0' or byte > '9') return error.InvalidContentRange;
        return std.fmt.parseInt(u64, value, 10) catch error.InvalidContentRange;
    }
};
test "HTTP content range rejects open multipart malformed and overflow ranges" {
    try std.testing.expectEqual(ContentRange{ .offset = 2, .length = 4, .total = 16 }, try ContentRange.parse("bytes 2-5/16"));
    for ([_][]const u8{ "bytes 2-5/*", "bytes 2-1/16", "bytes 2-16/16", "bytes -2-5/16", "bytes 2-5/16,18-19/20", "bytes 2-5/18446744073709551616", "bytes +2-5/16", "bytes 0-0/0" }) |value| try std.testing.expectError(error.InvalidContentRange, ContentRange.parse(value));
}

pub fn isStrongEtag(value: ?[]const u8) bool {
    const tag = value orelse return false;
    if (tag.len < 2 or tag[0] != '"' or tag[tag.len - 1] != '"') return false;
    for (tag[1 .. tag.len - 1]) |byte| if (byte < 0x21 or byte == 0x22 or byte == 0x7f) return false;
    return true;
}

// JSON exposes bare tags while HTTP can quote the same opaque value.
// A weak tag, wildcard or malformed list cannot prove a strong match.
fn entityTagValue(value: []const u8) ?[]const u8 {
    if (isStrongEtag(value)) return value[1 .. value.len - 1];
    if (value.len == 0 or std.mem.eql(u8, value, "*")) return null;
    for (value) |c| if (c < 0x21 or c == 0x7f or c == '"' or c == ',') return null;
    return value;
}

/// Match one opaque provider revision, whether quoted on the wire or
/// supplied by a metadata API as a bare string. HTTP success is insufficient.
pub fn sameEntityTag(expected: []const u8, actual: ?[]const u8) bool {
    const left = entityTagValue(expected) orelse return false;
    const right = entityTagValue(actual orelse return false) orelse return false;
    return std.mem.eql(u8, left, right);
}

test "conditional object revisions require a single matching entity tag" {
    try std.testing.expect(sameEntityTag("x", "\"x\""));
    try std.testing.expect(sameEntityTag("\"x\"", "x"));
    try std.testing.expect(sameEntityTag("\"x,y\"", "\"x,y\""));
    try std.testing.expect(!sameEntityTag("x", null));
    try std.testing.expect(!sameEntityTag("x", "X"));
    for ([_][]const u8{ "", "*", "x,y", "x y", "W/\"x\"", "\"x\", \"y\"", "\"x", "x\n" }) |invalid| {
        try std.testing.expect(!sameEntityTag(invalid, invalid));
        try std.testing.expect(!sameEntityTag("x", invalid));
    }
}
