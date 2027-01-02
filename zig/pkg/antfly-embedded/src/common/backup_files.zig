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
const fs_paths = @import("antfly_runtime_fs").fs_paths;
const codec = @import("../storage/encrypted_backup.zig");
const backup_codec = @import("../storage/backup_codec.zig");
const Keyring = @import("secret_keyring.zig").Keyring;
const Allocator = std.mem.Allocator;
const Dir = std.Io.Dir;

/// Filesystem publication within the caller's already resolved directory.
/// The caller owns any repository lock and the directory lifetime.
pub const Publication = struct {
    const CancellationToken = @import("antfly_cancellation").CancellationToken;
    const private_permissions: std.Io.File.Permissions = .fromMode(0o600);

    pub fn createPrivate(io: std.Io, parent: Dir, path: []const u8, options: Dir.CreateFileOptions) !std.Io.File {
        var flags = options;
        flags.permissions = private_permissions;
        return parent.createFile(io, path, flags);
    }

    pub fn stage(io: std.Io, parent: Dir, basename: []const u8) !std.Io.File.Atomic {
        return parent.createFileAtomic(io, basename, .{
            .permissions = private_permissions,
            .make_path = false,
            .replace = false,
        });
    }

    /// Plain exports may replace an earlier backup, but must leave every
    /// mounted input intact. Follow links on both sides, including a database
    /// or projected keyring whose target has the requested archive name.
    fn requireSeparateOutput(io: std.Io, parent: Dir, name: []const u8, inputs: []const ?[]const u8) !void {
        const output = parent.statFile(io, name, .{}) catch |err| switch (err) {
            error.FileNotFound => return,
            else => return err,
        };
        for (inputs) |source| {
            const path = source orelse continue;
            const current = Dir.cwd().statFile(io, path, .{}) catch |err| switch (err) {
                // A mounted Lite connection can outlive its keyring.
                error.FileNotFound => continue,
                else => return err,
            };
            if (current.inode == output.inode and current.kind == output.kind) return error.InvalidArgument;
        }
    }

    pub fn writeAndSync(io: std.Io, file: std.Io.File, data: []const u8, cancellation: CancellationToken) !void {
        var buffer: [4096]u8 = undefined;
        var writer = file.writer(io, &buffer);
        var remaining = data;
        while (remaining.len != 0) {
            try cancellation.check();
            const n = @min(1024 * 1024, remaining.len);
            try writer.interface.writeAll(remaining[0..n]);
            remaining = remaining[n..];
        }
        try writer.end();
        try cancellation.check();
        try file.sync(io);
    }

    pub fn commit(io: std.Io, staged: *std.Io.File.Atomic) !bool {
        staged.link(io) catch |err| switch (err) {
            error.PathAlreadyExists => return false,
            else => return err,
        };
        try fs_paths.syncDirectoryHandlePortable(io, staged.dir);
        return true;
    }

    // An unsealed single-shard export has a companion manifest. Its name
    // is fixed by the archive name. Retry only an identical regular file,
    // including after a crash between committing the pair's two names.
    const Companion = struct {
        alloc: Allocator,
        bytes: []const u8,

        fn ensure(self: Companion, io: std.Io, parent: Dir, archive: []const u8, cancellation: CancellationToken) !void {
            const name = try std.fmt.allocPrint(self.alloc, "{s}.manifest.json", .{archive});
            defer self.alloc.free(name);
            if (try writeIfAbsent(io, parent, name, self.bytes, cancellation)) return;
            var file = try parent.openFile(io, name, .{ .follow_symlinks = false, .allow_directory = false });
            defer file.close(io);
            const initial = try file.stat(io);
            if (initial.kind != .file or initial.size != self.bytes.len) return error.PathAlreadyExists;
            var block: [8192]u8 = undefined;
            defer std.crypto.secureZero(u8, &block);
            var offset: usize = 0;
            while (offset < self.bytes.len) {
                try cancellation.check();
                const n = @min(block.len, self.bytes.len - offset);
                if (try file.readPositionalAll(io, block[0..n], offset) != n or
                    !std.mem.eql(u8, block[0..n], self.bytes[offset..][0..n])) return error.PathAlreadyExists;
                offset += n;
            }
            const current = try parent.statFile(io, name, .{ .follow_symlinks = false });
            if (!@import("backup_generation.zig").localArtifactStatsEqual(initial, current)) return error.SourceFileChanged;
            try fs_paths.syncDirectoryHandlePortable(io, parent);
        }
    };

    pub fn writeControlFile(io: std.Io, path: []const u8, bytes: []const u8) !void {
        var parent = try Dir.cwd().openDir(io, std.fs.path.dirname(path) orelse ".", .{});
        defer parent.close(io);
        if (!try writeIfAbsent(io, parent, std.fs.path.basename(path), bytes, .none)) return error.PathAlreadyExists;
    }

    pub fn writeIfAbsent(io: std.Io, parent: Dir, basename: []const u8, data: []const u8, cancellation: CancellationToken) !bool {
        var staged = try stage(io, parent, basename);
        defer staged.deinit(io);
        try writeAndSync(io, staged.file, data, cancellation);
        try cancellation.check();
        return commit(io, &staged);
    }
};

/// One monotonic deadline covers the complete local operation, including
/// source inspection, streaming, recovery checks and private-file sync.
/// Tokens borrow this value and must not outlive their owning operation.
pub const LocalBudget = struct {
    io: std.Io,
    deadline_ns: ?i96,

    pub fn parseMillis(bytes: []const u8) !u64 {
        if (bytes.len == 0) return error.InvalidArguments;
        for (bytes) |c| if (!std.ascii.isDigit(c)) return error.InvalidArguments;
        const millis = std.fmt.parseInt(u64, bytes, 10) catch return error.InvalidArguments;
        if (millis == 0) return error.InvalidArguments;
        return millis;
    }

    pub fn init(io: std.Io, deadline_ms: ?u64) !LocalBudget {
        try io.checkCancel();
        const millis = deadline_ms orelse return .{ .io = io, .deadline_ns = null };
        if (millis == 0) return error.InvalidArguments;
        const duration = @as(i96, millis) * std.time.ns_per_ms;
        const end = std.math.add(i96, std.Io.Clock.awake.now(io).nanoseconds, duration) catch return error.InvalidArguments;
        return .{ .io = io, .deadline_ns = end };
    }

    pub fn check(self: *const LocalBudget) !void {
        try self.io.checkCancel();
        if (self.deadline_ns) |end| {
            if (std.Io.Clock.awake.now(self.io).nanoseconds >= end) return error.DeadlineExceeded;
        }
    }

    fn checkpoint(ptr: *const anyopaque) !void {
        const self: *const LocalBudget = @ptrCast(@alignCast(ptr));
        try self.check();
    }

    pub fn token(self: *const LocalBudget) Publication.CancellationToken {
        return .{ .ptr = self, .check_fn = checkpoint };
    }
};

pub const Cipher = codec.Cipher;

pub const default_input_limit = 64 * 1024 * 1024 * 1024;

pub const Verification = struct {
    archive: codec.Verification,
    size_bytes: u64,
    sha256: [64]u8,

    /// Only verify() constructs this evidence, after the unscoped archive
    /// identity, terminal frame, EOF and source generation all verify.
    pub fn reportJson(self: *const Verification, alloc: Allocator) ![]u8 {
        const dependency = try self.archive.verifiedFor(codec.keyIdentity(&self.archive.stream_id));
        return dependency.reportJson(alloc, .backup_stream, .{
            .format = "afe",
            .size_bytes = self.size_bytes,
            .sha256 = self.sha256[0..],
            .stream_id = self.archive.stream_id[0..],
            .cipher = self.archive.cipher.name(),
            .manifest_bytes = self.archive.manifest_bytes,
            .payload_bytes = self.archive.payload_bytes,
            .payload_format = @tagName(self.archive.payload_format),
        }, .{});
    }
};

pub const verifySourcePath = @import("backup_generation.zig").verifySourcePath;

pub const keyringStat = @import("backup_generation.zig").keyringStat;

pub fn verify(alloc: Allocator, io: std.Io, path: []const u8, keyring: []const u8, max_input: u64, max_expanded: u64) !Verification {
    return verifyStream(alloc, io, path, keyring, max_input, max_expanded, null);
}

pub const auth_seed_scope = "antfly/standby/auth-seed/v1";

pub fn authSeedMember(generation: []const u8) [64]u8 {
    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(generation, &digest, .{});
    return std.fmt.bytesToHex(digest, .lower);
}

pub fn verifyAuthSeed(validate: codec.PayloadValidator, alloc: Allocator, io: std.Io, path: []const u8, generation: []const u8, keyring: []const u8, limit: u64) ![]u8 {
    if (generation.len == 0) return error.InvalidArgument;
    const member = authSeedMember(generation);
    const record = @import("secret_record.zig");
    const binding: record.Identity = .{ .scope = auth_seed_scope, .key = &member, .revision = 1 };
    const scanned = try verifyStream(alloc, io, path, keyring, limit, limit, .{ .binding = binding, .generation = generation, .validate = validate });
    defer scanned.archive.deinit(alloc);
    if (scanned.archive.manifest_bytes != 8 or scanned.archive.payload_bytes == 0) return error.InvalidEncryptedBackup;
    const dependency = try scanned.archive.verifiedFor(binding);
    return dependency.reportJson(alloc, .backup_stream, .{
        .format = "auth_seed",
        .credentials_validated = true,
        .generation = generation,
        .size_bytes = scanned.size_bytes,
        .sha256 = scanned.sha256[0..],
        .stream_id = scanned.archive.stream_id[0..],
        .cipher = scanned.archive.cipher.name(),
        .payload_bytes = scanned.archive.payload_bytes,
    }, .{});
}

const AuthValidation = struct {
    binding: @import("secret_record.zig").Identity,
    generation: []const u8,
    validate: codec.PayloadValidator,
};

fn verifyStream(alloc: Allocator, io: std.Io, path: []const u8, keyring: []const u8, max_input: u64, max_expanded: u64, auth: ?AuthValidation) !Verification {
    var source = try Dir.cwd().openFile(io, path, .{});
    defer source.close(io);
    const stat = try source.stat(io);
    if (stat.kind != .file) return error.InvalidBackupRequest;
    if (stat.size > max_input) return error.BackupInputLimitExceeded;
    var rb: [8192]u8 = undefined;
    var reader = source.reader(io, &rb);
    var lb: [8192]u8 = undefined;
    var limited = reader.interface.limited(.limited64(stat.size), &lb);
    var hash = std.crypto.hash.sha2.Sha256.init(.{});
    var hb: [8192]u8 = undefined;
    var hashed = limited.interface.hashed(&hash, &hb);
    const ring_stat = try keyringStat(io, keyring);
    var ring: Keyring = .{ .alloc = alloc, .io = io, .path = keyring };
    const archive = if (auth) |check|
        try codec.verifyScopedPayload(alloc, ring.provider(), &hashed.reader, check.binding, @min(stat.size, max_expanded), check.generation, check.validate)
    else
        try codec.verify(alloc, ring.provider(), &hashed.reader, max_expanded);
    errdefer archive.deinit(alloc);
    var extra: [1]u8 = undefined;
    if (limited.remaining != .nothing or try reader.interface.readSliceShort(&extra) != 0) return error.SourceFileChanged;
    try verifySourcePath(io, path, stat);
    try verifySourcePath(io, keyring, ring_stat);
    return .{ .archive = archive, .size_bytes = stat.size, .sha256 = std.fmt.bytesToHex(hash.finalResult(), .lower) };
}

pub fn verifyDirectoryKey(alloc: Allocator, io: std.Io, path: []const u8, owner: []const u8, keyring_path: []const u8) ![]u8 {
    const directory = @import("directory_key.zig");
    const file = try Dir.cwd().openFile(io, path, .{});
    defer file.close(io);
    const initial = try file.stat(io);
    if (initial.kind != .file or initial.size > directory.max_envelope_bytes) return error.InvalidDirectoryKeyEnvelope;
    const bytes = try alloc.alloc(u8, @intCast(initial.size));
    defer alloc.free(bytes);
    if (try file.readPositionalAll(io, bytes, 0) != bytes.len) return error.SourceFileChanged;
    const ring_stat = try keyringStat(io, keyring_path);
    var keys: Keyring = .{ .alloc = alloc, .io = io, .path = keyring_path };
    const json = try directory.verifyRetainedEnvelopeJson(alloc, .{ .io = io, .provider = keys.provider(), .owner = owner }, bytes);
    errdefer alloc.free(json);
    try verifySourcePath(io, keyring_path, ring_stat);
    try verifySourcePath(io, path, initial);
    return json;
}

const directory_wal = @import("../storage/lsm_backend/wal.zig");
pub const IndexLsmScope = @import("../storage/lsm_backend/wal_cipher.zig").IndexLsmScope;
pub const DirectoryWalSegment = struct {
    path: []const u8,
    envelope: []const u8,
    owner: []const u8,
    keyring: []const u8,
    lane: directory_wal.Lane,
    segment: u64,
    lsm_scope: ?IndexLsmScope = null,
    index_name: ?[]const u8 = null,
};

fn retainedIndexLsm(parent: *const directory_wal.Protection, scope: IndexLsmScope, index_name: ?[]const u8) !directory_wal.Protection {
    return scope.deriveEnrolled(parent, index_name orelse return error.InvalidArgument);
}

const DirectoryArtifact = struct {
    file: std.Io.File,
    file_stat: std.Io.File.Stat,
    ring_stat: std.Io.File.Stat,
    envelope_stat: std.Io.File.Stat,
    envelope_bytes: []u8,
    protection: directory_wal.Protection,
    envelope_sha256: [64]u8,
    dependency: @import("secret_record.zig").KeyDependency,

    fn open(alloc: Allocator, io: std.Io, request: anytype, max_input: u64) !DirectoryArtifact {
        const directory = @import("directory_key.zig");
        const envelope = try Dir.cwd().openFile(io, request.envelope, .{ .follow_symlinks = false, .allow_directory = false });
        defer envelope.close(io);
        const key_stat = try envelope.stat(io);
        if (key_stat.kind != .file or key_stat.size > directory.max_envelope_bytes) return error.InvalidDirectoryKeyEnvelope;
        const file = try Dir.cwd().openFile(io, request.path, .{ .follow_symlinks = false, .allow_directory = false });
        errdefer file.close(io);
        const initial = try file.stat(io);
        if (initial.kind != .file) return error.InvalidBackupRequest;
        if (key_stat.size > max_input or initial.size > max_input - key_stat.size) return error.BackupInputLimitExceeded;
        const bytes = try alloc.alloc(u8, @intCast(key_stat.size));
        errdefer alloc.free(bytes);
        if (try envelope.readPositionalAll(io, bytes, 0) != bytes.len) return error.SourceFileChanged;
        const ring_stat = try keyringStat(io, request.keyring);
        var keys: Keyring = .{ .alloc = alloc, .io = io, .path = request.keyring };
        var dependency: @import("secret_record.zig").KeyDependency = undefined;
        var material = try directory.unlock(.{ .io = io, .provider = keys.provider(), .owner = request.owner }, bytes, &dependency);
        defer material.deinit();
        var digest: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(bytes, &digest, .{});
        return .{
            .file = file,
            .file_stat = initial,
            .ring_stat = ring_stat,
            .envelope_stat = key_stat,
            .envelope_bytes = bytes,
            .protection = directory_wal.Protection.initForManaged(io, &material),
            .envelope_sha256 = std.fmt.bytesToHex(digest, .lower),
            .dependency = dependency,
        };
    }

    fn deinit(self: *DirectoryArtifact, alloc: Allocator, io: std.Io) void {
        self.file.close(io);
        self.protection.deinit();
        alloc.free(self.envelope_bytes);
    }

    fn recheck(self: *const DirectoryArtifact, io: std.Io, request: anytype) !void {
        try verifySourcePath(io, request.path, self.file_stat);
        try verifySourcePath(io, request.keyring, self.ring_stat);
        try verifySourcePath(io, request.envelope, self.envelope_stat);
    }

    fn selectLsm(self: *DirectoryArtifact, scope: ?IndexLsmScope, index_name: ?[]const u8) !void {
        const level = scope orelse {
            if (index_name != null) return error.InvalidArgument;
            return;
        };
        const derived = try retainedIndexLsm(&self.protection, level, index_name);
        self.protection.deinit();
        self.protection = derived;
    }
};

pub fn verifyDirectoryWalSegment(alloc: Allocator, io: std.Io, request: DirectoryWalSegment, max_input: u64) ![]u8 {
    var artifact = try DirectoryArtifact.open(alloc, io, request, max_input);
    defer artifact.deinit(alloc, io);
    try artifact.selectLsm(request.lsm_scope, request.index_name);
    var buffer: [64 * 1024]u8 = undefined;
    var input = artifact.file.reader(io, &buffer);
    const verified = try directory_wal.verifyRetainedSegment(alloc, &input.interface, artifact.file_stat.size, &artifact.protection, request.lane, request.segment);
    try artifact.recheck(io, request);
    return artifact.dependency.reportJson(alloc, .directory, .{
        .format = "directory_wal_segment",
        .lane = @tagName(request.lane),
        .segment = request.segment,
        .lsm_scope = request.lsm_scope,
        .index_name = request.index_name,
        .size_bytes = artifact.file_stat.size,
        .sha256 = std.fmt.bytesToHex(verified.sha256, .lower),
        .envelope_sha256 = artifact.envelope_sha256,
        .store_id = std.fmt.bytesToHex(artifact.protection.scope_id, .lower),
        .aes256_gcm_records = verified.aes256_gcm_records,
    }, .{ .emit_null_optional_fields = false });
}

pub const DirectoryIndexWal = struct {
    pub const Kind = enum { exact_vector, source_vector, hbc_posting };
    path: []const u8,
    envelope: []const u8,
    owner: []const u8,
    keyring: []const u8,
    kind: Kind,
    generation: u64,
    /// null is a physical audit with no claim of committed membership.
    committed_bytes: ?usize,
    checkpoint_prefix: ?usize = null,
    index_name: ?[]const u8 = null,
};

fn retainedVectorOwner(parent: *const directory_wal.Protection, kind: DirectoryIndexWal.Kind, index_name: ?[]const u8) !directory_wal.Protection {
    if (index_name != null) return error.InvalidArgument;
    return switch (kind) {
        .exact_vector => if (parent.index_format == .graph) parent.* else error.LsmDirectoryIndexProtectionRequired,
        .source_vector => parent.deriveSourceVectors() orelse error.LsmDirectoryIndexProtectionRequired,
        .hbc_posting => unreachable,
    };
}

pub fn verifyDirectoryIndexWal(alloc: Allocator, io: std.Io, request: DirectoryIndexWal, max_input: u64) ![]u8 {
    if (request.generation == 0 or request.committed_bytes == 0) return error.InvalidArgument;
    var artifact = try DirectoryArtifact.open(alloc, io, request, max_input);
    defer artifact.deinit(alloc, io);
    const frames = @import("../storage/protected_vector_wal.zig");
    const verified = switch (request.kind) {
        .exact_vector, .source_vector => block: {
            var owner = try retainedVectorOwner(&artifact.protection, request.kind, request.index_name);
            defer owner.deinit();
            var scope = frames.vectorScope(&owner);
            defer scope.deinit();
            break :block try frames.verifyScoped(alloc, &scope, artifact.file, artifact.file_stat.size, request.generation, request.committed_bytes, request.checkpoint_prefix, frames.frame_magic);
        },
        .hbc_posting => block: {
            const name = request.index_name orelse return error.InvalidArgument;
            var scope = (try @import("../storage/protected_posting_segment.zig").Scope.init(&artifact.protection, name)).walOwner();
            defer scope.deinit();
            break :block try frames.verifyScoped(alloc, &scope, artifact.file, artifact.file_stat.size, request.generation, request.committed_bytes, request.checkpoint_prefix, frames.posting_frame_magic);
        },
    };
    try artifact.recheck(io, request);
    return artifact.dependency.reportJson(alloc, .directory, .{
        .format = if (request.committed_bytes != null) "directory_index_wal" else "directory_index_wal_frames",
        .kind = request.kind,
        .generation = request.generation,
        .committed_bytes = request.committed_bytes,
        .checkpoint_prefix = request.checkpoint_prefix,
        .checkpoint_at_eof = verified.checkpoint_at_eof,
        .index_name = request.index_name,
        .size_bytes = artifact.file_stat.size,
        .sha256 = std.fmt.bytesToHex(verified.sha256, .lower),
        .envelope_sha256 = artifact.envelope_sha256,
        .store_id = std.fmt.bytesToHex(artifact.protection.scope_id, .lower),
        .aes256_gcm_records = verified.aes256_gcm_records,
    }, .{ .emit_null_optional_fields = false });
}

pub const DirectoryIndexControl = struct {
    path: []const u8,
    envelope: []const u8,
    owner: []const u8,
    keyring: []const u8,
    kind: DirectoryIndexWal.Kind,
    index_name: ?[]const u8 = null,
};

/// A native posting publication may include a MAC beside CURRENT. It
/// inherits the posting scope and has no independent encryption envelope.
fn postingAuthorityDigest(alloc: Allocator, io: std.Io, request: DirectoryIndexControl, artifact: *const DirectoryArtifact, remaining: u64) !?[64]u8 {
    if (request.kind != .hbc_posting or !std.mem.eql(u8, std.fs.path.basename(request.path), "CURRENT")) return null;
    const posting = @import("../storage/posting_segment_store.zig");
    const dir = std.fs.path.dirname(request.path) orelse ".";
    const path = try std.fs.path.join(alloc, &.{ dir, posting.authority_name });
    defer alloc.free(path);
    const file = Dir.cwd().openFile(io, path, .{ .follow_symlinks = false, .allow_directory = false }) catch |err| switch (err) {
        error.FileNotFound => return null,
        else => return err,
    };
    defer file.close(io);
    const initial = try file.stat(io);
    var actual: [32]u8 = undefined;
    if (initial.kind != .file or initial.size != actual.len) return error.BackupArtifactIntegrityMismatch;
    if (initial.size > remaining) return error.BackupInputLimitExceeded;
    if (try file.readPositionalAll(io, &actual, 0) != actual.len) return error.SourceFileChanged;
    const expected = posting.authorityReceipt(try posting.DirectoryScope.init(&artifact.protection, request.index_name orelse return error.InvalidArgument));
    if (expected.length != actual.len or !std.crypto.timing_safe.eql([32]u8, expected.data, actual)) return error.BackupArtifactIntegrityMismatch;
    try verifySourcePath(io, path, initial);
    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(&actual, &digest, .{});
    return std.fmt.bytesToHex(digest, .lower);
}

pub fn verifyDirectoryIndexControl(alloc: Allocator, io: std.Io, request: DirectoryIndexControl, max_input: u64) ![]u8 {
    var artifact = try DirectoryArtifact.open(alloc, io, request, max_input);
    defer artifact.deinit(alloc, io);
    const frames = @import("../storage/protected_vector_wal.zig");
    const vectorindex = @import("antfly_vectorindex");
    const posting = vectorindex.posting_wal.Checkpoint;
    const limit = switch (request.kind) {
        .exact_vector, .source_vector => frames.max_vector_manifest_bytes,
        .hbc_posting => posting.encoded_len,
    };
    if (artifact.file_stat.size > limit + frames.manifest_overhead) return error.BackupInputLimitExceeded;
    const wire = try alloc.alloc(u8, @intCast(artifact.file_stat.size));
    defer alloc.free(wire);
    defer std.crypto.secureZero(u8, wire);
    if (try artifact.file.readPositionalAll(io, wire, 0) != wire.len) return error.SourceFileChanged;
    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(wire, &digest, .{});
    const Extent = struct { generation: u64, committed_bytes: u64 };
    const Segment = struct { generation: u64, shard: ?u32 = null, logical_bytes: ?u64 = null, admission_checksum: ?u32 = null, segment_checksum: ?u32 = null };
    var active: Extent = undefined;
    var sealed: [@max(posting.max_sealed_wals, vectorindex.vector_block_manifest.wal_extents.max_extents)]Extent = undefined;
    var sealed_count: usize = 0;
    var segments: []Segment = &.{};
    defer alloc.free(segments);
    const suite = switch (request.kind) {
        .exact_vector, .source_vector => block: {
            var owner = try retainedVectorOwner(&artifact.protection, request.kind, request.index_name);
            defer owner.deinit();
            const verified = try frames.inspectManifest(&owner, wire);
            var decoded = try vectorindex.vector_block_manifest.decodeAlloc(alloc, verified.payload);
            defer decoded.deinit(alloc);
            const manifest = &decoded.manifest;
            active = .{ .generation = manifest.wal_generation, .committed_bytes = manifest.wal_committed_bytes - try manifest.sealed_wals.bytes() };
            for (manifest.sealed_wals.slice()) |extent| {
                sealed[sealed_count] = .{ .generation = extent.generation, .committed_bytes = extent.committed_bytes };
                sealed_count += 1;
            }
            segments = try alloc.alloc(Segment, manifest.segments.len);
            for (manifest.segments, segments) |descriptor, *segment| {
                segment.* = .{ .generation = descriptor.generation, .shard = descriptor.shard_id, .logical_bytes = descriptor.bytes, .admission_checksum = descriptor.admission_checksum };
            }
            break :block verified.suite;
        },
        .hbc_posting => block: {
            const name = request.index_name orelse return error.InvalidArgument;
            var owner = (try @import("../storage/protected_posting_segment.zig").Scope.init(&artifact.protection, name)).walOwner();
            defer owner.deinit();
            var scope = frames.postingControlScope(&owner);
            defer scope.deinit();
            const verified = try frames.inspectControl(&scope, wire, frames.posting_manifest_magic);
            const control = try posting.decode(verified.payload);
            if (control.wal_generation == 0) return error.InvalidPostingCheckpoint;
            active = .{ .generation = control.wal_generation, .committed_bytes = control.wal_committed_bytes - control.sealedWalBytes() };
            for (control.sealed_wals[0..control.sealed_wal_count]) |extent| {
                sealed[sealed_count] = .{ .generation = extent.generation, .committed_bytes = extent.committed_bytes };
                sealed_count += 1;
            }
            segments = try alloc.alloc(Segment, control.segmentCount());
            for (segments, 0..) |*segment, index| {
                const descriptor = control.segment(index);
                segment.* = .{ .generation = descriptor.generation };
                if (descriptor.admission_checksum != 0) {
                    segment.admission_checksum = descriptor.admission_checksum;
                } else {
                    segment.segment_checksum = descriptor.checksum;
                }
            }
            break :block verified.suite;
        },
    };
    const authority_digest = try postingAuthorityDigest(alloc, io, request, &artifact, max_input - artifact.envelope_stat.size - artifact.file_stat.size);
    try artifact.recheck(io, request);
    return artifact.dependency.reportJson(alloc, .directory, .{
        .format = "directory_index_control",
        .authority_sha256 = authority_digest,
        .kind = request.kind,
        .index_name = request.index_name,
        .control_cipher = suite.name(),
        .active_extent = active,
        .sealed_extents = sealed[0..sealed_count],
        .segments = segments,
        .size_bytes = artifact.file_stat.size,
        .sha256 = std.fmt.bytesToHex(digest, .lower),
        .envelope_sha256 = artifact.envelope_sha256,
        .store_id = std.fmt.bytesToHex(artifact.protection.scope_id, .lower),
    }, .{ .emit_null_optional_fields = false });
}

pub const DirectorySourceArtifact = struct {
    path: []const u8,
    envelope: []const u8,
    owner: []const u8,
    keyring: []const u8,
    source_pin: [32]u8,
};

pub fn verifyDirectorySourceArtifact(alloc: Allocator, io: std.Io, request: DirectorySourceArtifact, max_input: u64) ![]u8 {
    if (std.mem.allEqual(u8, &request.source_pin, 0)) return error.InvalidArguments;
    var artifact = try DirectoryArtifact.open(alloc, io, request, max_input);
    defer artifact.deinit(alloc, io);
    const verified = try @import("../storage/db/source_artifact_file.zig").verifyRetained(alloc, io, artifact.file, artifact.file_stat.size, &artifact.protection, request.source_pin);
    try artifact.recheck(io, request);
    return artifact.dependency.reportJson(alloc, .directory, .{
        .format = "directory_source_artifact",
        .source_pin = std.fmt.bytesToHex(request.source_pin, .lower),
        .source_cipher = verified.source_cipher,
        .logical_bytes = verified.logical_bytes,
        .size_bytes = artifact.file_stat.size,
        .sha256 = std.fmt.bytesToHex(verified.sha256, .lower),
        .envelope_sha256 = artifact.envelope_sha256,
        .store_id = std.fmt.bytesToHex(artifact.protection.scope_id, .lower),
    }, .{});
}

pub const DirectorySourceControl = struct {
    pub const Name = @import("../storage/source_vector_control.zig").Name;
    path: []const u8,
    envelope: []const u8,
    owner: []const u8,
    keyring: []const u8,
    control_name: Name,
};

pub fn verifyDirectorySourceControl(alloc: Allocator, io: std.Io, request: DirectorySourceControl, max_input: u64) ![]u8 {
    var artifact = try DirectoryArtifact.open(alloc, io, request, max_input);
    defer artifact.deinit(alloc, io);
    const max_wire = request.control_name.maxPayloadBytes() + @import("../storage/protected_vector_wal.zig").manifest_overhead;
    if (artifact.file_stat.size > max_wire) return error.BackupInputLimitExceeded;
    var source = artifact.protection.deriveSourceVectors() orelse return error.LsmDirectoryIndexProtectionRequired;
    defer source.deinit();
    const wire = try alloc.alloc(u8, @intCast(artifact.file_stat.size));
    defer alloc.free(wire);
    defer std.crypto.secureZero(u8, wire);
    if (try artifact.file.readPositionalAll(io, wire, 0) != wire.len) return error.SourceFileChanged;
    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(wire, &digest, .{});
    const name = @tagName(request.control_name);
    const verified = try @import("../storage/source_vector_control.zig").inspect(&source, name, wire);
    try artifact.recheck(io, request);
    return artifact.dependency.reportJson(alloc, .directory, .{
        .format = "directory_source_control",
        .control_name = name,
        .control_cipher = verified.suite.name(),
        .size_bytes = artifact.file_stat.size,
        .sha256 = std.fmt.bytesToHex(digest, .lower),
        .envelope_sha256 = artifact.envelope_sha256,
        .store_id = std.fmt.bytesToHex(artifact.protection.scope_id, .lower),
    }, .{});
}

pub const DirectoryManifestArtifact = struct {
    pub const Kind = enum { journal, checkpoint, descriptor, next, sealed, wal_protection, unlogged_protection, wal_current, wal_checkpoint, wal_replay };
    path: []const u8,
    envelope: []const u8,
    owner: []const u8,
    keyring: []const u8,
    kind: Kind,
    manifest_id: u64,
    sequence: u64,
    lsm_scope: ?IndexLsmScope = null,
    index_name: ?[]const u8 = null,
};

pub fn verifyDirectoryManifestArtifact(alloc: Allocator, io: std.Io, request: DirectoryManifestArtifact, max_input: u64) ![]u8 {
    const manifest_set = @import("../storage/lsm_backend/manifest_set.zig");
    var artifact = try DirectoryArtifact.open(alloc, io, request, max_input);
    defer artifact.deinit(alloc, io);
    try artifact.selectLsm(request.lsm_scope, request.index_name);
    var buffer: [64 * 1024]u8 = undefined;
    var input = artifact.file.reader(io, &buffer);
    const size = artifact.file_stat.size;
    const evidence: manifest_set.CipherVerification = switch (request.kind) {
        inline .wal_current, .wal_checkpoint, .wal_replay => |kind| block: {
            if (request.manifest_id != 0 or request.sequence != 0) return error.InvalidArgument;
            const control = @field(directory_wal.RetainedControl, @tagName(kind));
            if (size != control.size()) return error.CorruptLsmWalIndex;
            const raw = buffer[0..control.size()];
            if (try artifact.file.readPositionalAll(io, raw, 0) != raw.len) return error.SourceFileChanged;
            try control.verify(&artifact.protection, raw);
            var digest: [32]u8 = undefined;
            std.crypto.hash.sha2.Sha256.hash(raw, &digest, .{});
            break :block .{ .sha256 = digest };
        },
        .wal_protection, .unlogged_protection => block: {
            if (request.manifest_id != 0 or request.sequence != 0) return error.InvalidArgument;
            var marker: [64]u8 = undefined;
            if (size != marker.len) return error.LsmProtectionModeMismatch;
            if (try artifact.file.readPositionalAll(io, &marker, 0) != marker.len) return error.SourceFileChanged;
            if (request.kind == .unlogged_protection) {
                if (request.lsm_scope != null) return error.InvalidArgument;
                try directory_wal.verifyUnloggedMarker(&artifact.protection, marker);
            } else try directory_wal.verifyRunMarker(&artifact.protection, marker);
            var digest: [32]u8 = undefined;
            std.crypto.hash.sha2.Sha256.hash(&marker, &digest, .{});
            break :block .{ .sha256 = digest };
        },
        .sealed => block: {
            if (request.manifest_id != 0 or request.sequence != 0) return error.InvalidArgument;
            if (size > manifest_set.max_sealed_manifest_bytes) return error.BackupInputLimitExceeded;
            const wire = try alloc.alloc(u8, @intCast(size));
            defer alloc.free(wire);
            if (try artifact.file.readPositionalAll(io, wire, 0) != wire.len) return error.SourceFileChanged;
            const suite = try manifest_set.verifySealedManifestCipher(alloc, &artifact.protection, wire);
            var digest: [32]u8 = undefined;
            std.crypto.hash.sha2.Sha256.hash(wire, &digest, .{});
            break :block .{ .sha256 = digest, .aes256_gcm_frames = @intFromBool(suite == .aes256_gcm) };
        },
        .descriptor, .next => block: {
            // Controls carry a MAC rather than encrypted edit frames. The
            // receipt commits to the exact authenticated bytes in either case.
            const key = &artifact.protection;
            const length = if (request.kind == .descriptor) manifest_set.descriptorLen(key) else manifest_set.segmentHeaderLen(key);
            if (size != length or key.runs == null) return error.InvalidManifest;
            const raw = buffer[0..length];
            if (try artifact.file.readPositionalAll(io, raw, 0) != length) return error.SourceFileChanged;
            if (request.kind == .descriptor) {
                const descriptor = try manifest_set.decodeDescriptor(raw, key);
                if (descriptor.checkpoint != request.manifest_id or descriptor.sequence != request.sequence) return error.InvalidManifest;
            } else {
                try manifest_set.verifyRetainedLink(raw, key, request.manifest_id);
                if (std.mem.readInt(u64, raw[16..24], .little) != request.sequence) return error.InvalidManifest;
            }
            var digest: [32]u8 = undefined;
            std.crypto.hash.sha2.Sha256.hash(raw, &digest, .{});
            break :block .{ .sha256 = digest };
        },
        .journal => try manifest_set.verifyJournalCiphertext(&input.interface, size, &artifact.protection, request.manifest_id, request.sequence),
        .checkpoint => try manifest_set.verifyCheckpointCiphertext(
            alloc,
            @import("../segment_source.zig").Source.borrowedFileReader(&input, size),
            &artifact.protection,
            request.manifest_id,
            request.sequence,
        ),
    };
    try artifact.recheck(io, request);
    return artifact.dependency.reportJson(alloc, .directory, .{
        .format = "directory_manifest_artifact",
        .kind = @tagName(request.kind),
        .manifest_id = request.manifest_id,
        .sequence = request.sequence,
        .lsm_scope = request.lsm_scope,
        .index_name = request.index_name,
        .size_bytes = size,
        .sha256 = std.fmt.bytesToHex(evidence.sha256, .lower),
        .envelope_sha256 = artifact.envelope_sha256,
        .store_id = std.fmt.bytesToHex(artifact.protection.scope_id, .lower),
        .aes256_gcm_frames = evidence.aes256_gcm_frames,
    }, .{ .emit_null_optional_fields = false });
}

pub const DirectoryIndexArtifact = struct {
    pub const Kind = enum {
        text_segment,
        leann_graph,
        active_index_root,
        index_generation,
        index_repair,
        index_rebuild_cursor,
        exact_vector_block,
        source_vector_block,
        hbc_posting_segment,
        lsm_run,
        directory_run,

        pub fn usesShard(self: Kind) bool {
            return self == .exact_vector_block or self == .source_vector_block;
        }
    };
    path: []const u8,
    envelope: []const u8,
    owner: []const u8,
    keyring: []const u8,
    kind: Kind,
    artifact_id: u64,
    index_name: ?[]const u8 = null,
    shard: ?u32 = null,
    lsm_scope: ?IndexLsmScope = null,
};

fn indexProtection(request: DirectoryIndexArtifact, parent: *const directory_wal.Protection) !@import("../storage/lsm_backend/run_cipher.zig").Protection {
    if (request.kind == .directory_run) {
        // Independent stores use their own envelope and have no index selector.
        if (request.shard != null or request.index_name != null or request.lsm_scope != null) return error.InvalidArgument;
        return parent.runs orelse error.LsmProtectionModeMismatch;
    }
    if (request.kind == .lsm_run) {
        if (request.shard != null) return error.InvalidArgument;
        var derived = try retainedIndexLsm(parent, request.lsm_scope orelse return error.InvalidArgument, request.index_name);
        defer derived.deinit();
        return derived.runs.?;
    }
    if (request.lsm_scope != null) return error.InvalidArgument;
    if (parent.index_format != .graph) return error.LsmDirectoryIndexProtectionRequired;
    if (request.kind.usesShard()) {
        const shard = request.shard orelse return error.InvalidArgument;
        if (request.index_name != null) return error.InvalidArgument;
        var source = if (request.kind == .source_vector_block) parent.deriveSourceVectors() else null;
        defer if (source) |*owner| owner.deinit();
        var scope = @import("../storage/protected_vector_block.zig").shardScope(if (source) |*owner| owner else parent, shard);
        defer scope.deinit();
        return scope.runs.?;
    }
    const name = request.index_name orelse return error.InvalidArgument;
    if (name.len == 0 or request.shard != null) return error.InvalidArgument;
    return switch (request.kind) {
        .text_segment => block: {
            const text = @import("../storage/protected_text_segment.zig");
            var scope = try text.directoryMainScope(parent, name);
            defer scope.deinit();
            break :block text.directorySegmentProtection(&scope);
        },
        .leann_graph => if (request.artifact_id <= 1)
            try @import("../storage/leann_store.zig").directoryGraphProtection(parent, parent.io, name)
        else
            error.InvalidArgument,
        .hbc_posting_segment => (try @import("../storage/protected_posting_segment.zig").Scope.init(parent, name)).derive(),
        .exact_vector_block, .source_vector_block, .lsm_run, .directory_run, .active_index_root, .index_generation, .index_repair, .index_rebuild_cursor => unreachable,
    };
}

pub fn verifyDirectoryIndexArtifact(alloc: Allocator, io: std.Io, request: DirectoryIndexArtifact, max_input: u64) ![]u8 {
    const sorted_run = @import("../storage/lsm_backend/run_cipher.zig");
    var artifact = try DirectoryArtifact.open(alloc, io, request, max_input);
    defer artifact.deinit(alloc, io);
    if (request.kind == .index_repair or request.kind == .index_rebuild_cursor) {
        const rebuild = @import("../storage/db/backfill_state.zig");
        const repair = @import("../storage/db/derived/index_repair_state.zig");
        const frame = @import("../storage/lsm_backend/wal_checkpoint.zig");
        if (request.shard != null or request.lsm_scope != null) return error.InvalidArgument;
        const cursor = request.kind == .index_rebuild_cursor;
        if (cursor) {
            if (request.index_name == null or request.index_name.?.len == 0) return error.InvalidArgument;
        } else if (request.artifact_id != 0 or request.index_name != null) return error.InvalidArgument;
        const limit: usize = if (cursor) rebuild.max_sealed_bytes else repair.max_sealed_bytes;
        if (artifact.file_stat.size > limit) return error.BackupInputLimitExceeded;
        const wire = try alloc.alloc(u8, @intCast(artifact.file_stat.size));
        defer alloc.free(wire);
        if (try artifact.file.readPositionalAll(io, wire, 0) != wire.len) return error.SourceFileChanged;
        // Live replicas can carry pending intents. Only native restore requires
        // a quiescent checkpoint. Never emit candidate paths or replay keys.
        if (cursor) {
            try rebuild.verifyRetainedCursor(alloc, &artifact.protection, request.index_name.?, request.artifact_id, wire);
        } else {
            var state = try repair.decodeCheckpoint(alloc, &artifact.protection, wire);
            defer state.deinit(alloc);
        }
        var digest: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(wire, &digest, .{});
        try artifact.recheck(io, request);
        return artifact.dependency.reportJson(alloc, .directory, .{
            .format = "directory_index_artifact",
            .kind = @tagName(request.kind),
            .artifact_id = request.artifact_id,
            .index_name = request.index_name,
            .size_bytes = wire.len,
            .logical_bytes = wire.len - frame.overhead,
            .sha256 = std.fmt.bytesToHex(digest, .lower),
            .envelope_sha256 = artifact.envelope_sha256,
            .store_id = std.fmt.bytesToHex(artifact.protection.scope_id, .lower),
            .index_cipher = "aes256-gcm",
        }, .{ .emit_null_optional_fields = false });
    }
    if (request.kind == .active_index_root or request.kind == .index_generation) {
        const generation = @import("../storage/db/derived/index_generation_manifest.zig");
        const pointer = @import("../storage/lsm_backend/index_root_pointer.zig");
        const name = request.index_name orelse return error.InvalidArgument;
        if (request.artifact_id != 0 or name.len == 0 or request.shard != null or request.lsm_scope != null) return error.InvalidArgument;
        if (artifact.protection.index_format != .graph) return error.LsmDirectoryIndexProtectionRequired;
        const limit: usize = if (request.kind == .active_index_root) pointer.max_bytes + pointer.frame.overhead else generation.max_manifest_bytes;
        if (artifact.file_stat.size > limit) return error.BackupInputLimitExceeded;
        const wire = try alloc.alloc(u8, @intCast(artifact.file_stat.size));
        defer alloc.free(wire);
        if (try artifact.file.readPositionalAll(io, wire, 0) != wire.len) return error.SourceFileChanged;
        var digest: [32]u8 = undefined;
        var target: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(wire, &digest, .{});
        const native_v2 = if (request.kind == .active_index_root) block: {
            var scope = artifact.protection.deriveIndex(name, pointer.domain);
            defer scope.deinit();
            const raw = try pointer.frame.open(alloc, &scope, wire);
            defer alloc.free(raw);
            defer std.crypto.secureZero(u8, raw);
            const selected = try pointer.parse(alloc, name, raw);
            defer alloc.free(selected.relative);
            defer std.crypto.secureZero(u8, selected.relative);
            std.crypto.hash.sha2.Sha256.hash(selected.relative, &target, .{});
            break :block selected.native_v2;
        } else block: {
            const index = std.fs.path.dirname(request.path) orelse return error.InvalidArgument;
            const indexes = std.fs.path.dirname(index) orelse return error.InvalidArgument;
            const shadow = std.fs.path.dirname(indexes) orelse return error.InvalidArgument;
            const relative = try std.fmt.allocPrint(alloc, "{s}/indexes/{s}", .{ std.fs.path.basename(shadow), name });
            defer alloc.free(relative);
            if (!std.mem.eql(u8, std.fs.path.basename(request.path), generation.file_name) or
                !std.mem.eql(u8, std.fs.path.basename(index), name) or
                !pointer.validRelativeRepairIndexRoot(name, relative)) return error.InvalidArgument;
            var manifest = try generation.decodeWithContext(.{ .parent = &artifact.protection }, alloc, index, wire);
            defer manifest.deinit(alloc);
            if (!std.mem.eql(u8, manifest.index_name, name)) return error.InvalidIndexGenerationManifest;
            std.crypto.hash.sha2.Sha256.hash(relative, &target, .{});
            break :block manifest.physical_format == .dense_native_v2;
        };
        try artifact.recheck(io, request);
        return artifact.dependency.reportJson(alloc, .directory, .{
            .format = "directory_index_artifact",
            .kind = @tagName(request.kind),
            .artifact_id = request.artifact_id,
            .index_name = name,
            .size_bytes = wire.len,
            .logical_bytes = wire.len - pointer.frame.overhead,
            .native_v2 = native_v2,
            .sha256 = std.fmt.bytesToHex(digest, .lower),
            .target_sha256 = std.fmt.bytesToHex(target, .lower),
            .envelope_sha256 = artifact.envelope_sha256,
            .store_id = std.fmt.bytesToHex(artifact.protection.scope_id, .lower),
            .index_cipher = "aes256-gcm",
        }, .{ .emit_null_optional_fields = false });
    }
    var protection = try indexProtection(request, &artifact.protection);
    defer protection.deinit();
    var buffer: [64 * 1024]u8 = undefined;
    var input = artifact.file.reader(io, &buffer);
    const size = artifact.file_stat.size;
    const source = @import("../segment_source.zig").Source.borrowedFileReader(&input, size);
    const vectorindex = @import("antfly_vectorindex");
    var admission_checksum: ?u32 = null;
    const checksum_start: ?u64 = switch (request.kind) {
        .exact_vector_block, .source_vector_block, .hbc_posting_segment => block: {
            var reader = try sorted_run.Reader.open(source, &protection, request.artifact_id);
            defer reader.deinit();
            if (request.kind == .hbc_posting_segment) break :block try vectorindex.posting_segment.Reader.readAdmissionOffset(&reader);
            admission_checksum = try vectorindex.vector_block.Reader.readAdmissionChecksum(&reader, request.artifact_id, request.shard.?);
            break :block null;
        },
        else => null,
    };
    const scan = try alloc.alloc(u8, sorted_run.batch_bytes);
    defer alloc.free(scan);
    const verified = try sorted_run.Reader.verifyCiphertextAndChecksums(source, &protection, request.artifact_id, scan, checksum_start);
    if (verified.checksums) |checksums| admission_checksum = checksums.tail;
    try artifact.recheck(io, request);
    return artifact.dependency.reportJson(alloc, .directory, .{
        .format = "directory_index_artifact",
        .kind = @tagName(request.kind),
        .artifact_id = request.artifact_id,
        .index_name = request.index_name,
        .shard = request.shard,
        .lsm_scope = request.lsm_scope,
        .size_bytes = size,
        .logical_bytes = verified.logical_bytes,
        .admission_checksum = admission_checksum,
        .segment_checksum = if (verified.checksums) |checksums| checksums.entire else null,
        .sha256 = std.fmt.bytesToHex(verified.sha256, .lower),
        .envelope_sha256 = artifact.envelope_sha256,
        .store_id = std.fmt.bytesToHex(artifact.protection.scope_id, .lower),
        .index_cipher = switch (verified.suite) {
            .aes_256_gcm => "aes256-gcm",
        },
    }, .{ .emit_null_optional_fields = false });
}

fn randomName(alloc: Allocator, io: std.Io, base: []const u8, label: []const u8) ![]u8 {
    var random: [16]u8 = undefined;
    try io.randomSecure(&random);
    return std.fmt.allocPrint(alloc, "{s}{s}{s}", .{ base, label, std.fmt.bytesToHex(random, .lower) });
}

pub fn encrypt(alloc: Allocator, io: std.Io, input: []const u8, output: []const u8, keyring_path: []const u8) !void {
    return encryptWithCipher(alloc, io, input, output, keyring_path, null);
}

pub fn encryptWithCipher(alloc: Allocator, io: std.Io, input: []const u8, output: []const u8, keyring_path: []const u8, cipher: ?Cipher) !void {
    return transformArchive(alloc, io, input, output, keyring_path, .{ .encrypt = cipher }, null);
}

pub fn parseSourceSha256(hex: []const u8) ![32]u8 {
    if (hex.len != 64) return error.InvalidArguments;
    var digest: [32]u8 = undefined;
    _ = std.fmt.hexToBytes(&digest, hex) catch return error.InvalidArguments;
    return digest;
}

pub const ArchiveTransform = union(enum) {
    encrypt: ?Cipher,
    rewrap: []const u8,
    rekey: struct { new_keyring: []const u8, cipher: ?Cipher },
};

/// Pin the exact input bytes consumed by the codec, including the AFE
/// envelope during rotation. No additional pass or plaintext file is needed.
pub fn transformArchive(alloc: Allocator, io: std.Io, input: []const u8, output: []const u8, keyring_path: []const u8, operation: ArchiveTransform, source_sha256: ?[32]u8) !void {
    const budget = try LocalBudget.init(io, null);
    return transformArchiveControlled(alloc, io, input, output, keyring_path, operation, source_sha256, budget.token());
}

pub fn transformArchiveControlled(alloc: Allocator, io: std.Io, input: []const u8, output: []const u8, keyring_path: []const u8, operation: ArchiveTransform, source_sha256: ?[32]u8, cancellation: Publication.CancellationToken) !void {
    try cancellation.check();
    var selection: Selection = .{ .source_sha256 = source_sha256, .cancellation = cancellation };
    if (operation != .encrypt) return writeArchive(alloc, io, input, output, keyring_path, operation, selection);
    const cwd = Dir.cwd();
    const companion_path = try std.fmt.allocPrint(alloc, "{s}.manifest.json", .{input});
    defer alloc.free(companion_path);
    const manifest: ?[]u8 = cwd.readFileAlloc(io, companion_path, alloc, .limited(codec.max_manifest_bytes)) catch |err| switch (err) {
        error.FileNotFound => null,
        else => return err,
    };
    defer if (manifest) |bytes| {
        std.crypto.secureZero(u8, bytes);
        alloc.free(bytes);
    };
    if (manifest) |bytes| if (bytes.len == 0) return error.InvalidBackupManifest;
    selection.manifest = manifest orelse "";
    try writeArchive(alloc, io, input, output, keyring_path, operation, selection);
}

pub const Integrity = struct { size: u64, sha256: []const u8 };

pub fn encryptArchive(alloc: Allocator, io: std.Io, input: []const u8, output: []const u8, keyring_path: []const u8, manifest: []const u8, expected: ?Integrity) !void {
    return encryptArchiveWithCipher(alloc, io, input, output, keyring_path, manifest, expected, null, null);
}

pub fn encryptArchiveWithCipher(alloc: Allocator, io: std.Io, input: []const u8, output: []const u8, keyring_path: []const u8, manifest: []const u8, expected: ?Integrity, cipher: ?Cipher, cancellation: ?Publication.CancellationToken) !void {
    try writeArchive(alloc, io, input, output, keyring_path, .{ .encrypt = cipher }, .{ .manifest = manifest, .expected = expected, .cancellation = cancellation });
}

pub fn rewrap(alloc: Allocator, io: std.Io, input: []const u8, output: []const u8, old_keyring: []const u8, new_keyring: []const u8) !void {
    try writeArchive(alloc, io, input, output, old_keyring, .{ .rewrap = new_keyring }, .{});
}

pub fn rekey(alloc: Allocator, io: std.Io, input: []const u8, output: []const u8, old_keyring: []const u8, new_keyring: []const u8) !void {
    return rekeyWithCipher(alloc, io, input, output, old_keyring, new_keyring, null);
}

pub fn rekeyWithCipher(alloc: Allocator, io: std.Io, input: []const u8, output: []const u8, old_keyring: []const u8, new_keyring: []const u8, cipher: ?Cipher) !void {
    try writeArchive(alloc, io, input, output, old_keyring, .{ .rekey = .{ .new_keyring = new_keyring, .cipher = cipher } }, .{});
}

const Selection = struct {
    manifest: []const u8 = "",
    expected: ?Integrity = null,
    source_sha256: ?[32]u8 = null,
    cancellation: ?Publication.CancellationToken = null,
};

fn writeArchive(alloc: Allocator, io: std.Io, input: []const u8, output: []const u8, keyring_path: []const u8, operation: ArchiveTransform, selection: Selection) !void {
    const budget = try LocalBudget.init(io, null);
    const cancellation = selection.cancellation orelse budget.token();
    try cancellation.check();
    const cwd = Dir.cwd();
    var source = try cwd.openFile(io, input, .{});
    defer source.close(io);
    const stat = try source.stat(io);
    if (stat.kind != .file) return error.InvalidBackupRequest;
    if (stat.size > default_input_limit) return error.BackupInputLimitExceeded;
    var read_buf: [8192]u8 = undefined;
    var reader = source.reader(io, &read_buf);
    if (operation == .encrypt) {
        if (!backup_codec.isAfbFormat(try reader.interface.peek(8))) {
            // Released embedded writers exported a database image without a
            // server companion manifest. Seal it directly for streamed import.
            if (selection.expected != null or selection.manifest.len != 0 or
                stat.size < codec.embedded_magic.len or
                !std.mem.eql(u8, try reader.interface.peek(codec.embedded_magic.len), codec.embedded_magic))
                return error.InvalidMagic;
        }
        if (selection.expected) |identity| if (identity.size != stat.size) return error.BackupArtifactIntegrityMismatch;
    }
    var staged = try StagedOutput.create(alloc, io, output);
    defer staged.deinit(alloc, io);
    var write_buf: [8192]u8 = undefined;
    var writer = staged.file.writer(io, &write_buf);
    const ring_stat = try keyringStat(io, keyring_path);
    const destination_ring: ?[]const u8 = switch (operation) {
        .encrypt => null,
        .rewrap => |path| path,
        .rekey => |opts| opts.new_keyring,
    };
    const destination_stat = if (destination_ring) |path| try keyringStat(io, path) else null;
    var ring: Keyring = .{ .alloc = alloc, .io = io, .path = keyring_path };
    var limit_buf: [8192]u8 = undefined;
    var limited = reader.interface.limited(.limited64(stat.size), &limit_buf);
    var extra: [1]u8 = undefined;
    const check_digest = selection.expected != null or selection.source_sha256 != null;
    var hash = std.crypto.hash.sha2.Sha256.init(.{});
    var hash_buffer: [8192]u8 = undefined;
    var hashed = limited.interface.hashed(&hash, &hash_buffer);
    const stream = if (check_digest) &hashed.reader else &limited.interface;
    var destination_key = switch (operation) {
        .rewrap => |new_path| blk: {
            var new: Keyring = .{ .alloc = alloc, .io = io, .path = new_path };
            break :blk try codec.rewrapControlled(alloc, io, ring.provider(), new.provider(), stream, &writer.interface, default_input_limit, cancellation);
        },
        .rekey => |options| blk: {
            var new: Keyring = .{ .alloc = alloc, .io = io, .path = options.new_keyring };
            break :blk try codec.rekeyWithCipherControlled(alloc, io, ring.provider(), new.provider(), stream, &writer.interface, default_input_limit, options.cipher, cancellation);
        },
        .encrypt => |cipher| try codec.sealWithCipherControlled(alloc, io, ring.provider(), cipher, selection.manifest, stream, &writer.interface, cancellation),
    };
    defer destination_key.deinit();
    if (limited.remaining != .nothing or try reader.interface.readSliceShort(&extra) != 0) return error.SourceFileChanged;
    if (check_digest) {
        const digest = hash.finalResult();
        if (selection.source_sha256) |pin| if (!std.mem.eql(u8, &digest, &pin)) return error.BackupArtifactIntegrityMismatch;
        if (selection.expected) |identity| if (!std.mem.eql(u8, &std.fmt.bytesToHex(digest, .lower), identity.sha256)) return error.BackupArtifactIntegrityMismatch;
    }
    try writer.end();
    try verifySourcePath(io, input, stat);
    try verifySourcePath(io, keyring_path, ring_stat);
    if (destination_ring) |path| try verifySourcePath(io, path, destination_stat.?);
    try staged.publishChecked(io, cancellation, null);
}

/// Pin this value before begin. The sealer and optional digest write
/// through one staged file. The producer only gets the outer writer.
pub const ArchiveOutput = struct {
    const Hashed = std.Io.Writer.Hashed(std.crypto.hash.sha2.Sha256);
    const keys = @import("secret_record.zig");
    const Token = @import("antfly_cancellation").CancellationToken;

    pub const Protection = union(enum) {
        sealed: struct { provider: keys.KeyProvider, cipher: ?Cipher = null },
        plaintext,
        // Only an explicit plaintext export may replace an existing file.
        replace_plaintext: struct {
            inputs: []const ?[]const u8,
            make_path: bool,
            validate: ?Validate = null,
        },
    };

    const Validate = *const fn (Allocator, std.Io, std.Io.File, Token) anyerror!void;

    pub const Digest = union(enum) {
        none,
        record,
        // A repository copy already authenticates an encrypted reader.
        // For clear input, also hash the exact bytes written.
        verify: struct { bytes: u64, sha256: ?[]const u8 },
    };

    pub const Options = struct {
        digest: Digest = .none,
        companion: ?[]const u8 = null,
        cancellation: Token = .none,
    };

    /// The dependency borrows the sealer's registration until deinit.
    pub const Receipt = struct {
        bytes: u64,
        sha256: ?[32]u8,
        dependency: ?keys.KeyDependency,
    };

    alloc: Allocator,
    io: std.Io,
    staged: StagedOutput,
    sink: std.Io.File.Writer,
    buffer: []u8,
    hashed: ?Hashed = null,
    sealer: ?codec.Sealer = null,
    validate: ?Validate = null,
    options: Options,
    finished: bool = false,

    pub fn begin(self: *ArchiveOutput, alloc: Allocator, io: std.Io, destination: []const u8, protection: Protection, buffer: []u8, options: Options) !*std.Io.Writer {
        try options.cancellation.check();
        if (options.companion != null and (protection != .plaintext or options.digest != .verify or
            options.digest.verify.sha256 == null)) return error.InvalidArgument;
        const validate = if (protection == .replace_plaintext) protection.replace_plaintext.validate else null;
        const staged = switch (protection) {
            .sealed, .plaintext => try StagedOutput.create(alloc, io, destination),
            .replace_plaintext => |replace| try StagedOutput.createPlainReplacement(alloc, io, destination, replace.inputs, .{
                .make_path = replace.make_path,
                .read = validate != null,
            }),
        };
        const hash = switch (options.digest) {
            .none => false,
            .record => true,
            .verify => |expected| expected.sha256 != null,
        };
        // File.Reader's streaming fallback fills the outer writer directly.
        // Give it the caller's buffer, never two layers sharing the same slice.
        // A sealer already owns its frame buffer and writes complete frames.
        const buffer_hash = hash and protection != .sealed;
        self.* = .{
            .alloc = alloc,
            .io = io,
            .staged = staged,
            .sink = staged.file.writer(io, if (buffer_hash) &.{} else buffer),
            .validate = validate,
            .buffer = buffer,
            .options = options,
        };
        errdefer self.deinit();
        if (hash) self.hashed = Hashed.initHasher(&self.sink.interface, .init(.{}), if (buffer_hash) buffer else &.{});
        const wire = if (self.hashed) |*output| &output.writer else &self.sink.interface;
        switch (protection) {
            .plaintext, .replace_plaintext => return wire,
            .sealed => |key| {
                self.sealer = try codec.Sealer.initWithCipher(alloc, io, key.provider, key.cipher, "", wire);
                try options.cancellation.check();
                return &self.sealer.?.interface;
            },
        }
    }

    pub fn stagingPath(self: *const ArchiveOutput) []const u8 {
        return self.staged.path;
    }

    pub fn commit(self: *ArchiveOutput) !Receipt {
        if (self.finished) return error.InvalidArgument;
        self.finished = true;
        const cancellation = self.options.cancellation;
        try cancellation.check();
        const dependency = if (self.sealer) |*archive| blk: {
            try archive.finish();
            break :blk try archive.completedDependency();
        } else null;
        if (self.hashed) |*hash| try hash.writer.flush();
        try self.sink.end();
        const bytes = self.sink.logicalPos();
        const sha256 = if (self.hashed) |*hash| hash.hasher.finalResult() else null;
        if (self.options.digest == .verify) {
            const expected = self.options.digest.verify;
            if (expected.bytes != bytes) return error.BackupArtifactIntegrityMismatch;
            if (expected.sha256) |digest| {
                if (!std.mem.eql(u8, &std.fmt.bytesToHex(sha256.?, .lower), digest)) return error.BackupArtifactIntegrityMismatch;
            }
        }
        if (self.staged.replacement_inputs != null) {
            try cancellation.check();
            const generation = try self.staged.file.stat(self.io);
            if (self.validate) |validate| try validate(self.alloc, self.io, self.staged.file, cancellation);
            try self.staged.replaceChecked(self.io, generation, cancellation);
        } else {
            const companion: ?Publication.Companion = if (self.options.companion) |bytes_| .{ .alloc = self.alloc, .bytes = bytes_ } else null;
            try self.staged.publishChecked(self.io, cancellation, companion);
        }
        return .{ .bytes = bytes, .sha256 = sha256, .dependency = dependency };
    }

    pub fn deinit(self: *ArchiveOutput) void {
        if (self.sealer) |*archive| archive.deinit(self.alloc);
        std.crypto.secureZero(u8, self.buffer);
        self.staged.deinit(self.alloc, self.io);
        self.* = undefined;
    }
};

const StagedOutput = struct {
    path: []const u8,
    destination: []const u8,
    parent: Dir,
    file: std.Io.File,
    inode: std.Io.File.INode,
    replacement_inputs: ?[]const ?[]const u8,
    state: enum { writing, closed, published } = .writing,

    fn create(alloc: Allocator, io: std.Io, destination: []const u8) !StagedOutput {
        return createPrivate(alloc, io, destination, null, .{ .make_path = true });
    }

    const Options = struct {
        make_path: bool = false,
        read: bool = false,
    };

    /// Borrow the source names until publication. Callers validating the
    /// completed stream can request read access to the same descriptor.
    fn createPlainReplacement(alloc: Allocator, io: std.Io, destination: []const u8, inputs: []const ?[]const u8, options: Options) !StagedOutput {
        return createPrivate(alloc, io, destination, inputs, options);
    }

    fn createPrivate(alloc: Allocator, io: std.Io, destination: []const u8, inputs: ?[]const ?[]const u8, options: Options) !StagedOutput {
        if (options.make_path) {
            if (std.fs.path.dirname(destination)) |folder| try fs_paths.createDirPathPortable(io, folder);
        }
        var parent = try Dir.cwd().openDir(io, std.fs.path.dirname(destination) orelse ".", .{});
        errdefer parent.close(io);
        if (inputs) |paths| try Publication.requireSeparateOutput(io, parent, std.fs.path.basename(destination), paths);
        const path = try randomName(alloc, io, destination, ".partial-");
        errdefer alloc.free(path);
        const file = try Publication.createPrivate(io, parent, std.fs.path.basename(path), .{ .exclusive = true, .read = options.read });
        errdefer file.close(io);
        const initial = try file.stat(io);
        return .{ .path = path, .destination = destination, .parent = parent, .file = file, .inode = initial.inode, .replacement_inputs = inputs };
    }

    fn finishWriting(self: *StagedOutput, io: std.Io, verified: ?std.Io.File.Stat) !void {
        try self.file.sync(io);
        const generation = @import("backup_generation.zig");
        const saved = try self.file.stat(io);
        if (verified) |pin| if (!generation.localArtifactStatsEqual(pin, saved)) return error.SourceFileChanged;
        self.file.close(io);
        self.state = .closed;
        const current = try self.parent.statFile(io, std.fs.path.basename(self.path), .{ .follow_symlinks = false });
        if (current.kind != .file or !generation.localArtifactStatsEqual(saved, current)) return error.SourceFileChanged;
        // Re-resolve the supplied path too. A renamed parent must not silently
        // publish an archive somewhere other than the requested destination.
        try verifySourcePath(io, self.path, saved);
    }

    /// For explicit replacement exports only. Bind the published name to the
    /// generation selected before validation, even when a destination exists.
    fn replaceVerified(self: *StagedOutput, io: std.Io, verified: std.Io.File.Stat) !void {
        try self.replaceChecked(io, verified, .none);
    }

    fn replaceChecked(self: *StagedOutput, io: std.Io, verified: std.Io.File.Stat, cancellation: Publication.CancellationToken) !void {
        const inputs = self.replacement_inputs orelse return error.InvalidArgument;
        try cancellation.check();
        try self.finishWriting(io, verified);
        try cancellation.check();
        try Publication.requireSeparateOutput(io, self.parent, std.fs.path.basename(self.destination), inputs);
        try Dir.rename(self.parent, std.fs.path.basename(self.path), self.parent, std.fs.path.basename(self.destination), io);
        self.state = .published;
        fs_paths.syncDirectoryHandlePortable(io, self.parent) catch return error.DurabilityOutcomeUnknown;
    }

    fn publishChecked(self: *StagedOutput, io: std.Io, cancellation: Publication.CancellationToken, companion: ?Publication.Companion) !void {
        if (self.replacement_inputs != null) return error.InvalidArgument;
        try cancellation.check();
        try self.finishWriting(io, null);
        try cancellation.check();
        if (companion) |manifest| {
            try manifest.ensure(io, self.parent, std.fs.path.basename(self.destination), cancellation);
            try cancellation.check();
        }
        const name = std.fs.path.basename(self.path);
        try linkTemporaryFile(io, self.parent, name, self.parent, std.fs.path.basename(self.destination), self.inode);
        self.state = .published;
    }

    fn deinit(self: *StagedOutput, alloc: Allocator, io: std.Io) void {
        if (self.state == .writing) self.file.close(io);
        if (self.state != .published) {
            const name = std.fs.path.basename(self.path);
            if (self.parent.statFile(io, name, .{ .follow_symlinks = false })) |current| {
                if (current.kind == .file and current.inode == self.inode) self.parent.deleteFile(io, name) catch {};
            } else |_| {}
        }
        self.parent.close(io);
        alloc.free(self.path);
        self.* = undefined;
    }
};

test "encrypted backup stream uses a single positive local deadline" {
    const io = std.testing.io;
    for ([_][]const u8{ "", "0", "000", "-1", "+1", "1_0", "1 ", "18446744073709551616" }) |invalid| {
        try std.testing.expectError(error.InvalidArguments, LocalBudget.parseMillis(invalid));
    }
    try std.testing.expectError(error.InvalidArguments, LocalBudget.init(io, 0));
    const unlimited = try LocalBudget.init(io, null);
    try unlimited.token().check();
    const large = try LocalBudget.init(io, try LocalBudget.parseMillis("18446744073709551615"));
    try large.check();
    const expired: LocalBudget = .{ .io = io, .deadline_ns = std.Io.Clock.awake.now(io).nanoseconds };
    try std.testing.expectError(error.DeadlineExceeded, expired.token().check());
    try std.testing.expectError(error.DeadlineExceeded, transformArchiveControlled(std.testing.allocator, io, "missing", "unused", "missing", .{ .encrypt = null }, null, expired.token()));
}

test "encrypted backup stream transforms stop between frames and retry from immutable input" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "old", .data =
        \\{"active":"a","keys":[{"id":"a","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });
    try tmp.dir.writeFile(io, .{ .sub_path = "new", .data =
        \\{"active":"b","keys":[{"id":"b","key":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}]}
    });
    const old_path = try tmp.dir.realPathFileAlloc(io, "old", a);
    defer a.free(old_path);
    const new_path = try tmp.dir.realPathFileAlloc(io, "new", a);
    defer a.free(new_path);
    const payload_len = 1024 * 1024;
    const bytes = try a.alloc(u8, payload_len);
    defer a.free(bytes);
    @memset(bytes, 9);
    @memcpy(bytes[0..8], "ANTFLYB\n");
    try tmp.dir.writeFile(io, .{ .sub_path = "plain.afb", .data = bytes });
    const plain = try tmp.dir.realPathFileAlloc(io, "plain.afb", a);
    defer a.free(plain);
    const sealed = try std.fmt.allocPrint(a, "{s}.afe", .{plain});
    defer a.free(sealed);
    const Stop = struct {
        dir: Dir,
        fn check(ptr: *const anyopaque) !void {
            const self: *const @This() = @ptrCast(@alignCast(ptr));
            var iter = self.dir.iterate();
            while (try iter.next(std.testing.io)) |entry| {
                if (std.mem.indexOf(u8, entry.name, ".partial-") == null) continue;
                const size = (try self.dir.statFile(std.testing.io, entry.name, .{})).size;
                if (size >= 128 * 1024 and size < payload_len) return error.Canceled;
            }
        }
    };
    const stop: Stop = .{ .dir = tmp.dir };
    const copy = try std.fmt.allocPrint(a, "{s}.copy", .{plain});
    defer a.free(copy);
    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(bytes, &digest, .{});
    const pin: Integrity = .{ .size = payload_len, .sha256 = &std.fmt.bytesToHex(digest, .lower) };
    try std.testing.expectError(error.Canceled, copyPlainArchive(a, io, plain, copy, pin, "{}", .{ .ptr = &stop, .check_fn = Stop.check }));
    try std.testing.expectError(error.FileNotFound, Dir.cwd().statFile(io, copy, .{}));
    try std.testing.expectError(error.FileNotFound, tmp.dir.statFile(io, "plain.afb.copy.manifest.json", .{}));
    try copyPlainArchive(a, io, plain, copy, pin, "{}", .none);
    const operations = [_]ArchiveTransform{ .{ .encrypt = null }, .{ .rewrap = new_path }, .{ .rekey = .{ .new_keyring = new_path, .cipher = null } } };
    for (operations) |op| {
        const input = if (op == .encrypt) plain else sealed;
        const output = try std.fmt.allocPrint(a, "{s}.{s}", .{ plain, if (op == .encrypt) "afe" else @tagName(op) });
        defer a.free(output);
        try std.testing.expectError(error.Canceled, transformArchiveControlled(a, io, input, output, old_path, op, null, .{ .ptr = &stop, .check_fn = Stop.check }));
        try std.testing.expectError(error.FileNotFound, Dir.cwd().statFile(io, output, .{}));
        var iter = tmp.dir.iterate();
        while (try iter.next(io)) |entry| {
            try std.testing.expect(std.mem.indexOf(u8, entry.name, ".partial-") == null);
        }
        try transformArchive(a, io, input, output, old_path, op, null);
        const verified = try verify(a, io, output, if (op == .encrypt) old_path else new_path, 2 * payload_len, 2 * payload_len);
        defer verified.archive.deinit(a);
        try std.testing.expectEqual(payload_len, verified.archive.payload_bytes);
    }
}

test "encrypted backup stream publishes its registered key and exact wire digest" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "keyring", .data =
        \\{"active":"a","keys":[{"id":"a","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });
    const key_path = try tmp.dir.realPathFileAlloc(io, "keyring", a);
    defer a.free(key_path);
    var keyring: Keyring = .{ .alloc = a, .io = io, .path = key_path };
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/backup.afe", .{tmp.sub_path});
    defer a.free(path);
    const body = "ANTFLYB\nsingle sealed payload";
    var buffer: [37]u8 = undefined;
    {
        var output: ArchiveOutput = undefined;
        const writer = try output.begin(a, io, path, .{ .sealed = .{ .provider = keyring.provider() } }, &buffer, .{ .digest = .record });
        defer output.deinit();
        try writer.writeAll(body);
        try std.testing.expectError(error.FileNotFound, tmp.dir.statFile(io, "backup.afe", .{}));
        const receipt = try output.commit();
        try std.testing.expectError(error.InvalidArgument, output.commit());
        const verified = try verify(a, io, path, key_path, 4096, 4096);
        defer verified.archive.deinit(a);
        try std.testing.expectEqual(receipt.bytes, verified.size_bytes);
        try std.testing.expectEqualStrings(&std.fmt.bytesToHex(receipt.sha256.?, .lower), &verified.sha256);
        try std.testing.expect(receipt.dependency.?.eql(try verified.archive.verifiedFor(codec.keyIdentity(&verified.archive.stream_id))));
        try std.testing.expectEqual(body.len, verified.archive.payload_bytes);
    }
    try std.testing.expect(std.mem.allEqual(u8, &buffer, 0));
    var bytes: [4096]u8 = undefined;
    const wire = try tmp.dir.readFile(io, "backup.afe", &bytes);
    try std.testing.expect(std.mem.indexOf(u8, wire, body) == null);
}

test "encrypted backup stream keeps the archive as the commit point for a plain companion pair" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();
    const src = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/source", .{tmp.sub_path});
    defer a.free(src);
    const dst = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/export.afb", .{tmp.sub_path});
    defer a.free(dst);
    const manifest = "{\"shards\":[]}";
    const name = "export.afb.manifest.json";
    const payload = try a.alloc(u8, 128 * 1024 + 7);
    defer a.free(payload);
    @memset(payload, 0x71);
    try tmp.dir.writeFile(io, .{ .sub_path = "source", .data = payload });
    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(payload, &digest, .{});
    const expected: Integrity = .{ .size = payload.len, .sha256 = &std.fmt.bytesToHex(digest, .lower) };
    var wrong = expected;
    wrong.sha256 = &@as([64]u8, @splat('0'));
    try std.testing.expectError(error.BackupArtifactIntegrityMismatch, copyPlainArchive(a, io, src, dst, wrong, manifest, .none));
    try std.testing.expectError(error.FileNotFound, tmp.dir.statFile(io, name, .{}));
    try tmp.dir.writeFile(io, .{ .sub_path = name, .data = "{\"shards\":{}}" });
    try std.testing.expectError(error.PathAlreadyExists, copyPlainArchive(a, io, src, dst, expected, manifest, .none));
    try std.testing.expectError(error.FileNotFound, tmp.dir.statFile(io, "export.afb", .{}));
    try tmp.dir.deleteFile(io, name);
    // Expiry after companion sync must permit retry without ever publishing partial data.
    const Stop = struct {
        fn check(ptr: *const anyopaque) !void {
            const dir: *const Dir = @ptrCast(@alignCast(ptr));
            _ = dir.statFile(std.testing.io, name, .{}) catch |err| switch (err) {
                error.FileNotFound => return,
                else => return err,
            };
            return error.DeadlineExceeded;
        }
    };
    try std.testing.expectError(error.DeadlineExceeded, copyPlainArchive(a, io, src, dst, expected, manifest, .{ .ptr = &tmp.dir, .check_fn = Stop.check }));
    try std.testing.expectError(error.FileNotFound, tmp.dir.statFile(io, "export.afb", .{}));
    _ = try tmp.dir.statFile(io, name, .{});
    try copyPlainArchive(a, io, src, dst, expected, manifest, .none);
    try std.testing.expectError(error.PathAlreadyExists, copyPlainArchive(a, io, src, dst, expected, manifest, .none));
    const restored = try tmp.dir.readFileAlloc(io, "export.afb", a, .limited(payload.len + 1));
    defer a.free(restored);
    try std.testing.expectEqualSlices(u8, payload, restored);
    var entries = tmp.dir.iterate();
    var count: usize = 0;
    while (try entries.next(io)) |_| count += 1;
    try std.testing.expectEqual(3, count);
}

test "encrypted backup stream writer cancels after sync and rejects mismatched repository copies" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/copy.afb", .{tmp.sub_path});
    defer a.free(path);
    const Stop = struct {
        output: *const ArchiveOutput,

        fn check(ptr: *const anyopaque) !void {
            const self: *const @This() = @ptrCast(@alignCast(ptr));
            if (self.output.staged.state == .closed) return error.Canceled;
        }
    };
    var buffer: [8]u8 = undefined;
    const data = "portable bytes";
    for ([_]bool{ true, false }) |replace| {
        var output: ArchiveOutput = undefined;
        const stop: Stop = .{ .output = &output };
        // Observe the descriptor only once the writer is initialized.
        const policy: ArchiveOutput.Protection = if (replace)
            .{ .replace_plaintext = .{ .inputs = &.{}, .make_path = false } }
        else
            .plaintext;
        const writer = try output.begin(a, io, path, policy, &buffer, .{});
        defer output.deinit();
        output.options.cancellation = .{ .ptr = &stop, .check_fn = Stop.check };
        try writer.writeAll(data);
        try std.testing.expectError(error.Canceled, output.commit());
        try std.testing.expectError(error.InvalidArgument, output.commit());
    }
    for ([_]ArchiveOutput.Digest{
        .{ .verify = .{ .bytes = data.len - 1, .sha256 = null } },
        .{ .verify = .{ .bytes = data.len, .sha256 = &@as([64]u8, @splat('0')) } },
    }) |digest| {
        var output: ArchiveOutput = undefined;
        const writer = try output.begin(a, io, path, .plaintext, &.{}, .{ .digest = digest });
        defer output.deinit();
        try writer.writeAll(data);
        try std.testing.expectError(error.BackupArtifactIntegrityMismatch, output.commit());
    }
    var entries = tmp.dir.iterate();
    try std.testing.expect(try entries.next(io) == null);
}

test "encrypted backup stream changed staging file cannot replace the earlier archive" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/prev.afb", .{tmp.sub_path});
    defer a.free(path);
    try tmp.dir.writeFile(io, .{ .sub_path = "prev.afb", .data = "earlier" });
    {
        var stage = try StagedOutput.createPlainReplacement(a, io, path, &.{}, .{ .read = true });
        defer stage.deinit(a, io);
        try Publication.writeAndSync(io, stage.file, "checked", .none);
        const verified = try stage.file.stat(io);
        try stage.file.setLength(io, 1);
        try std.testing.expectError(error.SourceFileChanged, stage.replaceVerified(io, verified));
    }
    var buf: [32]u8 = undefined;
    try std.testing.expectEqualStrings("earlier", try tmp.dir.readFile(io, "prev.afb", &buf));
    var entries = tmp.dir.iterate();
    try std.testing.expectEqualStrings("prev.afb", (try entries.next(io)).?.name);
    try std.testing.expect(try entries.next(io) == null);
}

test "encrypted backup stream cleanup leaves an unrelated file at a replaced stage name" {
    if (@import("builtin").os.tag == .windows) return error.SkipZigTest;
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/prev.afb", .{tmp.sub_path});
    defer a.free(path);
    try tmp.dir.writeFile(io, .{ .sub_path = "prev.afb", .data = "earlier" });
    var buf: [32]u8 = undefined;
    for ([_]bool{ true, false }) |replace| {
        const name = blk: {
            var stage = if (replace)
                try StagedOutput.createPlainReplacement(a, io, path, &.{}, .{})
            else
                try StagedOutput.create(a, io, path);
            defer stage.deinit(a, io);
            try Publication.writeAndSync(io, stage.file, "checked", .none);
            const verified = try stage.file.stat(io);
            const name = std.fs.path.basename(stage.path);
            try tmp.dir.rename(name, tmp.dir, "moved", io);
            try tmp.dir.writeFile(io, .{ .sub_path = name, .data = "other writer" });
            if (replace) {
                try std.testing.expectError(error.SourceFileChanged, stage.replaceVerified(io, verified));
            } else {
                try std.testing.expectError(error.SourceFileChanged, stage.publishChecked(io, .none, null));
            }
            break :blk try a.dupe(u8, name);
        };
        defer a.free(name);
        try std.testing.expectEqualStrings("other writer", try tmp.dir.readFile(io, name, &buf));
        try std.testing.expectEqualStrings("earlier", try tmp.dir.readFile(io, "prev.afb", &buf));
        try std.testing.expectEqualStrings("checked", try tmp.dir.readFile(io, "moved", &buf));
        try tmp.dir.deleteFile(io, "moved");
    }
}

pub const IndexedUse = union(enum) {
    /// Acquire and own the shared lock. Descriptor-only imports have no path.
    portable_import: struct {
        path: ?[]const u8 = null,
        expected: ?codec.IndexedFile.CiphertextIdentity = null,
        cancellation: Publication.CancellationToken = .none,
    },
    /// The caller holds the shared lock through deinit.
    restore_locked: struct {
        path: []const u8,
        expected: ?codec.IndexedFile.CiphertextIdentity,
        cancellation: Publication.CancellationToken,
    },
    inspect_locked: struct { path: []const u8, cancellation: @import("antfly_cancellation").CancellationToken },
};

/// Return a fully authenticated reader without ever materializing a plaintext
/// file or companion. The descriptor and path strings must outlive the view.
/// Recheck the selection with checkUnchanged before publishing the result.
pub fn openIndexed(alloc: Allocator, io: std.Io, file: std.Io.File, keyring_path: ?[]const u8, max_wire: u64, max_plain: u64, use: IndexedUse) !codec.IndexedFile {
    const key = keyring_path orelse return error.BackupKeyRequired;
    const binding = try @import("backup_generation.zig").Binding.capture(io, switch (use) {
        .portable_import => |options| options.path,
        .restore_locked => |options| options.path,
        .inspect_locked => |options| options.path,
    }, key);
    var ring: Keyring = .{ .alloc = alloc, .io = io, .path = key };
    var view = switch (use) {
        .portable_import => |options| try codec.IndexedFile.initForPortableImport(alloc, io, file, ring.provider(), max_wire, max_plain, options.expected, options.cancellation),
        .restore_locked => |options| try codec.IndexedFile.initUnderSharedLock(alloc, io, file, ring.provider(), max_wire, max_plain, options.cancellation, options.expected),
        .inspect_locked => |options| try codec.IndexedFile.initForKeyInspection(alloc, io, file, ring.provider(), max_wire, max_plain, options.cancellation),
    };
    errdefer view.deinit();
    view.binding = binding;
    if (use == .restore_locked) view.import_cancellation = use.restore_locked.cancellation;
    try view.checkUnchanged();
    return view;
}

/// Stream a portable repository object into the requested AFB export.
/// The manifest is the last prerequisite for linking the archive.
pub fn copyPlainArchive(alloc: Allocator, io: std.Io, input: []const u8, destination: []const u8, expected: Integrity, manifest: []const u8, cancellation: Publication.CancellationToken) !void {
    try cancellation.check();
    var source = try Dir.cwd().openFile(io, input, .{ .allow_directory = false });
    defer source.close(io);
    const stat = try source.stat(io);
    if (stat.kind != .file or stat.size != expected.size) return error.BackupArtifactIntegrityMismatch;
    var output: ArchiveOutput = undefined;
    var buffer: [64 * 1024]u8 = undefined;
    const writer = try output.begin(alloc, io, destination, .plaintext, &buffer, .{
        .digest = .{ .verify = .{ .bytes = expected.size, .sha256 = expected.sha256 } },
        .companion = manifest,
        .cancellation = cancellation,
    });
    defer output.deinit();
    var reader = source.reader(io, &.{});
    var remaining = stat.size;
    while (remaining > 0) {
        try cancellation.check();
        const n = @min(remaining, buffer.len);
        try reader.interface.streamExact64(writer, n);
        remaining -= n;
    }
    try cancellation.check();
    try verifySourcePath(io, input, stat);
    _ = try output.commit();
}

fn linkTemporaryFile(io: std.Io, source: Dir, temporary: []const u8, parent: Dir, destination: []const u8, inode: std.Io.File.INode) !void {
    try Dir.hardLink(source, temporary, parent, destination, io, .{});
    try fs_paths.syncDirectoryHandlePortable(io, parent);
    const current = try source.statFile(io, temporary, .{ .follow_symlinks = false });
    if (current.kind != .file or current.inode != inode) return error.SourceFileChanged;
    try source.deleteFile(io, temporary);
    try fs_paths.syncDirectoryHandlePortable(io, parent);
}

test "backup preflight retained archive verification rejects replacement during key lookup" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "keyring", .data =
        \\{"active":"a","keys":[{"id":"a","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });
    const keyring = try tmp.dir.realPathFileAlloc(io, "keyring", alloc);
    defer alloc.free(keyring);
    try tmp.dir.writeFile(io, .{ .sub_path = "input", .data = &backup_codec.magic });
    const input = try tmp.dir.realPathFileAlloc(io, "input", alloc);
    defer alloc.free(input);
    const path = try std.fmt.allocPrint(alloc, "{s}.afe", .{input});
    defer alloc.free(path);
    try encrypt(alloc, io, input, path, keyring);
    const expected = try verify(alloc, io, path, keyring, 4096, 4096);
    defer expected.archive.deinit(alloc);
    var relabeled = expected;
    relabeled.archive.stream_id[0] = if (expected.archive.stream_id[0] == '0') '1' else '0';
    try std.testing.expectError(error.InvalidEncryptedBackup, relabeled.reportJson(alloc));
    const report_bytes = try expected.reportJson(alloc);
    defer alloc.free(report_bytes);
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, report_bytes, .{});
    defer parsed.deinit();
    const descriptor = parsed.value.object.get("key_dependency").?.object;
    try std.testing.expectEqualStrings("restore_and_read", descriptor.get("recovery").?.string);
    try std.testing.expectEqualStrings("a", descriptor.get("key_reference").?.string);
    try std.testing.expectEqualStrings(&expected.archive.stream_id, descriptor.get("member").?.string);
    try std.testing.expectEqualStrings(expected.archive.envelope_cipher.name(), descriptor.get("cipher").?.string);
    // Even a byte-for-byte copy represents another inventory generation.
    const copy = try Dir.cwd().readFileAlloc(io, path, alloc, .limited(4096));
    defer alloc.free(copy);
    try tmp.dir.writeFile(io, .{ .sub_path = "replacement", .data = copy });

    const Swap = struct {
        threadlocal var directory: ?Dir = null;
        threadlocal var target: []const u8 = "input.afe";
        fn open(raw: ?*anyopaque, dir: Dir, file: []const u8, opts: Dir.OpenFileOptions) std.Io.File.OpenError!std.Io.File {
            if (directory) |root| if (std.mem.eql(u8, std.fs.path.basename(file), "keyring")) {
                root.rename("replacement", root, target, std.testing.io) catch unreachable;
                directory = null;
            };
            return std.testing.io.vtable.dirOpenFile(raw, dir, file, opts);
        }
    };
    var vtable = io.vtable.*;
    vtable.dirOpenFile = Swap.open;
    const hooked: std.Io = .{ .userdata = io.userdata, .vtable = &vtable };
    Swap.directory = tmp.dir;
    defer Swap.directory = null;
    try std.testing.expectError(error.SourceFileChanged, verify(alloc, hooked, path, keyring, 4096, 4096));
    try std.testing.expect(Swap.directory == null);
    const output = try std.fmt.allocPrint(alloc, "{s}.rotated", .{path});
    defer alloc.free(output);
    for ([_]enum { rewrap_key, rekey_data, restore }{ .rewrap_key, .rekey_data, .restore }) |operation| {
        try tmp.dir.writeFile(io, .{ .sub_path = "replacement", .data = copy });
        Swap.directory = tmp.dir;
        switch (operation) {
            .rewrap_key => try std.testing.expectError(error.SourceFileChanged, rewrap(alloc, hooked, path, output, keyring, keyring)),
            .rekey_data => try std.testing.expectError(error.SourceFileChanged, rekey(alloc, hooked, path, output, keyring, keyring)),
            .restore => {
                const file = try Dir.cwd().openFile(hooked, path, .{});
                defer file.close(hooked);
                try std.testing.expectError(error.SourceFileChanged, openIndexed(alloc, hooked, file, keyring, 4096, 4096, .{ .portable_import = .{ .path = path } }));
            },
        }
        try std.testing.expect(Swap.directory == null);
        try std.testing.expectError(error.FileNotFound, Dir.cwd().access(io, output, .{}));
    }
    // Simulate a projected secret refresh mid-operation. Even when both
    // files contain the same keys, the observed generation has changed.
    const config = try tmp.dir.readFileAlloc(io, "keyring", alloc, .limited(4096));
    defer {
        std.crypto.secureZero(u8, config);
        alloc.free(config);
    }
    try tmp.dir.writeFile(io, .{ .sub_path = "destination-ring", .data = config });
    const destination = try tmp.dir.realPathFileAlloc(io, "destination-ring", alloc);
    defer alloc.free(destination);
    defer Swap.target = "input.afe";
    for ([_]enum { inspect, rewrap_key, rekey_data, restore }{ .inspect, .rewrap_key, .rekey_data, .restore }) |operation| {
        try tmp.dir.writeFile(io, .{ .sub_path = "replacement", .data = config });
        Swap.target = switch (operation) {
            .inspect, .restore => "keyring",
            .rewrap_key, .rekey_data => "destination-ring",
        };
        Swap.directory = tmp.dir;
        switch (operation) {
            .inspect => try std.testing.expectError(error.SourceFileChanged, verify(alloc, hooked, path, keyring, 4096, 4096)),
            .rewrap_key => try std.testing.expectError(error.SourceFileChanged, rewrap(alloc, hooked, path, output, keyring, destination)),
            .rekey_data => try std.testing.expectError(error.SourceFileChanged, rekey(alloc, hooked, path, output, keyring, destination)),
            .restore => {
                const file = try Dir.cwd().openFile(hooked, path, .{});
                defer file.close(hooked);
                try std.testing.expectError(error.SourceFileChanged, openIndexed(alloc, hooked, file, keyring, 4096, 4096, .{ .portable_import = .{ .path = path } }));
            },
        }
        try std.testing.expect(Swap.directory == null);
        try std.testing.expectError(error.FileNotFound, Dir.cwd().access(io, output, .{}));
    }
    const current = try verify(alloc, io, path, keyring, 4096, 4096);
    defer current.archive.deinit(alloc);
    try std.testing.expectEqualSlices(u8, &expected.sha256, &current.sha256);
}

test "backup preflight publication cancels after sync and preserves a competing manifest" {
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();
    const State = struct {
        dir: Dir,
        checks: usize = 0,
        compete: bool = false,

        fn checkpoint(raw: *const anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(@constCast(raw)));
            self.checks += 1;
            // One chunk, before sync, then the final pre-commit check.
            if (self.checks != 3) return;
            if (!self.compete) return error.Canceled;
            try self.dir.writeFile(std.testing.io, .{ .sub_path = "manifest", .data = "first" });
        }
    };
    var state = State{ .dir = tmp.dir };
    const token = Publication.CancellationToken{ .ptr = &state, .check_fn = State.checkpoint };
    try std.testing.expectError(error.Canceled, Publication.writeIfAbsent(io, tmp.dir, "manifest", "second", token));
    var entries = tmp.dir.iterate();
    try std.testing.expect(try entries.next(io) == null);
    state = .{ .dir = tmp.dir, .compete = true };
    try std.testing.expect(!try Publication.writeIfAbsent(io, tmp.dir, "manifest", "second", token));
    try std.testing.expect(!try Publication.writeIfAbsent(io, tmp.dir, "manifest", "retry", .none));
    var buf: [32]u8 = undefined;
    try std.testing.expectEqualStrings("first", try tmp.dir.readFile(io, "manifest", &buf));
    try tmp.dir.deleteFile(io, "manifest");
    try std.testing.expect(try Publication.writeIfAbsent(io, tmp.dir, "manifest", "retry", .none));
    if (@import("builtin").os.tag != .windows) {
        const stat = try tmp.dir.statFile(io, "manifest", .{});
        try std.testing.expect(stat.permissions.toMode() & 0o077 == 0);
    }
    try tmp.dir.deleteFile(io, "manifest");
    entries = tmp.dir.iterate();
    try std.testing.expect(try entries.next(io) == null);
}

test "backup preflight embedded manifest and copies honor fallible checkpoints" {
    const backups = @import("../api/backups.zig");
    const io = std.testing.io;
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/manifest", .{tmp.sub_path});
    defer alloc.free(path);
    const dest = try std.fmt.allocPrint(alloc, "{s}.copy", .{path});
    defer alloc.free(dest);
    const State = struct {
        checks: usize = 0,

        fn checkpoint(raw: *const anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(@constCast(raw)));
            self.checks += 1;
            if (self.checks == 2) return error.LeaseExpired;
        }
    };
    var state = State{};
    const token = backups.CancellationToken{ .ptr = &state, .check_fn = State.checkpoint };
    try std.testing.expectError(error.LeaseExpired, backups.writeFileAbsoluteIfAbsentWithIoAndCancellation(alloc, io, path, "expired", token));
    try backups.writeFileAbsoluteIfAbsentWithIo(alloc, io, path, "original");
    try std.testing.expectError(error.BackupAlreadyExists, backups.writeFileAbsoluteIfAbsentWithIo(alloc, io, path, "duplicate"));
    var buf: [32]u8 = undefined;
    try std.testing.expectEqualStrings("original", try tmp.dir.readFile(io, "manifest", &buf));
    state = .{};
    try std.testing.expectError(error.LeaseExpired, backups.copyFileAbsoluteWithIoOptionsCancellable(io, path, dest, .durable, token));
    try std.testing.expectEqual(0, (try tmp.dir.statFile(io, "manifest.copy", .{})).size);
}
