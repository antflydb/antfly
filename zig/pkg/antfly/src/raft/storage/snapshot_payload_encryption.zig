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

//! Version three of the local AFRSPAY envelope. The per-file key and all
//! populated content are encrypted. The receipt retains the original logical
//! digest; its authentication also commits to ciphertext for bounded copying.
const std = @import("std");
const store = @import("snapshot_payload_store.zig");
const crypto = @import("antfly_local_sources").storage_raft_snapshot_cipher;
const Sha = std.crypto.hash.sha2.Sha256;
const A = std.mem.Allocator;
const File = std.Io.File;
pub const Config = crypto.Config;
pub const version = 3;
const magic = "AFRSPAY\x00";
/// Versions one and two share the magic but carry plaintext payloads.
pub const protected_prefix = blk: {
    var prefix: [12]u8 = undefined;
    prefix[0..8].* = magic.*;
    std.mem.writeInt(u32, prefix[8..12], version, .little);
    break :blk prefix;
};
const authenticated_prefix = 84;
const sealed_receipt_size = 64 + crypto.Cipher.overhead;
const fixed = authenticated_prefix + sealed_receipt_size;
const Receipt = store.PayloadReceipt;

pub const Header = struct {
    receipt: Receipt,
    wrapped_len: u32,
    ciphertext_digest: [32]u8,
    sealed_receipt: [sealed_receipt_size]u8,

    pub fn bodyOffset(self: Header) u64 {
        return fixed + @as(u64, self.wrapped_len);
    }

    fn payloadOffset(self: Header) u64 {
        return self.bodyOffset() + self.receipt.manifest_len + @as(u64, if (self.receipt.manifest_len != 0) crypto.Cipher.overhead else 0);
    }

    pub fn fileSize(self: Header) u64 {
        const length = self.receipt.payload_len;
        const blocks = (length + crypto.block_bytes - 1) / crypto.block_bytes;
        return self.payloadOffset() + length + blocks * crypto.Cipher.overhead;
    }

    fn encode(self: Header) [fixed]u8 {
        var raw: [fixed]u8 = undefined;
        raw[0..12].* = protected_prefix;
        std.mem.writeInt(u32, raw[12..16], @intCast(self.bodyOffset()), .little);
        std.mem.writeInt(u64, raw[16..24], self.receipt.identity.index, .little);
        std.mem.writeInt(u64, raw[24..32], self.receipt.identity.term, .little);
        std.mem.writeInt(u64, raw[32..40], self.receipt.payload_len, .little);
        std.mem.writeInt(u64, raw[40..48], self.receipt.manifest_len, .little);
        std.mem.writeInt(u32, raw[48..52], self.wrapped_len, .little);
        raw[52..84].* = self.ciphertext_digest;
        raw[84..].* = self.sealed_receipt;
        return raw;
    }
};

/// Cheap structural comparison against a previously authenticated receipt.
/// Call open outside the publication mutex before trusting or releasing a link.
pub fn peek(file: File, io: std.Io, index: u64, term: u64) !Header {
    var raw: [fixed]u8 = undefined;
    if (try file.readPositionalAll(io, &raw, 0) != raw.len or !std.mem.eql(u8, raw[0..8], magic)) return error.InvalidSnapshotPayloadHeader;
    if (std.mem.readInt(u32, raw[8..12], .little) != version) return error.UnsupportedSnapshotPayloadVersion;
    const header = Header{
        .receipt = .{
            .identity = .{ .index = std.mem.readInt(u64, raw[16..24], .little), .term = std.mem.readInt(u64, raw[24..32], .little) },
            .payload_len = std.mem.readInt(u64, raw[32..40], .little),
            .digest = @splat(0),
            .manifest_len = std.mem.readInt(u64, raw[40..48], .little),
            .manifest_digest = @splat(0),
        },
        .wrapped_len = std.mem.readInt(u32, raw[48..52], .little),
        .ciphertext_digest = raw[52..84].*,
        .sealed_receipt = raw[84..].*,
    };
    const r = header.receipt;
    if (index == 0 or term == 0 or r.identity.index != index or r.identity.term != term) return error.SnapshotPayloadIdentityMismatch;
    if (r.payload_len > store.max_payload_bytes or r.manifest_len > store.max_application_manifest_bytes) return error.SnapshotPayloadTooLarge;
    if (header.wrapped_len == 0 or header.wrapped_len > crypto.max_wrapped or header.bodyOffset() != std.mem.readInt(u32, raw[12..16], .little)) return error.InvalidSnapshotPayloadHeader;
    if (header.fileSize() != try file.length(io)) return error.SnapshotPayloadSizeMismatch;
    return header;
}

fn commitment(raw: *const [fixed]u8, wrapped: []const u8) [32]u8 {
    var sha = Sha.init(.{});
    sha.update(raw[0..authenticated_prefix]);
    sha.update(wrapped);
    return sha.finalResult();
}

const local = @import("antfly_local_sources");
pub const FileReceipt = @import("../../storage/retained_receipt.zig").SnapshotEnvelope;

/// A sequential verifier owns this accumulator for the entire file read.
pub const CiphertextAudit = struct {
    hasher: Sha = .init(.{}),
    frames: ?Sha = null,
    staged: ?File = null,
    staged_offset: u64 = 0,

    fn frame(self: *CiphertextAudit, io: std.Io, sealed: []const u8) !void {
        self.hasher.update(sealed);
        if (self.frames) |*hash| hash.update(sealed);
        if (self.staged) |dest| {
            try dest.writePositionalAll(io, sealed, self.staged_offset);
            self.staged_offset += sealed.len;
        }
    }
};

pub const Open = struct {
    file: File,
    io: std.Io,
    h: Header,
    cipher: crypto.Cipher,
    envelope: FileReceipt,
    audit: ?*CiphertextAudit = null,

    pub fn init(a: A, file: File, io: std.Io, index: u64, term: u64, config: Config) !Open {
        return initAudited(a, file, io, index, term, config, null);
    }

    pub fn initAudited(a: A, file: File, io: std.Io, index: u64, term: u64, config: Config, audit: ?*CiphertextAudit) !Open {
        const h = try peek(file, io, index, term);
        const wrapped = try a.alloc(u8, h.wrapped_len);
        defer a.free(wrapped);
        if (try file.readPositionalAll(io, wrapped, fixed) != wrapped.len) return error.InvalidSnapshotPayloadHeader;
        return initWrapped(a, file, io, config, h, wrapped, audit);
    }

    fn initWrapped(a: A, file: File, io: std.Io, config: Config, header: Header, wrapped: []const u8, audit: ?*CiphertextAudit) !Open {
        var h = header;
        var key = try crypto.unlock(a, io, config, h.receipt.identity.index, h.receipt.identity.term, wrapped);
        defer key.cipher.deinit();
        var digests: [64]u8 = undefined;
        defer std.crypto.secureZero(u8, &digests);
        try key.cipher.openAt(crypto.header_domain, 0, &commitment(&h.encode(), wrapped), &h.sealed_receipt, &digests);
        h.receipt.digest = digests[0..32].*;
        h.receipt.manifest_digest = digests[32..64].*;
        if (audit) |state| {
            state.* = .{};
            state.hasher.update(&h.encode());
            state.hasher.update(wrapped);
        }
        return .{ .file = file, .io = io, .h = h, .cipher = key.cipher, .envelope = try FileReceipt.authenticated(key.dependency), .audit = audit };
    }

    pub fn deinit(self: *Open) void {
        self.cipher.deinit();
    }

    pub fn manifest(self: *const Open, a: A) ![]u8 {
        const n: usize = @intCast(self.h.receipt.manifest_len);
        const plain = try a.alloc(u8, n);
        errdefer {
            std.crypto.secureZero(u8, plain);
            a.free(plain);
        }
        if (n == 0) {
            if (!std.mem.allEqual(u8, &self.h.receipt.manifest_digest, 0)) return error.SnapshotPayloadChecksumMismatch;
            return plain;
        }
        const sealed = try a.alloc(u8, n + crypto.Cipher.overhead);
        defer a.free(sealed);
        if (try self.file.readPositionalAll(self.io, sealed, self.h.bodyOffset()) != sealed.len) return error.SnapshotPayloadSizeMismatch;
        try self.cipher.openAt(crypto.manifest_domain, 0, &[0]u8{}, sealed, plain);
        if (self.audit) |state| try state.frame(self.io, sealed);
        var digest: [32]u8 = undefined;
        Sha.hash(plain, &digest, .{});
        if (!std.crypto.timing_safe.eql([32]u8, digest, self.h.receipt.manifest_digest)) return error.SnapshotPayloadChecksumMismatch;
        return plain;
    }

    fn readBlock(self: *const Open, offset: u64, scratch: []u8, dest: ?[]u8) ![]u8 {
        std.debug.assert(offset % crypto.block_bytes == 0 and offset < self.h.receipt.payload_len);
        const n: usize = @intCast(@min(crypto.block_bytes, self.h.receipt.payload_len - offset));
        const sealed = scratch[0 .. n + crypto.Cipher.overhead];
        const position = self.h.payloadOffset() + offset + (offset / crypto.block_bytes) * crypto.Cipher.overhead;
        if (try self.file.readPositionalAll(self.io, sealed, position) != sealed.len) return error.SnapshotPayloadSizeMismatch;
        if (self.audit) |state| try state.frame(self.io, sealed);
        const block = if (dest) |output| output[0..n] else scratch[0..n];
        try self.cipher.openAt(crypto.body_domain, offset, &[0]u8{}, sealed, block);
        return block;
    }

    pub fn body(self: *const Open, a: A, output: ?[]u8, context: anytype) ![]u8 {
        return self.bodyWithManagedDigest(a, output, context, null);
    }

    pub fn bodyWithManagedDigest(self: *const Open, a: A, output: ?[]u8, context: anytype, digest: ?*store.ManagedPayloadDigest) ![]u8 {
        try context.ensureActive();
        const r = self.h.receipt;
        const app = try self.manifest(a);
        errdefer {
            std.crypto.secureZero(u8, app);
            a.free(app);
        }
        var logical = store.logicalHasher(r.identity.index, r.identity.term, r.payload_len, app);
        var scratch: [crypto.block_bytes + crypto.Cipher.overhead]u8 = undefined;
        defer std.crypto.secureZero(u8, &scratch);
        var offset: usize = 0;
        while (offset < r.payload_len) {
            try context.ensureActive();
            const block = try self.readBlock(offset, &scratch, if (output) |dst| dst[offset..] else null);
            logical.update(block);
            if (digest) |state| state.update(offset, block);
            offset += block.len;
        }
        if (!std.crypto.timing_safe.eql([32]u8, logical.finalResult(), r.digest)) return error.SnapshotPayloadChecksumMismatch;
        return app;
    }
};

/// Sequential access to the application bytes of an authenticated retained
/// inode. The caller holds the RetainedReader until this stream is destroyed.
pub const BodyReader = struct {
    allocator: A,
    opened: Open,
    context: @import("antfly_local_sources").api_operation.RequestContext,
    interface: std.Io.Reader,
    buffer: [4096]u8 = undefined,
    block: [crypto.block_bytes + crypto.Cipher.overhead]u8 = undefined,
    pending: []const u8 = &.{},
    emitted: u64 = 0,
    logical: Sha,
    failure: ?anyerror = null,

    pub fn init(a: A, file: File, io: std.Io, expected: store.RetainedSnapshot, config: Config, context: @import("antfly_local_sources").api_operation.RequestContext) !*BodyReader {
        try context.ensureActive();
        var opened = try Open.init(a, file, io, expected.identity.index, expected.identity.term, config);
        errdefer opened.deinit();
        const r = opened.h.receipt;
        if (r.payload_len != expected.payload_len or !std.mem.eql(u8, &r.digest, &expected.digest) or r.manifest_len != expected.application_manifest.len) return error.SnapshotPayloadIdentityConflict;
        const app = try opened.manifest(a);
        defer a.free(app);
        if (!std.mem.eql(u8, app, expected.application_manifest)) return error.SnapshotPayloadIdentityConflict;
        return fromOpened(a, opened, app, context);
    }

    pub fn initPublished(a: A, file: File, io: std.Io, receipt: Receipt, config: Config, context: @import("antfly_local_sources").api_operation.RequestContext) !*BodyReader {
        try context.ensureActive();
        var opened = try Open.init(a, file, io, receipt.identity.index, receipt.identity.term, config);
        errdefer opened.deinit();
        if (!std.meta.eql(opened.h.receipt, receipt)) return error.SnapshotPayloadIdentityConflict;
        const app = try opened.manifest(a);
        defer a.free(app);
        return fromOpened(a, opened, app, context);
    }

    /// Take ownership of the opened cipher on success. The caller has already
    /// authenticated the manifest and retains ownership of those bytes.
    pub fn fromOpened(a: A, opened: Open, app: []const u8, context: local.api_operation.RequestContext) !*BodyReader {
        const r = opened.h.receipt;
        const self = try a.create(BodyReader);
        self.* = .{ .allocator = a, .opened = opened, .context = context, .logical = store.logicalHasher(r.identity.index, r.identity.term, r.payload_len, app), .interface = .{ .vtable = &.{ .stream = stream }, .buffer = &self.buffer, .seek = 0, .end = 0 } };
        return self;
    }

    pub fn deinit(self: *BodyReader) void {
        self.opened.deinit();
        std.crypto.secureZero(u8, &self.block);
        std.crypto.secureZero(u8, &self.buffer);
        self.allocator.destroy(self);
    }

    pub fn finish(self: *const BodyReader) !void {
        try self.context.ensureActive();
        if (self.failure) |err| return err;
        if (self.interface.seek != self.interface.end or self.pending.len != 0 or self.emitted != self.opened.h.receipt.payload_len) return error.SnapshotPayloadSizeMismatch;
        var logical = self.logical;
        if (!std.crypto.timing_safe.eql([32]u8, logical.finalResult(), self.opened.h.receipt.digest)) return error.SnapshotPayloadChecksumMismatch;
    }

    fn stream(r: *std.Io.Reader, w: *std.Io.Writer, limit: std.Io.Limit) std.Io.Reader.StreamError!usize {
        const self: *BodyReader = @alignCast(@fieldParentPtr("interface", r));
        if (self.failure != null) return error.ReadFailed;
        self.context.ensureActive() catch |err| {
            self.failure = err;
            return error.ReadFailed;
        };
        if (limit == .nothing) return 0;
        if (self.pending.len == 0) {
            if (self.emitted == self.opened.h.receipt.payload_len) return error.EndOfStream;
            self.pending = self.opened.readBlock(self.emitted, &self.block, null) catch |err| {
                self.failure = err;
                return error.ReadFailed;
            };
        }
        const n = try w.write(limit.sliceConst(self.pending));
        self.logical.update(self.pending[0..n]);
        self.emitted += n;
        self.pending = self.pending[n..];
        return n;
    }
};

pub const SealedFile = struct { receipt: Receipt, envelope: FileReceipt };

pub fn writeFile(a: A, io: std.Io, file: File, config: Config, index: u64, term: u64, source: anytype, manifest: []const u8) !SealedFile {
    const length = source.len();
    var cipher = try crypto.Cipher.create(io);
    defer cipher.deinit();
    const issued = try crypto.wrap(a, io, config, index, term, &cipher);
    const wrapped = issued.encoded;
    defer a.free(wrapped);
    var header: Header = .{
        .receipt = .{ .identity = .{ .index = index, .term = term }, .payload_len = length, .digest = @splat(0), .manifest_len = manifest.len, .manifest_digest = @splat(0) },
        .wrapped_len = @intCast(wrapped.len),
        .ciphertext_digest = @splat(0),
        .sealed_receipt = @splat(0),
    };
    var file_buffer: [16 * 1024]u8 = undefined;
    var dest = file.writer(io, &file_buffer);
    try dest.interface.writeAll(&header.encode());
    try dest.interface.writeAll(wrapped);
    var physical_buffer: [16 * 1024]u8 = undefined;
    var physical = dest.interface.hashed(Sha.init(.{}), &physical_buffer);
    if (manifest.len != 0) {
        const sealed = try a.alloc(u8, manifest.len + crypto.Cipher.overhead);
        defer a.free(sealed);
        try cipher.sealAt(io, crypto.manifest_domain, 0, &[0]u8{}, manifest, sealed);
        try physical.writer.writeAll(sealed);
        Sha.hash(manifest, &header.receipt.manifest_digest, .{});
    }
    const blocks = try a.create(crypto.BlockWriter);
    defer a.destroy(blocks);
    blocks.init(io, &cipher, &physical.writer, length);
    defer blocks.deinit();
    var hash_buffer: [16 * 1024]u8 = undefined;
    defer std.crypto.secureZero(u8, &hash_buffer);
    var logical = blocks.interface.hashed(store.logicalHasher(index, term, length, manifest), &hash_buffer);
    source.writeTo(&logical.writer) catch |err| return blocks.failure orelse err;
    logical.writer.flush() catch |err| return blocks.failure orelse err;
    try blocks.finish();
    try physical.writer.flush();
    try dest.end();
    if (try file.length(io) != header.fileSize()) return error.SnapshotArtifactSizeMismatch;
    header.receipt.digest = logical.hasher.finalResult();
    header.ciphertext_digest = physical.hasher.finalResult();
    try sealReceipt(io, &cipher, &header, wrapped);
    try file.writePositionalAll(io, &header.encode(), 0);
    return .{ .receipt = header.receipt, .envelope = try FileReceipt.authenticated(issued.dependency) };
}

fn sealReceipt(io: std.Io, cipher: *const crypto.Cipher, header: *Header, wrapped: []const u8) !void {
    const binding = commitment(&header.encode(), wrapped);
    var digests: [64]u8 = undefined;
    defer std.crypto.secureZero(u8, &digests);
    digests[0..32].* = header.receipt.digest;
    digests[32..64].* = header.receipt.manifest_digest;
    try cipher.sealAt(io, crypto.header_domain, 0, &binding, &digests, &header.sealed_receipt);
}

pub const Verification = struct {
    receipt: Receipt,
    sha256: [32]u8,
    ciphertext_digest: [32]u8,
    cipher: []const u8,
    envelope: FileReceipt,
    changed: bool = false,

    pub fn dependency(self: *const Verification) local.common_secret_record.KeyDependency {
        return self.envelope.dependency();
    }

    pub fn keyId(self: *const Verification) []const u8 {
        return self.dependency().key_id;
    }
};

fn verifyFrames(a: A, opened: *Open) !Verification {
    const audit = opened.audit.?;
    audit.frames = Sha.init(.{});
    const app = try opened.body(a, null, local.api_operation.RequestContext{});
    defer {
        std.crypto.secureZero(u8, app);
        a.free(app);
    }
    return finishAudit(opened);
}

/// The streaming path calls this after BodyReader.finish has checked the logical receipt.
pub fn finishAudit(opened: *const Open) !Verification {
    const audit = opened.audit orelse return error.InvalidSnapshot;
    if (audit.frames == null) return error.InvalidSnapshot;
    if (!std.crypto.timing_safe.eql([32]u8, audit.frames.?.finalResult(), opened.h.ciphertext_digest))
        return error.SnapshotPayloadChecksumMismatch;
    if (try opened.file.length(opened.io) != opened.h.fileSize()) return error.SnapshotPayloadSizeMismatch;
    return .{
        .receipt = opened.h.receipt,
        .sha256 = audit.hasher.finalResult(),
        .cipher = opened.cipher.suite.name(),
        .envelope = opened.envelope,
        .ciphertext_digest = opened.h.ciphertext_digest,
    };
}

/// Authenticate the complete outer envelope, manifest and logical payload.
/// Application-specific commitments inside the snapshot require their own audit.
pub fn verify(a: A, io: std.Io, file: File, index: u64, term: u64, config: Config) !Verification {
    return verifyInspected(a, io, file, index, term, config, null);
}

/// The optional inspector consumes application bytes in the same pass as the
/// outer verification. Its observations are usable only after this succeeds.
pub fn verifyInspected(a: A, io: std.Io, file: File, index: u64, term: u64, config: Config, inspector: anytype) !Verification {
    var audit: CiphertextAudit = .{};
    var opened = try Open.initAudited(a, file, io, index, term, config, &audit);
    return verifyOpened(a, &opened, inspector);
}

// Takes ownership of the opened cipher on every path, including a retry.
fn verifyOpened(a: A, opened: *Open, inspector: anytype) !Verification {
    // BodyReader copies the inline file key. Wipe both copies.
    defer opened.deinit();
    if (@TypeOf(inspector) == @TypeOf(null)) return verifyFrames(a, opened);
    const visitor = inspector orelse return verifyFrames(a, opened);
    opened.audit.?.frames = .init(.{});
    const witness = try opened.manifest(a);
    defer {
        std.crypto.secureZero(u8, witness);
        a.free(witness);
    }
    const reader = try BodyReader.fromOpened(a, opened.*, witness, .{});
    defer reader.deinit();
    try visitor.inspect(&reader.interface, witness);
    try reader.finish();
    return finishAudit(&reader.opened);
}

/// The caller exclusively owns the stopped source and a fresh read/write
/// staging file. Publish the synced staging file only on a changed result.
pub fn rewrap(a: A, io: std.Io, source: File, staged: File, index: u64, term: u64, current: Config, replacement: Config) !Verification {
    return rewrapInspected(a, io, source, staged, index, term, current, replacement, null);
}

/// Inspect the exact candidate that would be published, or the installed
/// file on retry. The authenticated frame digest must match the source.
pub fn rewrapInspected(a: A, io: std.Io, source: File, staged: File, index: u64, term: u64, current: Config, replacement: Config, inspector: anytype) !Verification {
    if (!std.mem.eql(u8, current.owner, replacement.owner) or try staged.length(io) != 0)
        return error.InvalidSnapshotRetention;
    var ring: local.common_secret_keyring.Keyring = .{ .alloc = a, .io = io, .path = replacement.keyring_path };
    const target = try ring.activeIdAlloc(a);
    defer a.free(target);
    if (replacement.wrapping_key_id) |id| if (!std.mem.eql(u8, id, target)) return error.InvalidSnapshotRetention;

    const h = try peek(source, io, index, term);
    const original = try a.alloc(u8, h.wrapped_len);
    defer a.free(original);
    if (try source.readPositionalAll(io, original, fixed) != original.len) return error.InvalidSnapshotPayloadHeader;
    // Route by ID, then authenticate even on retry. A changed key under a
    // reused ID must never silently fall back to the previous keyring.
    const retry = std.mem.eql(u8, (try local.common_secret_record.decode(original)).key_id, target);
    var audit: CiphertextAudit = .{};
    var opened = try Open.initWrapped(a, source, io, if (retry) replacement else current, h, original, &audit);
    if (retry) return verifyOpened(a, &opened, inspector);
    defer opened.deinit();

    const issued = try crypto.wrap(a, io, replacement, index, term, &opened.cipher);
    const wrapped = issued.encoded;
    defer a.free(wrapped);
    if (!std.mem.eql(u8, issued.dependency.key_id, target))
        return error.InvalidSnapshotRetention;
    var next = opened.h;
    next.wrapped_len = @intCast(wrapped.len);
    // Copy ciphertext before each in-place decryption. No usable header or
    // key reaches staging until every source frame and digest passes.
    audit.staged = staged;
    audit.staged_offset = next.bodyOffset();
    const before = try verifyFrames(a, &opened);
    if (audit.staged_offset != next.fileSize()) return error.SnapshotPayloadSizeMismatch;
    try sealReceipt(io, &opened.cipher, &next, wrapped);
    try staged.writePositionalAll(io, wrapped, fixed);
    try staged.writePositionalAll(io, &next.encode(), 0);
    var after = try verifyInspected(a, io, staged, index, term, replacement, inspector);
    if (!std.meta.eql(before.receipt, after.receipt) or
        !std.mem.eql(u8, &before.ciphertext_digest, &after.ciphertext_digest) or
        !std.mem.eql(u8, target, after.keyId())) return error.SnapshotPayloadIdentityConflict;
    after.changed = true;
    return after;
}

test "raft snapshot rewrap authenticates source and retry without rewriting frames" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "old", .data =
        \\{"active":"a","keys":[{"id":"a","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });
    try tmp.dir.writeFile(io, .{ .sub_path = "new", .data =
        \\{"active":"replacement","keys":[{"id":"replacement","cipher":"aes256-gcm","key":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}]}
    });
    const old_path = try tmp.dir.realPathFileAlloc(io, "old", a);
    defer a.free(old_path);
    const next_path = try tmp.dir.realPathFileAlloc(io, "new", a);
    defer a.free(next_path);
    const old: Config = .{ .owner = "voter-3", .keyring_path = old_path };
    const next: Config = .{ .owner = old.owner, .keyring_path = next_path };

    const source = try tmp.dir.createFile(io, "source", .{ .read = true });
    defer source.close(io);
    const staged = try tmp.dir.createFile(io, "staged", .{ .read = true });
    defer staged.close(io);
    const retry = try tmp.dir.createFile(io, "retry", .{ .read = true });
    defer retry.close(io);
    const body = struct {
        pub fn len(_: @This()) u64 {
            return 2 * crypto.block_bytes + 1;
        }
        pub fn writeTo(self: @This(), writer: *std.Io.Writer) !void {
            try writer.splatByteAll(42, @intCast(self.len()));
        }
    }{};
    const sealed = try writeFile(a, io, source, old, 72, 4, body, "manifest");
    const receipt = sealed.receipt;
    const before = try verify(a, io, source, 72, 4, old);
    try std.testing.expectEqualDeep(sealed.envelope.descriptor(), before.envelope.descriptor());
    {
        var ordinary = try Open.init(a, source, io, 72, 4, old);
        defer ordinary.deinit();
        try std.testing.expectEqualDeep(sealed.envelope.descriptor(), ordinary.envelope.descriptor());
    }
    const after = try rewrap(a, io, source, staged, 72, 4, old, next);
    try std.testing.expect(after.changed);
    try std.testing.expectEqualStrings("aes256-gcm", before.envelope.cipher.name());
    try std.testing.expectEqualStrings("aes256-gcm", after.envelope.cipher.name());
    const staged_path = try tmp.dir.realPathFileAlloc(io, "staged", a);
    defer a.free(staged_path);
    const json = try @import("snapshot_rotation.zig").run(a, io, .{ .path = staged_path, .owner = next.owner, .keyring = next_path, .replacement = null, .index = 72, .term = 4, .max_bytes = 1 << 20 });
    defer a.free(json);
    var parsed = try std.json.parseFromSlice(std.json.Value, a, json, .{});
    defer parsed.deinit();
    const dep = parsed.value.object.get("key_dependency").?.object;
    try std.testing.expectEqualStrings("raft_snapshot", dep.get("role").?.string);
    try std.testing.expectEqualStrings("replacement", dep.get("key_reference").?.string);
    try std.testing.expectEqualStrings(&before.envelope.member, dep.get("member").?.string);
    try std.testing.expectEqualStrings("aes256-gcm", dep.get("cipher").?.string);
    try std.testing.expect(dep.get("key_version").? == .null);
    try std.testing.expect(!parsed.value.object.contains("transfer_scope"));
    try std.testing.expectEqualStrings(before.cipher, after.cipher);
    try std.testing.expectEqualDeep(receipt, after.receipt);
    try std.testing.expectEqualStrings("replacement", after.keyId());
    try std.testing.expect(!std.mem.eql(u8, &before.sha256, &after.sha256));
    const original = try tmp.dir.readFileAlloc(io, "source", a, .limited(1 << 20));
    defer a.free(original);
    const copy = try tmp.dir.readFileAlloc(io, "staged", a, .limited(1 << 20));
    defer a.free(copy);
    const offset = (try peek(source, io, 72, 4)).bodyOffset();
    const new_offset = (try peek(staged, io, 72, 4)).bodyOffset();
    try std.testing.expect(offset != new_offset);
    try std.testing.expectEqualSlices(u8, original[@intCast(offset)..], copy[@intCast(new_offset)..]);
    var digest: [32]u8 = undefined;
    Sha.hash(copy, &digest, .{});
    try std.testing.expectEqual(digest, after.sha256);
    Sha.hash(copy[@intCast(new_offset)..], &digest, .{});
    try std.testing.expectEqual(digest, after.ciphertext_digest);
    try std.testing.expectError(error.Unavailable, verify(a, io, staged, 72, 4, old));
    try std.testing.expectError(error.SnapshotPayloadIdentityMismatch, rewrap(a, io, source, retry, 72, 5, old, next));
    try std.testing.expectError(error.CorruptInput, verify(a, io, source, 72, 4, .{ .owner = "voter-4", .keyring_path = old.keyring_path }));

    const Inspector = struct {
        mode: enum { reject, partial, consume },
        calls: usize = 0,

        pub fn inspect(self: *@This(), reader: *std.Io.Reader, witness: []const u8) !void {
            self.calls += 1;
            try std.testing.expectEqualStrings("manifest", witness);
            switch (self.mode) {
                .reject => return error.InvalidTransfer,
                .partial => try reader.discardAll(1),
                .consume => try std.testing.expectEqual(2 * crypto.block_bytes + 1, try reader.discardRemaining()),
            }
        }
    };
    var visitor: Inspector = .{ .mode = .reject };
    const inspect: ?*Inspector = &visitor;
    try std.testing.expectError(error.InvalidTransfer, rewrapInspected(a, io, staged, retry, 72, 4, old, next, inspect));
    visitor.mode = .partial;
    try std.testing.expectError(error.SnapshotPayloadSizeMismatch, rewrapInspected(a, io, staged, retry, 72, 4, old, next, inspect));
    visitor.mode = .consume;
    const inspected = try rewrapInspected(a, io, staged, retry, 72, 4, old, next, inspect);
    try std.testing.expect(!inspected.changed);
    try std.testing.expectEqual(after.sha256, inspected.sha256);
    const candidate = try tmp.dir.createFile(io, "candidate", .{ .read = true });
    defer candidate.close(io);
    const changed = try rewrapInspected(a, io, source, candidate, 72, 4, old, next, inspect);
    try std.testing.expect(changed.changed);
    try std.testing.expectEqual(before.ciphertext_digest, changed.ciphertext_digest);
    try std.testing.expectEqual(4, visitor.calls);

    const repeated = try rewrap(a, io, staged, retry, 72, 4, old, next);
    try std.testing.expect(!repeated.changed);
    try std.testing.expectEqual(after.sha256, repeated.sha256);
    try std.testing.expectEqual(0, try retry.length(io));

    // Even a valid target header cannot authorize a damaged manifest or tail.
    for ([_]usize{ @intCast(new_offset), copy.len - 1 }) |pos| {
        try staged.writePositionalAll(io, &.{copy[pos] ^ 1}, pos);
        try std.testing.expectError(error.AuthenticationFailed, rewrap(a, io, staged, retry, 72, 4, old, next));
        try staged.writePositionalAll(io, copy[pos..][0..1], pos);
    }
    try source.writePositionalAll(io, &.{original[original.len - 1] ^ 1}, original.len - 1);
    try std.testing.expectError(error.AuthenticationFailed, rewrap(a, io, source, retry, 72, 4, old, next));
    try std.testing.expectError(error.InvalidSnapshotPayloadHeader, peek(retry, io, 72, 4));
}

test "raft snapshot rewrap preserves another stage on cancellation and pins retained readers across retry" {
    const rotation = @import("snapshot_rotation.zig");
    const t = std.testing;
    const a = t.allocator;
    const io = t.io;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "old", .data =
        \\{"active":"a","keys":[{"id":"a","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });
    try tmp.dir.writeFile(io, .{ .sub_path = "new", .data =
        \\{"active":"b","keys":[{"id":"b","key":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}]}
    });
    const old_path = try tmp.dir.realPathFileAlloc(io, "old", a);
    defer a.free(old_path);
    const next_path = try tmp.dir.realPathFileAlloc(io, "new", a);
    defer a.free(next_path);
    const snapshots = try std.fs.path.join(a, &.{ std.fs.path.dirname(old_path).?, "snapshots" });
    defer a.free(snapshots);
    const old: Config = .{ .owner = "antfly/data-raft/wal/v1/01000000000000000000000000000000/7/3", .keyring_path = old_path };
    const next: Config = .{ .owner = old.owner, .keyring_path = next_path };
    const receipt = try store.writeBytes(a, io, snapshots, 72, 4, "committed data", old);
    const reference: [32]u8 = @splat(7);
    var target = try store.RetentionTarget.init(a, io, snapshots, reference);
    defer target.deinit();
    try target.pinWithKeyring(snapshots, receipt, .automatic, old);
    var retained = try target.finish(a);
    defer retained.deinit(a);
    var reader = try store.openRetainedWithKeyring(a, io, snapshots, reference, receipt.identity, old);
    defer reader.deinit();
    const input: rotation.Input = .{ .path = target.path, .owner = old.owner, .keyring = old_path, .replacement = next_path, .index = 72, .term = 4, .max_bytes = 1 << 20 };

    // Substitute a different producer's file between the last write and
    // publication. Both canceled cleanup and normal admission must leave it.
    const Fault = struct {
        threadlocal var dir: std.Io.Dir = undefined;
        threadlocal var stage: [96]u8 = undefined;
        threadlocal var len: usize = 0;
        threadlocal var cancel: bool = false;

        fn sync(userdata: ?*anyopaque, file: File) File.SyncError!void {
            const base = std.testing.io;
            try base.vtable.fileSync(userdata, file);
            if (len != 0) return;
            var entries = dir.iterate();
            while (entries.next(base) catch return error.InputOutput) |entry| {
                if (!std.mem.startsWith(u8, entry.name, "state-72-4.snap.tmp-")) continue;
                if (entry.name.len > stage.len) return error.InputOutput;
                len = entry.name.len;
                @memcpy(stage[0..len], entry.name);
                dir.rename(stage[0..len], dir, "interrupted", base) catch return error.InputOutput;
                dir.writeFile(base, .{ .sub_path = stage[0..len], .data = "other attempt" }) catch return error.InputOutput;
                if (cancel) return error.Canceled;
                return;
            }
        }
    };
    Fault.dir = try tmp.dir.openDir(io, "snapshots", .{ .iterate = true });
    defer Fault.dir.close(io);
    var vtable = io.vtable.*;
    vtable.fileSync = Fault.sync;
    const fault_io: std.Io = .{ .userdata = io.userdata, .vtable = &vtable };
    const Route = enum { publish, copy, rewrap_retained };
    for ([_]Route{ .publish, .copy, .rewrap_retained }) |route| {
        for ([_]bool{ true, false }) |cancel| {
            Fault.len = 0;
            Fault.cancel = cancel;
            const expected: anyerror = if (cancel) error.Canceled else error.SourceFileChanged;
            switch (route) {
                .publish => try t.expectError(expected, store.writeBytes(a, fault_io, snapshots, 72, 4, "committed data", old)),
                .copy => {
                    var copied = try store.RetentionTarget.init(a, fault_io, snapshots, @splat(8));
                    defer copied.deinit();
                    try copied.pinWithKeyring(snapshots, receipt, .copy, old);
                    try t.expectError(expected, copied.finish(a));
                    try t.expectError(error.FileNotFound, std.Io.Dir.cwd().access(io, copied.path, .{}));
                },
                .rewrap_retained => try t.expectError(expected, rotation.run(a, fault_io, input)),
            }
            try t.expect(Fault.len != 0);
            const name = Fault.stage[0..Fault.len];
            const other = try Fault.dir.readFileAlloc(io, name, a, .limited(64));
            defer a.free(other);
            try t.expectEqualStrings("other attempt", other);
            try Fault.dir.deleteFile(io, name);
            try Fault.dir.deleteFile(io, "interrupted");
        }
    }

    for ([_]bool{ true, false }) |changed| {
        const json = try rotation.run(a, io, input);
        defer a.free(json);
        const parsed = try std.json.parseFromSlice(std.json.Value, a, json, .{});
        defer parsed.deinit();
        try t.expectEqual(changed, parsed.value.object.get("changed").?.bool);
        try t.expectEqualStrings("b", parsed.value.object.get("key_dependency").?.object.get("key_reference").?.string);
    }
    try t.expectEqualDeep(receipt, try store.validateReceipt(a, io, snapshots, 72, 4, old));
    // A reader may finish on its original generation. A publisher must
    // not claim the retained name still selects that generation.
    try t.expectError(error.SourceFileChanged, target.finish(a));
    var current = try store.openRetainedWithKeyring(a, io, snapshots, reference, receipt.identity, next);
    defer current.deinit();
    var original = try reader.read(a);
    defer original.deinit(a);
    var selected = try current.read(a);
    defer selected.deinit(a);
    try t.expectEqual(receipt.digest, original.digest);
    try t.expectEqual(receipt.digest, selected.digest);
    try t.expectEqualStrings("a", (try reader.dependency()).?.key_reference);
    try t.expectEqualStrings("b", (try current.dependency()).?.key_reference);
}
