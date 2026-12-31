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

//! Streaming outer envelope for immutable backups. The caller must send
//! decrypted bytes only to private staging until open() verifies the terminal
//! frame and physical EOF. Rewrapping replaces the key envelope without
//! changing the immutable stream identity or the encrypted frames.
const std = @import("std");
const record = @import("../common/secret_record.zig");
const Gcm = std.crypto.aead.aes_gcm.Aes256Gcm;
const Hkdf = std.crypto.kdf.hkdf.Hkdf(std.crypto.auth.hmac.sha2.HmacSha384);
const tag_length = Gcm.tag_length;
const Allocator = std.mem.Allocator;
const CancellationToken = @import("antfly_cancellation").CancellationToken;

pub const magic = "ANTFLYE\n";
pub const cipher_prefix_bytes = magic.len + 2;
const prefix_length = cipher_prefix_bytes + 16;
pub const Cipher = enum(u16) {
    aes256_gcm = 2,

    pub fn name(cipher: Cipher) []const u8 {
        return switch (cipher) {
            .aes256_gcm => "aes256-gcm",
        };
    }

    pub fn parse(value: []const u8) !Cipher {
        for (std.enums.values(Cipher)) |cipher| {
            if (std.mem.eql(u8, value, cipher.name())) return cipher;
        }
        return error.UnsupportedBackupEncryption;
    }
};

const default_cipher: Cipher = .aes256_gcm;
const frames_per_gcm_key = 4096;
const chunk_bytes = 256 * 1024;
const max_key_envelope = KeyEnvelope.maxEncodedBytes(.{});
pub const max_manifest_bytes = @import("../api/backups.zig").max_backup_manifest_bytes;
const Prefix = [prefix_length]u8;

fn selectWriteCipher(requested: ?Cipher, policy: ?[]const u8) !Cipher {
    const value = policy orelse return requested orelse default_cipher;
    const required = Cipher.parse(value) catch return error.InvalidBackupWriteCipherPolicy;
    if (requested) |cipher| if (cipher != required) return error.BackupWriteCipherPolicyMismatch;
    return required;
}

fn writeCipher(requested: ?Cipher) !Cipher {
    return selectWriteCipher(requested, @import("antfly_platform").env.getenvSlice("ANTFLY_BACKUP_WRITE_CIPHER"));
}

pub fn requiredWriteCipher() !Cipher {
    return try writeCipher(null);
}

/// Read only the declared suite. Callers must bind these bytes to their
/// authenticated archive or to a previously verified ciphertext digest.
pub fn declaredCipher(prefix: []const u8) !Cipher {
    if (prefix.len < cipher_prefix_bytes or !std.mem.eql(u8, prefix[0..magic.len], magic)) return error.InvalidEncryptedBackup;
    return std.enums.fromInt(Cipher, std.mem.readInt(u16, prefix[magic.len..][0..2], .little)) orelse error.UnsupportedBackupEncryption;
}

test "encrypted backup stream write policy selects the enrolled cipher and rejects stale writers" {
    try std.testing.expectEqual(Cipher.aes256_gcm, try selectWriteCipher(null, null));
    try std.testing.expectEqual(Cipher.aes256_gcm, try selectWriteCipher(.aes256_gcm, null));
    try std.testing.expectEqual(Cipher.aes256_gcm, try selectWriteCipher(null, "aes256-gcm"));
    try std.testing.expectError(error.InvalidBackupWriteCipherPolicy, selectWriteCipher(null, ""));
    try std.testing.expectError(error.InvalidBackupWriteCipherPolicy, selectWriteCipher(.aes256_gcm, "AES"));
}

test "encrypted backup stream cipher prefix identifies the declared archive suite" {
    var prefix: [cipher_prefix_bytes]u8 = undefined;
    @memcpy(prefix[0..magic.len], magic);
    for (std.enums.values(Cipher)) |cipher| {
        std.mem.writeInt(u16, prefix[magic.len..][0..2], @backingInt(cipher), .little);
        try std.testing.expectEqual(cipher, try declaredCipher(&prefix));
    }
    try std.testing.expectError(error.InvalidEncryptedBackup, declaredCipher(prefix[0 .. prefix.len - 1]));
    std.mem.writeInt(u16, prefix[magic.len..][0..2], 0xffff, .little);
    try std.testing.expectError(error.UnsupportedBackupEncryption, declaredCipher(&prefix));
}

pub fn keyIdentity(id: []const u8) record.Identity {
    return .{ .scope = "antfly/backup-stream-key/v1", .key = id, .revision = 1 };
}

fn frameNonce(index: u64) [Gcm.nonce_length]u8 {
    var bytes: [Gcm.nonce_length]u8 = @splat(0);
    std.mem.writeInt(u64, bytes[4..], index, .little);
    return bytes;
}

fn gcmKey(key: record.DataKey, index: u64) record.DataKey {
    // A random stream key feeds independent 4096-frame epochs, bounding GCM
    // usage per derived key even for large archives. The absolute frame index
    // in the 96-bit nonce also binds the frame's position during sparse reads.
    const label = "antfly/backup-stream/aes256-gcm/v2";
    var info: [label.len + 8]u8 = undefined;
    @memcpy(info[0..label.len], label);
    std.mem.writeInt(u64, info[label.len..], index / frames_per_gcm_key, .little);
    var prk = Hkdf.extract(label, &key);
    defer std.crypto.secureZero(u8, &prk);
    var derived: record.DataKey = undefined;
    Hkdf.expand(&derived, &info, prk);
    return derived;
}

/// A stream owner retains only the derived key for the current epoch.
/// Positional readers can revisit an earlier epoch after replacing the key.
const GcmEpoch = struct {
    number: ?u64 = null,
    key: record.DataKey = @splat(0),

    fn keyFor(self: *GcmEpoch, stream_key: record.DataKey, index: u64) *const record.DataKey {
        const number = index / frames_per_gcm_key;
        if (self.number != number) {
            self.clear();
            self.key = gcmKey(stream_key, index);
            self.number = number;
        }
        return &self.key;
    }

    fn clear(self: *GcmEpoch) void {
        std.crypto.secureZero(u8, &self.key);
        self.number = null;
    }
};

fn encryptFrame(cipher: Cipher, epoch: *GcmEpoch, output: []u8, tag: *[tag_length]u8, message: []const u8, prefix: *const Prefix, index: u64, key: record.DataKey) void {
    switch (cipher) {
        .aes256_gcm => Gcm.encrypt(output, tag, message, prefix, frameNonce(index), epoch.keyFor(key, index).*),
    }
}

fn decryptFrame(header: *const Header, epoch: *GcmEpoch, bytes: []u8, tag: [tag_length]u8, index: u64) !void {
    const key = header.key.bytes[0..@sizeOf(record.DataKey)].*;
    const result = switch (header.cipher) {
        .aes256_gcm => Gcm.decrypt(bytes, bytes, tag, &header.prefix, frameNonce(index), epoch.keyFor(key, index).*),
    };
    result catch return error.InvalidEncryptedBackup;
}

fn writeKeyEnvelope(out: *std.Io.Writer, envelope: []const u8) !void {
    var size: [4]u8 = undefined;
    std.mem.writeInt(u32, &size, @intCast(envelope.len), .little);
    try out.writeAll(&size);
    try out.writeAll(envelope);
}

const KeyEnvelope = record.KeyEnvelope(@sizeOf(record.DataKey), error.InvalidEncryptedBackup);

fn readKeyEnvelope(alloc: Allocator, input: *std.Io.Reader) ![]u8 {
    const size = try input.takeInt(u32, .little);
    if (size < record.header_bytes or size > max_key_envelope) return error.InvalidEncryptedBackup;
    const envelope = try alloc.alloc(u8, size);
    errdefer alloc.free(envelope);
    try input.readSliceAll(envelope);
    return envelope;
}

/// A coordinator can receive a portable shard without its wrapping key.
/// These declarations belong to the transferred ciphertext only. They
/// cannot issue a key registration or prove that the archive is recoverable.
pub const TransferClaim = struct {
    stream_id: [32]u8,
    claimed_key_id: []u8,
    envelope_cipher: record.Cipher,
    payload_cipher: Cipher,

    pub fn read(alloc: Allocator, input: *std.Io.Reader) !TransferClaim {
        var prefix: Prefix = undefined;
        try input.readSliceAll(&prefix);
        const cipher = try declaredCipher(&prefix);
        const envelope = try readKeyEnvelope(alloc, input);
        defer alloc.free(envelope);
        const view = try record.decode(envelope);
        const id = std.fmt.bytesToHex(prefix[cipher_prefix_bytes..].*, .lower);
        if (view.cipher != .aes256_gcm or view.ciphertext.len != @sizeOf(record.DataKey) or
            !view.identity.eql(keyIdentity(&id))) return error.InvalidEncryptedBackup;
        return .{
            .stream_id = id,
            .claimed_key_id = try alloc.dupe(u8, view.key_id),
            .envelope_cipher = view.cipher,
            .payload_cipher = cipher,
        };
    }

    pub fn deinit(self: *TransferClaim, alloc: Allocator) void {
        alloc.free(self.claimed_key_id);
        self.* = undefined;
    }

    pub fn requireAuthenticated(self: *const TransferClaim, dependency: record.KeyDependency, cipher: Cipher) !void {
        if (self.payload_cipher != cipher or self.envelope_cipher != dependency.cipher or
            !dependency.identity.eql(keyIdentity(&self.stream_id)) or
            !std.mem.eql(u8, self.claimed_key_id, dependency.key_id)) return error.BackupIntegrityFailure;
    }
};

const Header = struct {
    prefix: Prefix,
    registration: record.KeyDependency.Registration,
    cipher: Cipher,
    key: record.SecretBytes,

    fn deinit(self: *Header, alloc: Allocator) void {
        self.key.deinit(alloc);
        self.registration.deinit();
        self.* = undefined;
    }

    /// Capture the provider's authenticated identity before freeing the
    /// envelope. The registration alone does not certify payload completion.
    fn read(alloc: Allocator, provider: record.KeyProvider, input: *std.Io.Reader, expected: ?record.Identity) !Header {
        var prefix: Prefix = undefined;
        try input.readSliceAll(&prefix);
        const cipher = try declaredCipher(&prefix);
        const envelope = try readKeyEnvelope(alloc, input);
        defer alloc.free(envelope);
        const id = std.fmt.bytesToHex(prefix[cipher_prefix_bytes..].*, .lower);
        const owner: KeyEnvelope = .{ .provider = provider, .identity = expected orelse keyIdentity(&id) };
        var key: record.SecretBytes = .{ .bytes = try alloc.alloc(u8, @sizeOf(record.DataKey)) };
        errdefer key.deinit(alloc);
        const dependency = try owner.unlock(envelope, key.bytes[0..@sizeOf(record.DataKey)]);
        return .{ .prefix = prefix, .cipher = cipher, .registration = try dependency.register(alloc), .key = key };
    }
};

/// Each frame stores a u32 little-endian ciphertext length and an AEAD tag
/// followed by ciphertext. The zero-length authenticated frame terminates the
/// stream, including empty archives. The bound on a frame is independent of
/// archive size. AEAD authenticates ciphertext length as well as contents.
pub const Sealer = struct {
    interface: std.Io.Writer,
    output: *std.Io.Writer,
    registration: record.KeyDependency.Registration,
    prefix: Prefix,
    cipher: Cipher,
    key: record.DataKey,
    epoch: GcmEpoch = .{},
    next_frame: u64 = 1,
    framed_bytes: u64 = 0,
    closed: bool = false,
    failure: ?anyerror = null,
    const Frames = @import("authenticated_stream.zig").FrameWriter(Sealer, .terminated, writeFrame);

    pub fn init(alloc: Allocator, io: std.Io, provider: record.KeyProvider, manifest: []const u8, out: *std.Io.Writer) !Sealer {
        return initScoped(alloc, io, provider, null, manifest, out);
    }

    pub fn initWithCipher(alloc: Allocator, io: std.Io, provider: record.KeyProvider, cipher: ?Cipher, manifest: []const u8, out: *std.Io.Writer) !Sealer {
        return initWithOptions(alloc, io, provider, null, cipher, .{ .borrowed = manifest }, out);
    }

    /// An application can bind the per-stream key to an independently trusted
    /// storage identity. Reading then requires the identical scoped identity.
    pub fn initScoped(alloc: Allocator, io: std.Io, provider: record.KeyProvider, expected: ?record.Identity, manifest: []const u8, out: *std.Io.Writer) !Sealer {
        return initWithOptions(alloc, io, provider, expected, null, .{ .borrowed = manifest }, out);
    }

    const Manifest = union(enum) {
        borrowed: []const u8,
        rekey: []u8,
    };

    fn initWithOptions(alloc: Allocator, io: std.Io, provider: record.KeyProvider, expected: ?record.Identity, requested: ?Cipher, source: Manifest, out: *std.Io.Writer) !Sealer {
        const manifest: []const u8 = switch (source) {
            .borrowed => |bytes| bytes,
            .rekey => |bytes| bytes,
        };
        const cipher = try writeCipher(requested);
        if (manifest.len > max_manifest_bytes) return error.BackupManifestTooLarge;
        var prefix: Prefix = undefined;
        @memcpy(prefix[0..magic.len], magic);
        std.mem.writeInt(u16, prefix[magic.len..][0..2], @backingInt(cipher), .little);
        try io.randomSecure(prefix[magic.len + 2 ..]);
        var key: record.DataKey = undefined;
        defer std.crypto.secureZero(u8, &key);
        try io.randomSecure(&key);
        const id = std.fmt.bytesToHex(prefix[magic.len + 2 ..].*, .lower);
        const envelope: KeyEnvelope = .{ .provider = provider, .identity = expected orelse keyIdentity(&id) };
        const wrapped = try envelope.wrapTracked(alloc, io, &key);
        defer alloc.free(wrapped.encoded);
        // Rotation must prove the replacement can recover the exact data
        // key. Initial exports can run under a separate wrap-only writer.
        if (source == .rekey) try envelope.verifyIssued(wrapped, &key);
        var registration = try wrapped.dependency.register(alloc);
        errdefer registration.deinit();
        const buffer = try alloc.alloc(u8, chunk_bytes);
        errdefer alloc.free(buffer);
        try out.writeAll(&prefix);
        try writeKeyEnvelope(out, wrapped.encoded);
        // Frame zero carries the companion manifest, including its absence. It
        // shares the archive identity and never appears beside the ciphertext.
        var first: [4 + tag_length]u8 = undefined;
        // Reseal a private companion in place. The payload buffer is
        // still idle and can hold ciphertext for small borrowed inputs.
        const encrypted_manifest = switch (source) {
            .rekey => |bytes| bytes,
            .borrowed => if (manifest.len <= buffer.len) buffer[0..manifest.len] else try alloc.alloc(u8, manifest.len),
        };
        defer if (source == .borrowed and manifest.len > buffer.len) alloc.free(encrypted_manifest);
        std.mem.writeInt(u32, first[0..4], @intCast(manifest.len), .little);
        var manifest_epoch: GcmEpoch = .{};
        defer manifest_epoch.clear();
        encryptFrame(cipher, &manifest_epoch, encrypted_manifest, first[4..], manifest, &prefix, 0, key);
        try out.writeAll(&first);
        try out.writeAll(encrypted_manifest);
        return .{ .interface = .{ .buffer = buffer, .vtable = &Frames.vtable }, .output = out, .registration = registration, .prefix = prefix, .cipher = cipher, .key = key };
    }

    pub fn deinit(self: *Sealer, alloc: Allocator) void {
        std.crypto.secureZero(u8, &self.key);
        self.registration.deinit();
        self.epoch.clear();
        std.crypto.secureZero(u8, self.interface.buffer);
        alloc.free(self.interface.buffer);
        self.* = undefined;
    }

    fn writeFrame(self: *Sealer) std.Io.Writer.Error!void {
        const bytes = self.interface.buffer[0..self.interface.end];
        self.framed_bytes = std.math.add(u64, self.framed_bytes, bytes.len) catch return error.WriteFailed;
        var frame: [4 + tag_length]u8 = undefined;
        std.mem.writeInt(u32, frame[0..4], @intCast(bytes.len), .little);
        const index = self.next_frame;
        self.next_frame = std.math.add(u64, index, 1) catch return error.WriteFailed;
        encryptFrame(self.cipher, &self.epoch, bytes, frame[4..], bytes, &self.prefix, index, self.key);
        try self.output.writeAll(&frame);
        try self.output.writeAll(bytes);
    }

    pub fn finish(self: *Sealer) !void {
        try Frames.finish(self);
    }

    /// The registration follows the writer. A publisher that retains the
    /// artifact beyond deinit must take its own copy before linking it.
    pub fn completedDependency(self: *const Sealer) !record.KeyDependency {
        if (!self.closed or self.failure != null or self.interface.end != 0) return error.InvalidEncryptedBackup;
        return self.registration.value;
    }

    pub fn plaintextSize(self: *const Sealer) u64 {
        return self.framed_bytes + self.interface.end;
    }
};

pub fn seal(alloc: Allocator, io: std.Io, provider: record.KeyProvider, manifest: []const u8, input: *std.Io.Reader, out: *std.Io.Writer) !record.KeyDependency.Registration {
    return sealWithCipher(alloc, io, provider, null, manifest, input, out);
}

/// File publishers retain the returned dependency until publication or
/// abandonment. It describes the exact envelope issued for this stream.
pub fn sealWithCipher(alloc: Allocator, io: std.Io, provider: record.KeyProvider, cipher: ?Cipher, manifest: []const u8, input: *std.Io.Reader, out: *std.Io.Writer) !record.KeyDependency.Registration {
    return sealWithCipherControlled(alloc, io, provider, cipher, manifest, input, out, .none);
}

pub fn sealWithCipherControlled(alloc: Allocator, io: std.Io, provider: record.KeyProvider, cipher: ?Cipher, manifest: []const u8, input: *std.Io.Reader, out: *std.Io.Writer, cancellation: CancellationToken) !record.KeyDependency.Registration {
    try cancellation.check();
    var sealer = try Sealer.initWithCipher(alloc, io, provider, cipher, manifest, out);
    defer sealer.deinit(alloc);
    // Preserve the reader's direct streaming path. Bound work between
    // checkpoints even for memory-mapped inputs or very large buffers.
    while (true) {
        try cancellation.check();
        _ = input.stream(&sealer.interface, .limited(chunk_bytes)) catch |err| switch (err) {
            error.EndOfStream => break,
            else => return err,
        };
    }
    try cancellation.check();
    try sealer.finish();
    return (try sealer.completedDependency()).register(alloc);
}

pub fn open(alloc: Allocator, provider: record.KeyProvider, input: *std.Io.Reader, staging: *std.Io.Writer, max_plaintext_bytes: u64) !record.SecretBytes {
    var header = try Header.read(alloc, provider, input, null);
    defer header.deinit(alloc);
    var manifest = try readManifest(alloc, &header, input, null, max_plaintext_bytes);
    errdefer manifest.deinit(alloc);
    _ = try transferFrames(alloc, &header, input, .{ .open = staging }, max_plaintext_bytes - manifest.bytes.len, .none);
    return manifest;
}

/// Rewrap the stream key and retain the source frame bytes verbatim. The
/// caller publishes the new file only after the entire source authenticates.
pub fn rewrap(alloc: Allocator, io: std.Io, old: record.KeyProvider, new: record.KeyProvider, input: *std.Io.Reader, staged: *std.Io.Writer, max_plaintext_bytes: u64) !record.KeyDependency.Registration {
    return rewrapControlled(alloc, io, old, new, input, staged, max_plaintext_bytes, .none);
}

pub fn rewrapControlled(alloc: Allocator, io: std.Io, old: record.KeyProvider, new: record.KeyProvider, input: *std.Io.Reader, staged: *std.Io.Writer, max_plaintext_bytes: u64, cancellation: CancellationToken) !record.KeyDependency.Registration {
    try cancellation.check();
    var header = try Header.read(alloc, old, input, null);
    defer header.deinit(alloc);
    try cancellation.check();
    _ = try writeCipher(header.cipher);
    const envelope: KeyEnvelope = .{ .provider = new, .identity = header.registration.value.identity };
    const key = header.key.bytes[0..@sizeOf(record.DataKey)];
    const wrapped = try envelope.wrapTracked(alloc, io, key);
    defer alloc.free(wrapped.encoded);
    try cancellation.check();
    try envelope.verifyIssued(wrapped, key);
    try cancellation.check();
    try staged.writeAll(&header.prefix);
    try writeKeyEnvelope(staged, wrapped.encoded);
    const manifest_len = blk: {
        var manifest = try readManifest(alloc, &header, input, staged, max_plaintext_bytes);
        defer manifest.deinit(alloc);
        break :blk manifest.bytes.len;
    };
    _ = try transferFrames(alloc, &header, input, .{ .rewrap = staged }, max_plaintext_bytes - manifest_len, cancellation);
    try cancellation.check();
    return wrapped.dependency.register(alloc);
}

/// Replace a data key using the retained ciphertext as the sole source.
pub fn rekey(alloc: Allocator, io: std.Io, old: record.KeyProvider, new: record.KeyProvider, input: *std.Io.Reader, staged: *std.Io.Writer, max_plaintext_bytes: u64) !record.KeyDependency.Registration {
    return rekeyWithCipher(alloc, io, old, new, input, staged, max_plaintext_bytes, null);
}

pub fn rekeyWithCipher(alloc: Allocator, io: std.Io, old: record.KeyProvider, new: record.KeyProvider, input: *std.Io.Reader, staged: *std.Io.Writer, max_plaintext_bytes: u64, cipher: ?Cipher) !record.KeyDependency.Registration {
    return rekeyWithCipherControlled(alloc, io, old, new, input, staged, max_plaintext_bytes, cipher, .none);
}

pub fn rekeyWithCipherControlled(alloc: Allocator, io: std.Io, old: record.KeyProvider, new: record.KeyProvider, input: *std.Io.Reader, staged: *std.Io.Writer, max_plaintext_bytes: u64, cipher: ?Cipher, cancellation: CancellationToken) !record.KeyDependency.Registration {
    try cancellation.check();
    var header = try Header.read(alloc, old, input, null);
    defer header.deinit(alloc);
    var remaining = max_plaintext_bytes;
    var destination = blk: {
        var manifest = try readManifest(alloc, &header, input, null, max_plaintext_bytes);
        defer manifest.deinit(alloc);
        try cancellation.check();
        remaining -= manifest.bytes.len;
        break :blk try Sealer.initWithOptions(alloc, io, new, null, cipher orelse header.cipher, .{ .rekey = manifest.bytes }, staged);
    };
    defer destination.deinit(alloc);
    _ = try transferFrames(alloc, &header, input, .{ .rekey = &destination }, remaining, cancellation);
    try cancellation.check();
    try destination.finish();
    return (try destination.completedDependency()).register(alloc);
}

const embedded_prefix = "ANTFLYDBAFB\x00";
pub const embedded_magic = embedded_prefix ++ "\x01";
pub const managed_embedded_magic = embedded_prefix ++ "\x02";

pub const PayloadFormat = enum {
    other,
    embedded,
    managed_embedded,
    unknown_embedded,
};

const PayloadPrefix = struct {
    bytes: [embedded_magic.len]u8 = undefined,
    len: usize = 0,

    fn capture(self: *PayloadPrefix, frame: []const u8) void {
        const count = @min(frame.len, self.bytes.len - self.len);
        @memcpy(self.bytes[self.len..][0..count], frame[0..count]);
        self.len += count;
    }

    fn format(self: *const PayloadPrefix) PayloadFormat {
        const bytes = self.bytes[0..self.len];
        if (std.mem.eql(u8, bytes, embedded_magic)) return .embedded;
        if (std.mem.eql(u8, bytes, managed_embedded_magic)) return .managed_embedded;
        if (std.mem.startsWith(u8, bytes, embedded_prefix)) return .unknown_embedded;
        return .other;
    }
};

pub const Verification = struct {
    stream_id: [32]u8,
    registration: record.KeyDependency.Registration,
    envelope_cipher: record.Cipher,
    cipher: Cipher,
    wrapping_key_id: []const u8,
    manifest_bytes: u64,
    payload_bytes: u64,
    payload_format: PayloadFormat,

    fn fromVerified(alloc: Allocator, header: *const Header, manifest_len: usize, payload_bytes: u64, payload_format: PayloadFormat) !Verification {
        const registration = try header.registration.value.register(alloc);
        return .{
            .stream_id = std.fmt.bytesToHex(header.prefix[magic.len + 2 ..].*, .lower),
            .cipher = header.cipher,
            .registration = registration,
            .envelope_cipher = registration.value.cipher,
            .wrapping_key_id = registration.value.key_id,
            .manifest_bytes = manifest_len,
            .payload_bytes = payload_bytes,
            .payload_format = payload_format,
        };
    }

    /// Scoped streams have a random stream ID as well as the independently
    /// declared member. Never project that ID as a different storage owner.
    pub fn verifiedFor(self: *const Verification, expected: record.Identity) !record.KeyDependency {
        const actual = self.registration.value;
        if (!actual.identity.eql(expected) or actual.cipher != self.envelope_cipher or
            !std.mem.eql(u8, actual.key_id, self.wrapping_key_id))
            return error.InvalidEncryptedBackup;
        return actual;
    }

    pub fn deinit(self: Verification, _: Allocator) void {
        var registration = self.registration;
        registration.deinit();
    }
};

/// Return the recovery key reference only after the last frame and EOF verify.
pub fn verify(alloc: Allocator, provider: record.KeyProvider, input: *std.Io.Reader, max_plaintext_bytes: u64) !Verification {
    return verifyScoped(alloc, provider, input, null, max_plaintext_bytes);
}

pub fn verifyScoped(alloc: Allocator, provider: record.KeyProvider, input: *std.Io.Reader, expected: ?record.Identity, max_plaintext_bytes: u64) !Verification {
    var header = try Header.read(alloc, provider, input, expected);
    defer header.deinit(alloc);
    const manifest_len = blk: {
        var manifest = try readManifest(alloc, &header, input, null, max_plaintext_bytes);
        defer manifest.deinit(alloc);
        break :blk manifest.bytes.len;
    };
    var prefix: PayloadPrefix = .{};
    defer std.crypto.secureZero(u8, &prefix.bytes);
    const payload_bytes = try transferFrames(alloc, &header, input, .{ .inspect = &prefix }, max_plaintext_bytes - manifest_len, .none);
    return Verification.fromVerified(alloc, &header, manifest_len, payload_bytes, prefix.format());
}

const Output = union(enum) {
    verify,
    inspect: *PayloadPrefix,
    open: *std.Io.Writer,
    rewrap: *std.Io.Writer,
    rekey: *Sealer,

    fn retainFrame(self: Output, frame: []const u8, ciphertext: []const u8) !void {
        if (self == .rewrap) {
            try self.rewrap.writeAll(frame);
            try self.rewrap.writeAll(ciphertext);
        }
    }
};

fn readManifest(alloc: Allocator, header: *const Header, input: *std.Io.Reader, retain: ?*std.Io.Writer, max_plaintext_bytes: u64) !record.SecretBytes {
    var first: [4 + tag_length]u8 = undefined;
    try input.readSliceAll(&first);
    const manifest_len = std.mem.readInt(u32, first[0..4], .little);
    if (manifest_len > max_manifest_bytes) return error.BackupManifestTooLarge;
    if (manifest_len > max_plaintext_bytes) return error.BackupExpansionLimitExceeded;
    var manifest: record.SecretBytes = .{ .bytes = try alloc.alloc(u8, manifest_len) };
    errdefer manifest.deinit(alloc);
    try input.readSliceAll(manifest.bytes);
    if (retain) |writer| {
        try writer.writeAll(&first);
        try writer.writeAll(manifest.bytes);
    }
    var manifest_epoch: GcmEpoch = .{};
    defer manifest_epoch.clear();
    try decryptFrame(header, &manifest_epoch, manifest.bytes, first[4..].*, 0);
    return manifest;
}

/// A borrowed frame is valid until the next read. Only a null result proves
/// that both the authenticated terminator and the physical EOF were consumed.
pub const Opener = struct {
    input: *std.Io.Reader,
    header: Header,
    manifest: record.SecretBytes,
    buffer: []u8,
    frame: FrameCursor,
    initial_payload_budget: u64,
    epoch: GcmEpoch = .{},
    failure: ?anyerror = null,

    pub fn init(alloc: Allocator, provider: record.KeyProvider, input: *std.Io.Reader, max_plaintext_bytes: u64) !Opener {
        return initHeader(alloc, input, try Header.read(alloc, provider, input, null), max_plaintext_bytes);
    }

    pub fn initScoped(alloc: Allocator, provider: record.KeyProvider, input: *std.Io.Reader, expected: record.Identity, max_plaintext_bytes: u64) !Opener {
        return initHeader(alloc, input, try Header.read(alloc, provider, input, expected), max_plaintext_bytes);
    }

    fn initHeader(alloc: Allocator, input: *std.Io.Reader, owned_header: Header, max_plaintext_bytes: u64) !Opener {
        var header = owned_header;
        errdefer header.deinit(alloc);
        var manifest = try readManifest(alloc, &header, input, null, max_plaintext_bytes);
        errdefer manifest.deinit(alloc);
        return .{
            .input = input,
            .header = header,
            .manifest = manifest,
            .buffer = try alloc.alloc(u8, chunk_bytes),
            .frame = .{ .remaining = max_plaintext_bytes - manifest.bytes.len },
            .initial_payload_budget = max_plaintext_bytes - manifest.bytes.len,
        };
    }

    pub fn deinit(self: *Opener, alloc: Allocator) void {
        self.header.deinit(alloc);
        self.epoch.clear();
        self.manifest.deinit(alloc);
        std.crypto.secureZero(u8, self.buffer);
        alloc.free(self.buffer);
        self.* = undefined;
    }

    /// Stream a length-delimited scoped payload through a format validator.
    /// Only issue evidence after the validator consumes all plaintext and
    /// the authenticated terminator and physical EOF have been observed.
    fn verifyPayload(self: *Opener, alloc: Allocator, context: []const u8, validate: PayloadValidator) !Verification {
        if (self.manifest.bytes.len != 8 or self.frame.index != 1 or self.frame.ended) return error.InvalidEncryptedBackup;
        const length = std.mem.readInt(u64, self.manifest.bytes[0..8], .little);
        if (length == 0 or length > self.frame.remaining) return error.InvalidEncryptedBackup;
        var buffer: [8192]u8 = undefined;
        defer std.crypto.secureZero(u8, &buffer);
        var payload = PayloadReader{
            .opener = self,
            .remaining = length,
            .reader = .{ .vtable = &.{ .stream = PayloadReader.stream }, .buffer = &buffer, .seek = 0, .end = 0 },
        };
        validate(alloc, context, &payload.reader, @intCast(length)) catch |err| return self.failure orelse err;
        if (payload.reader.bufferedLen() != 0 or payload.remaining != 0 or payload.pending.len != 0 or try self.nextFrame() != null)
            return error.InvalidEncryptedBackup;
        return self.completedVerification(alloc);
    }

    /// Borrow the registered identity only after the authenticated
    /// terminator and physical EOF. Replays cannot complete the owner.
    pub fn completedDependency(self: *const Opener) !record.KeyDependency {
        if (!self.frame.ended or self.failure != null) return error.InvalidEncryptedBackup;
        return self.header.registration.value;
    }

    pub fn completedVerification(self: *const Opener, alloc: Allocator) !Verification {
        _ = try self.completedDependency();
        return Verification.fromVerified(alloc, &self.header, self.manifest.bytes.len, self.initial_payload_budget - self.frame.remaining, .other);
    }

    pub fn nextFrame(self: *Opener) !?[]const u8 {
        if (self.failure) |err| return err;
        return self.frame.next(&self.header, &self.epoch, self.input, self.buffer, .verify) catch |err| {
            self.failure = err;
            return err;
        };
    }

    /// Save the next frame boundary of a fixed, immutable input. A replay
    /// borrows both the original opener's key and this ciphertext. It must
    /// end before either is released. It cannot issue verification evidence
    /// or advance the forward reader, even when it sees a valid terminator.
    pub fn bufferedPosition(self: *const Opener) !BufferedPosition {
        if (self.failure) |err| return err;
        if (self.frame.ended) return error.InvalidEncryptedBackup;
        return .{ .owner = self, .tail = self.input.buffered(), .frame = self.frame };
    }

    pub const BufferedPosition = struct {
        owner: *const Opener,
        tail: []const u8,
        frame: FrameCursor,

        pub fn replay(self: BufferedPosition, alloc: Allocator) !Replay {
            if (self.owner.failure) |err| return err;
            return .{
                .owner = self.owner,
                .input = .fixed(self.tail),
                .frame = self.frame,
                .buffer = try alloc.alloc(u8, chunk_bytes),
            };
        }
    };

    pub const Replay = struct {
        owner: *const Opener,
        input: std.Io.Reader,
        frame: FrameCursor,
        buffer: []u8,
        epoch: GcmEpoch = .{},
        failure: ?anyerror = null,

        pub fn deinit(self: *Replay, alloc: Allocator) void {
            self.epoch.clear();
            std.crypto.secureZero(u8, self.buffer);
            alloc.free(self.buffer);
            self.* = undefined;
        }

        /// Reuse the frame buffer between passes. A failed read poisons the
        /// cursor. Rewinding must never hide an authentication failure.
        pub fn restart(self: *Replay, position: BufferedPosition) !void {
            if (self.failure) |err| return err;
            if (self.owner.failure) |err| return err;
            if (self.owner != position.owner) return error.InvalidEncryptedBackup;
            self.input = .fixed(position.tail);
            self.frame = position.frame;
        }

        pub fn nextFrame(self: *Replay) !?[]const u8 {
            if (self.failure) |err| return err;
            if (self.owner.failure) |err| return err;
            return self.frame.next(&self.owner.header, &self.epoch, &self.input, self.buffer, .verify) catch |err| {
                self.failure = err;
                return err;
            };
        }
    };
};

pub const PayloadValidator = *const fn (Allocator, []const u8, *std.Io.Reader, usize) anyerror!void;

pub fn verifyScopedPayload(alloc: Allocator, provider: record.KeyProvider, input: *std.Io.Reader, expected: record.Identity, max_plaintext_bytes: u64, context: []const u8, validate: PayloadValidator) !Verification {
    var opener = try Opener.initScoped(alloc, provider, input, expected, max_plaintext_bytes);
    defer opener.deinit(alloc);
    return opener.verifyPayload(alloc, context, validate);
}

const PayloadReader = struct {
    reader: std.Io.Reader,
    opener: *Opener,
    pending: []const u8 = &.{},
    remaining: u64,

    fn stream(reader: *std.Io.Reader, writer: *std.Io.Writer, limit: std.Io.Limit) std.Io.Reader.StreamError!usize {
        const self: *PayloadReader = @alignCast(@fieldParentPtr("reader", reader));
        if (limit == .nothing) return 0;
        if (self.pending.len == 0) {
            self.pending = (self.opener.nextFrame() catch return error.ReadFailed) orelse return error.EndOfStream;
            if (self.pending.len > self.remaining) return error.ReadFailed;
        }
        const n = try writer.write(limit.sliceConst(self.pending));
        self.pending = self.pending[n..];
        self.remaining -= n;
        return n;
    }
};

const FrameCursor = struct {
    remaining: u64,
    index: u64 = 1,
    ended: bool = false,

    fn next(self: *FrameCursor, header: *const Header, epoch: *GcmEpoch, input: *std.Io.Reader, buffer: []u8, output: Output) !?[]const u8 {
        if (self.ended) return null;
        var frame: [4 + tag_length]u8 = undefined;
        try input.readSliceAll(&frame);
        const n = std.mem.readInt(u32, frame[0..4], .little);
        if (n > buffer.len) return error.InvalidEncryptedBackup;
        if (n > self.remaining) return error.BackupExpansionLimitExceeded;
        // During rekey, decrypt into unused space in the new sealer.
        // Flush only authenticated predecessors. Do not advance the writer
        // for this frame until both its tag and the input bounds are valid.
        const bytes = if (output == .rekey) blk: {
            const writer = &output.rekey.interface;
            if (n > buffer.len - writer.end) try writer.flush();
            break :blk buffer[writer.end..][0..n];
        } else buffer[0..n];
        try input.readSliceAll(bytes);
        try output.retainFrame(&frame, bytes);
        try decryptFrame(header, epoch, bytes, frame[4..].*, self.index);
        if (n == 0) {
            var trailing: [1]u8 = undefined;
            if (try input.readSliceShort(&trailing) != 0) return error.InvalidEncryptedBackup;
            self.ended = true;
            return null;
        }
        self.remaining -= n;
        self.index = try std.math.add(u64, self.index, 1);
        return bytes;
    }
};

fn transferFrames(alloc: Allocator, header: *const Header, input: *std.Io.Reader, output: Output, max_payload_bytes: u64, cancellation: CancellationToken) !u64 {
    // A borrowed rekey buffer is wiped by Sealer.deinit on every exit.
    const buffer = if (output == .rekey) output.rekey.interface.buffer else try alloc.alloc(u8, chunk_bytes);
    defer if (output != .rekey) {
        std.crypto.secureZero(u8, buffer);
        alloc.free(buffer);
    };
    var cursor: FrameCursor = .{ .remaining = max_payload_bytes };
    var epoch: GcmEpoch = .{};
    defer epoch.clear();
    while (true) {
        try cancellation.check();
        const bytes = try cursor.next(header, &epoch, input, buffer, output) orelse break;
        switch (output) {
            .open => |writer| try writer.writeAll(bytes),
            .rekey => |destination| destination.interface.end += bytes.len,
            .inspect => |prefix| prefix.capture(bytes),
            else => {},
        }
    }
    return max_payload_bytes - cursor.remaining;
}

/// Positional plaintext view over an authenticated, borrowed ciphertext file.
/// AFB2 reads its trailer before its objects and AFB1 can require additional
/// passes. Pin the complete stream once, then authenticate each cache refill
/// against that pass. Group short frames by wire size to bound index growth.
pub const IndexedFile = struct {
    pub const CachePolicy = enum { sparse, retain_small_body };
    pub const CiphertextIdentity = struct { size_bytes: u64, sha256: [32]u8 };
    const ScanOptions = struct {
        cache: CachePolicy = .sparse,
        digest_without_manifest: bool = true,
        expected_ciphertext: ?CiphertextIdentity = null,
        capture_ciphertext: bool = false,
    };
    const resident_limit = 2 * 1024 * 1024;
    const Sha256 = std.crypto.hash.sha2.Sha256;
    const Group = struct {
        wire: u64,
        logical: u64,
        ordinal: u64,
        len: u32,
        digest: [32]u8,
    };

    alloc: Allocator,
    io: std.Io,
    file: std.Io.File,
    initial_stat: std.Io.File.Stat,
    owns_lock: bool = false,
    import_cancellation: CancellationToken = .none,
    binding: ?@import("../common/backup_generation.zig").Binding = null,
    header: Header,
    manifest: record.SecretBytes,
    size: u64 = 0,
    sha256: ?[32]u8 = null,
    ciphertext_identity: ?CiphertextIdentity = null,
    groups: std.ArrayList(Group) = .empty,
    cache: []u8 = &.{},
    cached_group: ?usize = null,
    epoch: GcmEpoch = .{},
    resident: ?record.SecretBytes = null,

    pub fn init(alloc: Allocator, io: std.Io, file: std.Io.File, provider: record.KeyProvider, max_wire: u64, max_plain: u64) !IndexedFile {
        return initLocked(alloc, io, file, provider, max_wire, max_plain, .none, .{});
    }

    /// Restore uses the full-body SHA-256 only to validate a companion
    /// manifest. Without a companion, frame authentication, the terminal
    /// marker and the sparse reread pins still cover the entire stream.
    /// The caller retains the cancellation owner through deinit, including
    /// authenticated rereads of groups that did not fit in the resident cache.
    pub fn initForPortableImport(alloc: Allocator, io: std.Io, file: std.Io.File, provider: record.KeyProvider, max_wire: u64, max_plain: u64, expected: ?CiphertextIdentity, cancellation: CancellationToken) !IndexedFile {
        return initLocked(alloc, io, file, provider, max_wire, max_plain, cancellation, .{
            .cache = .retain_small_body,
            .digest_without_manifest = false,
            .expected_ciphertext = expected,
        });
    }

    fn initLocked(alloc: Allocator, io: std.Io, file: std.Io.File, provider: record.KeyProvider, max_wire: u64, max_plain: u64, cancellation: CancellationToken, options: ScanOptions) !IndexedFile {
        try cancellation.check();
        if (!try file.tryLock(io, .shared)) return error.WriterLocked;
        errdefer file.unlock(io);
        var result = try scan(alloc, io, file, provider, max_wire, max_plain, cancellation, options);
        result.owns_lock = true;
        result.import_cancellation = cancellation;
        return result;
    }

    /// The caller keeps the shared descriptor lock through deinit.
    pub fn initUnderSharedLock(alloc: Allocator, io: std.Io, file: std.Io.File, provider: record.KeyProvider, max_wire: u64, max_plain: u64, cancellation: @import("antfly_cancellation").CancellationToken, expected: ?CiphertextIdentity) !IndexedFile {
        // Restore also needs the plaintext digest for the staged manifest.
        return scan(alloc, io, file, provider, max_wire, max_plain, cancellation, .{ .cache = .sparse, .expected_ciphertext = expected });
    }

    /// Bind the authenticated index to a repository's exact ciphertext in
    /// the same pass that verifies the encrypted frames. The caller locks
    /// the descriptor through deinit.
    pub fn initVerifiedCiphertextUnderSharedLock(alloc: Allocator, io: std.Io, file: std.Io.File, provider: record.KeyProvider, expected: CiphertextIdentity, max_plain: u64, cancellation: @import("antfly_cancellation").CancellationToken) !IndexedFile {
        return scan(alloc, io, file, provider, expected.size_bytes, max_plain, cancellation, .{
            .digest_without_manifest = false,
            .expected_ciphertext = expected,
        });
    }

    /// The caller holds the shared lock until deinit. Offline inspection can
    /// retain the authenticated body when its remaining wire size fits the cap.
    pub fn initWithCachePolicy(alloc: Allocator, io: std.Io, file: std.Io.File, provider: record.KeyProvider, max_wire: u64, max_plain: u64, cancellation: @import("antfly_cancellation").CancellationToken, policy: CachePolicy) !IndexedFile {
        return scan(alloc, io, file, provider, max_wire, max_plain, cancellation, .{ .cache = policy });
    }

    /// Offline inspection binds key evidence to the exact ciphertext during
    /// the authenticated frame scan. The caller holds the shared file lock.
    pub fn initForKeyInspection(alloc: Allocator, io: std.Io, file: std.Io.File, provider: record.KeyProvider, max_wire: u64, max_plain: u64, cancellation: @import("antfly_cancellation").CancellationToken) !IndexedFile {
        return scan(alloc, io, file, provider, max_wire, max_plain, cancellation, .{
            .cache = .retain_small_body,
            .capture_ciphertext = true,
        });
    }

    fn scan(alloc: Allocator, io: std.Io, file: std.Io.File, provider: record.KeyProvider, max_wire: u64, max_plain: u64, cancellation: @import("antfly_cancellation").CancellationToken, options: ScanOptions) !IndexedFile {
        try cancellation.check();
        const stat = try file.stat(io);
        if (stat.kind != .file) return error.InvalidBackupRequest;
        if (options.expected_ciphertext) |expected| {
            if (stat.size != expected.size_bytes) return error.BackupArtifactIntegrityMismatch;
        }
        if (stat.size > max_wire) return error.BackupInputLimitExceeded;
        var io_buf: [32 * 1024]u8 = undefined;
        var reader = file.reader(io, &io_buf);
        var hash_buf: [64]u8 = undefined;
        var hashed = std.Io.Reader.Hashed(Sha256).init(&reader.interface, .init(.{}), &hash_buf);
        const input = if (options.expected_ciphertext != null or options.capture_ciphertext) &hashed.reader else &reader.interface;
        var header = try Header.read(alloc, provider, input, null);
        errdefer header.deinit(alloc);
        try cancellation.check();
        var manifest = try readManifest(alloc, &header, input, null, max_plain);
        errdefer manifest.deinit(alloc);
        const frame_buffer = try alloc.alloc(u8, chunk_bytes);
        var keep_frame = false;
        defer {
            std.crypto.secureZero(u8, frame_buffer);
            if (!keep_frame) alloc.free(frame_buffer);
        }
        var self: IndexedFile = .{
            .alloc = alloc,
            .io = io,
            .file = file,
            .initial_stat = stat,
            .header = header,
            .manifest = manifest,
        };
        errdefer {
            self.groups.deinit(alloc);
            if (self.resident) |*body| body.deinit(alloc);
        }
        var cursor: FrameCursor = .{ .remaining = max_plain - manifest.bytes.len };
        const remaining_wire = std.math.sub(u64, stat.size, reader.logicalPos() - hashed.reader.bufferedLen()) catch return error.SourceFileChanged;
        if (options.cache == .retain_small_body and remaining_wire <= resident_limit)
            self.resident = .{ .bytes = try alloc.alloc(u8, @intCast(@min(remaining_wire, cursor.remaining))) };
        var body_hash: ?Sha256 = if (options.digest_without_manifest or manifest.bytes.len != 0) Sha256.init(.{}) else null;
        var epoch: GcmEpoch = .{};
        defer epoch.clear();
        var max_group: usize = 0;
        while (!cursor.ended) {
            try cancellation.check();
            const start = reader.logicalPos() - hashed.reader.bufferedLen();
            const ordinal = cursor.index;
            var len: u32 = 0;
            var group_hash = Sha256.init(.{});
            while (try cursor.next(&self.header, &epoch, input, frame_buffer, .verify)) |frame| {
                if (self.resident) |body| {
                    const at: usize = @intCast(self.size + len);
                    if (frame.len > body.bytes.len - at) return error.SourceFileChanged;
                    @memcpy(body.bytes[at..][0..frame.len], frame);
                } else group_hash.update(frame);
                len += @intCast(frame.len);
                if (body_hash) |*hash| hash.update(frame);
                const position = reader.logicalPos() - hashed.reader.bufferedLen();
                if (position > stat.size) return error.SourceFileChanged;
                if (position - start >= chunk_bytes) break;
            }
            if (len != 0) {
                if (self.resident == null) try self.groups.append(alloc, .{
                    .wire = start,
                    .ordinal = ordinal,
                    .logical = self.size,
                    .len = len,
                    .digest = group_hash.finalResult(),
                });
                self.size += len;
                max_group = @max(max_group, len);
            }
        }
        if (reader.logicalPos() != stat.size) return error.SourceFileChanged;
        try cancellation.check();
        try self.checkUnchanged();
        if (options.expected_ciphertext) |expected| {
            if (!std.crypto.timing_safe.eql([32]u8, expected.sha256, hashed.hasher.finalResult()))
                return error.BackupArtifactIntegrityMismatch;
        }
        if (options.capture_ciphertext) self.ciphertext_identity = .{ .size_bytes = stat.size, .sha256 = hashed.hasher.finalResult() };
        if (body_hash) |*hash| self.sha256 = hash.finalResult();
        // Aligned archives need exactly one frame for a positional read.
        // Hand off the cleared scan buffer only after verifying EOF and all
        // pins. Short or coalesced groups still get their exact allocation.
        if (self.resident == null) {
            if (max_group == frame_buffer.len) {
                self.cache = frame_buffer;
                keep_frame = true;
            } else self.cache = try alloc.alloc(u8, max_group);
        }
        return self;
    }

    /// Every positional reader retains its envelope, including imports
    /// that do not request the additional full ciphertext digest.
    pub fn dependency(self: *const IndexedFile) record.KeyDependency {
        return self.header.registration.value;
    }

    pub fn payloadCipher(self: *const IndexedFile) Cipher {
        return self.header.cipher;
    }

    pub fn deinit(self: *IndexedFile) void {
        if (self.owns_lock) self.file.unlock(self.io);
        self.header.deinit(self.alloc);
        self.epoch.clear();
        self.manifest.deinit(self.alloc);
        if (self.resident) |*body| body.deinit(self.alloc);
        std.crypto.secureZero(u8, self.cache);
        self.alloc.free(self.cache);
        self.groups.deinit(self.alloc);
        self.* = undefined;
    }

    pub fn checkUnchanged(self: *const IndexedFile) !void {
        try self.import_cancellation.check();
        try self.checkDescriptor();
        if (self.binding) |*binding| try binding.check(self.io, self.initial_stat);
    }

    fn checkDescriptor(self: *const IndexedFile) !void {
        const stat = try self.file.stat(self.io);
        if (!@import("../common/backup_generation.zig").localArtifactStatsEqual(stat, self.initial_stat)) return error.SourceFileChanged;
    }

    fn loadGroup(self: *IndexedFile, idx: usize) !void {
        if (self.cached_group == idx) return;
        self.cached_group = null;
        errdefer std.crypto.secureZero(u8, self.cache);
        const group = self.groups.items[idx];
        var io_buf: [32 * 1024]u8 = undefined;
        var reader = self.file.reader(self.io, &io_buf);
        try reader.seekTo(group.wire);
        var cursor: FrameCursor = .{ .index = group.ordinal, .remaining = group.len };
        var hash = Sha256.init(.{});
        while (cursor.remaining > 0) {
            const at: usize = @intCast(group.len - cursor.remaining);
            const capacity: usize = @intCast(@min(cursor.remaining, chunk_bytes));
            const frame = (try cursor.next(&self.header, &self.epoch, &reader.interface, self.cache[at..][0..capacity], .verify)) orelse return error.SourceFileChanged;
            hash.update(frame);
        }
        if (!std.mem.eql(u8, &group.digest, &hash.finalResult())) return error.SourceFileChanged;
        self.cached_group = idx;
    }

    pub fn readAt(self: *IndexedFile, out: []u8, offset: u64) !usize {
        try self.import_cancellation.check();
        const n: usize = @intCast(@min(out.len, self.size -| offset));
        if (n == 0) return 0;
        if (self.resident) |body| {
            try self.checkDescriptor();
            @memcpy(out[0..n], body.bytes[@intCast(offset)..][0..n]);
            return n;
        }
        const groups = self.groups.items;
        var low: usize = 0;
        var high = groups.len;
        while (low + 1 < high) {
            const middle = low + (high - low) / 2;
            if (groups[middle].logical <= offset) low = middle else high = middle;
        }
        var written: usize = 0;
        while (written < n) : (low += 1) {
            if (written != 0) try self.import_cancellation.check();
            try self.loadGroup(low);
            const group = groups[low];
            const start: usize = @intCast(offset + written - group.logical);
            const count = @min(n - written, group.len - start);
            @memcpy(out[written..][0..count], self.cache[start..][0..count]);
            written += count;
        }
        return n;
    }
};

test "inspection retains small authenticated frames and leaves larger bodies sparse" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "key", .data =
        \\{"active":"a","keys":[{"id":"a","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });
    const path = try tmp.dir.realPathFileAlloc(io, "key", a);
    defer a.free(path);
    var keys: @import("../common/secret_keyring.zig").Keyring = .{ .alloc = a, .io = io, .path = path };

    for ([_]struct { len: usize, manifest: []const u8, first_frame: usize = 64 }{
        .{ .len = chunk_bytes + 16, .manifest = "" },
        .{ .len = chunk_bytes + 16, .manifest = "companion" },
        .{ .len = IndexedFile.resident_limit + 1, .manifest = "" },
        .{ .len = IndexedFile.resident_limit + 1, .manifest = "companion", .first_frame = 63 },
    }) |fixture| {
        const len = fixture.len;
        const payload = try a.alloc(u8, len);
        defer a.free(payload);
        for (payload, 0..) |*byte, i| byte.* = @truncate(i);
        const file = try tmp.dir.createFile(io, "input", .{ .read = true });
        defer file.close(io);
        var buf: [8192]u8 = undefined;
        var writer = file.writer(io, &buf);
        var sealer = try Sealer.init(a, io, keys.provider(), fixture.manifest, &writer.interface);
        defer sealer.deinit(a);
        try sealer.interface.writeAll(payload[0..fixture.first_frame]);
        try sealer.interface.flush();
        try sealer.interface.writeAll(payload[fixture.first_frame..]);
        try sealer.finish();
        try writer.end();
        const wire_size = (try file.stat(io)).size;
        const max_plain = len + fixture.manifest.len;
        const small = len < IndexedFile.resident_limit;
        var identity: IndexedFile.CiphertextIdentity = .{ .size_bytes = wire_size, .sha256 = undefined };
        {
            const ciphertext = try a.alloc(u8, @intCast(wire_size));
            defer a.free(ciphertext);
            try std.testing.expectEqual(ciphertext.len, try file.readPositionalAll(io, ciphertext, 0));
            IndexedFile.Sha256.hash(ciphertext, &identity.sha256, .{});
        }
        var wrong = identity;
        wrong.sha256[0] ^= 1;
        try std.testing.expectError(error.BackupArtifactIntegrityMismatch, IndexedFile.initForPortableImport(a, io, file, keys.provider(), wire_size, max_plain, wrong, .none));
        if (!small) {
            const Probe = struct {
                calls: usize = 0,
                fn checkpoint(ptr: *const anyopaque) !void {
                    const self: *@This() = @ptrCast(@alignCast(@constCast(ptr)));
                    self.calls += 1;
                    // Expire after checks for the descriptor and header,
                    // during the authenticated scan of the larger archive.
                    if (self.calls == 5) return error.DeadlineExceeded;
                }
            };
            var probe: Probe = .{};
            try std.testing.expectError(error.DeadlineExceeded, IndexedFile.initForPortableImport(a, io, file, keys.provider(), wire_size, max_plain, identity, .{ .ptr = &probe, .check_fn = Probe.checkpoint }));
            const other = try tmp.dir.openFile(io, "input", .{ .mode = .read_write });
            defer other.close(io);
            try std.testing.expect(try other.tryLock(io, .exclusive));
            other.unlock(io);
        }
        for ([_]?IndexedFile.CiphertextIdentity{ null, identity }) |pin| {
            var cancelled = std.atomic.Value(bool).init(false);
            var view = try IndexedFile.initForPortableImport(a, io, file, keys.provider(), wire_size, max_plain, pin, .fromAtomic(&cancelled));
            defer view.deinit();
            try std.testing.expect(view.dependency().eql(try sealer.completedDependency()));
            try std.testing.expect(view.ciphertext_identity == null);
            try std.testing.expectEqual(fixture.manifest.len != 0, view.sha256 != null);
            if (view.sha256) |digest| {
                var expected: [32]u8 = undefined;
                IndexedFile.Sha256.hash(payload, &expected, .{});
                try std.testing.expectEqual(expected, digest);
            }
            try std.testing.expectEqual(small, view.resident != null);
            var restored: [32]u8 = undefined;
            cancelled.store(true, .release);
            try std.testing.expectError(error.Canceled, view.readAt(&restored, len - restored.len));
            try std.testing.expectError(error.Canceled, view.checkUnchanged());
            cancelled.store(false, .release);
            try std.testing.expectEqual(restored.len, try view.readAt(&restored, len - restored.len));
            try std.testing.expectEqualSlices(u8, payload[len - restored.len ..], &restored);
        }
        try std.testing.expect(try file.tryLock(io, .shared));
        defer file.unlock(io);
        {
            var verified = try IndexedFile.initVerifiedCiphertextUnderSharedLock(a, io, file, keys.provider(), identity, max_plain, .none);
            defer verified.deinit();
            var restored: [32]u8 = undefined;
            try std.testing.expectEqual(restored.len, try verified.readAt(&restored, len - restored.len));
            try std.testing.expectEqualSlices(u8, payload[len - restored.len ..], &restored);
            identity.sha256[0] ^= 1;
            try std.testing.expectError(error.BackupArtifactIntegrityMismatch, IndexedFile.initVerifiedCiphertextUnderSharedLock(a, io, file, keys.provider(), identity, max_plain, .none));
        }
        var view = try IndexedFile.initWithCachePolicy(a, io, file, keys.provider(), wire_size, max_plain, .none, .retain_small_body);
        defer view.deinit();
        try std.testing.expect(view.sha256 != null);
        try std.testing.expectEqual(small, view.resident != null);
        try std.testing.expectEqual(small, view.groups.items.len == 0);
        var out: [32]u8 = undefined;
        for ([_]usize{ 48, chunk_bytes + 48 }) |offset| {
            if (offset + out.len > payload.len) continue;
            try std.testing.expectEqual(out.len, try view.readAt(&out, offset));
            try std.testing.expectEqualSlices(u8, payload[offset..][0..out.len], &out);
        }
        if (small) {
            var last: [1]u8 = undefined;
            try std.testing.expectEqual(1, try file.readPositionalAll(io, &last, wire_size - 1));
            try file.writePositionalAll(io, &.{last[0] ^ 1}, wire_size - 1);
            try std.testing.expectError(error.InvalidEncryptedBackup, IndexedFile.initWithCachePolicy(a, io, file, keys.provider(), wire_size, max_plain, .none, .retain_small_body));
            try file.writePositionalAll(io, &last, wire_size - 1);
            try file.writePositionalAll(io, "!", wire_size);
            try std.testing.expectError(error.SourceFileChanged, view.readAt(&out, 0));
            try std.testing.expectError(error.InvalidEncryptedBackup, IndexedFile.initWithCachePolicy(a, io, file, keys.provider(), wire_size + 1, max_plain, .none, .retain_small_body));
            try file.setLength(io, wire_size - 1);
            try std.testing.expectError(error.EndOfStream, IndexedFile.initWithCachePolicy(a, io, file, keys.provider(), wire_size, max_plain, .none, .retain_small_body));
        } else {
            const first = view.groups.items[0];
            const ciphertext_offset = first.wire + fixture.first_frame + 2 * (4 + tag_length);
            var original: [1]u8 = undefined;
            try std.testing.expectEqual(1, try file.readPositionalAll(io, &original, ciphertext_offset));
            try file.writePositionalAll(io, &.{original[0] ^ 1}, ciphertext_offset);
            @memset(&out, 0xa5);
            try std.testing.expectError(error.InvalidEncryptedBackup, view.readAt(&out, 0));
            try std.testing.expectEqualSlices(u8, &(@as([out.len]u8, @splat(0xa5))), &out);
            try file.writePositionalAll(io, &original, ciphertext_offset);

            // A different frame may still authenticate with the same key. The
            // replay pin must bind reads to the bytes seen in the initial scan.
            var original_frame: [4 + tag_length + 64]u8 = @splat(0);
            const old_frame = original_frame[0 .. 4 + tag_length + fixture.first_frame];
            try std.testing.expectEqual(old_frame.len, try file.readPositionalAll(io, old_frame, first.wire));
            var changed_frame = original_frame;
            const new_frame = changed_frame[0..old_frame.len];
            var new_payload = payload[0..64].*;
            new_payload[0] ^= 1;
            var epoch: GcmEpoch = .{};
            defer epoch.clear();
            encryptFrame(view.header.cipher, &epoch, new_frame[4 + tag_length ..], new_frame[4..][0..tag_length], new_payload[0..fixture.first_frame], &view.header.prefix, first.ordinal, view.header.key.bytes[0..@sizeOf(record.DataKey)].*);
            try file.writePositionalAll(io, new_frame, first.wire);
            try std.testing.expectError(error.SourceFileChanged, view.readAt(&out, 0));
            try std.testing.expectEqualSlices(u8, &(@as([out.len]u8, @splat(0xa5))), &out);
            try file.writePositionalAll(io, old_frame, first.wire);
            try std.testing.expectEqual(out.len, try view.readAt(&out, 0));
            try std.testing.expectEqualSlices(u8, payload[0..out.len], &out);
        }
    }
}

test "encrypted backup stream registrations follow the authenticated file through completion" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "ring", .data =
        \\{"active":"regional-7","keys":[{"id":"regional-7","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });
    const path = try tmp.dir.realPathFileAlloc(io, "ring", a);
    defer a.free(path);
    var keys: @import("../common/secret_keyring.zig").Keyring = .{ .alloc = a, .io = io, .path = path };
    for ([_]bool{ false, true }) |scoped| {
        var bytes: [4096]u8 = undefined;
        var out: std.Io.Writer = .fixed(&bytes);
        var member = "shard-3".*;
        const identity: ?record.Identity = if (scoped) .{ .scope = "test/checkpoint", .key = &member, .revision = 17 } else null;
        var published = writing: {
            var writer = try Sealer.initScoped(a, io, keys.provider(), identity, "manifest", &out);
            defer writer.deinit(a);
            try writer.interface.writeAll("payload");
            try std.testing.expectError(error.InvalidEncryptedBackup, writer.completedDependency());
            try writer.finish();
            break :writing try (try writer.completedDependency()).register(a);
        };
        defer published.deinit();
        try std.testing.expectEqualStrings("regional-7", published.value.key_id);
        if (identity) |expected| {
            try std.testing.expect(expected.eql(published.value.identity));
        } else {
            const id = std.fmt.bytesToHex(bytes[magic.len + 2 .. prefix_length].*, .lower);
            try std.testing.expect(keyIdentity(&id).eql(published.value.identity));
        }

        const end = out.end;
        try out.writeByte(1);
        for ([_]bool{ true, false }) |trailing| {
            var input: std.Io.Reader = .fixed(if (trailing) out.buffered() else bytes[0..end]);
            var reader = if (identity) |expected|
                try Opener.initScoped(a, keys.provider(), &input, expected, bytes.len)
            else
                try Opener.init(a, keys.provider(), &input, bytes.len);
            defer reader.deinit(a);
            try std.testing.expectError(error.InvalidEncryptedBackup, reader.completedDependency());
            try std.testing.expectEqualStrings("payload", (try reader.nextFrame()).?);
            try std.testing.expectError(error.InvalidEncryptedBackup, reader.completedVerification(a));
            if (trailing) {
                try std.testing.expectError(error.InvalidEncryptedBackup, reader.nextFrame());
                try std.testing.expectError(error.InvalidEncryptedBackup, reader.completedDependency());
                continue;
            }
            try std.testing.expect(try reader.nextFrame() == null);
            @memset(&member, 0);
            const dep = try reader.completedDependency();
            try std.testing.expect(dep.eql(published.value));
            var transferred: std.Io.Reader = .fixed(out.buffered());
            if (scoped) {
                try std.testing.expectError(error.InvalidEncryptedBackup, TransferClaim.read(a, &transferred));
            } else {
                var claim = try TransferClaim.read(a, &transferred);
                defer claim.deinit(a);
                try claim.requireAuthenticated(dep, .aes256_gcm);
                claim.claimed_key_id[0] ^= 1;
                try std.testing.expectError(error.BackupIntegrityFailure, claim.requireAuthenticated(dep, .aes256_gcm));
            }
            if (scoped) try std.testing.expectEqualStrings("shard-3", dep.identity.key);
            const proof = try reader.completedVerification(a);
            defer proof.deinit(a);
            try std.testing.expect((try proof.verifiedFor(published.value.identity)).eql(published.value));
            var mismatched = proof;
            mismatched.wrapping_key_id = "unrelated";
            try std.testing.expectError(error.InvalidEncryptedBackup, mismatched.verifiedFor(published.value.identity));
            try std.testing.expectError(error.InvalidEncryptedBackup, proof.verifiedFor(.{ .scope = "other", .key = "foreign", .revision = 17 }));
            if (scoped) try std.testing.expectError(error.InvalidEncryptedBackup, proof.verifiedFor(keyIdentity(&proof.stream_id)));
            try std.testing.expectEqualStrings(dep.key_id, proof.wrapping_key_id);
            try std.testing.expectEqual(dep.cipher, proof.envelope_cipher);
        }
    }

    // finish marks the stream closed even when emitting its final tag fails.
    var buf: [4096]u8 = undefined;
    var output: std.Io.Writer = .fixed(&buf);
    var failed = try Sealer.init(a, io, keys.provider(), "", &output);
    defer failed.deinit(a);
    output.buffer = output.buffer[0..output.end];
    try std.testing.expectError(error.WriteFailed, failed.finish());
    try std.testing.expectError(error.InvalidEncryptedBackup, failed.completedDependency());
}

test "encrypted backup rewrap with AES local recovery key preserves the archived frames" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "old", .data =
        \\{"active":"old","keys":[{"id":"old","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });
    try tmp.dir.writeFile(io, .{ .sub_path = "new", .data =
        \\{"active":"new","keys":[{"id":"new","key":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","cipher":"aes256-gcm"}]}
    });
    const old_path = try tmp.dir.realPathFileAlloc(io, "old", a);
    defer a.free(old_path);
    const new_path = try tmp.dir.realPathFileAlloc(io, "new", a);
    defer a.free(new_path);
    const Keyring = @import("../common/secret_keyring.zig").Keyring;
    var old = Keyring{ .alloc = a, .io = io, .path = old_path };
    var new = Keyring{ .alloc = a, .io = io, .path = new_path };
    var original_buffer: [4096]u8 = undefined;
    var original = std.Io.Writer.fixed(&original_buffer);
    var contents = std.Io.Reader.fixed("archived data");
    var issued = try sealWithCipher(a, io, old.provider(), .aes256_gcm, "manifest", &contents, &original);
    defer issued.deinit();
    var rotated_buffer: [4096]u8 = undefined;
    var rotated = std.Io.Writer.fixed(&rotated_buffer);
    // Exporters may be wrap-only. A rotation worker must recover the
    // replacement it just issued before it can copy any archive bytes.
    const Denied = struct {
        fn unwrap(_: *anyopaque, _: record.Identity, _: []const u8, _: []const u8, _: *record.DataKey) !void {
            return error.Unavailable;
        }
    };
    var wrap_only = new.provider();
    var callbacks = wrap_only.vtable.*;
    callbacks.unwrap = Denied.unwrap;
    wrap_only.vtable = &callbacks;
    for ([_]bool{ false, true }) |replace_data| {
        var before = std.Io.Reader.fixed(original.buffered());
        if (replace_data) {
            try std.testing.expectError(error.Unavailable, rekey(a, io, old.provider(), wrap_only, &before, &rotated, 4096));
        } else {
            try std.testing.expectError(error.Unavailable, rewrap(a, io, old.provider(), wrap_only, &before, &rotated, 4096));
        }
        try std.testing.expectEqual(0, rotated.end);
    }
    var source = std.Io.Reader.fixed(original.buffered());
    var replacement = try rewrap(a, io, old.provider(), new.provider(), &source, &rotated, 4096);
    defer replacement.deinit();
    try std.testing.expect(issued.value.identity.eql(replacement.value.identity));

    const Records = struct {
        fn split(bytes: []const u8) struct { envelope: []const u8, frames: []const u8 } {
            const envelope_len = std.mem.readInt(u32, bytes[prefix_length..][0..4], .little);
            const end = prefix_length + 4 + envelope_len;
            return .{ .envelope = bytes[prefix_length + 4 .. end], .frames = bytes[end..] };
        }
    };
    var old_input = std.Io.Reader.fixed(original.buffered());
    const old_evidence = try verify(a, old.provider(), &old_input, 4096);
    defer old_evidence.deinit(a);
    var new_input = std.Io.Reader.fixed(rotated.buffered());
    const new_evidence = try verify(a, new.provider(), &new_input, 4096);
    defer new_evidence.deinit(a);
    try std.testing.expectEqual(.aes256_gcm, old_evidence.cipher);
    try std.testing.expectEqual(old_evidence.cipher, new_evidence.cipher);
    try std.testing.expectEqual(.aes256_gcm, old_evidence.envelope_cipher);
    try std.testing.expectEqual(.aes256_gcm, new_evidence.envelope_cipher);
    try std.testing.expectEqualStrings("old", old_evidence.wrapping_key_id);
    try std.testing.expectEqualStrings("new", new_evidence.wrapping_key_id);
    try std.testing.expect(issued.value.eql(try old_evidence.verifiedFor(issued.value.identity)));
    try std.testing.expect(replacement.value.eql(try new_evidence.verifiedFor(replacement.value.identity)));
    try std.testing.expectEqualSlices(u8, &old_evidence.stream_id, &new_evidence.stream_id);
    const before = Records.split(original.buffered());
    const after = Records.split(rotated.buffered());
    try std.testing.expectEqual(.aes256_gcm, (try record.decode(before.envelope)).cipher);
    try std.testing.expectEqual(.aes256_gcm, (try record.decode(after.envelope)).cipher);
    try std.testing.expectEqualSlices(u8, original.buffered()[0..prefix_length], rotated.buffered()[0..prefix_length]);
    try std.testing.expectEqualSlices(u8, before.frames, after.frames);
    try tmp.dir.deleteFile(io, "old");
    var recovery = std.Io.Reader.fixed(rotated.buffered());
    var restored_buffer: [32]u8 = undefined;
    var restored = std.Io.Writer.fixed(&restored_buffer);
    var manifest = try open(a, new.provider(), &recovery, &restored, 4096);
    defer manifest.deinit(a);
    try std.testing.expectEqualStrings("manifest", manifest.bytes);
    try std.testing.expectEqualStrings("archived data", restored.buffered());
}

test "encrypted backup stream derives distinct AES keys at the epoch boundary" {
    const key: record.DataKey = @splat(0x17);
    const initial = gcmKey(key, 0);
    const final_in_epoch = gcmKey(key, frames_per_gcm_key - 1);
    const first_in_next = gcmKey(key, frames_per_gcm_key);
    try std.testing.expectEqualStrings("dfc9a3476c892b11cc85a8f788966b09a928d874b1fce3eca5c219734e43512b", &std.fmt.bytesToHex(initial, .lower));
    try std.testing.expectEqual(initial, final_in_epoch);
    try std.testing.expectEqualStrings("6827cfbc6269325bdc721aa7033e78f58d145f33a865e136e5d321f7a0ff0135", &std.fmt.bytesToHex(first_in_next, .lower));

    var epoch: GcmEpoch = .{};
    defer epoch.clear();
    const prefix: Prefix = @splat(0x82);
    const message = "portable archive frame";
    // Exercise sequential reuse, epoch rollover and a backward seek with
    // ciphertext and tags generated by the original stateless derivation.
    for ([_]u64{ frames_per_gcm_key - 2, frames_per_gcm_key - 1, frames_per_gcm_key, frames_per_gcm_key + 1, 31 }) |index| {
        var expected: [message.len]u8 = undefined;
        var expected_tag: [tag_length]u8 = undefined;
        Gcm.encrypt(&expected, &expected_tag, message, &prefix, frameNonce(index), gcmKey(key, index));
        var actual: [message.len]u8 = undefined;
        var actual_tag: [tag_length]u8 = undefined;
        encryptFrame(.aes256_gcm, &epoch, &actual, &actual_tag, message, &prefix, index, key);
        try std.testing.expectEqual(expected, actual);
        try std.testing.expectEqual(expected_tag, actual_tag);
    }
    epoch.clear();
    try std.testing.expectEqual(@as(?u64, null), epoch.number);
    try std.testing.expect(std.mem.allEqual(u8, &epoch.key, 0));
}

test "encrypted backup stream reads AES frames across epochs in either direction" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "key", .data =
        \\{"active":"a","keys":[{"id":"a","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });
    const path = try tmp.dir.realPathFileAlloc(io, "key", a);
    defer a.free(path);
    var ring: @import("../common/secret_keyring.zig").Keyring = .{ .alloc = a, .io = io, .path = path };
    const file = try tmp.dir.createFile(io, "archive.afe", .{ .read = true });
    defer file.close(io);
    var writer_buffer: [8192]u8 = undefined;
    var writer = file.writer(io, &writer_buffer);
    var sealer = try Sealer.initWithCipher(a, io, ring.provider(), .aes256_gcm, "", &writer.interface);
    defer sealer.deinit(a);

    // Short frames cross the real 4096-frame key boundary in a small file.
    var payload: [96]u8 = @splat(0);
    for (1..frames_per_gcm_key + 2) |index| {
        std.mem.writeInt(u64, payload[0..8], index, .little);
        try sealer.interface.writeAll(&payload);
        try sealer.interface.flush();
    }
    try sealer.finish();
    try writer.end();
    const wire_size = (try file.stat(io)).size;
    var view = try IndexedFile.init(a, io, file, ring.provider(), wire_size, (frames_per_gcm_key + 1) * payload.len);
    defer view.deinit();
    try std.testing.expect(view.groups.items.len > 1);
    var restored: [8]u8 = undefined;
    for ([_]u64{ 1, frames_per_gcm_key - 1, frames_per_gcm_key, 1, frames_per_gcm_key + 1 }) |index| {
        try std.testing.expectEqual(restored.len, try view.readAt(&restored, (index - 1) * payload.len));
        try std.testing.expectEqual(index, std.mem.readInt(u64, &restored, .little));
    }

    // A receiver may preview a run footer past an epoch change, then
    // restart at its projection controls without moving the live stream.
    const wire = try tmp.dir.readFileAlloc(io, "archive.afe", a, .limited(wire_size + 1));
    defer a.free(wire);
    try std.testing.expectEqual(wire_size, wire.len);
    var input: std.Io.Reader = .fixed(wire);
    var forward = try Opener.init(a, ring.provider(), &input, wire_size);
    defer forward.deinit(a);
    const start = try forward.bufferedPosition();
    var preview = try start.replay(a);
    defer preview.deinit(a);
    const first = (try forward.nextFrame()).?;
    const second = try forward.bufferedPosition();
    for (1..frames_per_gcm_key + 2) |index| {
        const frame = (try preview.nextFrame()).?;
        try std.testing.expectEqual(index, std.mem.readInt(u64, frame[0..8], .little));
    }
    try std.testing.expect(try preview.nextFrame() == null);
    try std.testing.expect(!forward.frame.ended);
    try std.testing.expectError(error.InvalidEncryptedBackup, forward.completedDependency());
    try std.testing.expectEqual(@as(u64, 1), std.mem.readInt(u64, first[0..8], .little));
    try preview.restart(second);
    try std.testing.expectEqualSlices(u8, (try forward.nextFrame()).?, (try preview.nextFrame()).?);
    try preview.restart(start);
    try std.testing.expectEqual(@as(u64, 1), std.mem.readInt(u64, (try preview.nextFrame()).?[0..8], .little));
    try preview.restart(second);
    // Simulate damage to the borrowed wire between reads. Even if the
    // original bytes reappear the failed cursor cannot be restarted.
    const tag = wire.len - second.tail.len + 4;
    wire[tag] ^= 1;
    try std.testing.expectError(error.InvalidEncryptedBackup, preview.nextFrame());
    wire[tag] ^= 1;
    try std.testing.expectError(error.InvalidEncryptedBackup, preview.restart(start));
    try std.testing.expectError(error.InvalidEncryptedBackup, preview.nextFrame());
}
