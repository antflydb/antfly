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

//! Standalone native checkpoint manifests carry the source store's WAL scope.
//! All checkpoint transports already preserve manifest.bin byte-for-byte.
const std = @import("std");
const Protection = @import("wal_cipher.zig").Protection;
const Storage = @import("storage_io.zig").Storage;
const directory_key = @import("../../common/directory_key.zig");
pub const managed_key_file = directory_key.basename;
pub const max_managed_key_bytes = directory_key.max_envelope_bytes;
const Aead = std.crypto.aead.chacha_poly.XChaCha20Poly1305;
const Aes = std.crypto.aead.aes_gcm.Aes256Gcm;
const Hkdf = std.crypto.kdf.hkdf.Hkdf(std.crypto.auth.hmac.sha2.HmacSha384);

pub const magic = "AFWLCK01";
const prerelease_directory_magic = "AFDRCK01";
pub const prerelease_directory_version: u32 = 3;
pub const directory_magic = "AFDMCK01";
pub const managed_directory_magic = "AFDMCK02";
pub const managed_directory_version: u32 = 5;
const managed_aes_magic = "AFDMCK03";
pub const managed_aes_version: u32 = 6;
const directory_aes_magic = "AFDMCK04";
pub const directory_aes_version: u32 = 7;

pub fn version(prefix: []const u8) u32 {
    if (std.mem.startsWith(u8, prefix, directory_aes_magic)) return directory_aes_version;
    if (std.mem.startsWith(u8, prefix, managed_aes_magic)) return managed_aes_version;
    if (std.mem.startsWith(u8, prefix, managed_directory_magic)) return managed_directory_version;
    if (std.mem.startsWith(u8, prefix, directory_magic)) return 4;
    if (std.mem.startsWith(u8, prefix, prerelease_directory_magic)) return prerelease_directory_version;
    if (std.mem.startsWith(u8, prefix, magic)) return 2;
    return 1;
}

pub fn isManagedVersion(value: u32) bool {
    return value == managed_directory_version or value == managed_aes_version;
}

pub fn isAesVersion(value: u32) bool {
    return value == managed_aes_version or value == directory_aes_version;
}

fn writeMagic(scope: *const Protection) []const u8 {
    if (scope.managed) return if (scope.write_suite == .aes256_gcm) managed_aes_magic else managed_directory_magic;
    if (scope.runs == null) return magic;
    return if (scope.write_suite == .aes256_gcm) directory_aes_magic else directory_magic;
}
fn accepts(scope: *const Protection, prefix: []const u8) bool {
    const v = version(prefix);
    if (scope.managed) return isManagedVersion(v);
    return if (scope.runs != null) v == 4 or v == directory_aes_version else v == 2;
}

pub const max_manifest_bytes = 128 * 1024 * 1024;
const nonce_end = magic.len + Aead.nonce_length;
const header_len = nonce_end + 32;
pub const overhead = header_len + Aead.tag_length;
const header_domain = "antfly/directory-wal/standalone-checkpoint-header/v1";
const aes_nonce: [Aes.nonce_length]u8 = @splat(0);

fn checkpointKey(scope: *const Protection) [32]u8 {
    if (scope.index_format == .graph) return scope.controlTag("antfly/directory/standalone-checkpoint-key/through-graph/v1", &scope.runs.?.key);
    if (scope.index_format == .paged_vector_metadata) return scope.controlTag("antfly/directory/standalone-checkpoint-key/through-paged-vector-metadata/v1", &scope.runs.?.key);
    if (scope.index_format == .paged_postings) return scope.controlTag("antfly/directory/standalone-checkpoint-key/through-paged-postings/v1", &scope.runs.?.key);
    if (scope.index_format == .source_vectors) return scope.controlTag("antfly/directory/standalone-checkpoint-key/through-source-vectors/v1", &scope.runs.?.key);
    if (scope.index_format == .dense_lsm) return scope.controlTag("antfly/directory/standalone-checkpoint-key/through-dense-lsm/v1", &scope.runs.?.key);
    if (scope.index_format == .posting_wal) return scope.controlTag("antfly/directory/standalone-checkpoint-key/through-hbc-posting-wal/v1", &scope.runs.?.key);
    if (scope.index_format == .posting_segments) return scope.controlTag("antfly/directory/standalone-checkpoint-key/through-hbc-posting-segments/v1", &scope.runs.?.key);
    if (scope.index_format == .vector_blocks) return scope.controlTag("antfly/directory/standalone-checkpoint-key/text-sparse-leann-and-exact-vector-storage/v1", &scope.runs.?.key);
    if (scope.index_format == .vector_wal) return scope.controlTag("antfly/directory/standalone-checkpoint-key/text-sparse-leann-and-vector-wal/v1", &scope.runs.?.key);
    if (scope.index_format == .leann) return scope.controlTag("antfly/directory/standalone-checkpoint-key/text-sparse-and-leann/v1", &scope.runs.?.key);
    if (scope.index_format == .sparse) return scope.controlTag("antfly/directory/standalone-checkpoint-key/text-and-sparse-indexes/v1", &scope.runs.?.key);
    if (scope.index_format == .text) return scope.controlTag("antfly/directory/standalone-checkpoint-key/text-indexes/v1", &scope.runs.?.key);
    if (scope.runs) |*runs| return scope.controlTag("antfly/directory/standalone-checkpoint-key/v1", &runs.key);
    return scope.controlTag("antfly/directory-wal/standalone-checkpoint-key/v1", "");
}

fn deriveAesKey(base: *[32]u8, salt: []const u8) void {
    var extracted = Hkdf.extract(salt, base);
    defer std.crypto.secureZero(u8, &extracted);
    // One message per derived key, with a fresh full-width salt per cut.
    Hkdf.expand(base, "antfly/directory/standalone-checkpoint/aes256-gcm/v1", extracted);
}

pub fn seal(allocator: std.mem.Allocator, scope: *const Protection, plain: []const u8) ![]u8 {
    if (plain.len > max_manifest_bytes - overhead) return error.FileTooBig;
    const bytes = try allocator.alloc(u8, overhead + plain.len);
    errdefer allocator.free(bytes);
    @memcpy(bytes[0..magic.len], writeMagic(scope));
    const nonce = bytes[magic.len..][0..Aead.nonce_length];
    try scope.io.randomSecure(nonce);
    bytes[nonce_end..header_len].* = scope.controlTag(header_domain, bytes[0..nonce_end]);
    var key = checkpointKey(scope);
    defer std.crypto.secureZero(u8, &key);
    const body = bytes[header_len..][0..plain.len];
    const tag = bytes[bytes.len - Aead.tag_length ..][0..Aead.tag_length];
    if (isAesVersion(version(bytes))) {
        deriveAesKey(&key, nonce);
        Aes.encrypt(body, tag, plain, bytes[0..header_len], aes_nonce, key);
    } else {
        Aead.encrypt(body, tag, plain, bytes[0..header_len], nonce.*, key);
    }
    return bytes;
}

pub fn open(allocator: std.mem.Allocator, protection: ?*const Protection, bytes: []const u8) ![]u8 {
    const scope = protection orelse return error.LsmWalKeyRequired;
    if (bytes.len < overhead or version(bytes) == 1) return error.InvalidManifest;
    if (!accepts(scope, bytes)) return error.LsmProtectionModeMismatch;
    const plain = try allocator.alloc(u8, bytes.len - overhead);
    errdefer allocator.free(plain);
    try decrypt(scope, bytes, plain);
    return plain;
}

/// Authenticate a transported pair before admitting its immutable run frames.
/// The trusted owner and provider come from the recipient's policy.
pub fn verifyManagedControls(alloc: std.mem.Allocator, managed: directory_key.Managed, envelope: []const u8, manifest: []const u8) !void {
    var dependency: @import("../../common/secret_record.zig").KeyDependency = undefined;
    var scope = try openManagedControls(alloc, managed, envelope, manifest, &dependency);
    scope.deinit();
}

/// Keep the authenticated run keys for the duration of a streaming audit.
pub fn openManagedControls(alloc: std.mem.Allocator, managed: directory_key.Managed, envelope: []const u8, manifest: []const u8, dependency: *@import("../../common/secret_record.zig").KeyDependency) !Protection {
    if (!isManagedVersion(version(manifest)) or manifest.len > max_manifest_bytes) return error.InvalidManifest;
    var material = try directory_key.unlock(managed, envelope, dependency);
    defer material.deinit();
    var scope = Protection.initForManaged(managed.io, &material);
    errdefer scope.deinit();
    const plain = try open(alloc, &scope, manifest);
    defer alloc.free(plain);
    std.crypto.secureZero(u8, plain);
    return scope;
}

fn decrypt(scope: *const Protection, bytes: []const u8, plain: []u8) !void {
    var key = checkpointKey(scope);
    defer std.crypto.secureZero(u8, &key);
    errdefer std.crypto.secureZero(u8, plain);
    const body = bytes[header_len..][0..plain.len];
    const salt = bytes[magic.len..][0..Aead.nonce_length];
    const tag = bytes[bytes.len - Aead.tag_length ..][0..Aead.tag_length].*;
    if (isAesVersion(version(bytes))) {
        deriveAesKey(&key, salt);
        try Aes.decrypt(plain, body, tag, bytes[0..header_len], aes_nonce, key);
    } else {
        try Aead.decrypt(plain, body, tag, bytes[0..header_len], salt.*, key);
    }
}

/// A restored standalone cut has no mutable log. Verify the retained bytes
/// before authorizing initialization of its new WAL under the supplied key.
pub fn verifyIfPresent(storage: Storage, allocator: std.mem.Allocator, root: []const u8, protection: ?*const Protection, verify_body: bool) !bool {
    const path = try std.fs.path.join(allocator, &.{ root, "manifest.bin" });
    defer allocator.free(path);
    var prefix: [header_len]u8 = undefined;
    const n = storage.readFileRangeAtMostInto(allocator, path, 0, &prefix) catch |err| switch (err) {
        error.FileNotFound, error.NotDir => return false,
        else => return err,
    };
    // A live set was already enrolled. Losing its current WAL control cannot
    // turn it back into an empty standalone cut or a new store.
    if (std.mem.startsWith(u8, prefix[0..n], @import("manifest_set.zig").protected_magic))
        return if (protection == null) error.LsmWalKeyRequired else error.LsmWalProtectionMissing;
    if (version(prefix[0..n]) == 1) {
        if (verify_body and protection != null) {
            // Never enroll a new WAL over a damaged or future checkpoint.
            // An absent manifest is valid for a brand new database.
            if (n == 0) {
                _ = storage.fileSize(path) catch |err| switch (err) {
                    error.FileNotFound, error.NotDir => return false,
                    else => return err,
                };
            }
            const manifest = @import("../lsm/manifest.zig");
            for ([_][]const u8{ manifest.magic, manifest.journal_magic, @import("manifest_set.zig").magic }) |known| {
                if (std.mem.startsWith(u8, prefix[0..n], known)) return false;
            }
            return error.InvalidManifest;
        }
        return false;
    }
    const scope = protection orelse return error.LsmWalKeyRequired;
    if (!accepts(scope, prefix[0..n])) return error.LsmProtectionModeMismatch;
    if (n != header_len) return error.InvalidManifest;
    const expected = scope.controlTag(header_domain, prefix[0..nonce_end]);
    if (!std.crypto.timing_safe.eql([32]u8, expected, prefix[nonce_end..].*)) return error.AuthenticationFailed;
    // Opening the manifest authenticates its entire body. Later read-only WAL
    // probes need just the scope proof and the absence of mutable logs.
    if (!verify_body) return true;
    const bytes = try storage.readFileAlloc(allocator, path, max_manifest_bytes);
    defer allocator.free(bytes);
    if (bytes.len < overhead or !std.mem.eql(u8, &prefix, bytes[0..header_len])) return error.InvalidManifest;
    const body = bytes[header_len .. bytes.len - Aead.tag_length];
    defer std.crypto.secureZero(u8, body);
    try decrypt(scope, bytes, body);
    return true;
}
