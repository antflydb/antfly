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

//! Private proof-of-possession identity for one physical replica store root.
//! A root UUID is an identity, not a secret. Future destructive retirement
//! ACKs must be signed by this root-local key and verified against the public
//! key durably registered for that exact root. This module alone grants no
//! permission to delete a replica or acknowledge retirement.

const std = @import("std");
const Crc32 = @import("antfly_hash").Crc32;
const fs_paths = @import("antfly_runtime_fs").fs_paths;
const root_identity = @import("root_identity.zig");
const Ed25519 = std.crypto.sign.Ed25519;
const Allocator = std.mem.Allocator;

/// Storage selection zero denotes the current physical root. Attestations
/// reserve zero for an unbound epoch. Keep the domains disjoint and injective:
/// never clamp zero to one, which would alias the first two selections.
pub fn attestedRootGeneration(selection: u64) !u64 {
    return std.math.add(u64, selection, 1) catch error.InvalidRootGeneration;
}

pub fn rootSelectionForAttestedGeneration(epoch: u64) !u64 {
    if (epoch == 0) return error.InvalidRootGeneration;
    return epoch - 1;
}

const file_name = "root_signing_identity.checkpoint";
const lock_name = "root_signing_identity.checkpoint.lock";
const magic = "AFROOTS1";
const encoded_len = magic.len + 4 + 16 + 32 + 32 + 4;

/// A validated physical identity for admission and recovery checks.
pub const PublicIdentity = struct {
    root_incarnation: u128,
    public_key: [32]u8,
};

pub fn loadPublic(alloc: Allocator, io: std.Io, root_dir: []const u8) !PublicIdentity {
    return readPublic(load, alloc, io, root_dir);
}

pub fn loadOrCreatePublic(alloc: Allocator, io: std.Io, root_dir: []const u8) !PublicIdentity {
    return readPublic(loadOrCreate, alloc, io, root_dir);
}

fn readPublic(comptime loader: anytype, alloc: Allocator, io: std.Io, root_dir: []const u8) !PublicIdentity {
    var state = try loader(alloc, io, root_dir);
    defer std.crypto.secureZero(u8, &state.seed);
    return .{ .root_incarnation = state.root_incarnation, .public_key = state.public_key };
}

pub const State = struct {
    root_incarnation: u128,
    seed: [32]u8,
    public_key: [32]u8,

    pub fn sign(self: @This(), message: []const u8) ![64]u8 {
        var pair = try Ed25519.KeyPair.generateDeterministic(self.seed);
        defer std.crypto.secureZero(u8, std.mem.asBytes(&pair.secret_key));
        const derived_public = pair.public_key.toBytes();
        if (!std.mem.eql(u8, &self.public_key, &derived_public)) return error.InvalidRootSigningIdentity;
        return (try pair.sign(message, null)).toBytes();
    }
};

pub fn verify(public_key: [32]u8, message: []const u8, signature: [64]u8) !void {
    const key = try Ed25519.PublicKey.fromBytes(public_key);
    const sig = Ed25519.Signature.fromBytes(signature);
    var verifier = try sig.verifier(key);
    verifier.update(message);
    try verifier.verify();
}

const codec = @import("../../common/mldsa87.zig");
pub const MLDSA87 = codec.MLDSA87;
pub const PqIdentity = struct {
    root_incarnation: u128,
    seed: [32]u8,
    key_id: [32]u8,

    pub fn verifier(self: *const @This()) !PqPublicKey {
        var pair = try MLDSA87.KeyPair.generateDeterministic(self.seed);
        defer std.crypto.secureZero(u8, std.mem.asBytes(&pair.secret_key));
        const public = pair.public_key.toBytes();
        if (!std.crypto.timing_safe.eql([32]u8, self.key_id, pqKeyId(&public))) return error.InvalidRootSigningIdentity;
        return public;
    }

    pub fn sign(self: *const @This(), message: []const u8, context: []const u8) !PqSignature {
        return self.signWithPublic(message, context, null);
    }

    /// Some proof formats carry the verifier. Export it from the same
    /// validated key pair only after signing succeeds.
    pub fn signWithPublic(self: *const @This(), message: []const u8, context: []const u8, public_out: ?*PqPublicKey) !PqSignature {
        var pair = try MLDSA87.KeyPair.generateDeterministic(self.seed);
        defer std.crypto.secureZero(u8, std.mem.asBytes(&pair.secret_key));
        const public = pair.public_key.toBytes();
        if (!std.crypto.timing_safe.eql([32]u8, self.key_id, pqKeyId(&public)))
            return error.InvalidRootSigningIdentity;
        const signature = try codec.sign(&pair, message, context);
        if (public_out) |out| out.* = public;
        return signature;
    }
};

pub const PqPublicKey = codec.PqPublicKey;
pub const PqSignature = codec.PqSignature;
pub const EncodedSignature = codec.EncodedSignature;
pub const encodeSignature = codec.encodeSignature;
pub const decodeSignature = codec.decodeSignature;
pub const PqVerifier = codec.PqVerifier;
pub const verifyPq = codec.verify;

pub fn pqKeyId(public: *const PqPublicKey) [32]u8 {
    var digest = std.crypto.hash.sha2.Sha256.init(.{});
    digest.update("antfly/root-key/v2/ml-dsa-87");
    digest.update(public);
    return digest.finalResult();
}

/// Both durable receipts and peer proofs must compare the carried verifier
/// to an independently enrolled fingerprint before accepting the signature.
/// The protocol adapter selects a fixed domain for its transcript.
pub fn verifyPinnedPq(expected: [32]u8, public: *const PqPublicKey, message: []const u8, context: []const u8, signature: *const PqSignature) !void {
    if (!std.crypto.timing_safe.eql([32]u8, expected, pqKeyId(public))) return error.RootVerifierMismatch;
    try verifyPq(public, message, context, signature);
}

const Format = enum(u32) {
    ed25519 = 1,
    mldsa87 = 2,

    fn verifier(format: Format, seed: *const [32]u8) ![32]u8 {
        return switch (format) {
            .ed25519 => blk: {
                var pair = try Ed25519.KeyPair.generateDeterministic(seed.*);
                defer std.crypto.secureZero(u8, std.mem.asBytes(&pair.secret_key));
                break :blk pair.public_key.toBytes();
            },
            .mldsa87 => blk: {
                var pair = try MLDSA87.KeyPair.generateDeterministic(seed.*);
                defer std.crypto.secureZero(u8, std.mem.asBytes(&pair.secret_key));
                break :blk pqKeyId(&pair.public_key.toBytes());
            },
        };
    }
};

/// Prepare an independent, root-local verifier during the rolling upgrade.
/// Existing nodes continue to read their original checkpoint until cutover.
pub fn preparePqIdentity(alloc: Allocator, io: std.Io, root_dir: []const u8) !PqIdentity {
    const root = try root_identity.load(alloc, io, root_dir);
    const path = try std.fs.path.join(alloc, &.{ root_dir, "root_signing_identity.v2.checkpoint" });
    defer alloc.free(path);
    var record = loadPath(.mldsa87, io, path, root.incarnation) catch |err| switch (err) {
        error.FileNotFound => try createLocked(.mldsa87, alloc, io, root_dir, path, root.incarnation),
        else => return err,
    };
    defer std.crypto.secureZero(u8, &record.seed);
    return .{ .root_incarnation = record.root_incarnation, .seed = record.seed, .key_id = record.public_key };
}

/// Open only a prepared key. A missing checkpoint must never mint a replacement
/// for an already-enrolled physical root.
pub fn loadPqIdentity(alloc: Allocator, io: std.Io, root_dir: []const u8, expected_root: u128) !?PqIdentity {
    const path = try std.fs.path.join(alloc, &.{ root_dir, "root_signing_identity.v2.checkpoint" });
    defer alloc.free(path);
    var record = loadPath(.mldsa87, io, path, expected_root) catch |err| switch (err) {
        error.FileNotFound => return null,
        else => return err,
    };
    defer std.crypto.secureZero(u8, &record.seed);
    return .{ .root_incarnation = record.root_incarnation, .seed = record.seed, .key_id = record.public_key };
}

pub fn checkpointPathAlloc(alloc: Allocator, root_dir: []const u8) ![]u8 {
    return std.fmt.allocPrint(alloc, "{s}/{s}", .{ root_dir, file_name });
}

pub fn loadOrCreate(alloc: Allocator, io: std.Io, root_dir: []const u8) !State {
    const root = try root_identity.loadOrCreate(alloc, io, root_dir);
    const path = try checkpointPathAlloc(alloc, root_dir);
    defer alloc.free(path);
    return loadPath(.ed25519, io, path, root.incarnation) catch |err| switch (err) {
        error.FileNotFound => try createLocked(.ed25519, alloc, io, root_dir, path, root.incarnation),
        else => return err,
    };
}

pub fn load(alloc: Allocator, io: std.Io, root_dir: []const u8) !State {
    const root = try root_identity.load(alloc, io, root_dir);
    const path = try checkpointPathAlloc(alloc, root_dir);
    defer alloc.free(path);
    return loadPath(.ed25519, io, path, root.incarnation);
}

fn newState(format: Format, io: std.Io, root_incarnation: u128) !State {
    var seed: [32]u8 = undefined;
    defer std.crypto.secureZero(u8, &seed);
    try io.randomSecure(&seed);
    return .{ .root_incarnation = root_incarnation, .seed = seed, .public_key = try format.verifier(&seed) };
}

fn createLocked(format: Format, alloc: Allocator, io: std.Io, root_dir: []const u8, path: []const u8, root_incarnation: u128) !State {
    const lock_path = try std.fmt.allocPrint(alloc, "{s}/{s}", .{ root_dir, lock_name });
    defer alloc.free(lock_path);
    if (fs_paths.createFilePortable(io, lock_path, .{ .truncate = false, .exclusive = true, .permissions = privateFilePermissions() })) |seed_file| {
        seed_file.close(io);
    } else |err| switch (err) {
        error.PathAlreadyExists => {},
        else => return err,
    }
    const lock_file = try fs_paths.createFilePortable(io, lock_path, .{
        .read = true,
        .truncate = false,
        .lock = .exclusive,
        .lock_nonblocking = false,
    });
    defer lock_file.close(io);
    return loadPath(format, io, path, root_incarnation) catch |err| switch (err) {
        error.FileNotFound => {
            var created = try newState(format, io, root_incarnation);
            defer std.crypto.secureZero(u8, &created.seed);
            writePath(format, alloc, io, path, &created) catch |write_err| switch (write_err) {
                error.PathAlreadyExists => return try loadPath(format, io, path, root_incarnation),
                else => return write_err,
            };
            return created;
        },
        else => return err,
    };
}

fn privateFilePermissions() std.Io.File.Permissions {
    if (comptime @import("builtin").os.tag == .windows) return .default_file;
    return @fromBackingInt(0o600);
}

fn loadPath(format: Format, io: std.Io, path: []const u8, expected_root: u128) !State {
    // Open the exact inode we inspect. Never follow a symlink to an attacker-
    // controlled seed, and reject restored checkpoints with permissive mode.
    const file = try std.Io.Dir.cwd().openFile(io, path, .{ .follow_symlinks = false });
    defer file.close(io);
    const stat = try file.stat(io);
    if (stat.kind != .file) return error.InsecureRootSigningIdentity;
    if (comptime @import("builtin").os.tag != .windows) {
        if ((stat.permissions.toMode() & 0o077) != 0) return error.InsecureRootSigningIdentity;
    }
    // Allow one extra byte in the bounded read to detect trailing data
    // without materializing an oversized checkpoint or allocating its seed.
    var raw: [encoded_len + 1]u8 = undefined;
    defer std.crypto.secureZero(u8, &raw);
    const count = try file.readPositionalAll(io, &raw, 0);
    var state = try decode(format, raw[0..count]);
    errdefer std.crypto.secureZero(u8, &state.seed);
    if (state.root_incarnation != expected_root) return error.RootSigningIdentityRootChanged;
    return state;
}

fn writePath(format: Format, alloc: Allocator, io: std.Io, path: []const u8, state: *const State) !void {
    var encoded = encode(format, state);
    defer std.crypto.secureZero(u8, &encoded);
    const tmp_path = try std.fmt.allocPrint(alloc, "{s}.tmp-{x}", .{ path, state.root_incarnation });
    defer alloc.free(tmp_path);
    // Called only while holding the creation lock. A crash after writing the
    // temp but before rename must not permanently strand the key checkpoint.
    std.Io.Dir.cwd().deleteFile(io, tmp_path) catch |err| switch (err) {
        error.FileNotFound => {},
        else => return err,
    };
    {
        var file = try fs_paths.createFilePortable(io, tmp_path, .{
            .truncate = true,
            .exclusive = true,
            .permissions = privateFilePermissions(),
        });
        defer file.close(io);
        errdefer std.Io.Dir.cwd().deleteFile(io, tmp_path) catch {};
        try file.writePositionalAll(io, &encoded, 0);
        try file.sync(io);
    }
    const cwd = std.Io.Dir.cwd();
    errdefer cwd.deleteFile(io, tmp_path) catch {};
    // A physical root's first published key is immutable, including if
    // another opener wins while this checkpoint is staged.
    cwd.renamePreserve(tmp_path, cwd, path, io) catch |err| switch (err) {
        error.OperationUnsupported => {
            try cwd.hardLink(tmp_path, cwd, path, io, .{});
            try cwd.deleteFile(io, tmp_path);
        },
        else => return err,
    };
    try fs_paths.syncDirPortable(io, std.fs.path.dirname(path) orelse ".");
}

fn encode(format: Format, state: *const State) [encoded_len]u8 {
    var bytes: [encoded_len]u8 = undefined;
    @memcpy(bytes[0..magic.len], magic);
    std.mem.writeInt(u32, bytes[magic.len..][0..4], @backingInt(format), .little);
    std.mem.writeInt(u128, bytes[magic.len + 4 ..][0..16], state.root_incarnation, .little);
    @memcpy(bytes[magic.len + 20 ..][0..32], &state.seed);
    @memcpy(bytes[magic.len + 52 ..][0..32], &state.public_key);
    std.mem.writeInt(u32, bytes[encoded_len - 4 ..][0..4], Crc32.hash(bytes[0 .. encoded_len - 4]), .little);
    return bytes;
}

fn decode(format: Format, bytes: []const u8) !State {
    if (bytes.len != encoded_len or !std.mem.eql(u8, bytes[0..magic.len], magic) or
        std.mem.readInt(u32, bytes[magic.len..][0..4], .little) != @backingInt(format) or
        Crc32.hash(bytes[0 .. encoded_len - 4]) != std.mem.readInt(u32, bytes[encoded_len - 4 ..][0..4], .little))
        return error.InvalidRootSigningIdentity;
    const root_incarnation = std.mem.readInt(u128, bytes[magic.len + 4 ..][0..16], .little);
    if (root_incarnation == 0) return error.InvalidRootSigningIdentity;
    var seed: [32]u8 = undefined;
    defer std.crypto.secureZero(u8, &seed);
    var public_key: [32]u8 = undefined;
    @memcpy(&seed, bytes[magic.len + 20 ..][0..32]);
    @memcpy(&public_key, bytes[magic.len + 52 ..][0..32]);
    const derived_public = format.verifier(&seed) catch return error.InvalidRootSigningIdentity;
    if (!std.mem.eql(u8, &public_key, &derived_public)) return error.InvalidRootSigningIdentity;
    return .{ .root_incarnation = root_incarnation, .seed = seed, .public_key = public_key };
}

test "root signing identity survives reopen, rotates with root, and rejects corruption" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const first_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/signing-a", .{tmp.sub_path});
    defer alloc.free(first_path);
    const second_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/signing-b", .{tmp.sub_path});
    defer alloc.free(second_path);
    const public = try loadOrCreatePublic(alloc, std.testing.io, first_path);
    const first = try loadOrCreate(alloc, std.testing.io, first_path);
    try std.testing.expectEqualDeep(PublicIdentity{ .root_incarnation = first.root_incarnation, .public_key = first.public_key }, public);
    try std.testing.expectEqualDeep(public, try loadPublic(alloc, std.testing.io, first_path));
    const checkpoint = try checkpointPathAlloc(alloc, first_path);
    defer alloc.free(checkpoint);
    const competing = try newState(.ed25519, std.testing.io, first.root_incarnation);
    try std.testing.expectError(error.PathAlreadyExists, writePath(.ed25519, alloc, std.testing.io, checkpoint, &competing));
    const reopened = try load(alloc, std.testing.io, first_path);
    try std.testing.expectEqualDeep(first, reopened);
    const second = try loadOrCreate(alloc, std.testing.io, second_path);
    try std.testing.expect(first.root_incarnation != second.root_incarnation);
    try std.testing.expect(!std.mem.eql(u8, &first.public_key, &second.public_key));
    const message = "initial-fk-retirement-ticket";
    const signature = try first.sign(message);
    try verify(first.public_key, message, signature);
    try std.testing.expectError(error.SignatureVerificationFailed, verify(second.public_key, message, signature));
    var corrupt = encode(.ed25519, &first);
    corrupt[magic.len + 20] ^= 1;
    try std.testing.expectError(error.InvalidRootSigningIdentity, decode(.ed25519, &corrupt));
}

test "root signing identity recovers an interrupted temporary checkpoint" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/interrupted-signing", .{tmp.sub_path});
    defer alloc.free(path);
    const root = try root_identity.loadOrCreate(alloc, std.testing.io, path);
    const checkpoint = try checkpointPathAlloc(alloc, path);
    defer alloc.free(checkpoint);
    const stale = try std.fmt.allocPrint(alloc, "{s}.tmp-{x}", .{ checkpoint, root.incarnation });
    defer alloc.free(stale);
    {
        const file = try fs_paths.createFilePortable(std.testing.io, stale, .{ .exclusive = true, .permissions = privateFilePermissions() });
        file.close(std.testing.io);
    }
    const state = try loadOrCreate(alloc, std.testing.io, path);
    try std.testing.expectEqual(root.incarnation, state.root_incarnation);
    try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().openFile(std.testing.io, stale, .{}));
    try std.testing.expectEqualDeep(state, try load(alloc, std.testing.io, path));
}

test "root signing identity refuses a world-readable restored checkpoint" {
    if (comptime @import("builtin").os.tag == .windows) return;
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/permissive-signing", .{tmp.sub_path});
    defer alloc.free(path);
    _ = try loadOrCreate(alloc, std.testing.io, path);
    const checkpoint = try checkpointPathAlloc(alloc, path);
    defer alloc.free(checkpoint);
    try std.Io.Dir.cwd().setFilePermissions(std.testing.io, checkpoint, @fromBackingInt(0o644), .{});
    try std.testing.expectError(error.InsecureRootSigningIdentity, load(alloc, std.testing.io, path));
    try std.testing.expectError(error.InsecureRootSigningIdentity, loadPublic(alloc, std.testing.io, path));
    try std.testing.expectError(error.InsecureRootSigningIdentity, loadOrCreatePublic(alloc, std.testing.io, path));
}

test "root signing identity refuses a symlinked checkpoint" {
    if (comptime @import("builtin").os.tag == .windows) return;
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const source_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/source-root", .{tmp.sub_path});
    defer alloc.free(source_path);
    const target_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/target-root", .{tmp.sub_path});
    defer alloc.free(target_path);
    _ = try loadOrCreate(alloc, std.testing.io, source_path);
    _ = try root_identity.loadOrCreate(alloc, std.testing.io, target_path);
    const target_checkpoint = try checkpointPathAlloc(alloc, target_path);
    defer alloc.free(target_checkpoint);
    const source_checkpoint = try checkpointPathAlloc(alloc, source_path);
    defer alloc.free(source_checkpoint);
    try std.Io.Dir.cwd().symLink(std.testing.io, source_checkpoint, target_checkpoint, .{});
    try std.testing.expectError(error.SymLinkLoop, load(alloc, std.testing.io, target_path));
}

test "preparing a PQ root preserves the legacy checkpoint and reloads the same independent key" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try tmp.dir.realPathFileAlloc(io, ".", alloc);
    defer alloc.free(path);
    const legacy = try loadOrCreate(alloc, io, path);
    try std.testing.expect(try loadPqIdentity(alloc, io, path, legacy.root_incarnation) == null);
    const pq = try preparePqIdentity(alloc, io, path);
    try std.testing.expectEqual(legacy.root_incarnation, pq.root_incarnation);
    try std.testing.expect(!std.mem.eql(u8, &legacy.seed, &pq.seed));
    try std.testing.expectEqualDeep(legacy, try load(alloc, io, path));
    try std.testing.expectEqualDeep(pq, try preparePqIdentity(alloc, io, path));
    try std.testing.expectEqualDeep(pq, (try loadPqIdentity(alloc, io, path, legacy.root_incarnation)).?);
    try std.testing.expectError(error.RootSigningIdentityRootChanged, loadPqIdentity(alloc, io, path, legacy.root_incarnation ^ 1));
    const old_path = try checkpointPathAlloc(alloc, path);
    defer alloc.free(old_path);
    try std.testing.expectError(error.InvalidRootSigningIdentity, loadPath(.mldsa87, io, old_path, pq.root_incarnation));

    const pq_path = try std.fs.path.join(alloc, &.{ path, "root_signing_identity.v2.checkpoint" });
    defer alloc.free(pq_path);
    const file = try std.Io.Dir.cwd().openFile(io, pq_path, .{ .mode = .read_write });
    defer file.close(io);
    try file.writePositionalAll(io, "x", encoded_len);
    try std.testing.expectError(error.InvalidRootSigningIdentity, loadPqIdentity(alloc, io, path, pq.root_incarnation));
    try std.testing.expectError(error.InvalidRootSigningIdentity, preparePqIdentity(alloc, io, path));
    try file.setLength(io, encoded_len - 1);
    try std.testing.expectError(error.InvalidRootSigningIdentity, loadPqIdentity(alloc, io, path, pq.root_incarnation));
    try std.testing.expectEqualDeep(legacy, try load(alloc, io, path));
}

test "PQ root proof binds the enrolled verifier, message, and purpose" {
    const seed: [32]u8 = @splat(7);
    const public = (try MLDSA87.KeyPair.generateDeterministic(seed)).public_key.toBytes();
    const other_public = (try MLDSA87.KeyPair.generateDeterministic(@splat(8))).public_key.toBytes();
    const root: PqIdentity = .{ .root_incarnation = 19, .seed = seed, .key_id = pqKeyId(&public) };
    const message = "checkpoint proof";
    const context = "antfly/test/checkpoint/v1";
    const signed = try root.sign(message, context);
    var carried: PqPublicKey = undefined;
    const second = try root.signWithPublic(message, context, &carried);
    try std.testing.expectEqualSlices(u8, &public, &carried);
    try std.testing.expectEqualSlices(u8, &signed, &second);
    try verifyPq(&public, message, context, &signed);
    try std.testing.expectError(error.SignatureVerificationFailed, verifyPq(&public, "modified checkpoint", context, &signed));
    try std.testing.expectError(error.SignatureVerificationFailed, verifyPq(&public, message, "antfly/test/retirement/v1", &signed));
    try std.testing.expectError(error.SignatureVerificationFailed, verifyPq(&other_public, message, context, &signed));
    var wrong_root = root;
    wrong_root.key_id = pqKeyId(&other_public);
    try std.testing.expectError(error.InvalidRootSigningIdentity, wrong_root.sign(message, context));
    carried = other_public;
    try std.testing.expectError(error.InvalidRootSigningIdentity, wrong_root.signWithPublic(message, context, &carried));
    try std.testing.expectEqualSlices(u8, &other_public, &carried);
}
