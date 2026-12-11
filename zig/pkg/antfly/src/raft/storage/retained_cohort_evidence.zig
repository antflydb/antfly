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
//! Verify the complete wrapping-key dependency chain of one retained managed
//! Raft snapshot without materializing the projection or primary archive.

const std = @import("std");
const local = @import("antfly_local_sources");
const snapshot = @import("snapshot_payload_encryption.zig");
const store = @import("snapshot_payload_store.zig");
const checkpoint = @import("../../data/storage/managed_apply_snapshot.zig");
const codec = local.storage_encrypted_backup;
const record = local.common_secret_record;
const Sha256 = std.crypto.hash.sha2.Sha256;
const A = std.mem.Allocator;

pub const Input = struct {
    path: []const u8,
    owner: []const u8,
    keyring: []const u8,
    transfer_keyring: []const u8,
    cut: checkpoint.CohortCut,
    scope: [16]u8,
    max_bytes: u64,
};

pub fn verify(a: A, io: std.Io, input: Input) ![]u8 {
    try local.common_secret_contract.validateName(input.owner);
    const file = try std.Io.Dir.cwd().openFile(io, input.path, .{ .follow_symlinks = false, .allow_directory = false });
    defer file.close(io);
    const before = try file.stat(io);
    if (before.kind != .file) return error.InvalidSnapshot;
    if (before.size > input.max_bytes) return error.SnapshotPayloadTooLarge;

    var audit: snapshot.CiphertextAudit = .{};
    var opened = try snapshot.Open.initAudited(a, file, io, input.cut.index, input.cut.term, .{
        .owner = input.owner,
        .keyring_path = input.keyring,
    }, &audit);
    var transferred = false;
    defer if (!transferred) opened.deinit();
    const sealed_manifest = try opened.manifest(a);
    defer a.free(sealed_manifest);
    var transfer: local.common_secret_keyring.Keyring = .{ .alloc = a, .io = io, .path = input.transfer_keyring };
    const authority: checkpoint.Authority = .{ .scope = input.scope, .provider = transfer.provider() };
    const manifest = try authority.openCohortManifest(a, input.cut, sealed_manifest);
    if (opened.h.receipt.payload_len != manifest.projection.bytes + manifest.primary.bytes) return error.InvalidSnapshot;
    const manifest_record = try record.decode(sealed_manifest);

    const body = try snapshot.BodyReader.fromOpened(a, opened, sealed_manifest, .{});
    transferred = true;
    defer body.deinit();
    var projection_key: [96]u8 = undefined;
    const projection = try verifyComponent(a, &body.interface, manifest.projection, authority.provider, try authority.cohortProjectionIdentity(input.cut, &projection_key));
    defer projection.deinit(a);
    var primary_key: [224]u8 = undefined;
    const primary = try verifyComponent(a, &body.interface, manifest.primary, authority.provider, try authority.cohortPrimaryIdentity(input.cut, &primary_key));
    defer primary.deinit(a);
    try body.finish();
    if (!sameVersion(before, try file.stat(io))) return error.SnapshotPayloadIdentityConflict;

    return std.json.Stringify.valueAlloc(a, .{
        .format = "raft_cohort_snapshot",
        .sha256 = std.fmt.bytesToHex(audit.hasher.finalResult(), .lower),
        .owner = input.owner,
        .group = input.cut.group,
        .index = input.cut.index,
        .term = input.cut.term,
        .donor = input.cut.donor,
        .cohort = std.fmt.bytesToHex(input.cut.cohort, .lower),
        .scope = std.fmt.bytesToHex(input.scope, .lower),
        .snapshot = .{ .wrapping_key_id = audit.keyId(), .cipher = opened.cipher.suite.name() },
        .manifest = .{ .wrapping_key_id = manifest_record.key_id, .cipher = cipherName(manifest_record.cipher) },
        .projection = .{ .wrapping_key_id = projection.wrapping_key_id, .cipher = cipherName(projection.cipher) },
        .primary = .{ .wrapping_key_id = primary.wrapping_key_id, .cipher = cipherName(primary.cipher) },
    }, .{});
}

fn verifyComponent(a: A, input: *std.Io.Reader, component: checkpoint.CohortFile, provider: record.KeyProvider, identity: record.Identity) !codec.Verification {
    var limited = input.limited(.limited64(component.bytes), &.{});
    var buffer: [4096]u8 = undefined;
    var hashed = limited.interface.hashed(Sha256.init(.{}), &buffer);
    const evidence = try codec.verifyScoped(a, provider, &hashed.reader, identity, store.max_payload_bytes);
    errdefer evidence.deinit(a);
    if (limited.remaining != .nothing or !std.crypto.timing_safe.eql([32]u8, hashed.hasher.finalResult(), component.sha256))
        return error.SnapshotPayloadChecksumMismatch;
    return evidence;
}

fn cipherName(cipher: anytype) []const u8 {
    return switch (cipher) {
        .xchacha20_poly1305 => "xchacha20-poly1305",
        .aes256_gcm => "aes256-gcm",
    };
}

fn sameVersion(before: std.Io.File.Stat, after: std.Io.File.Stat) bool {
    return before.inode == after.inode and before.size == after.size and
        std.meta.eql(before.mtime, after.mtime) and std.meta.eql(before.ctime, after.ctime);
}

test "retained cohort snapshot authenticates all four wrapping dependencies" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    const keyring_path = try std.fs.path.join(a, &.{ root, "keys.json" });
    defer a.free(keyring_path);
    const snapshot_path = try std.fs.path.join(a, &.{ root, "copy.snap" });
    defer a.free(snapshot_path);
    try tmp.dir.writeFile(io, .{ .sub_path = "keys.json", .data =
        \\{"active":"snapshot-key","keys":[
        \\{"id":"snapshot-key","key":"0101010101010101010101010101010101010101010101010101010101010101"},
        \\{"id":"manifest-key","key":"0202020202020202020202020202020202020202020202020202020202020202","cipher":"aes256-gcm"},
        \\{"id":"projection-key","key":"0303030303030303030303030303030303030303030303030303030303030303"},
        \\{"id":"primary-key","key":"0404040404040404040404040404040404040404040404040404040404040404"}]}
    });
    const Fixture = struct {
        pieces: [2][]const u8,

        pub fn len(self: @This()) u64 {
            return self.pieces[0].len + self.pieces[1].len;
        }

        pub fn writeTo(self: @This(), out: *std.Io.Writer) !void {
            for (self.pieces) |piece| try out.writeAll(piece);
        }

        fn seal(a_: A, io_: std.Io, provider: record.KeyProvider, identity: record.Identity, plain: []const u8) ![]u8 {
            var out = std.Io.Writer.Allocating.init(a_);
            defer out.deinit();
            var writer = try codec.Sealer.initScoped(a_, io_, provider, identity, "manifest", &out.writer);
            defer writer.deinit(a_);
            try writer.interface.writeAll(plain);
            try writer.finish();
            return out.toOwnedSlice();
        }

        fn describe(bytes: []const u8) checkpoint.CohortFile {
            var sha: [32]u8 = undefined;
            Sha256.hash(bytes, &sha, .{});
            return .{ .bytes = bytes.len, .sha256 = sha };
        }
    };
    const input: Input = .{
        .path = snapshot_path,
        .owner = "local-consensus-wal",
        .keyring = keyring_path,
        .transfer_keyring = keyring_path,
        .cut = .{ .group = 12345, .index = 27, .term = 8, .donor = 7, .cohort = @splat(9) },
        .scope = @splat(7),
        .max_bytes = store.max_payload_bytes,
    };
    var ring: local.common_secret_keyring.Keyring = .{ .alloc = a, .io = io, .path = keyring_path };
    const authority: checkpoint.Authority = .{ .scope = input.scope, .provider = ring.provider() };
    var projection_identity: [96]u8 = undefined;
    var primary_identity: [224]u8 = undefined;
    var projection_keys = ring;
    projection_keys.wrapping_key_id = "projection-key";
    var primary_keys = ring;
    primary_keys.wrapping_key_id = "primary-key";
    const projection = try Fixture.seal(a, io, projection_keys.provider(), try authority.cohortProjectionIdentity(input.cut, &projection_identity), "projection");
    defer a.free(projection);
    const primary = try Fixture.seal(a, io, primary_keys.provider(), try authority.cohortPrimaryIdentity(input.cut, &primary_identity), &(@as([70000]u8, @splat(19))));
    defer a.free(primary);
    ring.wrapping_key_id = "manifest-key";
    const keys: snapshot.Config = .{ .owner = input.owner, .keyring_path = keyring_path };
    for ([_]bool{ false, true }) |damage_primary| {
        if (damage_primary) primary[primary.len - 1] ^= 1;
        const sealed = try authority.sealCohortManifest(a, io, .{
            .cut = input.cut,
            .primary_receipt = null,
            .decoder = .{},
            .projection = Fixture.describe(projection),
            .primary = Fixture.describe(primary),
        });
        defer a.free(sealed);
        const file = try tmp.dir.createFile(io, "copy.snap", .{ .read = true, .truncate = true });
        defer file.close(io);
        _ = try snapshot.writeFile(a, io, file, keys, input.cut.index, input.cut.term, Fixture{ .pieces = .{ projection, primary } }, sealed);
        if (damage_primary) {
            try std.testing.expectError(error.InvalidEncryptedBackup, verify(a, io, input));
            continue;
        }
        const report = try verify(a, io, input);
        defer a.free(report);
        const parsed = try std.json.parseFromSlice(std.json.Value, a, report, .{});
        defer parsed.deinit();
        for ([_][]const u8{ "snapshot", "manifest", "projection", "primary" }, [_][]const u8{ "snapshot-key", "manifest-key", "projection-key", "primary-key" }) |kind, expected| {
            const result = parsed.value.object.get(kind).?.object;
            try std.testing.expectEqualStrings(expected, result.get("wrapping_key_id").?.string);
        }
        const bytes = try tmp.dir.readFileAlloc(io, "copy.snap", a, .limited(2 * 1024 * 1024));
        defer a.free(bytes);
        try std.testing.expectEqualStrings(&std.fmt.bytesToHex(Fixture.describe(bytes).sha256, .lower), parsed.value.object.get("sha256").?.string);
        var wrong = input;
        wrong.cut.donor += 1;
        try std.testing.expectError(error.CorruptInput, verify(a, io, wrong));
    }
}
