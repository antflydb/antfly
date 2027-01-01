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

//! Verify wrapping dependencies in retained managed Raft snapshots, selection
//! records, and rotation captures without materializing plaintext files.

const std = @import("std");
const record_reader = @import("antfly-json").records;
const local = @import("antfly_local_sources");
const snapshot = @import("snapshot_payload_encryption.zig");
const store = @import("snapshot_payload_store.zig");
const checkpoint = @import("../../data/storage/managed_apply_snapshot.zig");
const cohort_selection = @import("../../data/cohort_selection.zig");
const managed_file = @import("../../metadata/managed_table_file.zig");
const codec = local.storage_encrypted_backup;
const record = local.common_secret_record;
const Sha256 = std.crypto.hash.sha2.Sha256;
const A = std.mem.Allocator;

const Published = @import("../../storage/snapshot_files.zig").Published;
const KeyringPin = checkpoint.KeyringPin;
const Wrapper = @import("retained_dependency.zig");
const single = Wrapper.authenticated;
const stream = Wrapper.stream;

pub const Snapshot = struct {
    sha256: [32]u8,
    snapshot: Wrapper,
    manifest: Wrapper,
    projection: Wrapper,
    primary: Wrapper,

    pub const roles = .{ "snapshot", "manifest", "projection", "primary" };
};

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
    return verifyInto(a, io, input, .json, a);
}

/// Retain only identity strings in the scan arena. Cipher names are static.
/// The file, decoder and authenticated plaintext remain scratch-owned.
pub fn verifyRetained(a: A, io: std.Io, input: Input, arena: A) !Snapshot {
    return verifyInto(a, io, input, .inventory, arena);
}

fn verifyInto(a: A, io: std.Io, input: Input, comptime output: enum { json, inventory }, arena: A) !if (output == .json) []u8 else Snapshot {
    try local.common_secret_contract.validateName(input.owner);
    const published = try Published.openFile(io, .cwd(), input.path, input.max_bytes, error.InvalidSnapshot);
    const file = published.file;
    defer file.close(io);
    const directory_keys = try KeyringPin.capture(io, input.keyring);
    const transfer_keys = try KeyringPin.capture(io, input.transfer_keyring);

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
    const projection_identity = try authority.cohortProjectionIdentity(input.cut, &projection_key);
    const projection = try verifyComponent(a, &body.interface, manifest.projection, authority.provider, projection_identity);
    defer projection.deinit(a);
    var primary_key: [224]u8 = undefined;
    const primary_identity = try authority.cohortPrimaryIdentity(input.cut, &primary_key);
    const primary = try verifyComponent(a, &body.interface, manifest.primary, authority.provider, primary_identity);
    defer primary.deinit(a);
    try body.finish();
    try published.requireCurrent(io, .cwd());
    try directory_keys.check(io);
    try transfer_keys.check(io);

    var verified = Snapshot{
        .sha256 = audit.hasher.finalResult(),
        .snapshot = stream(.raft_snapshot, body.opened.envelope.dependency(), body.opened.cipher.suite.name()),
        .manifest = single(.raft_manifest, manifest_record),
        .projection = stream(.raft_projection, .{ .identity = projection_identity, .key_id = projection.wrapping_key_id, .cipher = projection.envelope_cipher }, cipherName(projection.cipher)),
        .primary = stream(.raft_primary, .{ .identity = primary_identity, .key_id = primary.wrapping_key_id, .cipher = primary.envelope_cipher }, cipherName(primary.cipher)),
    };
    if (output == .inventory) {
        inline for (Snapshot.roles) |role| {
            const part = &@field(verified, role);
            part.dependency = try part.dependency.dupe(arena);
        }
        return verified;
    }
    return std.json.Stringify.valueAlloc(a, .{
        .format = "raft_cohort_snapshot",
        .sha256 = std.fmt.bytesToHex(verified.sha256, .lower),
        .owner = input.owner,
        .group = input.cut.group,
        .index = input.cut.index,
        .term = input.cut.term,
        .donor = input.cut.donor,
        .cohort = std.fmt.bytesToHex(input.cut.cohort, .lower),
        .scope = std.fmt.bytesToHex(input.scope, .lower),
        .snapshot = verified.snapshot,
        .manifest = verified.manifest,
        .projection = verified.projection,
        .primary = verified.primary,
    }, .{});
}

pub const SelectionInput = struct {
    path: []const u8,
    keyring: []const u8,
    binding: cohort_selection.Binding,
    max_bytes: u64,
};

pub fn verifySelection(a: A, io: std.Io, input: SelectionInput) ![]u8 {
    const artifact = try Artifact.open(io, .cwd(), input.path);
    defer artifact.file.close(io);
    const keys = try KeyringPin.capture(io, input.keyring);
    const encoded = try Artifact.read(artifact, a, io, @min(input.max_bytes, cohort_selection.max_bytes));
    defer a.free(encoded);
    var ring: local.common_secret_keyring.Keyring = .{ .alloc = a, .io = io, .path = input.keyring };
    const value = try input.binding.open(a, ring.provider(), encoded);
    const envelope = try record.decode(encoded);
    try artifact.requireCurrent(io, .cwd());
    try keys.check(io);

    return std.json.Stringify.valueAlloc(a, .{
        .format = "raft_cohort_selection",
        .sha256 = std.fmt.bytesToHex(digest(encoded), .lower),
        .group = input.binding.group,
        .enrollment = std.fmt.bytesToHex(input.binding.enrollment, .lower),
        .cohort = std.fmt.bytesToHex(input.binding.cohort, .lower),
        .file_id = std.fmt.bytesToHex(input.binding.file_id, .lower),
        .phase = if (value.rotation_fence == null) "selected" else "fenced",
        .index = value.cut.index,
        .term = value.cut.term,
        .manifest_sha256 = std.fmt.bytesToHex(value.manifest_sha256, .lower),
        .rotation_sequence = if (value.rotation) |rotation| rotation.sequence else null,
        .selection = single(.raft_selection, envelope),
    }, .{});
}

pub const CaptureInput = struct {
    path: []const u8,
    keyring: []const u8,
    cut: checkpoint.CohortCut,
    scope: [16]u8,
    sequence: u64,
    max_bytes: u64,
};

pub fn verifyCapture(a: A, io: std.Io, input: CaptureInput) ![]u8 {
    const dir = try std.Io.Dir.cwd().openDir(io, input.path, .{ .follow_symlinks = false });
    defer dir.close(io);
    const intent_file = try Artifact.open(io, dir, "rotation.json");
    defer intent_file.file.close(io);
    const manifest_file = try Artifact.open(io, dir, "cohort.manifest");
    defer manifest_file.file.close(io);
    const projection_file = try Artifact.open(io, dir, "projection.afe");
    defer projection_file.file.close(io);
    const primary_file = try Artifact.open(io, dir, "primary.afe");
    defer primary_file.file.close(io);
    var remaining = input.max_bytes;
    for ([_]Published{ intent_file, manifest_file, projection_file, primary_file }) |part| {
        if (part.before.size > remaining) return error.SnapshotPayloadTooLarge;
        remaining -= part.before.size;
    }

    const keys = try KeyringPin.capture(io, input.keyring);
    const intent_bytes = try Artifact.read(intent_file, a, io, managed_file.max_command_bytes);
    defer a.free(intent_bytes);
    const parsed = try record_reader.parseFromSlice(managed_file.Rotation, a, intent_bytes, .{});
    defer parsed.deinit();
    const intent = parsed.value;
    const manifest_limit = store.max_application_manifest_bytes;
    const sealed_manifest = try Artifact.read(manifest_file, a, io, manifest_limit);
    defer a.free(sealed_manifest);
    const manifest_hash = digest(sealed_manifest);
    try intent.requireLocalCapture(input.sequence, input.cut.term, input.cut.index, manifest_hash);

    var ring: local.common_secret_keyring.Keyring = .{ .alloc = a, .io = io, .path = input.keyring };
    const authority: checkpoint.Authority = .{ .scope = input.scope, .provider = ring.provider() };
    const manifest = try authority.openCohortManifest(a, input.cut, sealed_manifest);
    if (projection_file.before.size != manifest.projection.bytes or primary_file.before.size != manifest.primary.bytes)
        return error.SnapshotPayloadSizeMismatch;
    const manifest_record = try record.decode(sealed_manifest);

    var projection_key: [96]u8 = undefined;
    var primary_key: [224]u8 = undefined;
    var buffer: [32 * 1024]u8 = undefined;
    var projection_reader = projection_file.file.reader(io, &buffer);
    const projection_identity = try authority.cohortProjectionIdentity(input.cut, &projection_key);
    const projection = try verifyComponent(a, &projection_reader.interface, manifest.projection, authority.provider, projection_identity);
    defer projection.deinit(a);
    var primary_reader = primary_file.file.reader(io, &buffer);
    const primary_identity = try authority.cohortPrimaryIdentity(input.cut, &primary_key);
    const primary = try verifyComponent(a, &primary_reader.interface, manifest.primary, authority.provider, primary_identity);
    defer primary.deinit(a);
    // The whole capture may have been replaced while every descriptor
    // in the original directory still points to a valid generation.
    const selected = try std.Io.Dir.cwd().openDir(io, input.path, .{ .follow_symlinks = false });
    defer selected.close(io);
    for ([_]Published{ intent_file, manifest_file, projection_file, primary_file }) |part| try part.requireCurrent(io, selected);
    try keys.check(io);

    var generation = Sha256.init(.{});
    generation.update("antfly/raft/retained-rotation-capture/v1\x00");
    generation.update(&digest(intent_bytes));
    generation.update(&manifest_hash);
    generation.update(&manifest.projection.sha256);
    generation.update(&manifest.primary.sha256);
    return std.json.Stringify.valueAlloc(a, .{
        .format = "raft_rotation_capture",
        .sha256 = std.fmt.bytesToHex(generation.finalResult(), .lower),
        .group = input.cut.group,
        .index = input.cut.index,
        .term = input.cut.term,
        .donor = input.cut.donor,
        .cohort = std.fmt.bytesToHex(input.cut.cohort, .lower),
        .scope = std.fmt.bytesToHex(input.scope, .lower),
        .sequence = input.sequence,
        .manifest = single(.raft_manifest, manifest_record),
        .projection = stream(.raft_projection, .{ .identity = projection_identity, .key_id = projection.wrapping_key_id, .cipher = projection.envelope_cipher }, cipherName(projection.cipher)),
        .primary = stream(.raft_primary, .{ .identity = primary_identity, .key_id = primary.wrapping_key_id, .cipher = primary.envelope_cipher }, cipherName(primary.cipher)),
    }, .{});
}

const Artifact = struct {
    fn open(io: std.Io, dir: std.Io.Dir, path: []const u8) !Published {
        return Published.openFile(io, dir, path, null, error.InvalidSnapshot);
    }

    fn read(self: Published, a: A, io: std.Io, max_bytes: u64) ![]u8 {
        if (self.before.size == 0 or self.before.size > max_bytes) return error.SnapshotPayloadTooLarge;
        const bytes = try a.alloc(u8, @intCast(self.before.size));
        errdefer a.free(bytes);
        if (try self.file.readPositionalAll(io, bytes, 0) != bytes.len) return error.SnapshotPayloadSizeMismatch;
        return bytes;
    }
};

fn digest(bytes: []const u8) [32]u8 {
    var result: [32]u8 = undefined;
    Sha256.hash(bytes, &result, .{});
    return result;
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

pub fn cipherName(cipher: anytype) []const u8 {
    return switch (cipher) {
        .aes256_gcm => "aes256-gcm",
    };
}

fn expectDependency(part: std.json.ObjectMap, role: []const u8) !void {
    const dep = part.get("key_dependency").?.object;
    try std.testing.expectEqualStrings(part.get("wrapping_key_id").?.string, dep.get("key_reference").?.string);
    try std.testing.expectEqualStrings((part.get("envelope_cipher") orelse part.get("cipher").?).string, dep.get("cipher").?.string);
    try std.testing.expect(std.mem.startsWith(u8, dep.get("role").?.string, "raft_"));
    try std.testing.expectEqualStrings(role, dep.get("role").?.string[5..]);
    try std.testing.expect(dep.get("member").?.string.len != 0);
}

fn checkPackagedSnapshot(input: Input, expected: ?[]const u8) !void {
    const cli = @import("antfly_platform").env.getenvSlice("ANTFLY_RETAINED_TEST_CLI") orelse return;
    const a = std.testing.allocator;
    var arguments: [4][20]u8 = undefined;
    const result = try std.process.run(a, std.testing.io, .{
        .argv = &.{
            cli,
            "storage",
            "verify-raft-cohort-snapshot",
            input.path,
            input.owner,
            input.keyring,
            input.transfer_keyring,
            try std.fmt.bufPrint(&arguments[0], "{d}", .{input.cut.group}),
            try std.fmt.bufPrint(&arguments[1], "{d}", .{input.cut.term}),
            try std.fmt.bufPrint(&arguments[2], "{d}", .{input.cut.index}),
            try std.fmt.bufPrint(&arguments[3], "{d}", .{input.cut.donor}),
            &std.fmt.bytesToHex(input.cut.cohort, .lower),
            &std.fmt.bytesToHex(input.scope, .lower),
        },
        .timeout = .{ .duration = .{ .raw = .fromSeconds(30), .clock = .awake } },
    });
    defer a.free(result.stdout);
    defer a.free(result.stderr);
    try std.testing.expect(result.term == .exited);
    if (expected) |report| {
        try std.testing.expectEqual(0, result.term.exited);
        try std.testing.expectEqualStrings(report, std.mem.trimEnd(u8, result.stdout, "\r\n"));
    } else {
        try std.testing.expect(result.term.exited != 0);
        try std.testing.expectEqual(0, result.stdout.len);
    }
    std.debug.print("packaged retained cohort {s} verified\n", .{if (expected == null) "rejection" else "inventory"});
}

test "retained cohort snapshot authenticates the selected generation before reporting" {
    const t = std.testing;
    const io = t.io;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.createDir(io, "old", .default_dir);
    try tmp.dir.createDir(io, "selected", .default_dir);
    const old = try tmp.dir.openDir(io, "old", .{});
    defer old.close(io);
    const selected = try tmp.dir.openDir(io, "selected", .{});
    defer selected.close(io);
    const artifact = "cohort.manifest";
    const contents = "same contents";
    try old.writeFile(io, .{ .sub_path = artifact, .data = contents });
    try selected.writeFile(io, .{ .sub_path = artifact, .data = contents });
    const published = try Artifact.open(io, old, artifact);
    defer published.file.close(io);
    try published.requireCurrent(io, old);
    // Reopening a replaced directory finds the same bytes under a new
    // inode. The old file handle alone cannot detect that replacement.
    try t.expectError(error.SourceFileChanged, published.requireCurrent(io, selected));
    try t.expectError(error.InvalidSnapshot, Artifact.open(io, tmp.dir, "selected"));
    try t.expectError(error.SnapshotPayloadTooLarge, Published.openFile(io, old, artifact, contents.len - 1, error.InvalidSnapshot));

    if (@import("builtin").os.tag != .windows) {
        // Checkpoint names are not aliases. Mounted provider names can be
        // symlinks, but swapping their destination still invalidates a scan.
        try tmp.dir.symLink(io, "old/cohort.manifest", "current", .{});
        try t.expectError(error.InvalidSnapshot, Artifact.open(io, tmp.dir, "current"));
        const root = try tmp.dir.realPathFileAlloc(io, ".", t.allocator);
        defer t.allocator.free(root);
        const path = try std.fs.path.join(t.allocator, &.{ root, "current" });
        defer t.allocator.free(path);
        const keys = try KeyringPin.capture(io, path);
        try keys.check(io);
        try tmp.dir.symLink(io, "selected/cohort.manifest", "next", .{});
        try tmp.dir.rename("next", tmp.dir, "current", io);
        try t.expectError(error.SourceFileChanged, keys.check(io));
    }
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
        const capture_intent: managed_file.Rotation = .{
            .sequence = 2,
            .predecessor_sha256 = @splat(1),
            .cut_term = input.cut.term,
            .cut_index = input.cut.index,
            .manifest_sha256 = digest(sealed),
            .wrapping_sha256 = try managed_file.Rotation.wrappingDigest("next-disk", "next-field"),
            .resume_cutover = true,
            .confirm_selection = true,
            .live = true,
            .local_capture = true,
            .wrapping_key_refs = try managed_file.RotationWrappingKeyRefs.init("next-disk", "next-field"),
        };
        const intent_bytes = try std.json.Stringify.valueAlloc(a, capture_intent, .{});
        defer a.free(intent_bytes);
        try tmp.dir.writeFile(io, .{ .sub_path = "rotation.json", .data = intent_bytes });
        try tmp.dir.writeFile(io, .{ .sub_path = "cohort.manifest", .data = sealed });
        try tmp.dir.writeFile(io, .{ .sub_path = "projection.afe", .data = projection });
        try tmp.dir.writeFile(io, .{ .sub_path = "primary.afe", .data = primary });
        var capture_input: CaptureInput = .{
            .path = root,
            .keyring = keyring_path,
            .cut = input.cut,
            .scope = input.scope,
            .sequence = capture_intent.sequence,
            .max_bytes = store.max_payload_bytes,
        };

        const file = try tmp.dir.createFile(io, "copy.snap", .{ .read = true, .truncate = true });
        defer file.close(io);
        _ = try snapshot.writeFile(a, io, file, keys, input.cut.index, input.cut.term, Fixture{ .pieces = .{ projection, primary } }, sealed);
        if (damage_primary) {
            try std.testing.expectError(error.InvalidEncryptedBackup, verify(a, io, input));
            try checkPackagedSnapshot(input, null);
            try std.testing.expectError(error.InvalidEncryptedBackup, verifyCapture(a, io, capture_input));
            continue;
        }
        const capture = try verifyCapture(a, io, capture_input);
        defer a.free(capture);
        const capture_report = try std.json.parseFromSlice(std.json.Value, a, capture, .{});
        defer capture_report.deinit();
        for ([_][]const u8{ "manifest", "projection", "primary" }, [_][]const u8{ "manifest-key", "projection-key", "primary-key" }) |role, expected| {
            const part = capture_report.value.object.get(role).?.object;
            try expectDependency(part, role);
            try std.testing.expectEqualStrings(expected, part.get("wrapping_key_id").?.string);
        }
        var capture_digest = Sha256.init(.{});
        capture_digest.update("antfly/raft/retained-rotation-capture/v1\x00");
        for ([_][]const u8{ intent_bytes, sealed, projection, primary }) |piece| capture_digest.update(&digest(piece));
        try std.testing.expectEqualStrings(&std.fmt.bytesToHex(capture_digest.finalResult(), .lower), capture_report.value.object.get("sha256").?.string);
        capture_input.sequence += 1;
        try std.testing.expectError(error.InvalidManagedApplyIdentity, verifyCapture(a, io, capture_input));

        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const retained = try verifyRetained(a, io, input, arena.allocator());
        const report = try verify(a, io, input);
        defer a.free(report);
        try checkPackagedSnapshot(input, report);
        const parsed = try std.json.parseFromSlice(std.json.Value, a, report, .{});
        defer parsed.deinit();
        for ([_][]const u8{ "snapshot", "manifest", "projection", "primary" }, [_][]const u8{ "snapshot-key", "manifest-key", "projection-key", "primary-key" }) |kind, expected| {
            const result = parsed.value.object.get(kind).?.object;
            try expectDependency(result, kind);
            try std.testing.expectEqualStrings(expected, result.get("wrapping_key_id").?.string);
        }
        try std.testing.expectEqualStrings(&std.fmt.bytesToHex(retained.sha256, .lower), parsed.value.object.get("sha256").?.string);
        inline for (Snapshot.roles) |role| {
            const located = @field(retained, role).located(role, "copy.snap");
            const encoded_part = try std.json.Stringify.valueAlloc(a, located, .{});
            defer a.free(encoded_part);
            const decoded = try std.json.parseFromSlice(std.json.Value, a, encoded_part, .{});
            defer decoded.deinit();
            const part = decoded.value.object;
            try expectDependency(part, role);
            try std.testing.expectEqualStrings(role, part.get("role").?.string);
            try std.testing.expectEqualStrings("copy.snap", part.get("path").?.string);
            try std.testing.expectEqualStrings(parsed.value.object.get(role).?.object.get("wrapping_key_id").?.string, part.get("wrapping_key_id").?.string);
        }
        const bytes = try tmp.dir.readFileAlloc(io, "copy.snap", a, .limited(2 * 1024 * 1024));
        defer a.free(bytes);
        try std.testing.expectEqualStrings(&std.fmt.bytesToHex(Fixture.describe(bytes).sha256, .lower), parsed.value.object.get("sha256").?.string);
        var wrong = input;
        wrong.cut.donor += 1;
        try std.testing.expectError(error.CorruptInput, verify(a, io, wrong));
    }
}

test "retained cohort selection binds the actual wrapper and validated fence" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    const keyring = try std.fs.path.join(a, &.{ root, "keys.json" });
    defer a.free(keyring);
    const path = try std.fs.path.join(a, &.{ root, "retained.afse" });
    defer a.free(path);
    try tmp.dir.writeFile(io, .{ .sub_path = "keys.json", .data =
        \\{"active":"next-key","keys":[
        \\{"id":"next-key","key":"0101010101010101010101010101010101010101010101010101010101010101"},
        \\{"id":"old-key","key":"0202020202020202020202020202020202020202020202020202020202020202","cipher":"aes256-gcm"}]}
    });
    const input: SelectionInput = .{
        .path = path,
        .keyring = keyring,
        .binding = .{ .group = 16385, .enrollment = @splat(6), .cohort = @splat(7), .file_id = @splat(8) },
        .max_bytes = cohort_selection.max_bytes,
    };
    var ring: local.common_secret_keyring.Keyring = .{ .alloc = a, .io = io, .path = keyring, .wrapping_key_id = "old-key" };
    const previous: cohort_selection.CohortSelection = .{
        .cut = .{ .group = input.binding.group, .index = 19, .term = 3, .donor = 6, .cohort = input.binding.cohort },
        .manifest_sha256 = @splat(17),
    };
    var candidate = previous;
    candidate.cut.index = 21;
    candidate.rotation = .{ .sequence = 1, .wrapping_sha256 = @splat(18) };
    var value: cohort_selection.CohortSelectionRecord = .init(candidate, .{
        .previous = previous,
        .recipient_state = .{ .current_term = 3, .commit_index = 21, .voted_for = 7 },
    });
    var identity: [224]u8 = undefined;
    for ([_]bool{ true, false }) |valid| {
        if (!valid) value.rotation_fence.?.recipient_state.commit_index = 20;
        const plain = try std.json.Stringify.valueAlloc(a, value, .{ .emit_null_optional_fields = false });
        defer a.free(plain);
        const sealed = try record.seal(a, io, ring.provider(), try input.binding.identity(&identity), plain);
        defer a.free(sealed);
        try tmp.dir.writeFile(io, .{ .sub_path = "retained.afse", .data = sealed });
        if (!valid) {
            try std.testing.expectError(error.InvalidManagedApplyIdentity, verifySelection(a, io, input));
            continue;
        }
        const report = try verifySelection(a, io, input);
        defer a.free(report);
        const parsed = try std.json.parseFromSlice(std.json.Value, a, report, .{});
        defer parsed.deinit();
        const object = parsed.value.object;
        try std.testing.expectEqualStrings("fenced", object.get("phase").?.string);
        try expectDependency(object.get("selection").?.object, "selection");
        try std.testing.expectEqualStrings("old-key", object.get("selection").?.object.get("wrapping_key_id").?.string);
        try std.testing.expectEqualStrings(&std.fmt.bytesToHex(digest(sealed), .lower), object.get("sha256").?.string);
        var wrong = input;
        wrong.binding.enrollment[0] ^= 1;
        try std.testing.expectError(error.CorruptInput, verifySelection(a, io, wrong));
    }
}
