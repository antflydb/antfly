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
const codec = @import("antfly_local_sources").storage_encrypted_backup;
const Keyring = @import("antfly_local_sources").common_secret_keyring.Keyring;
const record = @import("antfly_local_sources").common_secret_record;

fn unwrapArchiveKey(bytes: []const u8, keyring: *Keyring) !record.SecretBytes {
    var reader: std.Io.Reader = .fixed(bytes);
    const prefix = try reader.takeArray(codec.magic.len + 2);
    try std.testing.expectEqualStrings(codec.magic, prefix[0..codec.magic.len]);
    const id = std.fmt.bytesToHex((try reader.takeArray(16)).*, .lower);
    const size = try reader.takeInt(u32, .little);
    const envelope = try reader.take(size);
    return record.open(std.testing.allocator, keyring.provider(), .{ .scope = "antfly/backup-stream-key/v1", .key = &id, .revision = 1 }, envelope);
}

test "encrypted backup stream binds the scoped reader and retains terminal failure" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "ring", .data =
        \\{"active":"a","keys":[{"id":"a","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });
    const path = try tmp.dir.realPathFileAlloc(io, "ring", a);
    defer a.free(path);
    var ring: Keyring = .{ .alloc = a, .io = io, .path = path };
    const scope: record.Identity = .{ .scope = "snapshot", .key = "replica-a", .revision = 2 };
    var wire: std.Io.Writer.Allocating = .init(a);
    defer wire.deinit();
    var seal = try codec.Sealer.initScoped(a, io, ring.provider(), scope, "receipt", &wire.writer);
    defer seal.deinit(a);
    try seal.interface.writeAll("row");
    try std.testing.expectEqual(@as(u64, 3), seal.plaintextSize());
    try seal.finish();
    try std.testing.expectEqual(@as(u64, 3), seal.plaintextSize());
    var input: std.Io.Reader = .fixed(wire.written());
    try std.testing.expectError(error.CorruptInput, codec.Opener.init(a, ring.provider(), &input, 10));
    input = .fixed(wire.written());
    var wrong = scope;
    wrong.key = "replica-b";
    try std.testing.expectError(error.CorruptInput, codec.Opener.initScoped(a, ring.provider(), &input, wrong, 10));
    input = .fixed(wire.written());
    var open = try codec.Opener.initScoped(a, ring.provider(), &input, scope, 10);
    defer open.deinit(a);
    try std.testing.expectEqualStrings("receipt", open.manifest.bytes);
    try std.testing.expectEqualStrings("row", (try open.nextFrame()).?);
    wire.written()[wire.written().len - 1] ^= 1;
    try std.testing.expectError(error.InvalidEncryptedBackup, open.nextFrame());
    try std.testing.expectError(error.InvalidEncryptedBackup, open.nextFrame());
}

test "encrypted backup stream authenticates every chunk and its end before publication" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const config = "{\"active\":\"offline\",\"keys\":[{\"id\":\"offline\",\"key\":\"abababababababababababababababababababababababababababababababab\"}]}";
    try tmp.dir.writeFile(io, .{ .sub_path = "recovery.json", .data = config });
    const path = try tmp.dir.realPathFileAlloc(io, "recovery.json", alloc);
    defer alloc.free(path);
    var keyring: Keyring = .{ .alloc = alloc, .io = io, .path = path };
    const data = try alloc.alloc(u8, 600 * 1024);
    defer alloc.free(data);
    @memset(data, 0x71);
    for (std.enums.values(codec.Cipher)) |cipher| {
        for ([_][]const u8{ "", "a single frame", data }) |plain| {
            var input: std.Io.Reader = .fixed(plain);
            var encrypted: std.Io.Writer.Allocating = .init(alloc);
            defer encrypted.deinit();
            var issued = try codec.sealWithCipher(alloc, io, keyring.provider(), cipher, "", &input, &encrypted.writer);
            defer issued.deinit();
            const bytes = encrypted.written();
            var source: std.Io.Reader = .fixed(bytes);
            const checked = try codec.verify(alloc, keyring.provider(), &source, plain.len);
            defer checked.deinit(alloc);
            try std.testing.expect(issued.value.eql(try checked.verifiedFor(issued.value.identity)));
            try std.testing.expectEqualStrings("offline", checked.wrapping_key_id);
            try std.testing.expectEqual(cipher, checked.cipher);
            try std.testing.expectEqual(plain.len, checked.payload_bytes);
            try std.testing.expectEqual(0, checked.manifest_bytes);
            source = .fixed(bytes);
            var output: std.Io.Writer.Allocating = .init(alloc);
            defer output.deinit();
            var manifest = try codec.open(alloc, keyring.provider(), &source, &output.writer, plain.len);
            defer manifest.deinit(alloc);
            try std.testing.expectEqual(@as(usize, 0), manifest.bytes.len);
            try std.testing.expectEqualSlices(u8, plain, output.written());
            source = .fixed(bytes[0 .. bytes.len - 1]);
            try std.testing.expectError(error.EndOfStream, codec.open(alloc, keyring.provider(), &source, &output.writer, plain.len));
            // The tag of the mandatory, zero-length final frame must verify even
            // after the reader has consumed every requested plaintext byte.
            encrypted.writer.buffer[bytes.len - 1] ^= 1;
            source = .fixed(bytes);
            try std.testing.expectError(error.InvalidEncryptedBackup, codec.verify(alloc, keyring.provider(), &source, plain.len));
            source = .fixed(bytes);
            try std.testing.expectError(error.InvalidEncryptedBackup, codec.open(alloc, keyring.provider(), &source, &output.writer, plain.len));
            encrypted.writer.buffer[bytes.len - 1] ^= 1;
            if (plain.len > 512 * 1024) {
                // Both full frames have identical plaintext. Only binding the
                // position to the tag makes the exchange detectable.
                const len_offset = codec.magic.len + 2 + 16;
                const key_len = std.mem.readInt(u32, bytes[len_offset..][0..4], .little);
                const first = len_offset + 4 + key_len + 4 + 16;
                const frame_len: usize = 4 + 16 + 256 * 1024;
                const swapped = try alloc.dupe(u8, bytes);
                defer alloc.free(swapped);
                @memcpy(swapped[first..][0..frame_len], bytes[first + frame_len ..][0..frame_len]);
                @memcpy(swapped[first + frame_len ..][0..frame_len], bytes[first..][0..frame_len]);
                source = .fixed(swapped);
                try std.testing.expectError(error.InvalidEncryptedBackup, codec.open(alloc, keyring.provider(), &source, &output.writer, plain.len));
            }
            if (plain.len > 0) {
                source = .fixed(bytes);
                try std.testing.expectError(error.BackupExpansionLimitExceeded, codec.open(alloc, keyring.provider(), &source, &output.writer, plain.len - 1));
            }
        }
    }
}

test "encrypted backup stream defaults to AES and preserves it on rotation" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const files = @import("antfly_local_sources").common_backup_files;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "keyring", .data =
        \\{"active":"a","keys":[{"id":"a","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    const paths = [_][]const u8{ "keyring", "input.afb", "original.afe", "aes.afe", "rewrapped.afe", "rekeyed.afe" };
    var resolved: [paths.len][]u8 = undefined;
    var allocated: usize = 0;
    defer for (resolved[0..allocated]) |path| a.free(path);
    for (paths, &resolved) |name, *path| {
        path.* = try std.fs.path.join(a, &.{ root, name });
        allocated += 1;
    }
    const body = "ANTFLYB\nplaintext from an archive";
    const companion = "{}";
    try tmp.dir.writeFile(io, .{ .sub_path = paths[1], .data = body });
    try tmp.dir.writeFile(io, .{ .sub_path = "input.afb.manifest.json", .data = companion });
    try files.encrypt(a, io, resolved[1], resolved[2], resolved[0]);
    try files.rekeyWithCipher(a, io, resolved[2], resolved[3], resolved[0], resolved[0], .aes256_gcm);
    try files.rewrap(a, io, resolved[3], resolved[4], resolved[0], resolved[0]);
    try files.rekey(a, io, resolved[4], resolved[5], resolved[0], resolved[0]);

    var previous: ?[32]u8 = null;
    for (resolved[3..], 0..) |path, index| {
        const verified = try files.verify(a, io, path, resolved[0], 4096, 4096);
        defer verified.archive.deinit(a);
        try std.testing.expectEqual(codec.Cipher.aes256_gcm, verified.archive.cipher);
        if (previous) |id| {
            try std.testing.expectEqual(index == 1, std.mem.eql(u8, &id, &verified.archive.stream_id));
        }
        previous = verified.archive.stream_id;
        const fd = try std.Io.Dir.cwd().openFile(io, path, .{});
        defer fd.close(io);
        var ring: Keyring = .{ .alloc = a, .io = io, .path = resolved[0] };
        var pinned = try codec.IndexedFile.init(a, io, fd, ring.provider(), 4096, 4096);
        defer pinned.deinit();
        try std.testing.expectEqualStrings(companion, pinned.manifest.bytes);
        var restored: [body.len]u8 = undefined;
        try std.testing.expectEqual(body.len, try pinned.readAt(&restored, 0));
        try std.testing.expectEqualStrings(body, &restored);
    }

    var bytes = try tmp.dir.readFileAlloc(io, paths[3], a, .limited(4096));
    defer a.free(bytes);
    std.mem.writeInt(u16, bytes[codec.magic.len..][0..2], 1, .little);
    var source: std.Io.Reader = .fixed(bytes);
    var ring: Keyring = .{ .alloc = a, .io = io, .path = resolved[0] };
    try std.testing.expectError(error.UnsupportedBackupEncryption, codec.verify(a, ring.provider(), &source, 4096));
}

test "encrypted backup stream exposes the authenticated companion without plaintext staging" {
    const files = @import("antfly_local_sources").common_backup_files;
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", alloc);
    defer alloc.free(root);
    const src = try std.fs.path.join(alloc, &.{ root, "test.afb" });
    defer alloc.free(src);
    const dst = try std.fs.path.join(alloc, &.{ root, "test.afe" });
    defer alloc.free(dst);
    const key = try std.fs.path.join(alloc, &.{ root, "key" });
    defer alloc.free(key);
    const config = "{\"active\":\"k\",\"keys\":[{\"id\":\"k\",\"key\":\"abababababababababababababababababababababababababababababababab\"}]}";
    const body = "ANTFLYB\npatient-archive-content";
    const manifest = "{\"test\":\"patient-manifest-content\"}";
    try tmp.dir.writeFile(io, .{ .sub_path = "key", .data = config });
    try tmp.dir.writeFile(io, .{ .sub_path = "test.afb", .data = body });
    try tmp.dir.writeFile(io, .{ .sub_path = "test.afb.manifest.json", .data = manifest });
    try files.encrypt(alloc, io, src, dst, key);
    try std.testing.expectError(error.PathAlreadyExists, files.encrypt(alloc, io, src, dst, key));
    const sealed_file = try tmp.dir.openFile(io, "test.afe", .{});
    defer sealed_file.close(io);
    const plain_file = try tmp.dir.openFile(io, "test.afb", .{});
    defer plain_file.close(io);
    try std.testing.expectError(error.BackupKeyRequired, files.openIndexed(alloc, io, sealed_file, null, 4096, 4096, .{ .portable_import = .{ .path = dst } }));
    try std.testing.expectError(error.InvalidEncryptedBackup, files.openIndexed(alloc, io, plain_file, key, 4096, 4096, .{ .portable_import = .{ .path = src } }));
    const wrong_config = try alloc.dupe(u8, config);
    defer alloc.free(wrong_config);
    const key_offset = std.mem.indexOf(u8, wrong_config, "abab").?;
    wrong_config[key_offset] = '0';
    try tmp.dir.writeFile(io, .{ .sub_path = "key", .data = wrong_config });
    try std.testing.expectError(error.CorruptInput, files.openIndexed(alloc, io, sealed_file, key, 4096, 4096, .{ .portable_import = .{ .path = dst } }));
    try tmp.dir.writeFile(io, .{ .sub_path = "key", .data = config });
    const verified_export = try std.fs.path.join(alloc, &.{ root, "invalid.afe" });
    defer alloc.free(verified_export);
    try std.testing.expectError(error.BackupArtifactIntegrityMismatch, files.encryptArchive(alloc, io, src, verified_export, key, manifest, .{ .size = body.len, .sha256 = "incorrect" }));
    try std.testing.expectError(error.FileNotFound, tmp.dir.statFile(io, "invalid.afe", .{}));
    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(body, &digest, .{});
    try files.encryptArchive(alloc, io, src, verified_export, key, manifest, .{ .size = body.len, .sha256 = &std.fmt.bytesToHex(digest, .lower) });
    {
        var opened = try files.openIndexed(alloc, io, sealed_file, key, 4096, 4096, .{ .portable_import = .{ .path = dst } });
        defer opened.deinit();
        var actual: [body.len]u8 = undefined;
        try std.testing.expectEqual(body.len, try opened.readAt(&actual, 0));
        try std.testing.expectEqualStrings(body, &actual);
        try std.testing.expectEqualStrings(manifest, opened.manifest.bytes);
        try opened.checkUnchanged();
        // A projected key replacement can contain exactly the same bytes.
        try tmp.dir.writeFile(io, .{ .sub_path = "replacement", .data = config });
        try tmp.dir.rename("replacement", tmp.dir, "key", io);
        try std.testing.expectError(error.SourceFileChanged, opened.checkUnchanged());
    }
    const sealed = try tmp.dir.readFileAlloc(io, "test.afe", alloc, .limited(4096));
    defer alloc.free(sealed);
    const checked = try files.verify(alloc, io, dst, key, sealed.len, body.len + manifest.len);
    defer checked.archive.deinit(alloc);
    try std.testing.expectEqual(sealed.len, checked.size_bytes);
    try std.testing.expectEqual(body.len, checked.archive.payload_bytes);
    try std.testing.expectEqual(manifest.len, checked.archive.manifest_bytes);
    std.crypto.hash.sha2.Sha256.hash(sealed, &digest, .{});
    try std.testing.expectEqual(std.fmt.bytesToHex(digest, .lower), checked.sha256);
    try std.testing.expectError(error.BackupInputLimitExceeded, files.verify(alloc, io, dst, key, sealed.len - 1, 4096));
    try std.testing.expectError(error.BackupExpansionLimitExceeded, files.verify(alloc, io, dst, key, sealed.len, body.len + manifest.len - 1));
    try std.testing.expect(std.mem.indexOf(u8, sealed, "patient-") == null);
    const new_key = try std.fs.path.join(alloc, &.{ root, "new-key" });
    defer alloc.free(new_key);
    try tmp.dir.writeFile(io, .{ .sub_path = "new-key", .data = wrong_config });
    const rotated_path = try std.fs.path.join(alloc, &.{ root, "rotated.afe" });
    defer alloc.free(rotated_path);
    try files.rewrap(alloc, io, dst, rotated_path, key, new_key);
    const rotated = try tmp.dir.readFileAlloc(io, "rotated.afe", alloc, .limited(4096));
    defer alloc.free(rotated);
    const envelope_length_offset = codec.magic.len + 2 + 16;
    const start = envelope_length_offset + 4;
    const old_size = std.mem.readInt(u32, sealed[envelope_length_offset..][0..4], .little);
    const rotated_size = std.mem.readInt(u32, rotated[envelope_length_offset..][0..4], .little);
    try std.testing.expectEqualSlices(u8, sealed[start + old_size ..], rotated[start + rotated_size ..]);
    var old_ring: Keyring = .{ .alloc = alloc, .io = io, .path = key };
    var new_ring: Keyring = .{ .alloc = alloc, .io = io, .path = new_key };
    var original_key = try unwrapArchiveKey(sealed, &old_ring);
    defer original_key.deinit(alloc);
    var rewrapped_key = try unwrapArchiveKey(rotated, &new_ring);
    defer rewrapped_key.deinit(alloc);
    try std.testing.expectEqualSlices(u8, original_key.bytes, rewrapped_key.bytes);
    const rekeyed_path = try std.fs.path.join(alloc, &.{ root, "rekeyed.afe" });
    defer alloc.free(rekeyed_path);
    try files.rekey(alloc, io, dst, rekeyed_path, key, new_key);
    const rekeyed = try tmp.dir.readFileAlloc(io, "rekeyed.afe", alloc, .limited(4096));
    defer alloc.free(rekeyed);
    var replacement_key = try unwrapArchiveKey(rekeyed, &new_ring);
    defer replacement_key.deinit(alloc);
    try std.testing.expect(!std.mem.eql(u8, replacement_key.bytes, original_key.bytes));
    {
        const rotated_file = try tmp.dir.openFile(io, "rotated.afe", .{});
        defer rotated_file.close(io);
        try std.testing.expectError(error.CorruptInput, files.openIndexed(alloc, io, rotated_file, key, 4096, 4096, .{ .portable_import = .{ .path = rotated_path } }));
        var recovered = try files.openIndexed(alloc, io, rotated_file, new_key, 4096, 4096, .{ .portable_import = .{ .path = rotated_path } });
        defer recovered.deinit();
        var actual: [body.len]u8 = undefined;
        try std.testing.expectEqual(body.len, try recovered.readAt(&actual, 0));
        try std.testing.expectEqualStrings(body, &actual);
        try recovered.checkUnchanged();
    }
    sealed[sealed.len - 1] ^= 1;
    try tmp.dir.writeFile(io, .{ .sub_path = "test.afe", .data = sealed });
    try std.testing.expectError(error.InvalidEncryptedBackup, files.openIndexed(alloc, io, sealed_file, key, 4096, 4096, .{ .portable_import = .{ .path = dst } }));
    const unpublished = try std.fs.path.join(alloc, &.{ root, "unpublished.afe" });
    defer alloc.free(unpublished);
    try std.testing.expectError(error.InvalidEncryptedBackup, files.rewrap(alloc, io, dst, unpublished, key, new_key));
    try std.testing.expectError(error.FileNotFound, tmp.dir.statFile(io, "unpublished.afe", .{}));
    var entries = tmp.dir.iterate();
    while (try entries.next(io)) |entry| {
        try std.testing.expect(!std.mem.startsWith(u8, entry.name, ".antfly-restore-"));
        try std.testing.expect(std.mem.indexOf(u8, entry.name, ".partial-") == null);
    }
}

test "encrypted backup stream supports bounded positional reads on the authenticated generation" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "ring", .data =
        \\{"active":"a","keys":[{"id":"a","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });
    const path = try tmp.dir.realPathFileAlloc(io, "ring", a);
    defer a.free(path);
    var ring: Keyring = .{ .alloc = a, .io = io, .path = path };
    const plain = try a.alloc(u8, 800 * 1024);
    defer a.free(plain);
    for (plain, 0..) |*b, i| b.* = @truncate(i / 113 + i);
    var wire: std.Io.Writer.Allocating = .init(a);
    defer wire.deinit();
    var sealer = try codec.Sealer.init(a, io, ring.provider(), "manifest", &wire.writer);
    defer sealer.deinit(a);
    var i: usize = 0;
    while (i < 800) : (i += 1) {
        try sealer.interface.writeAll(plain[i..][0..1]);
        try sealer.interface.flush();
    }
    try sealer.interface.writeAll(plain[i..]);
    try sealer.finish();
    const file = try tmp.dir.createFile(io, "archive", .{ .read = true });
    defer file.close(io);
    const bytes = wire.written();
    try file.writePositionalAll(io, bytes, 0);
    {
        var indexed = try codec.IndexedFile.init(a, io, file, ring.provider(), bytes.len, plain.len + 8);
        defer indexed.deinit();
        try std.testing.expectEqualStrings("manifest", indexed.manifest.bytes);
        try std.testing.expectEqual(plain.len, indexed.size);
        try std.testing.expect(indexed.groups.items.len <= 4);
        try std.testing.expect(indexed.cache.len <= 512 * 1024);
        var expected: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(plain, &expected, .{});
        try std.testing.expectEqualSlices(u8, &expected, &indexed.sha256.?);
        var out: [8192]u8 = undefined;
        for ([_]usize{ plain.len - 3, 256 * 1024 - 1, 17, 265000, 530000, plain.len, plain.len + 1 }) |off| {
            const n = try indexed.readAt(&out, off);
            try std.testing.expectEqual(@min(out.len, plain.len -| off), n);
            if (n > 0) try std.testing.expectEqualSlices(u8, plain[off..][0..n], out[0..n]);
        }
        const offset = indexed.groups.items[0].wire + 4;
        try file.writePositionalAll(io, &.{bytes[@intCast(offset)] ^ 1}, offset);
        try std.testing.expectError(error.InvalidEncryptedBackup, indexed.readAt(&out, 0));
        try file.writePositionalAll(io, bytes[@intCast(offset)..][0..1], offset);
    }
    try file.writePositionalAll(io, "x", bytes.len);
    try std.testing.expectError(error.InvalidEncryptedBackup, codec.IndexedFile.init(a, io, file, ring.provider(), bytes.len + 1, plain.len + 8));
}

test "encrypted backup stream classifies an embedded header split across frames" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const config = "{\"active\":\"offline\",\"keys\":[{\"id\":\"offline\",\"key\":\"abababababababababababababababababababababababababababababababab\"}]}";
    try tmp.dir.writeFile(io, .{ .sub_path = "recovery.json", .data = config });
    const path = try tmp.dir.realPathFileAlloc(io, "recovery.json", alloc);
    defer alloc.free(path);
    var keyring: Keyring = .{ .alloc = alloc, .io = io, .path = path };

    for ([_]struct { bytes: []const u8, expected: codec.PayloadFormat }{
        .{ .bytes = "", .expected = .other },
        .{ .bytes = "ordinary", .expected = .other },
        .{ .bytes = codec.embedded_magic ++ "body", .expected = .embedded },
        .{ .bytes = codec.managed_embedded_magic ++ "body", .expected = .managed_embedded },
        .{ .bytes = "ANTFLYDBAFB\x00\x03", .expected = .unknown_embedded },
    }) |case| {
        var encrypted: std.Io.Writer.Allocating = .init(alloc);
        defer encrypted.deinit();
        var sealer = try codec.Sealer.init(alloc, io, keyring.provider(), "", &encrypted.writer);
        defer sealer.deinit(alloc);
        const split = @min(case.bytes.len, codec.embedded_magic.len - 1);
        try sealer.interface.writeAll(case.bytes[0..split]);
        try sealer.interface.flush();
        try sealer.interface.writeAll(case.bytes[split..]);
        try sealer.finish();

        var input: std.Io.Reader = .fixed(encrypted.written());
        const report = try codec.verify(alloc, keyring.provider(), &input, case.bytes.len);
        defer report.deinit(alloc);
        try std.testing.expectEqual(case.expected, report.payload_format);
    }
}

test "encrypted backup stream reuses a cleared scan frame within a single frame budget" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "ring", .data =
        \\{"active":"a","keys":[{"id":"a","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });
    const path = try tmp.dir.realPathFileAlloc(io, "ring", a);
    defer a.free(path);
    var ring: Keyring = .{ .alloc = a, .io = io, .path = path };
    const frame = 256 * 1024;
    const payload = try a.alloc(u8, 2 * frame + 9);
    defer a.free(payload);
    @memset(payload, 0x56);
    @memset(payload[frame .. 2 * frame], 0x34);
    var bytes: std.Io.Writer.Allocating = .init(a);
    defer bytes.deinit();
    var input = std.Io.Reader.fixed(payload);
    var issued = try codec.seal(a, io, ring.provider(), "", &input, &bytes.writer);
    defer issued.deinit();
    const wire = bytes.written();
    const file = try tmp.dir.createFile(io, "archive", .{ .read = true });
    defer file.close(io);
    try file.writePositionalAll(io, wire, 0);
    const workspace = try a.alloc(u8, frame + 64 * 1024);
    defer a.free(workspace);
    var budget = std.heap.FixedBufferAllocator.init(workspace);
    var indexed = try codec.IndexedFile.init(budget.allocator(), io, file, ring.provider(), wire.len, payload.len);
    defer indexed.deinit();
    try std.testing.expectEqual(frame, indexed.cache.len);
    try std.testing.expect(std.mem.allEqual(u8, indexed.cache, 0));
    var out: [13]u8 = undefined;
    try std.testing.expectEqual(out.len, try indexed.readAt(&out, frame - 5));
    try std.testing.expectEqualSlices(u8, payload[frame - 5 ..][0..out.len], &out);
    const at = indexed.groups.items[0].wire + 4;
    try file.writePositionalAll(io, &.{wire[@intCast(at)] ^ 1}, at);
    try std.testing.expectError(error.InvalidEncryptedBackup, indexed.readAt(&out, 0));
    try std.testing.expect(std.mem.allEqual(u8, indexed.cache, 0));
}

test "encrypted backup stream rekeys bounded short and full frames without a second plaintext buffer" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "ring", .data =
        \\{"active":"a","keys":[{"id":"a","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });
    const path = try tmp.dir.realPathFileAlloc(io, "ring", a);
    defer a.free(path);
    var ring: Keyring = .{ .alloc = a, .io = io, .path = path };
    const frame = 256 * 1024;
    const body = try a.alloc(u8, 2 * frame + 33);
    defer a.free(body);
    try io.randomSecure(body);
    const manifest = "bound companion";
    const limit = body.len + manifest.len;
    var original: std.Io.Writer.Allocating = .init(a);
    defer original.deinit();
    {
        var sealer = try codec.Sealer.init(a, io, ring.provider(), manifest, &original.writer);
        defer sealer.deinit(a);
        var at: usize = 0;
        for ([_]usize{ 3, 17, frame, frame - 1, 14 }) |count| {
            try sealer.interface.writeAll(body[at..][0..count]);
            try sealer.interface.flush();
            at += count;
        }
        try std.testing.expectEqual(body.len, at);
        try sealer.finish();
    }
    const buffer = try a.alloc(u8, frame + 64 * 1024);
    defer a.free(buffer);
    const wire = original.written();
    const Case = enum { valid, short_limit, damaged_tag, trailing, failed_write };
    for (std.meta.tags(Case)) |case| {
        var budget = std.heap.FixedBufferAllocator.init(buffer);
        var out: std.Io.Writer.Allocating = .init(a);
        defer out.deinit();
        var short: [1024]u8 = undefined;
        var failing = std.Io.Writer.fixed(&short);
        const writer = if (case == .failed_write) &failing else &out.writer;
        const source = try a.alloc(u8, wire.len + 1);
        defer a.free(source);
        @memcpy(source[0..wire.len], wire);
        source[wire.len] = 1;
        if (case == .damaged_tag) source[wire.len - 1] ^= 1;
        var input = std.Io.Reader.fixed(source[0 .. wire.len + @as(usize, @intFromBool(case == .trailing))]);
        const result = codec.rekey(budget.allocator(), io, ring.provider(), ring.provider(), &input, writer, if (case == .short_limit) limit - 1 else limit);
        switch (case) {
            .short_limit => try std.testing.expectError(error.BackupExpansionLimitExceeded, result),
            .damaged_tag, .trailing => try std.testing.expectError(error.InvalidEncryptedBackup, result),
            .failed_write => try std.testing.expectError(error.WriteFailed, result),
            .valid => {
                var issued = try result;
                defer issued.deinit();
                var rotated = std.Io.Reader.fixed(out.written());
                var recovered: std.Io.Writer.Allocating = .init(a);
                defer recovered.deinit();
                var companion = try codec.open(a, ring.provider(), &rotated, &recovered.writer, limit);
                defer companion.deinit(a);
                try std.testing.expectEqualStrings(manifest, companion.bytes);
                try std.testing.expectEqualSlices(u8, body, recovered.written());
                try std.testing.expect(out.written().len < wire.len);
            },
        }
    }
}

test "encrypted backup stream rekeys a large private companion within its input and one frame" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "ring", .data =
        \\{"active":"a","keys":[{"id":"a","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });
    const path = try tmp.dir.realPathFileAlloc(io, "ring", a);
    defer a.free(path);
    var ring: Keyring = .{ .alloc = a, .io = io, .path = path };
    const companion = try a.alloc(u8, 1024 * 1024);
    defer a.free(companion);
    try io.randomSecure(companion);
    const body = "archive payload";
    const limit = body.len + companion.len;
    var input = std.Io.Reader.fixed(body);
    var original: std.Io.Writer.Allocating = .init(a);
    defer original.deinit();
    var issued = try codec.seal(a, io, ring.provider(), companion, &input, &original.writer);
    defer issued.deinit();
    const workspace = try a.alloc(u8, companion.len + 320 * 1024);
    defer a.free(workspace);
    var budget = std.heap.FixedBufferAllocator.init(workspace);
    var source = std.Io.Reader.fixed(original.written());
    var destination: std.Io.Writer.Allocating = .init(a);
    defer destination.deinit();
    var replaced = try codec.rekey(budget.allocator(), io, ring.provider(), ring.provider(), &source, &destination.writer, limit);
    defer replaced.deinit();
    try std.testing.expect(!issued.value.identity.eql(replaced.value.identity));
    var rotated = std.Io.Reader.fixed(destination.written());
    var restored: [body.len]u8 = undefined;
    var output = std.Io.Writer.fixed(&restored);
    var manifest = try codec.open(a, ring.provider(), &rotated, &output, limit);
    defer manifest.deinit(a);
    try std.testing.expectEqualSlices(u8, companion, manifest.bytes);
    try std.testing.expectEqualStrings(body, output.buffered());
}
