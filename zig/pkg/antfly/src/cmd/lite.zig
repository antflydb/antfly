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
const local = @import("antfly_local_sources").cmd_lite;

pub fn runFromIterator(init: std.process.Init, argv0: []const u8, args: *std.process.Args.Iterator) !void {
    const label = try std.fmt.allocPrint(init.gpa, "{s} lite", .{argv0});
    defer init.gpa.free(label);
    return local.runFromIterator(init, label, args);
}

test "lite CLI keeps database and archive keys independent during snapshot and replacement" {
    const Keyring = @import("antfly_local_sources").common_secret_keyring.Keyring;
    const LiteDb = @import("../cli_root.zig").lite.connection.Connection;
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const paths = arena.allocator();
    const root = try std.fmt.allocPrint(paths, ".zig-cache/tmp/{s}", .{tmp.sub_path});
    const db = try std.fs.path.join(paths, &.{ root, "owner.aflite" });
    const snapshot_path = try std.fs.path.join(paths, &.{ root, "copy.aflite" });
    const restored = try std.fs.path.join(paths, &.{ root, "restored.aflite" });
    const imported = try std.fs.path.join(paths, &.{ root, "imported.aflite" });
    const clear = try std.fs.path.join(paths, &.{ root, "clear.aflite" });
    const archive = try std.fs.path.join(paths, &.{ root, "backup.afe" });
    const db_keys = try std.fs.path.join(paths, &.{ root, "db-keys" });
    const backup_keys = try std.fs.path.join(paths, &.{ root, "backup-keys" });
    const batch_file = try std.fs.path.join(paths, &.{ root, "batch.json" });
    const owner_key = "{\"id\":\"owner\",\"key\":\"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\"}";
    const archive_key = "{\"id\":\"archive\",\"key\":\"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb\"}";
    const original = "{\"active\":\"owner\",\"keys\":[" ++ owner_key ++ "]}";
    try tmp.dir.writeFile(io, .{ .sub_path = "db-keys", .data = original });
    try tmp.dir.writeFile(io, .{ .sub_path = "backup-keys", .data = "{\"active\":\"archive\",\"keys\":[" ++ archive_key ++ "]}" });
    try tmp.dir.writeFile(io, .{ .sub_path = "batch.json", .data = "{\"inserts\":{\"private-key\":{\"title\":\"restored private marker\"}}}" });
    const Cli = struct {
        fn run(arguments: []const []const u8) !void {
            const allocator = std.testing.allocator;
            var buffers = std.heap.ArenaAllocator.init(allocator);
            defer buffers.deinit();
            const strings = buffers.allocator();
            const argv = try strings.alloc([*:0]const u8, arguments.len);
            for (arguments, argv) |arg, *z| z.* = (try strings.dupeSentinel(u8, arg, 0)).ptr;
            var args = std.process.Args.Iterator.init(.{ .vector = argv });
            var init: std.process.Init = undefined;
            init.gpa = allocator;
            init.io = std.testing.io;
            try runFromIterator(init, "antfly", &args);
        }
    };
    try std.testing.expectError(error.LiteFileKeyRequired, Cli.run(&.{ "init", db, "--cipher", "aes256-gcm" }));
    try Cli.run(&.{ "--file-keyring", db_keys, "init", db, "--cipher", "aes256-gcm" });
    try Cli.run(&.{ "--file-keyring", db_keys, "batch", db, "--file", batch_file });
    try Cli.run(&.{ "--file-keyring", db_keys, "snapshot", db, "--out", snapshot_path });
    try Cli.run(&.{ "--file-keyring", db_keys, "check", snapshot_path });
    {
        var ring = Keyring{ .alloc = a, .io = io, .path = db_keys };
        var snapshot = try LiteDb.openWithOptions(a, snapshot_path, .query_readonly, .{ .file_key_provider = ring.provider(), .file_cipher = .aes256_gcm });
        defer snapshot.close();
    }
    const inspect = @import("../standalone/restore_staging_bridge.zig").inspectInputWithKeysJsonAlloc;
    const Inspection = struct {
        source: struct {
            sha256: ?[]const u8,
            file_protection: ?struct { file_id: []const u8, wrapping_key_id: []const u8, cipher: []const u8 },
        },
        completeness: struct { scan_complete: bool, failure_code: ?[]const u8 },
        inventory: struct { documents: u64 },
    };
    // The active local key can already have rotated. Report the one that
    // actually unwrapped the retained copy.
    try tmp.dir.writeFile(io, .{ .sub_path = "db-keys", .data = "{\"active\":\"archive\",\"keys\":[" ++ owner_key ++ "," ++ archive_key ++ "]}" });
    for ([_]?[]const u8{ null, backup_keys, db_keys }, [_]?[]const u8{ "file_key_required", "file_key_unavailable", null }) |keyring_path, expected_error| {
        const json = try inspect(a, snapshot_path, null, 64 << 20, 64 << 20, keyring_path, root);
        defer a.free(json);
        const parsed = try std.json.parseFromSlice(Inspection, a, json, .{ .ignore_unknown_fields = true });
        defer parsed.deinit();
        try std.testing.expectEqual(expected_error == null, parsed.value.completeness.scan_complete);
        if (expected_error) |code| {
            try std.testing.expectEqualStrings(code, parsed.value.completeness.failure_code orelse return error.MissingFailureCode);
            try std.testing.expect(parsed.value.source.file_protection == null);
        } else {
            try std.testing.expect(parsed.value.completeness.failure_code == null);
            try std.testing.expectEqual(@as(u64, 1), parsed.value.inventory.documents);
            const identity = parsed.value.source.file_protection orelse return error.MissingIdentity;
            try std.testing.expectEqualStrings("owner", identity.wrapping_key_id);
            try std.testing.expectEqualStrings("aes256-gcm", identity.cipher);
            try std.testing.expectEqual(@as(usize, 32), identity.file_id.len);
            try std.testing.expect(parsed.value.source.sha256 != null);
        }
    }
    const limited = try inspect(a, snapshot_path, null, 64 << 20, 1, db_keys, root);
    defer a.free(limited);
    const failed = try std.json.parseFromSlice(Inspection, a, limited, .{ .ignore_unknown_fields = true });
    defer failed.deinit();
    try std.testing.expect(!failed.value.completeness.scan_complete);
    try std.testing.expect(failed.value.source.file_protection == null);
    try std.testing.expect(failed.value.source.sha256 == null);
    try tmp.dir.writeFile(io, .{ .sub_path = "db-keys", .data = original });
    try std.testing.expectError(error.BackupKeyRequired, Cli.run(&.{ "--file-keyring", db_keys, "backup", db, "--out", archive, "--cipher", "aes256-gcm" }));
    try Cli.run(&.{ "--file-keyring", db_keys, "backup", db, "--out", archive, "--keyring", backup_keys, "--cipher", "aes256-gcm" });
    {
        const encrypted_backup = @import("antfly_local_sources").storage_encrypted_backup;
        var backup_ring = Keyring{ .alloc = a, .io = io, .path = backup_keys };
        var file = try std.Io.Dir.cwd().openFile(io, archive, .{});
        defer file.close(io);
        var buf: [4096]u8 = undefined;
        var reader = file.reader(io, &buf);
        const verified = try encrypted_backup.verify(a, backup_ring.provider(), &reader.interface, 64 << 20);
        defer verified.deinit(a);
        try std.testing.expectEqual(.aes256_gcm, verified.cipher);
    }
    try std.testing.expectError(error.LiteFileKeyRequired, Cli.run(&.{ "restore", archive, "--out", restored, "--keyring", backup_keys, "--cipher", "aes256-gcm" }));
    try Cli.run(&.{ "--file-keyring", db_keys, "restore", archive, "--out", restored, "--keyring", backup_keys, "--staging-dir", root, "--cipher", "aes256-gcm" });
    try std.testing.expectError(error.UnexpectedLiteFileCipher, Cli.run(&.{ "--file-keyring", db_keys, "restore", archive, "--out", restored, "--keyring", backup_keys, "--replace", "--cipher", "xchacha20-poly1305" }));
    try std.testing.expectError(error.InvalidArguments, Cli.run(&.{ "--file-keyring", db_keys, "restore", snapshot_path, "--out", imported, "--cipher", "aes256-gcm" }));
    try Cli.run(&.{ "--file-keyring", db_keys, "init", imported, "--cipher", "aes256-gcm" });
    try std.testing.expectError(error.UnexpectedLiteFileCipher, Cli.run(&.{ "--file-keyring", db_keys, "import", imported, "--from", archive, "--keyring", backup_keys, "--cipher", "xchacha20-poly1305" }));
    try Cli.run(&.{ "--file-keyring", db_keys, "import", imported, "--from", archive, "--keyring", backup_keys, "--cipher", "aes256-gcm" });
    try std.testing.expectError(error.LiteFileKeyRequired, Cli.run(&.{ "status", restored }));
    try std.testing.expectError(error.Unavailable, Cli.run(&.{ "--file-keyring", backup_keys, "status", restored }));
    try Cli.run(&.{ "init", clear });
    try std.testing.expectError(error.LiteFileKeyRequired, Cli.run(&.{ "snapshot", clear, "--out", snapshot_path, "--replace" }));
    try std.testing.expectError(error.LiteFileKeyRequired, Cli.run(&.{ "restore", clear, "--out", restored, "--replace" }));
    // A new active wrapping key must not silently rotate the existing target.
    try tmp.dir.writeFile(io, .{ .sub_path = "db-keys", .data = "{\"active\":\"archive\",\"keys\":[" ++ owner_key ++ "," ++ archive_key ++ "]}" });
    try Cli.run(&.{ "--file-keyring", db_keys, "restore", archive, "--out", restored, "--keyring", backup_keys, "--staging-dir", root, "--replace" });
    try tmp.dir.writeFile(io, .{ .sub_path = "db-keys", .data = original });
    var ring = Keyring{ .alloc = a, .io = io, .path = db_keys };
    for ([_][]const u8{ snapshot_path, restored, imported }) |path| {
        var opened = try LiteDb.openWithOptions(a, path, .query_readonly, .{ .file_key_provider = ring.provider(), .file_cipher = .aes256_gcm });
        defer opened.close();
        var doc = (try opened.db.lookup(a, "private-key", .{})) orelse return error.NotFound;
        defer doc.deinit(a);
        try std.testing.expect(std.mem.indexOf(u8, doc.json, "restored private marker") != null);
    }
}
