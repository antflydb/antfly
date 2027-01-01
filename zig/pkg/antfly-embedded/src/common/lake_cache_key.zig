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

//! One envelope per disposable range cache. The disk owner resolves its key
//! once and retains no keyring or provider on the range read and write paths.
const std = @import("std");
const record = @import("secret_record.zig");
const Keyring = @import("secret_keyring.zig").Keyring;
const Envelope = record.KeyEnvelope(32, error.CorruptInput);
pub const directory_name = "encrypted-v1";
pub const lock_name = "OWNER.lock";
pub const basename = "lake-range.key";
const scope = "antfly/lake-range-cache/v1";
const max_bytes = Envelope.maxEncodedBytes(.{ .scope = scope.len, .key = 64 });

/// Caller holds OWNER.lock, owns the returned dependency and must erase
/// out when the last cache user exits.
/// A moved cache must be discarded. A wrong key, damaged envelope or
/// unavailable provider disables this tier without replacing the marker.
pub fn mount(a: std.mem.Allocator, io: std.Io, root_dir: []const u8, keyring_path: []const u8, out: *[32]u8) !record.KeyDependency.Registration {
    errdefer std.crypto.secureZero(u8, out);
    if (keyring_path.len == 0 or std.mem.indexOfScalar(u8, keyring_path, 0) != null) return error.InvalidArgument;
    var dir = try std.Io.Dir.cwd().openDir(io, root_dir, .{});
    defer dir.close(io);
    const owner = try ownerId(a, io, dir);
    var ring: Keyring = .{ .alloc = a, .io = io, .path = keyring_path };
    const envelope = forOwner(&ring, &owner);
    const encoded = dir.readFileAlloc(io, basename, a, .limited(max_bytes)) catch |err| switch (err) {
        error.FileNotFound => {
            try io.randomSecure(out);
            const fresh = try envelope.wrapTracked(a, io, out);
            defer a.free(fresh.encoded);
            var dependency = try fresh.dependency.register(a);
            errdefer dependency.deinit();
            try publish(dir, io, fresh.encoded, false);
            return dependency;
        },
        else => return err,
    };
    defer a.free(encoded);
    return (try envelope.unlock(encoded, out)).register(a);
}

fn ownerId(a: std.mem.Allocator, io: std.Io, dir: std.Io.Dir) ![64]u8 {
    const root = try dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    var hash = std.crypto.hash.sha2.Sha256.init(.{});
    hash.update(scope ++ "\x00");
    hash.update(root);
    return std.fmt.bytesToHex(hash.finalResult(), .lower);
}

fn forOwner(ring: *Keyring, owner: *const [64]u8) Envelope {
    return .{
        .provider = ring.provider(),
        .identity = .{ .scope = scope, .key = owner, .revision = 1 },
    };
}

fn publish(dir: std.Io.Dir, io: std.Io, encoded: []const u8, replace: bool) !void {
    var marker = try dir.createFileAtomic(io, basename, .{ .permissions = @fromBackingInt(@intCast(0o600)), .replace = replace });
    defer marker.deinit(io);
    try marker.file.writeStreamingAll(io, encoded);
    try marker.file.sync(io);
    if (replace) try marker.replace(io) else try marker.link(io);
}

fn report(a: std.mem.Allocator, dependency: record.KeyDependency, encoded: []const u8) ![]u8 {
    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(encoded, &digest, .{});
    const fingerprint = std.fmt.bytesToHex(digest, .lower);
    return dependency.reportJson(a, .cache_envelope, .{
        .scope = dependency.identity.scope,
        .owner = dependency.identity.key,
        .revision = dependency.identity.revision,
        .sha256 = @as([]const u8, &fingerprint),
    }, .{});
}

/// Verify an existing root without provisioning missing files. Rewrap only
/// after proving that the replacement provider recovers the same master.
pub fn audit(a: std.mem.Allocator, io: std.Io, root: []const u8, current: []const u8, replacement: ?[]const u8) ![]u8 {
    const path = try std.fs.path.join(a, &.{ root, directory_name });
    defer a.free(path);
    var dir = try std.Io.Dir.cwd().openDir(io, path, .{ .iterate = true });
    defer dir.close(io);
    const lock = try dir.openFile(io, lock_name, .{ .mode = .read_write, .lock = .exclusive, .lock_nonblocking = true });
    defer lock.close(io);
    const owner = try ownerId(a, io, dir);
    const encoded = try dir.readFileAlloc(io, basename, a, .limited(max_bytes));
    defer a.free(encoded);
    var ring: Keyring = .{ .alloc = a, .io = io, .path = current };
    var master: [32]u8 = undefined;
    defer std.crypto.secureZero(u8, &master);
    const dependency = try forOwner(&ring, &owner).unlock(encoded, &master);
    const target = replacement orelse return report(a, dependency, encoded);
    var next: Keyring = .{ .alloc = a, .io = io, .path = target };
    const envelope = forOwner(&next, &owner);
    const fresh = try envelope.wrapTracked(a, io, &master);
    defer a.free(fresh.encoded);
    try envelope.verifyIssued(fresh, &master);
    const result = try report(a, fresh.dependency, fresh.encoded);
    errdefer a.free(result);
    try publish(dir, io, fresh.encoded, true);
    try @import("antfly_runtime_fs").fs_paths.syncDirectoryHandlePortable(io, dir);
    return result;
}

test "external lake range cache envelope binds root and preserves failed mounts" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "ring", .data =
        \\{"active":"a","keys":[{"id":"a","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });
    const path = try tmp.dir.realPathFileAlloc(io, "ring", a);
    defer a.free(path);
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    var first: [32]u8 = undefined;
    defer std.crypto.secureZero(u8, &first);
    var original = try mount(a, io, root, path, &first);
    defer original.deinit();
    try std.testing.expectEqual(.disposable, original.value.describe(.cache_envelope).recovery);
    const encoded = try tmp.dir.readFileAlloc(io, basename, a, .limited(max_bytes));
    defer a.free(encoded);
    try std.testing.expect(std.mem.indexOf(u8, encoded, &first) == null);
    try std.testing.expect(std.mem.indexOf(u8, encoded, root) == null);

    var key: [32]u8 = @splat(1);
    defer std.crypto.secureZero(u8, &key);
    const zeros: [32]u8 = @splat(0);
    try tmp.dir.createDir(io, "other", .default_dir);
    const other = try tmp.dir.realPathFileAlloc(io, "other", a);
    defer a.free(other);
    try tmp.dir.writeFile(io, .{ .sub_path = "other/" ++ basename, .data = encoded });
    try std.testing.expectError(error.CorruptInput, mount(a, io, other, path, &key));
    try std.testing.expectEqualSlices(u8, &zeros, &key);

    try tmp.dir.writeFile(io, .{ .sub_path = "ring", .data =
        \\{"active":"b","keys":[{"id":"b","key":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","cipher":"aes256-gcm"}]}
    });
    try std.testing.expectError(error.Unavailable, mount(a, io, root, path, &key));
    try tmp.dir.writeFile(io, .{ .sub_path = "ring", .data =
        \\{"active":"b","keys":[{"id":"b","key":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","cipher":"aes256-gcm"},{"id":"a","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });
    var reopened = try mount(a, io, root, path, &key);
    defer reopened.deinit();
    try std.testing.expectEqualStrings(original.value.key_id, reopened.value.key_id);
    try std.testing.expect(original.value.identity.eql(reopened.value.identity));
    try std.testing.expectEqualSlices(u8, &first, &key);
    encoded[encoded.len - 1] ^= 1;
    try tmp.dir.writeFile(io, .{ .sub_path = basename, .data = encoded });
    try std.testing.expectError(error.CorruptInput, mount(a, io, root, path, &key));
    try std.testing.expectEqualSlices(u8, &zeros, &key);
    const unchanged = try tmp.dir.readFileAlloc(io, basename, a, .limited(max_bytes));
    defer a.free(unchanged);
    try std.testing.expectEqualSlices(u8, encoded, unchanged);
}

test "external lake range cache offline rewrap requires an existing stopped owner and preserves the key" {
    if (@import("builtin").os.tag == .windows or @import("builtin").os.tag == .wasi) return error.SkipZigTest;
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    try tmp.dir.writeFile(io, .{ .sub_path = "old", .data =
        \\{"active":"old","keys":[{"id":"old","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });
    try tmp.dir.writeFile(io, .{ .sub_path = "new", .data =
        \\{"active":"new","keys":[{"id":"new","key":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","cipher":"aes256-gcm"}]}
    });
    const old = try tmp.dir.realPathFileAlloc(io, "old", a);
    defer a.free(old);
    const new = try tmp.dir.realPathFileAlloc(io, "new", a);
    defer a.free(new);
    try std.testing.expectError(error.FileNotFound, audit(a, io, root, old, new));
    try tmp.dir.createDir(io, directory_name, .default_dir);
    const dir = try tmp.dir.realPathFileAlloc(io, directory_name, a);
    defer a.free(dir);
    var key: [32]u8 = undefined;
    defer std.crypto.secureZero(u8, &key);
    {
        const lock = try tmp.dir.createFile(io, directory_name ++ "/" ++ lock_name, .{ .lock = .exclusive });
        defer lock.close(io);
        var mounted = try mount(a, io, dir, old, &key);
        defer mounted.deinit();
        try std.testing.expectEqualStrings("old", mounted.value.key_id);
        try std.testing.expectError(error.WouldBlock, audit(a, io, root, old, new));
    }
    const before = try audit(a, io, root, old, null);
    defer a.free(before);
    const missing = try std.fs.path.join(a, &.{ root, "missing" });
    defer a.free(missing);
    try std.testing.expectError(error.Unavailable, audit(a, io, root, old, missing));
    const unchanged = try audit(a, io, root, old, null);
    defer a.free(unchanged);
    try std.testing.expectEqualStrings(before, unchanged);
    const rotated = try audit(a, io, root, old, new);
    defer a.free(rotated);
    try std.testing.expectError(error.Unavailable, audit(a, io, root, old, null));
    const after = try audit(a, io, root, new, null);
    defer a.free(after);
    try std.testing.expectEqualStrings(rotated, after);
    var evidence = try std.json.parseFromSlice(std.json.Value, a, after, .{});
    defer evidence.deinit();
    const descriptor = evidence.value.object.get("key_dependency").?.object;
    try std.testing.expectEqualStrings("new", descriptor.get("key_reference").?.string);
    try std.testing.expectEqualStrings("aes256-gcm", descriptor.get("cipher").?.string);
    try std.testing.expectEqualStrings("disposable", descriptor.get("recovery").?.string);
    var reopened: [32]u8 = undefined;
    defer std.crypto.secureZero(u8, &reopened);
    var mounted = try mount(a, io, dir, new, &reopened);
    defer mounted.deinit();
    try std.testing.expectEqualStrings("new", mounted.value.key_id);
    try std.testing.expectEqualSlices(u8, &key, &reopened);
}
