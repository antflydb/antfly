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
pub const basename = "lake-range.key";
const scope = "antfly/lake-range-cache/v1";
const max_bytes = record.header_bytes + scope.len + 64 + @import("secret_contract.zig").max_identity_bytes +
    record.max_wrapped_key_bytes + 32 + std.crypto.aead.chacha_poly.XChaCha20Poly1305.tag_length;

/// Caller holds OWNER.lock and must erase out when the last cache user exits.
/// A moved cache must be discarded. A wrong key, damaged envelope or
/// unavailable provider disables this tier without replacing the marker.
pub fn mount(a: std.mem.Allocator, io: std.Io, root_dir: []const u8, keyring_path: []const u8, out: *[32]u8) !void {
    errdefer std.crypto.secureZero(u8, out);
    if (keyring_path.len == 0 or std.mem.indexOfScalar(u8, keyring_path, 0) != null) return error.InvalidArgument;
    var dir = try std.Io.Dir.cwd().openDir(io, root_dir, .{});
    defer dir.close(io);
    const root = try dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    var hash = std.crypto.hash.sha2.Sha256.init(.{});
    hash.update(scope ++ "\x00");
    hash.update(root);
    const owner = std.fmt.bytesToHex(hash.finalResult(), .lower);
    var ring: Keyring = .{ .alloc = a, .io = io, .path = keyring_path };
    const envelope = Envelope{
        .provider = ring.provider(),
        .identity = .{ .scope = scope, .key = &owner, .revision = 1 },
    };
    const encoded = dir.readFileAlloc(io, basename, a, .limited(max_bytes)) catch |err| switch (err) {
        error.FileNotFound => {
            try io.randomSecure(out);
            const fresh = try envelope.wrap(a, io, out);
            defer a.free(fresh);
            var marker = try dir.createFileAtomic(io, basename, .{ .permissions = @fromBackingInt(@intCast(0o600)) });
            defer marker.deinit(io);
            try marker.file.writeStreamingAll(io, fresh);
            try marker.file.sync(io);
            return marker.link(io);
        },
        else => return err,
    };
    defer a.free(encoded);
    _ = try envelope.unlock(encoded, out);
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
    try mount(a, io, root, path, &first);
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
    try mount(a, io, root, path, &key);
    try std.testing.expectEqualSlices(u8, &first, &key);
    encoded[encoded.len - 1] ^= 1;
    try tmp.dir.writeFile(io, .{ .sub_path = basename, .data = encoded });
    try std.testing.expectError(error.CorruptInput, mount(a, io, root, path, &key));
    try std.testing.expectEqualSlices(u8, &zeros, &key);
    const unchanged = try tmp.dir.readFileAlloc(io, basename, a, .limited(max_bytes));
    defer a.free(unchanged);
    try std.testing.expectEqualSlices(u8, encoded, unchanged);
}
