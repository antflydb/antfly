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

//! Buffered authenticated output. The owner seals one frame in place and
//! writes it synchronously. Never retry a partially emitted ciphertext frame.
const std = @import("std");
const Writer = std.Io.Writer;

pub const Framing = enum {
    /// Flush emits any pending bytes. Finish appends an authenticated EOF.
    terminated,
    /// Only finish may emit a short block. The owner verifies total length.
    fixed_blocks,
};

pub fn FrameWriter(comptime Owner: type, comptime mode: Framing, comptime emit: anytype) type {
    return struct {
        pub const vtable: Writer.VTable = .{ .drain = drain, .flush = flush };

        fn flush(w: *Writer) Writer.Error!void {
            const owner: *Owner = @fieldParentPtr("interface", w);
            if (owner.closed or owner.failure != null) return error.WriteFailed;
            if (mode == .terminated and w.end != 0) try send(owner);
        }

        fn send(owner: *Owner) Writer.Error!void {
            emit(owner) catch |err| {
                owner.failure = err;
                return error.WriteFailed;
            };
            owner.interface.end = 0;
        }

        fn drain(w: *Writer, data: []const []const u8, splat: usize) Writer.Error!usize {
            const owner: *Owner = @fieldParentPtr("interface", w);
            if (owner.closed or owner.failure != null) return error.WriteFailed;
            if (w.end == w.buffer.len or (mode == .terminated and w.end != 0)) try send(owner);
            for (data, 0..) |part, i| {
                if (part.len == 0 or (i + 1 == data.len and splat == 0)) continue;
                const n = @min(w.buffer.len - w.end, part.len);
                @memcpy(w.buffer[w.end..][0..n], part[0..n]);
                w.end += n;
                return n;
            }
            return 0;
        }

        pub fn finish(owner: *Owner) !void {
            if (owner.failure) |err| return err;
            if (owner.closed) return error.WriteFailed;
            owner.closed = true;
            if (owner.interface.end != 0) send(owner) catch return owner.failure.?;
            if (mode == .terminated) send(owner) catch return owner.failure.?;
        }
    };
}

/// Independent, bounded records. The caller supplies a domain-specific key
/// and a trusted record identity. A fresh 256-bit salt derives a single-use
/// AES key, allowing replacement without persisting a counter.
pub const DetachedFrame = struct {
    const Aead = std.crypto.aead.aes_gcm.Aes256Gcm;
    const salt_len = 32;
    pub const Key = [Aead.key_length]u8;
    pub const Header = [salt_len + Aead.tag_length]u8;

    fn frameKey(key: *const Key, salt: *const [salt_len]u8) Key {
        var result: Key = undefined;
        const context = "antfly/frame/aes256-gcm/v1".* ++ salt.*;
        std.crypto.auth.hmac.sha2.HmacSha256.create(&result, &context, key);
        return result;
    }

    pub fn seal(io: std.Io, key: *const Key, identity: []const u8, bytes: []u8) !Header {
        var header: Header = undefined;
        try io.randomSecure(header[0..salt_len]);
        var derived = frameKey(key, header[0..salt_len]);
        defer std.crypto.secureZero(u8, &derived);
        Aead.encrypt(bytes, header[salt_len..], bytes, identity, @splat(0), derived);
        return header;
    }

    pub fn open(key: *const Key, identity: []const u8, header: Header, bytes: []u8) !void {
        errdefer std.crypto.secureZero(u8, bytes);
        var derived = frameKey(key, header[0..salt_len]);
        defer std.crypto.secureZero(u8, &derived);
        try Aead.decrypt(bytes, bytes, header[salt_len..].*, identity, @splat(0), derived);
    }
};

test "detached AES-GCM frames bind salt and record identity" {
    const key: DetachedFrame.Key = @splat(1);
    var message = "data".*;
    var header = try DetachedFrame.seal(std.testing.io, &key, "first", &message);
    var copy = message;
    try std.testing.expectError(error.AuthenticationFailed, DetachedFrame.open(&key, "second", header, &copy));
    try std.testing.expectEqualSlices(u8, &@as([4]u8, @splat(0)), &copy);
    copy = message;
    try DetachedFrame.open(&key, "first", header, &copy);
    try std.testing.expectEqualStrings("data", &copy);
    header[0] ^= 1;
    try std.testing.expectError(error.AuthenticationFailed, DetachedFrame.open(&key, "first", header, &message));
}
