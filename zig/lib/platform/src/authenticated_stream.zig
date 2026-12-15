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
/// and a trusted record identity. The nonce and tag never alias the payload.
/// A fresh random nonce permits replacement without a durable counter.
pub const DetachedFrame = struct {
    const Aead = std.crypto.aead.chacha_poly.XChaCha20Poly1305;
    pub const Key = [Aead.key_length]u8;
    pub const Header = [Aead.nonce_length + Aead.tag_length]u8;

    pub fn seal(io: std.Io, key: *const Key, identity: []const u8, bytes: []u8) !Header {
        var header: Header = undefined;
        try io.randomSecure(header[0..Aead.nonce_length]);
        Aead.encrypt(bytes, header[Aead.nonce_length..], bytes, identity, header[0..Aead.nonce_length].*, key.*);
        return header;
    }

    pub fn open(key: *const Key, identity: []const u8, header: Header, bytes: []u8) !void {
        errdefer std.crypto.secureZero(u8, bytes);
        try Aead.decrypt(bytes, bytes, header[Aead.nonce_length..].*, identity, header[0..Aead.nonce_length].*, key.*);
    }
};
