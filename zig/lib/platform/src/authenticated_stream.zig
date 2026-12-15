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
