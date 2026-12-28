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

//! Immutable sorted runs. The table encoder patches two words in its first
//! 20 bytes at finish. Keep that prefix in the authenticated footer so even
//! those patches require no seek, second encryption or plaintext scratch.
const std = @import("std");
const Source = @import("../../segment_source.zig").Source;
const storage_io = @import("storage_io.zig");
const table = @import("../lsm/table_file.zig");
const pages = @import("../../common/authenticated_pages.zig");
pub const Suite = pages.Suite;
pub const default_suite = pages.default_suite;
pub const block_len = pages.block_len;
pub const batch_blocks = pages.batch_blocks;
pub const batch_bytes = pages.batch_bytes;
pub const physicalSize = pages.physicalSize;
pub const Protection = pages.Protection;
pub const Reader = pages.ReaderFor(Source, storage_io.ColdReadStats, mappedBytes);

fn mappedBytes(source: Source) ?[]const u8 {
    return if (source == .contiguous) source.contiguous else null;
}

/// Sequential view over the same authenticated pages used for random reads.
/// Keep one partially consumed page across scalar reads and nested frames.
/// Full aligned pages decrypt directly into the consumer's destination.
pub const ReadStream = struct {
    source: *const Reader,
    offset: u64 = 0,
    err: ?anyerror = null,
    page: [block_len]u8 = undefined,
    cursor: usize = 0,
    end: usize = 0,
    reader: std.Io.Reader = .{ .buffer = &.{}, .vtable = &.{ .stream = stream }, .end = 0, .seek = 0 },

    pub fn deinit(self: *ReadStream) void {
        std.crypto.secureZero(u8, &self.page);
    }

    fn read(self: *ReadStream, target: []u8) !usize {
        const remaining = self.source.length - self.offset;
        const n: usize = @intCast(@min(remaining, target.len));
        if (n == 0) return 0;
        if (self.offset < pages.prefix_len) {
            // The prefix is resident in the authenticated footer.
            const count: usize = @intCast(@min(n, pages.prefix_len - self.offset));
            try self.source.readInto(self.offset, target[0..count]);
            return count;
        }
        if (self.cursor == self.end) {
            if (n == remaining or n >= block_len) {
                const count = if (n == remaining) n else n - n % block_len;
                try self.source.readInto(self.offset, target[0..count]);
                return count;
            }
            const len: usize = @intCast(@min(block_len, remaining));
            try self.source.readInto(self.offset, self.page[0..len]);
            self.end = len;
            self.cursor = 0;
        }
        const count = @min(n, self.end - self.cursor);
        @memcpy(target[0..count], self.page[self.cursor..][0..count]);
        self.cursor += count;
        return count;
    }

    fn stream(r: *std.Io.Reader, w: *std.Io.Writer, limit: std.Io.Limit) std.Io.Reader.StreamError!usize {
        const self: *ReadStream = @fieldParentPtr("reader", r);
        if (self.offset == self.source.length) return error.EndOfStream;
        const target = limit.slice(try w.writableSliceGreedy(1));
        const n = self.read(target) catch |err| {
            self.err = err;
            return error.ReadFailed;
        };
        self.offset += n;
        w.advance(n);
        return n;
    }
};

pub const Writer = struct {
    pages_writer: pages.WriterFor(Destination),
    const Destination = union(enum) {
        atomic: *storage_io.AtomicWriteSink,
        staged: *std.Io.Writer,

        pub fn append(self: Destination, bytes: []const u8) !void {
            switch (self) {
                .atomic => |writer| try writer.appendSlice(bytes),
                .staged => |writer| try writer.writeAll(bytes),
            }
        }
    };

    pub fn init(self: *Writer, destination: *storage_io.AtomicWriteSink, protection: *const Protection, id: u64) !void {
        return self.pages_writer.init(.{ .atomic = destination }, protection, id);
    }

    pub fn deinit(self: *Writer) void {
        self.pages_writer.deinit();
    }

    /// Sequential encoders can stream directly into the page buffer.
    /// Keep the destination error across the std.Io.Writer boundary.
    pub const Stream = struct {
        encoder: *Writer,
        err: ?anyerror = null,
        writer: std.Io.Writer = .{ .buffer = &.{}, .vtable = &.{ .drain = drain } },

        fn drain(w: *std.Io.Writer, data: []const []const u8, splat: usize) std.Io.Writer.Error!usize {
            const self: *Stream = @fieldParentPtr("writer", w);
            var consumed: usize = 0;
            for (data, 0..) |part, i| {
                const repeat = if (i + 1 == data.len) splat else 1;
                for (0..repeat) |_| {
                    self.encoder.pages_writer.append(part) catch |err| {
                        self.err = err;
                        return error.WriteFailed;
                    };
                    consumed += part.len;
                }
            }
            return consumed;
        }
    };

    pub fn sink(self: *Writer) table.TableSink {
        return .{ .ptr = self, .vtable = &.{ .len = len, .append_slice = append, .append_byte = appendByte, .write_at = patch } };
    }

    /// Re-encrypt authenticated logical SST pages directly in the ciphertext
    /// assembly buffer. The caller publishes the containing staged directory.
    pub fn reencrypt(self: *Writer, source: *const Reader, destination: *std.Io.Writer, protection: *const Protection, id: u64, cancellation: @import("antfly_cancellation").CancellationToken) !void {
        try self.pages_writer.encryptSource(source, source.length, source.prefix, .{ .staged = destination }, protection, id, cancellation);
    }

    /// The caller has verified the immutable plaintext checkpoint inventory.
    pub fn encryptPlaintext(self: *Writer, source: Source, destination: *std.Io.Writer, protection: *const Protection, id: u64, cancellation: @import("antfly_cancellation").CancellationToken) !void {
        const length = source.len();
        if (length < table.header_len + table.footer_len) return error.InvalidTableFile;
        var prefix: [pages.prefix_len]u8 = undefined;
        try source.readInto(0, &prefix);
        var cursor: usize = 0;
        _ = try table.decodeHeader(&prefix, &cursor);
        var footer: [table.footer_len]u8 = undefined;
        try source.readInto(length - footer.len, &footer);
        _ = try table.decodeFooterBytes(&footer);
        try self.pages_writer.encryptSource(source, length, prefix, .{ .staged = destination }, protection, id, cancellation);
    }

    pub fn logicalLength(self: *const Writer) usize {
        return self.pages_writer.length;
    }

    fn len(raw: *anyopaque) usize {
        const self: *Writer = @ptrCast(@alignCast(raw));
        return self.logicalLength();
    }

    fn append(raw: *anyopaque, input: []const u8) !void {
        const self: *Writer = @ptrCast(@alignCast(raw));
        try self.pages_writer.append(input);
    }

    fn appendByte(raw: *anyopaque, byte: u8) !void {
        try append(raw, &.{byte});
    }

    fn patch(raw: *anyopaque, offset: usize, bytes: []const u8) !void {
        const self: *Writer = @ptrCast(@alignCast(raw));
        try self.pages_writer.patch(offset, bytes);
    }

    pub fn finish(self: *Writer) !void {
        try self.pages_writer.finish();
    }
};
