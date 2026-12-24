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

pub fn requireIntegrationEnabled(comptime env_name: []const u8) !void {
    if (!envEnabled(env_name)) {
        std.debug.print("skipping integration test: set {s}=1 to enable\n", .{env_name});
        return error.SkipZigTest;
    }
}

pub fn requiredOwned(alloc: std.mem.Allocator, env_name: []const u8) ![]u8 {
    const env_name_z = try alloc.dupeSentinel(u8, env_name, 0);
    defer alloc.free(env_name_z);
    const value_z = std.c.getenv(env_name_z.ptr) orelse {
        std.debug.print("skipping integration test: missing env {s}\n", .{env_name});
        return error.SkipZigTest;
    };
    return try alloc.dupe(u8, std.mem.span(value_z));
}

pub fn integrationNonce() u64 {
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    const now = std.Io.Timestamp.now(io_impl.io(), .awake);
    return @intCast(now.toNanoseconds());
}

fn envEnabled(comptime env_name: []const u8) bool {
    const value_z = std.c.getenv(env_name ++ "\x00") orelse return false;
    const value = std.mem.span(value_z);
    return value.len > 0 and !std.mem.eql(u8, value, "0") and !std.mem.eql(u8, value, "false");
}

/// Accepts S3 part and Azure block uploads over real sockets, one task per
/// connection, and records what was committed.
pub const UploadServer = struct {
    io: std.Io,
    listener: std.Io.net.Server,
    group: std.Io.Group = .init,
    /// Hold each part until another is in flight, for at most ten seconds.
    await_overlap: bool = false,
    /// Fails the request for this S3 part number.
    fail_part: ?usize = null,
    active: std.atomic.Value(usize) = .init(0),
    peak: std.atomic.Value(usize) = .init(0),
    parts: std.atomic.Value(usize) = .init(0),
    part_bytes: std.atomic.Value(u64) = .init(0),
    /// Counts every request that reads an object or its metadata.
    reads: std.atomic.Value(usize) = .init(0),
    aborted: std.atomic.Value(bool) = .init(false),
    committed: [8192]u8 = undefined,
    committed_len: usize = 0,

    pub fn init(io: std.Io) !UploadServer {
        var address: std.Io.net.IpAddress = .{ .ip4 = .loopback(0) };
        return .{ .io = io, .listener = try address.listen(io, .{}) };
    }

    pub fn start(self: *UploadServer) !void {
        try self.group.concurrent(self.io, accept, .{self});
    }

    pub fn deinit(self: *UploadServer) void {
        self.group.cancel(self.io);
        self.listener.deinit(self.io);
    }

    pub fn endpointAlloc(self: *const UploadServer, alloc: std.mem.Allocator, scheme: []const u8) ![]u8 {
        return std.fmt.allocPrint(alloc, "{s}127.0.0.1:{d}", .{ scheme, self.listener.socket.address.getPort() });
    }

    fn accept(self: *UploadServer) std.Io.Cancelable!void {
        while (true) {
            const stream = self.listener.accept(self.io) catch return;
            self.group.concurrent(self.io, serve, .{ self, stream }) catch stream.close(self.io);
        }
    }

    fn serve(self: *UploadServer, stream: std.Io.net.Stream) std.Io.Cancelable!void {
        defer stream.close(self.io);
        var read_buffer: [64 * 1024]u8 = undefined;
        var write_buffer: [1024]u8 = undefined;
        var reader = stream.reader(self.io, &read_buffer);
        var writer = stream.writer(self.io, &write_buffer);
        while (true) self.respond(&reader.interface, &writer.interface) catch return;
    }

    fn respond(self: *UploadServer, reader: *std.Io.Reader, writer: *std.Io.Writer) !void {
        var target_buffer: [512]u8 = undefined;
        const line = try reader.takeDelimiterInclusive('\n');
        const target = target_buffer[0..line.len];
        @memcpy(target, line);
        var length: usize = 0;
        var range: ?[2]u64 = null;
        while (true) {
            const header = try reader.takeDelimiterInclusive('\n');
            if (header.len == 2) break;
            if (std.ascii.startsWithIgnoreCase(header, "range:")) {
                var bounds = std.mem.splitScalar(u8, std.mem.trim(u8, header[std.mem.indexOfScalar(u8, header, '=').? + 1 ..], " \r\n"), '-');
                range = .{ try std.fmt.parseInt(u64, bounds.next().?, 10), try std.fmt.parseInt(u64, bounds.next().?, 10) };
            }
            if (std.ascii.startsWithIgnoreCase(header, "content-length:")) length = try std.fmt.parseInt(usize, std.mem.trim(u8, header[15..], " \r\n"), 10);
        }
        if (std.mem.startsWith(u8, target, "GET ")) {
            _ = self.reads.fetchAdd(1, .monotonic);
            _ = self.peak.fetchMax(self.active.fetchAdd(1, .monotonic) + 1, .monotonic);
            defer _ = self.active.fetchSub(1, .monotonic);
            if (self.await_overlap) for (0..5000) |_| {
                if (self.peak.load(.monotonic) > 1) break;
                try self.io.sleep(.fromMilliseconds(2), .awake);
            };
            // Every MiB of the object repeats its own index.
            const first, const last = range orelse return error.MissingRange;
            try writer.print("HTTP/1.1 206 Partial Content\r\nETag: \"v1\"\r\nContent-Length: {d}\r\n\r\n", .{last - first + 1});
            var at = first;
            while (at <= last) {
                const count = @min(last + 1 - at, (at / (1 << 20) + 1) * (1 << 20) - at);
                try writer.splatByteAll(@intCast(at >> 20), @intCast(count));
                at += count;
            }
            return writer.flush();
        }
        const number = if (std.mem.indexOf(u8, target, "partNumber=")) |at| blk: {
            const digits = target[at + 11 ..];
            break :blk try std.fmt.parseInt(usize, digits[0..std.mem.indexOfNone(u8, digits, "0123456789").?], 10);
        } else null;
        if (number != null or std.mem.indexOf(u8, target, "comp=block&") != null) {
            _ = self.peak.fetchMax(self.active.fetchAdd(1, .monotonic) + 1, .monotonic);
            defer _ = self.active.fetchSub(1, .monotonic);
            try reader.discardAll(length);
            if (self.await_overlap) for (0..5000) |_| {
                if (self.peak.load(.monotonic) > 1) break;
                try self.io.sleep(.fromMilliseconds(2), .awake);
            };
            _ = self.parts.fetchAdd(1, .monotonic);
            _ = self.part_bytes.fetchAdd(length, .monotonic);
            const failed = number != null and number == self.fail_part;
            try writer.print("HTTP/1.1 {s}\r\nETag: \"part-{d}\"\r\nContent-Length: 0\r\n\r\n", .{
                if (failed) "403 Forbidden" else if (number == null) "201 Created" else "200 OK", number orelse 0,
            });
        } else {
            if (std.mem.startsWith(u8, target, "DELETE")) self.aborted.store(true, .release);
            const initiate = std.mem.indexOf(u8, target, "?uploads") != null;
            if (!initiate) {
                try reader.readSliceAll(self.committed[0..length]);
                self.committed_len = length;
            }
            const azure = std.mem.startsWith(u8, target, "PUT");
            const body = if (azure) "" else if (initiate) "<R><UploadId>upload-1</UploadId></R>" else "<R><ETag>\"final\"</ETag></R>";
            try writer.print("HTTP/1.1 {s}\r\nETag: \"final\"\r\nContent-Length: {d}\r\n\r\n{s}", .{ if (azure) "201 Created" else "200 OK", body.len, body });
        }
        try writer.flush();
    }
};
