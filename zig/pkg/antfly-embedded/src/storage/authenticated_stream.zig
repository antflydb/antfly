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
const Writer = std.Io.Writer;
const stream = @import("antfly_platform").authenticated_stream;
pub const FrameWriter = stream.FrameWriter;
pub const Framing = stream.Framing;

test "authenticated stream holds fixed blocks, terminates variable frames and never retries a failed final write" {
    const Sink = struct {
        interface: Writer,
        failure: ?anyerror = null,
        closed: bool = false,
        frames: [3]usize = @splat(0),
        count: usize = 0,
        fail: bool = false,

        fn emit(self: *@This()) !void {
            self.frames[self.count] = self.interface.end;
            self.count += 1;
            if (self.fail) return error.BrokenPipe;
        }
    };
    inline for (.{ Framing.fixed_blocks, Framing.terminated }) |mode| {
        const Stream = FrameWriter(Sink, mode, Sink.emit);
        var buffer: [4]u8 = undefined;
        var sink: Sink = .{ .interface = .{ .buffer = &buffer, .vtable = &Stream.vtable } };
        try sink.interface.writeAll("abc");
        try sink.interface.flush();
        try sink.interface.writeAll("de");
        try Stream.finish(&sink);
        try std.testing.expectEqual(if (mode == .terminated) 3 else 2, sink.count);
        try std.testing.expectEqualSlices(usize, if (mode == .terminated) &.{ 3, 2, 0 } else &.{ 4, 1, 0 }, &sink.frames);
        try std.testing.expectError(error.WriteFailed, Stream.finish(&sink));
        sink = .{ .interface = .{ .buffer = &buffer, .vtable = &Stream.vtable }, .fail = true };
        try sink.interface.writeAll("x");
        try std.testing.expectError(error.BrokenPipe, Stream.finish(&sink));
        try std.testing.expectError(error.BrokenPipe, Stream.finish(&sink));
        try std.testing.expectEqual(1, sink.count);
    }
}
