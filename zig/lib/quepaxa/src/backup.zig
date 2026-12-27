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

//! Ordered command records for a host-authenticated backup of an initial
//! configuration. The host binds the configuration, incarnation and cut.
const std = @import("std");
const qp = @import("root.zig");

pub const Command = struct {
    pub const header_size = 20;
    const length_bits = 30;

    pub const Kind = enum(u2) {
        command = 0,
        slot_bound = 1,
        windowed = 2,
    };

    kind: Kind,
    request: u128,
    bytes: []const u8,

    pub fn digest(self: Command) u256 {
        return switch (self.kind) {
            .command => qp.commandDigest(self.request, self.bytes),
            .slot_bound => qp.slotBoundCommandDigest(self.request, self.bytes),
            .windowed => qp.windowedCommandDigest(self.request, self.bytes),
        };
    }

    pub fn write(self: Command, writer: *std.Io.Writer) !void {
        const len = std.math.cast(u30, self.bytes.len) orelse return error.SnapshotTooLarge;
        var header: [header_size]u8 = undefined;
        std.mem.writeInt(u128, header[0..16], self.request, .big);
        // Opaque records preserve the original length encoding.
        std.mem.writeInt(u32, header[16..20], (@as(u32, @backingInt(self.kind)) << length_bits) | len, .big);
        try writer.writeAll(&header);
        try writer.writeAll(self.bytes);
    }

    pub fn next(input: *[]const u8) !?Command {
        if (input.len == 0) return null;
        if (input.len < header_size) return error.InvalidBackupCommand;
        const packed_length = std.mem.readInt(u32, input.*[16..20], .big);
        const kind: Kind = switch (packed_length >> length_bits) {
            0 => .command,
            1 => .slot_bound,
            2 => .windowed,
            else => return error.InvalidBackupCommand,
        };
        const len: u30 = @truncate(packed_length);
        if (len > input.len - header_size) return error.InvalidBackupCommand;
        const command: Command = .{
            .kind = kind,
            .request = std.mem.readInt(u128, input.*[0..16], .big),
            .bytes = input.*[header_size..][0..len],
        };
        input.* = input.*[header_size + @as(usize, len) ..];
        return command;
    }
};
