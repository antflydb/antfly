// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0

const std = @import("std");

pub const Utf8Text = struct {
    bytes: std.ArrayList(u8) = .empty,
    pending_utf8: [4]u8 = undefined,
    pending_len: usize = 0,

    pub fn appendByte(self: *Utf8Text, allocator: std.mem.Allocator, byte: u8) !void {
        if (self.pending_len != 0 and byte & 0xc0 != 0x80) self.pending_len = 0;
        if (self.pending_len == 0 and byte < 0x80) {
            try self.bytes.append(allocator, byte);
            return;
        }
        if (self.pending_len == 0 and byte & 0xc0 == 0x80) return;
        self.pending_utf8[self.pending_len] = byte;
        self.pending_len += 1;
        const len = std.unicode.utf8ByteSequenceLength(self.pending_utf8[0]) catch {
            self.pending_len = 0;
            return;
        };
        if (self.pending_len == len) {
            const sequence = self.pending_utf8[0..len];
            if (std.unicode.utf8ValidateSlice(sequence)) try self.bytes.appendSlice(allocator, sequence);
            self.pending_len = 0;
        }
    }
};
