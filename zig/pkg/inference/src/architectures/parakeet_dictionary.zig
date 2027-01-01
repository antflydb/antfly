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

//! Compile Parakeet TDT dictionary entries into token sequences. The TDT
//! decoder scores them on the device (`lib/tile` `transducer_step`
//! `biasedAdvance`) and only keeps an alternative if its phrase completes.
const std = @import("std");

const max_entries = 1024;
const max_entry_bytes = 128;
const max_entry_tokens = 32;

pub const Dictionary = struct {
    sequences: []const i32,
    entries_used: usize,
};

/// Encode entries as `[length, token IDs...]` using the same word boundary as
/// ordinary text. The caller owns `sequences`. A phrase can only start on the
/// decoder's own choice, so single-token entries could never change a
/// transcript; they are skipped and not counted as used.
pub fn compile(allocator: std.mem.Allocator, tokenizer: anytype, blank: i32, entries: []const []const u8) !Dictionary {
    var sequences: std.ArrayList(i32) = .empty;
    errdefer sequences.deinit(allocator);
    var used: usize = 0;
    var text: [max_entry_bytes + 1]u8 = undefined;
    text[0] = ' ';
    for (entries[0..@min(entries.len, max_entries)]) |raw| {
        const entry = std.mem.trim(u8, raw, " \t");
        if (std.mem.indexOfAny(u8, entry, "\r\n") != null) return error.InvalidDictionaryEntry;
        if (entry.len == 0 or entry.len > max_entry_bytes) continue;
        @memcpy(text[1..][0..entry.len], entry);
        const ids = try tokenizer.encode(allocator, text[0 .. entry.len + 1]);
        defer allocator.free(ids);
        if (ids.len < 2 or ids.len > max_entry_tokens) continue;
        for (ids) |id| {
            if (id < 0 or id >= blank) break;
        } else {
            try sequences.append(allocator, @intCast(ids.len));
            try sequences.appendSlice(allocator, ids);
            used += 1;
        }
    }
    return .{ .sequences = try sequences.toOwnedSlice(allocator), .entries_used = used };
}

test "Parakeet dictionary packs multi-token word-boundary phrases without blank tokens" {
    try built_architectures.skipUnless(.parakeet);
    const a = std.testing.allocator;
    const FakeTokenizer = struct {
        fn encode(_: @This(), allocator: std.mem.Allocator, text: []const u8) ![]i32 {
            if (std.mem.eql(u8, text, " Antfly")) return allocator.dupe(i32, &.{ 2, 1 });
            if (std.mem.eql(u8, text, " invalid")) return allocator.dupe(i32, &.{ 2, 3 });
            if (std.mem.eql(u8, text, " ant")) return allocator.dupe(i32, &.{2});
            return error.UnexpectedForm;
        }
    };
    const result = try compile(a, FakeTokenizer{}, 3, &.{ " Antfly\t", "", "invalid", "ant" });
    defer a.free(result.sequences);
    try std.testing.expectEqual(@as(usize, 1), result.entries_used);
    try std.testing.expectEqualSlices(i32, &.{ 2, 2, 1 }, result.sequences);
    try std.testing.expectError(error.InvalidDictionaryEntry, compile(a, FakeTokenizer{}, 3, &.{"Antfly\ninvalid"}));
}

const built_architectures = @import("built.zig");
