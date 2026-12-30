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

//! Compile and score acoustically plausible Parakeet TDT dictionary alternatives.
//! TDT only keeps an alternative if the decoder completes its phrase.
const std = @import("std");

const continuation_allowance: f32 = 8;
const blank_allowance: f32 = 2;
const phrase_allowance: f32 = 14;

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

pub const State = struct {
    matches: std.ArrayList(Match) = .empty,

    const Match = struct { next: usize, end: usize, debt: f32 };

    pub fn deinit(self: *State, allocator: std.mem.Allocator) void {
        self.matches.deinit(allocator);
    }

    /// Only an active prefix may challenge blank, with a stricter margin
    /// than when the acoustic winner is another token.
    pub fn choose(self: State, sequences: []const i32, logits: []const f32, plain: u32, blank: u32) u32 {
        const limit = if (plain == blank) blank_allowance else continuation_allowance;
        const best = logits[plain];
        var pick = plain;
        var score: f32 = 0;
        for (self.matches.items) |match| {
            const id: u32 = @intCast(sequences[match.next]);
            const budget = @min(phrase_allowance - match.debt, limit);
            const candidate = budget - (best - logits[id]);
            if (candidate > score or (candidate == score and id == plain)) {
                score = candidate;
                pick = id;
            }
        }
        return pick;
    }

    /// Once an edit is tentative, only the phrases containing that edit can
    /// confirm it. Starting an unrelated phrase cannot validate a bad prefix.
    pub fn advance(self: *State, allocator: std.mem.Allocator, sequences: []const i32, id: u32, debt: f32, allow_start: bool) !bool {
        var kept: usize = 0;
        var complete = false;
        for (self.matches.items) |match| {
            if (sequences[match.next] != id or match.debt + debt > phrase_allowance) continue;
            if (match.next + 1 == match.end) {
                complete = true;
            } else {
                self.matches.items[kept] = .{ .next = match.next + 1, .end = match.end, .debt = match.debt + debt };
                kept += 1;
            }
        }
        self.matches.shrinkRetainingCapacity(kept);
        var at: usize = 0;
        while (allow_start and at < sequences.len) {
            const count: usize = @intCast(sequences[at]);
            const end = at + 1 + count;
            if (count > 1 and sequences[at + 1] == id) {
                try self.matches.append(allocator, .{ .next = at + 2, .end = end, .debt = debt });
            }
            at = end;
        }
        return complete;
    }
};

test "Parakeet dictionary keeps a partial across blanks and limits total shortfall" {
    try built_architectures.skipUnless(.parakeet);
    const a = std.testing.allocator;
    const seq = &[_]i32{ 3, 1, 2, 3 };
    const blank = 4;
    var state: State = .{};
    defer state.deinit(a);

    try std.testing.expect(!try state.advance(a, seq, 1, 0, true));
    try std.testing.expectEqual(@as(u32, blank), state.choose(seq, &.{ 3, 0, 6.5, 0, 9 }, blank, blank));
    try std.testing.expectEqual(@as(u32, 2), state.choose(seq, &.{ 9, 0, 1.5, 0, -1 }, 0, blank));
    try std.testing.expect(!try state.advance(a, seq, 2, 7.5, false));
    try std.testing.expectEqual(@as(u32, 0), state.choose(seq, &.{ 9, 0, 0, 2.25, -1 }, 0, blank));
    try std.testing.expectEqual(@as(u32, 3), state.choose(seq, &.{ 9, 0, 0, 3, -1 }, 0, blank));
    try std.testing.expect(try state.advance(a, seq, 3, 6, false));
}

test "Parakeet dictionary cannot confirm an edit with an unrelated phrase" {
    try built_architectures.skipUnless(.parakeet);
    const a = std.testing.allocator;
    const seq = &[_]i32{ 3, 1, 2, 3, 2, 2, 4 };
    var state: State = .{};
    defer state.deinit(a);
    try std.testing.expect(!try state.advance(a, seq, 1, 0, true));
    const alternative = state.choose(seq, &.{ 9, 0, 8, 0, 0, -1 }, 0, 5);
    try std.testing.expectEqual(@as(u32, 2), alternative);
    try std.testing.expect(!try state.advance(a, seq, alternative, 1, false));
    try std.testing.expect(!try state.advance(a, seq, 4, 0, false));
}

test "Parakeet dictionary does not force a start or displace an equally supported prefix" {
    try built_architectures.skipUnless(.parakeet);
    const a = std.testing.allocator;
    const seq = &[_]i32{ 2, 1, 2, 2, 1, 3 };
    var state: State = .{};
    defer state.deinit(a);
    try std.testing.expectEqual(@as(u32, 0), state.choose(seq, &.{ 9, 8.5, 0, 0, -1 }, 0, 4));
    try std.testing.expect(!try state.advance(a, seq, 1, 0, true));
    try std.testing.expectEqual(@as(u32, 3), state.choose(seq, &.{ 0, 0, 8, 9, -1 }, 3, 4));
}

test "Parakeet dictionary can complete an active phrase against blank but not start one" {
    try built_architectures.skipUnless(.parakeet);
    const a = std.testing.allocator;
    const seq = &[_]i32{ 2, 1, 2 };
    const blank = 3;
    const logits = &[_]f32{ 0, 8.75, 7.5, 9 };
    var state: State = .{};
    defer state.deinit(a);

    try std.testing.expectEqual(@as(u32, blank), state.choose(seq, logits, blank, blank));
    try std.testing.expect(!try state.advance(a, seq, 1, 0, true));
    const continuation = state.choose(seq, logits, blank, blank);
    try std.testing.expectEqual(@as(u32, 2), continuation);
    try std.testing.expect(try state.advance(a, seq, continuation, logits[blank] - logits[continuation], false));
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
