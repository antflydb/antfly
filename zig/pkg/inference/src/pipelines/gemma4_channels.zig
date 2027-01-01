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

//! Gemma 4 canonical turn projection. Public text is outside the thought
//! delimiters; <channel|> closes thought content, not its header.
const std = @import("std");

pub fn stableRawStreamEnd(decoded: []const u8, emitted: usize) usize {
    var at = @min(emitted, decoded.len);
    while (at < decoded.len) {
        const len = std.unicode.utf8ByteSequenceLength(decoded[at]) catch break;
        if (len > decoded.len - at or !std.unicode.utf8ValidateSlice(decoded[at..][0..len])) break;
        at += len;
    }
    // SentencePiece represents an incomplete byte run with U+FFFD. Adjacent
    // replacement characters can all belong to that unfinished run.
    while (at >= emitted + 3 and std.mem.eql(u8, decoded[at - 3 .. at], "�")) at -= 3;
    return at;
}

pub const Projection = struct {
    stage: enum { start, header, thought, public, closed } = .start,
    inspected: usize = 0,
    thought_start: ?usize = null,
    thought_end: ?usize = null,
    public_start: ?usize = null,
    public_end: ?usize = null,
    channel_start: i32,
    channel_end: i32,
    turn_end: i32,
    thought_header: []const i32,

    pub fn init(private: bool, start: i32, end: i32, turn_end: i32, header: []const i32) Projection {
        return .{
            .stage = if (private) .thought else .start,
            .thought_start = if (private) 0 else null,
            .channel_start = start,
            .channel_end = end,
            .turn_end = turn_end,
            .thought_header = header,
        };
    }

    pub fn update(self: *Projection, tokens: []const i64) void {
        while (self.inspected < tokens.len and self.stage != .closed) {
            const i = self.inspected;
            const token = tokens[i];
            switch (self.stage) {
                .start => {
                    if (token == self.channel_start) {
                        self.stage = .header;
                    } else if (token == self.channel_end or token == self.turn_end) {
                        self.stage = .closed;
                    } else {
                        self.public_start = i;
                        self.stage = .public;
                    }
                    continue;
                },
                .header => {
                    // <channel|> may close the channel before the header is
                    // complete: `<|channel>thought<channel|>` drops the
                    // newline and opens the answer like the full header.
                    // A header that leaves the expected tokens otherwise
                    // starts private thought content, which <channel|>
                    // closes as usual.
                    // The header begins at the first token, the opening
                    // <|channel> itself.
                    if (i < self.thought_header.len and token == self.thought_header[i]) {
                        if (i + 1 == self.thought_header.len) {
                            self.thought_start = i + 1;
                            self.stage = .thought;
                        }
                    } else if (token == self.channel_end) {
                        self.thought_start = i;
                        self.thought_end = i;
                        self.public_start = i + 1;
                        self.stage = .public;
                    } else if (token == self.channel_start and i > 0) {
                        // A repeated <|channel> inside the header opens
                        // nothing: block diffusion can commit the opener
                        // again in place of the header's newline
                        // (`<|channel>thought<|channel><channel|>The ...`).
                    } else if (token == self.channel_start or token == self.turn_end) {
                        self.stage = .closed;
                    } else {
                        self.thought_start = i;
                        self.stage = .thought;
                    }
                },
                .thought => {
                    if (token == self.channel_end) {
                        self.thought_end = i;
                        self.public_start = i + 1;
                        self.stage = .public;
                    } else if (token == self.channel_start or token == self.turn_end) {
                        self.thought_end = i;
                        self.stage = .closed;
                    }
                },
                .public => {
                    // A repeated <channel|> right after the one that closed
                    // the thought closes nothing: block diffusion can commit
                    // the same token at adjacent positions
                    // (`<|channel>thought<channel|><channel|>The ...`).
                    if (token == self.channel_end and self.public_start == i) {
                        self.public_start = i + 1;
                    } else if (token == self.channel_start or token == self.channel_end or token == self.turn_end) {
                        self.public_end = i;
                        self.stage = .closed;
                    }
                },
                .closed => unreachable,
            }
            self.inspected += 1;
        }
    }

    pub fn publicTokens(self: Projection, tokens: []const i64) []const i64 {
        const start = self.public_start orelse return tokens[0..0];
        return tokens[start .. self.public_end orelse tokens.len];
    }
    pub fn thoughtTokens(self: Projection, tokens: []const i64) []const i64 {
        const start = self.thought_start orelse return tokens[0..0];
        return tokens[start .. self.thought_end orelse tokens.len];
    }
};

test "canonical Gemma4 projection preserves public answers and hides thoughts across every stream split" {
    try built_architectures.skipUnless(.gpt);
    const header = [_]i32{ 100, 101, 102 };
    const cases = [_]struct { tokens: []const i64, answer: []const i64, thought: []const i64, private: bool = false }{
        .{ .tokens = &.{ 7, 8, 104 }, .answer = &.{ 7, 8 }, .thought = &.{} },
        .{ .tokens = &.{ 100, 101, 102, 9, 10, 103, 7, 8, 104 }, .answer = &.{ 7, 8 }, .thought = &.{ 9, 10 } },
        .{ .tokens = &.{ 100, 101, 102, 103, 7, 104 }, .answer = &.{7}, .thought = &.{} },
        .{ .tokens = &.{ 9, 10, 103, 7, 104 }, .answer = &.{7}, .thought = &.{ 9, 10 }, .private = true },
        .{ .tokens = &.{ 100, 101 }, .answer = &.{}, .thought = &.{} },
        // An unknown header stays private until <channel|> closes it.
        .{ .tokens = &.{ 100, 199, 102, 9, 103, 7 }, .answer = &.{7}, .thought = &.{ 199, 102, 9 } },
        // `<|channel>thought<channel|><channel|>` without the newline and
        // with the close committed twice opens the answer: DiffusionGemma's
        // served ids at 119,630 prompt tokens were 100, 45518, 101, 101, 818
        // (vLLM's text there also lacks the newline).
        .{ .tokens = &.{ 100, 101, 103, 103, 7, 8, 104 }, .answer = &.{ 7, 8 }, .thought = &.{} },
        .{ .tokens = &.{ 100, 101, 102, 103, 103, 7 }, .answer = &.{7}, .thought = &.{} },
        // The opener committed again in place of the newline: DiffusionGemma's
        // served ids for a 31,770-token prompt were 100, 45518, 100, 101, 818
        // (vLLM's text for the same prompt opens the answer).
        .{ .tokens = &.{ 100, 101, 100, 103, 7, 8, 104 }, .answer = &.{ 7, 8 }, .thought = &.{} },
        .{ .tokens = &.{ 7, 103, 8 }, .answer = &.{7}, .thought = &.{} },
        .{ .tokens = &.{ 100, 101, 103, 7, 8, 104 }, .answer = &.{ 7, 8 }, .thought = &.{} },
        .{ .tokens = &.{ 100, 103, 7 }, .answer = &.{7}, .thought = &.{} },
        .{ .tokens = &.{ 100, 101, 104, 7 }, .answer = &.{}, .thought = &.{} },
        .{ .tokens = &.{ 100, 101, 102, 9, 10 }, .answer = &.{}, .thought = &.{ 9, 10 } },
        .{ .tokens = &.{ 7, 100, 101, 102, 9, 103, 8 }, .answer = &.{7}, .thought = &.{} },
    };
    for (cases) |case| {
        var streaming = Projection.init(case.private, 100, 103, 104, &header);
        for (0..case.tokens.len + 1) |end| {
            streaming.update(case.tokens[0..end]);
            const answer = streaming.publicTokens(case.tokens[0..end]);
            try std.testing.expect(std.mem.startsWith(i64, case.answer, answer));
        }
        try std.testing.expectEqualSlices(i64, case.answer, streaming.publicTokens(case.tokens));
        try std.testing.expectEqualSlices(i64, case.thought, streaming.thoughtTokens(case.tokens));
        var buffered = Projection.init(case.private, 100, 103, 104, &header);
        buffered.update(case.tokens);
        try std.testing.expectEqualSlices(i64, case.answer, buffered.publicTokens(case.tokens));
    }
}

const built_architectures = @import("../architectures/built.zig");
