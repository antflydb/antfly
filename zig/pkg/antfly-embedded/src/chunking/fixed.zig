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
const chunking_types = @import("types.zig");
const chunk_mod = @import("chunk.zig");
const Chunk = chunk_mod.Chunk;

const inference_chunker = @import("inference_chunker");

const Allocator = std.mem.Allocator;

pub fn chunkText(alloc: Allocator, text: []const u8, cfg: chunking_types.Config) ![]Chunk {
    const shared_chunks = try inference_chunker.fixed_text.chunkText(alloc, text, .{
        .target_tokens = cfg.defaultedTargetTokens(),
        .overlap_tokens = cfg.defaultedOverlapTokens(),
        .max_chunks = cfg.max_chunks, // 0 = unlimited
        .hard_separator = cfg.text.hard_separator,
        .separator = cfg.defaultedSeparator(),
        .min_chars = cfg.text.min_chars,
    });
    defer inference_chunker.types.freeChunks(alloc, shared_chunks);

    var chunks = try alloc.alloc(Chunk, shared_chunks.len);
    var initialized: usize = 0;
    errdefer {
        for (chunks[0..initialized]) |*chunk| chunk.deinit(alloc);
        alloc.free(chunks);
    }

    for (shared_chunks, 0..) |shared, i| {
        if (!std.mem.eql(u8, shared.mime_type, "text/plain")) return error.UnsupportedChunkMediaType;
        const shared_text = shared.text orelse return error.InvalidChunkerResponse;
        const offsets = chunk_mod.completeTextOffsetPair(shared.start_char, shared.end_char, text.len);
        chunks[i] = .{
            .chunk_id = shared.id,
            .text = try alloc.dupe(u8, shared_text),
            .start_offset = offsets.start,
            .end_offset = offsets.end,
        };
        initialized += 1;
    }

    return chunks;
}

pub fn freeChunks(alloc: Allocator, chunks: []Chunk) void {
    for (chunks) |*chunk| chunk.deinit(alloc);
    alloc.free(chunks);
}

test "fixed chunker splits by token target" {
    const alloc = std.testing.allocator;
    const cfg = chunking_types.Config{
        .provider = .antfly,
        .text = .{ .target_tokens = 4, .separator = "\n\n" },
    };
    const text =
        \\alpha beta gamma delta
        \\
        \\epsilon zeta eta theta
    ;
    const chunks = try chunkText(alloc, text, cfg);
    defer freeChunks(alloc, chunks);
    try std.testing.expect(chunks.len >= 2);
    try std.testing.expectEqual(@as(?u32, 0), chunks[0].start_offset);
}
