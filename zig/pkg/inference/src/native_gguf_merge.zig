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

//! Dev CLI: merge a split GGUF checkpoint into a single file so the rest of
//! the runtime (which mmaps exactly one `gguf_path` per model) never has to
//! know a model was published as multiple shards.

const std = @import("std");
const gguf = @import("gguf/root.zig");

const usage =
    \\usage: antfly-inference-dev gguf-merge <first-shard.gguf> <output.gguf>
    \\
    \\Merges a split GGUF checkpoint, given the path to its first shard
    \\("<name>-00001-of-000NN.gguf"), into a single valid GGUF file at
    \\<output.gguf>. Sibling shards ("-00002-of-000NN.gguf", ...) are
    \\discovered next to the first shard by name. The merged file's metadata
    \\is the first shard's metadata with the split.* keys removed; its tensor
    \\table is every shard's tensors, in shard order, with offsets and
    \\alignment recomputed from scratch.
    \\
;

pub fn main(allocator: std.mem.Allocator, io: std.Io, args: []const []const u8) !void {
    if (args.len < 2) {
        std.debug.print("{s}", .{usage});
        return error.InvalidArguments;
    }
    const first_shard_path = args[0];
    const output_path = args[1];

    const stats = gguf.merge.mergeSplitGguf(allocator, io, first_shard_path, output_path) catch |err| {
        std.debug.print("gguf-merge failed: {s}\n", .{@errorName(err)});
        return err;
    };
    std.debug.print(
        "merged {d} shard(s), {d} tensor(s), {d} byte(s) -> {s}\n",
        .{ stats.shard_count, stats.tensor_count, stats.output_bytes, output_path },
    );
}

test {
    _ = gguf.merge;
}
