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
const manifest = @import("../models/manifest.zig");
const nvfp4 = @import("../architectures/qwen4_nvfp4.zig");
const st = @import("../models/safetensors.zig");
pub const spec: @import("../architectures/inkling2_attention_weights.zig").AdapterProjection = .{
    .module = "lm_head",
    .native = "lm_head.weight",
    .input = 2048,
    .output = 248320,
};

pub const Head = struct {
    shards: *st.ShardedReader,
    reader: *st.MMapReader,
    shard: []const u8,
    raw: []const u8,

    pub fn open(a: std.mem.Allocator, path: []const u8) !Head {
        var man = try manifest.loadFromDir(a, path);
        defer man.deinit();
        if (!nvfp4.matchesRelease(a, &man)) return error.UnsupportedRelease;
        const shards = try st.ShardedReader.initAbsoluteWithOptions(a, man.safetensors_index_path.?, .{ .allow_e4m3fn = true });
        errdefer shards.deinit();
        const found = try shards.findTensorMetaWithShard(spec.native);
        if (found.meta.dtype != .bf16 or !std.mem.eql(i64, found.meta.shape, &.{ spec.output, spec.input })) return error.InvalidHeadShape;
        return .{ .shards = shards, .reader = found.reader, .shard = found.shard_name, .raw = try found.reader.rawTensorBytes(spec.native) };
    }

    pub fn digest(self: Head) [64]u8 {
        var scan = @import("../util/c_file.zig").MmapRegion.SequentialRead.begin(self.reader.file_bytes, self.raw);
        defer scan.deinit();
        var sum: [32]u8 = undefined;
        @import("../util/sha256.zig").Sha256.hash(self.raw, &sum, .{});
        return std.fmt.bytesToHex(sum, .lower);
    }
};
