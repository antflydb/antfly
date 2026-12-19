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
const glide_merge = @import("inference_internal").finetune.glide_merge;

pub fn main(init: std.process.Init) !void {
    var args = try std.process.Args.Iterator.initAllocator(init.minimal.args, init.gpa);
    defer args.deinit();
    _ = args.next();
    const base = args.next() orelse return usage();
    if (std.mem.eql(u8, base, "--help") or std.mem.eql(u8, base, "-h")) return help();
    const run = args.next() orelse return usage();
    const output = args.next() orelse return usage();
    if (args.next() != null) return usage();
    try glide_merge.merge(init.gpa, init.io, base, run, output);
}

fn usage() error{InvalidArguments} {
    help();
    return error.InvalidArguments;
}

fn help() void {
    std.debug.print(
        \\usage: antfly inference finetune adapter merge glide <base> <adapter-dir> <output>
        \\Merge a GLiDE LoRA or QLoRA run (report.json and adapter_model.safetensors)
        \\into a new standalone checkpoint directory on CPU. Output must not exist.
        \\Q8_0 jobs also write qat/projections.gguf and expand its values for dense serving.
        \\
    , .{});
}
